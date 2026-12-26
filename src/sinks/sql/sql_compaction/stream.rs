use super::{Change, Event, Prepared};
use crate::{
    audit,
    cdcpb::event::Row as Raw,
    codec::Table,
    delivery::Plan,
    pipeline::Pipeline,
    source::Pd,
    sql_batch::{self, Buffer, Kind, Row, Spec},
    worker::{Control, Stopped},
};
use anyhow::{Context, Result};
use sqlx::MySqlConnection;
use std::collections::{BTreeMap, HashMap, VecDeque};

#[derive(Default)]
struct Summary {
    count: u64,
    mode: Option<bool>,
    mixed: bool,
}
impl Summary {
    fn eligible(&self, table: &Table, spec: &Spec, forced: bool) -> bool {
        spec.eligible(table, self.count) && (forced || !self.mixed)
    }
}
#[derive(Default)]
struct Window {
    events: Vec<Event>,
    count: usize,
    bytes: usize,
}
type Group = (usize, i64);

// Keep one bounded copy of the accepted rows while planning a flush.
// Once the range exceeds its share, the original sorter and its persisted
// decisions remain the source of truth for the entire execution pass.
#[derive(Default)]
struct PlannedRows {
    rows: VecDeque<(Raw, Plan)>,
    bytes: usize,
}

impl PlannedRows {
    fn push(&mut self, row: Raw, plan: Plan, budget: usize) -> bool {
        let cost = row
            .key
            .capacity()
            .saturating_add(row.value.capacity())
            .saturating_add(row.old_value.capacity())
            .saturating_add(2 * std::mem::size_of::<(Raw, Plan)>());
        self.bytes = self.bytes.saturating_add(cost);
        if self.bytes > budget {
            return false;
        }
        self.rows.push_back((row, plan));
        true
    }

    fn first(&self) -> Option<u64> {
        self.rows.front().map(|(row, _)| row.commit_ts)
    }
}

fn group(index: &HashMap<i64, usize>, row: &Raw) -> Result<Group> {
    let physical = Table::record_table_id(&row.key).context("invalid compaction record key")?;
    let i = *index
        .get(&physical)
        .context("row is outside subscribed table spans")?;
    Ok((i, physical))
}
fn stamp(control: &Control, table: &Table) -> u64 {
    control
        .table_replicating_ts
        .get(&table.id)
        .copied()
        .unwrap_or(control.replicating_ts)
}
fn bytes(row: &Change, table: &Table) -> usize {
    std::mem::size_of::<Change>()
        + row.before.len()
        + row.after.len()
        + row.row.bytes(table, row.kind)
}

async fn change(
    row: &Raw,
    table: &Table,
    source: &mut Option<MySqlConnection>,
    control: &Control,
) -> Result<Change> {
    let kind = if row.op_type == 2 {
        Kind::Delete
    } else if row.old_value.is_empty() {
        Kind::Insert
    } else {
        Kind::Update
    };
    let keys = if kind == Kind::Insert {
        Vec::new()
    } else {
        table.key_values(&row.key, &row.old_value)?
    };
    let values = if kind == Kind::Delete {
        Vec::new()
    } else {
        table.decode(&row.value, table.handle(&row.key)?)?
    };
    let before = if kind == Kind::Insert {
        Vec::new()
    } else {
        table.compaction_key(&keys)?
    };
    let after = if kind == Kind::Delete {
        Vec::new()
    } else {
        table.compaction_key(&table.key_literals(&values)?)?
    };
    let expected = if kind != Kind::Delete && !table.audit.is_empty() {
        if source.is_none() {
            let mut connection = control.connect_upstream().await?;
            crate::configure_session(&mut connection).await?;
            *source = Some(connection);
        }
        audit::at_row(source.as_mut().unwrap(), table, row).await?
    } else {
        None
    };
    Ok(Change {
        kind,
        before,
        after,
        row: Row {
            keys,
            values,
            audit: expected,
        },
    })
}

pub(crate) async fn execute(
    down: &mut MySqlConnection,
    table: &Table,
    prepared: Prepared,
    spec: &Spec,
    tidb: bool,
    control: &mut Control,
) -> Result<()> {
    if prepared.normal {
        for change in prepared.rows {
            let mut buffer = Buffer::new(0, change.kind, prepared.safe);
            if change.kind == Kind::Update && prepared.safe {
                let mut delete = Buffer::new(0, Kind::Delete, true);
                delete.rows.push(Row {
                    keys: change.row.keys,
                    values: Vec::new(),
                    audit: None,
                });
                delete.flush(down, table, spec, false, control).await?;
                buffer.kind = Kind::Insert;
                buffer.rows.push(Row {
                    keys: Vec::new(),
                    values: change.row.values,
                    audit: change.row.audit,
                });
            } else {
                buffer.rows.push(change.row);
            }
            buffer.flush(down, table, spec, false, control).await?;
        }
        return Ok(());
    }
    let mut phases: [Vec<Row>; 3] = Default::default();
    for change in prepared.rows {
        // Single-event windows and hash-collision fallbacks retain UPDATEs.
        if control.safe_mode && change.kind == Kind::Update {
            let (delete, insert) = change.split_update();
            phases[0].push(delete.row);
            phases[2].push(insert.row);
            continue;
        }
        phases[match change.kind {
            Kind::Delete => 0,
            Kind::Update => 1,
            Kind::Insert => 2,
        }]
        .push(change.row);
    }
    for (rows, kind) in phases
        .into_iter()
        .zip([Kind::Delete, Kind::Update, Kind::Insert])
    {
        let mut buffer = Buffer::new(0, kind, prepared.safe);
        for row in rows {
            buffer.rows.push(row);
            if buffer.rows.len() >= spec.limit(kind) {
                buffer.flush(down, table, spec, tidb, control).await?;
            }
        }
        if !buffer.rows.is_empty() {
            buffer.flush(down, table, spec, tidb, control).await?;
        }
    }
    Ok(())
}

pub(super) fn preserve_events(table: &Table, filter: &crate::event_filter::Engine) -> bool {
    !table.exact_compaction_handle() || filter.divergent(table)
}

#[allow(clippy::too_many_arguments)]
async fn flush(
    down: &mut MySqlConnection,
    table: &Table,
    window: Window,
    summary: &Summary,
    spec: &Spec,
    control: &mut Control,
    tidb: bool,
) -> Result<()> {
    let error_safe = control.sql_writer.safe(false, 0, 0);
    if preserve_events(table, &control.event_filter) {
        // Filtering can leave adjacent deletes or inserts. A collated handle
        // can also alias a distinct row. Batch only within each source event.
        for event in window.events {
            let prepared = super::prepare_event(event, table, spec, control.safe_mode, error_safe);
            execute(down, table, prepared, spec, tidb, control).await?;
        }
        return Ok(());
    }
    let eligible = summary.eligible(table, spec, control.safe_mode);
    for prepared in super::prepare(
        window.events,
        table,
        spec,
        control.safe_mode,
        error_safe,
        Some(eligible),
    )? {
        execute(down, table, prepared, spec, tidb, control).await?;
    }
    Ok(())
}

/// One SQL transaction owns the complete range and its original checkpoint.
/// Filtering precedes compaction; source records and decisions remain in the
/// sorter until the caller knows COMMIT succeeded, including all retry paths.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn stream(
    down: &mut MySqlConnection,
    tables: &[&Table],
    jobs: &Table,
    pipeline: &mut Pipeline,
    start: u64,
    end: u64,
    control: &mut Control,
    pd: &mut Pd,
) -> Result<u64> {
    // SQL writers have already refreshed DDL state in prepare.
    // Size their complete range before sending any DML, using the plan pass
    // when compaction already visits every accepted original record.
    let size_in_stream = control.mq.is_none() && control.sql_transport.needs_range_size();
    let Some(first) = pipeline.store.next_stamp(start, end).await? else {
        if size_in_stream {
            control
                .sql_transport
                .begin_range(0, control.sorter.memory_quota_bytes);
        }
        return Ok(0);
    };
    // A single source commit retains bounded event-local execution. In a
    // resolved range, each physical table chooses its own execution path.
    if pipeline.store.next_stamp(first, end).await?.is_none() {
        if size_in_stream {
            // The event planning pass sees the full range once, before any DML.
            return sql_batch::stream_selected(
                down, tables, jobs, pipeline, first, control, pd, None, true,
            )
            .await;
        }
        return crate::delivery::stream_rows(down, tables, jobs, pipeline, first, control, pd)
            .await;
    }
    if !control.sql_batch.enabled {
        if size_in_stream {
            let size = crate::sql_writer::scan_rows(
                pipeline, tables, jobs, start, end, control, pd, false,
            )
            .await?;
            control
                .sql_transport
                .begin_range(size, control.sorter.memory_quota_bytes);
        }
        let mut cursor = start;
        let mut count = 0;
        while let Some(ts) = pipeline.store.next_stamp(cursor, end).await? {
            count += crate::delivery::stream_rows(down, tables, jobs, pipeline, ts, control, pd).await?;
            cursor = ts;
        }
        return Ok(count);
    }
    let index = Table::record_table_index(tables.iter().copied());
    let mut summaries = BTreeMap::<Group, Summary>::new();
    let budget = control.sorter.memory_quota_bytes as usize / 16;
    let mut planned = Some(PlannedRows::default());
    let mut scan = crate::sorter::ScanWindow::new(Some(start), end);
    let mut total = 0;
    let mut size = 0u64;
    let prior_bytes = control.sink_batch_bytes;
    while let Some(mut rows) = scan.next(&mut pipeline.store, None).await? {
        if control.stopped() {
            return Err(Stopped.into());
        }
        control
            .maintain(pd, &pipeline.feed, pipeline.checkpoint)
            .await?;
        rows.retain(|row| !row.key.starts_with(&jobs.prefix) && control.recovery.accepts(row));
        let groups = rows
            .iter()
            .map(|row| group(&index, row))
            .collect::<Result<Vec<_>>>()?;
        let routed = groups
            .iter()
            .zip(&rows)
            .map(|(key, row)| (tables[key.0], row))
            .collect::<Vec<_>>();
        let plans = control
            .event_filter
            .plan_page(
                &routed,
                &mut pipeline.store,
                &control.integrity,
                &control.upstream,
                control.output_raw_change_event,
            )
            .await?;
        for ((key, row), plan) in groups.into_iter().zip(rows).zip(plans) {
            if plan.is_empty() {
                continue;
            }
            size = size.saturating_add(crate::sql_writer::raw_kv_size(&row));
            control.synced_ts = control.synced_ts.max(row.commit_ts);
            let summary = summaries.entry(key).or_default();
            summary.count += plan.count();
            total += plan.count();
            let mode = row.commit_ts > stamp(control, tables[key.0]);
            summary.mixed |= summary.mode.is_some_and(|previous| previous != mode);
            summary.mode = Some(mode);
            if let Some(cache) = &mut planned {
                if !cache.push(row, plan, budget) {
                    planned = None;
                }
            }
        }
    }
    if size_in_stream {
        control
            .sql_transport
            .begin_range(size, control.sorter.memory_quota_bytes);
    }
    if total == 0 {
        return Ok(0);
    }
    for &(i, _) in summaries.keys() {
        let table = tables[i];
        if (control.checkpoint_override || control.allow_missing_targets)
            && !control.deferred_tables.contains(&table.qualified)
            && !control.event_filter.can_ignore_ddl(table)
        {
            crate::bdr::validate_target(down, &pipeline.feed, table, control)
                .await
                .map_err(|e| crate::ddl::validation_error("DML target schema", e))?;
        }
    }
    control
        .mysql_delay(
            "ticdc-rs/sql/MySQLSinkHangLongTime",
            pd,
            &pipeline.feed,
            pipeline.checkpoint,
        )
        .await?;
    let spec = control.sql_batch.clone();
    let mut strong = HashMap::new();
    let mut weak = HashMap::new();
    for (&(i, physical), summary) in &summaries {
        let table = tables[i];
        if table.keyless() || table.virtual_key() || table.global_unique || table.virtual_unique {
            weak.insert(physical, false);
        } else {
            strong.insert(physical, summary.eligible(table, &spec, control.safe_mode));
        }
    }
    let tidb = sql_batch::tidb(down, control).await;
    // Reserve the other shares for source queues, the sorter, the raw transaction,
    // the next decoded transaction and temporary compaction/hash structures.
    let mut windows = BTreeMap::<Group, Window>::new();
    let mut held = 0usize;
    let mut source = None;
    let mut cursor = start;
    while !strong.is_empty() {
        let next = match &planned {
            Some(cache) => cache.first(),
            None => pipeline.store.next_stamp(cursor, end).await?,
        };
        let Some(ts) = next else {
            break;
        };
        control
            .maintain(pd, &pipeline.feed, pipeline.checkpoint)
            .await?;
        if control.stopped() {
            return Err(Stopped.into());
        }
        let mut bounded = if planned.is_some() {
            true
        } else {
            let (rows, raw_bytes) = pipeline.store.transaction_size(ts).await?;
            raw_bytes.saturating_add(rows.saturating_mul(std::mem::size_of::<Raw>())) <= budget
        };
        let mut events = BTreeMap::<(Group, u64), Event>::new();
        let mut needed = 0usize;
        if bounded {
            let mut scan = crate::sorter::ScanWindow::new(ts.checked_sub(1), ts);
            let mut delayed = Vec::new();
            loop {
                control
                    .maintain(pd, &pipeline.feed, pipeline.checkpoint)
                    .await?;
                let mut page = Vec::new();
                if let Some(cache) = &mut planned {
                    while page.len() < 256 && cache.first() == Some(ts) {
                        let (row, plan) = cache.rows.pop_front().unwrap();
                        page.push((row, Some(plan)));
                    }
                } else if let Some(rows) = scan.next(&mut pipeline.store, None).await? {
                    page.extend(rows.into_iter().map(|row| (row, None)));
                }
                if page.is_empty() {
                    break;
                }
                for (row, cached) in page {
                    if cached.is_none()
                        && (row.key.starts_with(&jobs.prefix) || !control.recovery.accepts(&row))
                    {
                        continue;
                    }
                    let key = group(&index, &row)?;
                    if !strong.contains_key(&key.1) {
                        continue;
                    }
                    let plan = match cached {
                        Some(plan) => plan,
                        None => Plan::from_bits(
                            pipeline
                                .store
                                .delivery_plan(&row)
                                .await?
                                .context("missing compaction delivery plan")?,
                        )?,
                    };
                    if let Some(part) = plan.emitted(&row, false) {
                        let change = change(&part, tables[key.0], &mut source, control).await?;
                        needed = needed.saturating_add(bytes(&change, tables[key.0]));
                        events
                            .entry((key, row.start_ts))
                            .or_insert_with(|| Event {
                                commit: ts,
                                replicating: stamp(control, tables[key.0]),
                                rows: Vec::new(),
                            })
                            .rows
                            .push(change);
                    }
                    if !plan.original() && plan.bits() & 4 != 0 {
                        delayed.push(row);
                    }
                    if needed > budget {
                        bounded = false;
                        break;
                    }
                }
                if !bounded {
                    break;
                }
            }
            if bounded {
                for row in delayed {
                    let key = group(&index, &row)?;
                    let part = Plan::part(&row, true);
                    let change = change(&part, tables[key.0], &mut source, control).await?;
                    needed = needed.saturating_add(bytes(&change, tables[key.0]));
                    events
                        .entry((key, row.start_ts))
                        .or_insert_with(|| Event {
                            commit: ts,
                            replicating: stamp(control, tables[key.0]),
                            rows: Vec::new(),
                        })
                        .rows
                        .push(change);
                    if needed > budget {
                        bounded = false;
                        break;
                    }
                }
            }
        }
        if !bounded || held.saturating_add(needed) > budget {
            for (key, window) in std::mem::take(&mut windows) {
                flush(
                    down,
                    tables[key.0],
                    window,
                    &summaries[&key],
                    &spec,
                    control,
                    tidb,
                )
                .await?;
            }
            held = 0;
        }
        if !bounded {
            // A decoded transaction can exceed the budget even when its
            // raw rows fit. Resume from the sorter for this and later commits.
            planned = None;
            drop(events);
            sql_batch::stream_selected(
                down,
                tables,
                jobs,
                pipeline,
                ts,
                control,
                pd,
                Some(&strong),
                false,
            )
            .await?;
            cursor = ts;
            continue;
        }
        for ((key, _), event) in events {
            let needed = event
                .rows
                .iter()
                .map(|row| bytes(row, tables[key.0]))
                .sum::<usize>();
            if windows
                .get(&key)
                .is_some_and(|w| w.count.saturating_add(event.rows.len()) > spec.max_rows)
            {
                let window = windows.remove(&key).unwrap();
                held -= window.bytes;
                flush(
                    down,
                    tables[key.0],
                    window,
                    &summaries[&key],
                    &spec,
                    control,
                    tidb,
                )
                .await?;
            }
            let window = windows.entry(key).or_default();
            window.count += event.rows.len();
            window.bytes += needed;
            window.events.push(event);
            held += needed;
        }
        cursor = ts;
    }
    for (key, window) in windows {
        flush(
            down,
            tables[key.0],
            window,
            &summaries[&key],
            &spec,
            control,
            tidb,
        )
        .await?;
    }
    // Weak/virtual handles retain the historical preimage DELETE sweep before
    // replacements in each source transaction. Other tables' windows do not
    // change that correction, and every group shares the caller's SQL COMMIT.
    if !weak.is_empty() {
        cursor = start;
        while let Some(ts) = pipeline.store.next_stamp(cursor, end).await? {
            sql_batch::stream_selected(
                down,
                tables,
                jobs,
                pipeline,
                ts,
                control,
                pd,
                Some(&weak),
                false,
            )
            .await?;
            cursor = ts;
        }
    }
    control.sink_batch_bytes = prior_bytes.saturating_add(size);
    Ok(total)
}

#[cfg(test)]
mod schema_version_tests {
    //! Reference event identities through the actual sorter, DDL window and physical-table grouper.
    use super::*;
    use crate::sorter;
    use serde_json::{json, Value};
    use std::collections::{BTreeMap, BTreeSet};

    #[test]
    fn planned_rows_charge_owned_buffers_and_preserve_commit_order() {
        let mut cache = PlannedRows::default();
        for commit_ts in [10, 10, 12] {
            let row = Raw {
                commit_ts,
                value: vec![0; 16],
                ..Default::default()
            };
            assert!(cache.push(row, Plan::ORIGINAL, 4096));
        }
        assert_eq!(cache.first(), Some(10));
        cache.rows.pop_front();
        cache.rows.pop_front();
        assert_eq!(cache.first(), Some(12));
        let wide = Raw {
            old_value: Vec::with_capacity(4096),
            ..Default::default()
        };
        assert!(!cache.push(wide, Plan::ORIGINAL, 4096));
        assert_eq!(cache.rows.len(), 1);
    }

    fn cases() -> Vec<Value> {
        serde_json::from_str(include_str!(
            "../../../../tests/fixtures/batch-sql-original.json"
        ))
        .unwrap()
    }

    fn table(event: &Value) -> Table {
        let mut schema = event["table_info"].clone();
        // The conversion omits UpdateTS. Restore the separately observed
        // getter into the normal TiDB metadata field used by Rust snapshots.
        assert_eq!(schema["update_timestamp"], 0);
        schema["update_timestamp"] = event["update_ts"].clone();
        Table::from_value(
            &schema,
            event["schema"].as_str().unwrap(),
            event["table"].as_str().unwrap(),
        )
        .unwrap()
    }

    fn version(table: &Table) -> u64 {
        serde_json::from_str::<Value>(&table.fingerprint).unwrap()["update_timestamp"]
            .as_u64()
            .unwrap()
    }

    fn key(id: i64, handle: i64) -> Vec<u8> {
        let mut key = b"t".to_vec();
        key.extend_from_slice(&((id as u64) ^ (1 << 63)).to_be_bytes());
        key.extend_from_slice(b"_r");
        key.extend_from_slice(&((handle as u64) ^ (1 << 63)).to_be_bytes());
        key
    }

    // These opaque records exercise ordering and membership only, not KV mounting.
    // start_ts tags the original event identity; commit TSO and record key are the
    // observed inputs. DDL markers model the caller's schema-install boundary.
    async fn partition(events: &[Value]) -> BTreeMap<i64, Vec<(u64, Vec<usize>)>> {
        let root =
            std::env::temp_dir().join(format!("ticdc-version-groups-{}", uuid::Uuid::new_v4()));
        let mut store = sorter::Store::open(
            &root,
            "schema-version-groups",
            sorter::Spec {
                memory_quota_bytes: 1 << 20,
                disk_quota_bytes: 8 << 20,
            },
            Default::default(),
        )
        .await
        .unwrap();
        let mut active = Vec::<Table>::new();
        let mut snapshots = BTreeSet::new();
        let mut barriers = BTreeMap::<u64, Vec<Table>>::new();
        let marker = events
            .iter()
            .map(|e| e["table_id"].as_i64().unwrap())
            .max()
            .unwrap_or(0)
            + 1;
        let upper = events
            .iter()
            .map(|e| e["commit"].as_u64().unwrap())
            .max()
            .unwrap_or(0);
        for (index, event) in events.iter().enumerate() {
            let table = table(event);
            let update = version(&table);
            let commit = event["commit"].as_u64().unwrap();
            assert!(update > 0 && commit > update);
            if snapshots.insert((table.id, update)) {
                if active.iter().any(|previous| previous.id == table.id) {
                    barriers.entry(update).or_default().push(table);
                } else {
                    active.push(table);
                }
            }
            assert_eq!(event["rows"].as_array().unwrap().len(), 1);
            assert_eq!(event["rows"][0]["kind"], 1);
            store
                .committed(&Raw {
                    key: key(
                        event["table_id"].as_i64().unwrap(),
                        event["rows"][0]["after"][0]["value"].as_i64().unwrap(),
                    ),
                    start_ts: index as u64 + 1,
                    commit_ts: commit,
                    r#type: crate::cdcpb::event::LogType::Committed as i32,
                    op_type: 1,
                    ..Default::default()
                })
                .await
                .unwrap();
        }
        for ts in barriers.keys() {
            store
                .committed(&Raw {
                    key: key(marker, 0),
                    commit_ts: *ts,
                    start_ts: 0,
                    r#type: crate::cdcpb::event::LogType::Committed as i32,
                    op_type: 1,
                    ..Default::default()
                })
                .await
                .unwrap();
        }
        let mut result = BTreeMap::<i64, Vec<(u64, Vec<usize>)>>::new();
        let mut seen = BTreeSet::new();
        while let Some(first) = store.first(upper).await.unwrap() {
            if let Some(next) = barriers.remove(&first) {
                let records = store.batch(first, &[], None).await.unwrap();
                assert_eq!(records.len(), 1);
                assert_eq!(records[0].key, key(marker, 0));
                for table in next {
                    let slot = active
                        .iter_mut()
                        .find(|previous| previous.id == table.id)
                        .unwrap();
                    assert!(version(slot) < version(&table));
                    *slot = table;
                }
                store.acknowledge(first).await.unwrap();
                continue;
            }
            let tables = active.iter().collect::<Vec<_>>();
            let end = crate::sql_compaction::batch_end(&tables, first, upper, &mut store)
                .await
                .unwrap();
            assert!(end >= first);
            let mut cursor = first - 1;
            while let Some(ts) = store.next_stamp(cursor, end).await.unwrap() {
                let mut after = Vec::new();
                loop {
                    let records = store.batch(ts, &after, None).await.unwrap();
                    if records.is_empty() {
                        break;
                    }
                    after = records.last().unwrap().key.clone();
                    for row in records {
                        let index = Table::record_table_index(tables.iter().copied());
                        let (index, physical) = group(&index, &row).unwrap();
                        let table = tables[index];
                        assert_eq!(physical, table.id);
                        let original: usize = (row.start_ts - 1).try_into().unwrap();
                        assert!(seen.insert(original));
                        assert_eq!(events[original]["table_id"], physical);
                        assert_eq!(events[original]["update_ts"], version(table));
                        let groups = result.entry(table.id).or_default();
                        if groups
                            .last()
                            .is_none_or(|(previous, _)| *previous != version(table))
                        {
                            groups.push((version(table), Vec::new()));
                        }
                        groups.last_mut().unwrap().1.push(original);
                    }
                }
                cursor = ts;
            }
            store.acknowledge(end).await.unwrap();
        }
        assert_eq!(seen, (0..events.len()).collect());
        assert!(barriers.is_empty());
        drop(store);
        std::fs::remove_dir_all(root).unwrap();
        result
    }

    fn identities(groups: &BTreeMap<i64, Vec<(u64, Vec<usize>)>>) -> Value {
        json!(groups
            .iter()
            .map(|(table, versions)| (
                table.to_string(),
                versions
                    .iter()
                    .map(|(_, events)| events.clone())
                    .collect::<Vec<_>>()
            ))
            .collect::<BTreeMap<_, _>>())
    }

    fn literal(value: &Value) -> String {
        match value["type"].as_str().unwrap() {
            "int64" => value["value"].as_i64().unwrap().to_string(),
            "string" => crate::codec::hex_literal(value["value"].as_str().unwrap().as_bytes()),
            other => panic!("unexpected original version operand: {other}"),
        }
    }

    fn prepare(events: &[Value], indices: &[usize], table: &Table, spec: &Spec) -> Vec<Prepared> {
        let events = indices
            .iter()
            .map(|index| {
                let event = &events[*index];
                let values = event["rows"][0]["after"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(literal)
                    .collect::<Vec<_>>();
                let keys = table.key_literals(&values).unwrap();
                Event {
                    commit: event["commit"].as_u64().unwrap(),
                    replicating: event["replicating"].as_u64().unwrap(),
                    rows: vec![Change {
                        kind: Kind::Insert,
                        before: Vec::new(),
                        after: table.compaction_key(&keys).unwrap(),
                        row: Row {
                            keys: Vec::new(),
                            values,
                            audit: None,
                        },
                    }],
                }
            })
            .collect();
        crate::sql_compaction::prepare(events, table, spec, false, false, Some(true)).unwrap()
    }

    #[tokio::test]
    async fn original_group_events_by_table_with_schema_boundaries() {
        let cases = cases()
            .into_iter()
            .filter(|case| case["operation"] == "group")
            .collect::<Vec<_>>();
        assert_eq!(cases.len(), 5);
        for case in cases {
            let groups = partition(case["events"].as_array().unwrap()).await;
            assert_eq!(identities(&groups), case["groups"], "{}", case["test"]);
            for versions in groups.values() {
                assert!(versions.windows(2).all(|pair| pair[0].0 < pair[1].0));
            }
            println!(
                "PINNED_VERSION_GROUP {}",
                json!({"test":case["test"],"groups":identities(&groups),"completed":true})
            );
        }
    }

    #[tokio::test]
    async fn original_mixed_table_versions_fail_then_prepare_separate_commands() {
        let cases = cases()
            .into_iter()
            .filter(|case| case["test"] == "TestGenerateBatchSQLWithDifferentTableVersion")
            .collect::<Vec<_>>();
        assert_eq!(cases.len(), 2);
        let batch = cases
            .iter()
            .find(|case| case["operation"] == "batch")
            .unwrap();
        assert_eq!(batch["panicked"], true);
        let ready = cases
            .iter()
            .find(|case| case["operation"] == "prepare")
            .unwrap();
        assert_eq!(ready["non_nil"], true);
        assert_eq!(ready["error"], "<nil>");
        assert_eq!(batch["events"], ready["events"]);
        let events = ready["events"].as_array().unwrap();
        let spec = Spec {
            max_rows: 10,
            ..Default::default()
        };
        let original = table(&events[0]);
        let mixed = prepare(
            events,
            &(0..events.len()).collect::<Vec<_>>(),
            &original,
            &spec,
        );
        assert_eq!(mixed.len(), 1);
        let mixed = mixed[0]
            .rows
            .iter()
            .map(|change| change.row.clone())
            .collect::<Vec<_>>();
        let error = sql_batch::statement_using(
            &original,
            &mixed,
            Kind::Insert,
            false,
            true,
            &mut |_, _| Ok("?".into()),
        )
        .unwrap_err();
        assert!(format!("{error:#}").contains("row value count mismatch"));
        let groups = partition(events).await;
        assert_eq!(identities(&groups), json!({"112":[[0,1],[2,3]]}));
        let expected = ready["commands"].as_array().unwrap();
        let mut commands = Vec::new();
        for versions in groups.values() {
            for (_, indices) in versions {
                let table = table(&events[indices[0]]);
                let prepared = prepare(events, indices, &table, &spec);
                assert_eq!(prepared.len(), 1);
                assert!(!prepared[0].normal && !prepared[0].safe);
                assert!(prepared[0]
                    .rows
                    .iter()
                    .all(|change| change.kind == Kind::Insert));
                let rows = prepared[0]
                    .rows
                    .iter()
                    .map(|change| change.row.clone())
                    .collect::<Vec<_>>();
                let mut arguments = Vec::new();
                let sql = sql_batch::statement_using(
                    &table,
                    &rows,
                    Kind::Insert,
                    false,
                    true,
                    &mut |_, value| {
                        arguments.push(value.to_owned());
                        Ok("?".into())
                    },
                )
                .unwrap();
                commands.push(json!({"sql":sql,"kind":1,"literal_arguments":arguments}));
            }
        }
        assert_eq!(commands.len(), expected.len());
        for (actual, expected) in commands.iter().zip(expected) {
            assert_eq!(actual["sql"], expected["sql"]);
            assert_eq!(actual["kind"], expected["kind"]);
            assert_eq!(
                actual["literal_arguments"],
                json!(expected["args"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(literal)
                    .collect::<Vec<_>>())
            );
        }
        println!(
            "PINNED_VERSION_COMMAND {}",
            json!({"test":ready["test"],"mixed_rejected":true,"commands":commands,"completed":true})
        );
    }
}
