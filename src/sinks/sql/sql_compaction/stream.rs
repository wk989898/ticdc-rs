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
use std::collections::{BTreeMap, HashMap};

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
    let mut cursor = start;
    let mut total = 0;
    let mut size = 0u64;
    let prior_bytes = control.sink_batch_bytes;
    while let Some(ts) = pipeline.store.next_stamp(cursor, end).await? {
        let mut after = Vec::new();
        loop {
            if control.stopped() {
                return Err(Stopped.into());
            }
            control
                .maintain(pd, &pipeline.feed, pipeline.checkpoint)
                .await?;
            let rows = pipeline.store.batch(ts, &after, None).await?;
            if rows.is_empty() {
                break;
            }
            after = rows.last().unwrap().key.clone();
            let mut routed = Vec::with_capacity(rows.len());
            let mut groups = Vec::with_capacity(rows.len());
            for row in &rows {
                if row.key.starts_with(&jobs.prefix) || !control.recovery.accepts(row) {
                    continue;
                }
                let key = group(&index, row)?;
                groups.push(key);
                routed.push((tables[key.0], row));
            }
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
            for ((key, (table, row)), plan) in groups.into_iter().zip(routed).zip(plans) {
                if plan.is_empty() {
                    continue;
                }
                size = size.saturating_add(crate::sql_writer::raw_kv_size(row));
                control.synced_ts = control.synced_ts.max(row.commit_ts);
                let summary = summaries.entry(key).or_default();
                summary.count += plan.count();
                total += plan.count();
                let mode = row.commit_ts > stamp(control, table);
                summary.mixed |= summary.mode.is_some_and(|previous| previous != mode);
                summary.mode = Some(mode);
            }
        }
        cursor = ts;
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
    let budget = control.sorter.memory_quota_bytes as usize / 16;
    let mut windows = BTreeMap::<Group, Window>::new();
    let mut held = 0usize;
    let mut source = None;
    cursor = start;
    while !strong.is_empty() {
        let Some(ts) = pipeline.store.next_stamp(cursor, end).await? else {
            break;
        };
        control
            .maintain(pd, &pipeline.feed, pipeline.checkpoint)
            .await?;
        if control.stopped() {
            return Err(Stopped.into());
        }
        let (rows, raw_bytes) = pipeline.store.transaction_size(ts).await?;
        let mut events = BTreeMap::<(Group, u64), Event>::new();
        let mut needed = 0usize;
        let mut bounded =
            raw_bytes.saturating_add(rows.saturating_mul(std::mem::size_of::<Raw>())) <= budget;
        if bounded {
            let mut after = Vec::new();
            let mut delayed = Vec::new();
            loop {
                control
                    .maintain(pd, &pipeline.feed, pipeline.checkpoint)
                    .await?;
                let rows = pipeline.store.batch(ts, &after, None).await?;
                if rows.is_empty() {
                    break;
                }
                after = rows.last().unwrap().key.clone();
                for row in rows {
                    if row.key.starts_with(&jobs.prefix) || !control.recovery.accepts(&row) {
                        continue;
                    }
                    let key = group(&index, &row)?;
                    if !strong.contains_key(&key.1) {
                        continue;
                    }
                    let plan = Plan::from_bits(
                        pipeline
                            .store
                            .delivery_plan(&row)
                            .await?
                            .context("missing compaction delivery plan")?,
                    )?;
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
#[path = "stream/pinned_go_version_tests.rs"]
mod pinned_go_version_tests;
