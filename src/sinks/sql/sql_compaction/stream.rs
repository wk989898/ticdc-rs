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
pub(crate) struct PlannedRows {
    rows: VecDeque<(Raw, Plan)>,
    bytes: usize,
}

impl PlannedRows {
    // Only a new local span can use this shortcut. A retry reopens the
    // immutable input and evaluates the normal planning path. Filtered rows,
    // checksum checks and receipt-based selection always use that path.
    pub(crate) fn for_inserts(control: &Control) -> Option<Self> {
        (control.sql_batch.enabled
            && control.event_filter.spec.is_default()
            && !control.integrity.enabled()
            && !control.recovery.legacy_commits)
            .then(Self::default)
    }

    pub(crate) fn keep_insert(&mut self, row: Raw, control: &Control) -> bool {
        row.op_type == 1
            && row.old_value.is_empty()
            && !row.value.is_empty()
            && control.recovery.accepts(&row)
            && self.push(
                row,
                Plan::ORIGINAL,
                control.sorter.memory_quota_bytes as usize / 16,
            )
    }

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

fn decode_change(row: &Raw, table: &Table) -> Result<Change> {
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
        table.compaction_key_from_values(&values)?
    };
    Ok(Change {
        kind,
        before,
        after,
        row: Row {
            keys,
            values,
            audit: None,
        },
    })
}

async fn change(
    row: &Raw,
    table: &Table,
    source: &mut Option<MySqlConnection>,
    control: &Control,
) -> Result<Change> {
    let mut change = decode_change(row, table)?;
    if change.kind != Kind::Delete && !table.audit.is_empty() {
        if source.is_none() {
            let mut connection = control.connect_upstream().await?;
            crate::configure_session(&mut connection).await?;
            *source = Some(connection);
        }
        change.row.audit = audit::at_row(source.as_mut().unwrap(), table, row).await?;
    }
    Ok(change)
}

fn decode_insert(row: &Raw, table: &Table, remaining: &mut usize) -> Option<Change> {
    if row.value.len() > *remaining {
        return None;
    }
    let change = decode_change(row, table).ok()?;
    let cost = 2 * std::mem::size_of::<Change>()
        + change.after.capacity()
        + change.row.values.capacity() * std::mem::size_of::<String>()
        + change
            .row
            .values
            .iter()
            .map(String::capacity)
            .sum::<usize>();
    *remaining = remaining.checked_sub(cost)?;
    Some(change)
}

// Decode a contiguous prefix without consuming its source rows. The regular
// event loop still owns transaction grouping, compaction, and oversized rows.
// Stop on decode errors so that the foreground path reports them in order.
async fn decode_inserts(
    cache: &PlannedRows,
    table: &Table,
    mut remaining: usize,
) -> VecDeque<Change> {
    let mut ready = VecDeque::new();
    for (row, _) in &cache.rows {
        let Some(change) = decode_insert(row, table, &mut remaining) else {
            break;
        };
        ready.push_back(change);
        if ready.len() % 256 == 0 {
            tokio::task::yield_now().await;
        }
    }
    ready
}

// Match prepare()'s greedy packing of whole events. Look at most one
// row beyond the limit, even when a source transaction is very large.
fn insert_window_end(cache: &PlannedRows, start: usize, limit: usize) -> Option<usize> {
    let mut end = start;
    while end < cache.rows.len() && end - start < limit {
        let first = &cache.rows[end].0;
        let mut next = end + 1;
        while let Some((row, _)) = cache.rows.get(next) {
            if (row.commit_ts, row.start_ts) != (first.commit_ts, first.start_ts) {
                break;
            }
            if next - start == limit {
                return (end > start).then_some(end);
            }
            next += 1;
        }
        end = next;
    }
    (end > start).then_some(end)
}

fn commit_boundary(cache: &PlannedRows, end: usize) -> bool {
    end == cache.rows.len() || cache.rows[end - 1].0.commit_ts != cache.rows[end].0.commit_ts
}

struct InsertBatch {
    count: usize,
    commands: Vec<crate::sql_transport::Command>,
}

// The caller already bounded this window by whole source events. A
// single event retains source order. Multi-event windows need safe-mode
// hash order or ordinary duplicate checks. Return to the foreground on
// collisions so it can reconstruct the original event boundaries.
fn insert_rows(changes: Vec<Change>, single: bool, safe: bool) -> Option<Vec<Row>> {
    let changes = if single {
        changes
    } else if safe {
        match super::safe(changes).ok()? {
            super::Compacted::Rows(rows) => rows,
            super::Compacted::Collision(_) => return None,
        }
    } else {
        let mut keys = std::collections::HashSet::with_capacity(changes.len());
        if !changes.iter().all(|c| keys.insert(c.after.as_slice())) {
            return None;
        }
        changes
    };
    Some(changes.into_iter().map(|change| change.row).collect())
}

// Read without consuming. On an unsupported shape, a rendering error or
// budget exhaustion, the foreground loop still owns the untouched input.
async fn render_inserts(
    cache: &PlannedRows,
    table: &Table,
    spec: &Spec,
    replicating: u64,
    forced: bool,
    error_safe: bool,
    mut decode_budget: usize,
) -> Option<InsertBatch> {
    let mut commands = Vec::new();
    let mut remaining = 4usize << 20;
    let mut complete = (0, 0);
    let mut start = 0;
    let mut since_yield = 0;
    // Release decoded rows after each window. The next request only needs
    // the SQL commands, not the entire decoded prefix alongside them.
    'windows: while let Some(end) = insert_window_end(cache, start, spec.max_rows) {
        let first = &cache.rows[start].0;
        let mut single = true;
        let safe = forced || error_safe || first.commit_ts < replicating;
        let mut changes = Vec::with_capacity((end - start).min(256));
        for (row, _) in cache.rows.range(start..end) {
            let Some(change) = decode_insert(row, table, &mut decode_budget) else {
                break 'windows;
            };
            single &= (first.commit_ts, first.start_ts) == (row.commit_ts, row.start_ts);
            changes.push(change);
            since_yield += 1;
            if since_yield == 256 {
                tokio::task::yield_now().await;
                since_yield = 0;
            }
        }
        let Some(rows) = insert_rows(changes, single, safe) else {
            break;
        };
        let cmd = crate::sql_transport::Command::grouped(
            table,
            &rows,
            Kind::Insert,
            safe,
            spec.where_v2,
            false,
        )
        .ok()?;
        let Some(left) = remaining.checked_sub(cmd.bytes()) else {
            break;
        };
        remaining = left;
        commands.push(cmd);
        // One commit TSO can span multiple windows with different start
        // TSOs. Only advance the resumable prefix after its last event.
        if commit_boundary(cache, end) {
            complete = (end, commands.len());
        }
        start = end;
    }
    let (count, keep) = complete;
    commands.truncate(keep);
    (count > 0).then_some(InsertBatch { count, commands })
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
    let mut planned = control.sql_writer.local_inserts.take();
    let original_inserts = planned.is_some();
    let mut scan = crate::sorter::ScanWindow::new(Some(start), end);
    let mut total = 0;
    let mut size = 0u64;
    let prior_bytes = control.sink_batch_bytes;
    let mut observe = |key: Group, row: &Raw, plan: Plan, replicating: u64, synced_ts: &mut u64| {
        size = size.saturating_add(crate::sql_writer::raw_kv_size(row));
        *synced_ts = (*synced_ts).max(row.commit_ts);
        let summary = summaries.entry(key).or_default();
        summary.count += plan.count();
        total += plan.count();
        let mode = row.commit_ts > replicating;
        summary.mixed |= summary.mode.is_some_and(|previous| previous != mode);
        summary.mode = Some(mode);
    };
    if let Some(cache) = &planned {
        for (row, plan) in &cache.rows {
            let key = group(&index, row)?;
            observe(
                key,
                row,
                *plan,
                stamp(control, tables[key.0]),
                &mut control.synced_ts,
            );
        }
    } else {
        planned = Some(PlannedRows::default());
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
                observe(
                    key,
                    &row,
                    plan,
                    stamp(control, tables[key.0]),
                    &mut control.synced_ts,
                );
                if let Some(cache) = &mut planned {
                    if !cache.push(row, plan, budget) {
                        planned = None;
                    }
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
    // Only local, unfiltered pure inserts on one physical table have a
    // one-to-one correspondence between the raw cache and emitted changes.
    let decode_table = if original_inserts && summaries.len() == 1 && weak.is_empty() {
        let &(i, _) = summaries.keys().next().unwrap();
        tables[i].audit.is_empty().then_some(tables[i])
    } else {
        None
    };
    // A single writer owns the connection and the transaction. While it
    // waits for the previous request, build the next text commands using
    // the same grouping, collision handling and safe-mode decisions.
    if let (Some(table), Some(cache)) = (decode_table, &mut planned) {
        let eligible =
            strong.values().next() == Some(&true) && !preserve_events(table, &control.event_filter);
        while eligible && cache.rows.len() >= 2048 && control.sql_transport.can_render_inserts() {
            control
                .maintain(pd, &pipeline.feed, pipeline.checkpoint)
                .await?;
            if control.stopped() {
                return Err(Stopped.into());
            }
            // The first request has no preceding network wait to hide its
            // preparation. Start long replays with a smaller prefix.
            let decode_budget = if cursor == start && cache.rows.len() >= 16_384 {
                1 << 20
            } else {
                4 << 20
            };
            let next = render_inserts(
                cache,
                table,
                &spec,
                stamp(control, table),
                control.safe_mode,
                control.sql_writer.safe(false, 0, 0),
                decode_budget,
            );
            let (sent, batch) = tokio::join!(biased; control.sql_transport.flush(down), next);
            sent?;
            let Some(batch) = batch else { break };
            for command in batch.commands {
                control.sql_transport.enqueue(down, command).await?;
            }
            cursor = cache.rows[batch.count - 1].0.commit_ts;
            cache.rows.drain(..batch.count);
        }
    }
    let mut decoded = VecDeque::new();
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
        if let (Some(table), Some(cache)) = (decode_table, &planned) {
            let available = control.sql_transport.decode_ahead_budget();
            if available > 0 && decoded.is_empty() && cache.rows.len() >= 2048 {
                // Poll the only SQL writer first. Await its full response
                // even if speculative decoding stops early. No extra COMMIT.
                let (sent, ready) = tokio::join!(
                    biased;
                    control.sql_transport.flush(down),
                    decode_inserts(cache, table, available),
                );
                sent?;
                decoded = ready;
            }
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
                        // Decoded output can overflow the planning budget
                        // even when all validated raw inserts fit in memory.
                        None if original_inserts => Plan::ORIGINAL,
                        None => Plan::from_bits(
                            pipeline
                                .store
                                .delivery_plan(&row)
                                .await?
                                .context("missing compaction delivery plan")?,
                        )?,
                    };
                    if let Some(part) = plan.emitted(&row, false) {
                        let change = match decoded.pop_front() {
                            Some(change) => change,
                            None => change(&part, tables[key.0], &mut source, control).await?,
                        };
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
            decoded = VecDeque::new();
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
    fn rendering_prefix_never_splits_a_commit_or_an_open_window() {
        let mut cache = PlannedRows::default();
        for (commit, rows) in [(10, 3), (20, 2), (30, 2), (40, 2), (50, 1)] {
            for _ in 0..rows {
                cache.rows.push_back((
                    Raw {
                        commit_ts: commit,
                        start_ts: commit - 1,
                        ..Default::default()
                    },
                    Plan::ORIGINAL,
                ));
            }
        }
        // Windows of at most four rows contain 3, 2+2, and 2+1 rows.
        assert_eq!(insert_window_end(&cache, 0, 4), Some(3));
        assert_eq!(insert_window_end(&cache, 3, 4), Some(7));
        assert_eq!(insert_window_end(&cache, 7, 4), Some(10));
        assert_eq!(insert_window_end(&cache, 10, 4), None);
        assert_eq!(insert_window_end(&cache, 0, 2), None);
        assert!(commit_boundary(&cache, 7));
        // Two distinct transactions share the commit at the 7-row
        // window boundary. A short prefix cannot resume halfway through it.
        for i in 5..7 {
            cache.rows[i].0.start_ts = 28;
        }
        for i in 7..9 {
            cache.rows[i].0.commit_ts = 30;
            cache.rows[i].0.start_ts = 29;
        }
        assert!(commit_boundary(&cache, 3));
        assert!(!commit_boundary(&cache, 7));
        assert!(commit_boundary(&cache, 10));
    }

    #[tokio::test]
    async fn decode_ahead_preserves_input_and_stops_at_the_first_error() -> Result<()> {
        let table = Table::from_value(
            &json!({
                "id":120,"pk_is_handle":true,"cols":[
                    {"id":1,"state":5,"name":{"O":"id","L":"id"},"type":{"Tp":3,"Flag":3}},
                    {"id":2,"state":5,"name":{"O":"v","L":"v"},"type":{"Tp":3,"Flag":1}}
                ]
            }),
            "test",
            "items",
        )?;
        let mut cache = PlannedRows::default();
        let (_stop, control) = Control::new(String::new());
        for i in 1..=260 {
            let row = Raw {
                key: key(120, i),
                value: if i == 259 {
                    vec![0x80]
                } else {
                    vec![0x80, 0, 1, 0, 0, 0, 2, 1, 0, 42]
                },
                op_type: 1,
                start_ts: i as u64,
                commit_ts: i as u64 + 1,
                ..Default::default()
            };
            assert!(cache.keep_insert(row, &control));
        }
        assert!(decode_inserts(&cache, &table, 16).await.is_empty());
        let few = decode_inserts(&cache, &table, 1024).await;
        assert!(!few.is_empty() && few.len() < 258);
        let changes = decode_inserts(&cache, &table, 4 << 20).await;
        assert_eq!(changes.len(), 258);
        for (i, change) in changes.iter().enumerate() {
            assert_eq!(change.kind, Kind::Insert);
            assert_eq!(change.row.values, [(i + 1).to_string(), "42".to_owned()]);
            assert_eq!(change.after, format!("{}\0", i + 1).as_bytes());
        }
        assert_eq!(cache.rows.len(), 260);
        assert_eq!(cache.first(), Some(2));
        assert!(decode_change(&cache.rows[258].0, &table).is_err());

        let batch = render_inserts(&cache, &table, &Spec::default(), 300, false, false, 4 << 20)
            .await
            .expect("first complete window");
        assert_eq!(batch.count, 256);
        assert_eq!(batch.commands.len(), 1);
        assert_eq!(cache.rows.len(), 260);
        // Four source transactions with the same commit TSO. The first
        // three fill one window and the fourth starts the next. Only the
        // complete commit may be consumed, with both statements intact.
        let mut tied = PlannedRows::default();
        for (index, (raw, _)) in cache.rows.iter().take(12).enumerate() {
            let mut raw = raw.clone();
            raw.commit_ts = 20;
            raw.start_ts = 10 + (index / 3) as u64;
            assert!(tied.keep_insert(raw, &control));
        }
        let spec = Spec {
            max_rows: 9,
            ..Default::default()
        };
        let mut remaining = 4 << 20;
        for (row, _) in tied.rows.iter().take(9) {
            decode_insert(row, &table, &mut remaining).unwrap();
        }
        let budget = (4 << 20) - remaining;
        assert!(
            render_inserts(&tied, &table, &spec, 30, false, false, budget)
                .await
                .is_none()
        );
        // The first window now ends at a distinct commit. The incomplete
        // second window must not add a command or consume any of its rows.
        for i in 9..12 {
            tied.rows[i].0.commit_ts = 21;
        }
        let prefix = render_inserts(&tied, &table, &spec, 30, false, false, budget)
            .await
            .unwrap();
        assert_eq!((prefix.count, prefix.commands.len()), (9, 1));
        for i in 9..12 {
            tied.rows[i].0.commit_ts = 20;
        }
        let ready = render_inserts(&tied, &table, &spec, 30, false, false, 4 << 20)
            .await
            .expect("all transactions with one commit TSO");
        assert_eq!(ready.count, 12);
        assert_eq!(ready.commands.len(), 2);
        assert_eq!(tied.rows.len(), 12);
        cache.rows.drain(..batch.count);
        assert!(
            render_inserts(&cache, &table, &Spec::default(), 300, false, false, 4 << 20)
                .await
                .is_none()
        );
        assert_eq!(cache.first(), Some(258));
        Ok(())
    }

    #[test]
    fn speculative_inserts_preserve_order_and_defer_ambiguous_windows() {
        let insert = |key: &str| Change {
            kind: Kind::Insert,
            before: Vec::new(),
            after: key.as_bytes().to_vec(),
            row: Row {
                keys: Vec::new(),
                values: vec![key.to_owned()],
                audit: None,
            },
        };
        for safe in [true, false] {
            assert!(insert_rows(vec![insert("a"), insert("a")], false, safe).is_none());
        }
        let collision = || vec![insert("costarring"), insert("liquid")];
        assert!(insert_rows(collision(), false, true).is_none());
        for (single, safe) in [(false, false), (true, true)] {
            let rows = insert_rows(collision(), single, safe).unwrap();
            assert_eq!(rows[0].values, ["costarring"]);
            assert_eq!(rows[1].values, ["liquid"]);
        }
    }

    #[test]
    fn local_insert_reuse_requires_unfiltered_rows_within_budget() {
        let (_stop, mut control) = Control::new(String::new());
        control.sql_batch.enabled = true;
        control.sorter.memory_quota_bytes = 65536;
        let row = Raw {
            op_type: 1,
            value: vec![1],
            start_ts: 5,
            commit_ts: 10,
            ..Default::default()
        };
        let mut cache = PlannedRows::for_inserts(&control).unwrap();
        assert!(cache.keep_insert(row.clone(), &control));
        for other in [
            Raw {
                op_type: 2,
                ..row.clone()
            },
            Raw {
                old_value: vec![2],
                ..row.clone()
            },
            Raw {
                value: vec![],
                ..row.clone()
            },
            Raw {
                value: vec![1; 4096],
                ..row
            },
        ] {
            assert!(!cache.keep_insert(other, &control));
        }
        assert_eq!(cache.rows.len(), 1);

        control.recovery.legacy_commits = true;
        assert!(PlannedRows::for_inserts(&control).is_none());
        control.recovery.legacy_commits = false;
        control.event_filter.spec.ignore_txn_start_ts.push(5);
        assert!(PlannedRows::for_inserts(&control).is_none());
        control.event_filter.spec.ignore_txn_start_ts.clear();
        control.integrity.integrity_check_level = "correctness".into();
        assert!(PlannedRows::for_inserts(&control).is_none());
        control.integrity.integrity_check_level.clear();
        control.sql_batch.enabled = false;
        assert!(PlannedRows::for_inserts(&control).is_none());
    }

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
