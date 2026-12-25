//! Native single-event SQL grouping. Source delivery plans precede this layer.
use crate::{
    audit,
    codec::{Column, Table},
};
use anyhow::{ensure, Context, Result};
use serde_json::Value;

mod model;
pub(crate) use model::CachedTable;
pub(crate) mod ordered_validation;

const OPTIONS: [(&str, &str); 4] = [
    ("max-txn-row", "max_txn_row"),
    ("max-multi-update-row", "max_multi_update_row_count"),
    ("max-multi-update-row-size", "max_multi_update_row_size"),
    ("batch-dml-enable", "enable_batch_dml"),
];
pub(crate) fn option(name: &str) -> bool {
    OPTIONS.iter().any(|(key, _)| *key == name)
        || crate::sql_transport::option(name)
        || crate::sql_timeout::option(name)
        || name == "where-clause"
        || name.starts_with("__ticdc_rs_mysql_")
}
pub(crate) fn native_key(name: &str) -> bool {
    OPTIONS.iter().any(|(_, key)| *key == name)
        || crate::sql_transport::native_key(name)
        || crate::sql_timeout::native_key(name)
        || matches!(name, "ssl_ca" | "ssl_cert" | "ssl_key" | "tidb_txn_mode")
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Spec {
    pub enabled: bool,
    pub max_rows: usize,
    pub max_updates: usize,
    pub update_size: usize,
    pub where_v2: bool,
}
impl Default for Spec {
    fn default() -> Self {
        Self {
            enabled: true,
            max_rows: 256,
            max_updates: 40,
            update_size: 1024,
            where_v2: true,
        }
    }
}
impl Spec {
    pub fn parse(uri: &str) -> Result<Self> {
        let uri = crate::go_uri::Uri::parse(uri)?;
        let mut spec = Self::default();
        for (key, target, cap, zero) in [
            ("max-txn-row", &mut spec.max_rows, 2048, false),
            ("max-multi-update-row", &mut spec.max_updates, 256, false),
            (
                "max-multi-update-row-size",
                &mut spec.update_size,
                8192,
                true,
            ),
        ] {
            let raw = uri.get(key);
            if !raw.is_empty() {
                let value = std::str::from_utf8(raw)?.parse::<i64>()?;
                ensure!(value >= i64::from(!zero), "invalid {key}");
                *target = usize::try_from(value)?.min(cap);
            } else {
                let projected = uri.get(&format!("__ticdc_rs_mysql_{key}"));
                if !projected.is_empty() {
                    let value = std::str::from_utf8(projected)?.parse::<i64>()?;
                    ensure!(value >= i64::from(!zero), "invalid configured {key}");
                    // Native URI parsing clamps values; replica pointer fields
                    // retain their values when the URI does not override them.
                    *target = usize::try_from(value)?;
                }
            }
        }
        spec.enabled = match uri.get("batch-dml-enable") {
            b"" | b"1" | b"t" | b"T" | b"TRUE" | b"true" | b"True" => true,
            b"0" | b"f" | b"F" | b"FALSE" | b"false" | b"False" => false,
            _ => anyhow::bail!("invalid batch-dml-enable boolean"),
        };
        spec.where_v2 = matches!(uri.get("where-clause"), b"" | b"v2");
        Ok(spec)
    }
    pub fn eligible(&self, table: &Table, rows: u64) -> bool {
        self.enabled && rows > 1 && !table.keyless() && !table.virtual_key()
    }
    pub fn limit(&self, kind: Kind) -> usize {
        if kind == Kind::Update {
            self.max_updates
        } else {
            self.max_rows
        }
    }
}
/// Native config merges replica fields first, then nonempty URI values.
pub(crate) fn project(uri: &str, replica: &Value) -> Result<String> {
    let mut url = reqwest::Url::parse(&crate::sql_sink::connection_uri(uri)?)?;
    let raw = crate::go_uri::Uri::parse(uri)?;
    if raw.get("safe-mode").is_empty() && replica["sink"]["safe_mode"] == true {
        url.query_pairs_mut().append_pair("safe-mode", "true");
    }
    crate::sql_tls::project(&mut url, &raw, replica)?;
    crate::sql_sink::project_transaction_mode(&mut url, &raw, replica)?;
    for (key, field) in OPTIONS {
        if raw.get(key).is_empty() {
            let value = &replica["sink"]["mysql_config"][field];
            if !value.is_null() {
                let projected = if key == "batch-dml-enable" {
                    key.to_owned()
                } else {
                    format!("__ticdc_rs_mysql_{key}")
                };
                url.query_pairs_mut()
                    .append_pair(&projected, &value.to_string());
            }
        }
    }
    crate::sql_transport::project(&mut url, &raw, replica);
    crate::sql_timeout::project(&mut url, &raw, replica)?;
    Spec::parse(url.as_str())?;
    crate::sql_transport::Spec::parse(url.as_str())?;
    crate::sql_timeout::Spec::parse(url.as_str())?;
    Ok(url.into())
}
pub(crate) fn update_uri(old: &str, new: &str, replica: &Value) -> Result<String> {
    ensure!(
        crate::sql_sink::is_sql(old) && crate::sql_sink::is_sql(new),
        "changing sink backend is not yet implemented"
    );
    let old = project(old, replica)?;
    let new = project(new, replica)?;
    ensure!(
        crate::sql_sink::driver_uri(&old)? == crate::sql_sink::driver_uri(&new)?,
        "moving an existing SQL baseline to another connection is not yet implemented"
    );
    crate::sql_sink::check_server_timezone(&new)?;
    Ok(new)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Kind {
    Delete,
    Update,
    Insert,
}
#[derive(Clone)]
pub(crate) struct Row {
    pub keys: Vec<String>,
    pub values: Vec<String>,
    pub audit: Option<audit::Values>,
}
impl Row {
    pub fn bytes(&self, table: &Table, kind: Kind) -> usize {
        let keys = self.keys.iter().map(String::len).sum::<usize>();
        let values = self.values.iter().map(String::len).sum::<usize>();
        let audit = self.audit.as_ref().map_or(0, |values| {
            values
                .iter()
                .map(|(_, value)| value.to_string().len())
                .sum::<usize>()
        });
        std::mem::size_of::<Row>()
            + (self.values.len() + self.keys.len()) * std::mem::size_of::<String>()
            + values
            + audit
            + keys
                * if kind == Kind::Update {
                    table.columns.len() + 1
                } else {
                    1
                }
    }
}
pub(crate) fn statement(
    table: &Table,
    rows: &[Row],
    kind: Kind,
    safe: bool,
    v2: bool,
) -> Result<String> {
    statement_using(
        table,
        rows,
        kind,
        safe,
        v2,
        &mut |_, value| Ok(value.into()),
    )
}

pub(crate) fn statement_using(
    table: &Table,
    rows: &[Row],
    kind: Kind,
    safe: bool,
    v2: bool,
    render: &mut impl FnMut(&Column, &str) -> Result<String>,
) -> Result<String> {
    model::statement(table, rows, kind, safe, v2, render)
}

pub(crate) struct Buffer {
    pub table: usize,
    pub kind: Kind,
    pub safe: bool,
    pub rows: Vec<Row>,
    pub bytes: usize,
}
pub(crate) async fn tidb(
    down: &mut sqlx::MySqlConnection,
    control: &mut crate::worker::Control,
) -> bool {
    if control.sql_tidb.is_none() {
        // VERSION() may be overridden for MySQL client compatibility. Native
        // CheckIsTiDB treats any function probe error as a non-TiDB backend.
        control.sql_tidb = Some(
            sqlx::query_scalar::<_, String>("SELECT TIDB_VERSION()")
                .fetch_one(down)
                .await
                .is_ok(),
        );
    }
    control.sql_tidb.unwrap()
}
impl Buffer {
    pub fn new(table: usize, kind: Kind, safe: bool) -> Self {
        Self {
            table,
            kind,
            safe,
            rows: Vec::new(),
            bytes: 0,
        }
    }
    pub async fn flush(
        &mut self,
        down: &mut sqlx::MySqlConnection,
        table: &Table,
        spec: &Spec,
        tidb: bool,
        control: &mut crate::worker::Control,
    ) -> Result<()> {
        if self.rows.is_empty() {
            return Ok(());
        }
        // Native groupRowsByType does not set RowChange.approximateDataSize.
        // Hence its size is zero: a positive size limit chooses CASE on TiDB.
        if self.kind == Kind::Update && (!tidb || spec.update_size == 0) {
            for row in &self.rows {
                let command = crate::sql_transport::Command::batch_update(
                    table,
                    &row.values,
                    &row.keys,
                    control.sql_transport.prepared(),
                )?;
                if table.audit.is_empty() {
                    control.sql_transport.enqueue(down, command).await?;
                } else if control.sql_transport.execute(down, command).await? != 0 {
                    audit::verify(down, table, &row.values, row.audit.as_ref()).await?;
                }
            }
        } else {
            log::debug!(
                "SQL batch table={} kind={:?} rows={} safe={}",
                table.target_qualified(),
                self.kind,
                self.rows.len(),
                self.safe
            );
            let command = crate::sql_transport::Command::grouped(
                table,
                &self.rows,
                self.kind,
                self.safe,
                spec.where_v2,
                control.sql_transport.prepared(),
            )?;
            if self.kind != Kind::Delete && !table.audit.is_empty() {
                control.sql_transport.execute(down, command).await?;
            } else {
                control.sql_transport.enqueue(down, command).await?;
            }
            if self.kind != Kind::Delete && !table.audit.is_empty() {
                for row in &self.rows {
                    if self.kind == Kind::Update {
                        let present: i64 = sqlx::query_scalar(&format!(
                            "SELECT COUNT(*) FROM {} WHERE {}",
                            table.target_qualified(),
                            table.predicate(&row.keys)?
                        ))
                        .fetch_one(&mut *down)
                        .await?;
                        if present == 0 {
                            continue;
                        }
                    }
                    audit::verify(down, table, &row.values, row.audit.as_ref()).await?;
                }
            }
        }
        self.rows.clear();
        self.bytes = 0;
        Ok(())
    }
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn stream(
    down: &mut sqlx::MySqlConnection,
    tables: &[&Table],
    jobs: &Table,
    pipeline: &mut crate::pipeline::Pipeline,
    ts: u64,
    control: &mut crate::worker::Control,
    pd: &mut crate::source::Pd,
) -> Result<u64> {
    stream_selected(down, tables, jobs, pipeline, ts, control, pd, None, false).await
}

#[derive(Clone, Copy)]
struct Mode {
    batch: bool,
    sweep: bool,
    safe: bool,
    split_virtual: bool,
}

#[derive(Default)]
struct PhasePlan {
    count: u64,
    delete: bool,
    update: bool,
    insert: bool,
    deferred: bool,
}

impl PhasePlan {
    fn observe(&mut self, row: &crate::cdcpb::event::Row, plan: crate::delivery::Plan) {
        self.count += plan.count();
        if plan.original() {
            match original_phase(row) {
                0 => self.delete = true,
                1 => self.update = true,
                _ => self.insert = true,
            }
        } else {
            self.delete |= plan.has_split_delete();
            self.deferred |= plan.has_deferred();
        }
    }

    fn required(&self, grouped: bool, sweep: bool) -> [bool; 3] {
        if grouped && !sweep {
            [self.delete, self.update, self.insert || self.deferred]
        } else if sweep {
            // Historical keys must be removed before any replacement.
            [
                self.delete || self.update,
                false,
                self.update || self.insert || self.deferred,
            ]
        } else {
            // Ordinary single-row DML runs both halves in the first pass.
            [
                self.delete || self.update || self.insert,
                false,
                self.deferred,
            ]
        }
    }
}

fn original_phase(row: &crate::cdcpb::event::Row) -> usize {
    if row.op_type == 2 {
        0
    } else if row.old_value.is_empty() {
        2
    } else {
        1
    }
}

/// A selected physical table keeps the eligibility of its complete range.
/// Missing tables are handled by the caller's other SQL groups in the same
/// target transaction. None selects all tables with event-local eligibility.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn stream_selected(
    down: &mut sqlx::MySqlConnection,
    tables: &[&Table],
    jobs: &Table,
    pipeline: &mut crate::pipeline::Pipeline,
    ts: u64,
    control: &mut crate::worker::Control,
    pd: &mut crate::source::Pd,
    selected: Option<&std::collections::HashMap<i64, bool>>,
    size_range: bool,
) -> Result<u64> {
    let physical = Table::record_table_index(tables.iter().copied());
    stream_planned(
        down, tables, jobs, pipeline, ts, control, pd, selected, size_range, &physical, None,
    )
    .await
}

/// A complete single-commit page with one immutable decision per raw row.
/// Only the ordered writer can supply this after persisting all decisions.
pub(crate) struct PlannedPage {
    pub rows: Vec<crate::cdcpb::event::Row>,
    pub plans: Vec<crate::delivery::Plan>,
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn stream_planned(
    down: &mut sqlx::MySqlConnection,
    tables: &[&Table],
    jobs: &Table,
    pipeline: &mut crate::pipeline::Pipeline,
    ts: u64,
    control: &mut crate::worker::Control,
    pd: &mut crate::source::Pd,
    selected: Option<&std::collections::HashMap<i64, bool>>,
    size_range: bool,
    physical: &std::collections::HashMap<i64, usize>,
    page: Option<&PlannedPage>,
) -> Result<u64> {
    use std::collections::{HashMap, HashSet};
    let table_index = |row: &crate::cdcpb::event::Row| -> Result<(usize, i64)> {
        let id = Table::record_table_id(&row.key).context("invalid record key")?;
        Ok((
            *physical
                .get(&id)
                .context("row is outside subscribed table spans")?,
            id,
        ))
    };
    let mut size = 0u64;
    let mut plans_by_table = HashMap::<i64, PhasePlan>::new();
    let mut after = Vec::new();
    // Eligibility uses the accepted event length, including both split parts.
    // The decisions are cached before any SQL and are reused by every retry.
    loop {
        if control.stopped() {
            return Err(crate::worker::Stopped.into());
        }
        control
            .maintain(pd, &pipeline.feed, pipeline.checkpoint)
            .await?;
        let fetched;
        let rows = if let Some(page) = page {
            &page.rows
        } else {
            fetched = pipeline.store.batch(ts, &after, None).await?;
            &fetched
        };
        if rows.is_empty() {
            break;
        }
        after = rows.last().unwrap().key.clone();
        let mut routed = Vec::with_capacity(rows.len());
        let mut ids = Vec::with_capacity(rows.len());
        for row in rows {
            if row.key.starts_with(&jobs.prefix) || !control.recovery.accepts(row) {
                continue;
            }
            let (i, id) = table_index(row)?;
            if selected.is_some_and(|groups| !groups.contains_key(&id)) {
                continue;
            }
            ids.push(id);
            routed.push((tables[i], row));
        }
        let planned;
        let plans = if let Some(page) = page {
            ensure!(
                routed.len() == rows.len() && page.plans.len() == rows.len(),
                "incomplete ordered delivery page"
            );
            &page.plans
        } else {
            planned = control
                .event_filter
                .plan_page(
                    &routed,
                    &mut pipeline.store,
                    &control.integrity,
                    &control.upstream,
                    control.output_raw_change_event,
                )
                .await?;
            &planned
        };
        for ((id, (_, row)), &plan) in ids.into_iter().zip(routed).zip(plans) {
            if !plan.is_empty() {
                control.synced_ts = control.synced_ts.max(row.commit_ts);
                let bytes = crate::sql_writer::raw_kv_size(row);
                control.sink_batch_bytes = control.sink_batch_bytes.saturating_add(bytes);
                size = size.saturating_add(bytes);
                plans_by_table.entry(id).or_default().observe(row, plan);
            }
        }
        if page.is_some() {
            break;
        }
    }
    if size_range {
        control
            .sql_transport
            .begin_range(size, control.sorter.memory_quota_bytes);
    }
    if plans_by_table.is_empty() {
        return Ok(0);
    }
    let spec = control.sql_batch.clone();
    let mut phases = [false; 3];
    let mut modes = HashMap::with_capacity(plans_by_table.len());
    for (&id, plan) in &plans_by_table {
        let table = tables[physical[&id]];
        let batch = !table.global_unique
            && selected.map_or_else(|| spec.eligible(table, plan.count), |groups| groups[&id]);
        let stamp = control
            .table_replicating_ts
            .get(&table.id)
            .copied()
            .unwrap_or(control.replicating_ts);
        let safe = control.sql_writer.safe(control.safe_mode, ts, stamp);
        // Virtual values are missing from both KV images. Release all old
        // keys before writing new ones. In ordinary mode a filtered target
        // may intentionally lack the row, so preserve UPDATE semantics there.
        let split_virtual = table.virtual_unique
            && !safe
            && plan.count > 1
            && !control.event_filter.divergent(table);
        // Explicit safe mode must also restore missing rows for grouped UPDATEs.
        // Keep the native grouped UPDATE policy for implicit retry mode.
        let sweep = table.global_unique
            || split_virtual
            || batch && control.safe_mode
            || safe && (table.virtual_unique || table.virtual_key() || table.keyless());
        modes.insert(
            id,
            Mode {
                batch,
                sweep,
                safe,
                split_virtual,
            },
        );
        for (needed, active) in phases.iter_mut().zip(plan.required(batch, sweep)) {
            *needed |= active;
        }
    }
    let tidb = if modes.values().any(|mode| mode.batch) {
        tidb(down, control).await
    } else {
        false
    };
    let mut buffer: Option<Buffer> = None;
    let mut buffer_physical = 0;
    let mut source = None;
    let mut validated = HashSet::new();
    let mut check_jobs = true;
    let mut delayed = false;
    // Grouped events use native DELETE / UPDATE / INSERT order. The normal
    // path preserves raw-row order, followed by source-deferred INSERTs.
    for (phase, needed) in phases.into_iter().enumerate() {
        if !needed {
            continue;
        }
        let mut after = Vec::new();
        loop {
            if control.stopped() {
                return Err(crate::worker::Stopped.into());
            }
            control
                .maintain(pd, &pipeline.feed, pipeline.checkpoint)
                .await?;
            let fetched;
            let rows = if let Some(page) = page {
                if !after.is_empty() {
                    break;
                }
                &page.rows
            } else {
                fetched = pipeline.store.batch(ts, &after, None).await?;
                &fetched
            };
            if rows.is_empty() {
                break;
            }
            after = rows.last().unwrap().key.clone();
            for (offset, row) in rows.iter().enumerate() {
                if row.key.starts_with(&jobs.prefix) || !control.recovery.accepts(row) {
                    continue;
                }
                let (i, id) = table_index(row)?;
                if selected.is_some_and(|groups| !groups.contains_key(&id)) {
                    continue;
                }
                let table = tables[i];
                let plan = if let Some(page) = page {
                    page.plans[offset]
                } else {
                    crate::delivery::Plan::from_bits(
                        pipeline
                            .store
                            .delivery_plan(row)
                            .await?
                            .context("missing SQL delivery plan")?,
                    )?
                };
                if plan.is_empty() {
                    continue;
                }
                if !delayed {
                    control
                        .mysql_delay(
                            "ticdc-rs/sql/MySQLSinkHangLongTime",
                            pd,
                            &pipeline.feed,
                            pipeline.checkpoint,
                        )
                        .await?;
                    delayed = true;
                    if control.sql_transport.needs_range_size() {
                        if let Some(window) = &control.sql_writer.ordered_schemas {
                            validated = window
                                .cached_tables(
                                    down,
                                    tables,
                                    physical,
                                    modes.keys().copied(),
                                    control.sql_transport.max_packet().unwrap_or(0),
                                )
                                .await
                                .map_err(|e| {
                                    crate::ddl::validation_error("DML target schema", e)
                                })?;
                        }
                    }
                }
                if (control.checkpoint_override || control.allow_missing_targets)
                    && !control.deferred_tables.contains(&table.qualified)
                    && !control.event_filter.can_ignore_ddl(table)
                    && validated.insert(i)
                {
                    ordered_validation::validate(
                        down,
                        &pipeline.feed,
                        i,
                        table,
                        control,
                        &mut check_jobs,
                    )
                    .await
                    .map_err(|error| crate::ddl::validation_error("DML target schema", error))?;
                }
                let Mode {
                    batch,
                    sweep,
                    safe,
                    split_virtual,
                } = modes[&id];
                if !batch {
                    if let Some(mut previous) = buffer.take() {
                        previous
                            .flush(down, tables[previous.table], &spec, tidb, control)
                            .await?;
                    }
                    if phase == 1 {
                        continue;
                    }
                    if sweep {
                        // These rows need historical preimages. Replacing one
                        // before deleting another can erase the second row
                        // during a unique-key swap or cross-partition move.
                        let plan = if split_virtual && plan.original() && original_phase(row) == 1 {
                            crate::delivery::Plan::split(true, true)
                        } else {
                            plan
                        };
                        let part = if plan.original() {
                            Some(std::borrow::Cow::Borrowed(row))
                        } else {
                            plan.emitted(row, phase == 2)
                        };
                        if let Some(part) = part {
                            crate::sql_writer::apply_row(down, table, &part, phase == 0, &mut source, control)
                                .await?;
                        }
                        continue;
                    }
                    if let Some(part) = plan.emitted(row, phase == 2) {
                        crate::sql_writer::apply_row(down, table, &part, true, &mut source, control).await?;
                        crate::sql_writer::apply_row(down, table, &part, false, &mut source, control).await?;
                    }
                    continue;
                }
                let part = if plan.original() {
                    let original = original_phase(row);
                    let emit = if sweep && original == 1 {
                        phase != 1
                    } else {
                        phase == original
                    };
                    emit.then_some(std::borrow::Cow::Borrowed(row))
                } else if phase == 1 {
                    None
                } else {
                    plan.emitted(row, phase == 2)
                };
                let Some(part) = part else { continue };
                let kind = match phase {
                    0 => Kind::Delete,
                    1 => Kind::Update,
                    _ => Kind::Insert,
                };
                let keys = if kind == Kind::Insert {
                    Vec::new()
                } else {
                    table.key_values(&part.key, &part.old_value)?
                };
                let values = if kind == Kind::Delete {
                    Vec::new()
                } else {
                    table.decode(&part.value, table.handle(&part.key)?)?
                };
                let expected = if kind != Kind::Delete && !table.audit.is_empty() {
                    if source.is_none() {
                        let mut connection = control.connect_upstream().await?;
                        crate::configure_session(&mut connection).await?;
                        source = Some(connection);
                    }
                    audit::at_row(source.as_mut().unwrap(), table, &part).await?
                } else {
                    None
                };
                let next = Row {
                    keys,
                    values,
                    audit: expected,
                };
                let bytes = next.bytes(table, kind);
                if buffer.as_ref().is_some_and(|b| {
                    buffer_physical != id
                        || b.table != i
                        || b.kind != kind
                        || b.safe != safe
                        || b.rows.len() >= spec.limit(kind)
                        || b.bytes.saturating_add(bytes)
                            > control.sorter.memory_quota_bytes as usize / 16
                }) {
                    let mut previous = buffer.take().unwrap();
                    previous
                        .flush(down, tables[previous.table], &spec, tidb, control)
                        .await?;
                }
                buffer_physical = id;
                let current = buffer.get_or_insert_with(|| Buffer::new(i, kind, safe));
                current.bytes += bytes;
                current.rows.push(next);
            }
        }
        if let Some(mut previous) = buffer.take() {
            previous
                .flush(down, tables[previous.table], &spec, tidb, control)
                .await?;
        }
    }
    Ok(plans_by_table.values().map(|plan| plan.count).sum())
}

#[cfg(test)]
mod tests;
