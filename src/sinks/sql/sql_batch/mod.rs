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
pub(crate) const COMMIT_OPTIONS: [&str; 3] = [
    "max-commit-rows",
    "max-commit-bytes",
    "max-commit-interval-ms",
];

pub(crate) fn commit_limits(uri: &crate::compat::uri::Uri) -> Result<crate::sorter::WindowLimits> {
    let mut limits = crate::sorter::WindowLimits::default();
    for (name, target) in COMMIT_OPTIONS.into_iter().zip([
        &mut limits.rows,
        &mut limits.bytes,
        &mut limits.interval_ms,
    ]) {
        let raw = uri.get(name);
        if !raw.is_empty() {
            *target = std::str::from_utf8(raw)?
                .parse()
                .with_context(|| format!("invalid {name}"))?;
            ensure!(*target > 0, "invalid {name}");
        }
    }
    Ok(limits)
}

pub(crate) fn option(name: &str) -> bool {
    OPTIONS.iter().any(|(key, _)| *key == name)
        || COMMIT_OPTIONS.contains(&name)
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
        let uri = crate::compat::uri::Uri::parse(uri)?;
        commit_limits(&uri)?;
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
    let raw = crate::compat::uri::Uri::parse(uri)?;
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
    // A password rotation does not move the feed. Keep comparing every
    // other driver option, including the user and the destination.
    let identity = |uri: &str| -> Result<reqwest::Url> {
        let mut url = reqwest::Url::parse(&crate::sql_sink::driver_uri(uri)?)?;
        url.set_password(None)
            .map_err(|_| anyhow::anyhow!("invalid SQL sink authority"))?;
        Ok(url)
    };
    ensure!(
        identity(&old)? == identity(&new)?,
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
    if kind == Kind::Insert {
        if let Some(sql) = model::literal_insert(table, rows, safe)? {
            return Ok(sql);
        }
    }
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
        down,
        tables,
        jobs,
        pipeline,
        ts,
        control,
        pd,
        selected,
        size_range,
        &physical,
        PlanSource::Sorter,
    )
    .await
}

/// A complete single-commit page with one immutable decision per raw row.
/// Only the ordered writer can supply this after persisting all decisions.
pub(crate) struct PlannedPage {
    pub rows: Vec<crate::cdcpb::event::Row>,
    pub plans: Vec<crate::delivery::Plan>,
}

#[derive(Clone, Copy)]
pub(crate) enum PlanSource<'a> {
    Sorter,
    Page(&'a PlannedPage),
    // The dispatcher validated the whole immutable range before splitting
    // it. Its read-only workers cannot persist new decisions on a rescan.
    OriginalInserts,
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
    decisions: PlanSource<'_>,
) -> Result<u64> {
    use std::collections::{HashMap, HashSet};
    let page = match decisions {
        PlanSource::Page(page) => Some(page),
        _ => None,
    };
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
        } else if matches!(decisions, PlanSource::OriginalInserts) {
            ensure!(
                routed.iter().all(|(_, row)| row.op_type == 1
                    && row.old_value.is_empty()
                    && !row.value.is_empty()),
                "expected only validated inserts on rescan"
            );
            planned = vec![crate::delivery::Plan::ORIGINAL; routed.len()];
            &planned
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
                let plan = match decisions {
                    PlanSource::Page(page) => page.plans[offset],
                    PlanSource::OriginalInserts => crate::delivery::Plan::ORIGINAL,
                    PlanSource::Sorter => crate::delivery::Plan::from_bits(
                        pipeline
                            .store
                            .delivery_plan(row)
                            .await?
                            .context("missing SQL delivery plan")?,
                    )?,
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
                            crate::sql_writer::apply_row(
                                down,
                                table,
                                &part,
                                phase == 0,
                                &mut source,
                                control,
                            )
                            .await?;
                        }
                        continue;
                    }
                    if let Some(part) = plan.emitted(row, phase == 2) {
                        crate::sql_writer::apply_row(
                            down,
                            table,
                            &part,
                            true,
                            &mut source,
                            control,
                        )
                        .await?;
                        crate::sql_writer::apply_row(
                            down,
                            table,
                            &part,
                            false,
                            &mut source,
                            control,
                        )
                        .await?;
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
mod tests {
    use super::*;
    #[test]
    fn scans_only_phases_needed_by_accepted_rows() {
        use crate::{cdcpb::event::Row as Raw, delivery::Plan};
        let insert = Raw {
            op_type: 1,
            ..Default::default()
        };
        let update = Raw {
            old_value: vec![1],
            ..insert.clone()
        };
        let delete = Raw {
            op_type: 2,
            ..update.clone()
        };
        let first = [true, false, false];
        let middle = [false, true, false];
        let last = [false, false, true];
        let both = [true, false, true];
        let none = [false; 3];
        for (row, plan, grouped, single, sweep) in [
            (&insert, Plan::ORIGINAL, last, first, last),
            (&update, Plan::ORIGINAL, middle, first, both),
            (&delete, Plan::ORIGINAL, first, first, first),
            (&update, Plan::split(true, false), first, first, first),
            (&update, Plan::split(false, true), last, last, last),
            (&update, Plan::split(true, true), both, both, both),
            (&update, Plan::SKIP, none, none, none),
        ] {
            let mut phases = PhasePlan::default();
            phases.observe(row, plan);
            assert_eq!(phases.required(true, false), grouped);
            assert_eq!(phases.required(false, false), single);
            assert_eq!(phases.required(false, true), sweep);
            assert_eq!(phases.required(true, true), sweep);
        }
        let mut mixed = PhasePlan::default();
        mixed.observe(&update, Plan::ORIGINAL);
        mixed.observe(&update, Plan::split(true, true));
        assert_eq!(mixed.required(true, false), [true; 3]);
        assert_eq!(mixed.count, 3);
    }

    fn fixture() -> Value {
        serde_json::from_str(include_str!(
            "../../../../tests/fixtures/sql-batch-native.json"
        ))
        .unwrap()
    }
    fn canonical(sql: &str) -> String {
        sql.chars().filter(|c| !c.is_ascii_whitespace()).collect()
    }
    #[tokio::test]
    #[ignore = "requires VECTOR_CASE_TEST_TARGET pointing to a real TiDB"]
    async fn vector_case_payloads_keep_the_server_vector_type() {
        use sqlx::Connection;
        let target = std::env::var("VECTOR_CASE_TEST_TARGET").expect("VECTOR_CASE_TEST_TARGET");
        let uri = crate::sql_sink::driver_uri(&crate::sql_sink::connection_uri(&target).unwrap())
            .unwrap();
        let mut down = sqlx::MySqlConnection::connect(&uri).await.unwrap();
        crate::configure_session(&mut down).await.unwrap();
        sqlx::query("SELECT TIDB_VERSION()")
            .execute(&mut down)
            .await
            .unwrap();
        let database = format!("rust_vector_case_{}", uuid::Uuid::new_v4().simple());
        sqlx::query(&format!("CREATE DATABASE `{database}`"))
            .execute(&mut down)
            .await
            .unwrap();
        let result: Result<()> = async {
            let mut schema = fixture()["tables"]["pk"].clone();
            for (index, dimension) in [(1, 3), (2, -1)] {
                let field = &mut schema["cols"][index]["type"];
                field["Tp"] = 225.into();
                field["Flen"] = dimension.into();
                field["Decimal"] = (-1).into();
            }
            let table = Table::from_value(&schema, &database, "typed")?;
            sqlx::query(&format!(
                "CREATE TABLE {}(id BIGINT PRIMARY KEY,u VECTOR(3),v VECTOR)",
                table.target_qualified()
            ))
            .execute(&mut down)
            .await?;
            sqlx::query(&format!(
                "INSERT INTO {} VALUES(1,'[1,2,3]','[1]'),(2,'[3,2,1]','[2]')",
                table.target_qualified()
            ))
            .execute(&mut down)
            .await?;
            let row = |id: &str, u: &str, v: &str| Row {
                keys: vec![id.into()],
                values: vec![id.into(), u.into(), v.into()],
                audit: None,
            };
            let query = statement(
                &table,
                &[row("1", "'[-3,-2,-1]'", "NULL")],
                Kind::Update,
                false,
                true,
            )?;
            sqlx::query(&query).execute(&mut down).await?;
            let value: (String, Option<String>) = sqlx::query_as(&format!(
                "SELECT VEC_AS_TEXT(u),VEC_AS_TEXT(v) FROM {} WHERE id=1",
                table.target_qualified()
            ))
            .fetch_one(&mut down)
            .await?;
            ensure!(
                value == ("[-3,-2,-1]".into(), None),
                "all-NULL VECTOR CASE result: {value:?}"
            );
            let query = statement(
                &table,
                &[
                    row("1", "NULL", "NULL"),
                    row("2", "'[4,5,6]'", "'[-0,0.01]'"),
                ],
                Kind::Update,
                false,
                true,
            )?;
            sqlx::query(&query).execute(&mut down).await?;
            let value: Vec<(i64, Option<String>, Option<String>)> = sqlx::query_as(&format!(
                "SELECT id,VEC_AS_TEXT(u),VEC_AS_TEXT(v) FROM {} ORDER BY id",
                table.target_qualified()
            ))
            .fetch_all(&mut down)
            .await?;
            ensure!(
                value
                    == vec![
                        (1, None, None),
                        (2, Some("[4,5,6]".into()), Some("[-0,0.01]".into()))
                    ],
                "mixed VECTOR CASE result: {value:?}"
            );
            Ok(())
        }
        .await;
        let cleanup = sqlx::query(&format!("DROP DATABASE `{database}`"))
            .execute(&mut down)
            .await;
        result.unwrap();
        cleanup.unwrap();
    }
    #[test]
    fn native_single_event_eligibility_and_all_grouped_sql() {
        let fixture = fixture();
        let mut checked = 0;
        for value in fixture["writer"].as_array().unwrap() {
            let table = Table::from_value_mode(
                &fixture["tables"][value["mode"].as_str().unwrap()],
                "test",
                "items",
                true,
            )
            .unwrap();
            let spec = Spec {
                enabled: value["enabled"].as_bool().unwrap(),
                max_rows: value["limit"].as_u64().unwrap() as usize,
                max_updates: value["limit"].as_u64().unwrap() as usize,
                update_size: value["size"].as_u64().unwrap() as usize,
                where_v2: value["where"] == "v2",
            };
            let raw = value["rows"].as_array().unwrap();
            assert_eq!(
                spec.eligible(&table, raw.len() as u64),
                value["eligible"].as_bool().unwrap(),
                "{value}"
            );
            if value["eligible"] != true {
                continue;
            }
            let mut actual = Vec::new();
            for (name, kind) in [
                ("delete", Kind::Delete),
                ("update", Kind::Update),
                ("insert", Kind::Insert),
            ] {
                let rows = raw
                    .iter()
                    .filter(|row| row["kind"] == name)
                    .map(|row| {
                        let literals = |key| {
                            row[key].as_array().map_or_else(Vec::new, |vs| {
                                vs.iter().map(Value::to_string).collect()
                            })
                        };
                        let pre: Vec<String> = literals("pre");
                        Row {
                            keys: if kind == Kind::Insert {
                                Vec::new()
                            } else {
                                table.key_literals(&pre).unwrap()
                            },
                            values: literals("post"),
                            audit: None,
                        }
                    })
                    .collect::<Vec<_>>();
                for rows in rows.chunks(spec.limit(kind)) {
                    if kind == Kind::Update && (value["tidb"] != true || spec.update_size == 0) {
                        for row in rows {
                            actual.push(table.update_sql(&row.values, &row.keys).unwrap());
                        }
                    } else {
                        actual.push(
                            statement(&table, rows, kind, value["safe"] == true, spec.where_v2)
                                .unwrap(),
                        );
                    }
                }
            }
            let expected = value["sql"]
                .as_array()
                .unwrap()
                .iter()
                .map(|sql| canonical(sql.as_str().unwrap()))
                .collect::<Vec<_>>();
            assert_eq!(
                actual.iter().map(|sql| canonical(sql)).collect::<Vec<_>>(),
                expected,
                "{value}"
            );
            checked += 1;
        }
        assert_eq!(checked, 288);
    }
    #[test]
    fn native_uri_and_replica_precedence_keep_distinct_clamping_rules() {
        for value in fixture()["config"].as_array().unwrap() {
            let result = project(value["uri"].as_str().unwrap(), &value["replica"])
                .and_then(|uri| Spec::parse(&uri));
            assert_eq!(
                result.is_err(),
                value.get("error").is_some(),
                "{value}: {result:?}"
            );
            if let Ok(spec) = result {
                assert_eq!(
                    spec,
                    Spec {
                        enabled: value["enabled"].as_bool().unwrap(),
                        max_rows: value["max_rows"].as_u64().unwrap() as usize,
                        max_updates: value["max_updates"].as_u64().unwrap() as usize,
                        update_size: value["update_size"].as_u64().unwrap() as usize,
                        where_v2: value["where_v2"].as_bool().unwrap()
                    },
                    "{value}"
                );
            }
        }
    }
    #[test]
    fn native_tuple_where_falls_back_to_null_safe_predicates() {
        let fixture = fixture();
        let table = Table::from_value(&fixture["tables"]["pk"], "test", "items").unwrap();
        let rows = vec![
            Row {
                keys: vec!["NULL".into()],
                values: vec!["NULL".into(), "201".into(), "202".into()],
                audit: None,
            },
            Row {
                keys: vec!["2".into()],
                values: vec!["2".into(), "202".into(), "203".into()],
                audit: None,
            },
        ];
        for value in fixture["null_where"].as_array().unwrap() {
            let kind = if value["kind"] == "delete" {
                Kind::Delete
            } else {
                Kind::Update
            };
            assert_eq!(
                canonical(&statement(&table, &rows, kind, false, value["where"] == "v2").unwrap()),
                canonical(value["sql"].as_str().unwrap())
            );
        }
    }
    #[test]
    fn literal_insert_matches_model_for_quoted_names_and_wide_binary_values() -> Result<()> {
        let schema = serde_json::json!({"id":120,"pk_is_handle":true,"cols":[
            {"id":1,"state":5,"name":{"O":"i`d","L":"i`d"},"type":{"Tp":3,"Flag":3}},
            {"id":2,"state":5,"name":{"O":"v?","L":"v?"},"type":{"Tp":253,"Flag":1,"Charset":"latin1"}}
        ]});
        let table = Table::from_value(&schema, "db?", "t`1")?;
        let mut rows = vec![
            Row {
                keys: vec![],
                values: vec!["1".into(), format!("X'{}'", "ff".repeat(4096))],
                audit: None,
            },
            Row {
                keys: vec![],
                values: vec!["2".into(), "NULL".into()],
                audit: None,
            },
        ];
        for safe in [false, true] {
            let model = statement_using(&table, &rows, Kind::Insert, safe, true, &mut |_, v| {
                Ok(v.into())
            })?;
            assert_eq!(model::literal_insert(&table, &rows, safe)?, Some(model));
        }
        rows[1].values.pop();
        assert!(statement(&table, &rows, Kind::Insert, false, true).is_err());
        Ok(())
    }

    #[test]
    fn commit_limits_are_projected_separately_from_statement_and_driver_options() -> Result<()> {
        let base = "mysql://root@localhost/";
        let uri = format!("{base}?max-commit-rows=5000&max-commit-bytes=8192&max-commit-interval-ms=250&max-txn-row=32");
        let projected = project(&uri, &Value::Null)?;
        let limits = commit_limits(&crate::compat::uri::Uri::parse(&projected)?)?;
        assert_eq!(
            (limits.rows, limits.bytes, limits.interval_ms),
            (5000, 8192, 250)
        );
        assert_eq!(Spec::parse(&projected)?.max_rows, 32);
        assert!(!crate::sql_sink::driver_uri(&projected)?.contains("max-commit"));
        assert_eq!(
            commit_limits(&crate::compat::uri::Uri::parse(base)?)?,
            Default::default()
        );
        for name in COMMIT_OPTIONS {
            for value in ["0", "-1", "many", "18446744073709551616"] {
                assert!(project(&format!("{base}?{name}={value}"), &Value::Null).is_err());
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn typed_native_batch_config_is_projected_from_json_and_toml() {
        let uri = "mysql://root@localhost/?max-txn-row=4";
        let input = serde_json::json!({"sink_uri":uri,"replica_config":{"sink":{"mysql_config":{"max_txn_row":3,"max_multi_update_row_count":2,"max_multi_update_row_size":0,"enable_batch_dml":false}}}});
        let bound = crate::config_binding::bind(&serde_json::to_vec(&input).unwrap()).unwrap();
        let prepared = crate::replica_validation::prepare(&bound, |_| async { Ok(()) })
            .await
            .unwrap();
        crate::native_create::runtime_guard(&prepared.replica, uri)
            .await
            .unwrap();
        let expected = Spec {
            enabled: false,
            max_rows: 4,
            max_updates: 2,
            update_size: 0,
            where_v2: true,
        };
        let projected = project(uri, &prepared.replica).unwrap();
        assert_eq!(Spec::parse(&projected).unwrap(), expected);
        assert!(!crate::sql_sink::driver_uri(&projected)
            .unwrap()
            .contains("__ticdc_rs_mysql_"));
        let toml=crate::native_toml::replica("[sink.mysql-config]\nmax-txn-row=3\nmax-multi-update-row=2\nmax-multi-update-row-size=0\nenable-batch-dml=false\n").unwrap();
        assert_eq!(
            Spec::parse(&project(uri, &toml).unwrap()).unwrap(),
            expected
        );
        let mut unsupported = prepared.replica.clone();
        unsupported["sink"]["mysql_config"]["time_zone"] = serde_json::json!("Asia/Shanghai");
        assert!(crate::native_create::runtime_guard(&unsupported, uri)
            .await
            .is_err());
    }
    #[test]
    fn writer_option_updates_preserve_the_existing_sql_connection() {
        let replica = serde_json::json!({});
        let old = "mysql://root@localhost:4000/?batch-dml-enable=true";
        let changed = update_uri(
            old,
            "mysql://root@localhost:4000/?batch-dml-enable=false&max-txn-row=3",
            &replica,
        )
        .unwrap();
        let spec = Spec::parse(&changed).unwrap();
        assert!(!spec.enabled);
        assert_eq!(spec.max_rows, 3);
        let rotated = update_uri(
            "mysql://root:first@localhost:4000/",
            "mysql://root:second@localhost:4000/",
            &replica,
        )
        .unwrap();
        assert_eq!(
            reqwest::Url::parse(&rotated).unwrap().password(),
            Some("second")
        );
        for new in [
            "mysql://root@localhost:4001/",
            "mysql://different@localhost:4000/",
            "mysql://different:second@localhost:4000/",
            "kafka://localhost:9092/topic",
        ] {
            assert!(update_uri(old, new, &replica).is_err(), "{new}");
        }
    }
}
