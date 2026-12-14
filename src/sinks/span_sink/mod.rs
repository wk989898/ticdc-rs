//! Independent range acknowledgements. A completed range prefix remains valid
//! after its owner or layout changes, until the global checkpoint covers it.
use crate::{codec::Table, source::Span};
use anyhow::{ensure, Context, Result};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use sqlx::{MySqlConnection, Row};
use tokio_stream::StreamExt;
#[derive(Debug)]
pub(crate) struct NotSplittable(pub(crate) String);
impl NotSplittable {
    pub(crate) const CODE: &'static str = "CDC:ErrTableAfterNotSplitable";
}
impl std::fmt::Display for NotSplittable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "[{}]DDL will break splitable of {}; only a table with a primary key and no unique key can be split", Self::CODE, self.0)
    }
}
impl std::error::Error for NotSplittable {}

pub(crate) mod balance;
mod queue;
pub(crate) use queue::pump;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Boundary {
    pub span: Span,
    pub ts: u64,
}

impl Boundary {
    fn from_parts(table_id: i64, start: Vec<u8>, end: Vec<u8>, ts: u64) -> Result<Self> {
        ensure!(
            table_id > 0 && start < end && ts <= i64::MAX as u64,
            "invalid durable span checkpoint"
        );
        Ok(Self {
            span: Span {
                table_id,
                start,
                end,
            },
            ts,
        })
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Route {
    pub table: i64,
    pub replica: String,
    pub span: Span,
    pub capture: String,
    pub layout_revision: u64,
    #[serde(default)]
    pub catalog_revision: u64,
    pub hint_revision: Option<u64>,
}
impl Route {
    pub(crate) fn id(&self) -> String {
        identity(self.table, &self.replica, &self.span)
    }
}

pub(crate) fn enabled(config: &crate::worker::Config) -> bool {
    config.span_sinks
        && config.mq.is_none()
        && config
            .authority
            .as_ref()
            .is_some_and(|a| a.epoch > a.coordinator_epoch)
}
pub(crate) fn catalog_key(feed: &str) -> String {
    format!("{feed}/sink-span-catalog")
}

pub(crate) async fn check_ddl(
    config: &crate::worker::Config,
    feed: &str,
    before: &crate::catalog::Catalog,
    changes: &[crate::catalog::Change],
) -> Result<()> {
    let Some(split) = config.region_split.as_ref().filter(|s| s.check_splittable) else {
        return Ok(());
    };
    let authority = config
        .authority
        .as_ref()
        .context("split DDL check has no authority")?;
    let (plan, _) = crate::source::layout::Plan::load(authority, feed).await?;
    check_ddl_changes(split, &plan, before, changes)
}

fn check_ddl_changes(
    split: &crate::source::regions::Split,
    plan: &crate::source::layout::Plan,
    before: &crate::catalog::Catalog,
    changes: &[crate::catalog::Change],
) -> Result<()> {
    for change in changes.iter().filter(|c| !c.remove) {
        let Some(member) = before.tables.iter().find(|m| m.key == change.key) else {
            continue;
        };
        // Planning retains the prior member schema until the DDL commits.
        // Check the prospective schema in this exact change instead.
        check_ddl_layout(split, plan, &member.table()?, &change.ddl.table)?;
    }
    Ok(())
}

fn check_ddl_layout(
    split: &crate::source::regions::Split,
    plan: &crate::source::layout::Plan,
    previous: &Table,
    table: &Table,
) -> Result<()> {
    // Whole physical partitions are complete tables. Only an existing
    // range split requires the new schema to retain its eligibility.
    if previous.present()
        && table.present()
        && plan
            .tables
            .get(&previous.id)
            .is_some_and(|layout| layout.spans.len() > previous.physical.len())
        && !crate::source::regions::splittable(table, Some(split))?
    {
        return Err(NotSplittable(table.qualified.clone()).into());
    }
    Ok(())
}

pub(crate) async fn routes(
    config: &crate::worker::Config,
    feed: &str,
    catalog: &crate::catalog::Catalog,
) -> Result<Vec<Route>> {
    let authority = config.authority.as_ref().unwrap();
    crate::dispatcher::topology::merge::cancel_lost(authority, feed).await?;
    let layout_admission = authority.admit(&crate::source::layout::key(feed)).await?;
    if crate::dispatcher::topology::waiting(authority, feed).await? {
        return Err(crate::source::remote::Reconfigure(
            "source topology is waiting for dispatcher closure",
        )
        .into());
    }
    let catalog_hash = Sha256::digest(serde_json::to_vec(catalog)?).to_vec();
    let catalog_key = catalog_key(feed);
    let catalog_revision = match authority.assignment(&catalog_key).await? {
        Some((saved, revision)) if saved == catalog_hash => revision,
        _ => {
            authority
                .assign(&catalog_key, catalog_hash, &authority.capture_id)
                .await?
                .epoch
        }
    };
    let captures = authority.schedulable_captures(config.connect_pd().await?.cluster_id).await?;
    ensure!(!captures.is_empty(), "no schedulable sink capture");
    let tables = catalog.tables()?;
    let placements = crate::dispatcher::targets(
        authority,
        feed,
        &tables
            .iter()
            .filter(|t| t.present())
            .map(|t| t.id)
            .collect::<Vec<_>>(),
        &captures,
    )
    .await?;
    let (mut plan, mut revision) = crate::source::layout::Plan::load(authority, feed).await?;
    if let Some(spec) = &config.region_split {
        let mut pd = None;
        let mut initialized = false;
        let mut discovery_bindings = Vec::new();
        for table in tables.iter().filter(|t| t.present()) {
            if plan
                .tables
                .get(&table.id)
                .is_some_and(|p| p.physical == table.physical)
            {
                continue;
            }
            if !crate::source::regions::splittable(table, Some(spec))? {
                continue;
            }
            if let Some((layout, bindings)) =
                crate::dispatcher::schema::planned(authority, feed, table).await?
            {
                plan.tables.insert(table.id, layout);
                discovery_bindings.extend(bindings);
                initialized = true;
                if discovery_bindings.len() >= 32 {
                    let bound = authority.bind_assignments(&discovery_bindings).await?;
                    revision = plan.commit(&bound, feed, revision).await?;
                    discovery_bindings.clear();
                    initialized = false;
                }
                continue;
            }
            let pd = match &mut pd {
                Some(pd) => pd,
                slot @ None => slot
                    .insert(config.connect_pd().await?),
            };
            let (target, _) = &placements[&table.id];
            let mut spans = Vec::new();
            for (physical, (start, end)) in table.physical.iter().zip(table.spans()) {
                let whole = Span {
                    table_id: *physical,
                    start,
                    end,
                };
                for span in spec.split(pd, &whole).await? {
                    spans.push(crate::source::layout::Replica {
                        id: uuid::Uuid::new_v4().to_string(),
                        capture: captures[spans.len() % captures.len()].0.clone(),
                        span,
                    });
                }
            }
            if spans.len() > table.physical.len() {
                // Prefer the prior whole-table owner for the first range.
                spans[0].capture = target.capture.clone();
                let layout = crate::source::layout::Layout {
                    physical: table.physical.clone(),
                    spans,
                };
                layout.validate(table)?;
                plan.tables.insert(table.id, layout);
                initialized = true;
            }
        }
        if initialized {
            let bound = if discovery_bindings.is_empty() {
                authority.clone()
            } else {
                authority.bind_assignments(&discovery_bindings).await?
            };
            revision = plan.commit(&bound, feed, revision).await?;
        }
    }
    let (active, changed) = plan.active(&tables.iter().collect::<Vec<_>>(), &captures)?;
    if changed {
        revision = plan.commit(authority, feed, revision).await?;
    }
    let mut result = Vec::new();
    for table in tables.iter().filter(|t| t.present()) {
        if let Some(layout) = active.get(&table.id) {
            for replica in &layout.spans {
                result.push(Route {
                    table: table.id,
                    replica: replica.id.clone(),
                    span: replica.span.clone(),
                    capture: replica.capture.clone(),
                    layout_revision: revision,
                    catalog_revision,
                    hint_revision: None,
                });
            }
        } else {
            let (target, hint) = &placements[&table.id];
            for (id, (start, end)) in table.physical.iter().zip(table.spans()) {
                result.push(Route {
                    table: table.id,
                    replica: format!("table-{id}"),
                    span: Span {
                        table_id: *id,
                        start,
                        end,
                    },
                    capture: target.capture.clone(),
                    layout_revision: revision,
                    catalog_revision,
                    hint_revision: Some(*hint),
                });
            }
        }
    }
    drop(layout_admission);
    crate::dispatcher::removal::reconcile(config, feed, &result).await?;
    Ok(result)
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn flush(
    config: &crate::worker::Config,
    feed: &str,
    catalog: &crate::catalog::Catalog,
    jobs: &Table,
    end: u64,
    pipeline: &mut crate::pipeline::Pipeline,
    control: &mut crate::worker::Control,
) -> Result<bool> {
    if !enabled(config) {
        return Ok(false);
    }
    if end == pipeline.checkpoint {
        return Ok(true);
    }
    let routes = routes(config, feed, catalog).await?;
    let memory = (control.sorter.memory_quota_bytes / (routes.len().max(1) as u64)).max(4096);
    let mut tasks = tokio::task::JoinSet::new();
    for route in routes {
        let mut reader = pipeline.reader(memory).await?;
        let mut child = control.fork(config, memory);
        let (config, feed, catalog, jobs) = (
            config.clone(),
            feed.to_owned(),
            catalog.clone(),
            jobs.clone(),
        );
        tasks.spawn(async move {
            let after = reader.checkpoint;
            crate::dispatcher::span(
                &config,
                &feed,
                &catalog,
                &jobs,
                end,
                &mut reader,
                route,
                after,
                &mut child,
                None,
            )
            .await
        });
    }
    while let Some(result) = tasks.join_next().await {
        result??;
    }
    Ok(true)
}

impl Boundary {
    pub(crate) fn accepts(&self, row: &crate::cdcpb::event::Row) -> bool {
        row.commit_ts > self.ts || !self.span.contains(&row.key)
    }
}

pub(crate) fn identity(table: i64, replica: &str, span: &Span) -> String {
    // Include the geometry: reusing an ID with different bounds must not
    // inherit a checkpoint for rows the old range never owned.
    let mut hash = Sha256::new();
    hash.update(table.to_be_bytes());
    hash.update(span.table_id.to_be_bytes());
    for part in [
        replica.as_bytes(),
        span.start.as_slice(),
        span.end.as_slice(),
    ] {
        hash.update((part.len() as u64).to_be_bytes());
        hash.update(part);
    }
    format!("{:x}", hash.finalize())
}

pub(crate) async fn boundaries(
    down: &mut MySqlConnection,
    feed: &str,
    root: u64,
) -> Result<Vec<Boundary>> {
    let result = sqlx::query_as::<_,(i64,Vec<u8>,Vec<u8>,u64)>(
        "SELECT table_id,start_key,end_key,ts FROM tidb_cdc.span_checkpoints WHERE feed=? AND ts>? ORDER BY table_id,start_key,ts"
    ).bind(feed).bind(root).fetch_all(down).await;
    match result {
        Ok(rows) => rows
            .into_iter()
            .map(|(table_id, start, end, ts)| Boundary::from_parts(table_id, start, end, ts))
            .collect(),
        Err(sqlx::Error::Database(error))
            if error
                .try_downcast_ref::<sqlx::mysql::MySqlDatabaseError>()
                .is_some_and(|e| matches!(e.number(), 1049 | 1146)) =>
        {
            Ok(Vec::new())
        }
        Err(error) => Err(error.into()),
    }
}

struct RecoveryRead {
    root: u64,
    catalog: String,
    boundaries: Vec<Boundary>,
}

impl RecoveryRead {
    async fn read(down: &mut MySqlConnection, feed: &str, checkpoint: u64) -> Result<Self> {
        // One fresh read after acquiring the range lock. The catalog appears
        // once even when many acknowledged ranges overlap the current layout.
        let mut rows = sqlx::query(
            "SELECT ts AS root_ts,schema_json,NULL AS table_id,NULL AS start_key,NULL AS end_key,NULL AS range_ts \
             FROM tidb_cdc.checkpoints WHERE feed=? \
             UNION ALL \
             SELECT NULL,NULL,table_id,start_key,end_key,ts FROM tidb_cdc.span_checkpoints WHERE feed=? AND ts>?",
        )
        .bind(feed)
        .bind(feed)
        .bind(checkpoint)
        .fetch(&mut *down);
        let mut checkpoint_row = None;
        let mut boundaries = Vec::new();
        while let Some(row) = rows.next().await.transpose()? {
            if let Some(root) = row.try_get::<Option<u64>, _>("root_ts")? {
                checkpoint_row = Some((root, row.try_get("schema_json")?));
                continue;
            }
            boundaries.push(Boundary::from_parts(
                row.try_get("table_id")?,
                row.try_get("start_key")?,
                row.try_get("end_key")?,
                row.try_get("range_ts")?,
            )?);
        }
        let (root, catalog) = checkpoint_row.ok_or(sqlx::Error::RowNotFound)?;
        boundaries.sort_unstable_by(|a, b| {
            (&a.span.table_id, &a.span.start, a.ts).cmp(&(&b.span.table_id, &b.span.start, b.ts))
        });
        Ok(Self {
            root,
            catalog,
            boundaries,
        })
    }
}

pub(crate) fn retained_for(boundaries: &[Boundary], tables: &[&Table]) -> Vec<Boundary> {
    boundaries
        .iter()
        .filter(|b| tables.iter().any(|t| t.physical.contains(&b.span.table_id)))
        .cloned()
        .collect()
}

/// Highest acknowledged prefix covering every key in this range. Overlapping
/// old layouts cannot lower a newer prefix, or hide an uncovered gap.
pub(crate) fn delivered_floor(boundaries: &[Boundary], span: &Span, root: u64) -> u64 {
    use std::collections::BTreeMap;
    let mut events = BTreeMap::<Vec<u8>, Vec<(u64, bool)>>::new();
    events.entry(span.start.clone()).or_default();
    events.entry(span.end.clone()).or_default();
    for b in boundaries.iter().filter(|b| {
        b.ts > root
            && b.span.table_id == span.table_id
            && b.span.start < span.end
            && span.start < b.span.end
    }) {
        events
            .entry(b.span.start.clone().max(span.start.clone()))
            .or_default()
            .push((b.ts, true));
        events
            .entry(b.span.end.clone().min(span.end.clone()))
            .or_default()
            .push((b.ts, false));
    }
    let mut active = BTreeMap::<u64, usize>::new();
    let mut previous = &span.start;
    let mut floor = u64::MAX;
    for (key, changes) in &events {
        if key > previous {
            floor = floor.min(active.last_key_value().map_or(root, |(ts, _)| *ts));
        }
        for (ts, added) in changes {
            if *added {
                *active.entry(*ts).or_default() += 1;
            } else {
                let count = active.get_mut(ts).expect("range end without its start");
                *count -= 1;
                if *count == 0 {
                    active.remove(ts);
                }
            }
        }
        previous = key;
    }
    floor
}

pub(crate) struct Rows<'a> {
    pub rows: crate::sql_writer::Rows<'a>,
    pub id: String,
    pub span: Span,
    pub after: u64,
    pub hash: [u8; 32],
    pub commits: Vec<u64>,
}

#[async_trait::async_trait]
impl crate::sql_writer::Batch for Rows<'_> {
    fn independent(&self) -> bool {
        true
    }

    async fn prepare(
        &mut self,
        down: &mut MySqlConnection,
        control: &crate::worker::Control,
    ) -> Result<()> {
        let pending = crate::sql_writer::pending_commits(
            down,
            self.rows.feed,
            self.rows.checkpoint,
            self.hash,
            &self.commits,
        )
        .await?;
        self.rows.pipeline.store.select(pending);
        self.rows.prepare(down, control).await
    }

    async fn reconnected(
        &mut self,
        down: &mut MySqlConnection,
        control: &crate::worker::Control,
    ) -> Result<()> {
        self.rows.reconnected(down, control).await
    }

    async fn has_dml(
        &mut self,
        down: &mut MySqlConnection,
        control: &mut crate::worker::Control,
        pd: &mut crate::source::Pd,
    ) -> Result<bool> {
        // Only the configured injection probe needs an early recovery view.
        // Delivery independently reloads boundaries after locking its range.
        control.recovery.span_boundaries =
            boundaries(down, self.rows.feed, self.rows.checkpoint).await?;
        self.rows.has_dml(down, control, pd).await
    }

    async fn execute(
        &mut self,
        tx: &mut MySqlConnection,
        control: &mut crate::worker::Control,
        pd: &mut crate::source::Pd,
    ) -> Result<u64> {
        ensure!(
            self.rows.children.is_some(),
            "span batch cannot publish the global checkpoint"
        );
        sqlx::query("INSERT IGNORE INTO tidb_cdc.span_checkpoints(feed,span,table_id,start_key,end_key,ts,schema_hash) VALUES (?,?,?,?,?,?,?)")
            .bind(self.rows.feed).bind(&self.id).bind(self.span.table_id).bind(&self.span.start).bind(&self.span.end)
            .bind(self.rows.checkpoint).bind(self.hash.as_slice()).execute(&mut *tx).await?;
        let saved:(i64,Vec<u8>,Vec<u8>,u64)=sqlx::query_as("SELECT table_id,start_key,end_key,ts FROM tidb_cdc.span_checkpoints WHERE feed=? AND span=? FOR UPDATE")
            .bind(self.rows.feed).bind(&self.id).fetch_one(&mut *tx).await?;
        ensure!(
            saved.0 == self.span.table_id && saved.1 == self.span.start && saved.2 == self.span.end,
            "sink span identity changed geometry"
        );
        let recovery = if saved.3 >= self.rows.end {
            None
        } else {
            Some(RecoveryRead::read(tx, self.rows.feed, self.rows.checkpoint).await?)
        };
        let root: u64 = match &recovery {
            Some(view) => view.root,
            None => {
                sqlx::query_scalar("SELECT ts FROM tidb_cdc.checkpoints WHERE feed=?")
                    .bind(self.rows.feed)
                    .fetch_one(&mut *tx)
                    .await?
            }
        };
        ensure!(
            self.after <= saved.3.max(root),
            "sink range delivery skipped an unacknowledged prefix"
        );
        let Some(recovery) = recovery else {
            return Ok(0);
        };
        // The old layout's acknowledged pieces survive split/merge.
        control.recovery.span_boundaries = recovery.boundaries;
        self.rows.confirm_catalog(&recovery.catalog)?;
        let count = self.rows.execute_data(tx, control, pd).await?;
        sqlx::query(
            "UPDATE tidb_cdc.span_checkpoints SET ts=?,schema_hash=? WHERE feed=? AND span=?",
        )
        .bind(self.rows.end)
        .bind(self.hash.as_slice())
        .bind(self.rows.feed)
        .bind(&self.id)
        .execute(&mut *tx)
        .await?;
        Ok(count)
    }
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod pinned_go_rfc_tests;
