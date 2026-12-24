//! Multi-table snapshots, DDL-driven discovery and one shared CDC frontier.
use crate::{
    codec::{quote, Table},
    ddl::{self, Ddl, Fatal},
    filter::{Filter, Spec},
    source::{Pd, Puller},
    worker::{self, Config, Control},
};
use anyhow::{ensure, Context, Result};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sqlx::{Connection, Executor, MySqlConnection, Row};
use std::{
    sync::{Arc, OnceLock},
    time::Duration,
};

mod debezium_rename;
mod eligibility;
pub(crate) mod lookahead;
mod mq_scheduler;
mod mq_ddl;
mod reselect;
pub(crate) mod scheduling;

#[cfg(test)]
mod route_test;

#[cfg(test)]
mod status_test;

#[cfg(test)]
mod native_rename_test;

#[cfg(test)]
mod mq_checkpoint_test;

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Member {
    pub(crate) key: u64,
    pub(crate) schema: Value,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub(crate) deferred_validation: bool,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub(crate) filtered_data: bool,
    /// An ignored RENAME changes the source catalog but leaves the original
    /// object downstream. Use its source name for routing a later schema DROP.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    ignored_rename: Option<crate::table_route::Name>,
    #[serde(skip)]
    parsed: Arc<OnceLock<ParsedTable>>,
}
struct ParsedTable {
    schema: Value,
    deferred_validation: bool,
    filtered_data: bool,
    table: Arc<Table>,
}
impl Member {
    pub(crate) fn table(&self) -> Result<Table> {
        Ok(self.shared_table()?.as_ref().clone())
    }
    pub(crate) fn shared_table(&self) -> Result<Arc<Table>> {
        if let Some(parsed) = self.parsed.get().filter(|parsed| {
            parsed.schema == self.schema
                && parsed.deferred_validation == self.deferred_validation
                && parsed.filtered_data == self.filtered_data
        }) {
            return Ok(parsed.table.clone());
        }
        let mut table = Table::from_value(&self.schema, "", "")?;
        table.delivery(self.deferred_validation, self.filtered_data)?;
        let table = Arc::new(table);
        // Cloned catalogs share immutable parsed metadata. Equality also
        // protects callers that change schema/flags directly before planning.
        let _ = self.parsed.set(ParsedTable {
            schema: self.schema.clone(),
            deferred_validation: self.deferred_validation,
            filtered_data: self.filtered_data,
            table: table.clone(),
        });
        Ok(table)
    }
    pub(crate) fn set(&mut self, table: &Table) -> Result<()> {
        self.schema = serde_json::from_str(&table.fingerprint)?;
        self.parsed = Arc::default();
        Ok(())
    }
}
#[cfg(test)]
mod immutable_metadata_tests;

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Catalog {
    pub(crate) catalog_version: u32,
    pub(crate) filter: Spec,
    #[serde(default, skip_serializing_if = "crate::table_route::Spec::is_empty")]
    pub(crate) table_route: crate::table_route::Spec,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub(crate) force_replicate: bool,
    pub(crate) next_key: u64,
    pub(crate) tables: Vec<Member>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(crate) views: Vec<Value>,
}
impl Catalog {
    pub(crate) fn route_tables(&mut self) -> Result<()> {
        if self.table_route.is_empty() {
            return Ok(());
        }
        let router = self.table_route.compile()?;
        let mut projected = Vec::with_capacity(self.tables.len());
        for member in &self.tables {
            let mut table = member.table()?;
            router.project_table(&mut table)?;
            projected.push(table);
        }
        for view in &self.views {
            crate::schema_ddl::prepare_routed(view, 1, &self.table_route)?;
        }
        self.validate_routes(&[])?;
        for (member, table) in self.tables.iter_mut().zip(projected) {
            member.set(&table)?;
        }
        Ok(())
    }

    fn validate_routes(&self, changes: &[Change]) -> Result<()> {
        if self.table_route.is_empty() {
            return Ok(());
        }
        let router = self.table_route.compile()?;
        let mut registry = crate::table_route::Registry::default();
        let mut adds = Vec::new();
        for member in &self.tables {
            let table = if let Some(change) = changes.iter().find(|c| c.key == member.key) {
                if change.remove {
                    continue;
                }
                change.ddl.table.clone()
            } else {
                member.table()?
            };
            if table.present() {
                adds.push((
                    crate::table_route::Name::new(&table.db, &table.name),
                    router.route(&table.db, &table.name)?,
                ));
            }
        }
        for view in &self.views {
            let (db, name) = crate::view_ddl::name(view)?;
            adds.push((
                crate::table_route::Name::new(db, name),
                router.route(db, name)?,
            ));
        }
        registry.transition(&[], &adds, false)?;
        Ok(())
    }

    fn after_changes(&self, changes: &[Change]) -> Result<Self> {
        let mut after = self.clone();
        for change in changes {
            if change.remove {
                after.tables.retain(|m| m.key != change.key);
            } else {
                after
                    .tables
                    .iter_mut()
                    .find(|m| m.key == change.key)
                    .unwrap()
                    .set(&change.ddl.table)?;
            }
        }
        Ok(after)
    }

    pub(crate) fn tables(&self) -> Result<Vec<Table>> {
        self.tables.iter().map(Member::table).collect()
    }
    pub(crate) fn shared_tables(&self) -> Result<Vec<Arc<Table>>> {
        self.tables.iter().map(Member::shared_table).collect()
    }
    pub(crate) async fn validate_target(
        &self,
        down: &mut MySqlConnection,
        feed: &str,
        control: &Control,
        snapshot: bool,
        through: u64,
    ) -> Result<()> {
        let tables = self.tables()?;
        if let Some(id) = control.target_validation_table {
            ensure!(
                tables.iter().any(|table| table.id == id),
                "target validation table is absent from catalog"
            );
        }
        if control.checkpoint_override {
            return Ok(());
        }
        for (member, table) in self.tables.iter().zip(tables) {
            if control
                .target_validation_table
                .is_some_and(|id| table.id != id)
            {
                continue;
            }
            if member.deferred_validation
                || control.event_filter.can_ignore_ddl(&table)
                || control.recovery.deferred(&table, through)
            {
                continue;
            }
            if control.allow_missing_targets
                && ddl::table_engine(down, table.target_db(), table.target_name())
                    .await?
                    .is_none()
            {
                // An idle pre-existing Source table need not have a target.
                // SQL writers validate any delivered DML before committing it.
                continue;
            }
            if let Err(error) = crate::ddl_job::validate(down, feed, &table).await {
                if control.bdr_mode {
                    crate::bdr::validate_later_target(down, feed, &table, control, error).await?;
                } else if table
                    .physical
                    .iter()
                    .any(|id| control.recovery.positions.contains_key(id))
                {
                    return Err(error);
                } else {
                    return Err(ddl::validation_error("catalog target schema", error));
                }
            }
        }
        // Data-range workers do not own view DDL. The coordinator retains
        // full-catalog validation, including views, on open and reconnect.
        if control.target_validation_table.is_some() {
            return Ok(());
        }
        for view in &self.views {
            let (db, name) = crate::view_ddl::name(view)?;
            if control
                .recovery
                .positions
                .get(&0)
                .is_some_and(|p| p.ts > through)
                || view["ticdc_rs_ignored_delivery"] == true
                || control
                    .event_filter
                    .can_ignore_ddl(&Table::absent(db, name))
            {
                continue;
            }
            crate::view_ddl::validate_catalog(down, view, snapshot, &self.table_route)
                .await
                .map_err(|e| {
                    if control.recovery.positions.contains_key(&0) {
                        e
                    } else {
                        ddl::validation_error("catalog target view", e)
                    }
                })?;
        }
        Ok(())
    }
    pub(crate) fn add(&mut self, table: &Table) -> Result<u64> {
        let key = self.next_key;
        self.next_key += 1;
        self.tables.push(Member {
            key,
            schema: serde_json::from_str(&table.fingerprint)?,
            deferred_validation: false,
            filtered_data: false,
            ignored_rename: None,
            parsed: Arc::default(),
        });
        Ok(key)
    }
}
#[derive(Clone, PartialEq, Serialize, Deserialize)]
pub(crate) struct Witness {
    old: String,
    new: String,
}
#[derive(Serialize, Deserialize)]
struct Pending {
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    native_history: bool,
    catalog_job: Value,
    witness: Option<Witness>,
}
struct CatalogIntent<'a> {
    feed: &'a str,
    ts: u64,
    pending: &'a str,
    before: &'a Catalog,
    prepared: &'a Catalog,
    witness: Option<&'a Witness>,
    jobs: &'a Table,
    pipeline: Option<&'a mut crate::pipeline::Pipeline>,
    replay: bool,
}
#[async_trait::async_trait]
impl crate::sql_writer::Batch for CatalogIntent<'_> {
    async fn has_dml(
        &mut self,
        _down: &mut MySqlConnection,
        control: &mut Control,
        pd: &mut Pd,
    ) -> Result<bool> {
        let Some(pipeline) = self.pipeline.as_deref_mut() else {
            return Ok(false);
        };
        let tables = self.before.tables()?;
        crate::sql_writer::has_rows(
            pipeline,
            &tables.iter().collect::<Vec<_>>(),
            self.jobs,
            self.ts - 1,
            self.ts,
            control,
            pd,
        )
        .await
    }
    async fn execute(
        &mut self,
        tx: &mut MySqlConnection,
        control: &mut Control,
        pd: &mut Pd,
    ) -> Result<u64> {
        let saved: Option<(u64, String)> =
            sqlx::query_as("SELECT ts,job_json FROM tidb_cdc.pending_ddl WHERE feed=?")
                .bind(self.feed)
                .fetch_optional(&mut *tx)
                .await?;
        if let Some(saved) = saved {
            ensure!(
                saved == (self.ts, self.pending.to_owned()),
                "catalog pending DDL differs from its durable intent"
            );
            return Ok(0);
        }
        ensure!(!self.replay, "catalog pending DDL intent disappeared");
        sqlx::query("INSERT INTO tidb_cdc.pending_ddl VALUES (?,?,?)")
            .bind(self.feed)
            .bind(self.ts)
            .bind(self.pending)
            .execute(&mut *tx)
            .await?;
        for member in &self.prepared.tables {
            if !self.before.tables.iter().any(|m| m.key == member.key) {
                insert_member(tx, self.feed, member, self.ts - 1, true).await?;
            }
        }
        sqlx::query("UPDATE tidb_cdc.checkpoints SET schema_json=? WHERE feed=?")
            .bind(serde_json::to_string(self.prepared)?)
            .bind(self.feed)
            .execute(&mut *tx)
            .await?;
        if let Some(w) = self.witness {
            sqlx::query("INSERT INTO tidb_cdc.ddl_witnesses VALUES (?,?,?)")
                .bind(self.feed)
                .bind(&w.old)
                .bind(&w.new)
                .execute(&mut *tx)
                .await?;
        }
        let Some(pipeline) = self.pipeline.as_deref_mut() else {
            return Ok(0);
        };
        let tables = self.before.tables()?;
        let rows = crate::delivery::stream_rows(
            tx,
            &tables.iter().collect::<Vec<_>>(),
            self.jobs,
            pipeline,
            self.ts,
            control,
            pd,
        )
        .await?;
        if rows > 0 {
            log::info!(
                "stage {rows} DML rows at DDL timestamp {} with the intent for {}",
                self.ts,
                self.feed
            );
        }
        Ok(rows)
    }
}
pub(crate) struct Change {
    pub(crate) key: u64,
    pub(crate) ddl: Ddl,
    pub(crate) execute: bool,
    pub(crate) remove: bool,
}
fn child(feed: &str, key: u64) -> String {
    format!("{feed}/table/{key}")
}
pub fn is_catalog(schema: &Value) -> bool {
    schema.get("catalog_version").is_some()
}

/// Bootstrap row decoding from transactional metadata at the requested start
/// TSO. SQL/STATUS expose the latest schema and cannot describe renamed, dropped
/// or truncated tables at a historical baseline.
pub(crate) struct Snapshot {
    pub tables: Vec<Value>,
    pub databases: Vec<Value>,
    pub views: Vec<Value>,
}

pub(crate) async fn historical(
    config: &Config,
    spec: &Spec,
    pd: &mut Pd,
    owner: &str,
) -> Result<Vec<Value>> {
    let ts = config.start_ts.context("missing historical start TSO")?;
    Ok(snapshot(config, spec, pd, owner, ts).await?.tables)
}

pub(crate) async fn snapshot(
    config: &Config,
    spec: &Spec,
    pd: &mut Pd,
    owner: &str,
    ts: u64,
) -> Result<Snapshot> {
    let (physical, logical) = pd.tso().await?;
    ensure!(
        ts > 0 && ts <= ((physical as u64) << 18 | logical as u64),
        "start_ts must be positive and no greater than the current PD TSO"
    );
    let result = async {
        pd.protect(owner, ts).await?;
        let catalog = tokio::time::timeout(
            Duration::from_secs(30),
            crate::preflight::at(pd.clone(), ts, spec.compile_catalog()?),
        )
        .await
        .context("historical metadata read timed out")??;
        let mut tables = Vec::new();
        let mut views = Vec::new();
        for (db, info) in catalog.selected {
            // Views have definitions but no row ranges.
            if !info["view"].is_null() {
                views.push(crate::view_ddl::baseline(&db, info)?);
                continue;
            }
            let name = info["name"]["O"]
                .as_str()
                .context("missing historical table name")?;
            if let Some(table) = eligibility::baseline(&info, &db, name, config.force_replicate)? {
                tables.push(serde_json::from_str(&table.fingerprint)?);
            }
        }
        tables.sort_by(|a: &Value, b| {
            (a["db_name"].as_str(), a["table_name"].as_str())
                .cmp(&(b["db_name"].as_str(), b["table_name"].as_str()))
        });
        let mut databases = catalog.databases;
        databases.sort_by(|a, b| a["db_name"]["O"].as_str().cmp(&b["db_name"]["O"].as_str()));
        Ok(Snapshot {
            tables,
            databases,
            views,
        })
    }
    .await;
    if result.is_err() {
        if let Err(error) = pd.release(owner).await {
            log::warn!("release failed historical initialization GC protection: {error:#}");
        }
    }
    result
}

pub struct Multi {
    config: Config,
    filter: Filter,
    feed: String,
    pd: Pd,
    down: MySqlConnection,
    jobs: Table,
    mq: Option<std::sync::Arc<crate::mq::Sink>>,
    source_resume: Option<Box<crate::source::Resume>>,
    mq_scheduler: Box<mq_scheduler::Scheduler>,
}
impl Multi {
    pub async fn open(config: Config, spec: Spec, feed: String) -> Result<Self> {
        ensure!(
            !crate::blackhole::enabled(&config),
            "blackhole uses its dedicated Source engine"
        );
        crate::sink_plugin::require_for_config(&config)?;
        let filter = spec.compile()?;
        let mut pd = config.source_pd().await?;
        ensure!(
            feed.starts_with(&format!("{}:managed:", pd.cluster_id)),
            "managed catalog belongs to a different source cluster"
        );
        let checked = if config.keyspace.is_some() {
            config.check_source_status(&pd).await?;
            Some(config.connect_upstream(&pd).await?)
        } else {
            None
        };
        let mut down = crate::sink_plugin::connect_downstream(&config).await?;
        crate::configure_session(&mut down).await?;
        crate::sql_session::claim(
            &mut down,
            config.authority.as_ref(),
            &feed,
            config.mq.is_none().then_some(pd.cluster_id),
        )
        .await?;
        worker::metadata(&mut down).await?;
        crate::mq::bind(&mut down, &feed, config.mq.as_ref()).await?;
        worker::cancel_stale_ddl(&mut down, &feed, config.authority.as_ref()).await?;
        let http = config.tls.http().timeout(Duration::from_secs(5)).build()?;
        let mut url = reqwest::Url::parse(&config.status)?;
        url.path_segments_mut()
            .map_err(|_| anyhow::anyhow!("invalid STATUS URL"))?
            .clear()
            .extend(["schema", "mysql", "tidb_ddl_job"]);
        let jobs = Table::load(&http, url.as_str(), "mysql", "tidb_ddl_job").await?;
        let mut up = match checked {
            Some(connection) => connection,
            None => config.connect_upstream(&pd).await?,
        };
        let source_pd: String = sqlx::query_scalar(
            "SELECT INSTANCE FROM information_schema.cluster_info WHERE TYPE='pd' LIMIT 1",
        )
        .fetch_one(&mut up)
        .await?;
        ensure!(
            Pd::connect_with(&config.tls.uri(&source_pd, ""), config.tls.clone())
                .await?
                .cluster_id
                == pd.cluster_id,
            "PD and UPSTREAM refer to different clusters"
        );
        let exists: Option<u64> =
            sqlx::query_scalar("SELECT ts FROM tidb_cdc.checkpoints WHERE feed=?")
                .bind(&feed)
                .fetch_optional(&mut down)
                .await?;
        if exists.is_none() {
            let (ts, before, views) = if let Some(ts) = config.start_ts {
                let initial = snapshot(&config, &spec, &mut pd, &feed, ts).await?;
                (ts, initial.tables, initial.views)
            } else {
                let before = discover(
                    &mut up,
                    &http,
                    &config.status,
                    &filter,
                    config.force_replicate,
                )
                .await?;
                sqlx::query("START TRANSACTION WITH CONSISTENT SNAPSHOT")
                    .execute(&mut up)
                    .await?;
                let ts: String = sqlx::query_scalar("SELECT @@tidb_current_ts")
                    .fetch_one(&mut up)
                    .await?;
                let ts = ts.parse::<u64>()?;
                let after = discover(
                    &mut up,
                    &http,
                    &config.status,
                    &filter,
                    config.force_replicate,
                )
                .await?;
                sqlx::query("ROLLBACK").execute(&mut up).await?;
                ensure!(
                    before == after,
                    "catalog changed during initial snapshot setup; retry with quiescent DDL"
                );
                let views = snapshot(&config, &spec, &mut pd, &feed, ts).await?.views;
                (ts, before, views)
            };
            config.check_baseline(ts)?;
            pd.protect(&feed, ts).await?;
            let mut catalog = Catalog {
                catalog_version: 1,
                table_route: config.table_route.clone(),
                filter: spec.clone(),
                force_replicate: config.force_replicate,
                next_key: 1,
                tables: Vec::new(),
                views,
            };
            for table in before {
                let table = Table::from_value(&table, "", "")?;
                let key = catalog.add(&table)?;
                catalog
                    .tables
                    .iter_mut()
                    .find(|m| m.key == key)
                    .unwrap()
                    .filtered_data =
                    config.bdr_mode || config.event_filter.compile()?.divergent(&table);
            }
            catalog.route_tables()?;
            for table in catalog.tables()? {
                if config.mq.is_none() {
                    worker::track_table(&mut down, &feed, table.target_db(), table.target_name())
                        .await?;
                }
                if !config.snapshot
                    && config.mq.is_none()
                    && !config.event_filter.compile()?.can_ignore_ddl(&table)
                    && (!config.allow_missing_targets
                        || ddl::table_engine(&mut down, table.target_db(), table.target_name())
                            .await?
                            .is_some())
                {
                    ddl::validate(&mut down, &table).await?;
                }
            }
            if !config.snapshot && config.mq.is_none() {
                for view in &catalog.views {
                    let (db, name) = crate::view_ddl::name(view)?;
                    if !config
                        .event_filter
                        .compile()?
                        .can_ignore_ddl(&Table::absent(db, name))
                    {
                        crate::view_ddl::validate_catalog(
                            &mut down,
                            view,
                            config.snapshot,
                            &catalog.table_route,
                        )
                        .await?;
                    }
                    let target = catalog.table_route.compile()?.route(db, name)?;
                    worker::track_table(&mut down, &feed, &target.schema, &target.table).await?;
                }
            }
            crate::ddl_ts::initialize(&mut down, &config, &feed).await?;
            let mut tx = down.begin().await?;
            sqlx::query("INSERT INTO tidb_cdc.checkpoints VALUES (?,?,?)")
                .bind(&feed)
                .bind(ts)
                .bind(serde_json::to_string(&catalog)?)
                .execute(&mut *tx)
                .await?;
            sqlx::query("INSERT INTO tidb_cdc.schema_history VALUES (?,?,?)")
                .bind(&feed)
                .bind(ts)
                .bind(serde_json::to_string(&catalog)?)
                .execute(&mut *tx)
                .await?;
            sqlx::query("INSERT INTO tidb_cdc.snapshots (feed,ts,done) VALUES (?,?,?)")
                .bind(&feed)
                .bind(ts)
                .bind(!config.snapshot || catalog.tables.is_empty() && catalog.views.is_empty())
                .execute(&mut *tx)
                .await?;
            for member in &catalog.tables {
                insert_member(&mut tx, &feed, member, ts, !config.snapshot).await?;
            }
            tx.commit().await?;
        }
        let (ts, checkpoint_catalog) = load(&mut down, &feed).await?;
        let mut catalog = physical_catalog(&mut down, &feed, ts).await?;
        let pending: Option<u64> =
            sqlx::query_scalar("SELECT ts FROM tidb_cdc.pending_ddl WHERE feed=?")
                .bind(&feed)
                .fetch_optional(&mut down)
                .await?;
        if pending.is_some() {
            // A durable SQL DDL intent already reserves its prepared member
            // IDs at ts-1. step() must recover that exact catalog before the
            // post-DDL history entry can be committed.
            catalog = checkpoint_catalog;
        } else {
            ensure!(
                serde_json::to_value(&catalog)? == serde_json::to_value(&checkpoint_catalog)?,
                "catalog checkpoint differs from its committed schema history"
            );
        }
        if catalog.filter != spec || catalog.table_route != config.table_route {
            ensure!(
                pending.is_none(),
                "selection update has an unfinished DDL intent"
            );
            ensure!(
                catalog.catalog_version == 1 && catalog.force_replicate == config.force_replicate,
                "selection update requires an unchanged catalog identity"
            );
            crate::dispatcher::recover(&config, &feed, pd.cluster_id).await?;
            let selected = snapshot(&config, &spec, &mut pd, &feed, ts).await?;
            let after = catalog.reselected(&spec, selected, &config)?;
            reselect::apply(&mut down, &feed, ts, &catalog, &after, config.mq.is_none()).await?;
            catalog = after;
        }
        ensure!(
            catalog.catalog_version == 1
                && catalog.filter == spec
                && catalog.force_replicate == config.force_replicate
                && catalog.table_route == config.table_route,
            "saved catalog/filter does not match changefeed configuration"
        );
        // Validate the actual Source checkpoint before opening writable MQ
        // membership. Keep Source SQL/PD identity and snapshot/GC validation in
        // their original order; sink admission cannot mask a lost snapshot.
        pd.protect(&feed, ts).await?;
        let mq = if let Some(sink) = &config.mq {
            let scope = if !config.snapshot && config.table_route.is_empty() {
                config
                    .start_ts
                    .and_then(|start| crate::storage::ShareScope::new(&spec, start))
            } else {
                None
            };
            Some(
                crate::mq::Sink::connect_scoped(
                    sink.for_capture(&config.kafka_capture_addr, config.kafka_identity.as_ref())?,
                    &config.downstream,
                    &feed,
                    config.authority.as_ref(),
                    scope,
                )
                .await?,
            )
        } else {
            None
        };
        if let Some(mq) = &mq {
            for table in catalog.tables()? {
                mq.register(&table).await?;
            }
        }
        Ok(Self {
            config,
            filter,
            feed,
            pd,
            down,
            jobs,
            mq,
            source_resume: None,
            mq_scheduler: Default::default(),
        })
    }
    pub async fn run(mut self, mut control: Control) -> Result<()> {
        control.configure(&self.config);
        control.bind_source(&self.pd)?;
        control.mq = self.mq.clone();
        let _balance = crate::span_sink::balance::Task::start(
            self.config.clone(),
            self.feed.clone(),
            self.pd.cluster_id,
            control.stop_receiver(),
        );
        let _mq_balance = if self.config.mq.is_some() && self.config.region_split.is_some() {
            self.config.authority.clone().map(|authority| {
                crate::source::default_balance::Task::start(
                    authority,
                    control.stop_receiver(),
                    self.feed.clone(),
                )
            })
        } else {
            None
        };
        control.default_balance = _balance
            .as_ref()
            .map(|task| task.gate.clone())
            .or_else(|| _mq_balance.as_ref().map(|task| task.gate.clone()));
        *self.mq_scheduler =
            mq_scheduler::Scheduler::with_default_balance(control.default_balance.clone());
        let mut validate_target = true;
        let mut recover_dispatcher = self.config.ordered_transactions
            || crate::sql_parallel::enabled(&self.config)
            || crate::span_sink::enabled(&self.config);
        let mut reconnect = false;
        loop {
            if control.stopped() {
                return Ok(());
            }
            let result = async {
                if recover_dispatcher {
                    crate::dispatcher::wait_routing(
                        &self.config,
                        &self.feed,
                        &mut self.pd,
                        &mut control,
                    )
                    .await?;
                }
                if reconnect {
                    self.down = crate::sql_sink::connect(&self.config.downstream).await?;
                    crate::configure_session(&mut self.down).await?;
                    crate::sql_session::claim(
                        &mut self.down,
                        self.config.authority.as_ref(),
                        &self.feed,
                        self.config.mq.is_none().then_some(self.pd.cluster_id),
                    )
                    .await?;
                    let connected = self.config.source_pd().await?;
                    crate::retry::same_cluster(self.pd.cluster_id, connected.cluster_id)?;
                    self.pd = connected;
                    reconnect = false;
                }
                if recover_dispatcher {
                    crate::dispatcher::recover(&self.config, &self.feed, self.pd.cluster_id)
                        .await?;
                    recover_dispatcher = false;
                }
                // A source step nests routing and RPC polls. Keep its large
                // state out of the managed engine task's inline frame.
                Box::pin(self.step(&mut control, validate_target)).await
            }
            .await;
            match result {
                Ok(()) => validate_target = false,
                Err(e) if e.is::<worker::Stopped>() => return Ok(()),
                Err(e) if e.is::<worker::Finished>() => return Err(e),
                Err(e) if crate::retry::terminal(&e) => return Err(e),
                Err(e) => {
                    log::warn!(
                        "catalog retry feed={} from durable checkpoint: {e:#}",
                        self.feed
                    );
                    let delay = control.retry_delay(e).await?;
                    let checkpoint = control
                        .stats
                        .sink_checkpoint_ts
                        .load(std::sync::atomic::Ordering::Relaxed);
                    if !control
                        .retry_wait(delay, &mut self.pd, &self.feed, checkpoint)
                        .await?
                    {
                        return Ok(());
                    }
                    validate_target = true;
                    recover_dispatcher = true;
                    reconnect = true;
                }
            }
        }
    }
    async fn step(&mut self, control: &mut Control, validate_target: bool) -> Result<()> {
        let (mut cp, mut catalog) = load(&mut self.down, &self.feed).await?;
        self.pd.protect(&self.feed, cp).await?;
        control.recovery = crate::ddl_ts::Startup::load(
            &self.config,
            &catalog.filter,
            &self.feed,
            &mut self.pd,
            &catalog.tables()?,
            cp,
            control,
        )
        .await?;
        let (start, skip) = control
            .recovery
            .positions
            .get(&0)
            .map_or((cp, false), |p| (p.ts, p.skip_syncpoint));
        control.syncpoint.begin(start, skip);
        if let Some(pending) = control
            .recovery
            .pending_syncpoint
            .filter(|p| !p.finished && !p.sink_started && p.ts >= start && !skip)
        {
            control.syncpoint.resume_pending(pending.ts);
        }
        if let Some(authority) = &control.authority {
            control.syncpoint.routing_revision = authority
                .assignment(&crate::dispatcher::barrier(&self.feed))
                .await?
                .map_or(0, |(_, revision)| revision);
        }
        let pending: Option<(u64, String)> =
            sqlx::query_as("SELECT ts,job_json FROM tidb_cdc.pending_ddl WHERE feed=?")
                .bind(&self.feed)
                .fetch_optional(&mut self.down)
                .await?;
        if let Some((ts, pending)) = pending {
            ensure!(control.frontier(ts) == ts, "pending DDL exceeds target_ts");
            let pending: Pending = serde_json::from_str(&pending)?;
            if pending.native_history {
                control.recovery.historical_intents.insert(ts);
            }
            catalog = self
                .apply(
                    &catalog,
                    ts,
                    pending.catalog_job,
                    pending.witness,
                    true,
                    None,
                    control,
                )
                .await?;
            cp = ts;
        }
        control.recovery.prune(cp);
        cleanup_witness(&mut self.down, &self.feed, false).await?;
        // The root is marked done only after every child snapshot commits and
        // releases its temporary GC service. Later DDL members are inserted
        // as done. Reopening all completed children costs O(tables) PD calls
        // after each CREATE and delays incremental schema discovery.
        let snapshot_done: Option<u64> = sqlx::query_scalar(
            "SELECT CAST(done AS UNSIGNED) FROM tidb_cdc.snapshots WHERE feed=?",
        )
        .bind(&self.feed)
        .fetch_optional(&mut self.down)
        .await?;
        if snapshot_done != Some(1) {
            for member in &catalog.tables {
                if control.stopped() {
                    return Ok(());
                }
                let result = crate::snapshot::run(
                    &mut self.pd,
                    control,
                    &mut self.down,
                    &member.table()?,
                    &child(&self.feed, member.key),
                    cp,
                    self.config.batch_size,
                )
                .await;
                self.pd.protect(&self.feed, cp).await?;
                self.pd.release(&child(&self.feed, member.key)).await?;
                result?;
            }
            for view in crate::view_ddl::ordered(&catalog.views)? {
                if control
                    .recovery
                    .positions
                    .get(&0)
                    .is_some_and(|p| p.ts > cp)
                {
                    continue;
                }
                if control.stopped() {
                    return Ok(());
                }
                control.maintain(&mut self.pd, &self.feed, cp).await?;
                let ddl = crate::schema_ddl::prepare_routed(view, cp, &catalog.table_route)?;
                if let Some(mq) = &self.mq {
                    mq.ddl_with_metadata(
                        &[(ddl.table.db.clone(), ddl.table.name.clone())],
                        view["start_ts"].as_u64().unwrap_or(0),
                        cp,
                        21,
                        &ddl.query,
                        &[],
                        Some(crate::mq::DdlMetadata {
                            info: &view["binlog"]["TableInfo"],
                            previous_info: None,
                            header: None,
                            previous: None,
                            target_header: Some(&(
                                ddl.table.target_db().into(),
                                ddl.table.target_name().into(),
                            )),
                            target_previous: None,
                        }),
                    )
                    .await?;
                } else {
                    crate::schema_ddl::bootstrap_table(
                        &mut self.down,
                        self.pd.clone(),
                        cp,
                        &ddl.table,
                        control.authority.as_ref(),
                    )
                    .await?;
                    worker::track_table(
                        &mut self.down,
                        &self.feed,
                        ddl.table.target_db(),
                        ddl.table.target_name(),
                    )
                    .await?;
                    ddl.execute(&mut self.down, &self.feed, true).await?;
                }
            }
            if control.stopped() {
                return Ok(());
            }
            let prefix = format!("{}/table/", self.feed);
            let copied:u64=sqlx::query_scalar("SELECT CAST(COALESCE(SUM(rows_copied),0) AS UNSIGNED) FROM tidb_cdc.snapshots WHERE LEFT(feed,?)=?").bind(prefix.len() as u64).bind(&prefix).fetch_one(&mut self.down).await?;
            sqlx::query("UPDATE tidb_cdc.snapshots SET done=1,rows_copied=? WHERE feed=?")
                .bind(copied)
                .bind(&self.feed)
                .execute(&mut self.down)
                .await?;
        }
        let mut tables = catalog.tables()?;
        if let Some(mq) = &self.mq {
            let names = crate::mq::checkpoint::names(&tables.iter().collect::<Vec<_>>());
            mq.resolved(cp, &names).await?;
        } else if validate_target && !control.checkpoint_override {
            // An owned connection already checked unchanged tables. Each DDL
            // validates its affected targets before acknowledging its catalog;
            // rebuilding source spans must not recheck the entire catalog.
            // Initial open and every SQL reconnect still check every table.
            catalog
                .validate_target(
                    &mut self.down,
                    &self.feed,
                    control,
                    self.config.snapshot,
                    cp,
                )
                .await?;
        }
        control.catalog(&catalog)?;
        control
            .recover_progress(&mut self.down, &self.feed, cp)
            .await?;
        crate::syncpoint::before_checkpoint(control, &mut self.pd, &self.feed, cp, cp).await?;
        let mut refs = tables.iter().filter(|t| t.present()).collect::<Vec<_>>();
        control.check_finished(cp)?;
        refs.push(&self.jobs);
        let mut database_names = crate::database_names::Names::at(self.pd.clone(), cp).await?;
        let mut puller = Puller::connect_cached(
            &mut self.pd,
            &refs,
            cp,
            self.mq.is_some()
                || self.config.ordered_transactions
                || crate::sql_parallel::enabled(&self.config)
                || crate::span_sink::enabled(&self.config)
                || tables.iter().any(Table::needs_old_value)
                || control.integrity.enabled()
                || !control.event_filter.spec.is_default(),
            &self.feed,
            control,
            self.source_resume.take().map(|resume| *resume),
        )
        .await?;
        let ordered_sql = self.mq.is_none() && tables.iter().any(|table| table.global_unique);
        let span_sink = crate::span_sink::enabled(&self.config) && !ordered_sql;
        // The raw prefix may already be ahead of the durable checkpoint after
        // a handoff. Advancing only within that cached prefix does not prove
        // that the replacement Source subscriptions have made progress.
        let source_start = puller.pipeline.frontier();
        let mut source_ready = false;
        let mut adaptive_reconfigure = false;
        let result = async {
            'stream: loop {
                control.publish_checkpoint(puller.pipeline.checkpoint);
                control.check_finished(puller.pipeline.checkpoint)?;
                control
                    .maintain(&mut self.pd, &self.feed, puller.pipeline.checkpoint)
                    .await?;
                let observed_layout = puller.layout_revision();
                if self.mq.is_some() && self.config.region_split.is_some() && !source_ready {
                    if let (Some(authority), Some(layout)) = (&control.authority, observed_layout) {
                        if puller.pipeline.initialized() {
                            source_ready = crate::source::layout::acknowledge_mq_layout(
                                authority, &self.feed, layout, source_start, puller.pipeline.checkpoint,
                            ).await?;
                        }
                    }
                }
                if Box::pin(self.mq_scheduler.tick(
                    &self.config,
                    &self.feed,
                    &catalog,
                    puller.pipeline.checkpoint,
                    &mut self.pd,
                    observed_layout,
                    control.recovery.range_blocks.is_empty() && source_ready,
                ))
                .await?
                {
                    // A complete raw prefix can be rebound to the new Source
                    // assignments; it never authorizes sink progress.
                    adaptive_reconfigure = true;
                    return Ok(());
                }
                let next = if span_sink {
                    crate::span_sink::pump(
                        &self.config,
                        &self.feed,
                        &catalog,
                        &self.jobs,
                        &self.filter,
                        &mut database_names,
                        &mut puller,
                        &mut self.down,
                        &mut self.pd,
                        control,
                    )
                    .await?
                } else if !ordered_sql && crate::sql_parallel::enabled(&self.config) {
                    crate::sql_parallel::pump(
                        &self.config,
                        &self.feed,
                        &catalog,
                        &self.jobs,
                        &self.filter,
                        &mut database_names,
                        &mut puller,
                        &mut self.down,
                        &mut self.pd,
                        control,
                    )
                    .await?
                } else {
                    puller.next(control).await?
                };
                let Some(resolved) = next else {
                    return Ok(());
                };
                if resolved == puller.pipeline.checkpoint {
                    continue;
                }
                while let Some(ts) = puller.pipeline.store.first(resolved).await? {
                    let end = crate::dispatcher::batch_end(
                        &self.config,
                        &puller.pipeline.feed,
                        &catalog,
                        Some(&self.jobs),
                        ts,
                        resolved,
                        &mut puller.pipeline.store,
                    )
                    .await?;
                    if end > ts {
                        self.flush(&catalog, end, &mut puller.pipeline, control)
                            .await?;
                        puller.pipeline.acknowledge(end).await?;
                        if self.config.ordered_transactions {
                            control.recovery.prune(end);
                        }
                        continue;
                    }
                    let mut after = Vec::new();
                    let mut change = None;
                    loop {
                        let rows = puller
                            .pipeline
                            .store
                            .batch(ts, &after, Some(&self.jobs.prefix))
                            .await?;
                        if rows.is_empty() {
                            break;
                        }
                        after = rows.last().unwrap().key.clone();
                        for row in rows {
                            if let Some(job) = ddl::read_job(&row, &self.jobs)? {
                                let job = database_names
                                    .catalog_job(job, &self.pd, &self.filter)
                                    .await?;
                                let relevant = if self.mq.is_some() {
                                    relevant_source_job
                                } else {
                                    relevant_job
                                };
                                if relevant(&catalog, &self.filter, &job, ts)?
                                    || object_job(&self.filter, &job).is_some()
                                {
                                    ensure!(
                                        change.is_none(),
                                        "multiple relevant DDL jobs share a commit TSO"
                                    );
                                    change = Some(job);
                                }
                            }
                        }
                    }
                    if let Some(job) = change {
                        // The span queue can return with the DDL prefix already
                        // published in SQL and acknowledged in the sorter.
                        if !span_sink || puller.pipeline.checkpoint != ts - 1 {
                            self.flush(&catalog, ts - 1, &mut puller.pipeline, control)
                                .await?;
                            puller.pipeline.acknowledge(ts - 1).await?;
                        }
                        let witness =
                            if self.mq.is_none() && matches!(job["type"].as_u64(), Some(14 | 47)) {
                                let id: String = sqlx::query_scalar("SELECT UUID()")
                                    .fetch_one(&mut self.down)
                                    .await?;
                                let id = id.replace('-', "");
                                Some(Witness {
                                    old: format!("ddl_old_{id}"),
                                    new: format!("ddl_new_{id}"),
                                })
                            } else {
                                None
                            };
                        let next = self
                            .apply(
                                &catalog,
                                ts,
                                job,
                                witness,
                                false,
                                Some(&mut puller.pipeline),
                                control,
                            )
                            .await?;
                        puller.pipeline.acknowledge(ts).await?;
                        control.recovery.prune(ts);
                        let updated = next.tables()?;
                        // The DDL barrier drained the old mode through T-1.
                        // Reopen from the new catalog before admitting DML.
                        if self.mq.is_none()
                            && ordered_sql != updated.iter().any(|table| table.global_unique)
                        {
                            return Ok(());
                        }
                        let same_spans = crate::source::same_subscriptions(&tables, &updated);
                        let same_old_value = tables.iter().any(Table::needs_old_value)
                            == updated.iter().any(Table::needs_old_value);
                        if !same_spans || !same_old_value {
                            let mut refs =
                                updated.iter().filter(|t| t.present()).collect::<Vec<_>>();
                            refs.push(&self.jobs);
                            let upcoming = if same_old_value && puller.can_prefetch() {
                                lookahead::creates(
                                    &next,
                                    &database_names,
                                    &self.filter,
                                    &self.jobs,
                                    &mut puller.pipeline.store,
                                    ts,
                                    resolved,
                                )
                                .await?
                            } else {
                                Vec::new()
                            };
                            if same_old_value
                                && puller.extend(&refs, ts, &upcoming, control).await?
                            {
                                control.catalog(&next)?;
                                catalog = next;
                                tables = updated;
                                // Recompute after adding ranges. Already initialized
                                // future CREATE ranges can retain this complete batch.
                                if puller.pipeline.frontier() < resolved {
                                    continue 'stream;
                                }
                                continue 'stream;
                            }
                            return Ok(());
                        }
                        // Column/default changes keep the same subscription.
                        // Pending rows after T are decoded with the new catalog.
                        catalog = next;
                        tables = updated;
                        continue 'stream;
                    }
                    self.flush(&catalog, ts, &mut puller.pipeline, control)
                        .await?;
                    puller.pipeline.acknowledge(ts).await?;
                    control.recovery.prune(ts);
                }
                if resolved > puller.pipeline.checkpoint {
                    self.flush(&catalog, resolved, &mut puller.pipeline, control)
                        .await?;
                    puller.pipeline.acknowledge(resolved).await?;
                }
            }
        }
        .await;
        if (adaptive_reconfigure || result.as_ref().err().is_some_and(|error: &anyhow::Error| {
            error.is::<crate::source::remote::Reconfigure>() && !error.is::<worker::Stopped>()
        })) && (span_sink || self.mq.is_some())
        {
            let mut refs = tables
                .iter()
                .filter(|table| table.present())
                .collect::<Vec<_>>();
            refs.push(&self.jobs);
            self.source_resume =
                crate::source::Resume::retain(puller, &refs, control).map(Box::new);
        }
        result
    }
    async fn flush(
        &mut self,
        catalog: &Catalog,
        ts: u64,
        pipeline: &mut crate::pipeline::Pipeline,
        control: &mut Control,
    ) -> Result<()> {
        let measured = self.mq_scheduler.measure(pipeline, ts).await?;
        self.flush_inner(catalog, ts, pipeline, control).await?;
        self.mq_scheduler.accept(measured);
        Ok(())
    }
    async fn flush_inner(
        &mut self,
        catalog: &Catalog,
        ts: u64,
        pipeline: &mut crate::pipeline::Pipeline,
        control: &mut Control,
    ) -> Result<()> {
        ensure!(
            ts >= pipeline.checkpoint,
            "catalog checkpoint cannot move backwards"
        );
        let tables = catalog.tables()?;
        // Only the maintainer owns the syncpoint state. At an exact boundary
        // it must persist the pending mapping with the same SQL commit.
        let ordered_sql = self.mq.is_none()
            && (tables.iter().any(|table| table.global_unique)
                || self.config.ordered_transactions && control.syncpoint.due(ts));
        if !ordered_sql
            && crate::span_sink::flush(
                &self.config,
                &self.feed,
                catalog,
                &self.jobs,
                ts,
                pipeline,
                control,
            )
            .await?
        {
            let checkpoint = pipeline.checkpoint;
            crate::syncpoint::before_checkpoint(control, &mut self.pd, &self.feed, checkpoint, ts)
                .await?;
            // Span actors committed independent prefixes. Only this empty
            // coordinator transaction may publish the complete global prefix.
            let mut progress = crate::sql_parallel::Progress {
                feed: &self.feed,
                catalog,
                end: ts,
                active_spans: None,
            };
            crate::sql_writer::transact(
                &mut self.down,
                &mut progress,
                crate::sql_writer::Session {
                    feed: &self.feed,
                    checkpoint,
                    end: Some(ts),
                    child_hash: None,
                },
                control,
                &mut self.pd,
            )
            .await?;
            return Ok(());
        }
        if !ordered_sql
            && crate::dispatcher::flush(
                &self.config,
                &self.feed,
                catalog,
                &self.jobs,
                ts,
                pipeline,
                control,
            )
            .await?
        {
            return Ok(());
        }
        if self.mq.is_none() {
            let refs = tables.iter().collect::<Vec<_>>();
            let checkpoint = pipeline.checkpoint;
            let mut batch = crate::sql_writer::Rows {
                children: None,
                feed: &self.feed,
                checkpoint,
                end: ts,
                tables: &refs,
                jobs: &self.jobs,
                pipeline,
                catalog: Some(catalog),
                snapshot: self.config.snapshot,
                catalog_check: crate::sql_writer::CatalogCheck::Local,
            };
            if self.config.ordered_transactions {
                batch
                    .transact_ordered(&mut self.down, control, &mut self.pd)
                    .await?;
            } else {
                crate::sql_writer::transact(
                    &mut self.down,
                    &mut batch,
                    crate::sql_writer::Session {
                        child_hash: None,
                        feed: &self.feed,
                        checkpoint,
                        end: Some(ts),
                    },
                    control,
                    &mut self.pd,
                )
                .await?;
            }
            if ordered_sql {
                crate::syncpoint::before_checkpoint(control, &mut self.pd, &self.feed, ts, ts)
                    .await?;
            }
            return Ok(());
        }
        let mut tx = self.down.begin().await?;
        lock(&mut tx, &self.feed, pipeline.checkpoint).await?;
        let checkpoint = pipeline.checkpoint;
        crate::mq_stream::stream(
            &tables.iter().collect::<Vec<_>>(),
            &self.jobs,
            pipeline,
            checkpoint,
            ts,
            control,
            &mut self.pd,
        )
        .await?;
        if let Some(mq) = &self.mq {
            let names = crate::mq::checkpoint::names(&tables.iter().collect::<Vec<_>>());
            mq.resolved(ts, &names).await?;
        }
        progress(&mut tx, &self.feed, catalog, ts).await?;
        crate::synced_status::record(&mut tx, &self.feed, "serial", control.synced_ts).await?;
        tx.commit().await?;
        Ok(())
    }
    #[allow(clippy::too_many_arguments)]
    async fn apply(
        &mut self,
        before: &Catalog,
        ts: u64,
        job: Value,
        witness: Option<Witness>,
        replay: bool,
        mut pipeline: Option<&mut crate::pipeline::Pipeline>,
        control: &mut Control,
    ) -> Result<Catalog> {
        if let Some(after) = crate::dispatcher::ddl(
            &self.config,
            &self.feed,
            before,
            &self.jobs,
            ts,
            &job,
            witness.clone(),
            replay,
            pipeline.as_deref_mut(),
            control,
        )
        .await?
        {
            return Ok(after);
        }
        // Catalog DDL has a large state machine and can run below dispatcher
        // polling. Keep one allocation per DDL outside the row delivery path.
        Box::pin(self.apply_local(before, ts, job, witness, replay, pipeline, control)).await
    }
    #[allow(clippy::too_many_arguments)]
    async fn apply_local(
        &mut self,
        before: &Catalog,
        ts: u64,
        job: Value,
        witness: Option<Witness>,
        replay: bool,
        pipeline: Option<&mut crate::pipeline::Pipeline>,
        control: &mut Control,
    ) -> Result<Catalog> {
        let ddl_started = std::time::Instant::now();
        crate::ddl_block::wait(
            control,
            &mut self.pd,
            &self.feed,
            ts,
            "BlockOrWaitBeforeDealWithDDL",
        )
        .await?;
        let mut prepared = before.clone();
        let prepare = if self.mq.is_some() { plan_source } else { plan };
        let mut changes = prepare(&mut prepared, &self.filter, &job, ts)
            .map_err(|e| e.context(Fatal(format!("catalog DDL at {ts}"))))?;
        if let Some(rules) = &self.config.txn_order_tables {
            for change in &changes {
                let table = &change.ddl.table;
                if !change.remove
                    && table.partition.is_some()
                    && rules.matches(&table.db, &table.name)
                {
                    return Err(Fatal(format!(
                        "txn-order-tables does not support partitioned table {}",
                        table.qualified
                    ))
                    .into());
                }
            }
        }
        let ignored_object = delivery(
            &mut prepared,
            &mut changes,
            &job,
            &control.event_filter,
            control.bdr_mode && self.mq.is_none(),
        )?;
        crate::span_sink::check_ddl(&self.config, &self.feed, before, &changes).await?;
        if self.mq.is_some() {
            return self
                .apply_mq(before, &prepared, &changes, ts, &job, replay, pipeline, control)
                .await;
        }
        let old = changes
            .iter()
            .map(|change| {
                prepared
                    .tables
                    .iter()
                    .find(|member| member.key == change.key)
                    .context("missing DDL dependency")?
                    .table()
            })
            .collect::<Result<Vec<_>>>()?;
        let blocked = ddl::blocked_tables(&job, &old.iter().collect::<Vec<_>>())?;
        let schema = !ignored_object && object_job(&self.filter, &job).is_some();
        let mut native_plan =
            crate::ddl_ts::Plan::catalog(before, &prepared, &changes, &job, &blocked, schema)?;
        if crate::bdr::skip_ddl(control.bdr_mode, &job) {
            native_plan = Default::default();
        }
        if matches!(job["type"].as_u64(), Some(65 | 67)) {
            let version: String = sqlx::query_scalar("SELECT VERSION()")
                .fetch_one(&mut self.down)
                .await?;
            if !version.contains("TiDB") {
                native_plan = Default::default();
            }
        }
        let historical = control.recovery.historical(&native_plan, ts, replay);
        let native_replay = control.recovery.replaying(&native_plan, ts);
        let tables = before.tables()?;
        let coordinated = crate::ddl_block::coordinated(
            &self.config,
            &self.feed,
            job["type"].as_u64().context("missing DDL kind")?,
            &tables,
            &blocked,
        )
        .await?;
        if !historical {
            crate::ddl_job::refresh(
                &mut self.down,
                &self.feed,
                ts,
                Some(&blocked),
                &tables.iter().collect::<Vec<_>>(),
                control,
            )
            .await?;
        }
        let renames = changes
            .iter()
            .filter(|c| c.execute && matches!(job["type"].as_u64(), Some(14 | 47)))
            .collect::<Vec<_>>();
        let renamed_views = if crate::bdr::skip_ddl(control.bdr_mode, &job) {
            vec![]
        } else {
            debezium_rename::selected_views(
                before,
                &job,
                &control.event_filter,
                Some(&mut prepared),
            )?
        };
        let witness = if renames.is_empty() && renamed_views.is_empty() {
            None
        } else {
            Some(witness.context("missing rename witness")?)
        };
        // Preserve any legacy in-flight witness intent, including a crash
        // before its physical witness table was created. New same-schema
        // single renames reuse their exact durable catalog intent and the existing
        // single-table retry proof on this already-claimed ordered SQL lane.
        let convergent_rename = if !schema
            && renamed_views.is_empty()
            && renames.len() == 1
            && changes.len() == 1
            && renames[0].ddl.single_rename()
        {
            let legacy: i64 =
                sqlx::query_scalar("SELECT COUNT(*) FROM tidb_cdc.ddl_witnesses WHERE feed=?")
                    .bind(&self.feed)
                    .fetch_one(&mut self.down)
                    .await?;
            if legacy == 0 {
                sqlx::query_scalar::<_, String>("SELECT VERSION()")
                    .fetch_one(&mut self.down)
                    .await?
                    .contains("TiDB")
            } else {
                false
            }
        } else {
            false
        };
        for change in changes.iter().filter(|c| c.execute) {
            if !historical {
                change.ddl.preflight(&mut self.down).await?;
            }
            worker::track_table(
                &mut self.down,
                &self.feed,
                change.ddl.table.target_db(),
                change.ddl.table.target_name(),
            )
            .await?;
        }
        if crate::view_ddl::is_view(&job) {
            let ddl = crate::schema_ddl::prepare_routed(&job, ts, &prepared.table_route)?;
            worker::track_table(
                &mut self.down,
                &self.feed,
                ddl.table.target_db(),
                ddl.table.target_name(),
            )
            .await?;
        }
        let pending = serde_json::to_string(&Pending {
            native_history: historical,
            catalog_job: job.clone(),
            witness: witness.clone(),
        })?;
        let mut intent = CatalogIntent {
            feed: &self.feed,
            ts,
            pending: &pending,
            before,
            prepared: &prepared,
            witness: witness.as_ref().filter(|_| !convergent_rename),
            jobs: &self.jobs,
            pipeline,
            replay,
        };
        crate::sql_writer::transact(
            &mut self.down,
            &mut intent,
            crate::sql_writer::Session {
                child_hash: None,
                feed: &self.feed,
                checkpoint: ts - 1,
                end: None,
            },
            control,
            &mut self.pd,
        )
        .await?;
        let mut index_only = false;
        let physical = native_plan.ids.clone();
        let native = crate::ddl_ts::pre(control, &self.feed, ts, native_plan, replay).await?;
        if coordinated {
            crate::dispatcher::ddl_passes(
                &self.config,
                &self.feed,
                before,
                &self.jobs,
                ts,
                &physical,
                false,
                control,
            )
            .await?;
            log::info!("pending event get the action innerAction=0 pendingEventCommitTs={ts}");
            crate::ddl_block::wait(
                control,
                &mut self.pd,
                &self.feed,
                ts,
                "BlockOrWaitBeforeWrite",
            )
            .await?;
        }
        if schema || changes.iter().any(|change| change.execute) {
            control
                .mysql_delay(
                    "ticdc-rs/sql/MySQLSinkExecDDLDelay",
                    &mut self.pd,
                    &self.feed,
                    ts - 1,
                )
                .await?;
        }
        let scoped_drop = if job["type"] == 2 && schema {
            let source_db = object_job(&self.filter, &job).unwrap();
            let ddl = crate::schema_ddl::prepare_routed(&job, ts, &prepared.table_route)?;
            let router = prepared.table_route.compile()?;
            let mut selected = changes
                .iter()
                .filter(|c| c.execute)
                .map(|c| {
                    crate::table_route::Name::new(
                        c.ddl.table.target_db(),
                        c.ddl.table.target_name(),
                    )
                })
                .collect::<Vec<_>>();
            for view in &before.views {
                let (db, _) = crate::view_ddl::name(view)?;
                if db.eq_ignore_ascii_case(source_db) {
                    let (db, name) = debezium_rename::delivered_view_name(view)?;
                    selected.push(router.route(db, name)?);
                }
            }
            // One source schema may distribute objects across target schemas.
            // A whole-schema DROP cannot stand in for those individual drops.
            selected.iter().any(|n| n.schema != ddl.table.target_db())
                || crate::schema_ddl::has_unselected(
                    &mut self.down,
                    ddl.table.target_db(),
                    &selected.iter().map(|n| n.table.as_str()).collect(),
                )
                .await?
        } else {
            false
        };
        if native.as_ref().is_some_and(|n| n.completed) {
            if !historical {
                // The control commit survived but the atomic Rust catalog commit
                // did not. Validate its effects before completing that intent.
                if schema && !scoped_drop {
                    crate::schema_ddl::prepare_routed(&job, ts, &prepared.table_route)?
                        .validate_result(&mut self.down)
                        .await
                        .map_err(|e| ddl::validation_error("completed native schema DDL", e))?;
                }
                for change in changes.iter().filter(|c| c.execute) {
                    crate::ddl_job::validate(&mut self.down, &self.feed, &change.ddl.table)
                        .await
                        .map_err(|e| ddl::validation_error("completed native table DDL", e))?;
                }
            }
            index_only = job["type"] == 7;
        } else if schema && !scoped_drop {
            crate::schema_ddl::prepare_routed(&job, ts, &prepared.table_route)
                .map_err(|e| Fatal(format!("schema DDL at {ts}: {e:#}")))?
                .execute_controlled(
                    &mut self.down,
                    &self.feed,
                    replay || native_replay || control.checkpoint_override,
                    control,
                    &mut self.pd,
                )
                .await?;
        } else if convergent_rename {
            // The catalog intent has committed, and this metadata connection
            // retains the ordered worker's SQL witness. A newer claimant must
            // fence this same connection, as in the legacy atomic rename path.
            if let Some(authority) = &control.authority {
                authority.check().await?;
            }
            log::info!(
                "execute convergent single-table RENAME feed={} source_ts={ts}",
                self.feed
            );
            renames[0]
                .ddl
                .execute(
                    &mut self.down,
                    &self.feed,
                    replay || native_replay || control.checkpoint_override,
                )
                .await?;
        } else if let Some(w) = &witness {
            if ddl::table_engine(&mut self.down, "tidb_cdc", &w.new)
                .await?
                .is_none()
            {
                if ddl::table_engine(&mut self.down, "tidb_cdc", &w.old)
                    .await?
                    .is_none()
                {
                    self.down
                        .execute(
                            worker::ddl_sql(
                                &self.feed,
                                &format!(
                                    "CREATE TABLE tidb_cdc.{} (id INT PRIMARY KEY) ENGINE=InnoDB",
                                    quote(&w.old)
                                ),
                            )
                            .as_str(),
                        )
                        .await?;
                }
                let mut clauses = Vec::new();
                let mut final_names = Vec::new();
                for (i, change) in renames.iter().enumerate() {
                    let old = prepared
                        .tables
                        .iter()
                        .find(|m| m.key == change.key)
                        .unwrap()
                        .table()?;
                    let temporary = format!("tidb_cdc.{}", quote(&format!("{}_{}", w.old, i)));
                    crate::schema_ddl::bootstrap_table(
                        &mut self.down,
                        self.pd.clone(),
                        ts,
                        &change.ddl.table,
                        control.authority.as_ref(),
                    )
                    .await?;
                    clauses.push(format!("{} TO {temporary}", old.target_qualified()));
                    final_names.push(format!(
                        "{temporary} TO {}",
                        change.ddl.table.target_qualified()
                    ));
                }
                // TiDB forbids moving views to a temporary database. Keep
                // their same-schema clauses in the atomic witness statement.
                for rename in
                    debezium_rename::prepare(&job, &[], &renamed_views, &prepared.table_route)?
                {
                    clauses.push(
                        rename
                            .query
                            .trim_end_matches(';')
                            .strip_prefix("RENAME TABLE ")
                            .context("invalid view RENAME")?
                            .to_owned(),
                    );
                }
                clauses.extend(final_names);
                clauses.push(format!(
                    "tidb_cdc.{} TO tidb_cdc.{}",
                    quote(&w.old),
                    quote(&w.new)
                ));
                self.down
                    .execute(
                        worker::ddl_sql(&self.feed, &format!("RENAME TABLE {}", clauses.join(",")))
                            .as_str(),
                    )
                    .await
                    .map_err(|e| Fatal(format!("atomic catalog RENAME failed: {e}")))?;
            }
            for change in &renames {
                ddl::validate(&mut self.down, &change.ddl.table)
                    .await
                    .map_err(|e| ddl::validation_error("catalog RENAME result", e))?;
            }
        } else if job["type"] == 42 && changes.iter().any(|c| c.execute) {
            let old = changes
                .iter()
                .map(|c| {
                    prepared
                        .tables
                        .iter()
                        .find(|m| m.key == c.key)
                        .unwrap()
                        .table()
                })
                .collect::<Result<Vec<_>>>()?;
            let next = changes
                .iter()
                .map(|c| {
                    Table::from_value(
                        &serde_json::from_str::<Value>(&c.ddl.table.fingerprint)?,
                        "",
                        "",
                    )
                })
                .collect::<Result<Vec<_>>>()?;
            crate::exchange::execute(&mut self.down, &self.feed, ts, &job, &old, &next)
                .await
                .map_err(|e| Fatal(format!("catalog EXCHANGE: {e:#}")))?;
        } else {
            if scoped_drop {
                let db = object_job(&self.filter, &job).unwrap();
                for view in crate::view_ddl::ordered(&before.views)?.into_iter().rev() {
                    if !crate::view_ddl::name(view)?.0.eq_ignore_ascii_case(db) {
                        continue;
                    }
                    let mut drop = view.clone();
                    let (db, name) = debezium_rename::delivered_view_name(view)?;
                    drop["schema_name"] = json!(db);
                    drop["table_name"] = json!(name);
                    drop["type"] = json!(24);
                    crate::schema_ddl::prepare_routed(&drop, ts, &prepared.table_route)?
                        .execute_controlled(
                            &mut self.down,
                            &self.feed,
                            replay,
                            control,
                            &mut self.pd,
                        )
                        .await?;
                }
            }
            for change in changes.iter().filter(|c| c.execute) {
                index_only |= change
                    .ddl
                    .execute_controlled(
                        &mut self.down,
                        &self.feed,
                        replay || native_replay || control.checkpoint_override,
                        control,
                        &mut self.pd,
                    )
                    .await?;
            }
        }
        #[cfg(test)]
        native_rename_test::after_sql(&self.feed).await;
        crate::ddl_ts::post(control, &self.feed, ts, native).await?;
        if coordinated {
            crate::ddl_block::wait(
                control,
                &mut self.pd,
                &self.feed,
                ts,
                "BlockOrWaitReportAfterWrite",
            )
            .await?;
            crate::dispatcher::ddl_passes(
                &self.config,
                &self.feed,
                before,
                &self.jobs,
                ts,
                &physical,
                true,
                control,
            )
            .await?;
        }
        crate::syncpoint::before_checkpoint(control, &mut self.pd, &self.feed, ts - 1, ts).await?;
        let mut after = prepared.clone();
        for change in &changes {
            if change.remove {
                after.tables.retain(|m| m.key != change.key);
            } else {
                after
                    .tables
                    .iter_mut()
                    .find(|m| m.key == change.key)
                    .unwrap()
                    .set(&change.ddl.table)?;
            }
        }
        if historical {
            if control
                .recovery
                .positions
                .get(&0)
                .is_some_and(|p| p.ts <= ts)
            {
                after
                    .validate_target(
                        &mut self.down,
                        &self.feed,
                        control,
                        self.config.snapshot,
                        ts,
                    )
                    .await?;
            }
            if schema
                && !scoped_drop
                && control
                    .recovery
                    .positions
                    .get(&0)
                    .is_none_or(|p| p.ts <= ts)
            {
                crate::schema_ddl::prepare_routed(&job, ts, &prepared.table_route)?
                    .validate_result(&mut self.down)
                    .await?;
            }
            for change in changes.iter().filter(|c| c.execute && !c.remove) {
                if !control.recovery.deferred(&change.ddl.table, ts) {
                    crate::ddl_job::validate(&mut self.down, &self.feed, &change.ddl.table).await?;
                }
            }
        }
        let mut tx = self.down.begin().await?;
        lock(&mut tx, &self.feed, ts - 1).await?;
        for change in changes.iter().filter(|c| {
            c.execute
                && !historical
                && !index_only
                && !prepared
                    .tables
                    .iter()
                    .find(|m| m.key == c.key)
                    .unwrap()
                    .filtered_data
        }) {
            let old = prepared
                .tables
                .iter()
                .find(|m| m.key == change.key)
                .context("missing pre-DDL member")?
                .table()?;
            if job["type"] == 42 {
                crate::ddl_audit::live_table(
                    &mut tx,
                    &change.ddl.table,
                    ts,
                    &self.feed,
                    control,
                    &mut self.pd,
                )
                .await?;
            } else {
                crate::ddl_audit::live(
                    &mut tx,
                    &old,
                    &change.ddl.table,
                    ts,
                    &self.feed,
                    control,
                    &mut self.pd,
                )
                .await?;
            }
        }
        for change in &changes {
            let fingerprint = if change.remove {
                prepared
                    .tables
                    .iter()
                    .find(|m| m.key == change.key)
                    .unwrap()
                    .schema
                    .to_string()
            } else {
                change.ddl.table.fingerprint.clone()
            };
            sqlx::query("INSERT INTO tidb_cdc.schema_history VALUES (?,?,?)")
                .bind(child(&self.feed, change.key))
                .bind(ts)
                .bind(&fingerprint)
                .execute(&mut *tx)
                .await?;
            sqlx::query("UPDATE tidb_cdc.checkpoints SET ts=?,schema_json=? WHERE feed=?")
                .bind(ts)
                .bind(&fingerprint)
                .bind(child(&self.feed, change.key))
                .execute(&mut *tx)
                .await?;
        }
        progress(&mut tx, &self.feed, &after, ts).await?;
        sqlx::query("UPDATE tidb_cdc.checkpoints SET schema_json=? WHERE feed=?")
            .bind(serde_json::to_string(&after)?)
            .bind(&self.feed)
            .execute(&mut *tx)
            .await?;
        if !changes.is_empty()
            || before.views != prepared.views
            || object_job(&self.filter, &job).is_some()
        {
            sqlx::query("INSERT INTO tidb_cdc.schema_history VALUES (?,?,?)")
                .bind(&self.feed)
                .bind(ts)
                .bind(serde_json::to_string(&after)?)
                .execute(&mut *tx)
                .await?;
        }
        sqlx::query("DELETE FROM tidb_cdc.span_blocks WHERE feed=? AND ts<=?")
            .bind(&self.feed)
            .bind(ts)
            .execute(&mut *tx)
            .await?;
        sqlx::query("DELETE FROM tidb_cdc.pending_ddl WHERE feed=?")
            .bind(&self.feed)
            .execute(&mut *tx)
            .await?;
        crate::exchange::finish(&mut tx, &self.feed, ts).await?;
        let completed = if !crate::bdr::skip_ddl(control.bdr_mode, &job)
            && (!renamed_views.is_empty()
                || changes.iter().any(|change| change.execute)
                || object_job(&self.filter, &job).is_some()
                    && !object_ignored(&control.event_filter, &job)?)
        {
            crate::synced_status::record_ddl(&mut tx, &self.feed, ts).await?;
            true
        } else {
            false
        };
        tx.commit().await?;
        if completed {
            crate::ticdc_metrics::sink::record_ddl(control, &self.feed, ddl_started.elapsed());
            control.synced_ts = control.synced_ts.max(ts);
            control
                .stats
                .last_synced_ts
                .fetch_max(ts, std::sync::atomic::Ordering::Relaxed);
        }
        cleanup_witness(&mut self.down, &self.feed, false).await?;
        log::info!(
            "catalog ddl feed={} job={} checkpoint={ts} tables={}",
            self.feed,
            job["id"],
            after.tables.len()
        );
        Ok(after)
    }
    /// Execute an already ordered DDL request on the claimed dispatcher SQL
    /// connection. Initialization remains with the maintainer; do not reopen
    /// the managed feed or recursively distribute this recovery operation.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn apply_dispatched(
        config: Config,
        feed: String,
        down: MySqlConnection,
        pd: Pd,
        jobs: Table,
        before: &Catalog,
        ts: u64,
        job: Value,
        witness: Option<Witness>,
        replay: bool,
        pipeline: Option<&mut crate::pipeline::Pipeline>,
        control: &mut Control,
    ) -> Result<(Catalog, MySqlConnection)> {
        let filter = before.filter.compile()?;
        let mut worker = Self {
            config,
            filter,
            feed,
            pd,
            down,
            jobs,
            mq: control.mq.clone(),
            source_resume: None,
            mq_scheduler: Default::default(),
        };
        let after =
            Box::pin(worker.apply_local(before, ts, job, witness, replay, pipeline, control))
                .await?;
        Ok((after, worker.down))
    }
    #[allow(clippy::too_many_arguments)]
    async fn apply_mq(
        &mut self,
        before: &Catalog,
        prepared: &Catalog,
        changes: &[Change],
        ts: u64,
        job: &Value,
        replay: bool,
        pipeline: Option<&mut crate::pipeline::Pipeline>,
        control: &mut Control,
    ) -> Result<Catalog> {
        let ddl_started = std::time::Instant::now();
        const BEFORE_WRITE: &str = "BlockOrWaitBeforeWrite";
        const AFTER_WRITE: &str = "BlockOrWaitReportAfterWrite";
        let mq = self.mq.as_ref().unwrap();
        // Project source DDL changes before selecting the boundary checkpoint topics.
        // This does not persist progress; broker acknowledgement still comes first.
        let after = prepared.after_changes(changes)?;
        let mut tx = self.down.begin().await?;
        lock(&mut tx, &self.feed, ts - 1).await?;
        if let Some(pipeline) = pipeline {
            let tables = before.tables()?;
            crate::delivery::stream_rows(
                &mut tx,
                &tables.iter().collect::<Vec<_>>(),
                &self.jobs,
                pipeline,
                ts,
                control,
                &mut self.pd,
            )
            .await?;
        }
        let kind = job["type"].as_u64().context("missing DDL type")?;
        let object = object_job(&self.filter, job).is_some();
        let write_object = object && !object_ignored(&control.event_filter, job)?;
        let renamed_views =
            debezium_rename::selected_views(before, job, &control.event_filter, None)?;
        let writing = write_object
            || !renamed_views.is_empty()
            || changes.iter().any(|change| change.execute);
        let old = before
            .tables
            .iter()
            .filter(|member| changes.iter().any(|change| change.key == member.key))
            .map(Member::table)
            .collect::<Result<Vec<_>>>()?;
        let blocked = ddl::blocked_tables(job, &old.iter().collect::<Vec<_>>())?;
        let coordinated = writing
            && crate::ddl_block::coordinated(
                &self.config,
                &self.feed,
                kind,
                &before.tables()?,
                &blocked,
            )
            .await?;
        let physical = crate::ddl_ts::Plan::catalog(
            before, prepared, changes, job, &blocked, write_object,
        )?
        .ids;
        // Storage rows may still be in the current writer's file buffer, unlike
        // the broker sinks. Flush data and its indexes before the durable intent
        // can authorize a successor to replay this DDL without its raw rows.
        // This must not publish T: the DDL and its PASS are still outstanding.
        mq.flush_rows().await?;
        // Earlier DML (including rows at this DDL's TSO) is acknowledged
        // before the intent commits. Keep the pre-DDL catalog and T-1 frontier
        // until every participant acknowledges PASS. Reopen can replay the
        // intent without requiring the old producer cache or capture.
        let pending = mq_ddl::intent(&mut tx, &self.feed, ts, job, replay).await?;
        tx.commit().await?;
        let participants = if coordinated {
            crate::dispatcher::ddl_participants(&self.config, &self.feed, before, &physical).await?
        } else {
            Vec::new()
        };
        let authorities = if coordinated {
            mq_ddl::bind_participants(&self.config, &self.feed, &participants).await?
        } else {
            Vec::new()
        };
        if coordinated {
            crate::dispatcher::ddl_passes_selected(
                &self.config, &self.feed, before, &self.jobs, ts, participants.clone(), false, control,
            )
            .await?;
            if self.config.region_split.is_some() {
                if let (Some(authority), Some(route)) = (&control.authority, participants.first()) {
                    if route.layout_revision > 0 {
                        crate::source::layout::acknowledge_mq_ddl_boundary(
                            authority, &self.feed,
                            self.config.gc_revision.unwrap_or(authority.epoch),
                            route.layout_revision, ts,
                        ).await?;
                    }
                }
            }
            crate::ddl_block::wait(control, &mut self.pd, &self.feed, ts, BEFORE_WRITE).await?;
        }
        let renames = changes
            .iter()
            .filter(|c| c.execute && matches!(kind, 14 | 47))
            .collect::<Vec<_>>();
        if write_object {
            let ddl = crate::schema_ddl::prepare_routed(job, ts, &prepared.table_route)?;
            let info = &job["binlog"]["TableInfo"];
            let previous_info = if kind == 24 && info.is_null() {
                before
                    .views
                    .iter()
                    .find(|view| {
                        crate::view_ddl::name(view).is_ok_and(|(db, name)| {
                            db.eq_ignore_ascii_case(&ddl.table.db)
                                && name.eq_ignore_ascii_case(&ddl.table.name)
                        })
                    })
                    .map(|view| &view["binlog"]["TableInfo"])
            } else {
                None
            };
            mq.ddl_with_metadata(
                &[(ddl.table.db.clone(), ddl.table.name.clone())],
                job["start_ts"].as_u64().unwrap_or(0),
                ts,
                kind,
                crate::schema_ddl::mq_query(&ddl),
                &[],
                Some(crate::mq::DdlMetadata {
                    info,
                    previous_info,
                    header: None,
                    previous: None,
                    target_header: Some(&(
                        ddl.table.target_db().into(),
                        ddl.table.target_name().into(),
                    )),
                    target_previous: None,
                }),
            )
            .await?;
        } else if (!renames.is_empty() || !renamed_views.is_empty()) && mq.logical_renames() {
            // Native codecs describe each source rename, including intermediate
            // names in a real table swap. SQL replay's extra temporary steps
            // must not become additional schema-change records.
            for rename in
                debezium_rename::prepare(job, &renames, &renamed_views, &prepared.table_route)?
            {
                let name = (rename.table.db.clone(), rename.table.name.clone());
                let tables = [&rename.table];
                let info: Value = match &rename.view {
                    Some(view) => view.clone(),
                    None => serde_json::from_str(&rename.table.fingerprint)?,
                };
                let previous = prepared
                    .table_route
                    .compile()?
                    .route(&rename.previous.0, &rename.previous.1)?;
                let target_previous = (previous.schema, previous.table);
                mq.ddl_with_metadata(
                    &[rename.previous.clone(), name.clone()],
                    job["start_ts"].as_u64().unwrap_or(0),
                    ts,
                    14,
                    &rename.query,
                    if rename.view.is_some() { &[] } else { &tables },
                    Some(crate::mq::DdlMetadata {
                        info: &info,
                        previous_info: None,
                        header: Some(&name),
                        previous: Some(&rename.previous),
                        target_header: Some(&(
                            rename.table.target_db().into(),
                            rename.table.target_name().into(),
                        )),
                        target_previous: Some(&target_previous),
                    }),
                )
                .await?;
            }
        } else if !renames.is_empty() || !renamed_views.is_empty() {
            // Preserve the source's atomic pair order, including repeated IDs
            // in swaps, while encoding only the selected tables' target names.
            let events =
                debezium_rename::prepare(job, &renames, &renamed_views, &prepared.table_route)?;
            let clauses = events
                .iter()
                .map(|event| {
                    event
                        .query
                        .trim_end_matches(';')
                        .strip_prefix("RENAME TABLE ")
                        .context("logical rename has no RENAME TABLE clause")
                })
                .collect::<Result<Vec<_>>>()?;
            let names = events
                .iter()
                .flat_map(|event| {
                    [
                        event.previous.clone(),
                        (event.table.db.clone(), event.table.name.clone()),
                    ]
                })
                .collect::<Vec<_>>();
            mq.ddl(
                &names,
                job["start_ts"].as_u64().unwrap_or(0),
                ts,
                kind,
                &format!("RENAME TABLE {}", clauses.join(",")),
                &renames
                    .iter()
                    .map(|change| &change.ddl.table)
                    .collect::<Vec<_>>(),
            )
            .await?;
        } else if kind == 42 && changes.iter().any(|c| c.execute) {
            let names = changes
                .iter()
                .map(|c| (c.ddl.table.db.clone(), c.ddl.table.name.clone()))
                .collect::<Vec<_>>();
            let mut exchange = crate::exchange::Exchange::from_job(job)?;
            for change in changes {
                let old = before
                    .tables
                    .iter()
                    .find(|m| m.key == change.key)
                    .context("EXCHANGE previous member")?
                    .table()?;
                exchange.resolve(&old)?;
            }
            let router = prepared.table_route.compile()?;
            let target_header = router.route(&exchange.names[1].0, &exchange.names[1].1)?;
            let target_header = (target_header.schema, target_header.table);
            let target_previous = router.route(&exchange.names[0].0, &exchange.names[0].1)?;
            let target_previous = (target_previous.schema, target_previous.table);
            mq.ddl_with_metadata(
                &names,
                job["start_ts"].as_u64().unwrap_or(0),
                ts,
                kind,
                &changes[0].ddl.query,
                &changes.iter().map(|c| &c.ddl.table).collect::<Vec<_>>(),
                Some(crate::mq::DdlMetadata {
                    info: &job["binlog"]["TableInfo"],
                    previous_info: None,
                    header: Some(&exchange.names[1]),
                    previous: Some(&exchange.names[0]),
                    target_header: Some(&target_header),
                    target_previous: Some(&target_previous),
                }),
            )
            .await?;
        } else {
            for change in changes.iter().filter(|c| c.execute) {
                mq.ddl(
                    &[(change.ddl.table.db.clone(), change.ddl.table.name.clone())],
                    job["start_ts"].as_u64().unwrap_or(0),
                    ts,
                    change.ddl.job["type"]
                        .as_u64()
                        .context("missing DDL type")?,
                    &change.ddl.query,
                    &[&change.ddl.table],
                )
                .await?;
            }
        }
        for change in changes.iter().filter(|c| !c.execute) {
            mq.observe_schema(&change.ddl.table, ts).await?;
        }
        let before_tables = before.tables()?;
        let after_tables = after.tables()?;
        let dropped_schema = if kind == 2 {
            object_job(&self.filter, job)
        } else {
            None
        };
        let names = crate::mq::checkpoint::after_ddl(
            &before_tables.iter().collect::<Vec<_>>(),
            &after_tables.iter().collect::<Vec<_>>(),
            dropped_schema,
        );
        // Native PASS advances local sink progress before BlockAfterPass and
        // the final DONE response. Publish the broker frontier at that point;
        // keep the recovery checkpoint at T-1 until all responses arrive.
        if coordinated {
            crate::ddl_block::wait(control, &mut self.pd, &self.feed, ts, AFTER_WRITE).await?;
            let spans = participants.iter().map(crate::span_sink::Route::id).collect::<Vec<_>>();
            let stopped = control.stop_receiver();
            let publish = async {
                mq_ddl::wait_passed(
                    &mut self.down, &self.feed, ts, &pending, &spans, &authorities, stopped,
                ).await?;
                mq.resolved(ts, &names).await
            };
            tokio::try_join!(
                crate::dispatcher::ddl_passes_selected(
                    &self.config, &self.feed, before, &self.jobs, ts, participants, true, control,
                ),
                publish,
            )?;
        } else {
            mq.resolved(ts, &names).await?;
        }
        let mut tx = self.down.begin().await?;
        lock(&mut tx, &self.feed, ts - 1).await?;
        mq_ddl::verify_intent(&mut tx, &self.feed, ts, &pending).await?;
        for member in &prepared.tables {
            if !before.tables.iter().any(|m| m.key == member.key) {
                insert_member(&mut tx, &self.feed, member, ts - 1, true).await?;
            }
        }
        for change in changes {
            let fingerprint = if change.remove {
                prepared
                    .tables
                    .iter()
                    .find(|m| m.key == change.key)
                    .unwrap()
                    .schema
                    .to_string()
            } else {
                change.ddl.table.fingerprint.clone()
            };
            sqlx::query("INSERT INTO tidb_cdc.schema_history VALUES (?,?,?)")
                .bind(child(&self.feed, change.key))
                .bind(ts)
                .bind(&fingerprint)
                .execute(&mut *tx)
                .await?;
            sqlx::query("UPDATE tidb_cdc.checkpoints SET ts=?,schema_json=? WHERE feed=?")
                .bind(ts)
                .bind(&fingerprint)
                .bind(child(&self.feed, change.key))
                .execute(&mut *tx)
                .await?;
        }
        progress(&mut tx, &self.feed, &after, ts).await?;
        sqlx::query("UPDATE tidb_cdc.checkpoints SET schema_json=? WHERE feed=?")
            .bind(serde_json::to_string(&after)?)
            .bind(&self.feed)
            .execute(&mut *tx)
            .await?;
        if !changes.is_empty() || before.views != prepared.views || object {
            sqlx::query("INSERT INTO tidb_cdc.schema_history VALUES (?,?,?)")
                .bind(&self.feed)
                .bind(ts)
                .bind(serde_json::to_string(&after)?)
                .execute(&mut *tx)
                .await?;
        }
        if writing {
            crate::synced_status::record_ddl(&mut tx, &self.feed, ts).await?;
        }
        mq_ddl::finish(&mut tx, &self.feed, ts).await?;
        tx.commit().await?;
        if writing {
            crate::ticdc_metrics::sink::record_ddl(control, &self.feed, ddl_started.elapsed());
            control.synced_ts = control.synced_ts.max(ts);
            control
                .stats
                .last_synced_ts
                .fetch_max(ts, std::sync::atomic::Ordering::Relaxed);
        }
        Ok(after)
    }
}
pub(crate) fn object_ignored(engine: &crate::event_filter::Engine, job: &Value) -> Result<bool> {
    let name = if crate::view_ddl::is_view(job) {
        crate::view_ddl::name(job).ok()
    } else if crate::schema_ddl::is_schema(job) {
        job["binlog"]["DBInfo"]["db_name"]["O"]
            .as_str()
            .or_else(|| job["schema_name"].as_str())
            .map(|db| (db, ""))
    } else {
        None
    };
    if let Some((db, name)) = name {
        engine.ddl(db, name, job)
    } else {
        Ok(false)
    }
}
/// Change.execute controls delivery only. All changes still advance metadata.
pub(crate) fn delivery(
    catalog: &mut Catalog,
    changes: &mut [Change],
    job: &Value,
    engine: &crate::event_filter::Engine,
    bdr_mode: bool,
) -> Result<bool> {
    let skipped_bdr = crate::bdr::skip_ddl(bdr_mode, job);
    let ignored_object = object_ignored(engine, job)?;
    for change in changes.iter_mut() {
        let member = catalog
            .tables
            .iter_mut()
            .find(|m| m.key == change.key)
            .context("missing delivery member")?;
        let old = member.table()?;
        let ignored = if crate::schema_ddl::is_schema(job) {
            ignored_object
        } else {
            // Do not classify an unrelated DDL against DML-only rules.
            // The native event classifier rejects some foreign-key actions.
            engine.can_ignore_ddl(&old) && engine.ddl(&old.db, &old.name, job)?
        };
        change.execute &= !ignored && !skipped_bdr;
        if ignored && matches!(job["type"].as_u64(), Some(14 | 47)) {
            member
                .ignored_rename
                .get_or_insert_with(|| crate::table_route::Name::new(&old.db, &old.name));
        } else if change.execute && matches!(job["type"].as_u64(), Some(2 | 3 | 4 | 14 | 47 | 60)) {
            member.ignored_rename = None;
        }
        member.deferred_validation = ignored;
        member.filtered_data |=
            bdr_mode || ignored || engine.divergent(&old) || engine.divergent(&change.ddl.table);
    }
    // EXCHANGE is one atomic operation; native filtering follows its partitioned table.
    if job["type"] == 42 {
        let ignored = changes
            .iter()
            .find(|c| {
                catalog
                    .tables
                    .iter()
                    .find(|m| m.key == c.key)
                    .and_then(|m| m.table().ok())
                    .is_some_and(|t| t.partition.is_some())
            })
            .is_some_and(|c| !c.execute);
        for change in changes.iter_mut() {
            change.execute = !ignored && !skipped_bdr;
            catalog
                .tables
                .iter_mut()
                .find(|m| m.key == change.key)
                .unwrap()
                .deferred_validation = ignored;
            if ignored {
                catalog
                    .tables
                    .iter_mut()
                    .find(|m| m.key == change.key)
                    .unwrap()
                    .filtered_data = true;
            }
        }
    }
    if ignored_object && crate::view_ddl::is_view(job) {
        let (db, name) = crate::view_ddl::name(job)?;
        for view in &mut catalog.views {
            if crate::view_ddl::name(view)? == (db, name) {
                view["ticdc_rs_ignored_delivery"] = json!(true);
            }
        }
    }
    Ok(ignored_object || skipped_bdr)
}
pub(crate) fn ddl_primary(before: &Catalog, job: &Value, ts: u64, source: bool) -> Result<i64> {
    let mut prepared = before.clone();
    let prepare = if source { plan_source } else { plan };
    let changes = prepare(&mut prepared, &before.filter.compile()?, job, ts)
        .map_err(|error| error.context(Fatal(format!("catalog DDL at {ts}"))))?;
    for change in changes {
        if let Some(member) = before.tables.iter().find(|member| member.key == change.key) {
            let old = member.table()?;
            if old.present() {
                return Ok(old.id);
            }
        }
        if change.ddl.table.present() {
            return Ok(change.ddl.table.id);
        }
    }
    Ok(0)
}

pub(crate) fn ddl_writer(before: &Catalog, job: &Value, ts: u64) -> Result<i64> {
    ddl_writer_mode(before, job, ts, false)
}

pub(crate) fn source_ddl_writer(before: &Catalog, job: &Value, ts: u64) -> Result<i64> {
    ddl_writer_mode(before, job, ts, true)
}

fn ddl_writer_mode(before: &Catalog, job: &Value, ts: u64, source: bool) -> Result<i64> {
    let mut prepared = before.clone();
    let prepare = if source { plan_source } else { plan };
    let changes = prepare(&mut prepared, &before.filter.compile()?, job, ts)
        .map_err(|error| error.context(Fatal(format!("catalog DDL at {ts}"))))?;
    // The native table-trigger dispatcher writes catalog/name/physical-ID
    // changes. Moving a data range must not move that writer with it.
    if changes.len() > 1 || matches!(job["type"].as_u64(), Some(14 | 47)) {
        return Ok(0);
    }
    for change in changes {
        if let Some(member) = before.tables.iter().find(|member| member.key == change.key) {
            if change.remove || member.table()?.physical != change.ddl.table.physical {
                return Ok(0);
            }
            let old = member.table()?;
            if old.present() {
                return Ok(old.id);
            }
        }
        if change.ddl.table.present() {
            return Ok(0);
        }
    }
    Ok(0)
}

pub(crate) fn relevant_job(
    catalog: &Catalog,
    filter: &Filter,
    job: &Value,
    ts: u64,
) -> Result<bool> {
    let mut candidate = catalog.clone();
    let changes = plan(&mut candidate, filter, job, ts)
        .map_err(|error| error.context(Fatal(format!("cannot classify DDL scope at {ts}"))))?;
    Ok(!changes.is_empty() || candidate.views != catalog.views)
}
pub(crate) fn object_job<'a>(filter: &Filter, job: &'a Value) -> Option<&'a str> {
    if crate::view_ddl::is_view(job) {
        let (db, name) = crate::view_ddl::name(job).ok()?;
        return filter.matches(db, name).then_some(db);
    }
    if !crate::schema_ddl::is_schema(job) {
        return None;
    }
    job["binlog"]["DBInfo"]["db_name"]["O"]
        .as_str()
        .or_else(|| job["schema_name"].as_str())
        .filter(|db| filter.matches_schema(db))
}
pub(crate) fn plan(
    catalog: &mut Catalog,
    filter: &Filter,
    job: &Value,
    ts: u64,
) -> Result<Vec<Change>> {
    plan_inner(catalog, filter, job, ts, true)
}

pub(crate) fn relevant_source_job(
    catalog: &Catalog,
    filter: &Filter,
    job: &Value,
    ts: u64,
) -> Result<bool> {
    let mut candidate = catalog.clone();
    let changes = plan_source(&mut candidate, filter, job, ts).map_err(|error| {
        error.context(Fatal(format!("cannot classify source DDL scope at {ts}")))
    })?;
    Ok(!changes.is_empty() || candidate.views != catalog.views)
}

pub(crate) fn plan_source(
    catalog: &mut Catalog,
    filter: &Filter,
    job: &Value,
    ts: u64,
) -> Result<Vec<Change>> {
    plan_inner(catalog, filter, job, ts, false)
}

fn plan_inner(
    catalog: &mut Catalog,
    filter: &Filter,
    job: &Value,
    ts: u64,
    render_sql: bool,
) -> Result<Vec<Change>> {
    let mut changes = Vec::new();
    let kind = job["type"].as_u64().context("missing DDL type")?;
    ensure!(
        kind <= u8::MAX as u64,
        "DDL type overflows native ActionType"
    );
    if !crate::filter::ddl_allowed(kind) {
        return Ok(changes);
    }
    if !catalog.table_route.is_empty() && matches!(kind, 230 | 231) {
        catalog.table_route.compile()?.rewrite_ddl(
            job["query"].as_str().unwrap_or(""),
            "",
            kind,
        )?;
    }
    if !catalog.table_route.is_empty() && object_job(filter, job).is_some() {
        crate::schema_ddl::prepare_routed(job, ts, &catalog.table_route)?;
    }
    if crate::view_ddl::is_view(job) {
        if object_job(filter, job).is_some() {
            if render_sql {
                crate::view_ddl::prepare(job, ts)?;
            }
            let (db, name) = crate::view_ddl::name(job)?;
            catalog.views.retain(|view| {
                crate::view_ddl::name(view).is_ok_and(|(d, n)| {
                    !d.eq_ignore_ascii_case(db) || !n.eq_ignore_ascii_case(name)
                })
            });
            if job["type"] == 21 {
                catalog.views.push(job.clone());
            }
        }
        catalog.validate_routes(&changes)?;
        return Ok(changes);
    }
    if kind == 63 {
        if let Some(db) = object_job(filter, job) {
            recover_schema(catalog, filter, job, db, ts, &mut changes)?;
        }
        return Ok(changes);
    }
    if kind == 2 {
        if let Some(db) = object_job(filter, job) {
            catalog.views.retain(|view| {
                crate::view_ddl::name(view).is_ok_and(|(d, _)| !d.eq_ignore_ascii_case(db))
            });
        }
    }
    let targets_known_id = job["table_id"].as_i64().is_some_and(|id| {
        id > 0
            && catalog
                .tables
                .iter()
                .any(|m| m.schema["id"].as_i64() == Some(id))
    }) || kind == 42
        && catalog
            .tables
            .iter()
            .any(|m| m.schema["id"] == job["binlog"]["TableInfo"]["id"]);
    let mut acquired = None;
    if !matches!(kind, 3 | 14 | 25 | 47 | 60) && !targets_known_id {
        for info in infos(job) {
            if info["view"].is_null()
                && info["sequence"].is_null()
                && info["id"].as_i64().is_some_and(|id| id > 0)
                && !catalog.tables.iter().any(|m| m.schema["id"] == info["id"])
                && job["schema_name"]
                    .as_str()
                    .zip(info["name"]["O"].as_str())
                    .is_some_and(|(db, name)| filter.matches(db, name))
                && !eligibility::untracked(catalog, info)
            {
                // A previously ignored table can acquire its first usable
                // key. Replicate the ALTER against the existing downstream
                // table without taking a snapshot of rows written before it.
                if !catalog.force_replicate
                    && matches!(kind, 7 | 12 | 32 | 61)
                    && job["table_id"] == info["id"]
                    && info == &job["binlog"]["TableInfo"]
                    && crate::preflight::eligible(info)
                {
                    let db = job["schema_name"]
                        .as_str()
                        .context("missing ALTER database")?;
                    let name = info["name"]["O"].as_str().context("missing ALTER table")?;
                    let next = Table::from_value(info, db, name)?;
                    let key = catalog.add(&Table::absent(db, name))?;
                    acquired = Some((key, next));
                    continue;
                }
                return Err(Fatal(format!(
                    "unsupported table-discovery DDL {kind}: {}; job={} old_table={} new_table={} known={:?}",
                    job["query"], job["id"], job["table_id"], info["id"],
                    catalog.tables.iter().map(|member| (&member.schema["db_name"], &member.schema["table_name"], &member.schema["id"])).collect::<Vec<_>>()
                ))
                .into());
            }
        }
    }
    if matches!(kind, 3 | 25 | 60) {
        let db = job["schema_name"]
            .as_str()
            .context("missing CREATE database")?;
        for info in infos(job) {
            let Some(name) = info["name"]["O"].as_str() else {
                continue;
            };
            if filter.matches(db, name)
                && !eligibility::untracked(catalog, info)
                && !catalog.tables.iter().any(|m| {
                    m.schema["db_name"]
                        .as_str()
                        .is_some_and(|s| s.to_lowercase() == db.to_lowercase())
                        && m.schema["table_name"]
                            .as_str()
                            .is_some_and(|s| s.to_lowercase() == name.to_lowercase())
                })
            {
                catalog.add(&Table::absent_mode(db, name, catalog.force_replicate))?;
            }
        }
    }
    if matches!(kind, 14 | 47) {
        let all = infos(job);
        for (i, info) in all.iter().enumerate() {
            if all[i + 1..].iter().any(|later| later["id"] == info["id"]) {
                continue;
            }
            let Some(id) = info["id"].as_i64() else {
                continue;
            };
            let db = if kind == 14 {
                job["schema_name"].as_str()
            } else {
                job["involving_schema_info"][2 * i + 1]["database"].as_str()
            }
            .context("missing RENAME destination database")?;
            let name = info["name"]["O"].as_str().context("missing RENAME name")?;
            if !info["view"].is_null() {
                if let Some(pos) = catalog
                    .views
                    .iter()
                    .position(|view| view["binlog"]["TableInfo"]["id"].as_i64() == Some(id))
                {
                    if filter.matches(db, name) {
                        let view = &mut catalog.views[pos];
                        view["schema_name"] = db.into();
                        view["table_name"] = name.into();
                        view["binlog"]["TableInfo"] = (*info).clone();
                    } else {
                        catalog.views.remove(pos);
                    }
                    continue;
                }
            }
            if filter.matches(db, name)
                && !eligibility::untracked(catalog, info)
                && !catalog
                    .tables
                    .iter()
                    .any(|m| m.schema["id"].as_i64() == Some(id))
            {
                return Err(SyncRenameTableFailed {
                    db: db.into(),
                    name: name.into(),
                }
                .into());
            }
        }
    }
    for member in &catalog.tables {
        let table = member.table()?;
        if !table.present()
            && infos(job).iter().any(|info| {
                info["name"]["O"]
                    .as_str()
                    .is_some_and(|name| name.eq_ignore_ascii_case(&table.name))
                    && eligibility::untracked(catalog, info)
            })
        {
            continue;
        }
        let prepare = if render_sql {
            Ddl::from_job
        } else {
            Ddl::from_source_job
        };
        let lost_key = matches!(kind, 6 | 8 | 12 | 33 | 61)
            && table.present()
            && job["table_id"].as_i64() == Some(table.id)
            && eligibility::ineligible(catalog.force_replicate, &job["binlog"]["TableInfo"]);
        let ddl = if let Some((_, next)) = acquired.as_ref().filter(|(key, _)| *key == member.key) {
            // Without the old schema the source ALTER is authoritative.
            Ddl::from_source_job(job.clone(), ts, next)?
        } else if lost_key {
            // Decode the final keyless definition only for this DDL. Retire
            // the subscription immediately after the schema change commits.
            let prior = Table::from_value_mode(&member.schema, &table.db, &table.name, true)?;
            prepare(job.clone(), ts, &prior)?
        } else if kind == 2
            && table.present()
            && job["schema_name"]
                .as_str()
                .is_some_and(|db| db.to_lowercase() == table.db.to_lowercase())
        {
            let mut scoped = job.clone();
            scoped["type"] = json!(4);
            if let Some(old) = member.ignored_rename.as_ref().filter(|_| render_sql) {
                let delivered = Table::absent_mode(&old.schema, &old.table, table.force_replicate);
                prepare(scoped, ts, &delivered)?
            } else {
                prepare(scoped, ts, &table)?
            }
        } else if ddl::relevant(job, &table) {
            prepare(job.clone(), ts, &table)?
        } else {
            continue;
        };
        let remove = lost_key
            || (matches!(kind, 14 | 47) && !filter.matches(&ddl.table.db, &ddl.table.name));
        changes.push(Change {
            key: member.key,
            ddl,
            // The final rename belongs to the selected source table even if
            // its destination is excluded. Remove only its future subscription.
            execute: true,
            remove,
        });
    }
    if kind == 42 && !changes.is_empty() {
        let mut exchange = crate::exchange::Exchange::from_job(job)?;
        for change in &changes {
            exchange.resolve(
                &catalog
                    .tables
                    .iter()
                    .find(|m| m.key == change.key)
                    .unwrap()
                    .table()?,
            )?;
        }
        let query = exchange.query();
        for change in &mut changes {
            change.ddl.query = query.clone();
        }
    }
    if !catalog.table_route.is_empty() {
        let router = catalog.table_route.compile()?;
        for change in &mut changes {
            change.ddl.query = router.rewrite_ddl(
                &change.ddl.query,
                job["schema_name"].as_str().unwrap_or(&change.ddl.table.db),
                change.ddl.job["type"]
                    .as_u64()
                    .context("missing routed DDL type")?,
            )?;
            router.project_table(&mut change.ddl.table)?;
            if let Some((db, name)) = change.ddl.renamed_from.as_ref().filter(|_| render_sql) {
                let old = router.route(db, name)?;
                change.ddl.renamed_from = Some((old.schema, old.table));
            }
        }
        catalog.validate_routes(&changes)?;
    }
    Ok(changes)
}

/// FLASHBACK DATABASE restores rows in place on the downstream. Rebuild
/// subscriptions for the physical tables, retaining views only as metadata.
fn recover_schema(
    catalog: &mut Catalog,
    filter: &Filter,
    job: &Value,
    db: &str,
    ts: u64,
    changes: &mut Vec<Change>,
) -> Result<()> {
    let Some(infos) = job["binlog"]["MultipleTableInfos"].as_array() else {
        // Classification by the parallel queues precedes the historical
        // metadata read. The schema event itself still forms a barrier.
        return Ok(());
    };
    let router = catalog.table_route.compile()?;
    // The schema statement is executed once. Avoid copying the entire
    // recovered database into every per-table checkpoint change.
    let mut schema_job = job.clone();
    schema_job["binlog"]["MultipleTableInfos"] = Value::Null;
    if let Some(args) = schema_job["raw_args"].as_object_mut() {
        if let Some(recover) = args.get_mut("recover_info").and_then(Value::as_object_mut) {
            recover.remove("RecoverTableInfos");
        }
    }
    let statement = crate::schema_ddl::prepare_routed(&schema_job, ts, &catalog.table_route)?;
    let mut slots = std::collections::HashMap::new();
    for member in &catalog.tables {
        if member.schema["db_name"] == db {
            if let Some(name) = member.schema["table_name"].as_str() {
                slots.insert(name.to_owned(), (member.key, member.table()?.present()));
            }
        }
    }
    for info in infos {
        let name = info["name"]["O"]
            .as_str()
            .context("missing recovered table name")?;
        if !filter.matches(db, name) || !info["sequence"].is_null() {
            continue;
        }
        if !info["view"].is_null() {
            catalog
                .views
                .push(crate::view_ddl::baseline(db, info.clone())?);
            continue;
        }
        let Some(mut table) = eligibility::baseline(info, db, name, catalog.force_replicate)?
        else {
            continue;
        };
        router.project_table(&mut table)?;
        let key = match slots.get(name) {
            Some(&(key, present)) => {
                ensure!(!present, "recovered table already exists");
                key
            }
            None => catalog.add(&Table::absent_mode(db, name, catalog.force_replicate))?,
        };
        slots.insert(name.to_owned(), (key, true));
        let mut ddl = statement.clone();
        ddl.table = table;
        changes.push(Change {
            key,
            ddl,
            execute: true,
            remove: false,
        });
    }
    catalog.validate_routes(changes)
}

fn infos(job: &Value) -> Vec<&Value> {
    if let Some(infos) = job["binlog"]["MultipleTableInfos"]
        .as_array()
        .filter(|v| !v.is_empty())
    {
        infos.iter().collect()
    } else {
        vec![&job["binlog"]["TableInfo"]]
    }
}
async fn load(down: &mut MySqlConnection, feed: &str) -> Result<(u64, Catalog)> {
    let row = sqlx::query("SELECT ts,schema_json FROM tidb_cdc.checkpoints WHERE feed=?")
        .bind(feed)
        .fetch_one(down)
        .await?;
    Ok((
        row.try_get("ts")?,
        serde_json::from_str(&row.try_get::<String, _>("schema_json")?)?,
    ))
}

#[derive(Debug)]
pub(crate) struct SyncRenameTableFailed {
    db: String,
    name: String,
}
impl std::fmt::Display for SyncRenameTableFailed {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "ErrSyncRenameTableFailed: an excluded table was renamed into {}.{}",
            self.db, self.name
        )
    }
}
impl std::error::Error for SyncRenameTableFailed {}

#[derive(Debug)]
pub(crate) struct SnapshotLostByGc {
    requested: u64,
    floor: u64,
}
impl SnapshotLostByGc {
    pub(crate) fn new(requested: u64, floor: u64) -> Self {
        Self { requested, floor }
    }
}
impl std::fmt::Display for SnapshotLostByGc {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "[CDC:ErrSnapshotLostByGC]fail to create or maintain changefeed due to snapshot loss caused by GC. checkpoint-ts {} is earlier than or equal to GC safepoint at {}", self.requested, self.floor)
    }
}
impl std::error::Error for SnapshotLostByGc {}

/// Recover the physical table definitions from retained, committed history.
/// Like the native schema store, equality with the retention floor is valid.
pub(crate) async fn physical_catalog(
    down: &mut MySqlConnection,
    feed: &str,
    mut requested: u64,
) -> Result<Catalog> {
    let _timer = crate::ticdc_metrics::operations::schema_query("retained_catalog");
    let floor: Option<u64> =
        sqlx::query_scalar("SELECT MIN(ts) FROM tidb_cdc.schema_history WHERE feed=?")
            .bind(feed)
            .fetch_one(&mut *down)
            .await?;
    let floor = floor.context("catalog has no retained schema history")?;
    if crate::failpoints::active(
        "ticdc-rs/schema/getAllPhysicalTablesGCFastFail",
    )
    .await
    {
        requested = 0;
    }
    if requested < floor {
        return Err(SnapshotLostByGc { requested, floor }.into());
    }
    let schema: String = sqlx::query_scalar(
        "SELECT schema_json FROM tidb_cdc.schema_history WHERE feed=? AND ts<=? ORDER BY ts DESC LIMIT 1",
    )
    .bind(feed)
    .bind(requested)
    .fetch_one(down)
    .await?;
    serde_json::from_str(&schema).context("decode retained physical table catalog")
}
pub(crate) async fn lock(down: &mut MySqlConnection, feed: &str, expected: u64) -> Result<()> {
    let actual: u64 =
        sqlx::query_scalar("SELECT ts FROM tidb_cdc.checkpoints WHERE feed=? FOR UPDATE")
            .bind(feed)
            .fetch_one(down)
            .await?;
    ensure!(
        actual == expected,
        "catalog checkpoint changed concurrently"
    );
    Ok(())
}
async fn insert_member(
    down: &mut MySqlConnection,
    feed: &str,
    member: &Member,
    ts: u64,
    done: bool,
) -> Result<()> {
    let key = child(feed, member.key);
    sqlx::query("INSERT INTO tidb_cdc.checkpoints VALUES (?,?,?)")
        .bind(&key)
        .bind(ts)
        .bind(member.schema.to_string())
        .execute(&mut *down)
        .await?;
    sqlx::query("INSERT INTO tidb_cdc.snapshots (feed,ts,done) VALUES (?,?,?)")
        .bind(&key)
        .bind(ts)
        .bind(done)
        .execute(&mut *down)
        .await?;
    sqlx::query("INSERT INTO tidb_cdc.schema_history VALUES (?,?,?)")
        .bind(&key)
        .bind(ts)
        .bind(member.schema.to_string())
        .execute(&mut *down)
        .await?;
    Ok(())
}
pub(crate) async fn progress(
    down: &mut MySqlConnection,
    feed: &str,
    catalog: &Catalog,
    ts: u64,
) -> Result<()> {
    progress_retaining(down, feed, catalog, ts, None).await
}
pub(crate) fn checkpoint_keys(feed: &str, catalog: &Catalog) -> Vec<String> {
    std::iter::once(feed.to_owned())
        .chain(catalog.tables.iter().map(|member| child(feed, member.key)))
        .collect()
}

pub(crate) async fn update_checkpoints(
    down: &mut MySqlConnection,
    keys: &[String],
    ts: u64,
) -> Result<()> {
    const BASE_BATCH: usize = 128;
    const CHECKPOINT_BATCH: usize = 1024;
    let batch_size = if keys.len() > BASE_BATCH {
        // Account for SQL text interpolation as well as binary binds, since
        // the same connection can execute metadata with either transport.
        let key_bytes = keys.iter().map(String::len).max().unwrap_or_default();
        let bind_bytes = (key_bytes * 2 + 8) as u64;
        let max_packet = down.session_max_allowed_packet().await;
        max_packet.map_or(BASE_BATCH, |bytes| {
            (bytes.saturating_sub(256) / bind_bytes).clamp(1, CHECKPOINT_BATCH as u64) as usize
        })
    } else {
        BASE_BATCH
    };
    for batch in keys.chunks(batch_size) {
        // Small MySQL tables otherwise choose a locking full-index scan.
        let mut query = sqlx::QueryBuilder::<sqlx::MySql>::new(
            "UPDATE tidb_cdc.checkpoints FORCE INDEX (PRIMARY) SET ts=",
        );
        query.push_bind(ts).push(" WHERE feed IN (");
        let mut binds = query.separated(",");
        for key in batch {
            binds.push_bind(key.as_str());
        }
        binds.push_unseparated(")");
        query
            .build()
            .persistent(batch.len() == batch_size && keys.len() > BASE_BATCH)
            .execute(&mut *down)
            .await?;
    }
    Ok(())
}

pub(crate) async fn progress_retaining(
    down: &mut MySqlConnection,
    feed: &str,
    catalog: &Catalog,
    ts: u64,
    active: Option<&std::collections::BTreeSet<String>>,
) -> Result<()> {
    update_checkpoints(down, &checkpoint_keys(feed, catalog), ts).await?;
    crate::syncpoint::retire_pending(down, feed, ts).await?;
    if let Some(active) = active {
        // Current range cursors can already be locked by later DML. Read
        // without locks, then delete only retired layouts by exact primary key.
        let spans: Vec<String> = sqlx::query_scalar(
            "SELECT CAST(span AS CHAR) FROM tidb_cdc.span_checkpoints WHERE feed=? AND ts<=?",
        )
        .bind(feed)
        .bind(ts)
        .fetch_all(&mut *down)
        .await?;
        let retired = spans
            .into_iter()
            .filter(|span| !active.contains(span))
            .collect::<Vec<_>>();
        for spans in retired.chunks(128) {
            let mut query = sqlx::QueryBuilder::<sqlx::MySql>::new(
                "DELETE FROM tidb_cdc.span_checkpoints WHERE feed=",
            );
            query.push_bind(feed).push(" AND span IN (");
            let mut values = query.separated(",");
            for span in spans {
                values.push_bind(span);
            }
            values.push_unseparated(")");
            query.push(" AND ts<=").push_bind(ts);
            query.build().execute(&mut *down).await?;
        }
        return Ok(());
    }
    sqlx::query("DELETE FROM tidb_cdc.span_checkpoints WHERE feed=? AND ts<=?")
        .bind(feed)
        .bind(ts)
        .execute(&mut *down)
        .await?;
    Ok(())
}

#[cfg(test)]
#[path = "progress_test.rs"]
mod progress_tests;
pub(crate) async fn discover(
    up: &mut MySqlConnection,
    http: &reqwest::Client,
    status: &str,
    filter: &Filter,
    force_replicate: bool,
) -> Result<Vec<Value>> {
    let names:Vec<(String,String)>=sqlx::query_as("SELECT CAST(TABLE_SCHEMA AS CHAR),CAST(TABLE_NAME AS CHAR) FROM information_schema.tables WHERE TABLE_TYPE='BASE TABLE' ORDER BY TABLE_SCHEMA,TABLE_NAME").fetch_all(&mut *up).await?;
    let mut result = Vec::new();
    for (db, name) in names {
        if filter.matches(&db, &name) {
            let mut url = reqwest::Url::parse(status)?;
            url.path_segments_mut()
                .map_err(|_| anyhow::anyhow!("invalid STATUS URL"))?
                .clear()
                .extend(["schema", &db, &name]);
            let info = worker::source_schema_value(up, http, url.as_str(), &db, &name)
                .await?
                .context("table disappeared during catalog discovery")?;
            if let Some(table) = eligibility::baseline(&info, &db, &name, force_replicate)? {
                result.push(serde_json::from_str(&table.fingerprint)?);
            }
        }
    }
    Ok(result)
}
pub async fn cleanup_witness(down: &mut MySqlConnection, feed: &str, force: bool) -> Result<()> {
    if !force {
        let pending: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM tidb_cdc.pending_ddl WHERE feed=?")
                .bind(feed)
                .fetch_one(&mut *down)
                .await?;
        if pending != 0 {
            return Ok(());
        }
    }
    let witness: Option<(String, String)> =
        sqlx::query_as("SELECT old_name,new_name FROM tidb_cdc.ddl_witnesses WHERE feed=?")
            .bind(feed)
            .fetch_optional(&mut *down)
            .await?;
    if let Some((old, new)) = witness {
        for name in [old, new] {
            down.execute(
                worker::ddl_sql(
                    feed,
                    &format!("DROP TABLE IF EXISTS tidb_cdc.{}", quote(&name)),
                )
                .as_str(),
            )
            .await?;
        }
        sqlx::query("DELETE FROM tidb_cdc.ddl_witnesses WHERE feed=?")
            .bind(feed)
            .execute(down)
            .await?;
    }
    Ok(())
}
pub async fn status(down: &mut MySqlConnection, feed: &str) -> Result<Value> {
    let (cp, catalog) = load(down, feed).await?;
    let mut tables = Vec::new();
    let prefix = format!("{feed}/table/");
    let copied:u64=sqlx::query_scalar("SELECT CAST(COALESCE(SUM(rows_copied),0) AS UNSIGNED) FROM tidb_cdc.snapshots WHERE LEFT(feed,?)=?").bind(prefix.len() as u64).bind(prefix).fetch_one(&mut *down).await?;
    let mut done = true;
    for members in catalog.tables.chunks(256) {
        let mut query = sqlx::QueryBuilder::<sqlx::MySql>::new(
            "SELECT feed,CAST(done AS UNSIGNED) AS done,rows_copied FROM tidb_cdc.snapshots WHERE feed IN (",
        );
        {
            let mut keys = query.separated(",");
            for member in members {
                keys.push_bind(child(feed, member.key));
            }
            keys.push_unseparated(")");
        }
        let mut states = std::collections::HashMap::new();
        for row in query.build().fetch_all(&mut *down).await? {
            states.insert(
                row.try_get::<Vec<u8>, _>("feed")?,
                (
                    row.try_get::<u64, _>("done")? != 0,
                    row.try_get::<u64, _>("rows_copied")?,
                ),
            );
        }
        for member in members {
            let table = member.table()?;
            let (complete, rows) = states
                .get(child(feed, member.key).as_bytes())
                .copied()
                .ok_or(sqlx::Error::RowNotFound)?;
            done &= complete;
            tables.push(json!({"table":format!("{}.{}",table.db,table.name),"table_id":table.id,"present":table.present(),"snapshot_done":complete,"rows_copied":rows}));
        }
    }
    Ok(
        json!({"checkpoint_tso":cp,"snapshot_done":done,"rows_copied":copied,"tables":tables,"filter":catalog.filter}),
    )
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod routing_test;

#[cfg(test)]
mod participant_read_test;
