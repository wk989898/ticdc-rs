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
mod mq_ddl;
mod mq_scheduler;
pub(crate) mod native;
mod reselect;
pub(crate) mod scheduling;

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
    // Build delivery metadata from source names before projecting any routes.
    pub(crate) fn baseline(
        config: &Config,
        spec: &Spec,
        tables: Vec<Value>,
        views: Vec<Value>,
    ) -> Result<Self> {
        let mut catalog = Self {
            catalog_version: 1,
            table_route: config.table_route.clone(),
            filter: spec.clone(),
            force_replicate: config.force_replicate,
            next_key: 1,
            tables: Vec::with_capacity(tables.len()),
            views,
        };
        let filter = config.event_filter.compile()?;
        for schema in tables {
            let table = Table::from_value(&schema, "", "")?;
            catalog.add_selected(&table, config, &filter)?;
        }
        catalog.route_tables()?;
        Ok(catalog)
    }

    fn add_selected(
        &mut self,
        table: &Table,
        config: &Config,
        filter: &crate::event_filter::Engine,
    ) -> Result<()> {
        self.add(table)?;
        self.tables.last_mut().unwrap().filtered_data = config.bdr_mode || filter.divergent(table);
        Ok(())
    }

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
            if let Err(error) = crate::bdr::validate_schema(down, feed, &table, control).await {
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
    native: bool,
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
impl CatalogIntent<'_> {
    async fn begin_sql_intent(&mut self, tx: &mut MySqlConnection) -> Result<bool> {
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
            return Ok(false);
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
        Ok(true)
    }
}

#[async_trait::async_trait]
impl crate::sql_writer::Batch for CatalogIntent<'_> {
    fn post_flush_progress(&self) -> bool {
        self.native
    }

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
        if !self.native && !self.begin_sql_intent(tx).await? {
            return Ok(0);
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
        if config.native_sql() {
            native::claim(&mut down, &config, &feed, pd.cluster_id).await?;
        } else {
            crate::sql_session::claim(
                &mut down,
                config.authority.as_ref(),
                &feed,
                config.sql_source(pd.cluster_id),
            )
            .await?;
            worker::metadata(&mut down).await?;
            crate::mq::bind(&mut down, &feed, config.mq.as_ref()).await?;
            worker::cancel_stale_ddl(&mut down, &feed, config.authority.as_ref()).await?;
        }
        if config.native_sql() {
            let jobs = crate::preflight::ddl_job_table(pd.clone()).await?;
            native::initialize(&config, &feed, &spec, &mut pd, &mut down).await?;
            return Ok(Self {
                config,
                filter,
                feed,
                pd,
                down,
                jobs,
                mq: None,
                source_resume: None,
                mq_scheduler: Default::default(),
            });
        }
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
            let catalog = Catalog::baseline(&config, &spec, before, views)?;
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
        let sql_ts = ts;
        let ts = config.recovery_checkpoint(&feed, sql_ts).await?;
        ensure!(
            pending.is_none() || ts == sql_ts,
            "checkpoint passed an unfinished DDL"
        );
        if catalog.needs_reselection(&spec, &config)? {
            if ts > sql_ts {
                align_barrier(&mut down, &feed, &catalog, ts, config.authority.as_ref()).await?;
            }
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
        let mut recover_dispatcher = self.config.post_flush_progress()
            || self.config.ordered_transactions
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
                    if self.config.native_sql() {
                        native::claim(&mut self.down, &self.config, &self.feed, self.pd.cluster_id)
                            .await?;
                    } else {
                        crate::sql_session::claim(
                            &mut self.down,
                            self.config.authority.as_ref(),
                            &self.feed,
                            self.config.sql_source(self.pd.cluster_id),
                        )
                        .await?;
                    }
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
                    if self.config.sql_progress.is_some() {
                        // The failed request may have committed an unreported prefix.
                        // Re-establish the safe-mode window after fencing its sockets.
                        control.replicating_ts = 0;
                        control.table_replicating_ts.clear();
                    }
                    validate_target = true;
                    recover_dispatcher = true;
                    reconnect = true;
                }
            }
        }
    }
    // A stopped snapshot must leave the root incomplete for the next startup.
    async fn finish_snapshot(
        &mut self,
        catalog: &Catalog,
        cp: u64,
        control: &mut Control,
    ) -> Result<bool> {
        cleanup_witness(&mut self.down, &self.feed, false).await?;
        // The root is marked done only after every child snapshot commits and
        // releases its temporary GC service. Later DDL members are inserted
        // as done. Reopening all completed children costs O(tables) PD calls
        // after each CREATE and delays incremental schema discovery.
        let snapshot_done = sqlx::query_scalar::<_, u64>(
            "SELECT CAST(done AS UNSIGNED) FROM tidb_cdc.snapshots WHERE feed=?",
        )
        .bind(&self.feed)
        .fetch_optional(&mut self.down)
        .await?;
        if snapshot_done == Some(1) {
            return Ok(true);
        }
        for member in &catalog.tables {
            if control.stopped() {
                return Ok(false);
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
                return Ok(false);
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
            return Ok(false);
        }
        let prefix = format!("{}/table/", self.feed);
        let copied: u64 = sqlx::query_scalar("SELECT CAST(COALESCE(SUM(rows_copied),0) AS UNSIGNED) FROM tidb_cdc.snapshots WHERE LEFT(feed,?)=?")
.bind(prefix.len() as u64)
.bind(&prefix)
.fetch_one(&mut self.down)
.await?;
        sqlx::query("UPDATE tidb_cdc.snapshots SET done=1,rows_copied=? WHERE feed=?")
            .bind(copied)
            .bind(&self.feed)
            .execute(&mut self.down)
            .await?;
        Ok(true)
    }

    async fn step(&mut self, control: &mut Control, validate_target: bool) -> Result<()> {
        let native = self.config.native_sql();
        let (sql_ts, mut catalog, pending) = if native {
            let state = native::read(&self.config, &self.feed)
                .await?
                .context("missing native catalog")?;
            (state.ts, state.catalog, state.pending)
        } else {
            let (ts, catalog) = load(&mut self.down, &self.feed).await?;
            let pending: Option<(u64, String)> =
                sqlx::query_as("SELECT ts,job_json FROM tidb_cdc.pending_ddl WHERE feed=?")
                    .bind(&self.feed)
                    .fetch_optional(&mut self.down)
                    .await?;
            (ts, catalog, pending)
        };
        let mut cp = self.config.recovery_checkpoint(&self.feed, sql_ts).await?;
        control.sql_floor = cp;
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
        if !native && !self.finish_snapshot(&catalog, cp, control).await? {
            return Ok(());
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
        if native {
            control.publish_checkpoint(cp);
        } else {
            control
                .recover_progress(&mut self.down, &self.feed, cp)
                .await?;
        }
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
                    .maintain_catalog(
                        &mut self.pd,
                        &self.feed,
                        puller.pipeline.checkpoint,
                        &mut self.down,
                    )
                    .await?;
                let observed_layout = puller.layout_revision();
                if self.mq.is_some() && self.config.region_split.is_some() && !source_ready {
                    if let (Some(authority), Some(layout)) = (&control.authority, observed_layout) {
                        if puller.pipeline.initialized() {
                            source_ready = crate::source::layout::acknowledge_mq_layout(
                                authority,
                                &self.feed,
                                layout,
                                source_start,
                                puller.pipeline.checkpoint,
                            )
                            .await?;
                        }
                    }
                }
                if source_ready
                    && control.recovery.range_blocks.is_empty()
                    && Box::pin(self.mq_scheduler.tick(
                        &self.config,
                        &self.feed,
                        &catalog,
                        puller.pipeline.checkpoint,
                        &mut self.pd,
                        observed_layout,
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
                        if !native {
                            align_barrier(
                                &mut self.down,
                                &self.feed,
                                &catalog,
                                ts - 1,
                                control.authority.as_ref(),
                            )
                            .await?;
                        }
                        let witness = if !native
                            && self.mq.is_none()
                            && matches!(job["type"].as_u64(), Some(14 | 47))
                        {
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
                        control.sql_floor = ts;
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
        if (adaptive_reconfigure
            || result.as_ref().err().is_some_and(|error: &anyhow::Error| {
                error.is::<crate::source::remote::Reconfigure>() && !error.is::<worker::Stopped>()
            }))
            && (span_sink || self.mq.is_some())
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
        if self.config.sql_progress.is_some() {
            control.publish_checkpoint(ts);
        }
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
        // Only the maintainer owns syncpoint state. Finish all DML at an
        // exact boundary before publishing its downstream mapping.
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
            before_ack(
                &mut self.down,
                &mut self.pd,
                &self.feed,
                catalog,
                pipeline.checkpoint,
                ts,
                control,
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
            let catalog_check = if !control.native_sql() && control.syncpoint.due(ts) {
                if !self.config.ordered_transactions {
                    align_barrier(
                        &mut self.down,
                        &self.feed,
                        catalog,
                        checkpoint,
                        control.authority.as_ref(),
                    )
                    .await?;
                }
                crate::sql_writer::CatalogCheck::Syncpoint
            } else {
                if pipeline.store.next_stamp(checkpoint, ts).await?.is_none() {
                    if control.native_sql() {
                        crate::syncpoint::before_checkpoint(
                            control,
                            &mut self.pd,
                            &self.feed,
                            checkpoint,
                            ts,
                        )
                        .await?;
                    }
                    return Ok(());
                }
                crate::sql_writer::CatalogCheck::PostFlush {
                    check_catalog: false,
                }
            };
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
                catalog_check,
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
            if ordered_sql || control.native_sql() {
                crate::syncpoint::before_checkpoint(control, &mut self.pd, &self.feed, ts, ts)
                    .await?;
            }
            return Ok(());
        }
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
        control
            .stats
            .last_synced_ts
            .fetch_max(control.synced_ts, std::sync::atomic::Ordering::Relaxed);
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
        if self.config.native_sql() {
            return Box::pin(self.apply_local(before, ts, job, None, replay, pipeline, control))
                .await;
        }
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
                .apply_mq(
                    before, &prepared, &changes, ts, &job, replay, pipeline, control,
                )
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
        let native_sql = self.config.native_sql();
        let coordinated = crate::ddl_block::coordinated(
            &self.config,
            &self.feed,
            job["type"].as_u64().context("missing DDL kind")?,
            &tables,
            &blocked,
        )
        .await?;
        if !native_sql && !historical {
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
        let witness = if native_sql || (renames.is_empty() && renamed_views.is_empty()) {
            None
        } else {
            Some(witness.context("missing rename witness")?)
        };
        // Preserve any legacy in-flight witness intent, including a crash
        // before its physical witness table was created. New same-schema
        // single renames reuse their exact durable catalog intent and the existing
        // single-table retry proof on this already-claimed ordered SQL lane.
        let convergent_rename = if !native_sql
            && !schema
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
            if native_sql {
                continue;
            }
            worker::track_table(
                &mut self.down,
                &self.feed,
                change.ddl.table.target_db(),
                change.ddl.table.target_name(),
            )
            .await?;
        }
        if !native_sql && crate::view_ddl::is_view(&job) {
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
        // DML sharing the DDL timestamp goes through the normal writer and
        // its commit admission. On replay the durable intent proves that this
        // prefix already committed, even if the DDL result is still unknown.
        if !native_sql || !replay {
            let mut intent = CatalogIntent {
                native: native_sql,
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
        }
        if native_sql && !replay {
            native::history::begin(
                &self.config,
                &self.feed,
                ts,
                pending,
                if coordinated { &native_plan.ids } else { &[] },
            )
            .await?;
        }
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
        let executes_ddl = schema || !renamed_views.is_empty() || changes.iter().any(|c| c.execute);
        if executes_ddl {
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
                    crate::bdr::validate_schema(
                        &mut self.down,
                        &self.feed,
                        &change.ddl.table,
                        control,
                    )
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
        } else if native_sql && (!renames.is_empty() || !renamed_views.is_empty()) {
            let views = debezium_rename::sql_views(&job, &renamed_views, &prepared.table_route)?;
            native::rename(
                &self.config,
                &mut self.down,
                &self.feed,
                &prepared,
                &renames,
                &views,
                replay || native_replay || control.checkpoint_override,
                &mut self.pd,
                ts,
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
            crate::exchange::execute_with_catalog(
                &mut self.down,
                &self.feed,
                ts,
                &job,
                &old,
                &next,
                native_sql.then_some(&self.config),
            )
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
        let after = prepared.after_changes(&changes)?;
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
                    crate::bdr::validate_schema(
                        &mut self.down,
                        &self.feed,
                        &change.ddl.table,
                        control,
                    )
                    .await?;
                }
            }
        }
        if native_sql {
            native::history::finish(&self.config, &self.feed, before, &after, ts).await?;
            if executes_ddl {
                record_synced_ddl(control, &self.feed, ts, ddl_started.elapsed());
            }
            control.publish_checkpoint(ts);
            log::info!(
                "catalog ddl feed={} job={} checkpoint={ts} tables={}",
                self.feed,
                job["id"],
                after.tables.len()
            );
            return Ok(after);
        }
        let mut tx = self.down.begin().await?;
        lock(&mut tx, &self.feed, ts - 1).await?;
        let mut exchange_tables = Vec::new();
        for change in changes
            .iter()
            .filter(|c| c.execute && !historical && !index_only)
        {
            let member = prepared
                .tables
                .iter()
                .find(|m| m.key == change.key)
                .context("missing pre-DDL member")?;
            if member.filtered_data {
                continue;
            }
            let old = member.table()?;
            if job["type"] == 42 {
                exchange_tables.push((old, &change.ddl.table));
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
        if !exchange_tables.is_empty() {
            crate::ddl_audit::live_exchange(
                &mut tx,
                &exchange_tables,
                ts,
                &self.feed,
                control,
                &mut self.pd,
            )
            .await?;
        }
        let write_history = !changes.is_empty()
            || before.views != prepared.views
            || object_job(&self.filter, &job).is_some();
        persist_catalog(
            &mut tx,
            &self.feed,
            &prepared,
            &after,
            &changes,
            ts,
            write_history,
        )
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
            record_synced_ddl(control, &self.feed, ts, ddl_started.elapsed());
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
        let physical =
            crate::ddl_ts::Plan::catalog(before, prepared, changes, job, &blocked, write_object)?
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
                &self.config,
                &self.feed,
                before,
                &self.jobs,
                ts,
                participants.clone(),
                false,
                control,
            )
            .await?;
            if self.config.region_split.is_some() {
                if let (Some(authority), Some(route)) = (&control.authority, participants.first()) {
                    if route.layout_revision > 0 {
                        crate::source::layout::acknowledge_mq_ddl_boundary(
                            authority,
                            &self.feed,
                            self.config.gc_revision.unwrap_or(authority.epoch),
                            route.layout_revision,
                            ts,
                        )
                        .await?;
                    }
                }
            }
            crate::ddl_block::wait(control, &mut self.pd, &self.feed, ts, BEFORE_WRITE).await?;
        }
        publish_mq_ddl(
            mq.as_ref(),
            before,
            prepared,
            changes,
            ts,
            job,
            write_object,
            &renamed_views,
        )
        .await?;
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
            let spans = participants
                .iter()
                .map(crate::span_sink::Route::id)
                .collect::<Vec<_>>();
            let stopped = control.stop_receiver();
            let publish = async {
                mq_ddl::wait_passed(
                    &mut self.down,
                    &self.feed,
                    ts,
                    &pending,
                    &spans,
                    &authorities,
                    stopped,
                )
                .await?;
                mq.resolved(ts, &names).await
            };
            tokio::try_join!(
                crate::dispatcher::ddl_passes_selected(
                    &self.config,
                    &self.feed,
                    before,
                    &self.jobs,
                    ts,
                    participants,
                    true,
                    control,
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
            record_synced_ddl(control, &self.feed, ts, ddl_started.elapsed());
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
/// Shared DDL projection for the SQL registry and PD cursor paths.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn publish_mq_ddl(
    mq: &crate::mq::Sink,
    before: &Catalog,
    prepared: &Catalog,
    changes: &[Change],
    ts: u64,
    job: &Value,
    write_object: bool,
    renamed_views: &[&Value],
) -> Result<()> {
    let kind = job["type"].as_u64().context("missing DDL type")?;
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
        for rename in debezium_rename::prepare(job, &renames, renamed_views, &prepared.table_route)?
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
        let events = debezium_rename::prepare(job, &renames, renamed_views, &prepared.table_route)?;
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
            let table = &change.ddl.table;
            // DROP leaves an absent table in the new catalog. Keep the old
            // physical paths for storage without registering a new version
            // or exposing the dropped columns to message encoders.
            let mut dropped;
            let table = if table.id == 0 && kind == 4 && mq.storage_window().is_some() {
                dropped = table.clone();
                if let Some(member) = before.tables.iter().find(|m| m.key == change.key) {
                    dropped.physical = member.table()?.physical;
                }
                &dropped
            } else {
                table
            };
            mq.ddl(
                &[(table.db.clone(), table.name.clone())],
                job["start_ts"].as_u64().unwrap_or(0),
                ts,
                change.ddl.job["type"]
                    .as_u64()
                    .context("missing DDL type")?,
                &change.ddl.query,
                &[table],
            )
            .await?;
        }
    }
    for change in changes.iter().filter(|c| !c.execute) {
        mq.observe_schema(&change.ddl.table, ts).await?;
    }
    Ok(())
}

pub(crate) async fn publish_cursor_ddl(
    mq: &crate::mq::Sink,
    before: &Catalog,
    prepared: &Catalog,
    changes: &[Change],
    ts: u64,
    job: &Value,
    engine: &crate::event_filter::Engine,
) -> Result<()> {
    let filter = before.filter.compile()?;
    let object = object_job(&filter, job).is_some() && !object_ignored(engine, job)?;
    let views = debezium_rename::selected_views(before, job, engine, None)?;
    publish_mq_ddl(mq, before, prepared, changes, ts, job, object, &views).await
}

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
            change.ddl.filter_delivery(&old, engine)?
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
pub(crate) async fn load(down: &mut MySqlConnection, feed: &str) -> Result<(u64, Catalog)> {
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

pub(crate) async fn check_schema_floor(mut requested: u64, floor: u64) -> Result<()> {
    if crate::failpoints::active("ticdc-rs/schema/getAllPhysicalTablesGCFastFail").await {
        requested = 0;
    }
    if requested < floor {
        return Err(SnapshotLostByGc { requested, floor }.into());
    }
    Ok(())
}

/// Recover the physical table definitions from retained, committed history.
/// Like the native schema store, equality with the retention floor is valid.
pub(crate) async fn physical_catalog(
    down: &mut MySqlConnection,
    feed: &str,
    requested: u64,
) -> Result<Catalog> {
    let _timer = crate::ticdc_metrics::operations::schema_query("retained_catalog");
    let floor: Option<u64> =
        sqlx::query_scalar("SELECT MIN(ts) FROM tidb_cdc.schema_history WHERE feed=?")
            .bind(feed)
            .fetch_one(&mut *down)
            .await?;
    let floor = floor.context("catalog has no retained schema history")?;
    check_schema_floor(requested, floor).await?;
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
/// Each lane has acknowledged the prefix. Only an exact syncpoint requires
/// a SQL barrier. Ordinary DML and idle frontiers publish through the owner.
pub(crate) async fn before_ack(
    down: &mut MySqlConnection,
    pd: &mut Pd,
    feed: &str,
    catalog: &Catalog,
    checkpoint: u64,
    through: u64,
    control: &mut Control,
) -> Result<()> {
    if control.syncpoint.due(through) {
        crate::syncpoint::before_checkpoint(control, pd, feed, checkpoint, through).await?;
        if control.native_sql() {
            return Ok(());
        }
        align_barrier(down, feed, catalog, through, control.authority.as_ref()).await?;
        control.sql_floor = through;
    }
    Ok(())
}

/// Materialize a confirmed prefix only when entering a SQL metadata protocol
/// that requires an exact predecessor (DDL, syncpoint or selection change).
pub(crate) async fn align_barrier(
    down: &mut MySqlConnection,
    feed: &str,
    catalog: &Catalog,
    ts: u64,
    authority: Option<&crate::presence::Authority>,
) -> Result<()> {
    let mut tx = crate::sql_sink::begin_metadata(down).await?;
    let (previous, schema): (u64, String) =
        sqlx::query_as("SELECT ts,schema_json FROM tidb_cdc.checkpoints WHERE feed=? FOR UPDATE")
            .bind(feed)
            .fetch_one(&mut *tx)
            .await?;
    ensure!(
        previous <= ts && serde_json::from_str::<Value>(&schema)? == serde_json::to_value(catalog)?,
        "SQL barrier or catalog changed during delivery"
    );
    if previous < ts {
        progress(&mut tx, feed, catalog, ts).await?;
    }
    crate::sql_parallel::retire_receipts(&mut tx, feed, ts).await?;
    authority.context("missing SQL authority")?.check().await?;
    tx.commit().await?;
    Ok(())
}

fn record_synced_ddl(control: &mut Control, feed: &str, ts: u64, elapsed: std::time::Duration) {
    crate::ticdc_metrics::sink::record_ddl(control, feed, elapsed);
    control.synced_ts = control.synced_ts.max(ts);
    control
        .stats
        .last_synced_ts
        .fetch_max(ts, std::sync::atomic::Ordering::Relaxed);
}

async fn persist_catalog(
    tx: &mut MySqlConnection,
    feed: &str,
    prepared: &Catalog,
    after: &Catalog,
    changes: &[Change],
    ts: u64,
    write_history: bool,
) -> Result<()> {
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
            .bind(child(feed, change.key))
            .bind(ts)
            .bind(&fingerprint)
            .execute(&mut *tx)
            .await?;
        sqlx::query("UPDATE tidb_cdc.checkpoints SET ts=?,schema_json=? WHERE feed=?")
            .bind(ts)
            .bind(&fingerprint)
            .bind(child(feed, change.key))
            .execute(&mut *tx)
            .await?;
    }
    progress(tx, feed, after, ts).await?;
    let schema = serde_json::to_string(after)?;
    sqlx::query("UPDATE tidb_cdc.checkpoints SET schema_json=? WHERE feed=?")
        .bind(&schema)
        .bind(feed)
        .execute(&mut *tx)
        .await?;
    if write_history {
        sqlx::query("INSERT INTO tidb_cdc.schema_history VALUES (?,?,?)")
            .bind(feed)
            .bind(ts)
            .bind(&schema)
            .execute(&mut *tx)
            .await?;
    }
    sqlx::query("DELETE FROM tidb_cdc.span_blocks WHERE feed=? AND ts<=?")
        .bind(feed)
        .bind(ts)
        .execute(&mut *tx)
        .await?;
    sqlx::query("DELETE FROM tidb_cdc.pending_ddl WHERE feed=?")
        .bind(feed)
        .execute(&mut *tx)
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
fn checkpoint_keys(feed: &str, catalog: &Catalog) -> Vec<String> {
    std::iter::once(feed.to_owned())
        .chain(catalog.tables.iter().map(|member| child(feed, member.key)))
        .collect()
}

async fn update_checkpoints(down: &mut MySqlConnection, keys: &[String], ts: u64) -> Result<()> {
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
    active: Option<&crate::compat::collections::BTreeSet<String>>,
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
mod route_test {
    use super::*;

    struct RouteCapture {
        presence: crate::presence::Presence,
        stop: tokio::sync::watch::Sender<bool>,
        service: crate::dispatcher::Service,
        server: tokio::task::JoinHandle<std::io::Result<()>>,
    }

    impl RouteCapture {
        async fn start(
            config: &mut Config,
            pd: &Pd,
            cluster: &str,
            feed: &str,
            directory: &std::path::Path,
        ) -> Result<Self> {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
            let address = listener.local_addr()?.to_string();
            let (failed, failure) = tokio::sync::watch::channel(false);
            let (stop, stopped) = tokio::sync::watch::channel(false);
            let mut presence =
                crate::presence::Presence::register(&config.pd, cluster, &address, failed).await?;
            ensure!(
                presence.try_lead().await?,
                "first isolated capture did not become coordinator"
            );
            let authority = presence.authority()?;
            let parent = authority
                .assign(
                    feed,
                    b"{\"route_test\":true}".to_vec(),
                    &authority.capture_id,
                )
                .await?;
            config.gc_revision = Some(parent.epoch);
            config.authority = Some(parent);
            config.sql_progress = Some(crate::server::SqlProgress::for_test_feed(feed));
            config.validate()?;
            let event_service = crate::source::remote::Service::new(
                config.clone(),
                presence.registration(),
                pd.clone(),
                directory.join("coordinator"),
                stopped.clone(),
                failure.clone(),
            )?;
            let service = crate::dispatcher::Service::new(
                config.clone(),
                presence.registration(),
                pd.cluster_id,
                directory.join("coordinator"),
                stopped.clone(),
                failure,
            );
            let router = service.clone().router().merge(event_service.router());
            let mut shutdown = stopped;
            let server = tokio::spawn(async move {
                axum::serve(listener, router)
                    .with_graceful_shutdown(
                        async move { crate::presence::fenced(&mut shutdown).await },
                    )
                    .await
            });
            Ok(Self {
                presence,
                stop,
                service,
                server,
            })
        }

        async fn close(mut self, config: &Config, feed: &str, workers_stopped: bool) -> Result<()> {
            self.stop.send_replace(true);
            let pools =
                tokio::time::timeout(Duration::from_secs(30), self.service.wait_closed()).await;
            let server = tokio::time::timeout(Duration::from_secs(30), self.server).await;
            // Stop every writer before releasing its GC protection. Prefix
            // cleanup still needs this capture's live assignment in etcd.
            let released = async {
                pools??;
                server???;
                ensure!(
                    workers_stopped,
                    "shutdown unconfirmed; retain GC protection"
                );
                config.source_pd().await?.release_prefix(feed).await
            }
            .await;
            self.presence.close().await;
            released
        }
    }

    #[derive(Default)]
    struct LiveRuntime {
        stats: Arc<crate::sorter::Stats>,
        stop: Option<tokio::sync::watch::Sender<bool>>,
        task: Option<tokio::task::JoinHandle<Result<()>>>,
    }
    impl LiveRuntime {
        async fn start(&mut self, config: &Config, spec: &Spec, feed: &str) -> Result<()> {
            ensure!(self.task.is_none(), "live runtime is already running");
            let runtime = Multi::open(config.clone(), spec.clone(), feed.into()).await?;
            let (stop, control) = Control::new(config.upstream.clone());
            self.stop = Some(stop);
            self.stats = control.stats.clone();
            self.task = Some(tokio::spawn(runtime.run(control)));
            Ok(())
        }
        async fn stop(&mut self) -> Result<()> {
            if let Some(stop) = self.stop.as_ref() {
                let _ = stop.send(true);
            }
            if let Some(mut task) = self.task.take() {
                match tokio::time::timeout(Duration::from_secs(30), &mut task).await {
                    Ok(result) => {
                        self.stop = None;
                        result??;
                    }
                    Err(error) => {
                        self.task = Some(task);
                        return Err(error.into());
                    }
                }
            }
            Ok(())
        }
        async fn wait(
            &mut self,
            down: &mut MySqlConnection,
            query: &str,
            expected: i64,
        ) -> Result<()> {
            tokio::time::timeout(Duration::from_secs(60), async {
                loop {
                    if self.task.as_ref().is_some_and(|task| task.is_finished()) {
                        let result = self.task.take().context("missing runtime task")?.await?;
                        self.stop = None;
                        anyhow::bail!(
                            "live catalog stopped before its assertion: {result:?}; query={query}"
                        );
                    }
                    match sqlx::query_scalar::<_, i64>(query)
                        .fetch_one(&mut *down)
                        .await
                    {
                        Ok(actual) if actual == expected => return Ok(()),
                        Ok(_) => (),
                        Err(error)
                            if error
                                .as_database_error()
                                .and_then(|e| {
                                    e.try_downcast_ref::<sqlx::mysql::MySqlDatabaseError>()
                                })
                                .is_some_and(|e| matches!(e.number(), 1049 | 1146)) => {}
                        Err(error) => return Err(error.into()),
                    }
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
            })
            .await
            .with_context(|| format!("live catalog assertion timed out: {query}"))?
        }
    }

    async fn live_source_id(up: &mut MySqlConnection, db: &str, name: &str) -> Result<i64> {
        Ok(sqlx::query_scalar("SELECT CAST(TIDB_TABLE_ID AS SIGNED) FROM information_schema.tables WHERE table_schema=? AND table_name=?")
        .bind(db).bind(name).fetch_one(up).await?)
    }
    async fn live_tso(pd: &mut Pd) -> Result<u64> {
        let (physical, logical) = pd.tso().await?;
        Ok(((physical as u64) << 18) | (logical as u64))
    }
    // DML advances the maintainer frontier. SQL metadata advances only at a
    // barrier. Confirm actual sink progress in the coordinator's durable store.
    async fn live_frontier(
        runtime: &mut LiveRuntime,
        config: &Config,
        feed: &str,
        ts: u64,
    ) -> Result<()> {
        let observed = tokio::time::timeout(Duration::from_secs(60), async {
            loop {
                if runtime.task.as_ref().is_some_and(|task| task.is_finished()) {
                    let result = runtime.task.take().context("missing runtime task")?.await?;
                    anyhow::bail!("live catalog stopped before checkpoint {ts}: {result:?}");
                }
                let checkpoint = runtime
                    .stats
                    .sink_checkpoint_ts
                    .load(std::sync::atomic::Ordering::Relaxed);
                if checkpoint >= ts {
                    return Ok::<_, anyhow::Error>(checkpoint);
                }
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        })
        .await
        .with_context(|| format!("live catalog checkpoint did not reach {ts}"))??;
        let progress = config
            .sql_progress
            .as_ref()
            .context("missing managed progress")?;
        let authority = config.authority.as_ref().context("missing maintainer")?;
        progress.publish_for_test(authority, feed, observed).await
    }

    // The nested capture, dispatcher and DDL futures can overflow libtest's
    // default stack in debug builds. Match the CLI worker stack for each
    // runtime, including the isolated dispatcher processes.
    fn run_route_test<F>(case: fn() -> F) -> Result<()>
    where
        F: std::future::Future<Output = Result<()>> + 'static,
    {
        std::thread::Builder::new()
            .stack_size(8 * 1024 * 1024)
            .spawn(move || {
                tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()?
                    .block_on(case())
            })?
            .join()
            .unwrap_or_else(|panic| std::panic::resume_unwind(panic))
    }

    #[test]
    #[ignore = "requires TABLE_ROUTE_TEST_SOURCE/PD/STATUS/TARGET and retained TABLE_ROUTE_TEST_DIRECTORY"]
    fn real_routed_source_snapshot_restart_ddl_and_index_keep_source_identity() -> Result<()> {
        run_route_test(source_snapshot_restart_case_body)
    }

    async fn source_snapshot_restart_case_body() -> Result<()> {
        use std::{fs, path::PathBuf};
        let source_uri = std::env::var("TABLE_ROUTE_TEST_SOURCE")?;
        let target_uri = std::env::var("TABLE_ROUTE_TEST_TARGET")?;
        let pd_uri = std::env::var("TABLE_ROUTE_TEST_PD")?;
        let status_uri = std::env::var("TABLE_ROUTE_TEST_STATUS")?;
        let suffix = uuid::Uuid::new_v4().simple().to_string();
        let source = format!("live_src_{suffix}");
        let extra = format!("live_extra_{suffix}");
        let target = format!("{source}_dst");
        let extra_target = format!("{extra}_dst");
        let directory = PathBuf::from(std::env::var("TABLE_ROUTE_TEST_DIRECTORY")?)
            .join(format!("live-{suffix}"));
        fs::create_dir_all(&directory)?;
        let _ = crate::logging::init(Some(&directory.join("runtime.log")), log::LevelFilter::Info);
        let mut up = crate::sql_sink::connect(&source_uri).await?;
        let mut down = crate::sql_sink::connect(&target_uri).await?;
        let mut pd = Pd::connect(&pd_uri).await?;
        let feed = format!("{}:managed:live-routing:{suffix}", pd.cluster_id);
        let mut config = Config::from_env()?;
        config.upstream = source_uri.clone();
        config.downstream = target_uri.clone();
        config.pd = pd_uri;
        config.status = status_uri;
        config.table = "*.*".into();
        config.snapshot = true;
        config.start_ts = None;
        config.target_ts = 0;
        config.checkpoint_override = false;
        config.mq = None;
        config.span_sinks = false;
        config.region_split = None;
        config.redo_table_scheduling = false;
        config.sorter_dir = Some(directory.join("sorter"));
        config.table_route = crate::table_route::Spec::from_replica(
            &json!({"sink":{"dispatchers":[{"matcher":[format!("{source}.*"),format!("{extra}.*")],"target-schema":"{schema}_dst","target-table":"{table}_dst"}]}}),
        )?;
        let capture = RouteCapture::start(
            &mut config,
            &pd,
            &format!("route-{suffix}"),
            &feed,
            &directory,
        )
        .await?;
        let spec = Spec {
            rules: vec![format!("{source}.*"), format!("{extra}.*")],
            case_sensitive: true,
        };
        fs::write(
            directory.join("ownership.json"),
            serde_json::to_vec_pretty(
                &json!({"feed":feed,"source":[source,extra],"target":[target,extra_target],"rules":config.table_route}),
            )?,
        )?;
        let mut runtime = LiveRuntime::default();
        let result:Result<Value>=async {
        for db in [&source,&extra] {
            up.execute(format!("CREATE DATABASE {} CHARACTER SET utf8mb4 COLLATE utf8mb4_bin",quote(db)).as_str()).await?;
        }
        up.execute(format!("CREATE TABLE {}.base(id BIGINT PRIMARY KEY,u BIGINT,v BIGINT)",quote(&source)).as_str()).await?;
        up.execute(format!("CREATE TABLE {}.other(id BIGINT PRIMARY KEY,v BIGINT)",quote(&extra)).as_str()).await?;
        up.execute(format!("INSERT INTO {}.base VALUES(1,10,100)",quote(&source)).as_str()).await?;
        up.execute(format!("INSERT INTO {}.other VALUES(1,1000)",quote(&extra)).as_str()).await?;
        up.execute(format!("CREATE VIEW {}.v AS SELECT a.id,a.u,a.v,b.v AS other_v FROM {}.base a JOIN {}.other b ON a.id=b.id",quote(&source),quote(&source),quote(&extra)).as_str()).await?;
        let original_id=live_source_id(&mut up,&source,"base").await?;
        let other_id=live_source_id(&mut up,&extra,"other").await?;
        runtime.start(&config,&spec,&feed).await?;
        runtime.wait(&mut down,&format!("SELECT COUNT(*) FROM {}.v_dst WHERE id=1 AND u=10 AND v=100 AND other_v=1000",quote(&target)),1).await?;
        let baseline_tso=live_tso(&mut pd).await?;
        live_frontier(&mut runtime,&config,&feed,baseline_tso).await?;
        runtime.stop().await?;
        let (initial_checkpoint,initial)=load(&mut down,&feed).await?;
        ensure!(initial.table_route==config.table_route,"initial runtime did not persist its immutable route rules");
        let base=initial.tables()?.into_iter().find(|t|t.db==source&&t.name=="base").context("initial source table missing")?;
        ensure!(base.id==original_id&&base.target_db()==target&&base.target_name()=="base_dst","snapshot changed source identity or lost target projection");
        // Source changes commit while delivery is stopped. Reopening must use
        // the old durable catalog until each corresponding DDL is delivered.
        up.execute(format!("DROP VIEW {}.v",quote(&source)).as_str()).await?;
        up.execute(format!("ALTER TABLE {}.base ADD COLUMN note INT DEFAULT 7",quote(&source)).as_str()).await?;
        up.execute(format!("RENAME TABLE {}.base TO {}.moved,{}.other TO {}.other_new",quote(&source),quote(&extra),quote(&extra),quote(&extra)).as_str()).await?;
        up.execute(format!("INSERT INTO {}.moved VALUES(2,20,200,8)",quote(&extra)).as_str()).await?;
        up.execute(format!("INSERT INTO {}.other_new VALUES(2,2000)",quote(&extra)).as_str()).await?;
        up.execute(format!("CREATE VIEW {}.mv AS SELECT a.id,a.u,a.v,a.note,b.v AS other_v FROM {}.moved a JOIN {}.other_new b ON a.id=b.id",quote(&extra),quote(&extra),quote(&extra)).as_str()).await?;
        runtime.start(&config,&spec,&feed).await?;
        runtime.wait(&mut down,&format!("SELECT COUNT(*) FROM {}.mv_dst WHERE (id=1 AND note=7 AND other_v=1000) OR (id=2 AND note=8 AND other_v=2000)",quote(&extra_target)),2).await?;
        let resumed_tso=live_tso(&mut pd).await?;
        live_frontier(&mut runtime,&config,&feed,resumed_tso).await?;
        let (resumed_checkpoint,resumed)=load(&mut down,&feed).await?;
        ensure!(resumed_checkpoint>=initial_checkpoint&&resumed.table_route==config.table_route,"restart lost catalog progress or route binding");
        let moved=resumed.tables()?.into_iter().find(|t|t.db==extra&&t.name=="moved").context("renamed source member missing")?;
        ensure!(moved.id==original_id&&moved.target_qualified()==format!("{}.{}",quote(&extra_target),quote("moved_dst")),"cross-schema rename changed source ID or routed twice");
        ensure!(live_source_id(&mut up,&extra,"moved").await?==original_id&&live_source_id(&mut up,&extra,"other_new").await?==other_id,"source grouped rename did not preserve IDs");
        up.execute(format!("TRUNCATE TABLE {}.moved",quote(&extra)).as_str()).await?;
        let truncated_id=live_source_id(&mut up,&extra,"moved").await?;
        ensure!(truncated_id!=original_id,"source TRUNCATE did not replace its physical ID");
        up.execute(format!("INSERT INTO {}.moved VALUES(9,90,900,9)",quote(&extra)).as_str()).await?;
        up.execute(format!("INSERT INTO {}.other_new VALUES(9,9000)",quote(&extra)).as_str()).await?;
        runtime.wait(&mut down,&format!("SELECT COUNT(*) FROM {}.mv_dst WHERE id=9 AND u=90 AND v=900 AND note=9 AND other_v=9000",quote(&extra_target)),1).await?;
        runtime.wait(&mut down,&format!("SELECT COUNT(*) FROM {}.moved_dst",quote(&extra_target)),1).await?;
        up.execute(format!("ALTER TABLE {}.moved ADD INDEX idx_u(u)",quote(&extra)).as_str()).await?;
        let indexed_tso=live_tso(&mut pd).await?;
        runtime.wait(&mut down,&format!("SELECT COUNT(*) FROM information_schema.statistics WHERE table_schema={} AND table_name='moved_dst' AND index_name='idx_u'",crate::codec::sql_string(&extra_target,0)),1).await?;
        live_frontier(&mut runtime,&config,&feed,indexed_tso).await?;
        runtime.stop().await?;
        // Validate the complete saved source catalog and target schemas again
        // on a new runtime, after downstream index execution has completed.
        runtime.start(&config,&spec,&feed).await?;
        runtime.wait(&mut down,&format!("SELECT COUNT(*) FROM {}.mv_dst WHERE id=9 AND note=9",quote(&extra_target)),1).await?;
        let final_tso=live_tso(&mut pd).await?;
        live_frontier(&mut runtime,&config,&feed,final_tso).await?;
        runtime.stop().await?;
        let (final_barrier,final_catalog)=load(&mut down,&feed).await?;
        let final_checkpoint=config.recovery_checkpoint(&feed,final_barrier).await?;
        ensure!(final_checkpoint>=final_tso,"reopening would lose the acknowledged checkpoint");
        let moved=final_catalog.tables()?.into_iter().find(|t|t.db==extra&&t.name=="moved").context("final source member missing")?;
        ensure!(moved.id==truncated_id&&moved.physical==[truncated_id]&&moved.target_db()==extra_target&&moved.target_name()=="moved_dst","TRUNCATE source identity/target binding was not durably restored");
        // Paused configuration replacement is supported. Opening the desired
        // route consumes its metadata at the same checkpoint, without running
        // a snapshot or creating the replacement target. Restore the original
        // route before continuing delivery and the schema-drop checks below.
        let mut changed=config.clone();let replacement=format!("replacement_{suffix}");
        changed.table_route.rules[0].target_schema=replacement.clone();
        drop(Multi::open(changed.clone(),spec.clone(),feed.clone()).await?);
        let (routed_checkpoint,routed_catalog)=load(&mut down,&feed).await?;
        ensure!(routed_checkpoint==final_checkpoint&&routed_catalog.table_route==changed.table_route&&routed_catalog.filter==spec,"route replacement changed checkpoint/filter or lost desired rules");
        for member in &final_catalog.tables {
            if !member.table()?.present() {continue;}
            let updated=routed_catalog.tables.iter().find(|updated|updated.key==member.key).context("route replacement lost a retained source member")?;
            let before=member.table()?;let after=updated.table()?;
            ensure!(before.source_table()?.fingerprint==after.source_table()?.fingerprint&&before.physical==after.physical&&after.target_db()==replacement&&after.target_name()==before.target_name(),"route replacement changed source identity or did not reproject its target");
        }
        drop(Multi::open(config.clone(),spec.clone(),feed.clone()).await?);
        let (restored_checkpoint,restored_catalog)=load(&mut down,&feed).await?;
        ensure!(restored_checkpoint==final_checkpoint&&restored_catalog.table_route==config.table_route&&restored_catalog.views==final_catalog.views,"route restoration lost checkpoint, rules or source view metadata");
        for member in &final_catalog.tables {
            if !member.table()?.present() {continue;}
            let restored=restored_catalog.tables.iter().find(|restored|restored.key==member.key).context("route restoration lost a retained source member")?;
            ensure!(serde_json::to_value(restored)?==serde_json::to_value(member)?,"route restoration changed retained member metadata");
        }
        let created:i64=sqlx::query_scalar("SELECT COUNT(*) FROM information_schema.schemata WHERE schema_name IN (?,?,?)").bind(&source).bind(&extra).bind(&replacement).fetch_one(&mut down).await?;
        ensure!(created==0,"metadata-only route replacement created a SQL namespace");
        let names:Vec<String>=sqlx::query_scalar("SELECT CAST(table_name AS CHAR) FROM tidb_cdc.table_members WHERE feed=?").bind(&feed).fetch_all(&mut down).await?;
        ensure!(!names.is_empty()&&names.iter().all(|n|n.starts_with(&format!("{target}."))||n.starts_with(&format!("{extra_target}."))||n.starts_with(&format!("{replacement}."))),"source or unapproved names leaked into target memberships");
        fs::write(directory.join("before-drop-catalog.json"),serde_json::to_vec_pretty(&final_catalog)?)?;
        // Whole-schema events must also route an empty source namespace and
        // then the schema containing every remaining selected table/view.
        runtime.start(&config,&spec,&feed).await?;
        up.execute(format!("DROP DATABASE {}",quote(&source)).as_str()).await?;
        up.execute(format!("DROP DATABASE {}",quote(&extra)).as_str()).await?;
        let dropped_tso=live_tso(&mut pd).await?;
        runtime.wait(&mut down,&format!("SELECT COUNT(*) FROM information_schema.schemata WHERE schema_name IN ({},{})",crate::codec::sql_string(&target,0),crate::codec::sql_string(&extra_target,0)),0).await?;
        live_frontier(&mut runtime,&config,&feed,dropped_tso).await?;
        runtime.stop().await?;
        let (dropped_checkpoint,dropped_catalog)=load(&mut down,&feed).await?;
        ensure!(dropped_catalog.views.is_empty()&&dropped_catalog.tables()?.iter().all(|t|!t.present()),"source DROP DATABASE retained live catalog members");
        ensure!(dropped_checkpoint>=final_checkpoint,"source DROP DATABASE lost durable progress");
        fs::write(directory.join("final-catalog.json"),serde_json::to_vec_pretty(&dropped_catalog)?)?;
        Ok(json!({"feed":feed,"source":[source,extra],"target":[target,extra_target],"initial_source_id":original_id,"other_source_id":other_id,"truncated_source_id":truncated_id,"initial_checkpoint":initial_checkpoint,"resumed_checkpoint":resumed_checkpoint,"post_index_checkpoint":final_checkpoint,"final_checkpoint":dropped_checkpoint,"completed":true,"restarts":3,"index":"idx_u","databases_dropped":true,"route_metadata_roundtrip":true,"route_roundtrip_checkpoint":restored_checkpoint,"replacement_namespace_not_created":true,"native_guard_relaxed":false}))
    }.await;
        let stopped = runtime.stop().await;
        let released = capture.close(&config, &feed, stopped.is_ok()).await;
        let outcome = json!({"completed":result.is_ok()&&stopped.is_ok()&&released.is_ok(),"result":result.as_ref().ok(),"error":result.as_ref().err().map(|e|format!("{e:#}")),"runtime_stopped":stopped.is_ok(),"gc_released":released.is_ok()});
        fs::write(
            directory.join("verification.json"),
            serde_json::to_vec_pretty(&outcome)?,
        )?;
        println!("TABLE_ROUTE_RUNTIME_RECEIPT {outcome}");
        result?;
        stopped?;
        released?;
        Ok(())
    }

    fn table(db: &str, name: &str, id: i64) -> Table {
        let mut fixture: Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/sql-batch-native.json"
        ))
        .unwrap();
        let schema = &mut fixture["tables"]["pk"];
        schema["id"] = json!(id);
        schema["charset"] = json!("utf8mb4");
        schema["collate"] = json!("utf8mb4_bin");
        for column in schema["cols"].as_array_mut().unwrap() {
            column["type"]["Charset"] = json!("binary");
            column["type"]["Collate"] = json!("binary");
        }
        Table::from_value(schema, db, name).unwrap()
    }
    fn info(table: &Table) -> Value {
        let mut value: Value = serde_json::from_str(&table.fingerprint).unwrap();
        value["name"] = json!({"O":table.name,"L":table.name.to_lowercase()});
        value
    }
    fn catalog() -> Catalog {
        Catalog { catalog_version: 1, filter: Spec { rules: vec!["*.*".into()], case_sensitive: true },
        table_route: crate::table_route::Spec::from_replica(&json!({"case_sensitive":true,"sink":{"dispatchers":[{"matcher":["*.*"],"target-schema":"dst","target-table":"{table}_r"}]}})).unwrap(),
        force_replicate: false, next_key: 1, tables: Vec::new(), views: Vec::new() }
    }
    fn create(table: &Table) -> Value {
        json!({"type":3,"table_id":table.id,"schema_name":table.db,"table_name":table.name,"query":format!("CREATE TABLE {} (id BIGINT PRIMARY KEY,u BIGINT,v BIGINT)",table.qualified),"binlog":{"TableInfo":info(table)}})
    }

    #[test]
    fn full_catalog_admission_and_restore_keep_source_identity_and_reject_collisions() {
        let mut catalog = catalog();
        catalog.add(&table("a", "t", 41)).unwrap();
        catalog.route_tables().unwrap();
        let restored: Catalog =
            serde_json::from_value(serde_json::to_value(&catalog).unwrap()).unwrap();
        assert_eq!(restored.table_route, catalog.table_route);
        let restored = restored.tables().unwrap();
        assert_eq!(
            (&*restored[0].db, &*restored[0].name, restored[0].id),
            ("a", "t", 41)
        );
        assert_eq!(restored[0].target_qualified(), "`dst`.`t_r`");
        catalog.add(&table("b", "t", 42)).unwrap();
        let before = serde_json::to_value(&catalog).unwrap();
        let error = catalog.route_tables().unwrap_err();
        assert_eq!(
            error
                .downcast_ref::<crate::table_route::Error>()
                .unwrap()
                .native_code(),
            "CDC:ErrTableRouteConflict"
        );
        assert_eq!(
            serde_json::to_value(&catalog).unwrap(),
            before,
            "rejected initial admission changed the catalog"
        );
        let legacy = json!({"catalog_version":1,"filter":{"rules":["*.*"],"case_sensitive":true},"next_key":1,"tables":[]});
        let legacy: Catalog = serde_json::from_value(legacy).unwrap();
        assert_eq!(legacy.table_route, crate::table_route::Spec::default());
        assert!(serde_json::to_value(legacy)
            .unwrap()
            .get("table_route")
            .is_none());
    }

    #[test]
    fn ordered_create_drop_and_multi_rename_validate_the_complete_post_ddl_catalog() {
        let mut before = catalog();
        before.add(&table("a", "t", 41)).unwrap();
        before.add(&table("b", "tmp", 42)).unwrap();
        before.add(&table("b", "other_tmp", 43)).unwrap();
        before.route_tables().unwrap();
        let filter = before.filter.compile().unwrap();
        let original = serde_json::to_value(&before).unwrap();
        let error = plan(
            &mut before.clone(),
            &filter,
            &create(&table("b", "t", 44)),
            100,
        )
        .err()
        .unwrap();
        assert_eq!(
            error
                .downcast_ref::<crate::table_route::Error>()
                .unwrap()
                .code,
            "ErrTableRouteConflict"
        );
        let rename = json!({"type":47,"table_id":42,"schema_name":"b","query":"RENAME TABLE b.tmp TO b.t,b.other_tmp TO b.other_new",
        "involving_schema_info":[{"database":"b","table":"tmp"},{"database":"b","table":"t"},{"database":"b","table":"other_tmp"},{"database":"b","table":"other_new"}],
        "binlog":{"MultipleTableInfos":[info(&table("b","t",42)),info(&table("b","other_new",43))]}});
        let error = plan(&mut before.clone(), &filter, &rename, 101)
            .err()
            .unwrap();
        assert_eq!(
            error
                .downcast_ref::<crate::table_route::Error>()
                .unwrap()
                .code,
            "ErrTableRouteConflict"
        );
        assert_eq!(serde_json::to_value(&before).unwrap(), original);
        let drop = json!({"type":4,"table_id":41,"schema_name":"a","table_name":"t","query":"DROP TABLE a.t"});
        let changes = plan(&mut before, &filter, &drop, 102).unwrap();
        assert_eq!(changes.len(), 1);
        assert!(!changes[0].ddl.table.present());
        before
            .tables
            .iter_mut()
            .find(|m| m.key == changes[0].key)
            .unwrap()
            .set(&changes[0].ddl.table)
            .unwrap();
        let changes = plan(&mut before, &filter, &create(&table("b", "t", 44)), 103).unwrap();
        assert_eq!(changes.len(), 1);
        assert_eq!(changes[0].ddl.table.target_qualified(), "`dst`.`t_r`");
        assert!(changes[0].ddl.query.starts_with("CREATE TABLE `dst`.`t_r`"));
    }

    #[test]
    fn cyclic_renames_route_source_queries_once_and_preserve_physical_ids() {
        let mut catalog = catalog();
        catalog.table_route.rules[0].target_schema = "{schema}_dst".into();
        catalog.add(&table("a", "x", 41)).unwrap();
        catalog.add(&table("a", "y", 42)).unwrap();
        catalog.route_tables().unwrap();
        let job = json!({"type":47,"table_id":41,"schema_name":"a","query":"RENAME TABLE a.x TO a.tmp,a.y TO a.x,a.tmp TO a.y",
        "involving_schema_info":[{"database":"a","table":"x"},{"database":"a","table":"tmp"},{"database":"a","table":"y"},{"database":"a","table":"x"},{"database":"a","table":"tmp"},{"database":"a","table":"y"}],
        "binlog":{"MultipleTableInfos":[info(&table("a","tmp",41)),info(&table("a","x",42)),info(&table("a","y",41))]}});
        let filter = catalog.filter.compile().unwrap();
        let changes = plan(&mut catalog, &filter, &job, 100).unwrap();
        assert_eq!(changes.len(), 2);
        let mut identities = changes
            .iter()
            .map(|c| (c.ddl.table.id, c.ddl.table.name.clone()))
            .collect::<Vec<_>>();
        identities.sort();
        assert_eq!(identities, [(41, "y".into()), (42, "x".into())]);
        for change in &changes {
            assert_eq!(change.ddl.table.physical, [change.ddl.table.id]);
            assert_eq!(change.ddl.table.target_db(), "a_dst");
            assert!(!change.ddl.query.contains("_dst_dst"));
            assert!(change.ddl.query.starts_with("RENAME TABLE `a_dst`."));
            assert!(change.ddl.query.contains(" TO `a_dst`."));
        }
    }

    async fn execute_one(
        catalog: &mut Catalog,
        down: &mut MySqlConnection,
        job: &Value,
        ts: u64,
    ) -> Table {
        let filter = catalog.filter.compile().unwrap();
        let mut prepared = catalog.clone();
        let mut changes = plan(&mut prepared, &filter, job, ts).unwrap();
        assert_eq!(changes.len(), 1);
        let change = changes.remove(0);
        change
            .ddl
            .execute(down, "1:managed:routing-ddl-probe", false)
            .await
            .unwrap();
        prepared
            .tables
            .iter_mut()
            .find(|m| m.key == change.key)
            .unwrap()
            .set(&change.ddl.table)
            .unwrap();
        *catalog = serde_json::from_value(serde_json::to_value(prepared).unwrap()).unwrap();
        change.ddl.table
    }

    #[tokio::test]
    #[ignore = "requires TABLE_ROUTE_TEST_TARGET real MySQL or TiDB"]
    async fn real_routed_table_ddl_preserves_data_and_source_identity_across_restore() {
        let uri = std::env::var("TABLE_ROUTE_TEST_TARGET").unwrap();
        let mut down = crate::sql_sink::connect(&uri).await.unwrap();
        crate::configure_session(&mut down).await.unwrap();
        let suffix = uuid::Uuid::new_v4().simple().to_string();
        let source = format!("ddl_src_{suffix}");
        let moved = format!("ddl_moved_{suffix}");
        let mut catalog = catalog();
        catalog.table_route.rules[0].target_schema = "{schema}_dst".into();
        let mut current = execute_one(
            &mut catalog,
            &mut down,
            &create(&table(&source, "t", 41)),
            100,
        )
        .await;
        assert_eq!(current.id, 41);
        sqlx::query(&format!("{} (1,10,100)", current.replace_prefix()))
            .execute(&mut down)
            .await
            .unwrap();
        let mut after = info(&current.source_table().unwrap());
        let mut column = after["cols"][2].clone();
        column["id"] = json!(4);
        column["name"] = json!({"O":"n","L":"n"});
        column["offset"] = json!(3);
        column["default"] = json!(99);
        column["origin_default"] = json!(99);
        after["cols"].as_array_mut().unwrap().push(column);
        let alter = json!({"type":5,"table_id":41,"schema_name":source,"table_name":"t","query":format!("ALTER TABLE {} ADD COLUMN n BIGINT DEFAULT 99",current.qualified),"binlog":{"TableInfo":after}});
        current = execute_one(&mut catalog, &mut down, &alter, 101).await;
        let values: (i64, i64) = sqlx::query_as(&format!(
            "SELECT u,n FROM {} WHERE id=1",
            current.target_qualified()
        ))
        .fetch_one(&mut down)
        .await
        .unwrap();
        assert_eq!(values, (10, 99));
        let mut after = info(&current.source_table().unwrap());
        after["id"] = json!(42);
        let truncate = json!({"type":11,"table_id":41,"schema_name":source,"table_name":"t","query":format!("TRUNCATE TABLE {}",current.qualified),"binlog":{"TableInfo":after}});
        current = execute_one(&mut catalog, &mut down, &truncate, 102).await;
        assert_eq!(current.physical, [42]);
        let count: i64 = sqlx::query_scalar(&format!(
            "SELECT COUNT(*) FROM {}",
            current.target_qualified()
        ))
        .fetch_one(&mut down)
        .await
        .unwrap();
        assert_eq!(count, 0);
        sqlx::query(&format!("{} (2,20,200,299)", current.replace_prefix()))
            .execute(&mut down)
            .await
            .unwrap();
        let mut after = info(&current.source_table().unwrap());
        after["db_name"] = json!(moved);
        after["table_name"] = json!("renamed");
        after["name"] = json!({"O":"renamed","L":"renamed"});
        let rename = json!({"type":14,"table_id":42,"schema_name":moved,"table_name":"renamed","query":format!("RENAME TABLE {} TO {}.renamed",current.qualified,quote(&moved)),"binlog":{"TableInfo":after}});
        current = execute_one(&mut catalog, &mut down, &rename, 103).await;
        assert_eq!(
            (&*current.db, &*current.name, current.id),
            (&*moved, "renamed", 42)
        );
        assert_eq!(current.target_db(), format!("{moved}_dst"));
        let values: (i64, i64) = sqlx::query_as(&format!(
            "SELECT u,n FROM {} WHERE id=2",
            current.target_qualified()
        ))
        .fetch_one(&mut down)
        .await
        .unwrap();
        assert_eq!(values, (20, 299));
        let drop = json!({"type":4,"table_id":42,"schema_name":moved,"table_name":"renamed","query":format!("DROP TABLE {}",current.qualified)});
        current = execute_one(&mut catalog, &mut down, &drop, 104).await;
        assert!(!current.present());
        let parent = execute_one(
            &mut catalog,
            &mut down,
            &create(&table(&source, "parent", 51)),
            105,
        )
        .await;
        let mut child = table(&moved, "child", 52);
        let mut schema = info(&child);
        schema["fk_info"] = json!([{"state":5,"fk_name":{"O":"fk_parent","L":"fk_parent"},"cols":[{"O":"id"}],"ref_cols":[{"O":"id"}],"ref_schema":{"O":source,"L":source},"ref_table":{"O":"parent","L":"parent"},"on_delete":2,"on_update":2}]);
        child = Table::from_value(&schema, &moved, "child").unwrap();
        let child = execute_one(&mut catalog, &mut down, &create(&child), 106).await;
        assert!(child
            .create_sql(0)
            .unwrap()
            .contains(&format!("REFERENCES {}", parent.target_qualified())));
        for db in [&source, &moved] {
            let exists: i64 = sqlx::query_scalar(
                "SELECT COUNT(*) FROM information_schema.schemata WHERE schema_name=?",
            )
            .bind(db)
            .fetch_one(&mut down)
            .await
            .unwrap();
            assert_eq!(
                exists, 0,
                "source namespace was used as a downstream SQL namespace"
            );
        }
        println!(
            "TABLE_ROUTE_DDL_RECEIPT {{\"source\":\"{source}\",\"moved\":\"{moved}\",\"ddl\":7}}"
        );
        // Keep both target databases for the driver's pre-removal SQL dump.
    }

    // These actors run the production dispatcher in separate test processes so a
    // suspended capture cannot help its successor clean up the old SQL session.
    #[test]
    #[ignore = "owned helper for real_routed_remote_dispatchers_migrate_and_fence_stale_sql"]
    fn routed_remote_dispatcher_actor() -> Result<()> {
        run_route_test(remote_dispatcher_actor_body)
    }

    async fn remote_dispatcher_actor_body() -> Result<()> {
        use std::{fs, path::PathBuf};
        let directory = PathBuf::from(std::env::var("TABLE_ROUTE_ACTOR_DIRECTORY")?);
        fs::create_dir_all(&directory)?;
        let _ = crate::logging::init(
            Some(&directory.join("dispatcher.log")),
            log::LevelFilter::Info,
        );
        let cluster = std::env::var("TABLE_ROUTE_ACTOR_CLUSTER")?;
        let mut config = Config::from_env()?;
        config.upstream = std::env::var("TABLE_ROUTE_TEST_SOURCE")?;
        config.downstream = std::env::var("TABLE_ROUTE_TEST_TARGET")?;
        config.pd = std::env::var("TABLE_ROUTE_TEST_PD")?;
        config.status = std::env::var("TABLE_ROUTE_TEST_STATUS")?;
        config.sorter_dir = Some(directory.join("sorter"));
        let source = Pd::connect(&config.pd).await?.cluster_id;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let address = listener.local_addr()?.to_string();
        let (failed, failure) = tokio::sync::watch::channel(false);
        let (stop, stopped) = tokio::sync::watch::channel(false);
        let mut presence =
            crate::presence::Presence::register(&config.pd, &cluster, &address, failed).await?;
        let event_service = crate::source::remote::Service::new(
            config.clone(),
            presence.registration(),
            Pd::connect(&config.pd).await?,
            directory.clone(),
            stopped.clone(),
            failure.clone(),
        )?;
        let service = crate::dispatcher::Service::new(
            config,
            presence.registration(),
            source,
            directory.clone(),
            stopped.clone(),
            failure.clone(),
        );
        let mut shutdown = stopped;
        let router = service.clone().router().merge(event_service.router());
        let server = tokio::spawn(async move {
            axum::serve(listener, router)
                .with_graceful_shutdown(async move { crate::presence::fenced(&mut shutdown).await })
                .await
        });
        fs::write(
            directory.join("ready.json"),
            serde_json::to_vec_pretty(
                &json!({"capture":presence.capture_id,"address":address,"pid":std::process::id(),"source":source}),
            )?,
        )?;
        let mut failure = failure;
        let outcome = tokio::time::timeout(Duration::from_secs(300), async {
            loop {
                if *failure.borrow_and_update() || directory.join("stop").exists() {
                    return Ok::<(), anyhow::Error>(());
                }
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        })
        .await;
        stop.send_replace(true);
        let closed = tokio::time::timeout(Duration::from_secs(30), service.wait_closed()).await;
        let served = tokio::time::timeout(Duration::from_secs(30), server).await;
        let fenced = *failure.borrow();
        presence.close().await;
        let completed = outcome.is_ok()
            && closed.as_ref().is_ok_and(|r| r.is_ok())
            && served
                .as_ref()
                .is_ok_and(|r| r.as_ref().is_ok_and(|r| r.is_ok()));
        fs::write(
            directory.join("verification.json"),
            serde_json::to_vec_pretty(
                &json!({"completed":completed,"fenced":fenced,"capture":presence.capture_id,"pid":std::process::id(),"pools_closed":closed.as_ref().is_ok_and(|r|r.is_ok())}),
            )?,
        )?;
        outcome??;
        closed??;
        served???;
        Ok(())
    }

    struct RemoteActor {
        process: std::process::Child,
        directory: std::path::PathBuf,
        suspended: bool,
        info: Value,
    }
    impl RemoteActor {
        async fn start(directory: std::path::PathBuf, cluster: &str) -> Result<Self> {
            use std::{
                fs,
                process::{Command, Stdio},
            };
            fs::create_dir_all(&directory)?;
            let log = fs::File::create(directory.join("test.log"))?;
            let process = Command::new(std::env::current_exe()?)
                .args([
                    "--exact",
                    "--ignored",
                    "catalog::route_test::routed_remote_dispatcher_actor",
                    "--nocapture",
                    "--test-threads=1",
                ])
                .env("TABLE_ROUTE_ACTOR_DIRECTORY", &directory)
                .env("TABLE_ROUTE_ACTOR_CLUSTER", cluster)
                .stdout(Stdio::from(log.try_clone()?))
                .stderr(Stdio::from(log))
                .spawn()?;
            let mut actor = Self {
                process,
                directory,
                suspended: false,
                info: Value::Null,
            };
            tokio::time::timeout(Duration::from_secs(60), async {
                while !actor.directory.join("ready.json").exists() {
                    ensure!(
                        actor.process.try_wait()?.is_none(),
                        "remote actor exited before ready: {}",
                        actor.directory.display()
                    );
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
                actor.info =
                    serde_json::from_slice(&fs::read(actor.directory.join("ready.json"))?)?;
                Ok::<(), anyhow::Error>(())
            })
            .await??;
            Ok(actor)
        }
        fn signal(&self, signal: &str) -> Result<()> {
            ensure!(
                std::process::Command::new("kill")
                    .args([signal, &self.process.id().to_string()])
                    .status()?
                    .success(),
                "actor signal failed"
            );
            Ok(())
        }
        async fn close(&mut self) -> Result<Value> {
            if self.suspended {
                self.signal("-CONT")?;
                self.suspended = false;
            }
            std::fs::write(self.directory.join("stop"), b"stop owned actor\n")?;
            tokio::time::timeout(Duration::from_secs(45), async {
                loop {
                    if let Some(status) = self.process.try_wait()? {
                        ensure!(
                            status.success(),
                            "remote actor failed: {}",
                            self.directory.display()
                        );
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
                Ok::<(), anyhow::Error>(())
            })
            .await??;
            Ok(serde_json::from_slice(&std::fs::read(
                self.directory.join("verification.json"),
            )?)?)
        }
    }
    impl Drop for RemoteActor {
        fn drop(&mut self) {
            if self.suspended {
                let _ = self.signal("-CONT");
            }
            let _ = std::fs::write(self.directory.join("stop"), b"parent cleanup\n");
            if self.process.try_wait().ok().flatten().is_none() {
                // Normal and failed test paths explicitly await close. This guard
                // covers an early startup error without leaving an orphan actor.
                let _ = self.process.kill();
                let _ = self.process.wait();
            }
        }
    }

    async fn remote_active(actor: &RemoteActor, feed: &str) -> Result<Option<Value>> {
        let data: Value = reqwest::get(format!(
            "http://{}/api/rust/dispatchers",
            actor.info["address"]
                .as_str()
                .context("actor address missing")?
        ))
        .await?
        .error_for_status()?
        .json()
        .await?;
        Ok(data["items"]
            .as_array()
            .context("dispatcher sessions missing")?
            .iter()
            .find(|v| v["feed"] == feed && v["state"] == "applying")
            .cloned())
    }
    async fn remote_wait_actor(
        actor: &RemoteActor,
        feed: &str,
        down: &mut MySqlConnection,
        processlist: &str,
        target: &str,
    ) -> Result<Value> {
        tokio::time::timeout(Duration::from_secs(60),async {
        loop {
            if let Some(mut session)=remote_active(actor,feed).await? {
                let id=session["session_id"].as_u64().context("dispatcher SQL session missing")?;
                // TiDB optimistic writes encounter a conflicting pessimistic
                // row lock at COMMIT. Keep the actor/session ownership checks
                // and record the actual blocking statement in either mode.
                let commit = if processlist == "cluster_processlist" {
                    " OR UPPER(TRIM(INFO))='COMMIT'"
                } else { "" };
                let query=format!("SELECT INFO FROM information_schema.{processlist} WHERE ID={id} AND (INFO LIKE {}{commit})",crate::codec::sql_string(&format!("%{target}%"),0));
                let statement:Option<String>=sqlx::query_scalar(&query).fetch_optional(&mut *down).await?;
                if let Some(statement)=statement {
                    session["blocked_at_commit"]=json!(statement.trim().eq_ignore_ascii_case("COMMIT"));
                    session["blocked_statement"]=json!(statement);
                    return Ok::<Value,anyhow::Error>(session);
                }
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }).await?
    }
    async fn remote_socket(
        actor: &RemoteActor,
        session: &Value,
        down: &mut MySqlConnection,
        processlist: &str,
    ) -> Result<Value> {
        let id = session["session_id"]
            .as_u64()
            .context("missing SQL session")?;
        let host: String = sqlx::query_scalar(&format!(
            "SELECT CAST(HOST AS CHAR) FROM information_schema.{processlist} WHERE ID={id}"
        ))
        .fetch_one(down)
        .await?;
        let port: u16 = host
            .rsplit(':')
            .next()
            .context("SQL peer port missing")?
            .parse()?;
        let pid = actor.process.id();
        let mut sockets = crate::compat::collections::BTreeSet::new();
        for fd in std::fs::read_dir(format!("/proc/{pid}/fd"))? {
            if let Ok(link) = std::fs::read_link(fd?.path()) {
                let link = link.to_string_lossy();
                if let Some(inode) = link
                    .strip_prefix("socket:[")
                    .and_then(|s| s.strip_suffix(']'))
                {
                    sockets.insert(inode.to_owned());
                }
            }
        }
        let mut owned = false;
        for protocol in ["tcp", "tcp6"] {
            for line in std::fs::read_to_string(format!("/proc/{pid}/net/{protocol}"))?
                .lines()
                .skip(1)
            {
                let fields = line.split_whitespace().collect::<Vec<_>>();
                if fields.len() > 9
                    && sockets.contains(fields[9])
                    && u16::from_str_radix(
                        fields[1].rsplit(':').next().context("TCP port missing")?,
                        16,
                    )? == port
                {
                    owned = true;
                }
            }
        }
        ensure!(
            owned,
            "advertised remote SQL connection is not owned by actor {pid}: {host}"
        );
        Ok(
            json!({"pid":pid,"capture":actor.info["capture"],"session":session,"host":host,"owned_socket":true}),
        )
    }
    async fn remote_move(
        authority: &crate::presence::Authority,
        config: &Config,
        feed: &str,
        table: i64,
        target: &Value,
        source: u64,
    ) -> Result<()> {
        let capture = target["capture"]
            .as_str()
            .context("missing target capture")?;
        authority
            .assign(
                &crate::dispatcher::hint(feed, table),
                serde_json::to_vec(&json!({"capture":capture,"address":target["address"]}))?,
                capture,
            )
            .await?;
        let barrier = authority
            .assign(
                &crate::dispatcher::barrier(feed),
                b"true".to_vec(),
                &authority.capture_id,
            )
            .await?;
        let guard = barrier
            .assign(
                &crate::dispatcher::slot(feed),
                b"{\"guard\":true}".to_vec(),
                &authority.capture_id,
            )
            .await?;
        let mut down = crate::sql_sink::connect(&config.downstream).await?;
        crate::configure_session(&mut down).await?;
        crate::sql_session::claim(
            &mut down,
            Some(&guard),
            &crate::dispatcher::slot(feed),
            Some(source),
        )
        .await?;
        let mut config = config.clone();
        config.authority = Some(guard.clone());
        crate::dispatcher::recover_parallel(&config, feed, source).await?;
        crate::dispatcher::recover_spans(&config, feed, source).await?;
        crate::worker::cancel_stale_ddl(&mut down, feed, Some(&guard)).await?;
        down.close().await?;
        // The prior barrier authority is bound to the exact revision being retired.
        barrier
            .assign(
                &crate::dispatcher::barrier(feed),
                b"false".to_vec(),
                &authority.capture_id,
            )
            .await?;
        Ok(())
    }

    async fn remote_wait_owned_assignment(
        actor: &RemoteActor,
        authority: &crate::presence::Authority,
        feed: &str,
        down: &mut MySqlConnection,
        processlist: &str,
        target: &str,
    ) -> Result<(Value, Value, String, (Vec<u8>, u64))> {
        tokio::time::timeout(Duration::from_secs(60), async {
        let mut retired_observations = Vec::new();
        loop {
            let session = remote_wait_actor(actor, feed, down, processlist, target).await?;
            let id = session["session_id"].as_u64().context("missing old SQL session")?;
            let revision = session["revision"].as_u64().context("missing blocked assignment revision")?;
            let role: Option<String> = sqlx::query_scalar("SELECT CAST(feed AS CHAR) FROM tidb_cdc.worker_connections WHERE session_id=? AND epoch=? AND LEFT(feed,?)=? LIMIT 1")
                .bind(id).bind(revision).bind(crate::dispatcher::slot(feed).len() as u64).bind(crate::dispatcher::slot(feed)).fetch_optional(&mut *down).await?;
            if let Some(role) = role {
                if let Some(saved) = authority.assignment(&role).await? {
                    if saved.1 == revision {
                        match remote_socket(actor, &session, down, processlist).await {
                            Ok(mut socket) => {
                                let registered: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM tidb_cdc.worker_connections WHERE feed=? AND session_id=? AND epoch=?")
                                    .bind(&role).bind(id).bind(revision).fetch_one(&mut *down).await?;
                                if registered == 1 {
                                    socket["retired_setup_observations"] = json!(retired_observations);
                                    return Ok((session, socket, role, saved));
                                }
                            }
                            Err(error) if matches!(error.downcast_ref::<sqlx::Error>(), Some(sqlx::Error::RowNotFound)) => (),
                            Err(error) => return Err(error),
                        }
                    }
                }
            }
            // A placement rebuild can retire an observed blocked socket before
            // the test has acquired its role witness. Reobserve setup while the
            // row lock remains held; every migration/fencing assertion follows
            // only after a live socket, SQL role and assignment agree.
            retired_observations.push(json!({"session_id":id,"revision":revision}));
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .context("blocked remote SQL ownership did not stabilize before migration")?
    }

    #[test]
    #[ignore = "requires TABLE_ROUTE_TEST_SOURCE/PD/STATUS/TARGET and retained TABLE_ROUTE_TEST_DIRECTORY"]
    fn real_routed_remote_dispatchers_migrate_and_fence_stale_sql() -> Result<()> {
        run_route_test(remote_dispatcher_migration_case_body)
    }

    async fn remote_dispatcher_migration_case_body() -> Result<()> {
        use std::{fs, path::PathBuf};
        let suffix = uuid::Uuid::new_v4().simple().to_string();
        let cluster = format!("route-{suffix}");
        let source = format!("remote_src_{suffix}");
        let extra = format!("remote_extra_{suffix}");
        let target = format!("{source}_dst");
        let extra_target = format!("{extra}_dst");
        let directory = PathBuf::from(std::env::var("TABLE_ROUTE_TEST_DIRECTORY")?)
            .join(format!("remote-{suffix}"));
        fs::create_dir_all(&directory)?;
        let _ = crate::logging::init(Some(&directory.join("runtime.log")), log::LevelFilter::Info);
        let mut config = Config::from_env()?;
        config.upstream = std::env::var("TABLE_ROUTE_TEST_SOURCE")?;
        config.downstream = std::env::var("TABLE_ROUTE_TEST_TARGET")?;
        config.pd = std::env::var("TABLE_ROUTE_TEST_PD")?;
        config.status = std::env::var("TABLE_ROUTE_TEST_STATUS")?;
        config.table = "*.*".into();
        config.snapshot = true;
        config.start_ts = None;
        config.target_ts = 0;
        config.checkpoint_override = false;
        config.force_replicate = true;
        config.mq = None;
        config.span_sinks = false;
        config.region_split = None;
        config.redo_table_scheduling = false;
        config.sorter_dir = Some(directory.join("sorter"));
        config.table_route = crate::table_route::Spec::from_replica(
            &json!({"sink":{"dispatchers":[{"matcher":[format!("{source}.*"),format!("{extra}.*")],"target-schema":"{schema}_dst","target-table":"{table}_dst"}]}}),
        )?;
        let spec = Spec {
            rules: vec![format!("{source}.*"), format!("{extra}.*")],
            case_sensitive: true,
        };
        let mut pd = Pd::connect(&config.pd).await?;
        let source_id = pd.cluster_id;
        let feed = format!("{source_id}:managed:remote:{suffix}");
        let capture = RouteCapture::start(&mut config, &pd, &cluster, &feed, &directory).await?;
        let authority = capture.presence.authority()?;
        let mut actors = Vec::new();
        let mut runtime = LiveRuntime::default();
        let mut blocker: Option<MySqlConnection> = None;
        let mut up = crate::sql_sink::connect(&config.upstream).await?;
        let mut down = crate::sql_sink::connect(&config.downstream).await?;
        let version: String = sqlx::query_scalar("SELECT VERSION()")
            .fetch_one(&mut down)
            .await?;
        let processlist = if version.contains("TiDB") {
            "cluster_processlist"
        } else {
            "processlist"
        };
        fs::write(
            directory.join("ownership.json"),
            serde_json::to_vec_pretty(
                &json!({"feed":feed,"source":[source,extra],"target":[target,extra_target],"cluster":cluster,"coordinator":authority.capture_id,"pid":std::process::id(),"rules":config.table_route}),
            )?,
        )?;
        let result:Result<Value>=async {
        actors.push(RemoteActor::start(directory.join("actor1"),&cluster).await?);actors.push(RemoteActor::start(directory.join("actor2"),&cluster).await?);
        for db in [&source,&extra]{up.execute(format!("CREATE DATABASE {} CHARACTER SET utf8mb4 COLLATE utf8mb4_bin",quote(db)).as_str()).await?;}
        for query in [format!("CREATE TABLE {}.a(id BIGINT PRIMARY KEY,n BIGINT)",quote(&source)),format!("CREATE TABLE {}.b(id BIGINT PRIMARY KEY,n BIGINT)",quote(&extra)),format!("CREATE TABLE {}.weak(id BIGINT,n BIGINT)",quote(&extra)),format!("INSERT INTO {}.a VALUES(1,10)",quote(&source)),format!("INSERT INTO {}.b VALUES(1,100)",quote(&extra)),format!("CREATE VIEW {}.v AS SELECT a.id,a.n,b.n AS other_n FROM {}.a a JOIN {}.b b ON a.id=b.id",quote(&source),quote(&source),quote(&extra))]{up.execute(query.as_str()).await?;}
        let initial_id=live_source_id(&mut up,&source,"a").await?;let b_id=live_source_id(&mut up,&extra,"b").await?;
        runtime.start(&config,&spec,&feed).await?;runtime.wait(&mut down,&format!("SELECT COUNT(*) FROM {}.v_dst WHERE id=1 AND n=10 AND other_n=100",quote(&target)),1).await?;
        let baseline=live_tso(&mut pd).await?;live_frontier(&mut runtime,&config,&feed,baseline).await?;
        remote_move(&authority,&config,&feed,initial_id,&actors[0].info,source_id).await?;
        let mut lock=crate::sql_sink::connect(&config.downstream).await?;
        if processlist=="cluster_processlist"{lock.execute("SET tidb_txn_mode='pessimistic'").await?;}
        lock.execute("BEGIN").await?;lock.execute(format!("SELECT n FROM {}.a_dst WHERE id=1 FOR UPDATE",quote(&target)).as_str()).await?;blocker=Some(lock);
        up.execute(format!("BEGIN;UPDATE {}.a SET n=n+1 WHERE id=1;UPDATE {}.b SET n=n+1 WHERE id=1;INSERT INTO {}.weak VALUES(7,70),(7,70);COMMIT",quote(&source),quote(&extra),quote(&extra)).as_str()).await?;
        let (first,first_socket,role,saved)=remote_wait_owned_assignment(&actors[0],&authority,&feed,&mut down,processlist,&target).await?;
        let weak:i64=sqlx::query_scalar(&format!("SELECT COUNT(*) FROM {}.weak_dst",quote(&extra_target))).fetch_one(&mut down).await?;ensure!(weak==0,"blocked remote transaction exposed keyless writes");
        let old_id=first["session_id"].as_u64().context("missing old SQL session")?;
        // Default SQL workers use parallel roles. Capture the assignment that
        // owns this actual blocked socket, rather than the ordered DDL slot.
        let old_revision=first["revision"].as_u64().context("missing blocked assignment revision")?;
        ensure!(saved.1==old_revision,"blocked socket assignment changed before move");
        fs::write(directory.join("blocked-assignment.json"),serde_json::to_vec_pretty(&json!({"role":role,"revision":saved.1,"work":serde_json::from_slice::<Value>(&saved.0)?,"socket":first_socket}))?)?;
        remote_move(&authority,&config,&feed,initial_id,&actors[1].info,source_id).await?;
        let gone:i64=sqlx::query_scalar(&format!("SELECT COUNT(*) FROM information_schema.{processlist} WHERE ID={old_id}")).fetch_one(&mut down).await?;ensure!(gone==0,"move acknowledged before draining old Target SQL");
        blocker.as_mut().context("missing row blocker")?.execute("ROLLBACK").await?;blocker=None;
        let moved_tso=live_tso(&mut pd).await?;live_frontier(&mut runtime,&config,&feed,moved_tso).await?;
        runtime.wait(&mut down,&format!("SELECT COUNT(*) FROM {}.weak_dst WHERE id=7 AND n=70",quote(&extra_target)),2).await?;
        let mut lock=crate::sql_sink::connect(&config.downstream).await?;if processlist=="cluster_processlist"{lock.execute("SET tidb_txn_mode='pessimistic'").await?;}lock.execute("BEGIN").await?;lock.execute(format!("SELECT n FROM {}.a_dst WHERE id=1 FOR UPDATE",quote(&target)).as_str()).await?;blocker=Some(lock);
        up.execute(format!("BEGIN;UPDATE {}.a SET n=n+2 WHERE id=1;INSERT INTO {}.weak VALUES(8,80),(8,80);COMMIT",quote(&source),quote(&extra)).as_str()).await?;
        let expired=remote_wait_actor(&actors[1],&feed,&mut down,processlist,&target).await?;let expired_socket=remote_socket(&actors[1],&expired,&mut down,processlist).await?;
        let expired_id=expired["session_id"].as_u64().context("missing suspended SQL session")?;
        actors[1].signal("-STOP")?;actors[1].suspended=true;
        tokio::time::timeout(Duration::from_secs(60),async{
            loop {if !authority.captures().await?.iter().any(|(id,_)|Some(id.as_str())==actors[1].info["capture"].as_str()){return Ok::<(),anyhow::Error>(());}tokio::time::sleep(Duration::from_millis(100)).await;}
        }).await??;
        // This waits while the row lock is still held and the old actor is
        // suspended. Only the successor can drain the server-side transaction.
        runtime.wait(&mut down,&format!("SELECT COUNT(*) FROM information_schema.{processlist} WHERE ID={expired_id}"),0).await?;
        blocker.as_mut().context("missing row blocker")?.execute("ROLLBACK").await?;blocker=None;
        let takeover_tso=live_tso(&mut pd).await?;live_frontier(&mut runtime,&config,&feed,takeover_tso).await?;
        actors[1].signal("-CONT")?;actors[1].suspended=false;
        // The resumed process must detect expiry itself; a normal stop marker
        // could otherwise race with its registration failure notification.
        tokio::time::timeout(Duration::from_secs(45),async {
            loop {
                if let Some(status)=actors[1].process.try_wait()? {ensure!(status.success(),"stale actor helper failed");return Ok::<(),anyhow::Error>(());}
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        }).await??;
        let fenced:Value=serde_json::from_slice(&fs::read(actors[1].directory.join("verification.json"))?)?;ensure!(fenced["completed"]==true&&fenced["fenced"]==true&&fenced["pools_closed"]==true,"resumed stale actor did not fence: {fenced}");
        fs::write(directory.join("fencing-proof.json"),serde_json::to_vec_pretty(&json!({"first_socket":first_socket,"suspended_socket":expired_socket,"stale_actor":fenced,"lock_released_after_old_session_gone":true}))?)?;
        let (checkpoint,catalog)=load(&mut down,&feed).await?;ensure!(catalog.table_route==config.table_route,"remote delivery changed immutable routing rules");
        runtime.wait(&mut down,&format!("SELECT COUNT(*) FROM {}.weak_dst WHERE id IN(7,8)",quote(&extra_target)),4).await?;
        runtime.wait(&mut down,&format!("SELECT COUNT(*) FROM {}.a_dst WHERE id=1 AND n=13",quote(&target)),1).await?;
        // A header carrying a retired assignment must be rejected before its
        // forged future frontier or catalog can reach SQL.
        let mut jobs:Value=reqwest::get(format!("{}/schema/mysql/tidb_ddl_job",config.status)).await?.error_for_status()?.json().await?;jobs["db_name"]=json!("mysql");jobs["table_name"]=json!("tidb_ddl_job");
        let old:Value=serde_json::from_slice(&saved.0)?;
        let header=serde_json::to_vec(&json!({"feed":feed,"revision":saved.1,"checkpoint":checkpoint,"ts":checkpoint+(1<<30),"catalog":catalog,"jobs":jobs,"operation":old["operation"]}))?;
        let mut body=(header.len() as u32).to_be_bytes().to_vec();body.extend(header);body.extend([0;4]);
        let response=reqwest::Client::new().post(format!("http://{}/api/rust/dispatchers/apply",actors[0].info["address"].as_str().context("missing actor address")?)).body(body).send().await?;let status=response.status();let rejected:Value=response.json().await?;ensure!(status.as_u16()==503&&rejected["error"].as_str().is_some_and(|s|s.contains("assignment changed")),"stale routed header accepted: {status} {rejected}");
        for query in [format!("DROP VIEW {}.v",quote(&source)),format!("ALTER TABLE {}.a ADD COLUMN note INT DEFAULT 7",quote(&source)),format!("RENAME TABLE {}.a TO {}.moved,{}.b TO {}.other_new",quote(&source),quote(&extra),quote(&extra),quote(&extra)),format!("TRUNCATE TABLE {}.moved",quote(&extra)),format!("INSERT INTO {}.moved VALUES(9,90,9)",quote(&extra)),format!("INSERT INTO {}.other_new VALUES(9,900)",quote(&extra)),format!("DELETE FROM {}.weak WHERE id=7 LIMIT 1",quote(&extra)),format!("CREATE VIEW {}.mv AS SELECT a.id,a.n,a.note,b.n AS other_n FROM {}.moved a JOIN {}.other_new b ON a.id=b.id",quote(&extra),quote(&extra),quote(&extra)),format!("ALTER TABLE {}.moved ADD INDEX idx_n(n)",quote(&extra))]{up.execute(query.as_str()).await?;}
        let truncated_id=live_source_id(&mut up,&extra,"moved").await?;ensure!(truncated_id!=initial_id,"TRUNCATE kept original Source ID");
        let ddl_tso=live_tso(&mut pd).await?;live_frontier(&mut runtime,&config,&feed,ddl_tso).await?;
        runtime.wait(&mut down,&format!("SELECT COUNT(*) FROM {}.mv_dst WHERE id=9 AND n=90 AND note=9 AND other_n=900",quote(&extra_target)),1).await?;
        runtime.wait(&mut down,&format!("SELECT COUNT(*) FROM {}.weak_dst",quote(&extra_target)),3).await?;
        runtime.stop().await?;
        let(final_checkpoint,final_catalog)=load(&mut down,&feed).await?;
        ensure!(final_checkpoint>=checkpoint&&final_catalog.table_route==config.table_route,"remote DDL lost progress or routing");
        let moved=final_catalog.tables()?.into_iter().find(|t|t.db==extra&&t.name=="moved").context("remote renamed member missing")?;
        ensure!(moved.id==truncated_id&&moved.target_db()==extra_target&&moved.target_name()=="moved_dst","remote catalog lost Source identity/Target overlay");
        let source_names:i64=sqlx::query_scalar("SELECT COUNT(*) FROM information_schema.schemata WHERE schema_name IN (?,?)").bind(&source).bind(&extra).fetch_one(&mut down).await?;ensure!(source_names==0,"remote SQL created Source namespace");
        let memberships:Vec<String>=sqlx::query_scalar("SELECT CAST(table_name AS CHAR) FROM tidb_cdc.table_members WHERE feed=?").bind(&feed).fetch_all(&mut down).await?;
        ensure!(memberships.iter().all(|name|name.starts_with(&format!("{target}."))||name.starts_with(&format!("{extra_target}."))),"remote memberships leaked Source names: {memberships:?}");
        // Recover an actual current Rows assignment before testing the SQL
        // catalog guard. Its revision is valid, while its route spec is forged.
        crate::dispatcher::recover(&config,&feed,source_id).await?;
        let current=authority.assignment(&crate::dispatcher::slot(&feed)).await?.context("missing recovered assignment")?;
        let current_work:Value=serde_json::from_slice(&current.0)?;
        let mut forged=serde_json::to_value(&final_catalog)?;
        forged["table_route"]["rules"][0]["target-schema"]=json!("unexpected_remote_target");
        let header=serde_json::to_vec(&json!({"feed":feed,"revision":current.1,"checkpoint":final_checkpoint,"ts":final_checkpoint+1,"catalog":forged,"jobs":jobs,"operation":current_work["operation"]}))?;
        // Rows requests require a nonempty transaction. A correctly framed
        // delete for the current Source physical key reaches the catalog guard
        // before DML, unlike an empty request rejected by transport admission.
        use prost::Message as _;
        let mut key=moved.prefix.clone();key.extend_from_slice(&(9_u64^(1<<63)).to_be_bytes());
        let event=crate::cdcpb::event::Row{key,start_ts:final_checkpoint,commit_ts:final_checkpoint+1,op_type:2,r#type:crate::cdcpb::event::LogType::Committed as i32,..Default::default()};
        let entries=crate::cdcpb::event::Entries{entries:vec![event]}.encode_to_vec();
        let mut body=(header.len() as u32).to_be_bytes().to_vec();body.extend(header);body.extend((entries.len() as u32).to_be_bytes());body.extend(entries);body.extend([0;4]);
        let response=reqwest::Client::builder().timeout(Duration::from_secs(20)).build()?.post(format!("http://{}/api/rust/dispatchers/apply",current_work["target"]["address"].as_str().context("current actor address missing")?)).body(body).send().await?;
        let status=response.status();let mutated:Value=response.json().await?;
        ensure!(status.as_u16()==503&&mutated["error"].as_str().is_some_and(|s|s.contains("catalog changed")),"mutated routed catalog accepted: {status} {mutated}");
        ensure!(load(&mut down,&feed).await?.0==final_checkpoint,"mutated route advanced the durable checkpoint");
        let retained:i64=sqlx::query_scalar(&format!("SELECT COUNT(*) FROM {}.moved_dst WHERE id=9 AND n=90 AND note=9",quote(&extra_target))).fetch_one(&mut down).await?;
        ensure!(retained==1,"forged route request changed Target data");
        fs::write(directory.join("rejected-catalog.json"),serde_json::to_vec_pretty(&mutated)?)?;
        fs::write(directory.join("final-catalog.json"),serde_json::to_vec_pretty(&final_catalog)?)?;
        Ok(json!({"completed":true,"feed":feed,"source":[source,extra],"target":[target,extra_target],"initial_id":initial_id,"other_id":b_id,"truncated_id":truncated_id,"final_checkpoint":final_checkpoint,"checkpoint_before_ddl":checkpoint,"first_socket":first_socket,"suspended_socket":expired_socket,"stale_actor":fenced,"stale_header_rejected":rejected,"weak_rows":3,"native_guard_relaxed":false,"separate_actor_processes":true}))
    }.await;
        // Release test locks even on failure, then stop the actual source runtime.
        if let Some(mut lock) = blocker.take() {
            let _ = lock.execute("ROLLBACK").await;
        }
        let runtime_stopped = runtime.stop().await;
        let mut actor_results = Vec::new();
        let mut actors_closed = true;
        for actor in &mut actors {
            match actor.close().await {
                Ok(v) => actor_results.push(v),
                Err(e) => {
                    actors_closed = false;
                    actor_results
                        .push(json!({"error":format!("{e:#}"),"directory":actor.directory}));
                }
            }
        }
        let gc_released = capture
            .close(&config, &feed, runtime_stopped.is_ok() && actors_closed)
            .await;
        let completed =
            result.is_ok() && runtime_stopped.is_ok() && actors_closed && gc_released.is_ok();
        let outcome = json!({"completed":completed,"result":result.as_ref().ok(),"error":result.as_ref().err().map(|e|format!("{e:#}")),"runtime_stopped":runtime_stopped.is_ok(),"actors_closed":actors_closed,"actors":actor_results,"gc_released":gc_released.is_ok()});
        fs::write(
            directory.join("verification.json"),
            serde_json::to_vec_pretty(&outcome)?,
        )?;
        println!("TABLE_ROUTE_REMOTE_RECEIPT {outcome}");
        result?;
        runtime_stopped?;
        gc_released?;
        ensure!(completed, "remote route test cleanup failed");
        Ok(())
    }

    #[test]
    fn original_static_route_conflicts_preserve_all_source_groups_and_native_diagnostics() {
        let fixture: Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/original-router-registry-cases.json"
        ))
        .unwrap();
        assert_eq!(
            fixture["commit"],
            "07713a9579ca948514e5e208cb8aa81a2afc6790"
        );
        let rows: Vec<_> = fixture["observations"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|row| row["root"] == "TestValidateNoStaticRouteConflict")
            .collect();
        assert_eq!(rows.len(), 3);
        for (index, row) in rows.iter().enumerate() {
            assert_eq!(row["sequence"], index + 1);
            assert_eq!(row["kind"], "static");
            let mut catalog = catalog();
            catalog.table_route = crate::table_route::Spec {
                case_sensitive: row["case_sensitive"].as_bool().unwrap(),
                rules: serde_json::from_value(row["rules"].clone()).unwrap(),
            };
            let mut source_id = 1;
            // Both original groups belong to the same initial catalog. Preserve
            // group and name order so the first conflicting source pair agrees.
            for group in row["groups"].as_array().unwrap() {
                for name in group.as_array().unwrap() {
                    catalog
                        .add(&table(
                            name["schema"].as_str().unwrap(),
                            name["table"].as_str().unwrap(),
                            source_id,
                        ))
                        .unwrap();
                    source_id += 1;
                }
            }
            let before = serde_json::to_value(&catalog).unwrap();
            let result = catalog.validate_routes(&[]);
            let code = result.as_ref().err().map(|error| {
                error
                    .downcast_ref::<crate::table_route::Error>()
                    .expect("static conflict lost its native error type")
                    .native_code()
            });
            assert_eq!(serde_json::to_value(code).unwrap(), row["code"], "{row}");
            let message = result
                .err()
                .map(|error| error.to_string())
                .unwrap_or_default();
            // Exact observed diagnostics include all target and source substrings
            // asserted in the original root, as well as its error category.
            assert_eq!(message, row["error"].as_str().unwrap(), "{row}");
            assert_eq!(serde_json::to_value(&catalog).unwrap(), before);
        }
    }
}

#[cfg(test)]
mod status_test {
    //! Exact status semantics and the actual SQL budget against real TiDB.
    use super::*;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    static OBSERVING: AtomicBool = AtomicBool::new(false);
    static QUERIES: AtomicUsize = AtomicUsize::new(0);

    struct QueryObserver;
    impl log::Log for QueryObserver {
        fn enabled(&self, metadata: &log::Metadata<'_>) -> bool {
            metadata.target() == "sqlx::query"
        }
        fn log(&self, record: &log::Record<'_>) {
            if self.enabled(record.metadata())
                && OBSERVING.load(Ordering::Relaxed)
                && record
                    .args()
                    .to_string()
                    .contains("FROM tidb_cdc.snapshots WHERE feed")
            {
                QUERIES.fetch_add(1, Ordering::Relaxed);
            }
        }
        fn flush(&self) {}
    }

    async fn observed_status(down: &mut MySqlConnection, feed: &str) -> (Result<Value>, usize) {
        QUERIES.store(0, Ordering::Relaxed);
        OBSERVING.store(true, Ordering::Relaxed);
        let value = status(down, feed).await;
        OBSERVING.store(false, Ordering::Relaxed);
        (value, QUERIES.load(Ordering::Relaxed))
    }

    #[tokio::test]
    #[ignore = "requires CATALOG_STATUS_TEST_TARGET real TiDB"]
    async fn status_preserves_exact_members_and_aggregate_with_bounded_snapshot_queries(
    ) -> Result<()> {
        const NAME: &str = "catalog::status_test::status_preserves_exact_members_and_aggregate_with_bounded_snapshot_queries";
        // Keep the SQL observer isolated from other tests and application loggers.
        if std::env::var_os("TICDC_STATUS_QUERY_OBSERVER_CHILD").is_none() {
            let output = std::process::Command::new(std::env::current_exe()?)
                .args([
                    "--exact",
                    NAME,
                    "--ignored",
                    "--nocapture",
                    "--test-threads=1",
                ])
                .env("TICDC_STATUS_QUERY_OBSERVER_CHILD", "1")
                .output()?;
            print!("{}", String::from_utf8_lossy(&output.stdout));
            eprint!("{}", String::from_utf8_lossy(&output.stderr));
            ensure!(
                output.status.success(),
                "isolated real status regression failed"
            );
            return Ok(());
        }
        static LOGGER: QueryObserver = QueryObserver;
        log::set_logger(&LOGGER)?;
        log::set_max_level(log::LevelFilter::Debug);
        let url = std::env::var("CATALOG_STATUS_TEST_TARGET")?;
        let mut down = crate::sql_sink::connect(&url).await?;
        crate::worker::metadata(&mut down).await?;
        let feed = format!("status_é_%_{}", uuid::Uuid::new_v4().simple());
        let prefix = format!("{feed}/table/");
        let orphan = child(&feed, 999);
        let foreign = format!("{feed}_neighbor/table/1");
        let fixture: Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/preflight-catalog.json"
        ))?;
        let mut catalog = Catalog {
            catalog_version: 1,
            filter: Spec {
                rules: vec!["*.*".into()],
                case_sensitive: false,
            },
            table_route: Default::default(),
            force_replicate: false,
            next_key: 1000,
            tables: Vec::new(),
            views: Vec::new(),
        };
        let mut expected = Vec::new();
        let mut states = Vec::new();
        let mut copied = 777_u64; // A retired child remains in the total.
        for n in (0..300_u64).rev() {
            let name = format!("t_{n}");
            let mut schema = fixture["tables"][0].clone();
            schema["id"] = json!(50_000 + n);
            schema["db_name"] = json!("status_fixture");
            schema["table_name"] = json!(name);
            schema["name"] = json!({"O":name,"L":name});
            if n == 9 {
                schema = json!({"absent":true,"db_name":"status_fixture","table_name":name});
            }
            let key = 1000 + n;
            let rows = 3 * (n + 1);
            let complete = n != 17;
            expected.push(json!({"table":format!("status_fixture.{name}"),"table_id":if n==9 {0}else{50_000+n},"present":n!=9,"snapshot_done":complete,"rows_copied":rows}));
            states.push((child(&feed, key), complete, rows));
            copied += rows;
            catalog.tables.push(Member {
                key,
                schema,
                deferred_validation: false,
                filtered_data: false,
                ignored_rename: None,
                parsed: Arc::default(),
            });
        }
        let result = async {
        sqlx::query("INSERT INTO tidb_cdc.checkpoints (feed,ts,schema_json) VALUES (?,?,?)")
            .bind(&feed).bind(987_u64).bind(serde_json::to_string(&catalog)?)
            .execute(&mut down).await?;
        let mut insert = sqlx::QueryBuilder::<sqlx::MySql>::new("INSERT INTO tidb_cdc.snapshots (feed,ts,done,rows_copied) ");
        insert.push_values(states.iter().map(|(feed,done,rows)|(feed.as_str(),*done,*rows)).chain([(orphan.as_str(),true,777_u64),(foreign.as_str(),true,999_999_u64)]), |mut row,(feed,done,rows)| { row.push_bind(feed).push_bind(987_u64).push_bind(done).push_bind(rows); });
        insert.build().execute(&mut down).await?;

        let (status, queries) = observed_status(&mut down, &feed).await;
        ensure!(status? == json!({"checkpoint_tso":987,"snapshot_done":false,"rows_copied":copied,"tables":expected,"filter":catalog.filter}), "status changed member order, absent/incomplete state, identity, or aggregate rows");
        // The old per-table SELECTs must be observed, not silently skipped.
        ensure!(queries > 0, "SQL observer did not see snapshot reads");
        sqlx::query("UPDATE tidb_cdc.snapshots SET done=TRUE WHERE feed=?")
            .bind(child(&feed,1017)).execute(&mut down).await?;
        expected.iter_mut().for_each(|table| table["snapshot_done"] = json!(true));
        let (complete, complete_queries) = observed_status(&mut down, &feed).await;
        ensure!(complete? == json!({"checkpoint_tso":987,"snapshot_done":true,"rows_copied":copied,"tables":expected,"filter":catalog.filter}), "completed snapshot status changed");

        sqlx::query("DELETE FROM tidb_cdc.snapshots WHERE feed=?")
            .bind(child(&feed,1004)).execute(&mut down).await?;
        let (missing, _) = observed_status(&mut down, &feed).await;
        ensure!(missing.err().is_some_and(|error| matches!(error.downcast_ref::<sqlx::Error>(),Some(sqlx::Error::RowNotFound))), "missing member returned partial status instead of RowNotFound");

        catalog.tables.clear();
        sqlx::query("UPDATE tidb_cdc.checkpoints SET schema_json=? WHERE feed=?")
            .bind(serde_json::to_string(&catalog)?).bind(&feed).execute(&mut down).await?;
        let (empty, empty_queries) = observed_status(&mut down, &feed).await;
        ensure!(empty? == json!({"checkpoint_tso":987,"snapshot_done":true,"rows_copied":copied-15,"tables":[],"filter":catalog.filter}), "empty catalog lost historical copied rows");
        ensure!(empty_queries == 0, "empty catalog issued member snapshot queries");
        println!("STATUS_QUERY_RESULT {}",json!({"members":300,"partial_queries":queries,"complete_queries":complete_queries,"empty_queries":empty_queries,"exact_json":true,"missing_row_rejected":true,"historical_sum_preserved":true,"foreign_prefix_excluded":true}));
        ensure!(queries <= 4 && complete_queries <= 4, "status query budget exceeded: {queries}/{complete_queries} snapshot reads for 300 members");
        Ok::<(),anyhow::Error>(())
    }.await;
        sqlx::query("DELETE FROM tidb_cdc.snapshots WHERE LEFT(feed,?)=? OR feed=?")
            .bind(prefix.len() as u64)
            .bind(&prefix)
            .bind(&foreign)
            .execute(&mut down)
            .await?;
        sqlx::query("DELETE FROM tidb_cdc.checkpoints WHERE feed=?")
            .bind(&feed)
            .execute(&mut down)
            .await?;
        result
    }
}

#[cfg(test)]
mod native_rename_test {
    //! Actual catalog entry; private SQL data and a bootstrapped independent PD.
    use super::*;
    use crate::compat::collections::BTreeMap;
    use std::sync::{LazyLock, Mutex};
    use tokio::sync::oneshot;

    struct Pause {
        entered: oneshot::Sender<()>,
        resume: oneshot::Receiver<()>,
    }
    static PAUSES: LazyLock<Mutex<BTreeMap<String, Pause>>> = LazyLock::new(Mutex::default);
    pub(super) async fn after_sql(feed: &str) {
        let pause = PAUSES.lock().unwrap().remove(feed);
        if let Some(pause) = pause {
            let _ = pause.entered.send(());
            let _ = pause.resume.await;
        }
    }

    async fn connect(
        target: &str,
        authority: &crate::presence::Authority,
        feed: &str,
        source: u64,
    ) -> MySqlConnection {
        let mut down = crate::sql_sink::connect(target).await.unwrap();
        crate::configure_session(&mut down).await.unwrap();
        crate::sql_session::claim(&mut down, Some(authority), feed, Some(source))
            .await
            .unwrap();
        down
    }

    #[tokio::test]
    #[ignore = "requires owned NATIVE_RENAME_TEST_TARGET and bootstrapped independent NATIVE_RENAME_TEST_PD"]
    async fn single_catalog_rename_preserves_rows_and_reports_native_job_budget() {
        crate::failpoints::init().unwrap();
        let target = std::env::var("NATIVE_RENAME_TEST_TARGET").unwrap();
        let endpoint = std::env::var("NATIVE_RENAME_TEST_PD").unwrap();
        let mut observations = Vec::new();
        for case in ["fresh", "legacy-intent", "post-sql-cancel"] {
            let token = uuid::Uuid::new_v4().simple().to_string();
            let (failed, _) = tokio::sync::watch::channel(false);
            let mut presence = crate::presence::Presence::register(
                &endpoint,
                &format!("rename-{token}"),
                "127.0.0.1:1",
                failed,
            )
            .await
            .unwrap();
            assert!(presence.try_lead().await.unwrap());
            let owner = presence.authority().unwrap();
            let mut pd = Pd::connect(&endpoint).await.unwrap();
            let (physical, logical) = pd.tso().await.unwrap();
            let ts = (physical as u64) << 18 | logical as u64;
            let feed = format!("{}:managed:{token}:rename", pd.cluster_id);
            let db = format!("rename_{token}");
            let parent = owner
                .assign(&feed, b"rename".to_vec(), &owner.local_capture_id)
                .await
                .unwrap();
            let mut observer = crate::sql_sink::connect(&target).await.unwrap();
            worker::metadata(&mut observer).await.unwrap();
            observer
                .execute(format!("CREATE DATABASE {}", quote(&db)).as_str())
                .await
                .unwrap();
            let mut job: Value =
                serde_json::from_str(include_str!("../../../tests/fixtures/add-column-job.json"))
                    .unwrap();
            let mut info = job["binlog"]["TableInfo"].clone();
            info["cols"].as_array_mut().unwrap().truncate(2);
            info["name"] = json!({"O":"original","L":"original"});
            let table = Table::from_value(&info, &db, "original").unwrap();
            observer
                .execute(table.create_sql(0).unwrap().as_str())
                .await
                .unwrap();
            observer
                .execute(format!("INSERT INTO {} VALUES(7,'preserved')", table.qualified).as_str())
                .await
                .unwrap();
            let physical_id:i64=sqlx::query_scalar("SELECT CAST(TIDB_TABLE_ID AS SIGNED) FROM information_schema.tables WHERE table_schema=? AND table_name='original'").bind(&db).fetch_one(&mut observer).await.unwrap();
            let mut catalog = Catalog {
                catalog_version: 1,
                table_route: Default::default(),
                filter: Spec {
                    rules: vec![format!("{db}.*")],
                    case_sensitive: true,
                },
                force_replicate: false,
                next_key: 1,
                tables: vec![],
                views: vec![],
            };
            catalog.add(&table).unwrap();
            job["type"] = json!(14);
            job["state"] = json!(4);
            job["schema_name"] = json!(db);
            job["table_name"] = json!("original");
            job["table_id"] = json!(table.id);
            job["query"] = json!(format!(
                "RENAME TABLE {} TO {}.renamed",
                table.qualified,
                quote(&db)
            ));
            info["name"] = json!({"O":"renamed","L":"renamed"});
            job["binlog"]["TableInfo"] = info;
            job["binlog"]["finished_ts"] = json!(ts);
            let mut prepared = catalog.clone();
            plan(&mut prepared, &catalog.filter.compile().unwrap(), &job, ts).unwrap();
            let witness = Witness {
                old: format!("rename_old_{token}"),
                new: format!("rename_new_{token}"),
            };
            for (key, schema) in [
                (&feed, serde_json::to_string(&catalog).unwrap()),
                (&child(&feed, 1), table.fingerprint.clone()),
            ] {
                sqlx::query("INSERT INTO tidb_cdc.checkpoints VALUES(?,?,?)")
                    .bind(key)
                    .bind(ts - 1)
                    .bind(schema)
                    .execute(&mut observer)
                    .await
                    .unwrap();
            }
            if case == "legacy-intent" {
                let pending = serde_json::to_string(&Pending {
                    native_history: false,
                    catalog_job: job.clone(),
                    witness: Some(witness.clone()),
                })
                .unwrap();
                sqlx::query("INSERT INTO tidb_cdc.pending_ddl VALUES(?,?,?)")
                    .bind(&feed)
                    .bind(ts)
                    .bind(pending)
                    .execute(&mut observer)
                    .await
                    .unwrap();
                sqlx::query("INSERT INTO tidb_cdc.ddl_witnesses VALUES(?,?,?)")
                    .bind(&feed)
                    .bind(&witness.old)
                    .bind(&witness.new)
                    .execute(&mut observer)
                    .await
                    .unwrap();
                sqlx::query("UPDATE tidb_cdc.checkpoints SET schema_json=? WHERE feed=?")
                    .bind(serde_json::to_string(&prepared).unwrap())
                    .bind(&feed)
                    .execute(&mut observer)
                    .await
                    .unwrap();
            }
            let floor: u64 = sqlx::query_scalar(
                "SELECT CAST(COALESCE(MAX(JOB_ID),0) AS UNSIGNED) FROM information_schema.ddl_jobs",
            )
            .fetch_one(&mut observer)
            .await
            .unwrap();
            let mut config = Config::from_env().unwrap();
            config.downstream = target.clone();
            config.pd = endpoint.clone();
            config.authority = Some(parent.clone());
            config.span_sinks = false;
            config.snapshot = false;
            config.table = format!("{db}.original");
            let jobs = table.clone();
            let down = connect(&target, &parent, &feed, pd.cluster_id).await;
            let (stop, mut control) = Control::new(String::new());
            control.configure(&config);
            let paused = case == "post-sql-cancel";
            let (_after, returned) = if paused {
                let (entered, waiting) = oneshot::channel();
                let (resume, continued) = oneshot::channel();
                assert!(PAUSES
                    .lock()
                    .unwrap()
                    .insert(
                        feed.clone(),
                        Pause {
                            entered,
                            resume: continued
                        }
                    )
                    .is_none());
                let task = tokio::spawn({
                    let feed = feed.clone();
                    let config = config.clone();
                    let before = catalog.clone();
                    let job = job.clone();
                    let witness = witness.clone();
                    let jobs = jobs.clone();
                    async move {
                        Multi::apply_dispatched(
                            config,
                            feed,
                            down,
                            pd,
                            jobs,
                            &before,
                            ts,
                            job,
                            Some(witness),
                            false,
                            None,
                            &mut control,
                        )
                        .await
                    }
                });
                tokio::time::timeout(Duration::from_secs(20), waiting)
                    .await
                    .unwrap()
                    .unwrap();
                let root: u64 =
                    sqlx::query_scalar("SELECT ts FROM tidb_cdc.checkpoints WHERE feed=?")
                        .bind(&feed)
                        .fetch_one(&mut observer)
                        .await
                        .unwrap();
                assert_eq!(root, ts - 1);
                assert_eq!(
                    ddl::table_engine(&mut observer, &db, "original")
                        .await
                        .unwrap(),
                    None
                );
                let pending: u64 =
                    sqlx::query_scalar("SELECT ts FROM tidb_cdc.pending_ddl WHERE feed=?")
                        .bind(&feed)
                        .fetch_one(&mut observer)
                        .await
                        .unwrap();
                assert_eq!(pending, ts);
                task.abort();
                assert!(task.await.is_err_and(|error| error.is_cancelled()));
                drop(resume);
                let down = connect(&target, &parent, &feed, pd_cluster(&endpoint).await).await;
                let (_stop, mut recovered) = Control::new(String::new());
                recovered.configure(&config);
                let (_, current) = load(&mut observer, &feed).await.unwrap();
                Multi::apply_dispatched(
                    config,
                    feed.clone(),
                    down,
                    Pd::connect(&endpoint).await.unwrap(),
                    jobs,
                    &current,
                    ts,
                    job,
                    Some(witness.clone()),
                    true,
                    None,
                    &mut recovered,
                )
                .await
                .unwrap()
            } else {
                Multi::apply_dispatched(
                    config,
                    feed.clone(),
                    down,
                    pd,
                    jobs,
                    if case == "legacy-intent" {
                        &prepared
                    } else {
                        &catalog
                    },
                    ts,
                    job,
                    Some(witness.clone()),
                    case == "legacy-intent",
                    None,
                    &mut control,
                )
                .await
                .unwrap()
            };
            returned.close().await.unwrap();
            drop(stop);
            let rows: Vec<(i64, String)> =
                sqlx::query_as(&format!("SELECT id,v FROM {}.renamed", quote(&db)))
                    .fetch_all(&mut observer)
                    .await
                    .unwrap();
            assert_eq!(rows, vec![(7, "preserved".into())]);
            let after_id:i64=sqlx::query_scalar("SELECT CAST(TIDB_TABLE_ID AS SIGNED) FROM information_schema.tables WHERE table_schema=? AND table_name='renamed'").bind(&db).fetch_one(&mut observer).await.unwrap();
            assert_eq!(physical_id, after_id);
            let (root, after) = load(&mut observer, &feed).await.unwrap();
            assert_eq!(root, ts);
            assert_eq!(after.tables[0].table().unwrap().id, table.id);
            assert_eq!(after.tables[0].table().unwrap().name, "renamed");
            let pending: u64 = sqlx::query_scalar(
                "SELECT CAST(COUNT(*) AS UNSIGNED) FROM tidb_cdc.pending_ddl WHERE feed=?",
            )
            .bind(&feed)
            .fetch_one(&mut observer)
            .await
            .unwrap();
            assert_eq!(pending, 0);
            let native_jobs:Vec<(u64,String,String)>=sqlx::query_as("SELECT CAST(JOB_ID AS UNSIGNED),CAST(STATE AS CHAR),CAST(QUERY AS CHAR) FROM information_schema.ddl_jobs WHERE JOB_ID>? AND (LOCATE(?,QUERY)>0 OR LOCATE(?,QUERY)>0 OR LOCATE(?,QUERY)>0) ORDER BY JOB_ID").bind(floor).bind(&db).bind(&witness.old).bind(&witness.new).fetch_all(&mut observer).await.unwrap();
            assert!(
                !native_jobs.is_empty()
                    && native_jobs
                        .iter()
                        .all(|v| matches!(v.1.as_str(), "done" | "synced"))
            );
            let ledger: Vec<(bool, String)> = sqlx::query_as(
                "SELECT done,query_text FROM tidb_cdc.ddl_jobs WHERE feed=? AND ts=?",
            )
            .bind(&feed)
            .bind(ts)
            .fetch_all(&mut observer)
            .await
            .unwrap();
            parent.check().await.unwrap();
            observations.push(json!({"case":case,"native_ddl_jobs":native_jobs,"native_ddl_job_count":native_jobs.len(),"durable_ddl_jobs":ledger,"physical_target_identity_preserved":true,"rows_preserved":true,"root_completed":true,"pending_cleared":true,"post_sql_cancellation_recovered":paused}));
            observer
                .execute(format!("DROP DATABASE {}", quote(&db)).as_str())
                .await
                .unwrap();
            observer.close().await.unwrap();
            presence.close().await;
        }
        println!(
            "NATIVE_RENAME_BUDGET {}",
            json!({"completed":true,"cases":observations,"actual_catalog_entry":true,"real_tidb_job_history":true,"independent_source_pd":true})
        );
    }
    async fn pd_cluster(endpoint: &str) -> u64 {
        Pd::connect(endpoint).await.unwrap().cluster_id
    }

    #[tokio::test]
    #[ignore = "requires owned NATIVE_RENAME_TEST_TARGET and bootstrapped independent NATIVE_RENAME_TEST_PD"]
    async fn uncertain_single_rename_requires_convergence_and_current_admission() {
        use sha2::{Digest, Sha256};
        let target = std::env::var("NATIVE_RENAME_TEST_TARGET").unwrap();
        let endpoint = std::env::var("NATIVE_RENAME_TEST_PD").unwrap();
        let token = uuid::Uuid::new_v4().simple().to_string();
        let scope = format!("rename_replay_{token}");
        let (failed, _) = tokio::sync::watch::channel(false);
        let mut presence =
            crate::presence::Presence::register(&endpoint, &scope, "127.0.0.1:1", failed)
                .await
                .unwrap();
        assert!(presence.try_lead().await.unwrap());
        let parent = presence.authority().unwrap();
        let mut observer = crate::sql_sink::connect(&target).await.unwrap();
        worker::metadata(&mut observer).await.unwrap();
        observer
            .execute(format!("CREATE DATABASE {}", quote(&scope)).as_str())
            .await
            .unwrap();
        let pool = crate::sql_pool::Pool::new(&target, 4, 1).unwrap();
        let mut cases = Vec::new();
        for case in [
            "absent",
            "late-rename",
            "mismatched-target",
            "both-names",
            "checkpoint",
            "stale-owner",
        ] {
            let name = format!("old_{}", case.replace('-', "_"));
            let renamed = format!("new_{}", case.replace('-', "_"));
            let mut pd = Pd::connect(&endpoint).await.unwrap();
            let (physical, logical) = pd.tso().await.unwrap();
            let ts = (physical as u64) << 18 | logical as u64;
            let feed = format!("{}:managed:{token}:{case}", pd.cluster_id);
            let role = format!("{feed}/owner");
            let authority = parent
                .assign(&role, b"rename-replay".to_vec(), &parent.local_capture_id)
                .await
                .unwrap();
            let mut job: Value =
                serde_json::from_str(include_str!("../../../tests/fixtures/add-column-job.json"))
                    .unwrap();
            let mut info = job["binlog"]["TableInfo"].clone();
            info["cols"].as_array_mut().unwrap().truncate(2);
            info["name"] = json!({"O":name,"L":name});
            let table = Table::from_value(&info, &scope, &name).unwrap();
            observer
                .execute(table.create_sql(0).unwrap().as_str())
                .await
                .unwrap();
            observer
                .execute(format!("INSERT INTO {} VALUES(7,'preserved')", table.qualified).as_str())
                .await
                .unwrap();
            info["name"] = json!({"O":renamed,"L":renamed});
            job["type"] = json!(14);
            job["state"] = json!(4);
            job["schema_name"] = json!(scope);
            job["table_name"] = json!(name);
            job["table_id"] = json!(table.id);
            job["binlog"]["TableInfo"] = info;
            job["query"] = json!(format!(
                "RENAME TABLE {} TO {}.{}",
                table.qualified,
                quote(&scope),
                quote(&renamed)
            ));
            let ddl = Ddl::from_job(job, ts, &table).unwrap();
            let hash = Sha256::digest(ddl.query.as_bytes()).to_vec();
            let floor: u64 = sqlx::query_scalar(
                "SELECT CAST(COALESCE(MAX(JOB_ID),0) AS UNSIGNED) FROM information_schema.ddl_jobs",
            )
            .fetch_one(&mut observer)
            .await
            .unwrap();
            sqlx::query("INSERT INTO tidb_cdc.checkpoints(feed,ts,schema_json) VALUES(?,?,'{}')")
                .bind(&feed)
                .bind(ts - 1)
                .execute(&mut observer)
                .await
                .unwrap();
            sqlx::query("INSERT INTO tidb_cdc.ddl_jobs(feed,ts,query_hash,query_text,db_name,table_name,job_floor,session_id,index_names,submitted,done) VALUES(?,?,?,?,?,?,?,0,'[]',TRUE,FALSE)").bind(&feed).bind(ts).bind(&hash).bind(&ddl.query).bind(&scope).bind(&renamed).bind(floor).execute(&mut observer).await.unwrap();
            let mut session = crate::sql_control::Session::open(
                pool.clone(),
                Some(&authority),
                &feed,
                format!("{feed}/ddl"),
            )
            .await
            .unwrap();
            let (_stop, mut control) = Control::new(String::new());
            control.authority = Some(authority);
            control.downstream = target.clone();
            let result = if case == "absent" {
                crate::ddl_job::execute(
                    &ddl,
                    &mut session,
                    &feed,
                    true,
                    &mut control,
                    &mut pd,
                    None,
                )
                .await
            } else {
                let (waiting, resume) = crate::ddl_job::replay_tests::pause_missing(&feed);
                let task = tokio::spawn({
                    let ddl = ddl.clone();
                    let feed = feed.clone();
                    async move {
                        let result = crate::ddl_job::execute(
                            &ddl,
                            &mut session,
                            &feed,
                            true,
                            &mut control,
                            &mut pd,
                            None,
                        )
                        .await;
                        (result, session)
                    }
                });
                tokio::time::timeout(Duration::from_secs(5), waiting)
                    .await
                    .unwrap()
                    .unwrap();
                match case {
                    "late-rename" | "mismatched-target" => {
                        observer.execute(ddl.query.as_str()).await.unwrap();
                        if case == "mismatched-target" {
                            observer
                                .execute(
                                    format!(
                                        "ALTER TABLE {}.{} ADD COLUMN rogue INT",
                                        quote(&scope),
                                        quote(&renamed)
                                    )
                                    .as_str(),
                                )
                                .await
                                .unwrap();
                        }
                    }
                    "both-names" => {
                        observer
                            .execute(
                                format!(
                                    "CREATE TABLE {}.{} LIKE {}",
                                    quote(&scope),
                                    quote(&renamed),
                                    table.qualified
                                )
                                .as_str(),
                            )
                            .await
                            .unwrap();
                    }
                    "checkpoint" => {
                        sqlx::query("UPDATE tidb_cdc.checkpoints SET ts=? WHERE feed=?")
                            .bind(ts)
                            .bind(&feed)
                            .execute(&mut observer)
                            .await
                            .unwrap();
                    }
                    "stale-owner" => {
                        parent
                            .assign(&role, b"moved".to_vec(), &parent.local_capture_id)
                            .await
                            .unwrap();
                    }
                    _ => unreachable!(),
                }
                resume.send(()).unwrap();
                let (outcome, returned) = tokio::time::timeout(Duration::from_secs(20), task)
                    .await
                    .unwrap()
                    .unwrap();
                session = returned;
                outcome
            };
            let error = result.as_ref().err().map(|e| format!("{e:#}"));
            let done: bool = sqlx::query_scalar(
                "SELECT done FROM tidb_cdc.ddl_jobs WHERE feed=? AND ts=? AND query_hash=?",
            )
            .bind(&feed)
            .bind(ts)
            .bind(&hash)
            .fetch_one(&mut observer)
            .await
            .unwrap();
            if matches!(case, "absent" | "late-rename") {
                assert!(
                    result.is_ok() && done,
                    "missing submitted single rename must converge: {case}: {error:?}"
                );
                assert!(ddl::table_engine(&mut observer, &scope, &name)
                    .await
                    .unwrap()
                    .is_none());
                session.finish().await.unwrap();
            } else {
                assert!(result.is_err() && !done, "{case}: {error:?}");
                drop(session);
            }
            let location = if matches!(case, "late-rename" | "mismatched-target" | "absent") {
                &renamed
            } else {
                &name
            };
            let rows: Vec<(i64, String)> = sqlx::query_as(&format!(
                "SELECT id,v FROM {}.{}",
                quote(&scope),
                quote(location)
            ))
            .fetch_all(&mut observer)
            .await
            .unwrap();
            assert_eq!(rows, vec![(7, "preserved".into())]);
            if case == "both-names" {
                let count: i64 = sqlx::query_scalar(&format!(
                    "SELECT COUNT(*) FROM {}.{}",
                    quote(&scope),
                    quote(&renamed)
                ))
                .fetch_one(&mut observer)
                .await
                .unwrap();
                assert_eq!(count, 0);
            }
            let root: u64 = sqlx::query_scalar("SELECT ts FROM tidb_cdc.checkpoints WHERE feed=?")
                .bind(&feed)
                .fetch_one(&mut observer)
                .await
                .unwrap();
            assert_eq!(root, if case == "checkpoint" { ts } else { ts - 1 });
            parent.check().await.unwrap();
            cases.push(json!({"case":case,"done":done,"error":error,"rows_preserved":true,"checkpoint_unchanged":true}));
        }
        observer
            .execute(format!("DROP DATABASE {}", quote(&scope)).as_str())
            .await
            .unwrap();
        observer.close().await.unwrap();
        presence.close().await;
        println!(
            "NATIVE_RENAME_REPLAY_RESULT {}",
            json!({"completed":true,"cases":cases,"late_rename_converges":true,"both_names_and_schema_mismatch_rejected":true,"current_admission_and_checkpoint_required":true})
        );
    }
}

#[cfg(test)]
mod mq_checkpoint_test {
    //! Exercise the catalog planner before selecting broker checkpoint topics.
    use super::*;

    fn info(name: &str, id: i64) -> Value {
        json!({"id":id,"name":{"O":name,"L":name},"pk_is_handle":true,"cols":[{
            "id":1,"name":{"O":"id","L":"id"},"state":5,
            "type":{"Tp":3,"Flag":4099,"Charset":"binary"}
        }]})
    }

    fn catalog() -> Catalog {
        let mut catalog = Catalog {
            catalog_version: 1,
            filter: Spec {
                rules: vec![
                    "cp_src.*".into(),
                    "cp_other.*".into(),
                    "!cp_src.gone".into(),
                ],
                case_sensitive: true,
            },
            table_route: Default::default(),
            force_replicate: false,
            next_key: 1,
            tables: Vec::new(),
            views: Vec::new(),
        };
        for (db, name, id) in [
            ("cp_src", "old", 11),
            ("cp_src", "keep", 12),
            ("cp_other", "s", 13),
        ] {
            catalog
                .add(&Table::from_value(&info(name, id), db, name).unwrap())
                .unwrap();
        }
        catalog
    }

    fn projected(before: &Catalog, job: &Value) -> (Catalog, Catalog) {
        let mut prepared = before.clone();
        let changes =
            plan_source(&mut prepared, &before.filter.compile().unwrap(), job, 100).unwrap();
        let after = prepared.after_changes(&changes).unwrap();
        (prepared, after)
    }

    fn boundary(before: &Catalog, after: &Catalog, dropped_schema: Option<&str>) -> Vec<String> {
        let before = before.tables().unwrap();
        let after = after.tables().unwrap();
        let names = crate::mq::checkpoint::after_ddl(
            &before.iter().collect::<Vec<_>>(),
            &after.iter().collect::<Vec<_>>(),
            dropped_schema,
        );
        names
            .into_iter()
            .map(|(db, name)| format!("{db}.{name}"))
            .collect()
    }

    fn rename(name: &str) -> Value {
        json!({"type":14,"table_id":11,"schema_name":"cp_src","query":format!("RENAME TABLE cp_src.old TO cp_src.{name}"),
        "binlog":{"TableInfo":info(name,11)}})
    }

    #[test]
    fn selected_rename_boundary_contains_both_names_and_unrelated_live_tables() {
        let before = catalog();
        let (prepared, after) = projected(&before, &rename("new"));
        // Planning retains the old schema until delivery. Using that snapshot for
        // the boundary marker was the real Kafka regression.
        assert_eq!(
            boundary(&before, &prepared, None),
            ["cp_src.old", "cp_src.keep", "cp_other.s"]
        );
        assert_eq!(
            boundary(&before, &after, None),
            ["cp_src.old", "cp_src.new", "cp_src.keep", "cp_other.s"]
        );
        assert_eq!(after.tables[0].key, before.tables[0].key);
        let restored: Catalog =
            serde_json::from_value(serde_json::to_value(&after).unwrap()).unwrap();
        assert_eq!(
            boundary(&after, &restored, None),
            ["cp_src.new", "cp_src.keep", "cp_other.s"]
        );
        assert_eq!(before.tables[0].table().unwrap().name, "old");
    }

    #[test]
    fn excluded_rename_retires_old_name_once_without_subscribing_to_destination() {
        let before = catalog();
        let (_, after) = projected(&before, &rename("gone"));
        assert_eq!(
            boundary(&before, &after, None),
            ["cp_src.old", "cp_src.keep", "cp_other.s"]
        );
        assert_eq!(
            boundary(&after, &after, None),
            ["cp_src.keep", "cp_other.s"]
        );
        assert_eq!(after.tables.len(), 2);
        assert!(after.tables.iter().all(|m| m.key != before.tables[0].key));
    }

    #[test]
    fn create_boundary_uses_new_schema_and_drop_table_removes_future_checkpoints() {
        let before = catalog();
        let job = json!({"type":3,"table_id":14,"schema_name":"cp_src","query":"CREATE TABLE cp_src.added(id INT PRIMARY KEY)",
        "binlog":{"TableInfo":info("added",14)}});
        let (prepared, after) = projected(&before, &job);
        assert!(!prepared.tables.last().unwrap().table().unwrap().present());
        assert_eq!(
            boundary(&before, &prepared, None),
            ["cp_src.old", "cp_src.keep", "cp_other.s"]
        );
        assert_eq!(
            boundary(&before, &after, None),
            ["cp_src.old", "cp_src.keep", "cp_other.s", "cp_src.added"]
        );
        let drop = json!({"type":4,"table_id":14,"schema_name":"cp_src","query":"DROP TABLE cp_src.added"});
        let (_, dropped) = projected(&after, &drop);
        assert_eq!(
            boundary(&after, &dropped, None),
            ["cp_src.added", "cp_src.old", "cp_src.keep", "cp_other.s"]
        );
        assert_eq!(
            boundary(&dropped, &dropped, None),
            ["cp_src.old", "cp_src.keep", "cp_other.s"]
        );
    }

    #[test]
    fn drop_schema_boundary_uses_schema_retirement_and_preserves_other_database() {
        let before = catalog();
        let job = json!({"type":2,"schema_name":"cp_other","query":"DROP DATABASE cp_other"});
        let (prepared, after) = projected(&before, &job);
        assert_eq!(
            boundary(&before, &prepared, Some("cp_other")),
            ["cp_other.", "cp_src.old", "cp_src.keep", "cp_other.s"]
        );
        assert_eq!(
            boundary(&before, &after, Some("cp_other")),
            ["cp_other.", "cp_src.old", "cp_src.keep"]
        );
        assert_eq!(
            boundary(&after, &after, None),
            ["cp_src.old", "cp_src.keep"]
        );
    }
}

#[cfg(test)]
mod immutable_metadata_tests {
    use super::*;

    #[test]
    fn immutable_metadata_shared_tables_preserve_copy_and_schema_change_isolation() {
        let job: Value =
            serde_json::from_str(include_str!("../../../tests/fixtures/add-column-job.json"))
                .unwrap();
        let mut catalog: Catalog = serde_json::from_value(json!({
            "catalog_version":1,"filter":{"rules":["*.*"],"case_sensitive":true},
            "next_key":2,"tables":[{"key":1,"schema":job["binlog"]["TableInfo"]}]
        }))
        .unwrap();
        let first = catalog.shared_tables().unwrap().remove(0);
        let before = catalog.clone();
        let second = before.shared_tables().unwrap().remove(0);
        assert!(Arc::ptr_eq(&first, &second));
        assert_eq!(
            serde_json::to_value(&catalog).unwrap(),
            serde_json::to_value(&before).unwrap()
        );
        let mut owned = catalog.tables().unwrap().remove(0);
        owned.name.push_str("_owned");
        assert_ne!(owned.name, first.name);
        assert_eq!(catalog.shared_tables().unwrap()[0].name, first.name);

        catalog.tables[0].schema["id"] = json!(first.id + 1);
        let changed = catalog.shared_tables().unwrap().remove(0);
        assert_eq!(changed.id, first.id + 1);
        assert!(!Arc::ptr_eq(&first, &changed));
        assert_eq!(before.shared_tables().unwrap()[0].id, first.id);
        catalog.tables[0].deferred_validation = true;
        assert!(catalog.shared_tables().unwrap()[0].deferred_validation);
        assert!(!first.deferred_validation);
        catalog.tables[0].schema["cols"] = json!([]);
        assert!(catalog.shared_tables().is_err());
        assert_eq!(
            before.shared_tables().unwrap()[0].fingerprint,
            first.fingerprint
        );

        let mut absent: Member = serde_json::from_value(json!({"key":3,"schema":{
            "absent":true,"db_name":"old","table_name":"removed"
        }}))
        .unwrap();
        assert!(!absent.shared_table().unwrap().present());
        absent.schema["ticdc_rs_target_fk_info"] = json!([]);
        assert!(absent.shared_table().is_err());
    }
}

#[cfg(test)]
mod progress_tests {
    use super::*;
    use crate::compat::collections::BTreeMap;

    async fn observed(down: &mut MySqlConnection, feed: &str) -> BTreeMap<String, u64> {
        sqlx::query_as::<_, (String, u64)>(
            "SELECT CAST(feed AS CHAR),ts FROM tidb_cdc.checkpoints WHERE LEFT(feed,?)=?",
        )
        .bind(feed.len() as u64)
        .bind(feed)
        .fetch_all(down)
        .await
        .unwrap()
        .into_iter()
        .collect()
    }

    #[tokio::test]
    #[ignore = "requires a disposable SQL target via HISTORY_TEST_DOWNSTREAM"]
    async fn batch_progress_preserves_exact_keys_and_atomic_rollback() {
        let target = std::env::var("HISTORY_TEST_DOWNSTREAM").unwrap();
        let mut down = MySqlConnection::connect(&target).await.unwrap();
        let mut reader = MySqlConnection::connect(&target).await.unwrap();
        let mut blocker = MySqlConnection::connect(&target).await.unwrap();
        worker::metadata(&mut down).await.unwrap();
        let version: String = sqlx::query_scalar("SELECT VERSION()")
            .fetch_one(&mut down)
            .await
            .unwrap();
        if version.contains("TiDB") {
            for connection in [&mut down, &mut blocker] {
                connection
                    .execute("SET SESSION tidb_txn_mode='pessimistic'")
                    .await
                    .unwrap();
            }
        }
        down.execute("SET SESSION innodb_lock_wait_timeout=1")
            .await
            .unwrap();
        const LAST_KEY: u64 = 1025;
        let feed = format!("progress-test:{}%_", uuid::Uuid::new_v4());
        let mut catalog = Catalog {
            catalog_version: 1,
            table_route: Default::default(),
            filter: Spec {
                rules: vec!["test.*".into()],
                case_sensitive: true,
            },
            force_replicate: false,
            next_key: LAST_KEY + 1,
            tables: (1..=LAST_KEY)
                .map(|key| Member {
                    key,
                    schema: json!({}),
                    deferred_validation: false,
                    filtered_data: false,
                    ignored_rename: None,
                    parsed: Arc::default(),
                })
                .collect(),
            views: vec![],
        };
        // A missing member remains harmless, as in the former individual updates.
        let keys = std::iter::once(feed.clone())
            .chain(
                (1..=LAST_KEY)
                    .filter(|key| *key != 129)
                    .map(|key| child(&feed, key)),
            )
            .chain([
                format!("{feed}-other/table/1"),
                format!("{feed}/table/{LAST_KEY}x"),
                child(&feed, 2000),
            ])
            .collect::<Vec<_>>();
        let mut insert = sqlx::QueryBuilder::<sqlx::MySql>::new(
            "INSERT INTO tidb_cdc.checkpoints (feed,ts,schema_json) ",
        );
        insert.push_values(&keys, |mut row, key| {
            row.push_bind(key).push_bind(10u64).push_bind("{}");
        });
        insert.build().execute(&mut down).await.unwrap();
        let initial = keys.iter().cloned().map(|key| (key, 10)).collect();
        assert_eq!(observed(&mut reader, &feed).await, initial);

        let mut tx = down.begin().await.unwrap();
        lock(&mut tx, &feed, 10).await.unwrap();
        progress(&mut tx, &feed, &catalog, 20).await.unwrap();
        assert_eq!(observed(&mut reader, &feed).await, initial);
        tx.commit().await.unwrap();
        let mut expected = initial;
        for key in std::iter::once(feed.clone()).chain(
            catalog
                .tables
                .iter()
                .filter(|m| m.key != 129)
                .map(|m| child(&feed, m.key)),
        ) {
            *expected.get_mut(&key).unwrap() = 20;
        }
        assert_eq!(observed(&mut reader, &feed).await, expected);

        // Hold the final member. The first batch must roll back when the second waits.
        let mut held = blocker.begin().await.unwrap();
        sqlx::query("SELECT ts FROM tidb_cdc.checkpoints WHERE feed=? FOR UPDATE")
            .bind(child(&feed, LAST_KEY))
            .fetch_one(&mut *held)
            .await
            .unwrap();
        let mut tx = down.begin().await.unwrap();
        lock(&mut tx, &feed, 20).await.unwrap();
        let error = tokio::time::timeout(
            Duration::from_secs(10),
            progress(&mut tx, &feed, &catalog, 30),
        )
        .await
        .expect("SQL lock wait must expire before the test deadline")
        .unwrap_err();
        let number = error
            .downcast_ref::<sqlx::Error>()
            .unwrap()
            .as_database_error()
            .unwrap()
            .downcast_ref::<sqlx::mysql::MySqlDatabaseError>()
            .number();
        assert_eq!(number, 1205, "{error:#}");
        assert_eq!(observed(&mut reader, &feed).await, expected);
        tx.rollback().await.unwrap();
        held.rollback().await.unwrap();
        assert_eq!(observed(&mut reader, &feed).await, expected);

        let mut tx = down.begin().await.unwrap();
        lock(&mut tx, &feed, 20).await.unwrap();
        progress(&mut tx, &feed, &catalog, 40).await.unwrap();
        tx.commit().await.unwrap();
        for ts in expected.values_mut().filter(|ts| **ts == 20) {
            *ts = 40;
        }
        assert_eq!(observed(&mut reader, &feed).await, expected);

        catalog.tables.clear();
        let mut tx = down.begin().await.unwrap();
        lock(&mut tx, &feed, 40).await.unwrap();
        progress(&mut tx, &feed, &catalog, 50).await.unwrap();
        tx.commit().await.unwrap();
        *expected.get_mut(&feed).unwrap() = 50;
        assert_eq!(observed(&mut reader, &feed).await, expected);
        sqlx::query("DELETE FROM tidb_cdc.checkpoints WHERE LEFT(feed,?)=?")
            .bind(feed.len() as u64)
            .bind(&feed)
            .execute(&mut down)
            .await
            .unwrap();
        if let Some(path) = std::env::var_os("BATCH_PROGRESS_PROOF") {
            std::fs::write(
            path,
            serde_json::to_vec_pretty(&json!({
                "completed":true,"version":version,"members":LAST_KEY,"missing_member":129,
                "findings":["uncommitted batches stay invisible","only exact member keys advance",
                    "last-batch lock timeout rolls back every checkpoint","retry commits all members",
                    "empty catalog advances only its root"],"lock_error":number,
            }))
            .unwrap(),
        )
        .unwrap();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test]
    #[ignore = "requires VALIDATION_TEST_TARGET and VALIDATION_TEST_STATUS real TiDB"]
    async fn range_validation_checks_its_table_and_coordinator_checks_all_tables() {
        let url = std::env::var("VALIDATION_TEST_TARGET").unwrap();
        let status = std::env::var("VALIDATION_TEST_STATUS").unwrap();
        let mut down = crate::sql_sink::connect(&url).await.unwrap();
        crate::worker::metadata(&mut down).await.unwrap();
        let db = format!("scope_{}", uuid::Uuid::new_v4().simple());
        down.execute(
            format!(
                "CREATE DATABASE {};CREATE TABLE {}.a(id INT PRIMARY KEY,v INT)",
                quote(&db),
                quote(&db)
            )
            .as_str(),
        )
        .await
        .unwrap();
        let table = crate::worker::source_schema(
            &mut down,
            &reqwest::Client::new(),
            &format!("{}/schema/{db}/a", status.trim_end_matches('/')),
            &db,
            "a",
            false,
        )
        .await
        .unwrap();
        let mut schema: Value = serde_json::from_str(&table.fingerprint).unwrap();
        schema["id"] = (table.id + 1).into();
        schema["table_name"] = "absent".into();
        schema["name"] = json!({"O":"absent","L":"absent"});
        let absent = Table::from_value(&schema, &db, "absent").unwrap();
        let mut catalog = Catalog {
            catalog_version: 1,
            table_route: Default::default(),
            filter: Spec {
                rules: vec!["*.*".into()],
                case_sensitive: false,
            },
            force_replicate: false,
            next_key: 0,
            tables: Vec::new(),
            views: Vec::new(),
        };
        catalog.add(&table).unwrap();
        catalog.add(&absent).unwrap();
        let (_stop, mut control) = Control::new(url);
        let feed = format!("validation:{}", uuid::Uuid::new_v4());
        assert!(catalog
            .validate_target(&mut down, &feed, &control, false, 0)
            .await
            .is_err());
        control.target_validation_table = Some(table.id);
        catalog
            .validate_target(&mut down, &feed, &control, false, 0)
            .await
            .unwrap();
        control.target_validation_table = Some(absent.id);
        assert!(catalog
            .validate_target(&mut down, &feed, &control, false, 0)
            .await
            .is_err());
        control.target_validation_table = Some(absent.id + 1);
        assert!(catalog
            .validate_target(&mut down, &feed, &control, false, 0)
            .await
            .unwrap_err()
            .to_string()
            .contains("absent from catalog"));
        control.target_validation_table = Some(table.id);
        down.execute(format!("DROP TABLE {}.a", quote(&db)).as_str())
            .await
            .unwrap();
        assert!(catalog
            .validate_target(&mut down, &feed, &control, false, 0)
            .await
            .is_err());
        down.execute(format!("DROP DATABASE {}", quote(&db)).as_str())
            .await
            .unwrap();
    }
    #[test]
    fn parsed_catalog_tables_follow_schema_flags_clones_and_persisted_metadata() {
        let (mut catalog, _) = cycle();
        let cold = serde_json::to_vec(&catalog).unwrap();
        let original = catalog.tables[0].table().unwrap();
        assert_eq!(serde_json::to_vec(&catalog).unwrap(), cold);
        let mut changed = catalog.clone();
        changed.tables[0].schema["db_name"] = json!("OtherDB");
        changed.tables[0].schema["table_name"] = json!("renamed");
        changed.tables[0].deferred_validation = true;
        changed.tables[0].filtered_data = true;
        let table = changed.tables[0].table().unwrap();
        assert_eq!((&*table.db, &*table.name), ("OtherDB", "renamed"));
        assert!(table.deferred_validation && table.filtered_data);
        assert_eq!(
            catalog.tables[0].table().unwrap().fingerprint,
            original.fingerprint
        );
        let restored: Catalog =
            serde_json::from_slice(&serde_json::to_vec(&changed).unwrap()).unwrap();
        assert_eq!(
            restored.tables[0].table().unwrap().fingerprint,
            table.fingerprint
        );
        // A populated cache cannot conceal invalid replacement metadata.
        changed.tables[0].schema = json!({});
        assert!(changed.tables[0].table().is_err());
        changed.tables[0].set(&original).unwrap();
        changed.tables[0].deferred_validation = false;
        changed.tables[0].filtered_data = false;
        assert_eq!(
            changed.tables[0].table().unwrap().fingerprint,
            original.fingerprint
        );
        catalog.tables[0].set(&table).unwrap();
        catalog.tables[0].deferred_validation = true;
        catalog.tables[0].filtered_data = true;
        assert_eq!(
            catalog.tables[0].table().unwrap().fingerprint,
            table.fingerprint
        );
    }

    #[tokio::test]
    #[ignore = "requires a disposable SQL target via HISTORY_TEST_DOWNSTREAM"]
    async fn retained_catalog_reads_versions_and_rejects_only_below_the_floor() {
        let mut down = MySqlConnection::connect(&std::env::var("HISTORY_TEST_DOWNSTREAM").unwrap())
            .await
            .unwrap();
        worker::metadata(&mut down).await.unwrap();
        let feed = format!("history-test:{}", uuid::Uuid::new_v4());
        let mut catalog = Catalog {
            catalog_version: 1,
            table_route: Default::default(),
            filter: Spec {
                rules: vec!["test.*".into()],
                case_sensitive: true,
            },
            force_replicate: false,
            next_key: 1,
            tables: vec![],
            views: Vec::new(),
        };
        for ts in [100u64, 200] {
            sqlx::query("INSERT INTO tidb_cdc.schema_history VALUES(?,?,?)")
                .bind(&feed)
                .bind(ts)
                .bind(serde_json::to_string(&catalog).unwrap())
                .execute(&mut down)
                .await
                .unwrap();
            catalog.next_key += 1;
        }
        for (requested, next_key) in [(100, 1), (199, 1), (200, 2), (300, 2)] {
            assert_eq!(
                physical_catalog(&mut down, &feed, requested)
                    .await
                    .unwrap()
                    .next_key,
                next_key
            );
        }
        let error = physical_catalog(&mut down, &feed, 99).await.err().unwrap();
        let error = error.downcast_ref::<SnapshotLostByGc>().unwrap();
        assert_eq!((error.requested, error.floor), (99, 100));
        sqlx::query("DELETE FROM tidb_cdc.schema_history WHERE feed=?")
            .bind(&feed)
            .execute(&mut down)
            .await
            .unwrap();
    }

    #[tokio::test]
    #[ignore = "requires a disposable MySQL target and live PD/STATUS via MIXED_TEST_* variables"]
    async fn mixed_tso_commits_rows_with_intent_and_never_replays_them_after_ddl() {
        mixed_tso_recovery(false).await;
    }
    #[tokio::test]
    #[ignore = "requires disposable MySQL plus MIXED_TEST_PD and MIXED_TEST_STATUS"]
    async fn dispatched_mixed_tso_preserves_rows_and_intent_across_post_ddl_metadata_failure() {
        mixed_tso_recovery(true).await;
    }
    #[allow(clippy::too_many_arguments)]
    async fn apply_probe(
        engine: &mut Multi,
        dispatched: bool,
        before: &Catalog,
        ts: u64,
        job: Value,
        witness: Option<Witness>,
        replay: bool,
        pipeline: Option<&mut crate::pipeline::Pipeline>,
        control: &mut Control,
    ) -> Result<Catalog> {
        if !dispatched {
            return engine
                .apply(before, ts, job, witness, replay, pipeline, control)
                .await;
        }
        let spare = MySqlConnection::connect(&engine.config.downstream).await?;
        let down = std::mem::replace(&mut engine.down, spare);
        Multi::apply_dispatched(
            engine.config.clone(),
            engine.feed.clone(),
            down,
            Pd::connect(&engine.config.pd).await?,
            Table::from_value(
                &serde_json::from_str::<Value>(&engine.jobs.fingerprint)?,
                "",
                "",
            )?,
            before,
            ts,
            job,
            witness,
            replay,
            pipeline,
            control,
        )
        .await
        .map(|(catalog, _)| catalog)
    }
    async fn mixed_tso_recovery(dispatched: bool) {
        // Native schema fixture plus a deterministic rowcodec-v2 event. The
        // MySQL trigger fails only the post-DDL metadata transaction, after
        // the row+intent transaction and the implicit DDL commit have succeeded.
        let target = std::env::var("MIXED_TEST_TARGET").unwrap();
        let pd_url = std::env::var("MIXED_TEST_PD").unwrap();
        let status = std::env::var("MIXED_TEST_STATUS").unwrap();
        let mut down = MySqlConnection::connect(&target).await.unwrap();
        crate::configure_session(&mut down).await.unwrap();
        worker::metadata(&mut down).await.unwrap();
        let mut pd = Pd::connect(&pd_url).await.unwrap();
        let (physical, logical) = pd.tso().await.unwrap();
        let ts = ((physical as u64) << 18) | logical as u64;
        let token = uuid::Uuid::new_v4().simple().to_string();
        let db = format!("mixed_{token}");
        let feed = format!("{}:managed:{token}:fixture", pd.cluster_id);
        let mut job: Value =
            serde_json::from_str(include_str!("../../../tests/fixtures/add-column-job.json"))
                .unwrap();
        job["schema_name"] = json!(db);
        job["query"] = json!(format!(
            "ALTER TABLE {}.items ADD COLUMN added INT NOT NULL DEFAULT 7",
            quote(&db)
        ));
        let mut info = job["binlog"]["TableInfo"].clone();
        info["cols"].as_array_mut().unwrap().truncate(2);
        let table = Table::from_value(&info, &db, "items").unwrap();
        down.execute(format!("CREATE DATABASE {}", quote(&db)).as_str())
            .await
            .unwrap();
        down.execute(table.create_sql(0).unwrap().as_str())
            .await
            .unwrap();
        let mut catalog = Catalog {
            catalog_version: 1,
            table_route: Default::default(),
            filter: Spec {
                rules: vec![format!("{db}.*")],
                case_sensitive: true,
            },
            force_replicate: false,
            next_key: 1,
            tables: vec![],
            views: Vec::new(),
        };
        catalog.add(&table).unwrap();
        for (name, schema) in [
            (&feed, serde_json::to_string(&catalog).unwrap()),
            (&child(&feed, 1), table.fingerprint.clone()),
        ] {
            sqlx::query("INSERT INTO tidb_cdc.checkpoints VALUES(?,?,?)")
                .bind(name)
                .bind(ts - 1)
                .bind(schema)
                .execute(&mut down)
                .await
                .unwrap();
        }
        let http = reqwest::Client::new();
        let jobs = Table::load(
            &http,
            &format!("{status}/schema/mysql/tidb_ddl_job"),
            "mysql",
            "tidb_ddl_job",
        )
        .await
        .unwrap();
        let mut config = Config::from_env().unwrap();
        config.downstream = target;
        config.pd = pd_url;
        config.status = status;
        let mut engine = Multi {
            config,
            filter: catalog.filter.compile().unwrap(),
            feed: feed.clone(),
            pd,
            down,
            jobs,
            mq: None,
            source_resume: None,
            mq_scheduler: Default::default(),
        };
        let (_stop, mut control) = Control::new("mysql://root@127.0.0.1:1".into());
        let temporary = std::env::temp_dir().join(format!("mixed-{token}"));
        let mut pipeline = crate::pipeline::Pipeline::new(
            [1],
            ts - 1,
            &feed,
            &temporary,
            crate::sorter::Spec::default(),
            Default::default(),
        )
        .await
        .unwrap();
        for (id, payload) in [(1u64, b"before"), (2, b"second")] {
            let mut key = table.prefix.clone();
            key.extend_from_slice(&(id ^ (1 << 63)).to_be_bytes());
            let mut value = vec![128, 0, 1, 0, 0, 0, 2, 6, 0];
            value.extend_from_slice(payload);
            pipeline
                .store
                .committed(&crate::cdcpb::event::Row {
                    r#type: crate::cdcpb::event::LogType::Committed as i32,
                    op_type: 1,
                    key,
                    value,
                    start_ts: ts - 2,
                    commit_ts: ts,
                    ..Default::default()
                })
                .await
                .unwrap();
        }
        let row_trigger = format!("row_fault_{token}");
        engine.down.execute(format!("CREATE TRIGGER {}.{} BEFORE INSERT ON {}.items FOR EACH ROW BEGIN IF NEW.id=2 THEN SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='owned mixed TSO row fault'; END IF; END",quote(&db),quote(&row_trigger),quote(&db)).as_str()).await.unwrap();
        let error = apply_probe(
            &mut engine,
            dispatched,
            &catalog,
            ts,
            job.clone(),
            None,
            false,
            Some(&mut pipeline),
            &mut control,
        )
        .await
        .err()
        .unwrap();
        assert!(
            error.to_string().contains("owned mixed TSO row fault"),
            "{error:#}"
        );
        let count: i64 = sqlx::query_scalar(&format!("SELECT COUNT(*) FROM {db}.items"))
            .fetch_one(&mut engine.down)
            .await
            .unwrap();
        assert_eq!(count, 0);
        let count: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM tidb_cdc.pending_ddl WHERE feed=?")
                .bind(&feed)
                .fetch_one(&mut engine.down)
                .await
                .unwrap();
        assert_eq!(count, 0);
        engine
            .down
            .execute(format!("DROP TRIGGER {}.{}", quote(&db), quote(&row_trigger)).as_str())
            .await
            .unwrap();
        let trigger = format!("fault_{token}");
        engine.down.execute(format!("CREATE TRIGGER tidb_cdc.{} BEFORE INSERT ON tidb_cdc.schema_history FOR EACH ROW BEGIN IF NEW.feed='{}' AND NEW.ts={} THEN SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='owned mixed TSO metadata fault'; END IF; END",quote(&trigger),feed,ts).as_str()).await.unwrap();
        let error = apply_probe(
            &mut engine,
            dispatched,
            &catalog,
            ts,
            job.clone(),
            None,
            false,
            Some(&mut pipeline),
            &mut control,
        )
        .await
        .err()
        .unwrap();
        assert!(
            error.to_string().contains("owned mixed TSO metadata fault"),
            "{error:#}"
        );
        let row: (String, i32) = sqlx::query_as(&format!(
            "SELECT CAST(v AS CHAR),added FROM {db}.items WHERE id=1"
        ))
        .fetch_one(&mut engine.down)
        .await
        .unwrap();
        assert_eq!(row, ("before".into(), 7));
        let cp: u64 = sqlx::query_scalar("SELECT ts FROM tidb_cdc.checkpoints WHERE feed=?")
            .bind(&feed)
            .fetch_one(&mut engine.down)
            .await
            .unwrap();
        assert_eq!(cp, ts - 1);
        let pending: u64 = sqlx::query_scalar("SELECT ts FROM tidb_cdc.pending_ddl WHERE feed=?")
            .bind(&feed)
            .fetch_one(&mut engine.down)
            .await
            .unwrap();
        assert_eq!(pending, ts);
        engine
            .down
            .execute(format!("DROP TRIGGER tidb_cdc.{}", quote(&trigger)).as_str())
            .await
            .unwrap();
        engine
            .down
            .execute(format!("UPDATE {db}.items SET v='repaired',added=77 WHERE id=1").as_str())
            .await
            .unwrap();
        // Reconnect exactly as recovery does. Reapplying the old two-column
        // row would overwrite v and reset the new added column to its default.
        engine.down = MySqlConnection::connect(&engine.config.downstream)
            .await
            .unwrap();
        crate::configure_session(&mut engine.down).await.unwrap();
        let (_, prepared) = load(&mut engine.down, &feed).await.unwrap();
        apply_probe(
            &mut engine,
            dispatched,
            &prepared,
            ts,
            job,
            None,
            true,
            None,
            &mut control,
        )
        .await
        .unwrap();
        let row: (String, i32) = sqlx::query_as(&format!(
            "SELECT CAST(v AS CHAR),added FROM {db}.items WHERE id=1"
        ))
        .fetch_one(&mut engine.down)
        .await
        .unwrap();
        assert_eq!(row, ("repaired".into(), 77));
        let cp: u64 = sqlx::query_scalar("SELECT ts FROM tidb_cdc.checkpoints WHERE feed=?")
            .bind(&feed)
            .fetch_one(&mut engine.down)
            .await
            .unwrap();
        assert_eq!(cp, ts);
        let pending: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM tidb_cdc.pending_ddl WHERE feed=?")
                .bind(&feed)
                .fetch_one(&mut engine.down)
                .await
                .unwrap();
        assert_eq!(pending, 0);
        engine
            .down
            .execute(format!("DROP DATABASE {}", quote(&db)).as_str())
            .await
            .unwrap();
        drop(pipeline);
        std::fs::remove_dir_all(temporary).unwrap();
    }
    #[test]
    fn recover_reuses_absent_members_and_discovers_flashback_destinations() {
        let (mut catalog, mut job) = cycle();
        let mut info = infos(&job)[0].clone();
        info["name"] = json!({"O":"a","L":"a"});
        catalog.tables.truncate(1);
        catalog.tables[0]
            .set(&Table::absent("catcycleprobe", "a"))
            .unwrap();
        let filter = catalog.filter.compile().unwrap();
        job["type"] = json!(25);
        job["query"] = json!("RECOVER TABLE a");
        job["binlog"]["MultipleTableInfos"] = json!([]);
        job["binlog"]["TableInfo"] = info.clone();
        let changes = plan(&mut catalog.clone(), &filter, &job, 100).unwrap();
        assert_eq!(changes.len(), 1);
        assert_eq!(changes[0].key, catalog.tables[0].key);
        assert_eq!(changes[0].ddl.query, "RECOVER TABLE a");
        assert_eq!(changes[0].ddl.table.id, info["id"].as_i64().unwrap());
        job["query"] = json!("/* upstream */ recover /* comment */ table BY JOB 123");
        assert!(plan(&mut catalog.clone(), &filter, &job, 100)
            .err()
            .unwrap()
            .to_string()
            .contains("source-to-target DDL job mapping"));
        job["query"] = json!("FLASHBACK TABLE a TO recovered");
        job["binlog"]["TableInfo"]["name"] = json!({"O":"recovered","L":"recovered"});
        let changes = plan(&mut catalog, &filter, &job, 101).unwrap();
        assert_eq!(changes.len(), 1);
        assert_ne!(changes[0].key, catalog.tables[0].key);
        assert_eq!(changes[0].ddl.table.name, "recovered");
        assert_eq!(changes[0].ddl.query, "FLASHBACK TABLE a TO recovered");
        let original = serde_json::to_value(&catalog).unwrap();
        for kind in [49, 50, 51, 52, 53, 54, 55, 56] {
            job["type"] = json!(kind);
            assert!(plan(&mut catalog, &filter, &job, 102).unwrap().is_empty());
            assert_eq!(serde_json::to_value(&catalog).unwrap(), original);
        }
    }
    #[test]
    fn recover_schema_reuses_absent_members_and_restores_only_selected_metadata() {
        let (mut catalog, cycle_job) = cycle();
        catalog.tables.clear();
        let slot = catalog.add(&Table::absent("common_1", "b")).unwrap();
        catalog.filter.rules = vec!["common_1.b".into(), "common_1.v1".into()];
        let views: Vec<Value> =
            serde_json::from_str(include_str!("../../../tests/fixtures/view-ddl-jobs.json"))
                .unwrap();
        let tables = infos(&cycle_job);
        let job = json!({
            "type":63, "schema_name":"common_1", "query":"FLASHBACK DATABASE common_1",
            "binlog":{
                "DBInfo":{"db_name":{"O":"common_1","L":"common_1"}},
                "MultipleTableInfos":[tables[0],tables[1],views[0]["binlog"]["TableInfo"]]
            }
        });
        let filter = catalog.filter.compile().unwrap();
        let changes = plan(&mut catalog, &filter, &job, 100).unwrap();
        assert_eq!(changes.len(), 1);
        assert_eq!(changes[0].key, slot);
        assert!(changes[0].ddl.job["binlog"]["MultipleTableInfos"].is_null());
        let mut after = catalog.after_changes(&changes).unwrap();
        assert_eq!(after.tables.len(), 1);
        assert_eq!(after.tables[0].table().unwrap().name, "b");
        assert_eq!(after.views.len(), 1);
        assert_eq!(
            crate::view_ddl::name(&after.views[0]).unwrap(),
            ("common_1", "v1")
        );
        assert!(plan(&mut after, &filter, &job, 101).is_err());
    }

    #[test]
    fn view_rename_advances_source_names_and_respects_delivery_filter() {
        let (mut catalog, _) = cycle();
        catalog.tables.clear();
        let views: Vec<Value> =
            serde_json::from_str(include_str!("../../../tests/fixtures/view-ddl-jobs.json"))
                .unwrap();
        catalog.views.push(views[0].clone());
        let mut info = views[0]["binlog"]["TableInfo"].clone();
        info["name"] = json!({"O":"renamed","L":"renamed"});
        let job = json!({"type":14,"schema_name":"common_1","table_id":info["id"],
            "query":"RENAME TABLE common_1.v1 TO common_1.renamed",
            "binlog":{"TableInfo":info}});
        let filter = catalog.filter.compile().unwrap();
        let mut next = catalog.clone();
        assert!(plan(&mut next, &filter, &job, 100).unwrap().is_empty());
        assert!(next.tables.is_empty());
        assert_eq!(crate::view_ddl::name(&next.views[0]).unwrap().1, "renamed");
        let engine = crate::event_filter::Engine::default();
        let selected = debezium_rename::selected_views(&catalog, &job, &engine, None).unwrap();
        let events = debezium_rename::prepare(&job, &[], &selected, &next.table_route).unwrap();
        assert_eq!(events.len(), 1);
        assert_eq!(
            events[0].query,
            "RENAME TABLE `common_1`.`v1` TO `common_1`.`renamed`;"
        );
        assert_eq!(events[0].view.as_ref().unwrap(), &info);
        let moves = debezium_rename::sql_views(&job, &selected, &next.table_route).unwrap();
        assert_eq!(moves.len(), 1);
        assert_eq!(moves[0].0.target_qualified(), "`common_1`.`v1`");
        assert_eq!(moves[0].1.target_qualified(), "`common_1`.`renamed`");
        let engine = crate::event_filter::Spec {
            event_filters: vec![crate::event_filter::Rule {
                matcher: vec!["common_1.v1".into()],
                ignore_event: vec!["rename table".into()],
                ..Default::default()
            }],
            ..Default::default()
        }
        .compile()
        .unwrap();
        let selected =
            debezium_rename::selected_views(&catalog, &job, &engine, Some(&mut next)).unwrap();
        assert!(selected.is_empty());
        let saved: Catalog = serde_json::from_value(serde_json::to_value(next).unwrap()).unwrap();
        assert_eq!(
            debezium_rename::delivered_view_name(&saved.views[0])
                .unwrap()
                .1,
            "v1"
        );
        assert_eq!(crate::view_ddl::name(&saved.views[0]).unwrap().1, "renamed");
        let mut later = job;
        later["binlog"]["TableInfo"]["name"] = json!({"O":"final","L":"final"});
        later["query"] = json!("RENAME TABLE common_1.renamed TO common_1.final");
        let mut applied = saved.clone();
        plan(&mut applied, &filter, &later, 101).unwrap();
        let selected =
            debezium_rename::selected_views(&saved, &later, &engine, Some(&mut applied)).unwrap();
        let route = crate::table_route::Spec::from_replica(&json!({
            "sink":{"dispatchers":[{"matcher":["common_1.*"],"target-schema":"routed"}]}
        }))
        .unwrap();
        let moves = debezium_rename::sql_views(&later, &selected, &route).unwrap();
        assert_eq!(moves.len(), 1);
        assert_eq!(moves[0].0.target_qualified(), "`routed`.`v1`");
        assert_eq!(moves[0].1.target_qualified(), "`routed`.`final`");
        assert_eq!(
            debezium_rename::delivered_view_name(&applied.views[0])
                .unwrap()
                .1,
            "final"
        );
    }

    fn cycle() -> (Catalog, Value) {
        let fixture: Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/catalog-rename-cycle.json"
        ))
        .unwrap();
        let job = fixture["job"].clone();
        let all = infos(&job);
        let mut catalog = Catalog {
            catalog_version: 1,
            table_route: Default::default(),
            filter: Spec {
                rules: vec!["*.*".into()],
                case_sensitive: true,
            },
            next_key: 1,
            tables: Vec::new(),
            views: Vec::new(),
            force_replicate: false,
        };
        for (info, name) in [(all[0], "a"), (all[1], "b")] {
            catalog
                .add(&Table::from_value(info, "catcycleprobe", name).unwrap())
                .unwrap();
        }
        (catalog, job)
    }
    #[test]
    fn source_create_tables_matches_native_events_before_and_after_filtering() {
        use base64::{engine::general_purpose::STANDARD, Engine};
        let fixture: Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/create-tables-native.json"
        ))
        .unwrap();
        let mut compared = 0;
        for sample in fixture["cases"].as_array().unwrap() {
            let job = &sample["job"];
            let events = sample["events"].as_array().unwrap();
            let ts = job["binlog"]["FinishedTS"].as_u64().unwrap();
            for filtered in [false, true] {
                let expected = events
                    .iter()
                    .enumerate()
                    .filter(|(i, _)| !filtered || i % 2 == 1)
                    .map(|(_, e)| e)
                    .collect::<Vec<_>>();
                let (mut catalog, _) = cycle();
                catalog.tables.clear();
                catalog.filter.rules = expected
                    .iter()
                    .map(|e| {
                        format!(
                            "{}.{}",
                            e["db"].as_str().unwrap(),
                            e["table"].as_str().unwrap()
                        )
                    })
                    .collect();
                let filter = catalog.filter.compile().unwrap();
                let mut sql_catalog = catalog.clone();
                let changes = plan_source(&mut catalog, &filter, job, ts).unwrap();
                assert_eq!(changes.len(), expected.len());
                for (change, event) in changes.iter().zip(expected) {
                    let ddl = &change.ddl;
                    assert_eq!(ddl.job, *job, "retain original job for recovery");
                    assert_eq!(ddl.table.db, event["db"].as_str().unwrap());
                    assert_eq!(ddl.table.name, event["table"].as_str().unwrap());
                    assert_eq!(ddl.query, event["source_query"].as_str().unwrap());
                    let frame = crate::open::Frame::ddl(
                        &ddl.table.db,
                        &ddl.table.name,
                        ts,
                        event["kind"].as_u64().unwrap(),
                        &ddl.query,
                    )
                    .unwrap();
                    let packet =
                        crate::open::control(frame, crate::large_message::Compression::None)
                            .unwrap();
                    assert_eq!(
                        packet.key,
                        STANDARD
                            .decode(event["open_key"].as_str().unwrap())
                            .unwrap()
                    );
                    assert_eq!(
                        packet.value,
                        STANDARD
                            .decode(event["open_value"].as_str().unwrap())
                            .unwrap()
                    );
                    if !filtered {
                        compared += 1;
                    }
                }
                // SQL sinks still render each individual CREATE from metadata.
                for change in plan(&mut sql_catalog, &filter, job, ts).unwrap() {
                    let statements = sqlparser::parser::Parser::parse_sql(
                        &sqlparser::dialect::MySqlDialect {},
                        &change.ddl.query,
                    )
                    .unwrap();
                    assert_eq!(statements.len(), 1);
                    assert_eq!(change.ddl.job, *job);
                }
            }
        }
        assert_eq!(compared, 15);
    }

    #[test]
    fn source_catalog_accepts_timestamp_conversion_without_relaxing_sql_replay() {
        for (old_tp, new_tp) in [(7, 12), (12, 7)] {
            let (mut catalog, _) = cycle();
            catalog.tables.truncate(1);
            let mut info = catalog.tables[0].schema.clone();
            info["cols"][1]["type"]["Tp"] = json!(old_tp);
            info["cols"][1]["type"]["Flen"] = json!(19);
            info["cols"][1]["type"]["Decimal"] = json!(0);
            catalog.tables[0]
                .set(&Table::from_value(&info, "", "").unwrap())
                .unwrap();
            info["cols"][1]["type"]["Tp"] = json!(new_tp);
            let job = json!({"type":12,"table_id":info["id"],"schema_name":"catcycleprobe",
                "query":"ALTER TABLE a MODIFY COLUMN n DATETIME", "binlog":{"TableInfo":info}});
            let filter = catalog.filter.compile().unwrap();
            let sql_error = plan(&mut catalog.clone(), &filter, &job, 100)
                .err()
                .unwrap();
            assert!(sql_error.to_string().contains("source session time zone"));
            assert!(relevant_source_job(&catalog, &filter, &job, 100).unwrap());
            assert_eq!(
                ddl_primary(&catalog, &job, 100, true).unwrap(),
                catalog.tables[0].table().unwrap().id
            );
            assert_eq!(
                source_ddl_writer(&catalog, &job, 100).unwrap(),
                catalog.tables[0].table().unwrap().id
            );
            let changes = plan_source(&mut catalog.clone(), &filter, &job, 100).unwrap();
            assert_eq!(changes.len(), 1);
            let next = &changes[0].ddl.table;
            assert_eq!(next.id, catalog.tables[0].table().unwrap().id);
            assert_eq!(next.columns[1].tp, new_tp);
            assert_eq!(changes[0].ddl.query, job["query"].as_str().unwrap());
            let mut malformed = job.clone();
            malformed["binlog"]["TableInfo"]["id"] = json!(999999);
            assert!(plan_source(&mut catalog.clone(), &filter, &malformed, 100).is_err());
            let excluded = Spec {
                rules: vec!["elsewhere.*".into()],
                case_sensitive: true,
            }
            .compile()
            .unwrap();
            let mut empty = catalog.clone();
            empty.tables.clear();
            assert!(!relevant_source_job(&empty, &excluded, &job, 100).unwrap());
        }
    }
    #[test]
    fn bdr_secondary_rename_keeps_source_metadata_and_filtered_data_without_sql_delivery() {
        for role in ["primary", "secondary", ""] {
            let (mut catalog, mut job) = cycle();
            job["bdr_role"] = json!(role);
            let original = job.clone();
            let mut changes = plan(
                &mut catalog,
                &Spec {
                    rules: vec!["*.*".into()],
                    case_sensitive: true,
                }
                .compile()
                .unwrap(),
                &job,
                100,
            )
            .unwrap();
            let ignored =
                delivery(&mut catalog, &mut changes, &job, &Default::default(), true).unwrap();
            assert_eq!(ignored, role != "primary");
            assert_eq!(
                changes.iter().filter(|change| change.execute).count(),
                if role == "primary" { changes.len() } else { 0 }
            );
            assert!(catalog
                .tables
                .iter()
                .all(|member| member.filtered_data && !member.deferred_validation));
            for change in changes {
                catalog
                    .tables
                    .iter_mut()
                    .find(|member| member.key == change.key)
                    .unwrap()
                    .set(&change.ddl.table)
                    .unwrap();
            }
            assert_eq!(job, original);
            let names = catalog
                .tables()
                .unwrap()
                .iter()
                .map(|table| table.name.clone())
                .collect::<crate::compat::collections::BTreeSet<_>>();
            assert!(names.contains("a") && names.contains("b"));
        }
    }

    #[test]
    fn delete_filter_does_not_reject_foreign_key_ddl() {
        let (mut catalog, job) = cycle();
        let engine = crate::event_filter::Spec {
            event_filters: vec![crate::event_filter::Rule {
                matcher: vec!["catcycleprobe.a".into()],
                ignore_event: vec!["delete".into()],
                ..Default::default()
            }],
            ..Default::default()
        }
        .compile()
        .unwrap();
        let filter = catalog.filter.compile().unwrap();
        let mut changes = plan(&mut catalog, &filter, &job, 100).unwrap();
        let ddl = json!({"type":10,"query":"ALTER TABLE a DROP FOREIGN KEY fk"});
        delivery(&mut catalog, &mut changes, &ddl, &engine, false).unwrap();
        assert!(!changes.is_empty() && changes.iter().all(|c| c.execute));
    }

    #[test]
    fn ignored_rename_uses_old_name_and_persists_source_schema_and_divergence() {
        let (mut catalog, job) = cycle();
        let engine = crate::event_filter::Spec {
            event_filters: vec![crate::event_filter::Rule {
                matcher: vec!["catcycleprobe.a".into()],
                ignore_event: vec!["rename table".into()],
                ..Default::default()
            }],
            ..Default::default()
        }
        .compile()
        .unwrap();
        let mut changes = plan(
            &mut catalog,
            &Spec {
                rules: vec!["*.*".into()],
                case_sensitive: true,
            }
            .compile()
            .unwrap(),
            &job,
            100,
        )
        .unwrap();
        delivery(&mut catalog, &mut changes, &job, &engine, false).unwrap();
        assert_eq!(changes.iter().filter(|c| !c.execute).count(), 1);
        let key = changes.iter().find(|c| !c.execute).unwrap().key;
        assert_eq!(
            catalog
                .tables
                .iter()
                .find(|m| m.key == key)
                .unwrap()
                .table()
                .unwrap()
                .name,
            "a"
        );
        for change in changes {
            catalog
                .tables
                .iter_mut()
                .find(|m| m.key == change.key)
                .unwrap()
                .set(&change.ddl.table)
                .unwrap();
        }
        let saved: Catalog =
            serde_json::from_slice(&serde_json::to_vec(&catalog).unwrap()).unwrap();
        let member = saved.tables.iter().find(|m| m.key == key).unwrap();
        let table = member.table().unwrap();
        assert_eq!(table.name, "b");
        assert_eq!(member.ignored_rename.as_ref().unwrap().table, "a");
        let mut at_drop = saved.clone();
        let drop = json!({
            "type":2, "schema_name":"catcycleprobe", "query":"DROP DATABASE catcycleprobe"
        });
        let changes = plan(&mut at_drop, &saved.filter.compile().unwrap(), &drop, 101).unwrap();
        let delivered = changes.iter().find(|c| c.key == key).unwrap();
        assert_eq!(delivered.ddl.table.target_name(), "a");
        assert!(
            member.deferred_validation
                && member.filtered_data
                && table.deferred_validation
                && table.filtered_data
        );
        assert_eq!(
            serde_json::from_str::<Value>(&table.fingerprint).unwrap()["ticdc_rs_filtered_data"],
            true
        );
    }
    #[test]
    fn ddl_routing_uses_existing_logical_table_for_cyclic_rename_and_new_id_for_create() {
        let (catalog, job) = cycle();
        let primary = ddl_primary(&catalog, &job, 100, false).unwrap();
        // Native schemastore includes DDLSpanTableID for RENAME; the barrier
        // selects that table-trigger dispatcher, independent of table affinity.
        assert_eq!(ddl_writer(&catalog, &job, 100).unwrap(), 0);
        assert!(catalog
            .tables()
            .unwrap()
            .iter()
            .any(|table| table.id == primary));
        let mut create: Value =
            serde_json::from_str(include_str!("../../../tests/fixtures/add-column-job.json"))
                .unwrap();
        create["type"] = json!(3);
        create["table_id"] = create["binlog"]["TableInfo"]["id"].clone();
        create["schema_name"] = json!("newdb");
        create["query"] = json!("CREATE TABLE newdb.items(id INT PRIMARY KEY)");
        let empty = Catalog {
            tables: vec![],
            next_key: 1,
            ..catalog
        };
        assert_eq!(
            ddl_primary(&empty, &create, 100, false).unwrap(),
            create["table_id"].as_i64().unwrap()
        );
    }
    #[test]
    fn mq_catalog_ddl_writer_keeps_catalog_changes_on_trigger() {
        let (catalog, rename) = cycle();
        let table = catalog.tables[0].table().unwrap();
        let drop_schema = json!({"type":2,"schema_name":"catcycleprobe",
            "query":"DROP DATABASE catcycleprobe",
            "binlog":{"DBInfo":{"db_name":{"O":"catcycleprobe","L":"catcycleprobe"}}}});
        let drop_table = json!({"type":4,"schema_name":"catcycleprobe","table_id":table.id,
            "query":"DROP TABLE catcycleprobe.a",
            "binlog":{"TableInfo":catalog.tables[0].schema.clone()}});
        let mut truncate = json!({"type":11,"schema_name":"catcycleprobe","table_id":table.id,
            "query":"TRUNCATE TABLE catcycleprobe.a",
            "binlog":{"TableInfo":catalog.tables[0].schema.clone()}});
        truncate["binlog"]["TableInfo"]["id"] = json!(table.id + 1000);
        for job in [drop_schema, drop_table, rename, truncate] {
            assert_ne!(ddl_primary(&catalog, &job, 1000, true).unwrap(), 0);
            assert_eq!(source_ddl_writer(&catalog, &job, 1000).unwrap(), 0);
        }
    }
    #[test]
    fn truncate_ddl_routes_to_the_old_table_before_its_physical_id_changes() {
        let (mut catalog, _) = cycle();
        catalog.tables.clear();
        catalog.next_key = 1;
        let mut job: Value =
            serde_json::from_str(include_str!("../../../tests/fixtures/add-column-job.json"))
                .unwrap();
        job["type"] = json!(11);
        job["schema_name"] = json!("routing");
        job["table_id"] = json!(100);
        job["query"] = json!("TRUNCATE TABLE routing.items");
        job["binlog"]["TableInfo"]["name"] = json!({"O":"items","L":"items"});
        let mut old = job["binlog"]["TableInfo"].clone();
        old["id"] = json!(100);
        catalog
            .add(&Table::from_value(&old, "routing", "items").unwrap())
            .unwrap();
        job["binlog"]["TableInfo"]["id"] = json!(200);
        assert_eq!(ddl_primary(&catalog, &job, 1000, false).unwrap(), 100);
        assert_eq!(ddl_writer(&catalog, &job, 1000).unwrap(), 0);
    }
    #[test]
    fn cyclic_rename_uses_last_occurrence_for_each_id_and_final_database() {
        let (mut catalog, mut job) = cycle();
        // The real job contains a -> tmp, b -> a, tmp -> b. Also check the
        // destination schema of the final step rather than the intermediate.
        job["involving_schema_info"][1]["database"] = json!("intermediate");
        job["involving_schema_info"][5]["database"] = json!("destination");
        let filter = catalog.filter.compile().unwrap();
        let changes = plan(&mut catalog, &filter, &job, 100).unwrap();
        assert_eq!(changes.len(), 2);
        assert_eq!(
            (
                changes[0].ddl.table.db.as_str(),
                changes[0].ddl.table.name.as_str()
            ),
            ("destination", "b")
        );
        assert_eq!(
            (
                changes[1].ddl.table.db.as_str(),
                changes[1].ddl.table.name.as_str()
            ),
            ("catcycleprobe", "a")
        );
        assert!(changes.iter().all(|c| c.execute && !c.remove));
    }
    #[test]
    fn schema_mq_events_respect_schema_filters_even_without_any_selected_tables() {
        let filter = Spec {
            rules: vec!["app.t".into(), "!excluded.*".into()],
            case_sensitive: false,
        }
        .compile()
        .unwrap();
        for kind in [1, 2, 26] {
            assert_eq!(
                object_job(&filter, &json!({"type":kind,"schema_name":"APP"})),
                Some("APP")
            );
            for name in ["excluded", "other", "mysql", "tidb_cdc"] {
                assert!(object_job(&filter, &json!({"type":kind,"schema_name":name})).is_none());
            }
        }
        assert!(object_job(&filter, &json!({"type":3,"schema_name":"app"})).is_none());
        let all = Spec {
            rules: vec!["*.*".into()],
            case_sensitive: false,
        }
        .compile()
        .unwrap();
        assert!(object_job(&all, &json!({"type":1,"schema_name":"MySQL"})).is_none());
        let exact = Spec {
            rules: vec!["MiXeD_库.*".into()],
            case_sensitive: true,
        }
        .compile()
        .unwrap();
        for kind in [1, 2, 26] {
            let job = json!({"type":kind,"schema_name":"mixed_库","binlog":{"DBInfo":{"db_name":{"O":"MiXeD_库","L":"mixed_库"}}}});
            assert_eq!(object_job(&exact, &job), Some("MiXeD_库"));
        }
    }
    #[test]
    fn ddl_scope_classification_ignores_other_databases_without_mutating_the_catalog() {
        let (catalog, rename) = cycle();
        let filter = catalog.filter.compile().unwrap();
        let before = serde_json::to_value(&catalog).unwrap();
        let unrelated = json!({"id":501,"type":1,"schema_name":"kafka_other_feed","table_id":0,"query":"CREATE DATABASE kafka_other_feed","state":4});
        assert!(!relevant_job(&catalog, &filter, &unrelated, 100).unwrap());
        assert!(relevant_job(&catalog, &filter, &rename, 100).unwrap());
        assert_eq!(before, serde_json::to_value(&catalog).unwrap());
    }
    #[test]
    fn filter_rename_transitions_and_child_progress_identity() {
        let (mut catalog, job) = cycle();
        catalog.tables.truncate(1);
        let only_old = Spec {
            rules: vec!["catcycleprobe.a".into()],
            case_sensitive: true,
        }
        .compile()
        .unwrap();
        assert!(plan(&mut catalog.clone(), &only_old, &job, 100)
            .err()
            .unwrap()
            .to_string()
            .contains("ErrSyncRenameTableFailed"));
        let error = relevant_job(&catalog, &only_old, &job, 100).unwrap_err();
        assert!(error.is::<Fatal>() && error.is::<SyncRenameTableFailed>());
        let error = ddl_primary(&catalog, &job, 100, false).unwrap_err();
        assert!(error.is::<Fatal>() && error.is::<SyncRenameTableFailed>());
        // A rename out of the filter still renames the target, then stops
        // subscribing to future events under the excluded name.
        let mut single = job.clone();
        single["type"] = json!(14);
        single["schema_name"] = json!("catcycleprobe");
        single["binlog"]["TableInfo"] = job["binlog"]["MultipleTableInfos"][0].clone();
        single["binlog"]["MultipleTableInfos"] = json!([]);
        let changes = plan(&mut catalog, &only_old, &single, 100).unwrap();
        assert_eq!(changes.len(), 1);
        assert!(changes[0].remove && changes[0].execute);
        assert_ne!(child("1:managed:a", 1), child("1:managed:a", 2));
        assert_eq!(
            worker::ddl_sql(&child("1:managed:a", 1), "CREATE TABLE t(id INT)"),
            "/*ticdc-rs:1:managed:a*/ CREATE TABLE t(id INT)"
        );
    }

    #[test]
    fn unsupported_recovery_cannot_silently_add_a_table_without_a_baseline() {
        let (mut catalog, mut job) = cycle();
        catalog.tables.clear();
        job["type"] = json!(42);
        job["schema_name"] = json!("catcycleprobe");
        job["binlog"]["TableInfo"] = job["binlog"]["MultipleTableInfos"][0].clone();
        job["binlog"]["MultipleTableInfos"] = json!([]);
        let filter = catalog.filter.compile().unwrap();
        let error = plan(&mut catalog, &filter, &job, 100).err().unwrap();
        assert!(error
            .to_string()
            .contains("unsupported table-discovery DDL 42"));
        assert!(catalog.tables.is_empty());
    }
    #[test]
    fn legacy_catalog_omits_force_mode_and_forced_renames_retain_it() {
        let (mut catalog, job) = cycle();
        let saved = serde_json::to_value(&catalog).unwrap();
        assert!(saved.get("force_replicate").is_none());
        let restored: Catalog = serde_json::from_value(saved).unwrap();
        assert!(!restored.force_replicate);
        catalog.force_replicate = true;
        for member in &mut catalog.tables {
            let old = member.table().unwrap();
            let forced = Table::from_value_mode(&member.schema, &old.db, &old.name, true).unwrap();
            member.set(&forced).unwrap();
        }
        let filter = catalog.filter.compile().unwrap();
        let changes = plan(&mut catalog, &filter, &job, 100).unwrap();
        assert_eq!(changes.len(), 2);
        assert!(changes
            .iter()
            .all(|change| change.ddl.table.force_replicate));
    }
}

#[cfg(test)]
mod routing_test {
    //! Closed routing admission must not reopen and fence SQL in a retry loop.
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[tokio::test]
    #[ignore = "requires disposable ROUTING_WAIT_TEST_TARGET and real ROUTING_WAIT_TEST_PD"]
    async fn closed_routing_waits_before_sql_recovery_and_remains_cancellable() -> Result<()> {
        let url = std::env::var("ROUTING_WAIT_TEST_TARGET")?;
        let endpoint = std::env::var("ROUTING_WAIT_TEST_PD")?;
        let token = uuid::Uuid::new_v4().simple().to_string();
        let (failed, _) = tokio::sync::watch::channel(false);
        let mut presence = crate::presence::Presence::register(
            &endpoint,
            &format!("routing-wait-{token}"),
            "127.0.0.1:1",
            failed,
        )
        .await?;
        ensure!(presence.try_lead().await?, "test owner did not lead");
        let root = presence.authority().context("test owner missing")?;
        let mut pd = crate::source::Pd::connect(&endpoint).await?;
        let feed = format!("{}:managed:{token}:routing", pd.cluster_id);
        let parent = root
            .assign(&feed, b"owner".to_vec(), &root.capture_id)
            .await?;
        let barrier = crate::dispatcher::barrier(&feed);
        parent
            .assign(&barrier, b"true".to_vec(), &root.capture_id)
            .await?;
        let baseline = pd.tso().await?;
        let checkpoint = (baseline.0 as u64) << 18 | baseline.1 as u64;
        pd.protect(&feed, checkpoint).await?;

        // A TCP witness catches even a new SQL handshake. The existing metadata
        // connection is real; only a premature recovery/reconnect reaches here.
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let address = listener.local_addr()?;
        let connections = Arc::new(AtomicUsize::new(0));
        let observed = connections.clone();
        let (shutdown, mut stopping) = tokio::sync::watch::channel(false);
        let acceptor = tokio::spawn(async move {
            loop {
                tokio::select! { biased;
                    _ = crate::presence::fenced(&mut stopping) => break,
                    accepted = listener.accept() => {
                        let (socket, _) = accepted?;
                        observed.fetch_add(1, Ordering::SeqCst);
                        drop(socket);
                    }
                }
            }
            Ok::<_, std::io::Error>(())
        });
        let mut config = Config::from_env()?;
        config.authority = Some(parent.clone());
        config.gc_revision = Some(parent.epoch);
        config.pd = endpoint;
        config.downstream = format!("mysql://root@{address}");
        config.mq = None;
        config.span_sinks = true;
        let fixture: Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/preflight-catalog.json"
        ))?;
        let jobs = Table::from_value(&fixture["tables"][0], "test", "unused_jobs")?;
        let filter = Spec {
            rules: vec!["*.*".into()],
            case_sensitive: false,
        }
        .compile()?;
        let engine = Multi {
            config: config.clone(),
            filter,
            feed: feed.clone(),
            pd: pd.clone(),
            down: crate::sql_sink::connect(&url).await?,
            jobs: jobs.clone(),
            mq: None,
            source_resume: None,
            mq_scheduler: Default::default(),
        };
        let (stop, control) = Control::new(config.upstream.clone());
        control.publish_checkpoint(checkpoint);
        let stats = control.stats.clone();
        let running = tokio::spawn(engine.run(control));
        tokio::time::sleep(Duration::from_millis(400)).await;
        let closed_connections = connections.load(Ordering::SeqCst);
        let stayed_pending = !running.is_finished();
        stop.send_replace(true);
        tokio::time::timeout(Duration::from_secs(3), running).await???;
        ensure!(
            closed_connections == 0 && stayed_pending,
            "closed routing started SQL recovery: {closed_connections}"
        );
        ensure!(
            stats.sink_checkpoint_ts.load(Ordering::Relaxed) == checkpoint,
            "routing wait advanced the sink checkpoint"
        );

        // After the real barrier opens, the same engine must enter its original
        // SQL recovery path. The witness closes this intentionally invalid peer.
        parent
            .assign(&barrier, b"false".to_vec(), &root.capture_id)
            .await?;
        let engine = Multi {
            config: config.clone(),
            filter: Spec {
                rules: vec!["*.*".into()],
                case_sensitive: false,
            }
            .compile()?,
            feed: feed.clone(),
            pd: pd.clone(),
            down: crate::sql_sink::connect(&url).await?,
            jobs,
            mq: None,
            source_resume: None,
            mq_scheduler: Default::default(),
        };
        let (stop, control) = Control::new(config.upstream.clone());
        control.publish_checkpoint(checkpoint);
        let running = tokio::spawn(engine.run(control));
        let resumed = tokio::time::timeout(Duration::from_secs(3), async {
            while connections.load(Ordering::SeqCst) == 0 {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await;
        stop.send_replace(true);
        tokio::time::timeout(Duration::from_secs(3), running).await???;
        resumed.context("opening routing did not resume SQL recovery")?;

        // A new feed owner cannot turn an old wait into fresh permission.
        parent
            .assign(&barrier, b"true".to_vec(), &root.capture_id)
            .await?;
        let replacement = root
            .assign(&feed, b"replacement".to_vec(), &root.capture_id)
            .await?;
        let (_stop, mut control) = Control::new(config.upstream.clone());
        control.configure(&config);
        let error = crate::dispatcher::wait_routing(&config, &feed, &mut pd, &mut control)
            .await
            .unwrap_err();
        ensure!(
            error.is::<crate::presence::OwnershipChanged>()
                || error.is::<crate::presence::AssignmentChanged>(),
            "stale owner returned an unrelated error: {error:#}"
        );
        ensure!(
            replacement.epoch > parent.epoch,
            "owner generation did not change"
        );
        shutdown.send_replace(true);
        acceptor.await??;
        pd.release(&feed).await?;
        presence.close().await;
        println!(
            "ROUTING_WAIT_RESULT {}",
            json!({
                "completed":true,"closed_sql_connections":closed_connections,
                "opened_sql_connections":connections.load(Ordering::SeqCst),
                "cancellation_completed":true,"checkpoint_unchanged":true,
                "opened_barrier_resumes_original_recovery":true,"stale_owner_rejected":true
            })
        );
        Ok(())
    }
}

#[cfg(test)]
mod participant_read_test {
    //! Actual catalog entry, real SQL/PD and the production HTTP dispatcher.
    use super::*;
    use crate::compat::collections::{BTreeMap, BTreeSet};
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[tokio::test]
    #[ignore = "requires disposable TiDB DDL_CATALOG_TEST_TARGET and bootstrapped independent DDL_CATALOG_TEST_PD"]
    async fn coordinated_catalog_rename_preserves_sixteen_participants_and_budget() -> Result<()> {
        run_protocol(16, 1, false).await
    }

    #[tokio::test]
    #[ignore = "requires disposable TiDB DDL_CATALOG_TEST_TARGET and bootstrapped independent DDL_CATALOG_TEST_PD"]
    async fn coordinated_catalog_rename_with_dml_five_ranges_two_captures() -> Result<()> {
        run_protocol(5, 2, true).await
    }

    #[tokio::test]
    #[ignore = "requires disposable TiDB DDL_CATALOG_TEST_TARGET and bootstrapped independent DDL_CATALOG_TEST_PD"]
    async fn coordinated_catalog_rename_with_dml_five_ranges_one_capture() -> Result<()> {
        run_protocol(5, 1, true).await
    }

    async fn run_protocol(ranges: usize, captures: usize, preceding_dml: bool) -> Result<()> {
        let target = std::env::var("DDL_CATALOG_TEST_TARGET")?;
        let endpoint = std::env::var("DDL_CATALOG_TEST_PD")?;
        let token = uuid::Uuid::new_v4().simple().to_string();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let address = listener.local_addr()?.to_string();
        let (failed, failed_rx) = tokio::sync::watch::channel(false);
        let mut presence = crate::presence::Presence::register(
            &endpoint,
            &format!("catalog-budget-{token}"),
            &address,
            failed,
        )
        .await?;
        ensure!(presence.try_lead().await?, "test owner did not lead");
        let mut listeners = vec![listener];
        let mut extra_presences = Vec::new();
        for _ in 1..captures {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
            let (failed, _) = tokio::sync::watch::channel(false);
            let extra = crate::presence::Presence::register(
                &endpoint,
                &format!("catalog-budget-{token}"),
                &listener.local_addr()?.to_string(),
                failed,
            )
            .await?;
            extra_presences.push(extra);
            listeners.push(listener);
        }
        let root = presence.authority()?;
        let capture_ids = std::iter::once(root.capture_id.clone())
            .chain(
                extra_presences
                    .iter()
                    .map(|p| p.registration().capture_id.clone()),
            )
            .collect::<Vec<_>>();
        let visible = root
            .captures()
            .await?
            .into_iter()
            .map(|(id, _)| id)
            .collect::<BTreeSet<_>>();
        ensure!(
            visible == capture_ids.iter().cloned().collect::<BTreeSet<_>>()
                && visible.len() == captures,
            "fixture captures must all register in the same CDC cluster"
        );
        let mut pd = Pd::connect(&endpoint).await?;
        let feed = format!("{}:managed:{token}:catalog-budget", pd.cluster_id);
        let parent = root
            .assign(&feed, b"maintainer".to_vec(), &root.capture_id)
            .await?;
        let ddl = parent
            .assign(
                &crate::dispatcher::slot(&feed),
                b"ddl".to_vec(),
                &root.capture_id,
            )
            .await?;
        let db = format!("catalog_budget_{token}");
        let mut observer = crate::sql_sink::connect(&target).await?;
        worker::metadata(&mut observer).await?;
        let version: String = sqlx::query_scalar("SELECT VERSION()")
            .fetch_one(&mut observer)
            .await?;
        ensure!(
            version.contains("TiDB"),
            "catalog fixture requires TiDB physical identity"
        );
        observer
            .execute(format!("CREATE DATABASE {}", quote(&db)).as_str())
            .await?;
        let fixture: Value =
            serde_json::from_str(include_str!("../../../tests/fixtures/add-column-job.json"))?;
        let mut info = fixture["binlog"]["TableInfo"].clone();
        info["cols"].as_array_mut().unwrap().truncate(2);
        info["name"] = json!({"O":"original","L":"original"});
        let table = Table::from_value(&info, &db, "original")?;
        observer.execute(table.create_sql(0)?.as_str()).await?;
        observer
            .execute(
                format!(
                    "INSERT INTO {} VALUES(7,'preserved')",
                    table.target_qualified()
                )
                .as_str(),
            )
            .await?;
        let physical:i64=sqlx::query_scalar("SELECT CAST(TIDB_TABLE_ID AS SIGNED) FROM information_schema.tables WHERE table_schema=? AND table_name='original'").bind(&db).fetch_one(&mut observer).await?;
        let mut catalog = Catalog {
            catalog_version: 1,
            table_route: Default::default(),
            filter: Spec {
                rules: vec![format!("{db}.*")],
                case_sensitive: true,
            },
            force_replicate: false,
            next_key: 1,
            tables: vec![],
            views: vec![],
        };
        catalog.add(&table)?;
        let mut job_info = info.clone();
        job_info["id"] = json!(table.id + 1000);
        job_info["name"] = json!({"O":"tidb_ddl_job","L":"tidb_ddl_job"});
        let jobs = Table::from_value(&job_info, "mysql", "tidb_ddl_job")?;
        let (start, end) = table.spans()[0].clone();
        let mut boundaries = vec![start];
        for n in 1_u64..ranges as u64 {
            let mut key = table.prefix.clone();
            key.extend_from_slice(&((n * 1000) ^ (1 << 63)).to_be_bytes());
            boundaries.push(crate::codec::comparable(&key));
        }
        boundaries.push(end);
        ensure!(
            boundaries.windows(2).all(|p| p[0] < p[1]),
            "invalid fixture ranges"
        );
        let replicas = boundaries
            .windows(2)
            .enumerate()
            .map(|(n, p)| crate::source::layout::Replica {
                id: format!("part-{n:02}"),
                capture: capture_ids[n % captures].clone(),
                span: crate::source::Span {
                    table_id: table.physical[0],
                    start: p[0].clone(),
                    end: p[1].clone(),
                },
            })
            .collect::<Vec<_>>();
        let layout = crate::source::layout::Layout {
            physical: table.physical.clone(),
            spans: replicas.clone(),
        };
        layout.validate(&table)?;
        let plan = crate::source::layout::Plan {
            tables: BTreeMap::from([(table.id, layout)]),
            ..Default::default()
        };
        parent
            .assign(
                &crate::source::layout::key(&feed),
                serde_json::to_vec(&plan)?,
                &root.capture_id,
            )
            .await?;
        parent
            .assign(
                &crate::dispatcher::barrier(&feed),
                b"false".to_vec(),
                &root.capture_id,
            )
            .await?;
        let roles = replicas
            .iter()
            .map(|r| {
                let route = crate::span_sink::Route {
                    table: table.id,
                    replica: r.id.clone(),
                    span: r.span.clone(),
                    capture: r.capture.clone(),
                    layout_revision: 1,
                    catalog_revision: 1,
                    hint_revision: None,
                };
                format!("{}/span/{}", crate::dispatcher::slot(&feed), route.id())
            })
            .collect::<Vec<_>>();
        let (physical_tso, logical) = pd.tso().await?;
        let checkpoint = (physical_tso as u64) << 18 | logical as u64;
        for (key, schema) in [
            (&feed, serde_json::to_string(&catalog)?),
            (&child(&feed, 1), table.fingerprint.clone()),
        ] {
            sqlx::query("INSERT INTO tidb_cdc.checkpoints VALUES(?,?,?)")
                .bind(key)
                .bind(checkpoint)
                .bind(schema)
                .execute(&mut observer)
                .await?;
        }
        let mut config = Config::from_env()?;
        config.downstream = target.clone();
        config.pd = endpoint.clone();
        config.authority = Some(ddl.clone());
        config.gc_revision = Some(parent.epoch);
        config.sql_progress = Some(crate::server::SqlProgress::for_test_feed(&feed));
        config.span_sinks = true;
        config.mq = None;
        config.snapshot = false;
        let (stopped, stopped_rx) = tokio::sync::watch::channel(false);
        let directory = std::env::temp_dir().join(format!("catalog-protocol-{token}"));
        let requests = Arc::new(AtomicUsize::new(0));
        let mut services = Vec::new();
        let mut servers = Vec::new();
        for (index, listener) in listeners.into_iter().enumerate() {
            let registration = if index == 0 {
                presence.registration()
            } else {
                extra_presences[index - 1].registration()
            };
            let service = crate::dispatcher::Service::new(
                config.clone(),
                registration,
                pd.cluster_id,
                directory.join(index.to_string()),
                stopped_rx.clone(),
                failed_rx.clone(),
            );
            let counted = requests.clone();
            let router = service.clone().router().layer(axum::middleware::from_fn(
                move |request: axum::extract::Request, next: axum::middleware::Next| {
                    let counted = counted.clone();
                    async move {
                        if request.uri().path().ends_with("/ddl-batch") {
                            counted.fetch_add(1, Ordering::Relaxed);
                        }
                        next.run(request).await
                    }
                },
            ));
            let mut shutdown = stopped_rx.clone();
            servers.push(tokio::spawn(async move {
                axum::serve(listener, router)
                    .with_graceful_shutdown(
                        async move { crate::presence::fenced(&mut shutdown).await },
                    )
                    .await
            }));
            services.push(service);
        }
        let (stop, mut control) = Control::new(config.upstream.clone());
        control.configure(&config);
        control.catalog(&catalog)?;
        let mut down = crate::sql_sink::connect(&target).await?;
        crate::configure_session(&mut down).await?;
        crate::sql_session::claim(&mut down, Some(&ddl), &feed, Some(pd.cluster_id)).await?;
        let mut observations = Vec::new();
        let mut samples = Vec::new();
        let mut expected = vec![(7_i64, "preserved".to_string())];
        let mut full_samples = Vec::new();
        let mut dml_samples = Vec::new();
        let mut duplicate_flush_samples = Vec::new();
        for sample in 0_u64..6 {
            let ts = if preceding_dml {
                checkpoint + (sample + 1) * 20
            } else {
                checkpoint + sample + 1
            };
            let full_started = std::time::Instant::now();
            let mut dml_elapsed = 0.0;
            let mut duplicate_elapsed = 0.0;
            let mut pipeline = None;
            let sorter_directory = directory.join(format!("sorter-{sample}"));
            if preceding_dml {
                let prior = if sample == 0 {
                    checkpoint
                } else {
                    checkpoint + sample * 20
                };
                let mut input = crate::pipeline::Pipeline::new(
                    [1],
                    prior,
                    &feed,
                    &sorter_directory,
                    config.sorter.clone(),
                    Arc::new(crate::sorter::Stats::default()),
                )
                .await?;
                input.store.begin().await?;
                input
                    .push(
                        1,
                        crate::cdcpb::event::Row {
                            r#type: crate::cdcpb::event::LogType::Initialized as i32,
                            ..Default::default()
                        },
                    )
                    .await?;
                let current = catalog.tables[0].table()?;
                for index in 0..ranges {
                    let handle = index as u64 * 1000 + sample + 11;
                    let value = format!("before-{sample}-{index}");
                    let mut key = current.prefix.clone();
                    key.extend_from_slice(&(handle ^ (1 << 63)).to_be_bytes());
                    let mut bytes = vec![128, 0, 1, 0, 0, 0, 2];
                    bytes.extend_from_slice(&(value.len() as u16).to_le_bytes());
                    bytes.extend_from_slice(value.as_bytes());
                    ensure!(
                        current.decode(&bytes, current.handle(&key)?)?
                            == vec![
                                handle.to_string(),
                                crate::codec::hex_literal(value.as_bytes())
                            ],
                        "invalid DML fixture"
                    );
                    input
                        .push(
                            1,
                            crate::cdcpb::event::Row {
                                r#type: crate::cdcpb::event::LogType::Committed as i32,
                                op_type: 1,
                                key,
                                value: bytes,
                                start_ts: ts - 3,
                                commit_ts: ts - 2,
                                ..Default::default()
                            },
                        )
                        .await?;
                    expected.push((handle as i64, value));
                }
                input.resolve(&[1], ts);
                input.store.finish().await?;
                let mut flush_config = config.clone();
                flush_config.authority = Some(parent.clone());
                let (_stop, mut flush_control) = Control::new(config.upstream.clone());
                flush_control.configure(&flush_config);
                flush_control.catalog(&catalog)?;
                let flush_down = crate::sql_sink::connect(&target).await?;
                let mut worker = Multi {
                    config: flush_config,
                    filter: catalog.filter.compile()?,
                    feed: feed.clone(),
                    pd: pd.clone(),
                    down: flush_down,
                    jobs: jobs.clone(),
                    mq: None,
                    source_resume: None,
                    mq_scheduler: Default::default(),
                };
                observer
                    .execute(format!("SELECT 'protocol-dml-start-{db}-{sample}'").as_str())
                    .await?;
                let started = std::time::Instant::now();
                worker
                    .flush(&catalog, ts - 1, &mut input, &mut flush_control)
                    .await?;
                dml_elapsed = started.elapsed().as_secs_f64();
                input.acknowledge(ts - 1).await?;
                let persisted: Vec<u64> = sqlx::query_scalar(
                    "SELECT ts FROM tidb_cdc.span_checkpoints WHERE feed=? ORDER BY span",
                )
                .bind(&feed)
                .fetch_all(&mut observer)
                .await?;
                // A completed DML flush reports progress to the maintainer.
                // Only entering the DDL protocol advances the SQL barrier.
                ensure!(
                    flush_control
                        .stats
                        .sink_checkpoint_ts
                        .load(Ordering::Relaxed)
                        == ts - 1
                        && load(&mut observer, &feed).await?.0 == prior,
                    "DML did not publish its exact prefix or changed the SQL barrier"
                );
                ensure!(
                    persisted.is_empty(),
                    "post-flush delivery left range cursors: {persisted:?}"
                );
                let delivered: Vec<(i64, String)> = sqlx::query_as(&format!(
                    "SELECT id,v FROM {} ORDER BY id",
                    current.target_qualified()
                ))
                .fetch_all(&mut observer)
                .await?;
                expected.sort_unstable();
                ensure!(delivered == expected, "range rows differ before DDL");
                let child_ts: u64 =
                    sqlx::query_scalar("SELECT ts FROM tidb_cdc.checkpoints WHERE feed=?")
                        .bind(child(&feed, 1))
                        .fetch_one(&mut observer)
                        .await?;
                ensure!(child_ts == prior, "DML changed the table SQL barrier");
                observer
                    .execute(format!("SELECT 'protocol-duplicate-start-{db}-{sample}'").as_str())
                    .await?;
                let started = std::time::Instant::now();
                worker
                    .flush(&catalog, ts - 1, &mut input, &mut flush_control)
                    .await?;
                duplicate_elapsed = started.elapsed().as_secs_f64();
                observer
                    .execute(format!("SELECT 'protocol-duplicate-end-{db}-{sample}'").as_str())
                    .await?;
                ensure!(
                    flush_control
                        .stats
                        .sink_checkpoint_ts
                        .load(Ordering::Relaxed)
                        == ts - 1
                        && load(&mut observer, &feed).await?.0 == prior,
                    "duplicate DML flush changed published progress or the SQL barrier"
                );
                align_barrier(&mut worker.down, &feed, &catalog, ts - 1, Some(&parent)).await?;
                let child_ts: u64 =
                    sqlx::query_scalar("SELECT ts FROM tidb_cdc.checkpoints WHERE feed=?")
                        .bind(child(&feed, 1))
                        .fetch_one(&mut observer)
                        .await?;
                ensure!(child_ts == ts - 1, "table prefix differs before DDL");
                let (root_ts, _) = load(&mut observer, &feed).await?;
                ensure!(
                    root_ts == ts - 1 && input.checkpoint == ts - 1,
                    "DML prefix publication differs"
                );
                worker.down.close().await?;
                if let Some(pool) = flush_control.sql_control.take() {
                    pool.close().await?;
                }
                pipeline = Some(input);
            }
            let old = catalog.tables[0].table()?.name;
            let new = if old == "original" {
                "renamed"
            } else {
                "original"
            };
            let mut job = fixture.clone();
            job["id"] = json!(900000 + sample);
            job["type"] = json!(14);
            job["state"] = json!(4);
            job["schema_name"] = json!(db);
            job["table_name"] = json!(old);
            job["table_id"] = json!(table.id);
            job["query"] = json!(format!(
                "RENAME TABLE {}.{} TO {}.{}",
                quote(&db),
                quote(&old),
                quote(&db),
                quote(new)
            ));
            let mut next_info = info.clone();
            next_info["name"] = json!({"O":new,"L":new});
            job["binlog"]["TableInfo"] = next_info;
            job["binlog"]["finished_ts"] = json!(ts);
            let witness = Witness {
                old: format!("budget_old_{token}_{sample}"),
                new: format!("budget_new_{token}_{sample}"),
            };
            observer
                .execute(format!("SELECT 'ddl-protocol-start-{db}-{sample}'").as_str())
                .await?;
            let before = requests.load(Ordering::Relaxed);
            let started = std::time::Instant::now();
            let (after, returned) = Multi::apply_dispatched(
                config.clone(),
                feed.clone(),
                down,
                pd.clone(),
                jobs.clone(),
                &catalog,
                ts,
                job,
                Some(witness),
                false,
                pipeline.as_mut(),
                &mut control,
            )
            .await?;
            let elapsed = started.elapsed().as_secs_f64();
            down = returned;
            observer
                .execute(format!("SELECT 'ddl-protocol-end-{db}-{sample}'").as_str())
                .await?;
            let full_elapsed = full_started.elapsed().as_secs_f64();
            let rpc = requests.load(Ordering::Relaxed) - before;
            ensure!(
                rpc == 2
                    * (0..captures)
                        .map(|n| ((ranges + captures - 1 - n) / captures).div_ceil(8))
                        .sum::<usize>(),
                "did not execute both two-cohort DDL phases: {rpc}"
            );
            let (root_ts, saved) = load(&mut observer, &feed).await?;
            ensure!(
                root_ts == ts && serde_json::to_value(&saved)? == serde_json::to_value(&after)?,
                "catalog root differs"
            );
            let rows: Vec<(i64, String)> = sqlx::query_as(&format!(
                "SELECT id,v FROM {}.{} ORDER BY id",
                quote(&db),
                quote(new)
            ))
            .fetch_all(&mut observer)
            .await?;
            expected.sort_unstable();
            ensure!(rows == expected, "rename changed row values");
            let actual:i64=sqlx::query_scalar("SELECT CAST(TIDB_TABLE_ID AS SIGNED) FROM information_schema.tables WHERE table_schema=? AND table_name=?").bind(&db).bind(new).fetch_one(&mut observer).await?;
            ensure!(actual == physical, "rename changed physical identity");
            for name in ["pending_ddl", "span_blocks"] {
                let count: i64 = sqlx::query_scalar(&format!(
                    "SELECT COUNT(*) FROM tidb_cdc.{name} WHERE feed=?"
                ))
                .bind(&feed)
                .fetch_one(&mut observer)
                .await?;
                ensure!(count == 0, "DDL left pending rows in {name}");
            }
            let assignments = parent.assignments(&roles).await?;
            let epochs = assignments
                .iter()
                .map(|r| r.as_ref().map(|(_, r)| *r))
                .collect::<Option<BTreeSet<_>>>()
                .context("missing participant assignment")?;
            ensure!(
                epochs.len() == ranges,
                "participants lost independent epochs"
            );
            let prefix = format!("{}/span/", crate::dispatcher::slot(&feed));
            let registered: i64 = sqlx::query_scalar(
                "SELECT COUNT(*) FROM tidb_cdc.worker_connections WHERE LEFT(feed,?)=?",
            )
            .bind(prefix.len() as u64)
            .bind(prefix.as_bytes())
            .fetch_one(&mut observer)
            .await?;
            if !preceding_dml {
                ensure!(registered == 0, "completed participants retained SQL roles");
            } else {
                // A generic preparation borrower may release an idle DML role.
                // Every retained registration must still be one of these ranges;
                // completed DDL control roles may never remain in the pool.
                ensure!(
                    registered <= ranges as i64,
                    "unbounded idle range registrations"
                );
                let retained: Vec<Vec<u8>> = sqlx::query_scalar(
                    "SELECT feed FROM tidb_cdc.worker_connections WHERE LEFT(feed,?)=?",
                )
                .bind(prefix.len() as u64)
                .bind(prefix.as_bytes())
                .fetch_all(&mut observer)
                .await?;
                ensure!(
                    retained
                        .iter()
                        .all(|key| roles.iter().any(|role| role.as_bytes() == key)),
                    "completed DDL retained a control role"
                );
            }
            if sample != 0 {
                samples.push(elapsed);
                full_samples.push(full_elapsed);
                dml_samples.push(dml_elapsed);
                duplicate_flush_samples.push(duplicate_elapsed);
            }
            observations.push(json!({"sample":sample,"ts":ts,"rpc_batches":rpc,"rows_preserved":true,"physical_identity_preserved":true,"independent_epochs":epochs.len(),"root_exact":true,"pending_cleared":true,"actual_rows":rows.len(),"dml_seconds":dml_elapsed,"duplicate_flush_seconds":duplicate_elapsed,"full_seconds":full_elapsed}));
            if let Some(mut input) = pipeline {
                input.acknowledge(ts).await?;
                drop(input);
                std::fs::remove_dir_all(sorter_directory)?;
            }
            catalog = after;
        }
        crate::sql_session::release(&mut down, &feed).await?;
        down.close().await?;
        stopped.send_replace(true);
        stop.send_replace(true);
        for service in services {
            service.wait_closed().await?;
        }
        for server in servers {
            tokio::time::timeout(Duration::from_secs(10), server).await???;
        }
        let retained: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM tidb_cdc.worker_connections WHERE LEFT(feed,?)=?",
        )
        .bind(format!("{}/span/", crate::dispatcher::slot(&feed)).len() as u64)
        .bind(format!("{}/span/", crate::dispatcher::slot(&feed)).as_bytes())
        .fetch_one(&mut observer)
        .await?;
        ensure!(retained == 0, "capture shutdown left SQL range roles");
        observer
            .execute(format!("DROP DATABASE {}", quote(&db)).as_str())
            .await?;
        observer.close().await?;
        for mut extra in extra_presences {
            extra.close().await;
        }
        presence.close().await;
        if directory.exists() {
            std::fs::remove_dir_all(directory)?;
        }
        println!(
            "CATALOG_PARTICIPANT_BUDGET {}",
            json!({"completed":true,"scope":db,"samples":samples,"cases":observations,"ranges":ranges,"captures":captures,"preceding_dml":preceding_dml,"full_samples":full_samples,"dml_samples":dml_samples,"duplicate_flush_samples":duplicate_flush_samples,"rounds":6,"actual_catalog_entry":true,"actual_http_dispatcher":true,"both_ddl_phases":true})
        );
        Ok(())
    }
}
