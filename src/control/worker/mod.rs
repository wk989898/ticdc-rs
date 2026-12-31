use crate::{codec::Table, ddl, snapshot, source};
use anyhow::{ensure, Context, Result};
use sqlx::{Connection, MySqlConnection, Row};
use std::sync::{atomic::Ordering, Arc};
use std::time::Duration;
use tokio::sync::watch;

#[derive(Clone)]
pub struct Config {
    pub authority: Option<crate::presence::Authority>,
    pub gc_revision: Option<u64>,
    pub(crate) gc_ttl: i64,
    pub(crate) pd_binding: Arc<tokio::sync::OnceCell<(String, source::Pd)>>,
    pub(crate) keyspace: Option<crate::source::KeyspaceIdentity>,
    pub(crate) tls: crate::tls::Transport,
    pub(crate) kafka_capture_addr: String,
    pub(crate) kafka_identity: Option<crate::kafka::client_id::Identity>,
    pub upstream: String,
    pub downstream: String,
    pub pd: String,
    pub status: String,
    pub table: String,
    pub snapshot: bool,
    pub start_ts: Option<u64>,
    pub target_ts: u64,
    pub(crate) error_stuck_duration: Duration,
    pub checkpoint_override: bool,
    pub force_replicate: bool,
    pub output_raw_change_event: bool,
    pub(crate) bdr_mode: bool,
    pub(crate) collector_batch: Option<source::collector_batch::Spec>,
    pub event_filter: crate::event_filter::Spec,
    pub(crate) table_route: crate::table_route::Spec,
    pub(crate) syncpoint: Option<crate::syncpoint::Spec>,
    pub(crate) txn_order_tables: Option<Arc<crate::filter::Filter>>,
    pub(crate) pd_sink: bool,
    pub(crate) storage_dataset: Option<String>,
    pub(crate) low_latency: bool,
    pub(crate) ordered_transactions: bool,
    pub(crate) sql_progress: Option<crate::server::SqlProgress>,
    pub(crate) span_sinks: bool,
    pub(crate) balance_move_batch_size: usize,
    pub(crate) coordinator_check_balance_interval: Duration,
    pub(crate) coordinator_max_task_concurrency: usize,
    pub(crate) region_split: Option<source::regions::Split>,
    pub(crate) redo_table_scheduling: bool,
    pub(crate) redo_spool_quota: Option<u64>,
    pub(crate) redo_flush_interval: Option<Duration>,
    pub(crate) redo_collector_batch_count: Option<u32>,
    pub(crate) isolation: Option<crate::table_route::Isolation>,
    pub(crate) allow_missing_targets: bool,
    pub integrity: crate::integrity::Spec,
    pub batch_size: usize,
    pub mq: Option<crate::mq::Spec>,
    pub sorter: crate::sorter::Spec,
    pub sorter_dir: Option<std::path::PathBuf>,
    pub(crate) encryption: Option<Arc<crate::encryption::sorter::Manager>>,
    pub(crate) local_readers: crate::dispatcher::Readers,
    pub(crate) node_store: Option<Arc<crate::sorter::Node>>,
}

impl Config {
    /// Genuine SQL targets must differ from the source unless the effective
    /// filter and routes prove schema isolation. MQ uses a metadata registry.
    pub(crate) fn sql_source(&self, source: u64) -> Option<u64> {
        (self.mq.is_none() && self.isolation.is_none()).then_some(source)
    }

    pub(crate) fn native_sql(&self) -> bool {
        self.mq.is_none() && self.sql_progress.as_ref().is_some_and(|p| p.native())
    }

    pub(crate) fn post_flush_progress(&self) -> bool {
        self.sql_progress.is_some()
    }

    pub(crate) async fn recovery_checkpoint(&self, feed: &str, sql: u64) -> Result<u64> {
        match (&self.sql_progress, &self.authority) {
            (Some(progress), Some(authority)) => Ok(sql.max(progress.load(authority, feed).await?)),
            _ => Ok(sql),
        }
    }

    /// Discover SQL/status endpoints from the selected PD, keeping SQL login
    /// credentials supplied by the operator. Never keep endpoints from another
    /// source after an explicit --pd selection.
    pub(crate) async fn bind_source(&mut self) -> Result<()> {
        if self.keyspace.is_some() {
            return crate::source_endpoints::discover(self).await;
        }
        let selected_pd = self.connect_pd().await?;
        let mut client = crate::etcdserverpb::kv_client::KvClient::new(selected_pd.etcd_channel())
            .max_decoding_message_size(64 << 20);
        let key = b"/topology/tidb";
        let response = client
            .range(crate::etcdserverpb::RangeRequest {
                key: key.to_vec(),
                range_end: crate::discovery::prefix_end(key),
                ..Default::default()
            })
            .await?
            .into_inner();
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)?
            .as_nanos();
        for (host, port) in crate::api_auth::topology(&response.kvs, now) {
            let address = if host.contains(':') {
                format!("[{host}]:{port}")
            } else {
                format!("{host}:{port}")
            };
            let key = format!("/topology/tidb/{address}/info");
            let Some(info) = response.kvs.iter().find(|kv| kv.key == key.as_bytes()) else {
                continue;
            };
            let value: serde_json::Value = serde_json::from_slice(&info.value)?;
            let Some(status) = value["status_port"]
                .as_u64()
                .and_then(|p| u16::try_from(p).ok())
                .filter(|p| *p != 0)
            else {
                continue;
            };
            let mut sql = reqwest::Url::parse(&self.upstream)?;
            sql.set_host(Some(&host))?;
            sql.set_port(Some(port))
                .map_err(|_| anyhow::anyhow!("invalid source SQL port"))?;
            let configured = reqwest::Url::parse(&self.upstream)?;
            let pd_endpoint = reqwest::Url::parse(&selected_pd.connections.verified_url().await?)?;
            if configured.host_str() == pd_endpoint.host_str()
                && configured.host_str() != sql.host_str()
            {
                // A collocated deployment can advertise its container IP while
                // its certificate and operator address use a local alias. Keep
                // the alias only after verified TLS and a source-cluster check;
                // topology still supplies both ports. A different local SQL
                // instance cannot be accepted just because it is reachable.
                let mut alias = sql.clone();
                alias.set_host(configured.host_str())?;
                let verified=tokio::time::timeout(Duration::from_secs(6),async {
                    let mut connection=MySqlConnection::connect_with(&self.tls.sql_options(alias.as_str())?).await?;
                    let address=sqlx::query_scalar::<_,String>("SELECT INSTANCE FROM information_schema.cluster_info WHERE TYPE='pd' LIMIT 1").fetch_one(&mut connection).await;
                    let _=connection.close().await;
                    let pd=source::Pd::connect_with(&self.tls.uri(&address?,""),self.tls.clone()).await?;
                    Ok::<_,anyhow::Error>(pd.cluster_id==selected_pd.cluster_id)
                }).await;
                if matches!(verified, Ok(Ok(true))) {
                    sql = alias;
                }
            }
            self.upstream = sql.to_string();
            let mut url = reqwest::Url::parse(&self.tls.uri(&address, ""))?;
            url.set_host(sql.host_str())?;
            url.set_port(Some(status))
                .map_err(|_| anyhow::anyhow!("invalid source status port"))?;
            self.status = url.to_string();
            return Ok(());
        }
        anyhow::bail!("no live TiDB SQL/status topology for the selected source PD")
    }

    pub(crate) async fn source_pd(&self) -> Result<source::Pd> {
        Ok(self.bound_pd().await?.for_runtime())
    }
    /// Pin the source once for the lifetime of this configuration and all of
    /// its worker clones. Reopening a client must not select a foreign seed
    /// after the original member goes away.
    pub(crate) async fn connect_pd(&self) -> Result<source::Pd> {
        let (endpoint, pd) = self
            .pd_binding
            .get_or_try_init(|| async {
                let pd = source::Pd::connect_with(&self.pd, self.tls.clone()).await?;
                Ok::<_, anyhow::Error>((self.pd.clone(), pd))
            })
            .await?;
        ensure!(
            endpoint == &self.pd,
            "configured PD endpoints changed after source binding"
        );
        Ok(pd.clone())
    }
    pub(crate) async fn bound_pd(&self) -> Result<source::Pd> {
        if let Some(keyspace) = &self.keyspace {
            keyspace.validate()?;
        }
        let pd = self.connect_pd().await?;
        pd.with_gc_ttl(self.gc_ttl)
            .source_for_keyspace(self.keyspace.as_ref())
            .await?
            .with_gc_scope(self.authority.as_ref(), self.gc_revision)
    }
    pub fn from_env() -> Result<Self> {
        Self::from_env_with_sorter(crate::sorter::Spec::default())
    }

    pub(crate) fn from_env_with_sorter(defaults: crate::sorter::Spec) -> Result<Self> {
        let snapshot = crate::setting("SNAPSHOT", "1");
        ensure!(
            matches!(snapshot.as_str(), "0" | "1"),
            "SNAPSHOT must be 0 or 1"
        );
        let mut config = Self {
            authority: None,
            gc_revision: None,
            gc_ttl: source::gc_compat::TTL,
            pd_binding: Default::default(),
            keyspace: None,
            tls: Default::default(),
            kafka_capture_addr: String::new(),
            kafka_identity: None,
            upstream: crate::setting("UPSTREAM", "mysql://root@127.0.0.1:4000"),
            downstream: crate::setting("DOWNSTREAM", "mysql://root@127.0.0.1:4001"),
            pd: crate::setting("PD", "http://127.0.0.1:2379"),
            status: crate::setting("STATUS", "http://127.0.0.1:10080"),
            table: crate::setting("TABLE", "test.items"),
            snapshot: snapshot == "1",
            checkpoint_override: false,
            start_ts: std::env::var("START_TS")
                .ok()
                .map(|s| s.parse())
                .transpose()?,
            target_ts: crate::setting("TARGET_TS", "0").parse()?,
            error_stuck_duration: crate::retry::DEFAULT_LIMIT,
            force_replicate: crate::setting("FORCE_REPLICATE", "false").parse()?,
            output_raw_change_event: crate::setting("OUTPUT_RAW_CHANGE_EVENT", "false").parse()?,
            bdr_mode: false,
            collector_batch: None,
            syncpoint: None,
            txn_order_tables: None,
            pd_sink: false,
            storage_dataset: None,
            low_latency: false,
            ordered_transactions: false,
            sql_progress: None,
            span_sinks: false,
            balance_move_batch_size: 1024,
            coordinator_check_balance_interval: Duration::from_secs(15),
            coordinator_max_task_concurrency: 10,
            region_split: None,
            redo_table_scheduling: false,
            redo_spool_quota: None,
            redo_flush_interval: None,
            redo_collector_batch_count: None,
            isolation: None,
            allow_missing_targets: false,
            event_filter: serde_json::from_str(&crate::setting("EVENT_FILTER_JSON", "{}"))?,
            table_route: Default::default(),
            integrity: crate::integrity::Spec {
                integrity_check_level: crate::setting("INTEGRITY_CHECK_LEVEL", "none"),
                corruption_handle_level: crate::setting("CORRUPTION_HANDLE_LEVEL", "warn"),
            },
            batch_size: crate::setting("SNAPSHOT_BATCH_SIZE", "256").parse()?,
            sorter: crate::sorter::Spec {
                memory_quota_bytes: crate::setting(
                    "SORTER_MEMORY_QUOTA_BYTES",
                    &defaults.memory_quota_bytes.to_string(),
                )
                .parse()?,
                disk_quota_bytes: crate::setting(
                    "SORTER_DISK_QUOTA_BYTES",
                    &defaults.disk_quota_bytes.to_string(),
                )
                .parse()?,
            },
            sorter_dir: std::env::var_os("SORTER_DIR").map(Into::into),
            encryption: None,
            local_readers: Default::default(),
            node_store: None,
            mq: None,
        };
        if let Ok(uri) = std::env::var("SINK_URI") {
            if !uri.is_empty() {
                let routes = serde_json::from_str(
                    &std::env::var("MQ_ROUTES_JSON")
                        .unwrap_or_else(|_| crate::setting("KAFKA_ROUTES_JSON", "[]")),
                )?;
                match crate::sink_plugin::bind(&uri, routes, None)? {
                    crate::sink_plugin::Binding::Sql(downstream) => config.downstream = downstream,
                    crate::sink_plugin::Binding::External(spec) => config.mq = Some(spec),
                }
            }
        }
        config.validate()?;
        Ok(config)
    }
    pub fn validate(&self) -> Result<()> {
        ensure!(
            self.coordinator_max_task_concurrency > 0,
            "max-task-concurrency must be larger than 0"
        );
        if let Some(keyspace) = &self.keyspace {
            keyspace.validate()?;
        }
        ensure!(
            self.start_ts != Some(0),
            "START_TS must be greater than zero"
        );
        self.event_filter.compile()?;
        self.table_route.compile()?;
        crate::sql_sink::safe_mode(&self.downstream)?;
        crate::ddl_ts::enabled(&self.downstream)?;
        crate::sql_batch::Spec::parse(&self.downstream)?;
        crate::sql_transport::Spec::parse(&self.downstream)?;
        self.integrity.validate()?;
        source::collector_batch::Spec::redo(self.redo_collector_batch_count)?;
        if let Some(batch) = self.collector_batch {
            batch.validate()?;
        }
        self.sorter.validate()?;
        if let Some(mq) = &self.mq {
            mq.validate()?;
        }
        let (db, table) = self
            .table
            .split_once('.')
            .context("TABLE must be database.table")?;
        ensure!(
            !db.is_empty() && !table.is_empty() && !table.contains('.'),
            "TABLE must be database.table"
        );
        ensure!(
            (1..=10000).contains(&self.batch_size),
            "SNAPSHOT_BATCH_SIZE must be 1..10000"
        );
        Ok(())
    }
    pub fn check_baseline(&self, ts: u64) -> Result<()> {
        ensure!(
            self.target_ts == 0 || ts < self.target_ts,
            "target_ts must exceed the initial baseline"
        );
        Ok(())
    }
}

/// Cancellation is observed only between committed snapshot batches and CDC
/// operations. Dropping an in-flight MySQL DDL cannot prove that it stopped.
mod standalone;
pub(crate) use standalone::sink_identity;
pub(crate) use standalone::Standalone;

pub struct Control {
    pub(crate) standalone: Option<Box<Standalone>>,
    pub(crate) sql_floor: u64,
    pub(crate) default_balance: Option<source::default_balance::Gate>,
    pub(crate) tls: crate::tls::Transport,
    pub(crate) span_sinks: bool,
    pub(crate) region_split: Option<source::regions::Split>,
    pub(crate) target_validation_table: Option<i64>,
    pub(crate) isolation: Option<crate::table_route::Isolation>,
    pub(crate) allow_missing_targets: bool,
    pub(crate) recovery: crate::ddl_ts::Startup,
    pub(crate) syncpoint: crate::syncpoint::State,
    pub(crate) sql_control: Option<Arc<crate::sql_pool::Pool>>,
    pub(crate) ordered_client: Option<reqwest::Client>,
    pub(crate) next_txn_writer: u32,
    pub(crate) authority: Option<crate::presence::Authority>,
    pub(crate) downstream: String,
    pub upstream: String,
    pub(crate) source_status: String,
    pub(crate) source_binding: crate::source_endpoints::Binding,
    pub replicating_ts: u64,
    pub(crate) synced_ts: u64,
    pub(crate) sink_batch_bytes: u64,
    pub(crate) broker_sink: bool,
    pub safe_mode: bool,
    pub sql_writer: crate::sql_writer::Writer,
    pub(crate) sql_batch: crate::sql_batch::Spec,
    pub(crate) sql_transport: crate::sql_transport::State,
    pub(crate) sql_tidb: Option<bool>,
    pub table_replicating_ts: crate::compat::collections::BTreeMap<i64, u64>,
    pub output_raw_change_event: bool,
    pub(crate) bdr_mode: bool,
    pub(crate) collector_batch: Option<source::collector_batch::Spec>,
    pub event_filter: crate::event_filter::Engine,
    pub deferred_tables: std::collections::HashSet<String>,
    pub filtered_tables: std::collections::HashSet<String>,
    pub integrity: crate::integrity::Spec,
    pub checkpoint_override: bool,
    pub target_ts: u64,
    pub mq: Option<Arc<crate::mq::Sink>>,
    pub sorter: crate::sorter::Spec,
    pub sorter_dir: std::path::PathBuf,
    pub(crate) encryption: Option<Arc<crate::encryption::sorter::Manager>>,
    pub(crate) node_store: Option<Arc<crate::sorter::Node>>,
    pub stats: Arc<crate::sorter::Stats>,
    pub(crate) retry_remote: Option<crate::retry::Remote>,
    pub(crate) span_assignments: Option<Arc<crate::dispatcher::SpanAssignments>>,
    pub(crate) low_latency: bool,
    pub(crate) ordered_transactions: bool,
    pub(crate) sql_progress: Option<crate::server::SqlProgress>,
    pub(crate) source_collector: bool,
    pub(crate) collector_sql: bool,
    last_gc: std::time::Instant,
    last_catalog_ping: std::time::Instant,
    stop: watch::Receiver<bool>,
}
impl Control {
    pub fn new(upstream: String) -> (watch::Sender<bool>, Self) {
        let (tx, stop) = watch::channel(false);
        (
            tx,
            Self {
                default_balance: None,
                tls: Default::default(),
                span_sinks: false,
                region_split: None,
                target_validation_table: None,
                isolation: None,
                allow_missing_targets: false,
                recovery: Default::default(),
                syncpoint: Default::default(),
                sql_control: None,
                ordered_client: None,
                next_txn_writer: 0,
                authority: None,
                standalone: None,
                sql_floor: 0,
                downstream: String::new(),
                upstream,
                source_status: String::new(),
                source_binding: Default::default(),
                replicating_ts: 0,
                synced_ts: 0,
                sink_batch_bytes: 0,
                broker_sink: false,
                safe_mode: false,
                sql_writer: Default::default(),
                sql_batch: Default::default(),
                sql_transport: Default::default(),
                sql_tidb: None,
                table_replicating_ts: Default::default(),
                output_raw_change_event: false,
                bdr_mode: false,
                collector_batch: None,
                event_filter: Default::default(),
                deferred_tables: Default::default(),
                filtered_tables: Default::default(),
                integrity: crate::integrity::Spec::default(),
                checkpoint_override: false,
                target_ts: 0,
                stop,
                mq: None,
                sorter: crate::sorter::Spec::default(),
                sorter_dir: ".ticdc-rs-sorter".into(),
                encryption: None,
                node_store: None,
                stats: Arc::default(),
                retry_remote: None,
                span_assignments: None,
                low_latency: false,
                ordered_transactions: false,
                sql_progress: None,
                source_collector: true,
                collector_sql: true,
                last_gc: std::time::Instant::now(),
                last_catalog_ping: std::time::Instant::now(),
            },
        )
    }
    pub(crate) fn configure_redo_collector(&mut self, count: Option<u32>) -> Result<()> {
        self.collector_batch = source::collector_batch::Spec::redo(count)?;
        self.collector_sql = false;
        Ok(())
    }
    pub fn configure(&mut self, config: &Config) {
        self.ordered_client = None;
        self.broker_sink = matches!(
            config.mq.as_ref(),
            Some(crate::mq::Spec::Kafka(_) | crate::mq::Spec::Pulsar(_))
        );
        if self.source_binding.scope != config.keyspace || self.upstream != config.upstream {
            self.source_binding =
                crate::source_endpoints::Binding::configured(config.keyspace.clone());
        }
        self.upstream = config.upstream.clone();
        self.event_filter.bind_source(self.source_binding.clone());
        self.stats.retry.lock().unwrap().limit = config.error_stuck_duration;
        if let Some(start) = config.start_ts {
            let _ = self.stats.sink_checkpoint_ts.compare_exchange(
                0,
                start,
                std::sync::atomic::Ordering::Relaxed,
                std::sync::atomic::Ordering::Relaxed,
            );
        }
        self.span_sinks = crate::span_sink::enabled(config);
        self.region_split = config.region_split.clone();
        if self.downstream != config.downstream {
            self.sql_control = None;
            self.sql_tidb = None;
            self.sql_transport.reconnect();
        }
        self.syncpoint.configure(config.syncpoint);
        self.sql_batch =
            crate::sql_batch::Spec::parse(&config.downstream).expect("validated SQL batch options");
        self.sql_transport.configure(
            crate::sql_transport::Spec::parse(&config.downstream)
                .expect("validated SQL transport options"),
            &config.downstream,
        );
        self.safe_mode =
            crate::sql_sink::safe_mode(&config.downstream).expect("validated safe-mode");
        self.authority = config.authority.clone();
        self.tls = config.tls.clone();
        self.downstream = config.downstream.clone();
        self.target_ts = config.target_ts;
        self.checkpoint_override = config.checkpoint_override;
        if self.event_filter.spec != config.event_filter {
            self.event_filter = config
                .event_filter
                .compile()
                .expect("validated event filter");
        }
        self.event_filter.bind_source(self.source_binding.clone());
        self.event_filter.tls = config.tls.clone();
        self.isolation = config.isolation;
        self.allow_missing_targets = config.allow_missing_targets;
        self.output_raw_change_event = config.output_raw_change_event;
        self.bdr_mode = config.bdr_mode;
        self.collector_batch = config.collector_batch;
        self.low_latency = config.low_latency;
        self.ordered_transactions = config.ordered_transactions;
        self.sql_progress = config.sql_progress.clone();
        self.collector_sql = config.mq.is_none();
        self.source_status = config.status.clone();
        self.integrity = config.integrity.clone();
        self.sorter = config.sorter.clone();
        self.encryption = config.encryption.clone();
        self.node_store = config.node_store.clone();
        self.sorter_dir = config
            .sorter_dir
            .clone()
            .unwrap_or_else(|| ".ticdc-rs-sorter".into());
    }
    pub(crate) fn bind_source(&mut self, pd: &source::Pd) -> Result<()> {
        self.source_binding.bind(pd)?;
        self.event_filter.bind_source(self.source_binding.clone());
        Ok(())
    }
    pub(crate) async fn connect_upstream(&self) -> Result<MySqlConnection> {
        self.source_binding.connect(&self.tls, &self.upstream).await
    }
    pub(crate) fn native_sql(&self) -> bool {
        self.collector_sql && self.sql_progress.as_ref().is_some_and(|p| p.native())
    }

    pub(crate) async fn control_pool(&mut self) -> Result<Arc<crate::sql_pool::Pool>> {
        let pool = match &self.sql_control {
            Some(pool) => pool.clone(),
            None => {
                let pool = crate::sql_control::open(&self.downstream).await?;
                self.sql_control = Some(pool.clone());
                pool
            }
        };
        pool.native_sql.store(self.native_sql(), Ordering::Relaxed);
        Ok(pool)
    }
    pub fn catalog(&mut self, catalog: &crate::catalog::Catalog) -> Result<()> {
        self.filtered_tables = catalog
            .tables
            .iter()
            .filter(|m| m.filtered_data)
            .map(|m| Ok(m.table()?.qualified))
            .collect::<Result<_>>()?;
        self.deferred_tables = catalog
            .tables
            .iter()
            .filter(|m| m.deferred_validation)
            .map(|m| Ok(m.table()?.qualified))
            .collect::<Result<_>>()?;
        Ok(())
    }
    pub(crate) fn delivery_frontier(&self, resolved: u64) -> u64 {
        self.syncpoint.frontier(self.frontier(resolved))
    }
    pub fn frontier(&self, resolved: u64) -> u64 {
        if self.target_ts == 0 {
            resolved
        } else {
            resolved.min(self.target_ts)
        }
    }
    /// Call only after the sink and durable checkpoint acknowledge this TSO.
    pub fn check_finished(&self, checkpoint: u64) -> Result<()> {
        if self.target_ts != 0 && checkpoint >= self.target_ts {
            return Err(Finished.into());
        }
        Ok(())
    }
    // Keep the replay interval alive even when Coordinator publication stalls.
    async fn protect(&self, pd: &mut source::Pd, feed: &str, checkpoint: u64) -> Result<()> {
        let point = match (&self.sql_progress, &self.authority) {
            (Some(progress), Some(authority)) if self.sql_floor != 0 => {
                let saved = Box::pin(progress.load(authority, feed)).await?;
                saved.max(self.sql_floor).min(checkpoint)
            }
            _ => checkpoint,
        };
        let point = self
            .standalone
            .as_ref()
            .map_or(point, |state| point.min(state.saved.max(self.sql_floor)));
        pd.protect(feed, point).await
    }

    /// The catalog socket owns the root lock even while all writes run on
    /// dispatcher sockets. Only a live maintainer should keep it open.
    pub(crate) async fn maintain_catalog(
        &mut self,
        pd: &mut source::Pd,
        feed: &str,
        checkpoint: u64,
        down: &mut MySqlConnection,
    ) -> Result<()> {
        self.maintain(pd, feed, checkpoint).await?;
        if self.native_sql()
            && self.last_catalog_ping.elapsed() >= crate::catalog::native::LOCK_IDLE_LIMIT / 3
        {
            down.ping().await?;
            self.last_catalog_ping = std::time::Instant::now();
        }
        Ok(())
    }

    pub async fn maintain(
        &mut self,
        pd: &mut source::Pd,
        feed: &str,
        checkpoint: u64,
    ) -> Result<()> {
        if self.authority.is_some() {
            crate::server::write_lease::wait(&mut self.stop).await?;
        }
        // Parallel children already own complete source commits. Only the
        // coordinator can renew GC from the current contiguous root; a child
        // may still hold a launch-time checkpoint that GC has since passed.
        if !self.sql_writer.child && self.last_gc.elapsed() >= Duration::from_secs(10) {
            self.protect(pd, feed, checkpoint).await?;
            self.last_gc = std::time::Instant::now();
        }
        Ok(())
    }
    /// A root worker reports only a durably committed sink checkpoint.
    pub(crate) fn publish_checkpoint(&self, checkpoint: u64) {
        let previous = self
            .stats
            .sink_checkpoint_ts
            .fetch_max(checkpoint, std::sync::atomic::Ordering::Relaxed);
        if checkpoint > previous {
            self.stats.retry.lock().unwrap().progress(checkpoint);
            *self.stats.warning.lock().unwrap() = serde_json::Value::Null;
            self.stats.retry_progress.notify_waiters();
        }
    }
    pub(crate) async fn retry_delay(&self, error: anyhow::Error) -> Result<crate::retry::Attempt> {
        if crate::retry::terminal(&error) || error.is::<Stopped>() || error.is::<Finished>() {
            return Err(error);
        }
        if error.is::<source::remote::Reconfigure>() {
            // A validated ownership change retires this subscription set. It
            // neither spends nor resets the budget for real source/sink errors.
            log::info!("rebuild event-service subscriptions: {error:#}");
            return Ok(crate::retry::Attempt {
                checkpoint: self.stats.sink_checkpoint_ts.load(Ordering::Relaxed),
                until: tokio::time::Instant::now(),
            });
        }
        self.stats.retry_warning(&error);
        self.stats.retries.fetch_add(1, Ordering::Relaxed);
        let checkpoint = self
            .stats
            .sink_checkpoint_ts
            .load(std::sync::atomic::Ordering::Relaxed);
        let delay = if let Some(remote) = &self.retry_remote {
            let request = remote.request(checkpoint, &error);
            loop {
                // The same sequence survives a lost reply. A pause must also
                // interrupt an RPC waiting for the coordinator's manager lock.
                let response = tokio::select! {
                    _ = Self::wait_stop(self.stop.clone()) => return Err(Stopped.into()),
                    response = remote.send(&request) => response,
                };
                match response {
                    Ok(reply) => break reply.delay,
                    Err(failure) => {
                        if let Some(authority) = &self.authority {
                            authority.check().await?;
                        }
                        log::warn!("coordinator retry decision: {failure:#}");
                        tokio::select! {
                            _ = Self::wait_stop(self.stop.clone()) => return Err(Stopped.into()),
                            _ = tokio::time::sleep(Duration::from_secs(1)) => {}
                        }
                    }
                }
            }
        } else {
            let mut retry = self.stats.retry.lock().unwrap();
            retry.progress(checkpoint);
            let delay = retry.next(std::time::Instant::now(), rand::random());
            if delay.is_none() && retry.failure.is_none() {
                retry.failure = Some(crate::retry::Failure {
                    code: crate::retry::code(&error).into(),
                    message: format!("{error:#}"),
                });
            }
            delay
        };
        match delay {
            Some(delay) => {
                log::warn!(
                    "changefeed retry backoff delay_ms={} error={error:#}",
                    delay.as_millis()
                );
                Ok(crate::retry::Attempt {
                    checkpoint,
                    until: tokio::time::Instant::now() + delay,
                })
            }
            None => Err(crate::retry::Exhausted::new(&error).into()),
        }
    }
    pub(crate) async fn retry_wait(
        &mut self,
        attempt: crate::retry::Attempt,
        pd: &mut source::Pd,
        feed: &str,
        checkpoint: u64,
    ) -> Result<bool> {
        // Keep the renewal RPC state out of each engine's inline future.
        Box::pin(async {
            let until = attempt.until;
            let stats = self.stats.clone();
            let mut renewal = tokio::time::interval(Duration::from_secs(10));
            loop {
                let progress = stats.retry_progress.notified();
                tokio::pin!(progress);
                progress.as_mut().enable();
                if stats
                    .sink_checkpoint_ts
                    .load(std::sync::atomic::Ordering::Relaxed)
                    > attempt.checkpoint
                {
                    return Ok(true);
                }
                tokio::select! { biased;
                    _ = self.cancelled() => return Ok(false),
                    _ = tokio::time::sleep_until(until) => return Ok(true),
                    _ = &mut progress => continue,
                    _ = renewal.tick() => {}
                }
                let renew = async {
                    if let Some(authority) = &self.authority {
                        authority.check().await?;
                    }
                    // A failed first metadata read has no known checkpoint.
                    // Keep the protection installed by open(); zero is not a TSO.
                    if checkpoint == 0 {
                        return Ok(());
                    }
                    match tokio::time::timeout(
                        Duration::from_secs(3),
                        self.protect(pd, feed, checkpoint),
                    )
                    .await
                    {
                        Ok(Err(error))
                            if error.is::<crate::catalog::SnapshotLostByGc>()
                                || error.is::<source::BeforeGc>() =>
                        {
                            return Err(error)
                        }
                        Ok(Ok(())) => {}
                        error => {
                            log::warn!("retry GC renewal at checkpoint={checkpoint}: {error:?}")
                        }
                    }
                    Ok(())
                };
                let stop = self.stop.clone();
                let progress = stats.retry_progress.notified();
                tokio::pin!(progress);
                progress.as_mut().enable();
                if stats
                    .sink_checkpoint_ts
                    .load(std::sync::atomic::Ordering::Relaxed)
                    > attempt.checkpoint
                {
                    return Ok(true);
                }
                tokio::select! { biased;
                    _ = Self::wait_stop(stop) => return Ok(false),
                    _ = tokio::time::sleep_until(until) => return Ok(true),
                    _ = &mut progress => continue,
                    result = renew => result?,
                }
            }
        })
        .await
    }
    async fn wait_stop(mut stop: watch::Receiver<bool>) {
        if *stop.borrow() || stop.has_changed().is_err() {
            return;
        }
        let _ = stop.changed().await;
    }
    pub(crate) async fn recover_progress(
        &self,
        down: &mut MySqlConnection,
        feed: &str,
        checkpoint: u64,
    ) -> Result<()> {
        let last = crate::synced_status::last(down, feed).await?;
        self.stats
            .last_synced_ts
            .fetch_max(last, std::sync::atomic::Ordering::Relaxed);
        self.publish_checkpoint(checkpoint);
        Ok(())
    }
    pub(crate) fn stop_receiver(&self) -> watch::Receiver<bool> {
        self.stop.clone()
    }
    pub(crate) fn fork(&self, config: &Config, memory: u64) -> Self {
        let (_, mut child) = Self::new(config.upstream.clone());
        child.stop = self.stop.clone();
        child.default_balance = self.default_balance.clone();
        child.configure(config);
        if let Some(pool) = self.sql_transport.pool() {
            child.sql_transport.attach_pool(pool);
        }
        child.recovery = self.recovery.clone();
        child.replicating_ts = self.replicating_ts;
        child.table_replicating_ts = self.table_replicating_ts.clone();
        child.deferred_tables = self.deferred_tables.clone();
        child.filtered_tables = self.filtered_tables.clone();
        child.isolation = self.isolation;
        child.allow_missing_targets = self.allow_missing_targets;
        child.sql_writer.windows = self.sql_writer.windows.clone();
        child.sql_writer.max_tries = self.sql_writer.max_tries;
        child.sql_control = self.sql_control.clone();
        child.sorter.memory_quota_bytes = memory;
        child.stats = self.stats.clone();
        child
    }
    /// A sink injection blocks acknowledgement, not source GC renewal. The
    /// caller supplies the durable checkpoint, including T-1 for a DDL intent.
    pub(crate) async fn mysql_delay(
        &mut self,
        name: &str,
        pd: &mut source::Pd,
        feed: &str,
        checkpoint: u64,
    ) -> Result<()> {
        let stop = self.stop_receiver();
        let delay = crate::failpoints::mysql_delay(name, &stop);
        tokio::pin!(delay);
        let mut tick = tokio::time::interval(Duration::from_secs(1));
        loop {
            tokio::select! {biased;
                result = &mut delay => return result,
                _ = tick.tick() => {
                    if let Some(authority) = &self.authority {
                        authority.check().await?;
                    }
                    self.maintain(pd, feed, checkpoint).await?;
                }
            }
        }
    }
    pub fn stopped(&self) -> bool {
        *self.stop.borrow() || self.stop.has_changed().is_err()
    }
    pub async fn cancelled(&mut self) {
        while !self.stopped() {
            if self.stop.changed().await.is_err() {
                return;
            }
        }
    }
}

#[derive(Debug)]
pub struct Stopped;
impl std::fmt::Display for Stopped {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("worker stopped at a rollback boundary")
    }
}
impl std::error::Error for Stopped {}

#[derive(Debug)]
pub struct Finished;
impl std::fmt::Display for Finished {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("changefeed reached target_ts")
    }
}
impl std::error::Error for Finished {}

pub struct Worker {
    standalone: Option<Box<Standalone>>,
    config: Config,
    pd: source::Pd,
    jobs: Table,
    down: MySqlConnection,
    feed: String,
    cluster_id: u64,
    mq: Option<Arc<crate::mq::Sink>>,
}

pub async fn source_schema(
    up: &mut MySqlConnection,
    http: &reqwest::Client,
    url: &str,
    db: &str,
    name: &str,
    force_replicate: bool,
) -> Result<Table> {
    match source_schema_value(up, http, url, db, name).await? {
        Some(info) => Table::from_value_mode(&info, db, name, force_replicate),
        None => Ok(Table::absent_mode(db, name, force_replicate)),
    }
}

pub(crate) async fn source_schema_value(
    up: &mut MySqlConnection,
    http: &reqwest::Client,
    url: &str,
    db: &str,
    name: &str,
) -> Result<Option<serde_json::Value>> {
    let _timer = crate::ticdc_metrics::operations::schema_query("upstream_status");
    let id: Option<i64> = sqlx::query_scalar(
        "SELECT TIDB_TABLE_ID FROM information_schema.tables WHERE table_schema=? AND table_name=?",
    )
    .bind(db)
    .bind(name)
    .fetch_optional(up)
    .await?;
    if let Some(id) = id {
        let info: serde_json::Value = http
            .get(url)
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?;
        ensure!(
            Some(id) == info["id"].as_i64(),
            "STATUS and UPSTREAM refer to different tables"
        );
        Ok(Some(info))
    } else {
        Ok(None)
    }
}

impl Worker {
    /// Prepare a durable baseline without copying any user rows. A paused feed
    /// gets its original snapshot TSO at creation, rather than at first resume.
    pub async fn open(config: Config, managed_id: Option<&str>) -> Result<Self> {
        ensure!(
            !crate::blackhole::enabled(&config),
            "blackhole uses native managed changefeeds"
        );
        config.validate()?;
        crate::sink_plugin::require_for_config(&config)?;
        let downstream = &config.downstream;
        let status = &config.status;
        let table_name = &config.table;
        let (db, name) = table_name.split_once('.').unwrap();
        let http = config.tls.http().timeout(Duration::from_secs(5)).build()?;
        let mut schema_url = reqwest::Url::parse(status)?;
        schema_url
            .path_segments_mut()
            .map_err(|_| anyhow::anyhow!("invalid STATUS URL"))?
            .clear()
            .extend(["schema", db, name]);
        let target_url = schema_url.to_string();
        let mut pd = config.source_pd().await?;
        config.check_source_status(&pd).await?;
        let cluster_id = pd.cluster_id;
        let feed = managed_id
            .map(str::to_string)
            .unwrap_or_else(|| format!("{}:{}", pd.cluster_id, table_name));
        if managed_id.is_some() {
            ensure!(
                feed.starts_with(&format!("{cluster_id}:managed:")),
                "managed feed belongs to a different source cluster"
            );
        }
        schema_url
            .path_segments_mut()
            .unwrap()
            .clear()
            .extend(["schema", "mysql", "tidb_ddl_job"]);
        let jobs = Table::load(&http, schema_url.as_str(), "mysql", "tidb_ddl_job").await?;
        let mut up = config
            .connect_upstream(&pd)
            .await
            .context("connect upstream SQL")?;
        // Verify SQL and PD cluster identity without reading the latest table schema.
        let source_pd: String = sqlx::query_scalar(
            "SELECT INSTANCE FROM information_schema.cluster_info WHERE TYPE='pd' LIMIT 1",
        )
        .fetch_one(&mut up)
        .await?;
        let source_pd =
            source::Pd::connect_with(&config.tls.uri(&source_pd, ""), config.tls.clone()).await?;
        ensure!(
            source_pd.cluster_id == pd.cluster_id,
            "PD and UPSTREAM refer to different clusters"
        );

        let mut down = crate::sink_plugin::connect_downstream(&config)
            .await
            .context("connect downstream SQL")?;
        crate::configure_session(&mut down).await?;
        crate::sql_session::claim(
            &mut down,
            config.authority.as_ref(),
            &feed,
            config.sql_source(cluster_id),
        )
        .await?;
        if config.authority.is_none() {
            standalone::claim(&mut down, &feed).await?;
        }
        cancel_stale_ddl(&mut down, &feed, config.authority.as_ref()).await?;
        metadata(&mut down).await?;
        crate::mq::bind(&mut down, &feed, config.mq.as_ref()).await?;
        let mq = if let Some(spec) = &config.mq {
            Some(
                crate::mq::Sink::connect(
                    spec.for_capture(&config.kafka_capture_addr, config.kafka_identity.as_ref())?,
                    downstream,
                    &feed,
                    config.authority.as_ref(),
                )
                .await?,
            )
        } else {
            None
        };
        let exists: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM tidb_cdc.checkpoints WHERE feed=?")
                .bind(&feed)
                .fetch_one(&mut down)
                .await?;
        if exists == 0 && managed_id.is_none() {
            // Preserve checkpoints made by the first, fixed-schema implementation.
            let feeds: Vec<String> =
                sqlx::query_scalar("SELECT CAST(feed AS CHAR) FROM tidb_cdc.checkpoints")
                    .fetch_all(&mut down)
                    .await?;
            let prefix = format!("{cluster_id}:");
            let suffix = format!(":{table_name}");
            let legacy: Vec<_> = feeds
                .iter()
                .filter(|f| {
                    f.strip_prefix(&prefix)
                        .and_then(|s| s.strip_suffix(&suffix))
                        .is_some_and(|id| id.parse::<i64>().is_ok())
                })
                .collect();
            ensure!(
                legacy.len() <= 1,
                "multiple legacy feeds exist for this logical table"
            );
            if let Some(legacy) = legacy.first() {
                ensure!(
                    config.mq.is_none(),
                    "legacy SQL feed cannot switch to Kafka without a new baseline"
                );
                sqlx::query("UPDATE tidb_cdc.checkpoints SET feed=? WHERE feed=?")
                    .bind(&feed)
                    .bind(legacy.as_str())
                    .execute(&mut down)
                    .await?;
            }
        }
        let saved: Option<String> =
            sqlx::query_scalar("SELECT schema_json FROM tidb_cdc.checkpoints WHERE feed=?")
                .bind(&feed)
                .fetch_optional(&mut down)
                .await?;
        if let Some(schema) = &saved {
            ensure!(
                Table::from_value(&serde_json::from_str(schema)?, db, name)?.force_replicate
                    == config.force_replicate,
                "force-replicate is immutable for an existing baseline"
            );
        }
        if saved.is_none() {
            let (start, table) = if let Some(ts) = config.start_ts {
                let spec = crate::filter::Spec {
                    rules: vec![config.table.clone()],
                    case_sensitive: false,
                };
                let tables = crate::catalog::historical(&config, &spec, &mut pd, &feed).await?;
                ensure!(tables.len() <= 1, "historical table name is ambiguous");
                let table = match tables.first() {
                    Some(value) => Table::from_value(value, "", "")?,
                    None => Table::absent_mode(db, name, config.force_replicate),
                };
                (ts, table)
            } else {
                // Only a new feed reads the current source schema. Recovery must work
                // even when a later source DDL is in progress or already dropped it.
                let table = source_schema(
                    &mut up,
                    &http,
                    &target_url,
                    db,
                    name,
                    config.force_replicate,
                )
                .await?;
                sqlx::query("START TRANSACTION WITH CONSISTENT SNAPSHOT")
                    .execute(&mut up)
                    .await?;
                let start: String = sqlx::query_scalar("SELECT @@tidb_current_ts")
                    .fetch_one(&mut up)
                    .await?;
                let start: u64 = start.parse()?;
                ensure!(start > 0, "upstream returned a zero TSO");
                let after = source_schema(
                    &mut up,
                    &http,
                    &target_url,
                    db,
                    name,
                    config.force_replicate,
                )
                .await?;
                ensure!(
                    after.fingerprint == table.fingerprint,
                    "schema changed during initial snapshot setup; retry with quiescent DDL"
                );
                sqlx::query("ROLLBACK").execute(&mut up).await?;
                (start, table)
            };
            config.check_baseline(start)?;
            let copy = config.snapshot && table.present();
            if !copy
                && mq.is_none()
                && !config.checkpoint_override
                && !config.event_filter.compile()?.can_ignore_ddl(&table)
            {
                ddl::validate(&mut down, &table).await?;
            }
            crate::ddl_ts::initialize(&mut down, &config, &feed).await?;
            let mut tx = down.begin().await?;
            let inserted = sqlx::query("INSERT IGNORE INTO tidb_cdc.checkpoints VALUES (?,?,?)")
                .bind(&feed)
                .bind(start)
                .bind(&table.fingerprint)
                .execute(&mut *tx)
                .await?;
            if inserted.rows_affected() != 0 {
                sqlx::query("INSERT INTO tidb_cdc.snapshots (feed,ts,done) VALUES (?,?,?)")
                    .bind(&feed)
                    .bind(start)
                    .bind(!copy)
                    .execute(&mut *tx)
                    .await?;
            }
            tx.commit().await?;
        }
        if mq.is_none() {
            track_table(&mut down, &feed, db, name).await?;
        }
        if let Some(mq) = &mq {
            let schema: String =
                sqlx::query_scalar("SELECT schema_json FROM tidb_cdc.checkpoints WHERE feed=?")
                    .bind(&feed)
                    .fetch_one(&mut down)
                    .await?;
            mq.register(&Table::from_value(
                &serde_json::from_str(&schema)?,
                db,
                name,
            )?)
            .await?;
        }
        drop(up);
        let sql = sqlx::query_scalar("SELECT ts FROM tidb_cdc.checkpoints WHERE feed=?")
            .bind(&feed)
            .fetch_one(&mut down)
            .await?;
        let standalone = if config.authority.is_none() {
            Some(Box::new(Standalone::open(&mut down, &pd, &feed).await?))
        } else {
            None
        };
        let checkpoint = config.recovery_checkpoint(&feed, sql).await?;
        pd.protect(
            &feed,
            standalone
                .as_ref()
                .map_or(checkpoint, |state| state.saved.max(checkpoint)),
        )
        .await?;
        sqlx::query("INSERT IGNORE INTO tidb_cdc.schema_history SELECT feed,ts,schema_json FROM tidb_cdc.checkpoints c WHERE feed=? AND NOT EXISTS (SELECT 1 FROM tidb_cdc.schema_history h WHERE h.feed=c.feed)")
        .bind(&feed).execute(&mut down).await?;

        Ok(Self {
            config,
            pd,
            jobs,
            down,
            feed,
            cluster_id,
            mq,
            standalone,
        })
    }
    pub async fn run(self, mut control: Control) -> Result<()> {
        let Self {
            config,
            mut pd,
            jobs,
            mut down,
            feed,
            cluster_id,
            mq,
            standalone,
        } = self;
        control.configure(&config);
        control.bind_source(&pd)?;
        control.mq = mq;
        control.standalone = standalone;
        let (db, name) = config.table.split_once('.').unwrap();
        let table_name = &config.table;
        let downstream = &config.downstream;
        let snapshot_batch = config.batch_size;
        let mut reconnect = false;
        loop {
            if control.stopped() {
                return Ok(());
            }
            let result = async {
                if reconnect {
                    down = crate::sql_sink::connect(downstream).await?;
                    crate::configure_session(&mut down).await?;
                    crate::sql_session::claim(
                        &mut down,
                        config.authority.as_ref(),
                        &feed,
                        config.sql_source(cluster_id),
                    )
                    .await?;
                    let connected = config.source_pd().await?;
                    crate::retry::same_cluster(cluster_id, connected.cluster_id)?;
                    pd = connected;
                    if control.standalone.is_some() {
                        standalone::claim(&mut down, &feed).await?;
                        control.standalone =
                            Some(Box::new(Standalone::open(&mut down, &pd, &feed).await?));
                    }
                    reconnect = false;
                }
                let row =
                    sqlx::query("SELECT ts,schema_json FROM tidb_cdc.checkpoints WHERE feed=?")
                        .bind(&feed)
                        .fetch_one(&mut down)
                        .await?;
                let sql = row.try_get("ts")?;
                let checkpoint = config.recovery_checkpoint(&feed, sql).await?;
                let checkpoint = control
                    .standalone
                    .as_ref()
                    .map_or(checkpoint, |state| state.saved.max(checkpoint));
                control.sql_floor = checkpoint;
                control
                    .recover_progress(&mut down, &feed, checkpoint)
                    .await?;
                let saved: String = row.try_get("schema_json")?;
                let mut table = Table::from_value(&serde_json::from_str(&saved)?, db, name)?;
                if table.deferred_validation {
                    control.deferred_tables.insert(table.qualified.clone());
                }
                pd.protect(&feed, checkpoint).await?;
                let spec = crate::filter::Spec {
                    rules: vec![config.table.clone()],
                    case_sensitive: false,
                };
                control.recovery = crate::ddl_ts::Startup::load(
                    &config,
                    &spec,
                    &feed,
                    &mut pd,
                    &[table.clone()],
                    checkpoint,
                    &mut control,
                )
                .await?;
                snapshot::run(
                    &mut pd,
                    &mut control,
                    &mut down,
                    &table,
                    &feed,
                    checkpoint,
                    snapshot_batch,
                )
                .await?;
                if control.stopped() {
                    return Ok(());
                }
                if let Some(mq) = &control.mq {
                    let names = crate::mq::checkpoint::names(&[&table]);
                    mq.resolved(checkpoint, &names).await?;
                }
                control.check_finished(checkpoint)?;
                log::info!("subscribe table={table_name} checkpoint={checkpoint}");
                source::replicate(
                    &mut pd,
                    &mut table,
                    &jobs,
                    &feed,
                    checkpoint,
                    &mut down,
                    &mut control,
                )
                .await
            }
            .await;
            if control.stopped() || result.as_ref().is_err_and(|error| error.is::<Stopped>()) {
                if let Some(state) = control.standalone.as_mut() {
                    state
                        .persist(
                            control.stats.sink_checkpoint_ts.load(Ordering::Relaxed),
                            true,
                        )
                        .await?;
                }
                return Ok(());
            }
            match result {
                Ok(()) => continue,
                Err(e) if e.is::<Finished>() => return Err(e),
                Err(e) if crate::retry::terminal(&e) => return Err(e),
                Err(e) => {
                    log::warn!("retry from durable checkpoint: {e:#}");
                    // Reconnect even after an ambiguous COMMIT result, then reread
                    // the durable checkpoint rather than trusting local state.
                    control.replicating_ts = 0;
                    control.table_replicating_ts.clear();
                    let delay = control.retry_delay(e).await?;
                    let checkpoint = control
                        .stats
                        .sink_checkpoint_ts
                        .load(std::sync::atomic::Ordering::Relaxed);
                    if !control
                        .retry_wait(delay, &mut pd, &feed, checkpoint)
                        .await?
                    {
                        return Ok(());
                    }
                    reconnect = true;
                }
            }
        }
    }
}

/// Retain each feed's table names, including old names after RENAME. Native
/// changefeeds can share a target table; leases and SQL roles fence each feed.
pub async fn track_table(
    down: &mut MySqlConnection,
    feed: &str,
    db: &str,
    name: &str,
) -> Result<()> {
    if !feed.contains(":managed:") {
        return Ok(());
    }
    let name = format!("{db}.{name}").to_lowercase();
    sqlx::query("INSERT IGNORE INTO tidb_cdc.table_members VALUES (?,?)")
        .bind(&name)
        .bind(feed)
        .execute(down)
        .await?;
    Ok(())
}

/// Import exclusive registrations once. The marker and copied memberships
/// commit together, so reconnecting workers cannot resurrect a removed feed
/// by repeatedly importing its old registry snapshot.
async fn migrate_table_members(down: &mut MySqlConnection) -> Result<()> {
    let version: Option<u32> = sqlx::query_scalar(
        "SELECT version FROM tidb_cdc.metadata_versions WHERE name='table_members'",
    )
    .fetch_optional(&mut *down)
    .await?;
    if version == Some(1) {
        return Ok(());
    }
    let mut tx = crate::sql_sink::begin_metadata(down).await?;
    // Lock duplicate marker rows exclusively before reading the version. Shared
    // duplicate-insert locks can deadlock when several initializers upgrade them.
    sqlx::query("INSERT INTO tidb_cdc.metadata_versions VALUES ('table_members',0) ON DUPLICATE KEY UPDATE version=version")
        .execute(&mut *tx)
        .await?;
    let version: u32 = sqlx::query_scalar(
        "SELECT version FROM tidb_cdc.metadata_versions WHERE name='table_members' FOR UPDATE",
    )
    .fetch_one(&mut *tx)
    .await?;
    ensure!(
        version <= 1,
        "unsupported SQL table membership metadata version"
    );
    if version == 0 {
        sqlx::query("INSERT IGNORE INTO tidb_cdc.table_members SELECT table_name,feed FROM tidb_cdc.table_owners")
            .execute(&mut *tx).await?;
        sqlx::query("UPDATE tidb_cdc.metadata_versions SET version=1 WHERE name='table_members'")
            .execute(&mut *tx)
            .await?;
    }
    tx.commit().await?;
    Ok(())
}

pub async fn metadata(down: &mut MySqlConnection) -> Result<()> {
    crate::sql_metadata::ensure(down, &[
        ("synced_status",crate::synced_status::DDL),
        ("checkpoints","CREATE TABLE IF NOT EXISTS tidb_cdc.checkpoints (feed VARBINARY(512) PRIMARY KEY, ts BIGINT UNSIGNED NOT NULL, schema_json LONGTEXT NOT NULL) ENGINE=InnoDB"),
        ("pending_syncpoints","CREATE TABLE IF NOT EXISTS tidb_cdc.pending_syncpoints (feed VARBINARY(512) PRIMARY KEY, ts BIGINT UNSIGNED NOT NULL, finished BOOLEAN NOT NULL, sink_started BOOLEAN NOT NULL DEFAULT FALSE) ENGINE=InnoDB"),
        ("span_checkpoints","CREATE TABLE IF NOT EXISTS tidb_cdc.span_checkpoints (feed VARBINARY(512),span VARBINARY(64),table_id BIGINT NOT NULL,start_key BLOB NOT NULL,end_key BLOB NOT NULL,ts BIGINT UNSIGNED NOT NULL,schema_hash BINARY(32) NOT NULL,PRIMARY KEY(feed,span)) ENGINE=InnoDB"),
        ("redo_range_progress","CREATE TABLE IF NOT EXISTS tidb_cdc.redo_range_progress (feed VARBINARY(512),span VARBINARY(64),table_id BIGINT NOT NULL,start_key BLOB NOT NULL,end_key BLOB NOT NULL,ts BIGINT UNSIGNED NOT NULL,deleted_ts BIGINT UNSIGNED NOT NULL,PRIMARY KEY(feed,span)) ENGINE=InnoDB"),
        ("redo_range_roots","CREATE TABLE IF NOT EXISTS tidb_cdc.redo_range_roots (id VARBINARY(128) PRIMARY KEY, token VARCHAR(36) NOT NULL) ENGINE=InnoDB"),
        ("sink_bindings","CREATE TABLE IF NOT EXISTS tidb_cdc.sink_bindings (feed VARBINARY(512) PRIMARY KEY, config_json LONGTEXT NOT NULL) ENGINE=InnoDB"),
        ("kafka_feeds","CREATE TABLE IF NOT EXISTS tidb_cdc.kafka_feeds (feed VARBINARY(512) PRIMARY KEY, cluster_id VARCHAR(128) NOT NULL) ENGINE=InnoDB"),
        ("kafka_topics","CREATE TABLE IF NOT EXISTS tidb_cdc.kafka_topics (cluster_id VARBINARY(128), topic VARBINARY(249), feed VARBINARY(512) NOT NULL, partitions INT NOT NULL, PRIMARY KEY(cluster_id,topic)) ENGINE=InnoDB"),
        ("pulsar_topics","CREATE TABLE IF NOT EXISTS tidb_cdc.pulsar_topics (broker VARBINARY(64),topic VARBINARY(1024),feed VARBINARY(512) NOT NULL,partitions INT NOT NULL,PRIMARY KEY(broker,topic)) ENGINE=InnoDB"),
        (crate::mq::topic_group::TABLE,crate::mq::topic_group::DDL),
        ("storage_feeds","CREATE TABLE IF NOT EXISTS tidb_cdc.storage_feeds (feed VARBINARY(512) PRIMARY KEY,dataset VARBINARY(32) NOT NULL) ENGINE=InnoDB"),
        ("storage_schemas","CREATE TABLE IF NOT EXISTS tidb_cdc.storage_schemas (feed VARBINARY(512),fingerprint VARBINARY(64),version BIGINT UNSIGNED NOT NULL,PRIMARY KEY(feed,fingerprint)) ENGINE=InnoDB"),
        ("ddl_witnesses","CREATE TABLE IF NOT EXISTS tidb_cdc.ddl_witnesses (feed VARBINARY(512) PRIMARY KEY, old_name VARCHAR(64) NOT NULL, new_name VARCHAR(64) NOT NULL) ENGINE=InnoDB"),
        ("table_owners","CREATE TABLE IF NOT EXISTS tidb_cdc.table_owners (table_name VARBINARY(1024) PRIMARY KEY, feed VARBINARY(512) NOT NULL) ENGINE=InnoDB"),
        ("table_members","CREATE TABLE IF NOT EXISTS tidb_cdc.table_members (table_name VARBINARY(1024), feed VARBINARY(512), PRIMARY KEY(table_name,feed)) ENGINE=InnoDB"),
        ("metadata_versions","CREATE TABLE IF NOT EXISTS tidb_cdc.metadata_versions (name VARBINARY(64) PRIMARY KEY, version INT UNSIGNED NOT NULL) ENGINE=InnoDB"),
        ("span_blocks","CREATE TABLE IF NOT EXISTS tidb_cdc.span_blocks (feed VARBINARY(512),span VARBINARY(64),ts BIGINT UNSIGNED NOT NULL,PRIMARY KEY(feed,span)) ENGINE=InnoDB"),
        ("pending_ddl","CREATE TABLE IF NOT EXISTS tidb_cdc.pending_ddl (feed VARBINARY(512) PRIMARY KEY, ts BIGINT UNSIGNED NOT NULL, job_json LONGTEXT NOT NULL) ENGINE=InnoDB"),
        ("dml_commits","CREATE TABLE IF NOT EXISTS tidb_cdc.dml_commits (feed VARBINARY(512), ts BIGINT UNSIGNED, schema_hash BINARY(32) NOT NULL, done BOOLEAN NOT NULL, PRIMARY KEY(feed,ts)) ENGINE=InnoDB"),
        ("ddl_jobs","CREATE TABLE IF NOT EXISTS tidb_cdc.ddl_jobs (feed VARBINARY(512), ts BIGINT UNSIGNED, query_hash BINARY(32), query_text LONGTEXT NOT NULL, db_name VARCHAR(64) NOT NULL, table_name VARCHAR(64) NOT NULL, job_floor BIGINT UNSIGNED NOT NULL, job_id BIGINT UNSIGNED, session_id BIGINT UNSIGNED NOT NULL, index_names LONGTEXT NOT NULL, submitted BOOLEAN NOT NULL DEFAULT FALSE, done BOOLEAN NOT NULL DEFAULT FALSE, target_table_id BIGINT UNSIGNED NULL, PRIMARY KEY(feed,ts,query_hash)) ENGINE=InnoDB"),
        ("ddl_adoptions","CREATE TABLE IF NOT EXISTS tidb_cdc.ddl_adoptions (feed VARBINARY(512), ts BIGINT UNSIGNED NOT NULL, query_hash BINARY(32) NOT NULL, query_text LONGTEXT NOT NULL, db_name VARCHAR(64) NOT NULL, table_name VARCHAR(64) NOT NULL, job_id BIGINT UNSIGNED NOT NULL, index_names LONGTEXT NOT NULL, proof_json LONGTEXT NOT NULL, done BOOLEAN NOT NULL DEFAULT FALSE, PRIMARY KEY(feed,job_id)) ENGINE=InnoDB"),
        ("exchange_intents","CREATE TABLE IF NOT EXISTS tidb_cdc.exchange_intents (feed VARBINARY(512) PRIMARY KEY, ts BIGINT UNSIGNED NOT NULL, identity_json LONGTEXT NOT NULL) ENGINE=InnoDB"),
        ("resume_markers","CREATE TABLE IF NOT EXISTS tidb_cdc.resume_markers (feed VARBINARY(512) PRIMARY KEY, token VARBINARY(64) NOT NULL) ENGINE=InnoDB"),
        ("schema_history","CREATE TABLE IF NOT EXISTS tidb_cdc.schema_history (feed VARBINARY(512), ts BIGINT UNSIGNED, schema_json LONGTEXT NOT NULL, PRIMARY KEY(feed,ts)) ENGINE=InnoDB"),
        ("snapshots","CREATE TABLE IF NOT EXISTS tidb_cdc.snapshots (feed VARBINARY(512) PRIMARY KEY, ts BIGINT UNSIGNED NOT NULL, last_key LONGTEXT, done BOOLEAN NOT NULL, rows_copied BIGINT UNSIGNED NOT NULL DEFAULT 0) ENGINE=InnoDB"),
    ]).await?;
    crate::ddl_job::ensure_table_replay_metadata(down).await?;
    migrate_table_members(down).await?;
    let cursor_type: Option<String> = sqlx::query_scalar("SELECT CAST(DATA_TYPE AS CHAR) FROM information_schema.columns WHERE table_schema='tidb_cdc' AND table_name='snapshots' AND column_name='last_key'").fetch_optional(&mut *down).await.context("read snapshot cursor column type")?;
    // The column view can be empty after concurrent metadata CREATEs. Confirm
    // the actual table definition before treating the column as missing.
    let cursor_type = match cursor_type {
        Some(cursor_type) => cursor_type,
        None => {
            let row = sqlx::query("SHOW COLUMNS FROM tidb_cdc.snapshots WHERE Field='last_key'")
                .fetch_one(&mut *down)
                .await
                .context("read snapshot cursor column directly after an empty column view")?;
            // MySQL marks SHOW's Type value as binary; TiDB uses a string.
            String::from_utf8(row.try_get::<Vec<u8>, _>("Type")?)
                .context("decode snapshot cursor column type")?
        }
    };
    if cursor_type != "longtext" {
        sqlx::query("ALTER TABLE tidb_cdc.snapshots MODIFY last_key LONGTEXT")
            .execute(&mut *down)
            .await?;
    }
    Ok(())
}

pub fn ddl_sql(feed: &str, statement: &str) -> String {
    let feed = feed
        .split_once("/table/")
        .map_or(feed, |(parent, _)| parent);
    if feed.contains(":managed:") {
        format!("/*ticdc-rs:{feed}*/ {statement}")
    } else {
        statement.into()
    }
}

/// A dead client can leave MySQL DDL waiting for a metadata lock. Before a new
/// owner runs or removes this feed, stop only statements carrying its exact tag
/// and wait for them to leave the process list. Never infer cancellation from a
/// disconnected TCP socket or from KILL's immediate acknowledgement.
pub async fn cancel_stale_ddl(
    down: &mut MySqlConnection,
    feed: &str,
    authority: Option<&crate::presence::Authority>,
) -> Result<()> {
    if !feed.contains(":managed:") {
        return Ok(());
    }
    let version: String = sqlx::query_scalar("SELECT VERSION()")
        .fetch_one(&mut *down)
        .await?;
    let tidb = version.contains("TiDB");
    let mut accepted = Vec::new();
    if tidb {
        let exists: u64 = sqlx::query_scalar("SELECT CAST(COUNT(*) AS UNSIGNED) FROM information_schema.tables WHERE table_schema='tidb_cdc' AND table_name='ddl_jobs'").fetch_one(&mut *down).await?;
        if exists != 0 {
            accepted = sqlx::query_scalar("SELECT j.session_id FROM tidb_cdc.ddl_jobs j JOIN tidb_cdc.checkpoints c ON c.feed=j.feed WHERE j.feed=? AND j.submitted=TRUE AND j.done=FALSE AND c.ts>=j.ts")
                .bind(feed).fetch_all(&mut *down).await?;
        }
        // Accepted jobs have no remaining client metadata writer. Fence new
        // submissions and unacknowledged jobs, while retaining these sessions.
    }
    crate::sql_session::fence_ddl(down, authority, feed, &accepted).await?;
    let table = if tidb {
        "cluster_processlist"
    } else {
        "processlist"
    };
    // INFORMATION_SCHEMA may use a case-insensitive collation. Feed IDs are
    // byte-sensitive, so alpha must never cancel a different Alpha worker.
    let statement = format!("SELECT CAST(ID AS UNSIGNED) FROM information_schema.{table} WHERE LEFT(CAST(INFO AS BINARY),?)=CAST(? AS BINARY)");
    let marker = format!("/*ticdc-rs:{feed}*/ ");
    let sessions: Vec<u64> = sqlx::query_scalar(&statement)
        .bind(marker.len() as u64)
        .bind(&marker)
        .fetch_all(&mut *down)
        .await?;
    for session in sessions {
        if accepted.contains(&session) {
            continue;
        }
        use sqlx::Executor;
        let result = down
            .execute(
                format!(
                    "KILL {} {session}",
                    if tidb { "TIDB" } else { "CONNECTION" }
                )
                .as_str(),
            )
            .await;
        if let Err(error) = result {
            let number = error
                .as_database_error()
                .and_then(|e| e.try_downcast_ref::<sqlx::mysql::MySqlDatabaseError>())
                .map(|e| e.number());
            if number != Some(1094) {
                return Err(error.into());
            }
        }
    }
    for _ in 0..50 {
        let remaining: Vec<u64> = sqlx::query_scalar(&statement)
            .bind(marker.len() as u64)
            .bind(&marker)
            .fetch_all(&mut *down)
            .await?;
        if remaining.iter().all(|id| accepted.contains(id)) {
            return Ok(());
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    anyhow::bail!("previous worker's DDL is still running; refusing to overlap ownership")
}

pub(crate) async fn align_ddl(
    down: &mut MySqlConnection,
    feed: &str,
    ts: u64,
    control: &Control,
) -> Result<()> {
    let mut tx = crate::sql_sink::begin_metadata(down).await?;
    let old: u64 =
        sqlx::query_scalar("SELECT ts FROM tidb_cdc.checkpoints WHERE feed=? FOR UPDATE")
            .bind(feed)
            .fetch_one(&mut *tx)
            .await?;
    ensure!(old <= ts, "single-table DDL barrier regressed");
    if old < ts {
        sqlx::query("UPDATE tidb_cdc.checkpoints SET ts=? WHERE feed=?")
            .bind(ts)
            .bind(feed)
            .execute(&mut *tx)
            .await?;
    }
    if let Some(authority) = &control.authority {
        authority.check().await?;
    }
    tx.commit().await?;
    Ok(())
}

#[cfg(test)]
mod retry_tests {
    use super::*;

    #[tokio::test]
    async fn topology_rebuild_preserves_real_backoff_checkpoint_and_remote_state() {
        let (_stop, mut control) = Control::new(String::new());
        control
            .stats
            .sink_checkpoint_ts
            .store(123, Ordering::Relaxed);
        control
            .stats
            .retry
            .lock()
            .unwrap()
            .next(std::time::Instant::now(), 0.5)
            .unwrap();
        let warning = serde_json::json!({"code":"retained-real-error"});
        *control.stats.warning.lock().unwrap() = warning.clone();
        control.retry_remote = Some(
            crate::retry::Remote::new(&Default::default(), "127.0.0.1:1", "feed".into(), 1)
                .unwrap(),
        );
        let before = control
            .stats
            .retry
            .lock()
            .unwrap()
            .remaining(std::time::Instant::now());
        let attempt = tokio::time::timeout(
            Duration::from_millis(250),
            control
                .retry_delay(source::remote::Reconfigure("event-service placement changed").into()),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(attempt.checkpoint, 123);
        assert!(attempt.until <= tokio::time::Instant::now());
        {
            let retry = control.stats.retry.lock().unwrap();
            assert!(retry.retrying());
            let after = retry.remaining(std::time::Instant::now());
            assert!(after <= before && after > before.saturating_sub(Duration::from_millis(250)));
            assert!(retry.failure.is_none());
        }
        assert_eq!(*control.stats.warning.lock().unwrap(), warning);
        let stopped =
            anyhow::Error::new(Stopped).context(source::remote::Reconfigure("placement changed"));
        assert!(control
            .retry_delay(stopped)
            .await
            .err()
            .unwrap()
            .is::<Stopped>());
    }

    #[tokio::test]
    async fn untyped_source_errors_still_use_the_native_failure_backoff() {
        let (_stop, control) = Control::new(String::new());
        let before = tokio::time::Instant::now();
        let attempt = control
            .retry_delay(anyhow::anyhow!(
            "event-service placement changed; rebuild subscriptions from the acknowledged prefix"
        ))
            .await
            .unwrap();
        assert!(attempt.until >= before + Duration::from_secs(4));
        assert!(control.stats.retry.lock().unwrap().retrying());
    }
}

#[cfg(test)]
mod metadata_tests {
    use super::*;
    use sqlx::Connection;

    #[tokio::test]
    #[ignore = "requires an owned disposable TiDB or MySQL database"]
    async fn acknowledged_metadata_ddl_must_make_the_requested_table_visible() {
        let uri = std::env::var("CONCURRENT_METADATA_TARGET").unwrap();
        let mut connection = crate::sql_sink::connect(&uri).await.unwrap();
        metadata(&mut connection).await.unwrap();
        // Model the successful no-op returned to a member of a cancelled
        // multi-create job. Existing tables must not be issued DDL again.
        let error = crate::sql_metadata::ensure(
            &mut connection,
            &[
                ("snapshots", "unexpected DDL on an existing table"),
                (
                    "missing_member",
                    "SET @create_attempts = IFNULL(@create_attempts, 0) + 1",
                ),
            ],
        )
        .await
        .unwrap_err();
        assert!(error.to_string().contains("tidb_cdc.missing_member"));
        let attempts: i64 = sqlx::query_scalar("SELECT CAST(@create_attempts AS SIGNED)")
            .fetch_one(&mut connection)
            .await
            .unwrap();
        assert_eq!(attempts, 3);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[ignore = "requires an owned disposable TiDB or MySQL database"]
    async fn concurrent_cold_metadata_initialization_and_hot_reopen() {
        let uri = std::env::var("CONCURRENT_METADATA_TARGET").unwrap();
        let mut admin = MySqlConnection::connect(&uri).await.unwrap();
        for round in 0..12 {
            sqlx::query("DROP DATABASE IF EXISTS tidb_cdc")
                .execute(&mut admin)
                .await
                .unwrap();
            let barrier = std::sync::Arc::new(tokio::sync::Barrier::new(6));
            let mut tasks = tokio::task::JoinSet::new();
            for worker in 0..6 {
                let uri = uri.clone();
                let barrier = barrier.clone();
                tasks.spawn(async move {
                let mut connection = crate::sql_sink::connect(&uri).await.unwrap();
                crate::configure_session(&mut connection).await.unwrap();
                barrier.wait().await;
                for reopen in 0..2 {
                    if let Err(error) = metadata(&mut connection).await {
                        let recheck: Result<Vec<String>, _> = sqlx::query_scalar(
                            "SELECT CAST(DATA_TYPE AS CHAR) FROM information_schema.columns WHERE table_schema='tidb_cdc' AND table_name='snapshots' AND column_name='last_key'"
                        ).fetch_all(&mut connection).await;
                        let show = sqlx::query("SHOW COLUMNS FROM tidb_cdc.snapshots WHERE Field='last_key'")
                            .fetch_all(&mut connection).await
                            .map(|rows| rows.into_iter().map(|row| row.try_get::<Vec<u8>, _>("Type").unwrap()).collect::<Vec<_>>());
                        panic!("metadata round={round} worker={worker} reopen={reopen}: {error:#}; recheck={recheck:?}; show={show:?}");
                    }
                    let cursor_type: Vec<u8> = sqlx::query(
                        "SHOW COLUMNS FROM tidb_cdc.snapshots WHERE Field='last_key'"
                    ).fetch_one(&mut connection).await.unwrap().try_get("Type").unwrap();
                    assert_eq!(cursor_type, b"longtext".to_vec());
                }
            });
            }
            while let Some(result) = tasks.join_next().await {
                result.unwrap();
            }
            let version: u32 = sqlx::query_scalar(
                "SELECT version FROM tidb_cdc.metadata_versions WHERE name='table_members'",
            )
            .fetch_one(&mut admin)
            .await
            .unwrap();
            assert_eq!(version, 1);
            println!("CONCURRENT_METADATA_ROUND {round}");
        }
    }

    #[tokio::test]
    #[ignore = "requires an owned disposable TiDB or MySQL database"]
    async fn snapshot_cursor_migration_preserves_data_and_rejects_a_missing_column() {
        let uri = std::env::var("CONCURRENT_METADATA_TARGET").unwrap();
        let mut connection = crate::sql_sink::connect(&uri).await.unwrap();
        sqlx::query("DROP DATABASE IF EXISTS tidb_cdc")
            .execute(&mut connection)
            .await
            .unwrap();
        metadata(&mut connection).await.unwrap();
        sqlx::query("ALTER TABLE tidb_cdc.snapshots MODIFY last_key VARCHAR(512)")
            .execute(&mut connection)
            .await
            .unwrap();
        let cursor = br#"{"id":42,"cursor":"retained snapshot position"}"#.to_vec();
        sqlx::query("INSERT INTO tidb_cdc.snapshots VALUES ('cursor-upgrade',123,?,TRUE,17)")
            .bind(&cursor)
            .execute(&mut connection)
            .await
            .unwrap();
        metadata(&mut connection).await.unwrap();
        let row: (u64, Vec<u8>, bool, u64) = sqlx::query_as(
        "SELECT ts,CAST(last_key AS BINARY),done,rows_copied FROM tidb_cdc.snapshots WHERE feed='cursor-upgrade'"
    ).fetch_one(&mut connection).await.unwrap();
        assert_eq!(row, (123, cursor, true, 17));
        let row = sqlx::query("SHOW COLUMNS FROM tidb_cdc.snapshots WHERE Field='last_key'")
            .fetch_one(&mut connection)
            .await
            .unwrap();
        assert_eq!(
            row.try_get::<Vec<u8>, _>("Type").unwrap(),
            b"longtext".to_vec()
        );
        sqlx::query("ALTER TABLE tidb_cdc.snapshots DROP COLUMN last_key")
            .execute(&mut connection)
            .await
            .unwrap();
        let error = metadata(&mut connection).await.unwrap_err();
        assert!(matches!(
            error.downcast_ref::<sqlx::Error>(),
            Some(sqlx::Error::RowNotFound)
        ));
        assert!(error
            .to_string()
            .contains("read snapshot cursor column directly"));
        assert!(
            sqlx::query("SHOW COLUMNS FROM tidb_cdc.snapshots WHERE Field='last_key'")
                .fetch_optional(&mut connection)
                .await
                .unwrap()
                .is_none()
        );
        sqlx::query("DROP DATABASE tidb_cdc")
            .execute(&mut connection)
            .await
            .unwrap();
        println!("SNAPSHOT_CURSOR_MIGRATION_PRESERVED_AND_MISSING_COLUMN_REJECTED");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[ignore = "requires an owned disposable TiDB or MySQL database"]
    async fn concurrent_legacy_membership_import_keeps_removals_and_future_versions() {
        let uri = std::env::var("CONCURRENT_METADATA_TARGET").unwrap();
        let mut admin = crate::sql_sink::connect(&uri).await.unwrap();
        sqlx::query("DROP DATABASE IF EXISTS tidb_cdc")
            .execute(&mut admin)
            .await
            .unwrap();
        metadata(&mut admin).await.unwrap();
        sqlx::query(
            "INSERT INTO tidb_cdc.table_owners VALUES ('legacy.a','feed-a'),('legacy.b','feed-b')",
        )
        .execute(&mut admin)
        .await
        .unwrap();
        sqlx::query("DELETE FROM tidb_cdc.metadata_versions WHERE name='table_members'")
            .execute(&mut admin)
            .await
            .unwrap();
        let barrier = std::sync::Arc::new(tokio::sync::Barrier::new(6));
        let mut tasks = tokio::task::JoinSet::new();
        for _ in 0..6 {
            let uri = uri.clone();
            let barrier = barrier.clone();
            tasks.spawn(async move {
                let mut connection = crate::sql_sink::connect(&uri).await.unwrap();
                barrier.wait().await;
                metadata(&mut connection).await.unwrap();
            });
        }
        while let Some(result) = tasks.join_next().await {
            result.unwrap();
        }
        let members: Vec<(Vec<u8>, Vec<u8>)> = sqlx::query_as(
            "SELECT table_name,feed FROM tidb_cdc.table_members ORDER BY table_name",
        )
        .fetch_all(&mut admin)
        .await
        .unwrap();
        assert_eq!(
            members,
            vec![
                (b"legacy.a".to_vec(), b"feed-a".to_vec()),
                (b"legacy.b".to_vec(), b"feed-b".to_vec())
            ]
        );
        let version: u32 = sqlx::query_scalar(
            "SELECT version FROM tidb_cdc.metadata_versions WHERE name='table_members'",
        )
        .fetch_one(&mut admin)
        .await
        .unwrap();
        assert_eq!(version, 1);
        sqlx::query("DELETE FROM tidb_cdc.table_members WHERE table_name='legacy.a'")
            .execute(&mut admin)
            .await
            .unwrap();
        metadata(&mut admin).await.unwrap();
        let members: Vec<Vec<u8>> =
            sqlx::query_scalar("SELECT table_name FROM tidb_cdc.table_members ORDER BY table_name")
                .fetch_all(&mut admin)
                .await
                .unwrap();
        assert_eq!(members, vec![b"legacy.b".to_vec()]);
        sqlx::query("UPDATE tidb_cdc.metadata_versions SET version=2 WHERE name='table_members'")
            .execute(&mut admin)
            .await
            .unwrap();
        let error = metadata(&mut admin).await.unwrap_err();
        assert!(error
            .to_string()
            .contains("unsupported SQL table membership metadata version"));
        let version: u32 = sqlx::query_scalar(
            "SELECT version FROM tidb_cdc.metadata_versions WHERE name='table_members'",
        )
        .fetch_one(&mut admin)
        .await
        .unwrap();
        assert_eq!(version, 2);
        sqlx::query("DROP DATABASE tidb_cdc")
            .execute(&mut admin)
            .await
            .unwrap();
        println!("MEMBERSHIP_MIGRATION_IMPORTED_ONCE_REMOVALS_AND_FUTURE_VERSION_PRESERVED");
    }
}
