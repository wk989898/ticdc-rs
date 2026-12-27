//! A durable coordinator changefeed API. Workers use the same data path
//! as standalone mode; desired state is committed to etcd and cached locally
//! before an operation is applied.
use crate::{
    source::Pd,
    worker::{Config, Control, Worker},
};
use anyhow::{bail, ensure, Context, Result};
use axum::{
    body::Bytes,
    extract::{Path, RawQuery, State},
    http::{StatusCode, Uri},
    response::{IntoResponse, Response},
    routing::{get, post},
    Extension, Json, Router,
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sqlx::{Connection, MySqlConnection, Row};
use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    fs::{self, File, OpenOptions},
    io::Write,
    path::PathBuf,
    sync::Arc,
    time::Duration,
};
use tokio::{
    sync::{watch, Mutex, MutexGuard},
    task::JoinHandle,
};

mod adoption;
mod api_scope;
use api_scope::Query;
mod bootstrap;
mod coordinator_schedule;
mod coordinator_ops;
mod capture_drain;
mod gc;
mod inventory;
mod lifecycle;
mod metrics;
mod maintainer;
pub(crate) use maintainer::Work as MaintainerWork;
mod mq_inventory;
mod native_config;
mod native_metadata;
mod native_mq;
mod native_storage;
mod node;
mod observation;
pub(crate) mod write_lease;
use observation::InfoTarget;
mod progress;
pub(crate) use progress::SqlProgress;
mod recovery;
mod redo_spans;
mod replay_spans;
mod scoped_identity;
mod selection;
mod spans;
mod synced;
mod unsafe_ops;
mod changefeed_cli;

const RUST_OUTPUT_HEADER: &str = "x-ticdc-rs-output";

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Entry {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    keyspace: Option<crate::source::KeyspaceIdentity>,
    id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    native: Option<crate::native_create::Feed>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    mq_rebind: Option<crate::mq::BindingUpdate>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    storage_scope_update: Option<crate::storage::ScopeUpdate>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    broker_scope_update: Option<crate::mq::topic_group::ScopeUpdate>,
    table: String,
    #[serde(default)]
    filter: Option<crate::filter::Spec>,
    #[serde(default)]
    redo: Option<crate::redo::managed::Consistent>,
    #[serde(default)]
    generation: Option<String>,
    #[serde(default)]
    draining: bool,
    #[serde(default)]
    kafka: Option<crate::kafka::Spec>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pulsar: Option<crate::pulsar::Spec>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    storage: Option<crate::storage::Spec>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    sink_plugin: Option<crate::sink_plugin::Extension>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    force_replicate: bool,
    #[serde(default, skip_serializing_if = "crate::integrity::Spec::is_default")]
    integrity: crate::integrity::Spec,
    #[serde(default)]
    sorter: crate::sorter::Spec,
    snapshot: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    start_ts: Option<u64>,
    #[serde(default)]
    target_ts: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    checkpoint_override: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    resume: Option<crate::resume::Plan>,
    batch_size: usize,
    state: String,
    error: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    last_error: Option<RunningError>,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct RunningError {
    time: String,
    addr: String,
    code: String,
    message: String,
}

// Keep the same native code in local errors and remote maintainer reports.
pub(crate) fn running_error_code(error: &anyhow::Error) -> &str {
    if let Some(exhausted) = error.downcast_ref::<crate::retry::Exhausted>() {
        exhausted.code
    } else if let Some(remote) = error.downcast_ref::<maintainer::Failed>() {
        remote.code.as_str()
    } else if let Some(remote) = error.downcast_ref::<crate::dispatcher::RemoteFatal>() {
        remote.code.as_str()
    } else if error.is::<crate::span_sink::NotSplittable>() {
        "CDC:ErrChangefeedUnretryable"
    } else if error.is::<crate::catalog::SnapshotLostByGc>() {
        "CDC:ErrSnapshotLostByGC"
    } else if error.is::<crate::source::gc_ttl::Exceeded>() {
        "CDC:ErrGCTTLExceeded"
    } else if error.is::<crate::catalog::SyncRenameTableFailed>() {
        "CDC:ErrChangefeedUnretryable"
    } else if error.is::<crate::mq_route::DispatchError>() {
        "CDC:ErrDispatcherFailed"
    } else if error.is::<crate::large_message::TooLarge>() {
        "CDC:ErrMessageTooLarge"
    } else if crate::kafka::oversized_delivery(error) {
        "CDC:ErrKafkaSendMessage"
    } else if let Some(route) = error.downcast_ref::<crate::table_route::Error>() {
        route.native_code()
    } else {
        "CDC:ErrRustWorkerFailed"
    }
}

impl Entry {
    fn gc_failed(&self) -> bool {
        self.state == "failed" && self.last_error.as_ref().is_some_and(|error| {
            crate::source::gc_ttl::fast_fail_code(&error.code)
        })
    }

    fn needs_gc(&self) -> bool {
        matches!(self.state.as_str(), "normal" | "stopped" | "failed") && !self.gc_failed()
    }

    fn admission_scope(&self) -> Option<crate::storage::ShareScope> {
        if self.snapshot {
            return None;
        }
        if self.native.as_ref().is_some_and(|native| {
            crate::table_route::Spec::from_replica(&native.replica)
                .map_or(true, |spec| !spec.is_empty())
        }) {
            return None;
        }
        crate::storage::ShareScope::new(self.filter.as_ref()?, self.start_ts?)
    }

    fn fail(&mut self, address: &str, error: &anyhow::Error, message: String) {
        self.state = "failed".into();
        self.error = Some(message.clone());
        self.last_error = Some(RunningError {
            time: chrono::DateTime::<chrono::Utc>::from(std::time::SystemTime::now())
                .to_rfc3339_opts(chrono::SecondsFormat::Nanos, true),
            addr: address.to_string(),
            code: running_error_code(error).into(),
            message,
        });
    }
}

#[derive(Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
struct Binding {
    #[serde(default, skip_serializing_if = "crate::kernel::Kind::classic")]
    kernel: crate::kernel::Kind,
    upstream: String,
    downstream: String,
    pd: String,
    status: String,
    cluster_id: u64,
    #[serde(default = "crate::server_options::default_cluster_id")]
    cdc_cluster_id: String,
}

impl Entry {
    fn downstream<'a>(&'a self, default: &'a str) -> &'a str {
        self.native
            .as_ref()
            .and_then(|feed| feed.downstream.as_deref())
            .unwrap_or(default)
    }

    fn blackhole(&self) -> bool {
        self.native
            .as_ref()
            .is_some_and(|native| native.sink_uri.starts_with("blackhole://"))
    }

    fn mq(&self) -> Option<crate::mq::Spec> {
        if self.blackhole() {
            return Some(crate::mq::Spec::Blackhole(crate::blackhole::Spec {
                blackhole: true,
            }));
        }
        self.kafka
            .clone()
            .map(crate::mq::Spec::Kafka)
            .or_else(|| self.pulsar.clone().map(crate::mq::Spec::Pulsar))
            .or_else(|| self.storage.clone().map(crate::mq::Spec::Storage))
            .or_else(|| self.sink_plugin.clone().map(crate::mq::Spec::Plugin))
    }
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Manifest {
    // A table dispatcher can commit a partial transaction ahead of the
    // durable checkpoint. Never reinterpret that checkpoint on restart.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    sorter_txn: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    scoped_identity_version: Option<u32>,
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    gc_keyspaces: BTreeSet<crate::source::KeyspaceIdentity>,
    version: u32,
    controller_id: String,
    binding: Binding,
    feeds: BTreeMap<String, Entry>,
}

enum Engine {
    Single(Worker),
    Multi(crate::catalog::Multi),
    Redo(Box<crate::redo::Capture>),
    Managed(Box<dyn crate::sink_plugin::ManagedSink>),
}
#[derive(Clone)]
struct RedoLaunch {
    location: crate::redo::Location,
    owner: String,
    quota: u64,
    retention: Option<u64>,
    native_gc: bool,
    compression: crate::redo::Compression,
    flush_concurrency: i64,
}
impl Engine {
    async fn open(
        mut config: Config,
        filter: Option<crate::filter::Spec>,
        feed: String,
        redo: Option<RedoLaunch>,
    ) -> Result<Self> {
        let plugin = crate::sink_plugin::require_for_config(&config)?;
        if config.keyspace.is_some() {
            config.bind_source().await?;
        }
        if crate::blackhole::enabled(&config) {
            ensure!(redo.is_none(), "blackhole has no SQL redo delivery");
            let spec = filter.context("blackhole requires managed table selection")?;
            return Ok(Self::Managed(
                plugin.open_managed(config, spec, feed).await?,
            ));
        }
        if let Some(redo) = redo {
            let spec = filter.unwrap_or_else(|| crate::filter::Spec {
                rules: vec![config.table.clone()],
                case_sensitive: true,
            });
            return Ok(Self::Redo(Box::new(
                crate::redo::Capture::open(
                    config,
                    spec,
                    crate::redo::Settings {
                        location: redo.location,
                        quota: redo.quota,
                        owner: Some(redo.owner),
                        retention: redo.retention,
                        native_gc: redo.native_gc,
                        compression: redo.compression,
                        flush_concurrency: redo.flush_concurrency,
                    },
                    false,
                )
                .await?,
            )));
        }
        match filter {
            Some(filter) => Ok(Self::Multi(
                crate::catalog::Multi::open(config, filter, feed).await?,
            )),
            None => Ok(Self::Single(Worker::open(config, Some(&feed)).await?)),
        }
    }
    async fn run(
        self,
        control: Control,
        delivery: Option<Arc<crate::redo::managed::Delivery>>,
    ) -> Result<()> {
        match self {
            Self::Single(worker) => Box::pin(worker.run(control)).await,
            Self::Multi(worker) => Box::pin(worker.run(control)).await,
            Self::Redo(worker) => Box::pin(worker.run(control, false, delivery)).await,
            Self::Managed(worker) => worker.run(control).await,
        }
    }
}
#[derive(Debug)]
struct InitializationRetry;
impl std::fmt::Display for InitializationRetry {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("failpoint injected retriable error")
    }
}
impl std::error::Error for InitializationRetry {}

fn startup_retryable(error: &anyhow::Error) -> bool {
    error.is::<InitializationRetry>()
        || crate::sink_plugin::unavailable(error)
        || crate::redo::retryable(error)
        || error
            .downcast_ref::<reqwest::Error>()
            .is_some_and(|e| e.is_connect() || e.is_timeout())
        || error.downcast_ref::<tonic::Status>().is_some_and(|e| {
            matches!(
                e.code(),
                tonic::Code::Unavailable | tonic::Code::DeadlineExceeded
            )
        })
        || (!crate::sql_timeout::terminal(error)
            && matches!(
                error.downcast_ref::<sqlx::Error>(),
                Some(sqlx::Error::Io(_))
            ))
}

async fn execute(
    config: Config,
    filter: Option<crate::filter::Spec>,
    id_owned: String,
    redo: Option<RedoLaunch>,
    mut prepared: Option<Engine>,
    mut control: Control,
    delivery: Option<Arc<crate::redo::managed::Delivery>>,
    started: Option<watch::Sender<bool>>,
) -> Result<()> {
    control.configure(&config);
    if let Some(authority) = &config.authority {
        authority.check().await?;
    }
    // Delay one manager initialization, rather than every dispatched batch.
    // Pause and capture fencing must still cancel this wait before opening SQL.
    let injected = tokio::select! {
        _ = control.cancelled() => return Ok(()),
        value = crate::failpoints::value("ticdc-rs/dispatcher-manager/NewDispatcherManagerDelay") => value.is_some(),
    };
    if injected {
        if let Some(authority) = &config.authority {
            authority.check().await?;
        }
    }
    let worker = loop {
        if control.stopped() {
            return Ok(());
        }
        let opened = tokio::select! {
            _ = control.cancelled() => return Ok(()),
            opened = async {
                if crate::failpoints::active("ticdc-rs/maintainer/NewChangefeedRetryError").await {
                    return Err(InitializationRetry.into());
                }
                match prepared.take() {
                    Some(worker) => Ok(worker),
                    None => Engine::open(config.clone(), filter.clone(), id_owned.clone(), redo.clone()).await,
                }
            } => opened,
        };
        match opened {
            Ok(worker) => break worker,
            Err(error) if startup_retryable(&error) => {
                log::warn!("changefeed {id_owned} worker startup retry: {error:#}");
                let attempt = control.retry_delay(error).await?;
                // Initialization may have accepted a metadata CREATE before
                // its socket times out. Reconnect and reconcile existing
                // tables, retaining the persisted or first source frontier.
                loop {
                    if control
                        .stats
                        .sink_checkpoint_ts
                        .load(std::sync::atomic::Ordering::Relaxed)
                        > attempt.checkpoint
                    {
                        break;
                    }
                    let renewal = tokio::time::timeout(Duration::from_secs(3), async {
                        let mut pd = config.source_pd().await?;
                        ensure!(
                            id_owned.starts_with(&format!("{}:managed:", pd.cluster_id)),
                            "source cluster changed during startup retry"
                        );
                        if let Some(redo) = &redo {
                            if let Some(meta) =
                                crate::redo::managed::gc_meta(&redo.location, &redo.owner).await?
                            {
                                let (feed, ts) = crate::redo::managed::gc(&meta, pd.cluster_id)?;
                                pd.protect(&feed, ts).await?;
                            }
                        } else if crate::blackhole::enabled(&config) {
                            let authority = config
                                .authority
                                .as_ref()
                                .context("missing blackhole authority")?;
                            let baseline = config.start_ts.context("missing blackhole baseline")?;
                            let cp = crate::blackhole::read(
                                authority,
                                &id_owned,
                                pd.cluster_id,
                                baseline,
                            )
                            .await?
                            .map_or(baseline, |record| record.checkpoint);
                            pd.protect(&id_owned, cp).await?;
                        } else if config.native_sql() {
                            let barrier = crate::catalog::native::barrier(&config, &id_owned)
                                .await?
                                .unwrap_or(config.start_ts.unwrap_or_default());
                            let cp = config.recovery_checkpoint(&id_owned, barrier).await?;
                            pd.protect(&id_owned, cp).await?;
                        } else {
                            let mut down = crate::sql_sink::connect(&config.downstream).await?;
                            let cp = sqlx::query_scalar::<_, u64>(
                                "SELECT ts FROM tidb_cdc.checkpoints WHERE feed=?",
                            )
                            .bind(&id_owned)
                            .fetch_optional(&mut down)
                            .await;
                            let cp = match cp {
                                Ok(cp) => cp.or(config.start_ts),
                                Err(sqlx::Error::Database(error))
                                    if error
                                        .try_downcast_ref::<sqlx::mysql::MySqlDatabaseError>()
                                        .is_some_and(|e| matches!(e.number(), 1049 | 1146)) =>
                                {
                                    config.start_ts
                                }
                                Err(error) => return Err(error.into()),
                            };
                            if let Some(cp) = cp {
                                pd.protect(
                                    &id_owned,
                                    config.recovery_checkpoint(&id_owned, cp).await?,
                                )
                                .await?;
                            }
                        }
                        Ok::<_, anyhow::Error>(())
                    });
                    let lease = tokio::select! {
                        _ = control.cancelled() => return Ok(()),
                        _ = tokio::time::sleep_until(attempt.until) => break,
                        lease = renewal => lease,
                    };
                    match lease {
                        Ok(Err(error))
                            if error.is::<crate::catalog::SnapshotLostByGc>()
                                || error.is::<crate::source::BeforeGc>() =>
                        {
                            return Err(error)
                        }
                        Ok(Ok(())) => {}
                        lease => log::warn!("changefeed {id_owned} startup GC renewal: {lease:?}"),
                    }
                    tokio::select! {_=control.cancelled()=>return Ok(()),_=tokio::time::sleep_until(attempt.until)=>break,_=tokio::time::sleep(Duration::from_secs(1))=>{}}
                }
            }
            Err(error) => return Err(error),
        }
    };
    if control.stopped() {
        return Ok(());
    }
    if let Some(authority) = &config.authority {
        authority.check().await?;
    }
    if let Some(started) = started {
        started.send_replace(true);
    }
    Box::pin(worker.run(control, delivery)).await
}

struct Running {
    stop: watch::Sender<bool>,
    task: JoinHandle<Result<()>>,
    ready: watch::Receiver<bool>,
    operation: Option<coordinator_schedule::Ticket>,
}
impl Running {
    fn acknowledged(&self) -> bool {
        *self.ready.borrow() && !*self.stop.borrow() && !self.task.is_finished()
    }
}
#[derive(Clone)]
struct GcState {
    manifest: Manifest,
    revision: Option<u64>,
}
struct Manager {
    base: Config,
    coordinator_balance: coordinator_schedule::Schedule,
    coordinator_operations: coordinator_schedule::Operations,
    next_basic_schedule: std::time::Instant,
    next_drain_schedule: std::time::Instant,
    capture_drain: Option<crate::presence::drain::Snapshot>,
    drain_session: Option<capture_drain::Session>,
    operation_cursor: Option<String>,
    address: String,
    manifest: Manifest,
    shared: Option<crate::presence::ManifestStore>,
    // Also true on takeover: a previous owner may have staged chunks
    // without publishing an intent at the current manifest revision.
    resume_staging: bool,
    native_records: BTreeMap<String, crate::presence::Record>,
    gc_updates: watch::Sender<Option<GcState>>,
    directory: PathBuf,
    _lock: File,
    workers: BTreeMap<String, Running>,
    lifecycle: BTreeMap<String, lifecycle::Task>,
    lifecycle_reservations: BTreeMap<String, std::sync::Weak<()>>,
    recovery: recovery::Recovery,
    placements: BTreeMap<String, maintainer::Placement>,
    stats: BTreeMap<String, Arc<crate::sorter::Stats>>,
    delivery: BTreeMap<String, Arc<crate::redo::managed::Delivery>>,
    published: BTreeMap<String, progress::Published>,
    progress_retry: BTreeMap<String, std::time::Instant>,
    finishing: BTreeSet<String>,
    bootstraps: BTreeMap<String, bootstrap::Task>,
    closing: bool,
    fatal: watch::Sender<bool>,
}
type Shared = Arc<Mutex<Manager>>;

async fn connect_feed(uri: &str) -> Result<MySqlConnection> {
    Ok(tokio::time::timeout(Duration::from_secs(3), crate::sql_sink::connect(uri)).await??)
}

// Dropping an HTTP handler can cancel an in-flight etcd RPC after it committed.
// Until persistence returns, cancellation must fence the process just like an
// uncertain transport error. Workers also observe this watch independently.
struct PendingManifest(Option<watch::Sender<bool>>);
impl Drop for PendingManifest {
    fn drop(&mut self) {
        if let Some(fatal) = &self.0 {
            fatal.send_replace(true);
        }
    }
}

fn endpoint(url: &str) -> Result<String> {
    let mut url = reqwest::Url::parse(url)?;
    let _ = url.set_password(None);
    Ok(url.to_string())
}
fn pd_endpoint(urls: &str) -> Result<String> {
    let mut endpoints = urls.split(',').map(endpoint).collect::<Result<Vec<_>>>()?;
    endpoints.sort();
    endpoints.dedup();
    Ok(endpoints.join(","))
}
fn mask_description_uri(description: &str, uri: &str) -> String {
    description.replace(uri, &crate::compat::uri::mask_sensitive_for_error(uri))
}
fn validate_id(id: &str) -> Result<()> {
    ensure!(
        !id.is_empty()
            && id.len() <= 128
            && id
                .bytes()
                .all(|c| c.is_ascii_alphanumeric() || c == b'-' || c == b'_'),
        "changefeed_id must contain 1..128 ASCII letters, digits, '-' or '_'"
    );
    Ok(())
}
impl Manager {
    async fn open(
        mut base: Config,
        directory: PathBuf,
        fatal: watch::Sender<bool>,
        address: String,
        cdc_cluster_id: String,
        presence: &crate::presence::Presence,
        lock: File,
    ) -> Result<Self> {
        base.sorter_dir
            .get_or_insert_with(|| directory.join("sorter"));
        let pd = base.connect_pd().await?;
        let binding = Binding {
            kernel: crate::kernel::Kind::compiled(),
            upstream: endpoint(&base.upstream)?,
            downstream: endpoint(&base.downstream)?,
            pd: pd_endpoint(&base.pd)?,
            status: endpoint(&base.status)?,
            cluster_id: pd.cluster_id,
            cdc_cluster_id,
        };
        let path = directory.join("changefeeds.json");
        let local = if unsafe_ops::was_reset(
            &mut presence.client.clone(),
            &binding.cdc_cluster_id,
            binding.cluster_id,
        )
        .await?
        {
            Err(std::io::Error::from(std::io::ErrorKind::NotFound))
        } else {
            fs::read(&path)
        };
        if let Ok(bytes) = &local {
            if let Ok(manifest) = serde_json::from_slice::<Manifest>(bytes) {
                ensure!(
                    manifest.binding == binding,
                    "data directory belongs to different source/sink endpoints or source cluster"
                );
            }
        }
        base.authority = Some(presence.authority()?);
        let mut shared = presence.manifest(&binding.cdc_cluster_id, binding.cluster_id);
        // Once initialized, shared state is authoritative. In particular, an
        // old directory must not resurrect a removed feed or overwrite updates
        // accepted by a controller using another directory.
        let remote = shared.load().await?;
        let bytes = match remote {
            Some(bytes) => Ok(bytes),
            None => local,
        };
        let mut manifest = match bytes {
            Ok(bytes) => {
                let mut manifest: Manifest = serde_json::from_slice(&bytes)
                    .context("invalid changefeed manifest; refusing to overwrite it")?;
                manifest.validate_binding(&binding)?;
                manifest.sorter_txn = crate::sorter::SORTER_TXN;
                validate_id(&manifest.controller_id)?;
                manifest.validate_gc_keyspaces()?;
                manifest.validate_feed_identity()?;
                for (id, feed) in &manifest.feeds {
                    validate_id(&feed.id)?;
                    if let Some(error) = &feed.last_error {
                        chrono::DateTime::parse_from_rfc3339(&error.time)
                            .context("invalid persisted changefeed failure time")?;
                    }
                    ensure!(
                        *id == feed.storage_key()
                            && matches!(
                                feed.state.as_str(),
                                "normal" | "stopped" | "failed" | "removing" | "finished"
                            ),
                        "invalid persisted changefeed state"
                    );
                    let mut config = base.clone();
                    config.keyspace = feed.keyspace.clone();
                    config.downstream = feed.downstream(&base.downstream).to_owned();
                    config.start_ts = feed.start_ts;
                    config.target_ts = feed.target_ts;
                    ensure!(
                        feed.state != "finished" || feed.target_ts != 0,
                        "finished changefeed has no target_ts"
                    );
                    config.snapshot = feed.snapshot;
                    config.force_replicate = feed.force_replicate;
                    if let Some(native) = &feed.native {
                        native.validate_ordering(feed.redo.is_some())?;
                        config.bdr_mode = native.replica["bdr_mode"].as_bool().unwrap_or(false);
                        config.collector_batch =
                            crate::source::collector_batch::Spec::from_replica(&native.replica)?;
                        config.redo_collector_batch_count =
                            crate::source::collector_batch::Spec::from_consistent(&native.replica)?;
                        config.event_filter =
                            crate::event_filter::Spec::for_sink(&native.replica, &native.sink_uri)?;
                        config.table_route = if feed.blackhole() {
                            Default::default()
                        } else {
                            crate::table_route::Spec::from_replica(&native.replica)?
                        };
                        config.output_raw_change_event = crate::native_create::raw_change_event(
                            &native.replica,
                            &native.sink_uri,
                        );
                        ensure!(
                            crate::native_create::redo(&native.replica, &native.sink_uri)?
                                == feed.redo,
                            "persisted native redo differs from its replica configuration"
                        );
                        ensure!(
                            crate::native_create::valid_id(&feed.id),
                            "invalid persisted native feed ID"
                        );
                        ensure!(
                            feed.filter.as_ref()
                                == Some(&crate::native_create::filter(&native.replica)?),
                            "persisted native filter differs from worker selection"
                        );
                        let downstream = if crate::sql_sink::is_sql(&native.sink_uri) {
                            Some(crate::sql_batch::project(
                                &native.sink_uri,
                                &native.replica,
                            )?)
                        } else {
                            None
                        };
                        ensure!(
                            native.downstream == downstream
                                || matches!((&native.downstream, &downstream), (Some(saved), Some(current))
                                    if crate::sql_sink::driver_uri(saved)? == crate::sql_sink::driver_uri(current)?),
                            "persisted SQL connection differs from sink URI"
                        );
                        ensure!(
                            !feed.snapshot && feed.start_ts.is_some(),
                            "native feed has no historical baseline"
                        );
                    }
                    if let Some(filter) = &feed.filter {
                        filter.compile()?;
                    } else {
                        config.table = feed.table.clone();
                    }
                    config.batch_size = feed.batch_size;
                    config.sorter = feed.sorter.clone();
                    config.integrity = feed.integrity.clone();
                    ensure!(
                        [
                            feed.kafka.is_some(),
                            feed.pulsar.is_some(),
                            feed.storage.is_some(),
                            feed.sink_plugin.is_some(),
                            feed.blackhole()
                        ]
                        .into_iter()
                        .filter(|v| *v)
                        .count()
                            <= 1,
                        "changefeed has multiple MQ sinks"
                    );
                    config.mq = feed.mq();
                    config.validate()?;
                    if let Some(redo) = &feed.redo {
                        ensure!(
                            redo.enabled()? && feed.mq().is_none(),
                            "redo requires eventual consistency and SQL delivery"
                        );
                        validate_id(
                            feed.generation
                                .as_deref()
                                .context("missing redo generation")?,
                        )?;
                    }
                }
                manifest
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Manifest {
                sorter_txn: crate::sorter::SORTER_TXN,
                gc_keyspaces: BTreeSet::new(),
                scoped_identity_version: None,
                version: 2,
                controller_id: crate::redo::managed::unique_id()?,
                binding,
                feeds: BTreeMap::new(),
            },
            Err(e) => return Err(e.into()),
        };
        let upgrading_sql_metadata = manifest.version == 1;
        if upgrading_sql_metadata {
            // The old manifest proves these endpoints belonged to the legacy
            // implementation. Fresh user schemas never trigger this guard.
            let targets: BTreeSet<String> = manifest
                .feeds
                .values()
                .filter(|feed| !feed.blackhole())
                .map(|feed| feed.downstream(&base.downstream).to_owned())
                .collect();
            for target in targets {
                let mut down = crate::sql_sink::connect(&target).await?;
                crate::sql_metadata_migration::require_current(&mut down).await?;
                down.close().await?;
            }
            manifest.version = 2;
        }
        let mut manager = Self {
            coordinator_operations: coordinator_schedule::Operations::new(base.coordinator_max_task_concurrency)?,
            next_basic_schedule: std::time::Instant::now(),
            next_drain_schedule: std::time::Instant::now(),
            capture_drain: None,
            drain_session: None,
            operation_cursor: None,
            coordinator_balance: coordinator_schedule::Schedule::new(
                base.coordinator_check_balance_interval,
            ),
            base,
            address,
            manifest,
            shared: Some(shared),
            resume_staging: true,
            native_records: BTreeMap::new(),
            gc_updates: watch::channel(None).0,
            directory,
            _lock: lock,
            workers: BTreeMap::new(),
            lifecycle: BTreeMap::new(),
            lifecycle_reservations: BTreeMap::new(),
            recovery: recovery::Recovery::default(),
            placements: BTreeMap::new(),
            stats: BTreeMap::new(),
            delivery: BTreeMap::new(),
            published: BTreeMap::new(),
            progress_retry: BTreeMap::new(),
            finishing: BTreeSet::new(),
            bootstraps: BTreeMap::new(),
            closing: false,
            fatal,
        };
        if upgrading_sql_metadata {
            // Publish the cutover through the existing shared-state compare.
            // Old binaries reject version 2 instead of recreating old tables.
            let next = manager.manifest.clone();
            manager.persist(next).await?;
        }
        Ok(manager)
    }
    // An I/O error leaves the result of a metadata mutation uncertain. Stop the
    // controller and all workers; never keep serving from a stale in-memory map.
    async fn persist(&mut self, next: Manifest) -> Result<()> {
        self.persist_observed(next, vec![]).await
    }
    // Re-publish byte-identical native status records in the same transaction.
    // Their revision compares prevent adopting a checkpoint that changed after
    // it was read, while preserving all native status fields.
    async fn persist_observed(
        &mut self,
        mut next: Manifest,
        observed: Vec<crate::presence::Record>,
    ) -> Result<()> {
        if *self.fatal.borrow() {
            self.closing = true;
            bail!("controller ownership lost or persistence is fenced");
        }
        next.prepare_feed_identity(&self.manifest)?;
        next.remember_gc_keyspaces(&self.manifest)?;
        let bytes = serde_json::to_vec_pretty(&next)?;
        let native_changes = match self.native_changes(&next).await {
            Ok(changes) => changes,
            Err(error) => {
                // A guarded configuration read can report stale ownership or
                // a stale manifest revision before any write is attempted.
                self.fence_persistence();
                return Err(error);
            }
        };
        let request = if let Some(shared) = &self.shared {
            let mut records = native_changes
                .iter()
                .map(|(_, record, value)| (record.clone(), value.clone()))
                .collect::<Vec<_>>();
            for record in observed {
                ensure!(record.value.is_some(), "observed native status is missing");
                records.push((record.clone(), record.value));
            }
            let mut request = shared.prepare_records(&bytes, records)?;
            let retired = self.manifest.feeds.iter().filter_map(|(id, entry)| {
                let old = entry.resume.as_ref()?;
                let data = &old.schema_ref;
                let current = next.feeds.get(id).and_then(|feed| feed.resume.as_ref());
                (!current.is_some_and(|plan| plan.token == old.token)).then_some(data.epoch)
            });
            let publish = next
                .feeds
                .values()
                .filter_map(|entry| entry.resume.as_ref())
                .map(|plan| &plan.schema_ref)
                .find(|record| record.epoch == shared.revision());
            shared.prepare_resume(&mut request, publish, retired, self.resume_staging)?;
            Some(request)
        } else {
            None
        };
        // Preparation only reads metadata. Fence on cancellation once an
        // authoritative write can be in flight.
        let mut pending = PendingManifest(Some(self.fatal.clone()));
        let result = async {
            if let (Some(shared), Some(request)) = (&mut self.shared, request) {
                shared.commit_prepared(request).await?;
            }
            let path = self.directory.join("changefeeds.json");
            let mut options = OpenOptions::new();
            options.write(true).create(true).truncate(true);
            #[cfg(unix)]
            {
                use std::os::unix::fs::OpenOptionsExt;
                options.mode(0o600);
            }
            let tmp = self.directory.join("changefeeds.tmp");
            let mut file = options.open(&tmp)?;
            file.write_all(&bytes)?;
            file.sync_all()?;
            fs::rename(tmp, path)?;
            File::open(&self.directory)?.sync_all()?;
            Ok(())
        }
        .await;
        if result.is_err() {
            self.fence_persistence();
        } else {
            for (id, mut record, value) in native_changes {
                if value.is_some() {
                    record.revision = self.shared.as_ref().unwrap().revision() as i64;
                    record.value = value;
                    self.native_records.insert(id, record);
                } else {
                    self.native_records.remove(&id);
                }
            }
            self.gc_updates.send_replace(Some(GcState {
                manifest: next.clone(),
                revision: self.shared.as_ref().map(|shared| shared.revision()),
            }));
            for (id, entry) in &next.feeds {
                if self.manifest.feeds.get(id).is_some_and(|previous| {
                    previous.generation != entry.generation
                }) {
                    self.stats.remove(id);
                    self.progress_retry.remove(id);
                }
            }
            self.finishing.retain(|id| {
                next.feeds.get(id).is_some_and(|entry| {
                    let previous = &self.manifest.feeds[id];
                    entry.state == "normal"
                        && entry.target_ts == previous.target_ts
                        && entry.generation == previous.generation
                })
            });
            self.resume_staging = false;
            self.manifest = next;
        }
        pending.0 = None;
        result
    }

    fn fence_persistence(&mut self) {
        self.closing = true;
        for worker in self.workers.values() {
            let _ = worker.stop.send(true);
        }
        let _ = self.fatal.send(true);
    }

    fn config(&self, id: &str) -> Config {
        let entry = &self.manifest.feeds[id];
        let mut config = self.base.clone();
        config.gc_revision = self.shared.as_ref().map(|shared| shared.revision());
        if let Some(placement) = self.placements.get(id) {
            config.authority = Some(placement.authority.clone());
            config.gc_revision = Some(placement.authority.epoch);
        }
        config = maintainer::project(config, entry);
        config
    }

    async fn reconcile_file_admissions(
        &self,
        spec: &crate::storage::Spec,
        feed: &str,
    ) -> Result<()> {
        let Some(authority) = &self.base.authority else {
            return Ok(());
        };
        let committed = self.committed_admissions();
        crate::storage::Storage::reconcile_admissions(
            spec,
            feed,
            authority,
            false,
            |reserved, nonce, scope| {
                committed
                    .get(reserved)
                    .is_some_and(|(id, recorded)| id == nonce && recorded == scope)
            },
        )
        .await
    }

    fn committed_admissions(&self) -> crate::mq::topic_group::CommittedAdmissions {
        self.manifest
            .feeds
            .iter()
            .filter(|(_, entry)| entry.state != "removing")
            .filter_map(|(id, entry)| {
                let native = entry.native.as_ref()?;
                let scope = entry.admission_scope()?;
                Some((self.key(id), (native.gid.admission_key(), scope)))
            })
            .collect()
    }

    async fn reconcile_broker_admissions(
        &self,
        id: &str,
        spec: &crate::mq::Spec,
        down: &mut MySqlConnection,
    ) -> Result<()> {
        if let Some(authority) = &self.base.authority {
            let committed = self.committed_admissions();
            crate::mq::topic_group::reconcile_feed(
                down,
                spec,
                &self.key(id),
                authority,
                false,
                |feed, nonce, scope| committed.get(feed).is_some_and(|(id, saved)| id == nonce && saved == scope),
            )
            .await?;
        }
        Ok(())
    }

    async fn feed_pd(&self, id: &str) -> Result<Pd> {
        self.feed_source(id)?.bound_pd().await
    }
    fn feed_source(&self, id: &str) -> Result<Config> {
        let mut config = self.base.clone();
        config.keyspace = self
            .manifest
            .feeds
            .get(id)
            .context("missing changefeed source binding")?
            .keyspace
            .clone();
        config.gc_revision = self.shared.as_ref().map(|shared| shared.revision());
        Ok(config)
    }
    async fn source_pd(&self) -> Result<Pd> {
        self.base.connect_pd()
            .await?
            .with_gc_ttl(self.base.gc_ttl)
            .with_gc_scope(
                self.base.authority.as_ref(),
                self.shared.as_ref().map(|shared| shared.revision()),
            )
    }
    fn describe(&self, error: impl std::fmt::Display) -> String {
        let mut description = error.to_string();
        for url in [
            &self.base.upstream,
            &self.base.downstream,
            &self.base.pd,
            &self.base.status,
        ] {
            description = mask_description_uri(&description, url);
        }
        for feed in self.manifest.feeds.values() {
            if let Some(native) = &feed.native {
                for uri in std::iter::once(&native.sink_uri).chain(native.downstream.as_ref()) {
                    description = mask_description_uri(&description, uri);
                }
            }
        }
        description
    }
    fn key(&self, id: &str) -> String {
        self.manifest.feeds.get(id).map_or_else(
            || {
                format!(
                    "{}:managed:{}:{id}",
                    self.manifest.binding.cluster_id, self.manifest.controller_id
                )
            },
            |entry| {
                entry.runtime_key(
                    self.manifest.binding.cluster_id,
                    &self.manifest.controller_id,
                )
            },
        )
    }
    fn redo(&self, id: &str) -> Result<Option<RedoLaunch>> {
        let entry = &self.manifest.feeds[id];
        entry
            .redo
            .as_ref()
            .map(|spec| {
                let generation = entry
                    .generation
                    .as_deref()
                    .context("missing redo generation")?;
                Ok(RedoLaunch {
                    location: spec.location(
                        &self.manifest.controller_id,
                        &entry.storage_key(),
                        generation,
                    )?,
                    owner: format!("{}/redo/{generation}", self.key(id)),
                    quota: spec.disk_quota_bytes,
                    retention: spec.retention_seconds,
                    native_gc: entry.native.is_some(),
                    compression: spec.compression,
                    flush_concurrency: spec.flush_concurrency,
                })
            })
            .transpose()
    }
    async fn prepare(&mut self, id: &str) -> Result<Engine> {
        self.reconcile_mq_binding(id).await?;
        self.restore_placement(id).await?;
        Engine::open(
            self.config(id),
            self.manifest.feeds[id].filter.clone(),
            self.key(id),
            self.redo(id)?,
        )
        .await
    }
    async fn launch(&mut self, id: &str, prepared: Option<Engine>) -> Result<()> {
        // Native create/resume is asynchronous. Admission belongs to a whole
        // scheduler batch, so a full budget queues the normal feed without
        // advancing its durable checkpoint or retaining an idle Engine.
        if self.recovery.pending_startup(id) || self.recovery.failures.contains_key(id) {
            return Ok(());
        }
        if self.base.authority.is_some() && (self.coordinator_operations.ticket(id).is_none()
            || self.coordinator_operations.kind(id) == Some(&coordinator_schedule::Kind::Stop)) {
            return Ok(());
        }
        self.launch_reserved(id, prepared).await
    }
    async fn launch_reserved(&mut self, id: &str, mut prepared: Option<Engine>) -> Result<()> {
        self.cancel_bootstrap(id).await?;
        self.reconcile_mq_binding(id).await?;
        if let Some(record) = self.native_record(id).await? {
            let expected =
                native_metadata::info(&self.manifest.feeds[id], self.manifest.binding.cluster_id)?
                    .unwrap();
            ensure!(
                native_metadata::sink(&record, &expected)? == expected["sink-uri"],
                "native configuration changed; resume the stopped feed before launching it"
            );
        }
        self.finishing.remove(id);
        if self.select_placement(id).await? {
            drop(prepared.take());
            return self.launch_remote(id);
        }
        let admission = self.launch_admission(id)?;
        let config = self.config(id);
        let (stop, mut control) = Control::new(config.upstream.clone());
        control.stats = self.stats.entry(id.into()).or_default().clone();
        let id_owned = self.key(id);
        let filter = self.manifest.feeds[id].filter.clone();
        let redo = self.redo(id).expect("validated redo manifest");
        let delivery = redo
            .as_ref()
            .map(|_| Arc::new(crate::redo::managed::Delivery::default()));
        if let Some(delivery) = &delivery {
            self.delivery.insert(id.to_string(), delivery.clone());
        }
        let mut failed = self.fatal.subscribe();
        let (started, ready) = watch::channel(false);
        let mut cancelled = stop.subscribe();
        let run = async move {
            tokio::select! {
                _ = crate::presence::fenced(&mut cancelled) => return Ok(()),
                result = admission.run() => result?,
            }
            execute(config, filter, id_owned, redo, prepared, control, delivery, Some(started)).await
        };

        // Ownership loss is terminal. Drop the worker and its SQL transaction;
        // ordinary pause still uses its existing committed-boundary stop path.
        let task = tokio::spawn(async move {
            tokio::select! {biased;
                _=crate::presence::fenced(&mut failed)=>Err(anyhow::anyhow!("controller ownership lost")),
                result=run=>result,
            }
        });
        let operation = self.coordinator_operations.ticket(id);
        self.workers.insert(id.to_string(), Running { stop, task, ready, operation });
        Ok(())
    }
    async fn stop(&mut self, id: &str) -> Result<()> {
        self.stop_worker(id).await?
    }

    async fn stop_for_lifecycle(&mut self, id: &str) -> Result<()> {
        if let Err(error) = self.stop_worker(id).await? {
            log::warn!("changefeed {id} worker exited while stopping: {}", self.describe(format!("{error:#}")));
        }
        Ok(())
    }

    // The outer result is the stop/fence acknowledgement. A worker that
    // already failed can still be safely paused, resumed or removed.
    async fn stop_worker(&mut self, id: &str) -> Result<Result<()>> {
        let operation = if self.coordinator_operations.kind(id) == Some(&coordinator_schedule::Kind::Stop) {
            self.coordinator_operations.ticket(id)
        } else if self.manifest.feeds.get(id).is_some_and(|feed| feed.state != "normal") {
            Some(self.coordinator_operations.stop(id)?)
        } else {
            None
        };
        self.cancel_bootstrap(id).await?;
        // Retain the join handle if an HTTP request is disconnected while it
        // waits. A later pause/remove must still join this exact worker.
        let result = if let Some(worker) = self.workers.get_mut(id) {
            let _ = worker.stop.send(true);
            match (&mut worker.task).await {
                Ok(result) => result,
                Err(error) => Err(error.into()),
            }
        } else {
            Ok(())
        };
        self.workers.remove(id);
        self.guard_placement(id).await?;
        // Publishing work.run=false alone is insufficient: SQL fencing above
        // must return successfully before the stop reservation is acknowledged.
        if let Some(operation) = operation {
            self.coordinator_operations.complete(&operation);
        }
        Ok(result)
    }
    async fn connect(&self, id: &str) -> Result<MySqlConnection> {
        connect_feed(self.manifest.feeds[id].downstream(&self.base.downstream)).await
    }
    fn target_update(
        &self,
        id: &str,
        target: u64,
    ) -> Result<native_config::TargetBoundary, ApiError> {
        use native_config::TargetBoundary;
        let entry = &self.manifest.feeds[id];
        if target <= entry.start_ts.unwrap_or(0) {
            return Err(bad(
                "[CDC:ErrTargetTsBeforeStartTs]target_ts must exceed start_ts",
            ));
        }
        if self.workers.contains_key(id) || entry.draining || entry.resume.is_some() {
            return Err(bad(
                "[CDC:ErrChangefeedUpdateRefused]previous lifecycle operation is still draining",
            ));
        }
        if entry.blackhole() {
            return Ok(TargetBoundary::Blackhole {
                authority: Box::new(self.base.authority.clone().context("missing coordinator authority")?),
                key: self.key(id),
                cluster: self.manifest.binding.cluster_id,
                start: entry.start_ts.context("missing blackhole baseline")?,
            });
        }
        if let Some(redo) = self.redo(id)? {
            return Ok(TargetBoundary::Redo { location: redo.location, owner: redo.owner });
        }
        Ok(TargetBoundary::Sql {
            config: Box::new(self.config(id)),
            key: self.key(id),
            cluster: self.manifest.binding.cluster_id,
        })
    }
    fn base_info(&self, id: &str) -> Value {
        let feed = &self.manifest.feeds[id];
        let mut info = json!({"id": feed.id, "keyspace": feed.keyspace_name(), "upstream_id": self.manifest.binding.cluster_id, "table": feed.table, "state": feed.state, "error": feed.error, "snapshot": feed.snapshot, "snapshot_batch_size": feed.batch_size, "checkpoint_tso": null, "snapshot_done": false, "rows_copied": 0});
        info["maintainer_addr"] = json!(if feed.state == "normal" {
            self.placements
                .get(id)
                .filter(|p| p.work.run)
                .map_or(self.address.as_str(), |p| p.work.address.as_str())
        } else {
            ""
        });
        info["target_ts"] = json!(feed.target_ts);
        if feed.native.is_some() {
            info["last_error"] = json!(feed.last_error);
        }
        if feed.native.is_some() || self.base.authority.is_some() {
            info["coordinator_checkpoint_tso"] = json!(self.coordinator_checkpoint(id));
        }
        if let Some(ts) = feed.start_ts {
            info["start_ts"] = json!(ts);
        }
        if let Some(filter) = &feed.filter {
            info["filter"] = json!(filter);
            info["table"] = Value::Null;
            info["tables"] = json!([]);
        }
        info["kafka"] = json!(feed.kafka);
        info["pulsar"] = json!(feed
            .pulsar
            .as_ref()
            .map(crate::pulsar::Spec::without_inline_auth));
        info["storage"] = json!(feed.storage);
        if let Some(plugin) = &feed.sink_plugin {
            info["sink_plugin"] = json!(plugin.sink_plugin);
        }
        info["sorter"] = json!(feed.sorter);
        info["sorter_stats"] = self
            .stats
            .get(id)
            .map_or(Value::Null, |stats| stats.snapshot());
        if feed.state == "normal" && !info["sorter_stats"]["warning"].is_null() {
            info["state"] = json!("warning");
            info["last_warning"] = info["sorter_stats"]["warning"].clone();
            info["last_warning"]["addr"] = info["maintainer_addr"].clone();
        }
        info["draining"] = json!(feed.draining);
        info["replica_config"] = json!({"consistent":feed.redo,"force_replicate":feed.force_replicate,"integrity":feed.integrity});
        info
    }
    fn info_target(&self, id: &str) -> Result<InfoTarget> {
        let feed = &self.manifest.feeds[id];
        if let Some(redo) = self.redo(id)? {
            let mut delivery = self
                .placements
                .get(id)
                .and_then(|p| p.delivery())
                .unwrap_or_else(|| self.delivery.get(id).map_or(Value::Null, |d| d.snapshot()));
            if delivery.is_null() {
                delivery = json!({"state":if feed.state=="normal"{"initializing"}else{"stopped"},"error":null});
            }
            if feed.state != "normal" {
                delivery["state"] = json!(if feed.draining { "draining" } else { "stopped" });
            }
            if let Some(error) = delivery["error"].as_str() {
                delivery["error"] = json!(self.describe(error));
            }
            Ok(InfoTarget::Redo {
                location: redo.location,
                owner: redo.owner,
                delivery,
                single_table: feed.filter.is_none(),
            })
        } else if feed.blackhole() {
            Ok(InfoTarget::Blackhole {
                authority: Box::new(self.base.authority.clone().context("missing coordinator authority")?),
                key: self.key(id),
                cluster_id: self.manifest.binding.cluster_id,
                start: feed.start_ts.context("missing blackhole baseline")?,
            })
        } else {
            let config = self.config(id);
            if config.native_sql() {
                return Ok(InfoTarget::NativeSql {
                    config: Box::new(config),
                    key: self.key(id),
                });
            }
            Ok(InfoTarget::Sql {
                uri: feed.downstream(&self.base.downstream).to_owned(),
                key: self.key(id),
                table: feed.table.clone(),
                native: feed.native.is_some(),
            })
        }
    }

    async fn info(&self, id: &str) -> Result<Value> {
        self.info_target(id)?.read(self.base_info(id)).await
    }
    #[cfg(test)]
    async fn finish_drain(&self, id: &str) -> Result<()> {
        self.lifecycle_target(id)?.drain().await
    }

    fn resume_target(&self, id: &str) -> Result<recovery::ResumeReset> {
        let entry = &self.manifest.feeds[id];
        let mut source = self.base.clone();
        source.keyspace = entry.keyspace.clone();
        source.gc_revision = self.shared.as_ref().map(|shared| shared.revision());
        Ok(recovery::ResumeReset {
            plan: entry.resume.clone().context("missing resume intent")?,
            shared: self.shared.clone().context("missing shared resume store")?,
            config: self.config(id),
            source,
            storage: entry.storage.clone(),
            key: self.key(id),
            cluster: self.manifest.binding.cluster_id,
        })
    }

    async fn finish_resume(&mut self, id: &str, activate: bool) -> Result<()> {
        self.stop_for_lifecycle(id).await?;
        self.reconcile_mq_binding(id).await?;
        let target = self.resume_target(id)?;
        let pd = target.apply().await?;
        self.complete_resume(id, &target.plan, activate).await?;
        target.release(pd).await;
        if activate {
            self.launch(id, None).await?;
        }
        Ok(())
    }

    async fn complete_resume(&mut self, id: &str, plan: &crate::resume::Plan, activate: bool) -> Result<()> {
        let mut next = self.manifest.clone();
        let entry = next.feeds.get_mut(id).context("missing resuming changefeed")?;
        ensure!(
            entry.resume.as_ref().is_some_and(|current| current.token == plan.token),
            "changefeed resume intent changed"
        );
        entry.checkpoint_override = Some(plan.ts);
        // The reset token starts a new checkpoint generation even at the same TSO.
        entry.generation = Some(plan.token.clone());
        entry.resume = None;
        entry.state = if activate { "normal" } else { "stopped" }.into();
        entry.draining = false;
        entry.error = None;
        entry.last_error = None;
        self.persist(next).await
    }

    async fn reap(&mut self) -> Result<()> {
        let finished = self
            .workers
            .iter()
            .filter(|(_, worker)| worker.task.is_finished())
            .map(|(id, _)| id.clone())
            .collect::<Vec<_>>();
        for id in finished {
            let worker = self.workers.remove(&id).unwrap();
            let operation = worker.operation.clone();
            let stopping = *worker.stop.borrow();
            let result = worker.task.await;
            if stopping && self.coordinator_operations.ticket(&id).is_some() {
                // The pending stop or move must still fence the old placement.
                continue;
            }
            // A disconnected HTTP pause/remove retains this handle. Finishing
            // its drain must preserve the already durable requested state.
            if self.manifest.feeds[&id].state != "normal" || self.recovery.failures.contains_key(&id) {
                continue;
            }
            let error = match result {
                Ok(Err(e)) if e.is::<maintainer::Lost>() => {
                    if let Some(operation) = operation {
                        self.coordinator_operations.complete(&operation);
                    }
                    continue;
                }
                Ok(Err(e)) if e.is::<crate::worker::Finished>() => {
                    if let Some(operation) = operation {
                        self.coordinator_operations.complete(&operation);
                    }
                    ensure!(
                        self.manifest.feeds[&id].target_ts != 0,
                        "worker finished without target_ts"
                    );
                    self.stats
                        .entry(id.clone())
                        .or_default()
                        .sink_checkpoint_ts
                        .fetch_max(
                            self.manifest.feeds[&id].target_ts,
                            std::sync::atomic::Ordering::Relaxed,
                        );
                    self.finishing.insert(id.clone());
                    continue;
                }
                Ok(Err(e)) => e,
                Err(e) => anyhow::Error::from(e).context("worker task"),
                Ok(Ok(())) => anyhow::anyhow!("worker exited unexpectedly"),
            };
            log::error!("changefeed={id} failed: {error:#}");
            let address = self.placements.get(&id)
                .map_or(self.address.as_str(), |p| p.work.address.as_str()).to_owned();
            let bootstrap_capture = self.placements.get(&id).map_or_else(
                || self.base.authority.as_ref().map(|a| a.capture_id.clone()),
                |p| Some(p.work.target.clone()),
            );
            self.recovery.failures.insert(id, recovery::Failure {
                error: Arc::new(error),
                address,
                bootstrap_capture,
                gc: false,
            });
        }
        self.finish_worker_failures().await;
        Ok(())
    }

    async fn finish_worker_failures(&mut self) {
        let ids = self.recovery.failures.keys().cloned().collect::<Vec<_>>();
        for id in ids {
            if let Err(error) = self.finish_worker_failure(&id).await {
                log::warn!("changefeed {id} failure recovery: {}", self.describe(format!("{error:#}")));
            }
        }
    }

    async fn finish_worker_failure(&mut self, id: &str) -> Result<()> {
        let entry = &self.manifest.feeds[id];
        let failure = &self.recovery.failures[id];
        if self.workers.contains_key(id) || self.lifecycle.contains_key(id) || self.lifecycle_reserved(id) || entry.state == "removing"
            || (entry.state != "normal" && !failure.gc)
            || !self.placement_fenced(id).await?
        {
            return Ok(());
        }
        let failure = &self.recovery.failures[id];
        let error = failure.error.clone();
        let gc = failure.gc;
        let bootstrap_capture = failure.bootstrap_capture.clone();
        // Resolve the boundary before consuming the failure. Transient read
        // errors leave it queued for the next recovery round.
        let bootstrap =
            if let (Some(capture), Some(authority)) = (bootstrap_capture, &self.base.authority) {
                if bootstrap::schema_failure(&error) {
                    Some((
                        capture,
                        authority.captures().await?,
                        self.bootstrap_checkpoint(id).await?,
                    ))
                } else {
                    None
                }
            } else {
                None
            };
        let mut next = self.manifest.clone();
        let feed = next.feeds.get_mut(id).context("missing failed changefeed")?;
        feed.draining = feed.redo.is_some();
        feed.fail(&failure.address, &error, self.describe(format!("{error:#}")));
        if gc {
            feed.resume = None;
        }
        self.persist(next).await?;
        if let Some(operation) = self.coordinator_operations.ticket(id) {
            self.coordinator_operations.complete(&operation);
        }
        self.recovery.failures.remove(id);
        if let Some((capture, members, checkpoint)) = bootstrap {
            self.retain_bootstrap(id, capture, members, checkpoint)
                .await?;
        }
        Ok(())
    }
    async fn fail_stale_gc(
        &mut self,
        revision: Option<u64>,
        failures: Vec<(String, anyhow::Error)>,
    ) -> Result<()> {
        // Ignore observations from before a pause/resume/remove or another
        // manifest mutation. A fresh GC round will check the current revision.
        if revision != self.shared.as_ref().map(|shared| shared.revision()) {
            return Ok(());
        }
        for (id, error) in failures {
            if self.lifecycle.contains_key(&id) || self.lifecycle_reserved(&id)
                || !self.manifest.feeds.get(&id).is_some_and(Entry::needs_gc)
            {
                continue;
            }
            ensure!(crate::source::gc_ttl::fast_fail_code(running_error_code(&error)), "non-GC failure in stale checkpoint report");
            if let Some(worker) = self.workers.get(&id) {
                worker.stop.send_replace(true);
            }
            self.recovery.failures.insert(id, recovery::Failure {
                error: Arc::new(error),
                address: self.address.clone(),
                bootstrap_capture: None,
                gc: true,
            });
        }
        self.finish_worker_failures().await;
        Ok(())
    }

    async fn maintain(&mut self) -> Result<()> {
        self.prune_bootstraps().await?;
        self.reap().await?;
        self.coordinator_tick(true).await?;
        let missing = self
            .manifest
            .feeds
            .iter()
            .filter(|(id, e)| {
                e.state == "normal"
                    && e.resume.is_none()
                    && !self.workers.contains_key(*id)
                    && !self.finishing.contains(*id)
            })
            .map(|(id, _)| id.clone())
            .collect::<Vec<_>>();
        if self.base.authority.is_none() {
            for id in missing {
                self.launch(&id, None).await?;
            }
        }
        Ok(())
    }
    async fn shutdown(&mut self) {
        self.closing = true;
        self.lifecycle.clear();
        self.recovery = recovery::Recovery::default();
        for (_, task) in std::mem::take(&mut self.bootstraps) {
            task.close().await;
        }
        for worker in self.workers.values() {
            let _ = worker.stop.send(true);
        }
        for (id, worker) in std::mem::take(&mut self.workers) {
            if let Err(e) = worker.task.await {
                log::warn!("changefeed={id} shutdown: {e}");
            }
        }
    }
}

#[derive(Clone, Debug)]
struct ApiError(StatusCode, String);
impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let code = self
            .1
            .strip_prefix("[CDC:")
            .and_then(|message| message.split_once(']'))
            .map(|(code, _)| format!("CDC:{code}"))
            .unwrap_or_else(|| format!("CDC:Err{}", self.0.as_u16()));
        (
            self.0,
            Json(json!({"error_code": code, "error_msg": self.1})),
        )
            .into_response()
    }
}
impl From<anyhow::Error> for ApiError {
    fn from(error: anyhow::Error) -> Self {
        if let Some(capacity) = error.downcast_ref::<crate::presence::ManifestCapacity>() {
            return Self(StatusCode::PAYLOAD_TOO_LARGE, format!("[CDC:ErrManifestCapacity]{capacity}"));
        }
        if error.is::<crate::resume::SameCluster>() {
            return resume_error(error);
        }
        log::warn!("control API: {error:#}");
        Self(
            StatusCode::INTERNAL_SERVER_ERROR,
            "operation failed; inspect server log".into(),
        )
    }
}
fn native_sink_error_code(error: &anyhow::Error) -> &'static str {
    if error.is::<crate::kafka::replication::Error>() {
        return "CDC:ErrKafkaAdminAPI";
    }
    if error.is::<crate::kafka::retry::Error>() {
        return "CDC:ErrKafkaInvalidConfig";
    }
    error
        .downcast_ref::<crate::kafka::timeouts::Error>()
        .map(|error| error.code())
        .unwrap_or("CDC:ErrSinkURIInvalid")
}
/// Match the native API's wrapping of sink.Verify errors, including URI masking.
fn native_kafka_verification_message(uri: &str, error: &anyhow::Error) -> String {
    format!(
        "[CDC:ErrSinkURIInvalid]sink uri invalid '{}': {error:#}",
        crate::compat::uri::mask_sensitive_for_error(uri)
    )
}
fn native_sink_verification_error(uri: &str, error: anyhow::Error) -> PreflightError {
    if crate::kafka::is_kafka(uri) {
        PreflightError::new(
            "CDC:ErrSinkURIInvalid",
            native_kafka_verification_message(uri, &error),
        )
    } else {
        PreflightError::new(native_sink_error_code(&error), error)
    }
}
fn native_mq_sink_verification_error(uri: &str, error: anyhow::Error) -> ApiError {
    if crate::kafka::is_kafka(uri) {
        bad(native_kafka_verification_message(uri, &error))
    } else {
        bad(error)
    }
}
fn native_mq_runtime_guard_error(uri: &str, error: anyhow::Error) -> ApiError {
    if crate::kafka::is_kafka(uri)
        && (error.is::<crate::kafka::timeouts::Error>()
            || error.is::<crate::kafka::retry::Error>()
            || error.is::<crate::kafka::replication::Error>()
            || error.to_string().starts_with("[CDC:ErrKafkaInvalidConfig]"))
    {
        native_mq_sink_verification_error(uri, error)
    } else {
        native_runtime_guard_error(error)
    }
}
fn native_runtime_guard_error(error: anyhow::Error) -> ApiError {
    if error.is::<crate::kafka::timeouts::Error>()
        || error.is::<crate::kafka::retry::Error>()
        || error.is::<crate::kafka::replication::Error>()
    {
        ApiError(StatusCode::INTERNAL_SERVER_ERROR, error.to_string())
    } else {
        bad(format!("[CDC:ErrRustUnsupportedFeature]{error}"))
    }
}
fn bad(error: impl ToString) -> ApiError {
    ApiError(StatusCode::BAD_REQUEST, error.to_string())
}
fn exists(manager: &Manager, id: &str) -> std::result::Result<(), ApiError> {
    let raw = if !manager.manifest.binding.kernel.classic() {
        manager
            .manifest
            .feeds
            .get(id)
            .map(|entry| entry.id.as_str())
            .or_else(|| {
                id.strip_prefix("keyspace:")
                    .and_then(|tail| tail.split_once(':'))
                    .and_then(|(scope, name)| {
                        scope
                            .parse::<u32>()
                            .ok()
                            .filter(|n| *n <= 0xffffff && n.to_string() == scope)
                            .map(|_| name)
                    })
            })
            .unwrap_or(id)
    } else {
        id
    };
    validate_id(raw).map_err(bad)?;
    if manager.closing || *manager.fatal.borrow() {
        return Err(ApiError(
            StatusCode::SERVICE_UNAVAILABLE,
            "server is stopping".into(),
        ));
    }
    if !manager.manifest.feeds.contains_key(id) {
        return Err(ApiError(
            StatusCode::NOT_FOUND,
            "changefeed not found".into(),
        ));
    }
    Ok(())
}
#[derive(Default, Deserialize)]
struct ApiQuery {
    #[serde(skip)]
    selected: Option<api_scope::Selected>,
    keyspace: Option<String>,
    state: Option<String>,
}
fn query(query: &ApiQuery) -> std::result::Result<(), ApiError> {
    if query.selected.as_ref().is_some_and(|s| !s.kind.classic()) {
        return Ok(());
    }
    if query
        .keyspace
        .as_deref()
        .is_some_and(|v| !v.is_empty() && v != "default")
    {
        return Err(bad("only keyspace=default is supported"));
    }
    Ok(())
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Create {
    changefeed_id: String,
    #[serde(default)]
    sink_uri: Option<String>,
    #[serde(default)]
    replica_config: crate::redo::managed::ReplicaConfig,
    #[serde(default)]
    routes: Vec<crate::mq::Route>,
    #[serde(default)]
    sorter: Option<crate::sorter::Spec>,
    #[serde(default)]
    table: String,
    #[serde(default)]
    filter: Option<crate::filter::Spec>,
    #[serde(default = "yes")]
    snapshot: bool,
    #[serde(default)]
    start_ts: Option<u64>,
    #[serde(default)]
    target_ts: u64,
    #[serde(default = "batch")]
    snapshot_batch_size: usize,
    #[serde(default)]
    pause: bool,
}
fn yes() -> bool {
    true
}
fn batch() -> usize {
    256
}
fn ensure_request(input: &Create) -> std::result::Result<(), ApiError> {
    if input.table.is_empty() == input.filter.is_none() {
        return Err(bad("provide exactly one of table or filter"));
    }
    if let Some(filter) = &input.filter {
        filter.compile().map_err(bad)?;
    }
    Ok(())
}

enum AdmissionTarget {
    File(crate::storage::Spec),
    Broker(crate::mq::topic_group::Admission, crate::mq::Spec),
}

impl AdmissionTarget {
    fn has_initializing_peer(&self, manager: &Manager) -> bool {
        manager.admission_peers().any(|entry| {
            entry.state == "normal"
                && match self {
                    Self::File(spec) => entry.storage.as_ref().is_some_and(|other| {
                        other.cleanup.is_none() && crate::storage::shares_local_path(spec, other)
                    }),
                    Self::Broker(_, spec) => entry.mq().is_some_and(|other| {
                        crate::mq::topic_group::same_topic(spec, &other, true)
                    }),
                }
        })
    }
}

impl Manager {
    fn admission_peers(&self) -> impl Iterator<Item = &Entry> {
        self.manifest
            .feeds
            .values()
            .filter(|entry| entry.state != "removing" && entry.admission_scope().is_some())
    }

    fn check_native_create_open(&self) -> std::result::Result<(), PreflightError> {
        if self.closing || *self.fatal.borrow() {
            return Err(PreflightError::new(
                "CDC:ErrServerIsClosed",
                "server is stopping",
            ));
        }
        Ok(())
    }

    async fn check_native_create_name(
        &self,
        namespace: &str,
        name: &str,
    ) -> std::result::Result<(), PreflightError> {
        if self
            .manifest
            .feeds
            .values()
            .any(|entry| entry.id == name && entry.keyspace_name() == namespace)
        {
            return Err(PreflightError::already_exists(name));
        }
        if let Some(shared) = &self.shared {
            let record = shared
                .read_record(native_metadata::keyspace_key(
                    &self.manifest.binding.cdc_cluster_id,
                    namespace,
                    name,
                ))
                .await?;
            if record.value.is_some() {
                return Err(PreflightError::already_exists(name));
            }
        }
        Ok(())
    }
}

enum SinkReservation {
    File(crate::storage::Reservation),
    Broker(crate::mq::topic_group::Reservation),
}

impl SinkReservation {
    fn retain_on_recovery(&mut self) {
        match self {
            Self::File(held) => held.retain_on_recovery(),
            Self::Broker(held) => held.retain_on_recovery(),
        }
    }

    fn cancel_on_drop(&mut self) {
        match self {
            Self::File(held) => held.cancel_on_drop(),
            Self::Broker(held) => held.cancel_on_drop(),
        }
    }
}

struct CreateAdmission<'a> {
    id: &'a str,
    name: &'a str,
    namespace: &'a str,
    gid: &'a crate::native_create::Gid,
    request: &'a Value,
    replica: &'a Value,
}

async fn reserve_sink_admission<'a>(
    state: &'a Mutex<Manager>,
    mut manager: MutexGuard<'a, Manager>,
    pd: &mut Pd,
    create: CreateAdmission<'_>,
    mut start: u64,
) -> std::result::Result<(MutexGuard<'a, Manager>, u64, Option<SinkReservation>), PreflightError> {
    let uri = create.request["sink_uri"].as_str().unwrap_or_default();
    let Some(authority) = manager.base.authority.as_ref().filter(|_| {
        crate::storage::is_local(uri)
            || crate::kafka::is_kafka(uri)
            || crate::pulsar::is_pulsar(uri)
    }) else {
        return Ok((manager, start, None));
    };
    let filter = crate::native_create::filter(create.replica)
        .map_err(|error| PreflightError::new("CDC:ErrFilterRuleInvalid", error))?;
    let Some(mut scope) = crate::storage::ShareScope::new(&filter, start) else {
        return Ok((manager, start, None));
    };
    if !crate::table_route::Spec::from_replica(create.replica)?.is_empty() {
        return Ok((manager, start, None));
    }

    let feed = manager.key(create.id);
    let nonce = create.gid.admission_key();
    if crate::kafka::is_kafka(uri)
        && !crate::mq::topic_group::native_kafka_topic_peer(
            uri,
            create.replica,
            manager.admission_peers().filter_map(Entry::mq),
        )
        .map_err(|error| PreflightError::new(native_sink_error_code(&error), error))?
    {
        return Ok((manager, start, None));
    }
    let spec = crate::mq::Spec::native(uri, create.replica)
        .map_err(|error| PreflightError::new(native_sink_error_code(&error), error))?;
    let backend = match spec {
        crate::mq::Spec::Storage(spec) if spec.cleanup.is_none() => {
            manager.reconcile_file_admissions(&spec, &feed).await?;
            AdmissionTarget::File(spec)
        }
        spec @ (crate::mq::Spec::Kafka(_) | crate::mq::Spec::Pulsar(_)) => {
            use crate::mq::topic_group::{same_topic, Admission};
            if !manager.admission_peers().any(|entry| {
                entry
                    .mq()
                    .is_some_and(|other| same_topic(&spec, &other, false))
            }) {
                return Ok((manager, start, None));
            }
            let runtime = spec
                .for_capture(
                    &manager.address,
                    Some(&crate::kafka::client_id::Identity::native(create.name)),
                )
                .map_err(|error| PreflightError::new(native_sink_error_code(&error), error))?;
            let Some(admission) =
                Admission::open(&runtime, &manager.base.downstream, &feed, authority)
                    .await
                    .map_err(|error| PreflightError::new(native_sink_error_code(&error), error))?
            else {
                return Ok((manager, start, None));
            };
            AdmissionTarget::Broker(admission, spec)
        }
        _ => return Ok((manager, start, None)),
    };
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    let choose_default = create.request["start_ts"].as_u64().unwrap_or(0) == 0;
    let target = create.request["target_ts"].as_u64().unwrap_or(0);
    loop {
        let authority = manager
            .base
            .authority
            .as_ref()
            .context("missing sink admission authority")?;
        let held = match &backend {
            AdmissionTarget::File(spec) => {
                crate::storage::Storage::reserve_local(spec, &feed, &scope, &nonce, authority)
                    .await
                    .map(|held| held.map(SinkReservation::File))
            }
            AdmissionTarget::Broker(admission, _) => admission
                .reserve(
                    &feed,
                    &scope,
                    &nonce,
                    authority,
                    &Arc::new(manager.committed_admissions()),
                )
                .await
                .map(|held| held.map(SinkReservation::Broker)),
        };
        match held {
            Ok(Some(held)) => return Ok((manager, start, Some(held))),
            Ok(None) if !backend.has_initializing_peer(&manager) => {
                return Ok((manager, start, None));
            }
            Ok(None) if tokio::time::Instant::now() < deadline => {}
            Ok(None) => {
                return Err(PreflightError::new(
                    "CDC:ErrSinkURIInvalid",
                    "shared sink is still initializing",
                ))
            }
            // Native creation persists metadata before maintainer startup.
            // An explicit historical start cannot reserve this shared stream,
            // but it is not an invalid URI. The worker must still pass the
            // unchanged writable-membership check before publishing any data.
            Err(error) if !choose_default && error.is::<crate::storage::StartBeforeWatermark>() => {
                return Ok((manager, start, None));
            }
            Err(error)
                if choose_default
                    && error.is::<crate::storage::StartBeforeWatermark>()
                    && tokio::time::Instant::now() < deadline => {}
            Err(error) => return Err(PreflightError::new(native_sink_error_code(&error), error)),
        }

        // The scheduler needs this lock to start the peer that initializes
        // the group. Release it only between attempts, with no reservation.
        drop(manager);
        tokio::time::sleep(Duration::from_millis(50)).await;
        if choose_default {
            // The source snapshot has not been selected yet.
            let (physical, logical) = pd.tso().await?;
            start = (physical as u64) << 18 | logical as u64;
            if target > 0 && target <= start {
                return Err(PreflightError::new(
                    "CDC:ErrTargetTsBeforeStartTs",
                    "target_ts must exceed start_ts",
                ));
            }
            scope = crate::storage::ShareScope::new(&filter, start)
                .context("shared sink start could not be refreshed")?;
        }
        manager = state.lock().await;
        manager.check_native_create_open()?;
        manager
            .check_native_create_name(create.namespace, create.name)
            .await?;
    }
}

async fn create_native(
    State(state): State<Shared>,
    Query(q): Query<ApiQuery>,
    input: Bytes,
) -> std::result::Result<Json<Value>, PreflightError> {
    query(&q).map_err(|error| PreflightError::new("CDC:ErrAPIInvalidParam", error.1))?;
    let mut bound = PreflightError::bind(&input)?;
    let gid = crate::native_create::Gid::new();
    let supplied = bound["changefeed_id"].as_str().unwrap_or_default();
    let name = if supplied.is_empty() {
        gid.name()
    } else {
        supplied.to_owned()
    };
    if !crate::native_create::valid_id(&name) {
        return Err(PreflightError::new(
            "CDC:ErrAPIInvalidParam",
            "invalid changefeed_id",
        ));
    }
    let manager = state.lock().await;
    manager.check_native_create_open()?;
    let keyspace = manager
        .api_identity(&q)
        .map_err(|e| PreflightError::new("CDC:ErrAPIInvalidParam", e.1))?;
    let namespace = manager
        .api_namespace(&q)
        .map_err(|e| PreflightError::new("CDC:ErrAPIInvalidParam", e.1))?
        .to_owned();
    let id = manager
        .api_new_id(&q, &name)
        .map_err(|e| PreflightError::new("CDC:ErrAPIInvalidParam", e.1))?;
    if keyspace.as_ref().is_some_and(|scope| scope.id == 0) {
        return Err(PreflightError::new(
            "CDC:ErrAPIInvalidParam",
            "NextGen changefeeds do not support the default keyspace ID",
        ));
    }
    manager.check_native_create_name(&namespace, &name).await?;
    let uri = bound["sink_uri"].as_str().unwrap_or_default().to_owned();
    if uri.is_empty() {
        return Err(PreflightError::new(
            "CDC:ErrSinkURIInvalid",
            "sink_uri is empty, cannot create a changefeed without sink_uri",
        ));
    }
    let parsed = crate::compat::uri::Uri::parse(&uri)
        .map_err(|_| PreflightError::new("CDC:ErrSinkURIInvalid", "invalid sink URI"))?;
    crate::sink_plugin::require_for_uri(&uri)
        .map_err(|error| PreflightError::new("CDC:ErrSinkURIInvalid", error))?;
    let is_mq = matches!(
        parsed.scheme.as_str(),
        "kafka" | "kafka+ssl" | "pulsar" | "pulsar+ssl" | "pulsar+http" | "pulsar+https"
    );
    let topic = String::from_utf8_lossy(&parsed.path)
        .trim_matches('/')
        .to_owned();
    if is_mq && topic.is_empty() {
        return Err(PreflightError::new(
            "CDC:ErrSinkURIInvalid",
            "no topic is specified in sink-uri",
        ));
    }
    let mut pd = if manager.manifest.binding.kernel.classic() {
        manager.source_pd().await?
    } else {
        manager
            .api_pd(&q)
            .await
            .map_err(|e| PreflightError::new("CDC:ErrAPIInvalidParam", e.1))?
    };
    let (physical, logical) = pd.tso().await?;
    let now = (physical as u64) << 18 | logical as u64;
    let requested = bound["start_ts"].as_u64().unwrap_or(0);
    let start = if requested == 0 { now } else { requested };
    if start > now {
        return Err(PreflightError::new(
            "CDC:ErrAPIInvalidParam",
            "start_ts exceeds the current PD TSO",
        ));
    }
    let target = bound["target_ts"].as_u64().unwrap_or(0);
    if target > 0 && target <= start {
        return Err(PreflightError::new(
            "CDC:ErrTargetTsBeforeStartTs",
            "target_ts must exceed start_ts",
        ));
    }
    let mut prepared = crate::replica_validation::prepare(&bound, crate::preflight_storage::check)
        .await
        .map_err(|error| PreflightError::new("CDC:ErrInvalidReplicaConfig", error))?;
    let lease = format!(
        "{}:creating:{}:{id}:{}",
        pd.cluster_id,
        manager.manifest.controller_id,
        uuid::Uuid::new_v4()
    );
    let (mut manager, start, mut reservation) = reserve_sink_admission(
        &state,
        manager,
        &mut pd,
        CreateAdmission {
            id: &id,
            name: &name,
            namespace: &namespace,
            gid: &gid,
            request: &bound,
            replica: &prepared.replica,
        },
        start,
    )
    .await?;
    let result = async {
        bound["start_ts"] = json!(start);
        // A failed response can follow a successful PD lease write. Include
        // protection itself in the cleanup scope for failed creates.
        pd.protect(&lease, start).await.map_err(|error| {
            PreflightError::new(
                if error.to_string().contains("GC") {
                    "CDC:ErrStartTsBeforeGC"
                } else {
                    "CDC:ErrPDEtcdAPIError"
                },
                error,
            )
        })?;
        let _visibility = pd.open_metadata_visibility().await?;
        let mut request_value = bound.clone();
        request_value["replica_config"] = prepared.replica.clone();
        let request: crate::preflight::Request = serde_json::from_value(request_value)
            .map_err(|error| PreflightError::new("CDC:ErrAPIInvalidParam", error))?;
        let filter = request
            .filter()
            .map_err(|error| PreflightError::new(error.code, &error))?;
        let catalog = tokio::time::timeout(
            Duration::from_secs(30),
            crate::preflight::tables(pd.clone(), request, filter),
        )
        .await
        .context("metadata snapshot read timed out")??;
        let verifier = serde_json::from_value(prepared.replica.clone())
            .context("validated table verifier config")?;
        let tables = catalog
            .selected
            .iter()
            .map(|(schema, info)| crate::table_verifier::Table {
                schema,
                info,
                eligible: crate::preflight::eligible(info),
            })
            .collect::<Vec<_>>();
        crate::table_verifier::verify(
            &verifier,
            &parsed.scheme,
            &topic,
            &prepared.protocol,
            &tables,
        )
        .map_err(|error| PreflightError::new(&format!("CDC:{}", error.code), error))?;
        let force = prepared.replica["force_replicate"]
            .as_bool()
            .unwrap_or(false);
        let ignore = bound["replica_config"]["ignore_ineligible_table"]
            .as_bool()
            .unwrap_or(false);
        if !force && !ignore && tables.iter().any(|table| !table.eligible) {
            return Err(PreflightError::new(
                "CDC:ErrTableIneligible",
                "table selection includes an ineligible table",
            ));
        }
        if matches!(parsed.scheme.as_str(), "kafka" | "kafka+ssl") {
            crate::kafka::probe_native_metadata_at(
                &uri,
                Some(&prepared.replica),
                false,
                Some((
                    &manager.address,
                    &crate::kafka::client_id::Identity::native(&name),
                )),
            )
            .await
            .map_err(|error| native_sink_verification_error(&uri, error))?;
        }
        crate::native_create::runtime_guard(&prepared.replica, &uri)
            .await
            .map_err(|error| PreflightError::new("CDC:ErrRustUnsupportedFeature", error))?;
        let filter = crate::native_create::filter(&prepared.replica)
            .map_err(|error| PreflightError::new("CDC:ErrFilterRuleInvalid", error))?;
        let downstream = if crate::sql_sink::is_sql(&uri) {
            let crate::sink_plugin::Binding::Sql(dsn) =
                crate::sink_plugin::bind(&uri, Vec::new(), Some(&prepared.replica))
                    .map_err(|error| PreflightError::new(native_sink_error_code(&error), error))?
            else {
                return Err(PreflightError::new(
                    "CDC:ErrSinkURIInvalid",
                    "SQL sink binding required",
                ));
            };
            crate::sql_sink::check_server_timezone(&dsn)
                .map_err(|error| PreflightError::new(native_sink_error_code(&error), error))?;
            let mut connection = crate::sql_sink::connect(&dsn)
                .await
                .map_err(|error| PreflightError::new("CDC:ErrSinkURIInvalid", error))?;
            let target_cluster: std::result::Result<Option<String>, _> = sqlx::query_scalar(
                "SELECT VARIABLE_VALUE FROM mysql.tidb WHERE VARIABLE_NAME='cluster_id'",
            )
            .fetch_optional(&mut connection)
            .await;
            if let Ok(Some(cluster)) = target_cluster {
                if cluster
                    .parse::<u64>()
                    .context("invalid downstream cluster ID")?
                    == pd.cluster_id
                    && crate::table_route::Isolation::from_replica(&prepared.replica)
                        .map_err(|e| PreflightError::new("CDC:ErrInvalidReplicaConfig", e))?
                        .is_none()
                {
                    return Err(PreflightError::new(
                        "CDC:ErrSameUpstreamDownstream",
                        crate::resume::SameCluster::during("creating"),
                    ));
                }
            }
            Some(dsn)
        } else {
            None
        };
        let mq = if downstream.is_none() {
            Some(
                crate::mq::Spec::native(&uri, &prepared.replica)
                    .map_err(|error| native_sink_verification_error(&uri, error))?
                    .with_cluster_id(&manager.manifest.binding.cdc_cluster_id),
            )
        } else {
            None
        };
        if let Some(crate::mq::Spec::Kafka(spec)) = &mq {
            let runtime = spec
                .for_capture(
                    &manager.address,
                    Some(&crate::kafka::client_id::Identity::native(&name)),
                )
                .map_err(|error| PreflightError::new(native_sink_error_code(&error), error))?;
            crate::kafka::probe_native_options(&runtime)
                .await
                .map_err(|error| native_sink_verification_error(&uri, error))?;
        }

        if crate::kafka::is_kafka(&uri) {
            crate::kafka::sasl::preserve_file_overrides(&uri, &mut prepared.replica)
                .map_err(|error| PreflightError::new(native_sink_error_code(&error), error))?;
        }
        let mut sorter = manager.base.sorter.clone();
        sorter.memory_quota_bytes = prepared.replica["memory_quota"].as_u64().unwrap_or(1 << 30);
        sorter
            .validate()
            .map_err(|error| PreflightError::new("CDC:ErrRustUnsupportedFeature", error))?;
        let native = crate::native_create::Feed {
            ordered_transactions: false,
            sink_uri: uri.clone(),
            downstream,
            replica: prepared.replica.clone(),
            created_at: chrono::DateTime::<chrono::Utc>::from(std::time::SystemTime::now())
                .to_rfc3339_opts(chrono::SecondsFormat::Nanos, true),
            gid,
            epoch: None,
            creator_version: None,
        };
        let integrity = prepared
            .replica
            .get("integrity")
            .cloned()
            .map(serde_json::from_value)
            .transpose()
            .context("validated integrity config")?
            .unwrap_or_default();
        let redo = crate::native_create::redo(&prepared.replica, &uri)
            .map_err(|error| PreflightError::new("CDC:ErrRustUnsupportedFeature", error))?;
        let generation = redo
            .as_ref()
            .map(|_| crate::redo::managed::unique_id())
            .transpose()?;
        let mut next = manager.manifest.clone();
        next.feeds.insert(
            id.clone(),
            Entry {
                mq_rebind: None,
                storage_scope_update: None,
                broker_scope_update: None,
                keyspace: keyspace.clone(),
                id: name.clone(),
                native: Some(native),
                checkpoint_override: None,
                resume: None,
                table: String::new(),
                filter: Some(filter),
                redo,
                generation,
                draining: false,
                kafka: match &mq {
                    Some(crate::mq::Spec::Kafka(spec)) => Some(spec.clone()),
                    _ => None,
                },
                pulsar: match &mq {
                    Some(crate::mq::Spec::Pulsar(spec)) => Some(spec.clone()),
                    _ => None,
                },
                storage: match &mq {
                    Some(crate::mq::Spec::Storage(spec)) => Some(spec.clone()),
                    _ => None,
                },
                sink_plugin: match &mq {
                    Some(crate::mq::Spec::Plugin(spec)) => Some(spec.clone()),
                    _ => None,
                },
                force_replicate: force,
                integrity,
                sorter,
                snapshot: false,
                start_ts: Some(start),
                target_ts: target,
                batch_size: 256,
                state: if bound["pause"] == true {
                    "stopped"
                } else {
                    "normal"
                }
                .into(),
                error: None,
                last_error: None,
            },
        );
        if let Some(held) = &mut reservation {
            held.retain_on_recovery();
        }
        manager.persist(next).await?;
        if bound["pause"] != true {
            manager.launch(&id, None).await?;
        }
        let entry = &manager.manifest.feeds[&id];
        Ok(Json(crate::native_create::model(
            entry.native.as_ref().unwrap(),
            &entry.id,
            manager.manifest.binding.cluster_id,
            start,
            &manager.base_info(&id),
        )))
    }
    .await;
    // persist() stops the controller when the disk result is uncertain. The
    // new feed may already be durable, so retain its bounded lease for recovery.
    if result.is_err() && !manager.closing {
        if !manager.manifest.feeds.contains_key(&id) {
            if let Some(held) = &mut reservation {
                held.cancel_on_drop();
            }
        }
        if let Err(error) = pd.release(&lease).await {
            log::warn!("release native create GC protection {id}: {error:#}");
        }
    }
    result
}
async fn create_legacy(
    State(state): State<Shared>,
    Query(q): Query<ApiQuery>,
    input: std::result::Result<Json<Create>, axum::extract::rejection::JsonRejection>,
) -> std::result::Result<(StatusCode, Json<Value>), ApiError> {
    query(&q)?;
    let Json(input) = input.map_err(bad)?;
    validate_id(&input.changefeed_id).map_err(bad)?;
    ensure_request(&input)?;
    let mut manager = state.lock().await;
    if manager.closing || *manager.fatal.borrow() {
        return Err(ApiError(
            StatusCode::SERVICE_UNAVAILABLE,
            "server is stopping".into(),
        ));
    }
    let keyspace = manager.api_identity(&q)?;
    let namespace = manager.api_namespace(&q)?.to_owned();
    let id = manager.api_new_id(&q, &input.changefeed_id)?;
    if keyspace.as_ref().is_some_and(|scope| scope.id == 0) {
        return Err(bad(
            "[CDC:ErrAPIInvalidParam]NextGen changefeeds do not support the default keyspace ID",
        ));
    }
    if manager
        .manifest
        .feeds
        .values()
        .any(|entry| entry.id == input.changefeed_id && entry.keyspace_name() == namespace)
    {
        return Err(ApiError(
            StatusCode::CONFLICT,
            "changefeed already exists".into(),
        ));
    }
    let redo = input.replica_config.redo().map_err(bad)?;
    let force_replicate = input.replica_config.force_replicate.unwrap_or(false);
    let integrity = input.replica_config.integrity.clone().unwrap_or_default();
    integrity.validate().map_err(bad)?;
    let mq = input
        .sink_uri
        .as_deref()
        .map(|uri| {
            ensure!(
                !uri.starts_with("blackhole://"),
                "blackhole uses native changefeed creation"
            );
            crate::mq::Spec::parse(uri, input.routes.clone())
                .map(|spec| spec.with_cluster_id(&manager.manifest.binding.cdc_cluster_id))
        })
        .transpose()
        .map_err(bad)?;
    if redo.is_some() && manager.manifest.sorter_txn {
        return Err(bad(
            "the sorter-txn build requires SQL delivery without redo",
        ));
    }
    if redo.is_some() && mq.is_some() {
        return Err(bad("redo currently requires SQL delivery"));
    }
    if mq.is_none() && !input.routes.is_empty() {
        return Err(bad("routes require an MQ sink_uri"));
    }
    let mut config = manager.base.clone();
    config.keyspace = keyspace.clone();
    if input.filter.is_none() {
        config.table = input.table.clone();
    }
    config.snapshot = input.snapshot;
    config.target_ts = input.target_ts;
    config.start_ts = match input.start_ts {
        Some(ts) => {
            let mut pd = manager.api_pd(&q).await?;
            let (physical, logical) = pd.tso().await?;
            let now = (physical as u64) << 18 | logical as u64;
            if ts > now {
                return Err(bad(
                    "[CDC:ErrAPIInvalidParam]start_ts exceeds the current PD TSO",
                ));
            }
            let ts = if ts == 0 { now } else { ts };
            if pd.safe_point().await? >= ts {
                return Err(bad(
                    "[CDC:ErrStartTsBeforeGC]start_ts is at or before the GC safepoint",
                ));
            }
            Some(ts)
        }
        None => None,
    };
    config.force_replicate = force_replicate;
    if let Some(start) = config.start_ts {
        config.check_baseline(start).map_err(bad)?;
    }
    config.integrity = integrity.clone();
    config.batch_size = input.snapshot_batch_size;
    config.mq = mq.clone();
    config.sorter = input.sorter.unwrap_or_else(|| manager.base.sorter.clone());
    config.validate().map_err(bad)?;
    crate::sink_plugin::require_for_config(&config).map_err(bad)?;
    let mut next = manager.manifest.clone();
    next.feeds.insert(
        id.clone(),
        Entry {
            mq_rebind: None,
            storage_scope_update: None,
            broker_scope_update: None,
            keyspace: keyspace.clone(),
            id: input.changefeed_id.clone(),
            native: None,
            checkpoint_override: None,
            resume: None,
            table: input.table,
            filter: input.filter.clone(),
            generation: Some(crate::redo::managed::unique_id()?),
            redo,
            draining: false,
            kafka: match &mq {
                Some(crate::mq::Spec::Kafka(s)) => Some(s.clone()),
                _ => None,
            },
            pulsar: match &mq {
                Some(crate::mq::Spec::Pulsar(s)) => Some(s.clone()),
                _ => None,
            },
            storage: match &mq {
                Some(crate::mq::Spec::Storage(s)) => Some(s.clone()),
                _ => None,
            },
            sink_plugin: match &mq {
                Some(crate::mq::Spec::Plugin(spec)) => Some(spec.clone()),
                _ => None,
            },
            sorter: config.sorter.clone(),
            force_replicate,
            integrity,
            snapshot: input.snapshot,
            start_ts: config.start_ts,
            target_ts: config.target_ts,
            batch_size: input.snapshot_batch_size,
            state: if input.pause { "stopped" } else { "normal" }.into(),
            error: None,
            last_error: None,
        },
    );
    manager.persist(next).await?;
    let worker = match manager.prepare(&id).await {
        Ok(worker) => worker,
        Err(error) => {
            let mut next = manager.manifest.clone();
            let entry = next.feeds.get_mut(&id).unwrap();
            entry.fail(
                &manager.address,
                &error,
                manager.describe(format!("{error:#}")),
            );
            manager.persist(next).await?;
            return Err(bad(format!(
                "initialization failed; changefeed retained in failed state: {}",
                manager.describe(format!("{error:#}"))
            )));
        }
    };
    if !input.pause {
        manager.launch(&id, Some(worker)).await?;
    } else {
        drop(worker);
    }
    let (info, target) = (manager.base_info(&id), manager.info_target(&id)?);
    drop(manager);
    Ok((StatusCode::CREATED, Json(target.read(info).await?)))
}
async fn list(
    State(state): State<Shared>,
    Query(q): Query<ApiQuery>,
) -> std::result::Result<Json<Value>, ApiError> {
    query(&q)?;
    let (mut items, mut details) = {
        let manager = state.lock().await;
        let mut items = Vec::new();
        let mut details = VecDeque::new();
        for (id, entry) in &manager.manifest.feeds {
            if !manager.api_matches(&q, entry)? {
                continue;
            }
            let mut info = manager.base_info(id);
            if let Some(native) = &entry.native {
                let state = if entry.state == "removing" {
                    "removed"
                } else {
                    info["state"].as_str().unwrap_or(&entry.state)
                };
                if crate::native_create::state_needed(state, q.state.as_deref().unwrap_or("")) {
                    items.push(crate::native_create::list_model(
                        native,
                        &entry.id,
                        manager.manifest.binding.cluster_id,
                        entry.start_ts.unwrap_or(0),
                        &info,
                    ));
                }
                continue;
            }
            match manager.info_target(id) {
                Ok(target) => details.push_back((items.len(), target)),
                Err(error) => info["query_error"] = json!(manager.describe(format!("{error:#}"))),
            }
            items.push(info);
        }
        (items, details)
    };

    // The Rust endpoint also lists legacy snapshot and redo details. Bound
    // those live queries and keep them outside the coordinator lock.
    let mut queries = tokio::task::JoinSet::new();
    loop {
        while queries.len() < 8 {
            let Some((index, target)) = details.pop_front() else {
                break;
            };
            let info = items[index].clone();
            queries.spawn(async move {
                let result = target.read(info).await.map_err(|error| target.describe_error(error));
                (index, result)
            });
        }
        let Some(result) = queries.join_next().await else {
            break;
        };
        let (index, result) = result.map_err(anyhow::Error::from)?;
        match result {
            Ok(info) => items[index] = info,
            Err(error) => items[index]["query_error"] = json!(error),
        }
    }
    Ok(Json(json!({"total":items.len(),"items":items})))
}

async fn list_native(
    State(state): State<Shared>,
    Query(q): Query<ApiQuery>,
    metadata: Option<Extension<api_scope::ClassicMetadataRead>>,
) -> std::result::Result<Json<Value>, ApiError> {
    query(&q)?;
    let manager = state.lock().await;
    let mut items = Vec::new();
    for (id, entry) in &manager.manifest.feeds {
        if !manager.api_matches(&q, entry)? || (metadata.is_some() && entry.native.is_none()) {
            continue;
        }
        let mut info = manager.base_info(id);
        let state = if entry.state == "removing" {
            "removed"
        } else {
            info["state"].as_str().unwrap_or(&entry.state)
        }
        .to_owned();
        if !crate::native_create::state_needed(&state, q.state.as_deref().unwrap_or("")) {
            continue;
        }
        if let Some(native) = &entry.native {
            info["state"] = json!(state);
            let item = crate::native_create::list_model(
                native,
                &entry.id,
                manager.manifest.binding.cluster_id,
                entry.start_ts.unwrap_or(0),
                &info,
            );
            items.push(if metadata.is_some() {
                crate::native_create::metadata_query(item)
            } else {
                item
            });
        } else {
            let ts = manager.coordinator_checkpoint(id);
            let time = chrono::DateTime::from_timestamp_millis((ts >> 18) as i64)
                .context("invalid checkpoint timestamp")?
                .format("%Y-%m-%d %H:%M:%S%.3f")
                .to_string();
            items.push(json!({"upstream_id":manager.manifest.binding.cluster_id,
                "id":entry.id,"keyspace":entry.keyspace_name(),"state":state,"checkpoint_tso":ts,
                "checkpoint_time":time,"error":entry.last_error}));
        }
    }
    Ok(Json(json!({"total":items.len(),"items":items})))
}
async fn get_feed(
    State(state): State<Shared>,
    Path(id): Path<String>,
    Query(q): Query<ApiQuery>,
    metadata: Option<Extension<api_scope::ClassicMetadataRead>>,
    headers: axum::http::HeaderMap,
) -> std::result::Result<Response, PreflightError> {
    query(&q).map_err(|error| PreflightError::new("CDC:ErrAPIInvalidParam", error.1))?;
    if !crate::native_create::valid_id(&id) {
        return Err(PreflightError::new(
            "CDC:ErrAPIInvalidParam",
            "invalid changefeed_id",
        ));
    }
    let (entry, cluster, info, target) = {
        let manager = state.lock().await;
        let id = manager
            .api_id(&q, &id)
            .map_err(|error| PreflightError::new("CDC:ErrAPIInvalidParam", error.1))?;
        let entry = manager
            .manifest
            .feeds
            .get(&id)
            .filter(|entry| metadata.is_none() || entry.native.is_some())
            .ok_or_else(|| {
                PreflightError::new(
                    "CDC:ErrChangeFeedNotExists",
                    format!("[CDC:ErrChangeFeedNotExists]changefeed {id} not exists"),
                )
            })?;
        (
            entry.clone(),
            manager.manifest.binding.cluster_id,
            manager.base_info(&id),
            manager.info_target(&id)?,
        )
    };
    // As in list_native, SQL changefeed detail reports the coordinator's
    // published checkpoint. Neither the catalog nor a downstream handshake
    // contributes fields to this model.
    let info = if entry
        .native
        .as_ref()
        .is_some_and(|n| crate::sql_sink::is_sql(&n.sink_uri))
        && matches!(
            target,
            InfoTarget::Sql { .. } | InfoTarget::NativeSql { .. }
        )
        && info["coordinator_checkpoint_tso"].is_u64()
    {
        info
    } else {
        target.read(info).await?
    };
    Ok(if let Some(native) = &entry.native {
        let item = crate::native_create::model(
            native,
            &entry.id,
            cluster,
            entry.start_ts.unwrap_or(0),
            &info,
        );
        if metadata.is_none()
            && headers
                .get(axum::http::header::ACCEPT)
                .is_some_and(|v| v.as_bytes().eq_ignore_ascii_case(b"application/toml"))
        {
            let text = crate::native_toml::detail(item, changefeed_cli::duration_string)?;
            return Ok((
                [(axum::http::header::CONTENT_TYPE, "application/toml")],
                text,
            )
                .into_response());
        }
        Json(if metadata.is_some() {
            crate::native_create::metadata_query(item)
        } else {
            item
        })
        .into_response()
    } else {
        // Explicitly retain the rich query format of Rust extension feeds.
        // Native API responses have no such header and always use typed CLI
        // decoding, including empty DTOs and unknown JSON fields.
        ([(RUST_OUTPUT_HEADER, "rust")], Json(info)).into_response()
    })
}
async fn get_feed_legacy(
    State(state): State<Shared>,
    Path(id): Path<String>,
    Query(q): Query<ApiQuery>,
) -> std::result::Result<Json<Value>, ApiError> {
    query(&q)?;
    let (entry, cluster, info, target) = {
        let manager = state.lock().await;
        let id = manager.api_id(&q, &id)?;
        exists(&manager, &id)?;
        (
            manager.manifest.feeds[&id].clone(),
            manager.manifest.binding.cluster_id,
            manager.base_info(&id),
            manager.info_target(&id)?,
        )
    };
    let info = target.read(info).await?;
    if let Some(native) = &entry.native {
        return Ok(Json(crate::native_create::model(
            native,
            &entry.id,
            cluster,
            entry.start_ts.unwrap_or(0),
            &info,
        )));
    }
    Ok(Json(info))
}

async fn feed_status(
    State(state): State<Shared>,
    Path(id): Path<String>,
    Query(q): Query<ApiQuery>,
) -> std::result::Result<Json<Value>, ApiError> {
    query(&q)?;
    let (feed, info, target) = {
        let manager = state.lock().await;
        let id = manager.api_id(&q, &id)?;
        exists(&manager, &id)?;
        (
            manager.manifest.feeds[&id].clone(),
            manager.base_info(&id),
            manager.info_target(&id)?,
        )
    };
    let info = target.read(info).await?;
    let checkpoint = info["checkpoint_tso"].as_u64().unwrap_or_else(|| {
        if feed.native.is_some() {
            feed.start_ts.unwrap_or(0)
        } else {
            0
        }
    });
    let checkpoint = crate::synced_status::published(&info, checkpoint);
    // v8.5.8 exposes checkpoint_ts as resolved_ts here, rather than reporting
    // an in-memory puller watermark as durable sink progress.
    let mut result =
        json!({"state":info["state"],"checkpoint_ts":checkpoint,"resolved_ts":checkpoint});
    if !info["last_warning"].is_null() {
        result["last_warning"] = info["last_warning"].clone();
    }
    if feed.state == "failed" {
        if let Some(error) = &feed.last_error {
            let time = chrono::DateTime::parse_from_rfc3339(&error.time)
                .context("invalid persisted changefeed failure time")?;
            let checkpoint_time =
                chrono::DateTime::from_timestamp_millis((checkpoint >> 18) as i64)
                    .context("invalid checkpoint timestamp")?;
            if checkpoint_time < time {
                result["last_error"] = json!(error);
            }
        }
    }
    Ok(Json(result))
}
async fn tables(
    State(state): State<Shared>,
    Path(id): Path<String>,
    Query(q): Query<ApiQuery>,
) -> std::result::Result<Json<Value>, ApiError> {
    query(&q)?;
    let (info, target) = {
        let manager = state.lock().await;
        let id = manager.api_id(&q, &id)?;
        exists(&manager, &id)?;
        (manager.base_info(&id), manager.info_target(&id)?)
    };
    let info = target.read(info).await?;
    let items = info["tables"]
        .as_array()
        .map(|t| {
            t.iter()
                .filter(|t| t["present"] == true)
                .cloned()
                .collect::<Vec<_>>()
        })
        .unwrap_or_else(|| {
            if info["present"] == true {
                vec![json!({"table":info["current_table"],"table_id":info["table_id"]})]
            } else {
                vec![]
            }
        });
    Ok(Json(json!({"total":items.len(),"items":items})))
}
#[derive(Deserialize)]
struct MoveTableQuery {
    #[serde(rename = "tableID")]
    table_id: i64,
    #[serde(rename = "targetNodeID")]
    target: String,
    #[serde(default)]
    mode: Option<String>,
    wait: Option<bool>,
    #[serde(flatten)]
    api: ApiQuery,
}
async fn move_table(
    State(state): State<Shared>,
    Path(id): Path<String>,
    Query(q): Query<MoveTableQuery>,
) -> std::result::Result<Json<Value>, ApiError> {
    query(&q.api)?;
    let id = {
        let manager = state.lock().await;
        manager.api_id(&q.api, &id)?
    };
    {
        let mut manager = state.lock().await;
        exists(&manager, &id)?;
        if manager.redo(&id)?.is_some() {
            return redo_spans::change(
                &mut manager,
                &id,
                q.table_id,
                Some(&q.target),
                q.mode.as_deref(),
                "move_one",
            )
            .await?
            .context("redo table move unexpectedly requested merge-parent readiness")
            .map_err(ApiError::from);
        }
    }
    if q.mode.as_deref().and_then(|m| m.parse::<i64>().ok()) == Some(1) {
        return Err(bad(
            "[CDC:ErrRustUnsupportedFeature]only the default table move mode is implemented",
        ));
    }
    // Native MoveTable gives an existing Add up to 30 two-second attempts
    // before starting its own move. Keep that wait outside the manager lock.
    let ready_by = tokio::time::Instant::now() + Duration::from_secs(60);
    let mut manager = loop {
        let manager = state.lock().await;
        exists(&manager, &id)?;
        let entry = &manager.manifest.feeds[&id];
        if entry.state != "normal" || entry.redo.is_some() || entry.filter.is_none() {
            return Err(bad("[CDC:ErrRustUnsupportedFeature]table moves currently require an active catalog SQL or MQ feed"));
        }
        let info = manager.info(&id).await?;
        // Creation publishes the feed before its initial catalog checkpoint.
        // A waiting move must not confuse that interval with an absent table.
        // Release the manager so initialization and lifecycle changes can run.
        if info["checkpoint_tso"].is_null() && q.wait.unwrap_or(true) {
            if tokio::time::Instant::now() >= ready_by {
                return Err(ApiError(
                    StatusCode::SERVICE_UNAVAILABLE,
                    "changefeed catalog is still initializing".into(),
                ));
            }
            drop(manager);
            tokio::time::sleep(Duration::from_millis(50)).await;
            continue;
        }
        if !info["tables"].as_array().is_some_and(|v| {
            v.iter()
                .any(|t| t["present"] == true && t["table_id"] == q.table_id)
        }) {
            let authority = manager
                .base
                .authority
                .as_ref()
                .context("coordinator has no authority")?;
            if manager.config(&id).span_sinks
                && (crate::dispatcher::schema::observed_create(
                    authority,
                    &manager.key(&id),
                    manager.manifest.binding.cluster_id,
                    q.table_id,
                    entry.filter.as_ref().unwrap(),
                )
                .await?
                    || spans::scheduled_table(&manager, &id, q.table_id).await?)
            {
                if !authority
                    .captures()
                    .await?
                    .iter()
                    .any(|(capture, _)| *capture == q.target)
                {
                    return Err(bad("[CDC:ErrAPIInvalidParam]target capture is absent"));
                }
                if !q.wait.unwrap_or(true) {
                    return Err(ApiError(
                        StatusCode::CONFLICT,
                        "[CDC:ErrOperatorIsNil]table is being added, retry later".into(),
                    ));
                }
                if tokio::time::Instant::now() >= ready_by {
                    return Err(ApiError(
                        StatusCode::SERVICE_UNAVAILABLE,
                        "[CDC:ErrTimeout]existing table Add is still initializing".into(),
                    ));
                }
                drop(manager);
                tokio::time::sleep(Duration::from_millis(50)).await;
                continue;
            }
            return Err(bad("[CDC:ErrAPIInvalidParam]table is absent from the feed"));
        }
        break manager;
    };
    let authority = manager
        .base
        .authority
        .clone()
        .context("coordinator has no authority")?;
    let _routing = authority
        .admit(&crate::source::layout::key(&manager.key(&id)))
        .await?;
    let captures = authority.captures().await?;
    let (mut plan, revision) =
        crate::source::layout::Plan::load(&authority, &manager.key(&id)).await?;
    let config = manager.config(&id);
    let physical = if q.wait.unwrap_or(true)
        && (config.span_sinks || (config.mq.is_some() && !manager.manifest.feeds[&id].blackhole()))
    {
        Some(
            spans::catalog(&manager, &id)
                .await?
                .tables()?
                .into_iter()
                .find(|table| table.id == q.table_id && table.present())
                .ok_or_else(|| bad("[CDC:ErrTableIsNotFounded]table disappeared before its move"))?
                .physical,
        )
    } else {
        None
    };
    let address = captures
        .iter()
        .find(|(capture, _)| *capture == q.target)
        .map(|(_, address)| address.clone())
        .ok_or_else(|| bad("[CDC:ErrAPIInvalidParam]target capture is absent"))?;
    if let Some(layout) = plan.tables.get_mut(&q.table_id) {
        if layout.spans.len() != 1 {
            return Err(bad("[CDC:ErrTableIsNotFounded]move_table requires exactly one dispatcher; use move_split_table for a split table"));
        }
        layout.spans[0].capture = q.target.clone();
        let receipt = spans::apply(&mut manager, &id, plan, revision, "move", q.table_id).await?;
        let intent = receipt.marker;
        drop(_routing);
        drop(manager);
        if let Some(physical) = physical {
            spans::wait_moved(&state, &id, &q.target, &physical, &intent).await?;
        }
        return Ok(Json(json!({})));
    }
    if manager.config(&id).span_sinks {
        let table = spans::catalog(&manager, &id)
            .await?
            .tables()?
            .into_iter()
            .find(|table| table.present() && table.id == q.table_id)
            .context("move table disappeared")?;
        let (origin, _) =
            crate::dispatcher::target(&authority, &manager.key(&id), q.table_id).await?;
        let mut layout = spans::whole(&table, &origin.capture);
        for replica in &mut layout.spans {
            replica.capture = q.target.clone();
        }
        plan.tables.insert(table.id, layout);
        let receipt = spans::apply(&mut manager, &id, plan, revision, "move", q.table_id).await?;
        drop(_routing);
        drop(manager);
        if let Some(physical) = physical {
            spans::wait_moved(&state, &id, &q.target, &physical, &receipt.marker).await?;
        }
        return Ok(Json(json!({})));
    }
    if !manager.placements.contains_key(&id) {
        manager.promote_local_maintainer(&id).await?;
    }
    let feed = manager.key(&id);
    if authority
        .assignment(&crate::dispatcher::barrier(&feed))
        .await?
        .is_some_and(|(v, _)| v == b"true")
    {
        return Err(ApiError(
            StatusCode::CONFLICT,
            "a table move is still draining".into(),
        ));
    }
    let target = crate::dispatcher::Target {
        capture: q.target.clone(),
        address,
    };
    let placement =
        crate::dispatcher::publish_table_move(&authority, &feed, q.table_id, &target).await?;
    // The drain takes its own layout admission when committing the routing
    // change. Publish the hint and barrier before releasing this admission.
    drop(_routing);
    if q.wait.unwrap_or(true) {
        finish_table_move(&manager, &id).await?;
    }
    let intent = (crate::dispatcher::hint(&feed, q.table_id), placement);
    drop(manager);
    if let Some(physical) = physical {
        spans::wait_moved(&state, &id, &q.target, &physical, &intent).await?;
    }
    Ok(Json(json!({})))
}
async fn finish_table_move(manager: &Manager, id: &str) -> Result<()> {
    let mut config = manager.config(id);
    config.authority = manager.base.authority.clone();
    crate::dispatcher::finish_move(
        &config,
        &manager.key(id),
        manager.manifest.binding.cluster_id,
    )
    .await
}

#[derive(Deserialize)]
struct NativeTablesQuery {
    mode: Option<String>,
    #[serde(flatten)]
    api: ApiQuery,
}
async fn native_tables(
    State(state): State<Shared>,
    Path(id): Path<String>,
    Query(q): Query<NativeTablesQuery>,
) -> std::result::Result<Json<Value>, ApiError> {
    query(&q.api)?;
    let id = {
        let manager = state.lock().await;
        manager.api_id(&q.api, &id)?
    };
    let manager = state.lock().await;
    exists(&manager, &id)?;
    if manager.redo(&id)?.is_some() {
        return redo_spans::tables(&manager, &id, q.mode.as_deref()).await;
    }
    let entry = &manager.manifest.feeds[&id];
    if entry.state == "normal" && manager.config(&id).span_sinks {
        return spans::tables(&manager, &id, q.mode.as_deref()).await;
    }
    if entry.state == "normal" && entry.filter.is_some() && entry.mq().is_some() {
        return spans::mq_tables(&manager, &id, q.mode.as_deref()).await;
    }
    let authority = manager
        .config(&id)
        .authority
        .context("feed has no authority")?;
    let info = manager.info(&id).await?;
    let (plan, _) = crate::source::layout::Plan::load(&authority, &manager.key(&id)).await?;
    let entry = &manager.manifest.feeds[&id];
    let physical = if entry.state == "normal"
        && entry.redo.is_none()
        && entry.filter.is_some()
        && !info["checkpoint_tso"].is_null()
    {
        Some(spans::catalog(&manager, &id).await?.tables()?)
    } else {
        None
    };
    let mut nodes = BTreeMap::<String, Vec<i64>>::new();
    if let Some(tables) = info["tables"].as_array() {
        for table in tables.iter().filter(|v| v["present"] == true) {
            let table_id = table["table_id"].as_i64().context("table ID missing")?;
            let entry = &manager.manifest.feeds[&id];
            if entry.state != "normal" {
                continue;
            }
            if entry.redo.is_none() && entry.filter.is_some() {
                let Some(table) = physical
                    .as_ref()
                    .and_then(|tables| tables.iter().find(|t| t.present() && t.id == table_id))
                else {
                    continue;
                };
                if let Some(layout) = plan.layout(table) {
                    let owners = layout
                        .spans
                        .iter()
                        .map(|r| (&r.capture, r.span.table_id))
                        .collect::<std::collections::BTreeSet<_>>();
                    for (capture, physical) in owners {
                        nodes.entry(capture.clone()).or_default().push(physical);
                    }
                } else {
                    let target = crate::dispatcher::target(&authority, &manager.key(&id), table_id)
                        .await?
                        .0;
                    nodes
                        .entry(target.capture)
                        .or_default()
                        .extend(&table.physical);
                }
                continue;
            }
            let capture = manager
                .placements
                .get(&id)
                .map_or_else(|| authority.capture_id.clone(), |p| p.work.target.clone());
            nodes.entry(capture).or_default().push(table_id);
        }
    }
    let items = nodes
        .into_iter()
        .map(|(node_id, table_ids)| json!({"node_id":node_id,"table_ids":table_ids}))
        .collect::<Vec<_>>();
    Ok(Json(json!({"total":items.len(),"items":items})))
}
fn native_lifecycle_error(id: &str, error: ApiError) -> ApiError {
    if error.0 == StatusCode::NOT_FOUND {
        bad(format!(
            "[CDC:ErrChangeFeedNotExists]changefeed {id} not exists"
        ))
    } else {
        error
    }
}
async fn pause_native(
    state: State<Shared>,
    Path(id): Path<String>,
    q: Query<ApiQuery>,
) -> std::result::Result<Json<Value>, ApiError> {
    if !crate::native_create::valid_id(&id) {
        return Err(bad("[CDC:ErrAPIInvalidParam]invalid changefeed_id"));
    }
    pause(state, Path(id.clone()), q)
        .await
        .map_err(|error| native_lifecycle_error(&id, error))
}
async fn update_native_api(
    state: State<Shared>,
    Path(id): Path<String>,
    q: Query<ApiQuery>,
    input: Bytes,
) -> std::result::Result<Json<Value>, ApiError> {
    if !crate::native_create::valid_id(&id) {
        return Err(bad("[CDC:ErrAPIInvalidParam]invalid changefeed_id"));
    }
    update(state, Path(id.clone()), q, input)
        .await
        .map_err(|error| native_lifecycle_error(&id, error))
}
async fn pause(
    State(state): State<Shared>,
    Path(id): Path<String>,
    Query(q): Query<ApiQuery>,
) -> std::result::Result<Json<Value>, ApiError> {
    query(&q)?;
    let mut manager = state.lock().await;
    let id = manager.api_id(&q, &id)?;
    exists(&manager, &id)?;
    manager.check_lifecycle_reservation(&id)?;
    if manager.lifecycle.contains_key(&id) && manager.manifest.feeds[&id].state == "stopped" {
        let result = manager.start_lifecycle(state.clone(), &id);
        drop(manager);
        lifecycle::wait(result).await?;
        return Ok(Json(json!({})));
    }
    if manager.manifest.feeds[&id].state == "removing" {
        return Err(ApiError(
            StatusCode::CONFLICT,
            "changefeed is being removed".into(),
        ));
    }
    if manager.manifest.feeds[&id].resume.is_some() {
        manager.require_idle_lifecycle(&id)?;
        // Resolve the durable reset before acknowledging a stable paused
        // checkpoint, without starting a worker between reset and pause.
        manager.finish_resume(&id, false).await?;
    }
    let mut next = manager.manifest.clone();
    let entry = next.feeds.get_mut(&id).unwrap();
    entry.state = "stopped".into();
    entry.draining = true;
    manager.persist(next).await?;
    let result = manager.start_lifecycle(state.clone(), &id);
    drop(manager);
    lifecycle::wait(result).await?;
    log::info!("changefeed maintainer closed changefeedID={id}");
    Ok(Json(json!({})))
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Resume {}
fn native_state_is_resumable(state: &str) -> bool {
    matches!(state, "stopped" | "failed" | "finished")
}

async fn resume_native(
    State(state): State<Shared>,
    Path(id): Path<String>,
    Query(q): Query<ApiQuery>,
    body: Bytes,
) -> std::result::Result<Json<Value>, ApiError> {
    query(&q)?;
    if !crate::native_create::valid_id(&id) {
        return Err(bad("[CDC:ErrAPIInvalidParam]invalid changefeed_id"));
    }
    let cfg = crate::config_binding::bind_resume(if body.is_empty() { b"{}" } else { &body })
        .map_err(|e| bad(format!("[CDC:ErrAPIInvalidParam]{e}")))?;
    let overwrite = cfg["overwrite_checkpoint_ts"].as_u64().unwrap();
    let (id, _permit, entry, cluster, metadata, mut fatal) = {
        let mut manager = state.lock().await;
        let id = manager.api_id(&q, &id)?;
        exists(&manager, &id).map_err(|error| native_lifecycle_error(&id, error))?;
        let permit = manager.reserve_lifecycle(&id)?;
        let entry = manager.manifest.feeds[&id].clone();
        if !native_state_is_resumable(&entry.state) {
            return Err(bad("[CDC:ErrChangefeedUpdateRefused]can only resume a stopped, failed, or finished changefeed"));
        }
        let cluster = manager.manifest.binding.cluster_id;
        let metadata = manager.shared.clone().filter(|_| entry.native.is_some()).map(|shared| {
            (shared, native_metadata::entry_key(&manager.manifest.binding.cdc_cluster_id, &entry))
        });
        (id, permit, entry, cluster, metadata, manager.fatal.subscribe())
    };
    tokio::select! {
        biased;
        _ = crate::presence::fenced(&mut fatal) => Err(anyhow::anyhow!("coordinator ownership lost").into()),
        result = resume_native_reserved(&state, &id, entry, cluster, metadata, overwrite) => result,
    }
}

async fn resume_native_reserved(
    state: &Shared,
    id: &str,
    entry: Entry,
    cluster: u64,
    metadata: Option<(crate::presence::ManifestStore, Vec<u8>)>,
    overwrite: u64,
) -> std::result::Result<Json<Value>, ApiError> {
    crate::sink_plugin::require_for_config(&state.lock().await.config(id)).map_err(bad)?;
    let external = if let Some((shared, key)) = metadata {
        let record = shared.read_record(key).await?;
        let expected = native_metadata::info(&entry, cluster)?.context("missing native configuration")?;
        let edits = native_metadata::edits(&record, &expected).map_err(bad)?;
        state.lock().await.native_records.insert(id.to_owned(), record);
        edits
    } else {
        None
    };
    // Reject a persisted Source-as-sink edit before stopping workers or
    // touching any downstream metadata, including an unfinished reset.
    if let Some(native) = &entry.native {
        let uri = external
            .as_ref()
            .and_then(|request| request["sink_uri"].as_str())
            .unwrap_or(&native.sink_uri);
        if crate::sql_sink::is_sql(uri) {
            let replica = if let Some(request) = external
                .as_ref()
                .filter(|request| request["replica_config"].is_object())
            {
                crate::replica_validation::normalize(request).map_err(bad)?
            } else {
                native.replica.clone()
            };
            let dsn = crate::sql_batch::project(uri, &replica).map_err(bad)?;
            let mut down = crate::sql_sink::connect(&dsn)
                .await
                .map_err(anyhow::Error::from)?;
            if crate::table_route::Isolation::from_replica(&replica)
                .map_err(|e| bad(format!("[CDC:ErrInvalidReplicaConfig]{e}")))?
                .is_none()
            {
                crate::resume::check_target(&mut down, cluster)
                    .await
                    .map_err(resume_error)?;
            }
            down.close().await.map_err(anyhow::Error::from)?;
        }
    }
    if let Some(plan) = &entry.resume {
        if external.is_some() {
            return Err(bad("[CDC:ErrRustUnsupportedFeature]finish the pending checkpoint reset before changing native configuration"));
        }
        if overwrite == 0 || plan.ts == overwrite {
            drop(lifecycle::stop(state, id).await?);
            native_mq::BindingChange::reconcile_reserved(state, id).await?;
            let target = state.lock().await.resume_target(id)?;
            finish_reserved_reset(state, id, target).await.map_err(resume_error)?;
            return Ok(Json(json!({})));
        }
        // A new explicit point supersedes a failed pending reset. In particular,
        // an old intent may have expired while the controller was unavailable.
    }
    let (manager, target) = lifecycle::stop(state, id).await?;
    drop(manager);
    target.drain().await?;
    // A rejected binding transition must keep the feed inactive. Reconcile
    // before publishing normal state, including resume without a reset plan.
    if let Some(request) = external {
        native_config::Update::run(state, id, &request, true).await?;
    } else {
        native_mq::BindingChange::reconcile_reserved(state, id).await?;
    }
    let (entry, source, mut config, key, downstream, authority) = {
        let manager = state.lock().await;
        let entry = manager.manifest.feeds[id].clone();
        let downstream = entry.downstream(&manager.base.downstream).to_owned();
        (entry, manager.feed_source(id)?, manager.config(id), manager.key(id), downstream, manager.base.authority.clone())
    };
    let mut pd = source.bound_pd().await?;
    if pd.cluster_id != cluster {
        return Err(bad("[CDC:ErrAPIInvalidParam]source cluster changed"));
    }
    if let Some(source) = config.sql_source(pd.cluster_id) {
        let mut down = connect_feed(&downstream).await?;
        crate::resume::check_target(&mut down, source)
            .await
            .map_err(resume_error)?;
    }
    if overwrite == 0 {
        // PDConfig is bound for TiCDC wire compatibility. Native v8.5.8 does not
        // use its fields to switch the upstream in ResumeChangefeed either.
        if entry.blackhole() {
            let authority = authority.as_ref().context("missing coordinator authority")?;
            if let Some(record) = crate::blackhole::read(
                authority, &key, cluster, entry.start_ts.context("missing blackhole baseline")?,
            )
            .await? {
                pd.protect(&key, record.checkpoint)
                    .await
                    .map_err(resume_error)?;
            }
        } else if config.native_sql() {
            let barrier = crate::catalog::native::barrier(&config, &key)
                .await?
                .unwrap_or(config.start_ts.unwrap_or_default());
            let cp = config.recovery_checkpoint(&key, barrier).await?;
            pd.protect(&key, cp).await.map_err(resume_error)?;
        } else if entry.redo.is_none() {
            let mut down = lifecycle::connect_mutating(&config, &key, cluster).await?;
            crate::worker::metadata(&mut down).await?;
            let cp: Option<u64> =
                sqlx::query_scalar("SELECT ts FROM tidb_cdc.checkpoints WHERE feed=?")
                    .bind(&key)
                    .fetch_optional(&mut down)
                    .await
                    .map_err(anyhow::Error::from)?;
            if let Some(cp) = cp {
                let cp = config.recovery_checkpoint(&key, cp).await?;
                pd.protect(&key, cp)
                    .await
                    .map_err(resume_error)?;
            }
        }
        let mut manager = state.lock().await;
        let mut next = manager.manifest.clone();
        let entry = next.feeds.get_mut(id).unwrap();
        entry.state = "normal".into();
        entry.draining = false;
        entry.error = None;
        entry.last_error = None;
        manager.persist(next).await?;
        manager.stats.remove(id);
        manager.launch(id, None).await?;
        return Ok(Json(json!({})));
    }
    if entry.blackhole() {
        return Err(bad(
            "[CDC:ErrRustUnsupportedFeature]blackhole checkpoint override is not implemented",
        ));
    }
    if entry.redo.is_some() {
        return Err(bad("[CDC:ErrRustUnsupportedFeature]redo checkpoint override needs a new archive generation"));
    }
    let (physical, logical) = pd.tso().await?;
    let now = (physical as u64) << 18 | logical as u64;
    if overwrite > now {
        return Err(bad(format!("[CDC:ErrAPIInvalidParam]invalid checkpoint-ts {overwrite}, larger than current tso {now}")));
    }
    if let Some(spec) = &entry.storage {
        let mut down = lifecycle::connect_mutating(&config, &key, cluster).await?;
        crate::worker::metadata(&mut down).await?;
        crate::storage::Storage::validate_checkpoint_reset(spec, &key, &mut down)
            .await
            .map_err(resume_error)?;
    }
    if let Some(spec @ (crate::mq::Spec::Kafka(_) | crate::mq::Spec::Pulsar(_))) =
        &entry.mq()
    {
        let mut down = lifecycle::connect_mutating(&config, &key, cluster).await?;
        crate::worker::metadata(&mut down).await?;
        if crate::mq::topic_group::has_member(&mut down, spec, &key).await? {
            return Err(bad(
                "[CDC:ErrRustUnsupportedFeature]a shared broker topic cannot override one member's checkpoint",
            ));
        }
    }
    let token = uuid::Uuid::new_v4().to_string();
    let owner = format!("{key}:resuming:{token}");
    config.start_ts = Some(overwrite);
    let spec = entry.filter
        .clone()
        .unwrap_or_else(|| crate::filter::Spec {
            rules: vec![config.table.clone()],
            case_sensitive: true,
        });
    let prepared = async {
        let snapshot = crate::catalog::snapshot(&config, &spec, &mut pd, &owner, overwrite).await?;
        let encoded = crate::resume::encode_snapshot(
            &token,
            overwrite,
            snapshot,
            entry.filter.as_ref(),
            &config,
        )?;
        // No coordinator lock during compression or chunk I/O. An unrelated
        // manifest commit retires this staging epoch, so retry at its successor.
        loop {
            let shared = {
                let mut manager = state.lock().await;
                manager.resume_staging = true;
                manager
                    .shared
                    .clone()
                    .context("missing shared resume store")?
            };
            let staged = shared.stage_resume(&encoded).await;
            let manager = state.lock().await;
            if manager.shared.as_ref().map(|s| s.revision()) == Some(shared.revision()) {
                return Ok((manager, staged?));
            }
        }
    }
    .await;
    let (mut manager, schema_ref) = match prepared {
        Ok(staged) => staged,
        Err(error) => {
            // No intent was published. Do not pin the snapshot until GC TTL.
            let _ = pd.release(&owner).await;
            return Err(resume_error(error));
        }
    };
    let mut next = manager.manifest.clone();
    next.feeds.get_mut(id).unwrap().resume = Some(crate::resume::Plan {
        token,
        ts: overwrite,
        schema_ref,
    });
    // An ambiguous manifest write leaves bounded temporary GC protection.
    manager.persist(next).await?;
    let target = manager.resume_target(id)?;
    drop(manager);
    finish_reserved_reset(state, id, target)
        .await
        .map_err(resume_error)?;
    Ok(Json(json!({})))
}

async fn finish_reserved_reset(state: &Shared, id: &str, target: recovery::ResumeReset) -> Result<()> {
    let pd = target.apply().await?;
    state.lock().await.complete_resume(id, &target.plan, true).await?;
    target.release(pd).await;
    state.lock().await.launch(id, None).await
}
fn resume_error(error: anyhow::Error) -> ApiError {
    if error.downcast_ref::<crate::source::BeforeGc>().is_some() {
        bad(format!("[CDC:ErrStartTsBeforeGC]{error}"))
    } else if error.downcast_ref::<crate::resume::SameCluster>().is_some() {
        bad(format!(
            "[CDC:ErrSameUpstreamDownstream]{}",
            crate::resume::SameCluster::during("resuming")
        ))
    } else {
        ApiError::from(error)
    }
}
async fn resume(
    State(state): State<Shared>,
    Path(id): Path<String>,
    Query(q): Query<ApiQuery>,
    body: Bytes,
) -> std::result::Result<Json<Value>, ApiError> {
    query(&q)?;
    let id = {
        let manager = state.lock().await;
        manager.api_id(&q, &id)?
    };
    if !body.is_empty() {
        let _: Resume = serde_json::from_slice(&body).map_err(bad)?;
    }
    let (_permit, mut fatal) = {
        let mut manager = state.lock().await;
        exists(&manager, &id)?;
        let permit = manager.reserve_lifecycle(&id)?;
        if !matches!(manager.manifest.feeds[&id].state.as_str(), "stopped" | "failed") {
            return Err(ApiError(
                StatusCode::CONFLICT,
                "only stopped/failed changefeeds can resume".into(),
            ));
        }
        (permit, manager.fatal.subscribe())
    };
    tokio::select! {
        biased;
        _ = crate::presence::fenced(&mut fatal) => Err(anyhow::anyhow!("coordinator ownership lost").into()),
        result = resume_legacy_reserved(&state, &id) => result,
    }
}

async fn resume_legacy_reserved(state: &Shared, id: &str) -> Result<Json<Value>, ApiError> {
    crate::sink_plugin::require_for_config(&state.lock().await.config(id)).map_err(bad)?;
    let (mut manager, target) = lifecycle::stop(state, id).await?;
    if manager.manifest.feeds[id].resume.is_some() {
        drop(manager);
        native_mq::BindingChange::reconcile_reserved(state, id).await?;
        let reset = state.lock().await.resume_target(id)?;
        finish_reserved_reset(state, id, reset).await?;
        return Ok(Json(json!({})));
    }
    if manager.manifest.feeds[id].draining {
        drop(manager);
        target.drain().await?;
        manager = state.lock().await;
    }
    let mut next = manager.manifest.clone();
    let feed = next.feeds.get_mut(id).unwrap();
    feed.draining = false;
    feed.state = "normal".into();
    feed.error = None;
    feed.last_error = None;
    manager.persist(next).await?;
    manager.stats.remove(id);
    manager.launch(id, None).await?;
    Ok(Json(json!({})))
}
#[derive(Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct Update {
    #[serde(default)]
    target_ts: u64,
    #[serde(default)]
    sorter: Option<crate::sorter::Spec>,
    #[serde(default)]
    replica_config: Option<crate::redo::managed::ReplicaConfig>,
}
async fn update(
    State(state): State<Shared>,
    Path(id): Path<String>,
    Query(q): Query<ApiQuery>,
    input: Bytes,
) -> std::result::Result<Json<Value>, ApiError> {
    query(&q)?;
    let id = {
        let manager = state.lock().await;
        manager.api_id(&q, &id)?
    };
    {
        let manager = state.lock().await;
        if manager.manifest.feeds.get(&id).is_some_and(|entry| {
            entry.native.is_some() && !matches!(entry.state.as_str(), "stopped" | "failed")
        }) {
            return Err(bad(
                "[CDC:ErrChangefeedUpdateRefused]native changefeed must be stopped before updating",
            ));
        }
    }
    let bound = crate::config_binding::bind_update(&input).map_err(|e| {
        bad(format!(
            "[CDC:ErrAPIInvalidParam]invalid api parameter: {e}"
        ))
    })?;
    if bound["start_ts"].as_u64().is_some_and(|ts| ts != 0) {
        return Err(bad("[CDC:ErrAPIInvalidParam]start_ts can not be updated"));
    }
    {
        let mut manager = state.lock().await;
        if manager
            .manifest
            .feeds
            .get(&id)
            .is_some_and(|entry| entry.native.is_some())
        {
            let mut bound = bound;
            let current = manager.manifest.feeds[&id].native.as_ref().unwrap();
            if bound["replica_config"].is_object() {
                bound["replica_config"] =
                    crate::config_binding::updated_replica(&input, &current.replica).map_err(
                        |e| {
                            bad(format!(
                                "[CDC:ErrAPIInvalidParam]invalid api parameter: {e}"
                            ))
                        },
                    )?;
            }
            let reservation = manager.reserve_lifecycle(&id)?;
            let mut fatal = manager.fatal.subscribe();
            drop(manager);
            tokio::select! {
                biased;
                _ = crate::presence::fenced(&mut fatal) => {
                    return Err(anyhow::anyhow!("coordinator ownership lost").into());
                }
                result = native_config::Update::run(&state, &id, &bound, false) => result?,
            }
            let manager = state.lock().await;
            let entry = manager.manifest.feeds[&id].clone();
            let cluster = manager.manifest.binding.cluster_id;
            let (info, target) = (manager.base_info(&id), manager.info_target(&id)?);
            drop(manager);
            drop(reservation);
            return Ok(Json(crate::native_create::model(
                entry.native.as_ref().unwrap(),
                &entry.id,
                cluster,
                entry.start_ts.unwrap_or(0),
                &target.read(info).await?,
            )));
        }
    }
    let mut decoder = serde_json::Deserializer::from_slice(&input);
    let input = Option::<Update>::deserialize(&mut decoder)
        .map_err(bad)?
        .unwrap_or_default();
    if let Some(sorter) = &input.sorter {
        sorter.validate().map_err(bad)?;
    }
    let mut manager = state.lock().await;
    exists(&manager, &id)?;
    manager.check_lifecycle_reservation(&id)?;
    if !matches!(
        manager.manifest.feeds[&id].state.as_str(),
        "stopped" | "failed"
    ) {
        return Err(ApiError(
            StatusCode::CONFLICT,
            "pause the changefeed before updating sorter limits".into(),
        ));
    }
    if manager.workers.contains_key(&id) || manager.manifest.feeds[&id].draining {
        return Err(ApiError(
            StatusCode::CONFLICT,
            "the previous worker is still draining".into(),
        ));
    }
    if input.sorter.is_none() && input.replica_config.is_none() && input.target_ts == 0 {
        let (info, target) = (manager.base_info(&id), manager.info_target(&id)?);
        drop(manager);
        return Ok(Json(target.read(info).await?));
    }
    if manager.manifest.feeds[&id].resume.is_some() {
        manager.finish_resume(&id, false).await?;
    }
    if input.target_ts != 0 {
        manager.target_update(&id, input.target_ts)?.check(input.target_ts).await?;
    }
    let mut next = manager.manifest.clone();
    let entry = next.feeds.get_mut(&id).unwrap();
    if input.target_ts != 0 {
        entry.target_ts = input.target_ts;
    }
    if let Some(sorter) = input.sorter {
        entry.sorter = sorter;
    }
    if let Some(replica) = input.replica_config {
        if let Some(integrity) = &replica.integrity {
            integrity.validate().map_err(bad)?;
            entry.integrity = integrity.clone();
        }
        if replica
            .force_replicate
            .is_some_and(|force| force != entry.force_replicate)
        {
            return Err(bad("force-replicate is immutable for an existing baseline"));
        }
        if replica.consistent.is_some() {
            let redo = replica
                .redo()
                .map_err(bad)?
                .ok_or_else(|| bad("cannot disable redo on an existing changefeed"))?;
            let old = entry
                .redo
                .as_ref()
                .ok_or_else(|| bad("cannot enable redo on an existing non-redo changefeed"))?;
            if old.storage != redo.storage || old.level != redo.level {
                return Err(bad("redo storage and consistency level are immutable"));
            }
            entry.redo = Some(redo);
        } else if replica.force_replicate.is_none() && replica.integrity.is_none() {
            return Err(bad("cannot disable redo on an existing changefeed"));
        }
    }
    manager.persist(next).await?;
    let (info, target) = (manager.base_info(&id), manager.info_target(&id)?);
    drop(manager);
    Ok(Json(target.read(info).await?))
}
async fn remove(
    State(state): State<Shared>,
    Path(id): Path<String>,
    Query(q): Query<ApiQuery>,
    uri: Uri,
) -> std::result::Result<Json<Value>, ApiError> {
    query(&q)?;
    let mut manager = state.lock().await;
    let id = manager.api_id(&q, &id)?;
    if let Err(error) = exists(&manager, &id) {
        if error.0 == StatusCode::NOT_FOUND && uri.path().starts_with("/api/v2/changefeeds/") {
            return Ok(Json(json!({})));
        }
        return Err(error);
    }
    if manager.manifest.feeds[&id].state != "removing" {
        manager.require_no_lifecycle(&id)?;
        let mut next = manager.manifest.clone();
        next.feeds.get_mut(&id).unwrap().state = "removing".into();
        manager.persist(next).await?;
    }
    let result = manager.start_lifecycle(state.clone(), &id);
    drop(manager);
    lifecycle::wait(result).await?;
    Ok(Json(json!({})))
}
async fn debug_info(State(state): State<Shared>) -> String {
    let manager = state.lock().await;
    let mut text = format!(
        "capture={} cluster={}\n",
        manager.address, manager.manifest.binding.cdc_cluster_id
    );
    for feed in manager.manifest.feeds.values() {
        text.push_str(&format!(
            "changefeed={}/{} state={}\n",
            feed.keyspace_name(),
            feed.id,
            feed.state
        ));
    }
    text
}

async fn status(State(state): State<Shared>) -> Json<Value> {
    let manager = state.lock().await;
    Json(
        json!({"version":crate::native_create::VERSION,"git_hash":null,"pid":std::process::id(),"is_owner":!manager.closing,"source_cluster_id":manager.manifest.binding.cluster_id}),
    )
}

#[derive(Clone)]
struct Observation {
    pd: Pd,
    etcd: crate::etcdserverpb::kv_client::KvClient<tonic::transport::Channel>,
    cluster_id: String,
    alive: watch::Receiver<bool>,
    failed: watch::Receiver<bool>,
}
impl Observation {
    fn check(&self) -> std::result::Result<(), ApiError> {
        if !*self.alive.borrow() || *self.failed.borrow() {
            return Err(ApiError(
                StatusCode::SERVICE_UNAVAILABLE,
                "server is stopping".into(),
            ));
        }
        Ok(())
    }
}
async fn health(State(state): State<Observation>) -> std::result::Result<Json<Value>, ApiError> {
    state.check()?;
    Ok(Json(json!({})))
}
async fn tso(State(mut state): State<Observation>) -> std::result::Result<Json<Value>, ApiError> {
    state.check()?;
    let (timestamp, logic_time) = state.pd.tso().await?;
    Ok(Json(json!({"timestamp":timestamp,"logic_time":logic_time})))
}
async fn captures(
    State(mut state): State<Observation>,
) -> std::result::Result<Json<Value>, ApiError> {
    state.check()?;
    let (owner, captures) = crate::discovery::members(&mut state.etcd, &state.cluster_id).await?;
    let items = captures
        .into_iter()
        .map(|info| {
            json!({"id":info["id"],"is_owner":info["id"].as_str().unwrap().as_bytes()==owner,
        "address":info["address"],"cluster_id":state.cluster_id})
        })
        .collect::<Vec<_>>();
    Ok(Json(json!({"total":items.len(),"items":items})))
}

async fn fence_requests(
    State(failed): State<watch::Receiver<bool>>,
    request: axum::extract::Request,
    next: axum::middleware::Next,
) -> Response {
    let mut failed = failed;
    tokio::select! {biased;
        _=crate::presence::fenced(&mut failed)=>ApiError(StatusCode::SERVICE_UNAVAILABLE,"controller ownership lost or stopping".into()).into_response(),
        response=next.run(request)=>response,
    }
}

async fn set_log_level(input: Bytes) -> std::result::Result<Json<Value>, PreflightError> {
    let bound = crate::config_binding::bind_log(&input)
        .map_err(|e| PreflightError::new("CDC:ErrAPIInvalidParam", e))?;
    let Some(level) = bound["log_level"].as_str() else {
        // The native pointer request becomes nil for JSON null, then Gin's
        // recovery middleware responds with an empty HTTP 500.
        return Err(PreflightError(None));
    };
    crate::logging::set_level(level)
        .map_err(|e| PreflightError::new("CDC:ErrAPIInvalidParam", e))?;
    log::warn!("log level changed level={level}");
    Ok(Json(json!({})))
}

async fn set_redact_mode(input: Bytes) -> std::result::Result<Json<Value>, PreflightError> {
    let bound = crate::config_binding::bind_redact(&input).map_err(|e| {
        PreflightError::new(
            "CDC:ErrAPIInvalidParam",
            format!("invalid redact mode: {e}"),
        )
    })?;
    let Some(value) = bound["redact_info_log"].as_str() else {
        return Err(PreflightError(None));
    };
    let mode = crate::redaction::Mode::parse(value)
        .map_err(|e| PreflightError::new("CDC:ErrAPIInvalidParam", e))?
        .ok_or_else(|| {
            PreflightError::new(
                "CDC:ErrAPIInvalidParam",
                "missing required field 'redact_info_log': must be 'off', 'on', or 'marker'",
            )
        })?;
    let previous = crate::redaction::restrict(mode)
        .map_err(|e| PreflightError::new("CDC:ErrAPIInvalidParam", e))?;
    log::info!(
        "log redaction mode changed from={} to={}",
        previous.name(),
        mode.name()
    );
    Ok(Json(
        json!({"previous_mode":previous.name(),"current_mode":mode.name()}),
    ))
}

// These two native preflight endpoints use RFC errors and full JSON binding,
// independently of the controller's persisted changefeed request contract.
struct PreflightError(Option<Value>);
impl PreflightError {
    fn already_exists(id: &str) -> Self {
        Self::new(
            "CDC:ErrChangeFeedAlreadyExists",
            format!("[CDC:ErrChangeFeedAlreadyExists]changefeed already exists, {id}"),
        )
    }
    fn new(code: &str, message: impl ToString) -> Self {
        Self(Some(
            json!({"error_code":code,"error_msg":message.to_string()}),
        ))
    }
    fn bind(input: &[u8]) -> std::result::Result<Value, Self> {
        let bound = crate::config_binding::bind(input)
            .map_err(|e| Self::new("CDC:ErrAPIInvalidParam", e))?;
        if bound.is_null()
            || bound["replica_config"].is_null()
            || ["dispatchers", "column_selectors"].iter().any(|field| {
                bound["replica_config"]["sink"][field]
                    .as_array()
                    .is_some_and(|rules| rules.iter().any(Value::is_null))
            })
        {
            // Native ToInternalReplicaConfig dereferences these nil pointers;
            // Gin recovery responds with an empty 500. Do not panic the task.
            return Err(Self(None));
        }
        Ok(bound)
    }
}
impl IntoResponse for PreflightError {
    fn into_response(self) -> Response {
        let Some(body) = self.0 else {
            return StatusCode::INTERNAL_SERVER_ERROR.into_response();
        };
        // Native IsHTTPBadRequestError also searches wrapped RFC codes in the
        // message, even when the reported outer code is InvalidReplicaConfig.
        let message = body["error_msg"].as_str().unwrap_or_default();
        let code = body["error_code"].as_str().unwrap_or_default();
        let bad = [
            "ErrAPIInvalidParam",
            "ErrSinkURIInvalid",
            "ErrStartTsBeforeGC",
            "ErrChangeFeedNotExists",
            "ErrTargetTsBeforeStartTs",
            "ErrTableIneligible",
            "ErrFilterRuleInvalid",
            "ErrChangefeedUpdateRefused",
            "ErrMySQLConnectionError",
            "ErrMySQLInvalidConfig",
            "ErrCaptureNotExist",
            "ErrSchedulerRequestFailed",
        ]
        .iter()
        .any(|name| {
            let rfc = format!("CDC:{name}");
            code == rfc || message.contains(&rfc)
        });
        (
            if code == "CDC:ErrManifestCapacity" {
                StatusCode::PAYLOAD_TOO_LARGE
            } else if bad {
                StatusCode::BAD_REQUEST
            } else {
                StatusCode::INTERNAL_SERVER_ERROR
            },
            Json(body),
        )
            .into_response()
    }
}
impl From<anyhow::Error> for PreflightError {
    fn from(error: anyhow::Error) -> Self {
        if let Some(capacity) = error.downcast_ref::<crate::presence::ManifestCapacity>() {
            return Self::new("CDC:ErrManifestCapacity", capacity);
        }
        log::warn!("preflight metadata: {error:#}");
        Self::new(
            "CDC:ErrMetaListDatabases",
            format!("metadata catalog read failed: {error:#}"),
        )
    }
}

fn failpoint_body(input: &[u8]) -> std::result::Result<Value, PreflightError> {
    crate::config_binding::bind_failpoint(input).map_err(|error| {
        PreflightError::new(
            "CDC:ErrAPIInvalidParam",
            format!("invalid request: {error}"),
        )
    })
}
async fn enable_failpoint(input: Bytes) -> std::result::Result<Json<Value>, PreflightError> {
    let body = failpoint_body(&input)?;
    let name = body["name"].as_str().unwrap().trim();
    let expr = body["expr"].as_str().unwrap().trim();
    if name.is_empty() || expr.is_empty() {
        return Err(PreflightError::new(
            "CDC:ErrAPIInvalidParam",
            "name and expr are required",
        ));
    }
    crate::failpoints::enable(name, expr)
        .await
        .map_err(|error| PreflightError::new("", error))?;
    Ok(Json(json!({})))
}
async fn disable_failpoint(
    RawQuery(query): RawQuery,
    input: Bytes,
) -> std::result::Result<Json<Value>, PreflightError> {
    let uri = crate::compat::uri::Uri::parse(&format!("/?{}", query.unwrap_or_default()))
        .map_err(|error| PreflightError::new("CDC:ErrAPIInvalidParam", error))?;
    let query_name = String::from_utf8_lossy(uri.get("name"));
    let mut name = query_name.trim();
    let body;
    if name.is_empty() {
        body = failpoint_body(&input)?;
        name = body["name"].as_str().unwrap().trim();
    }
    if name.is_empty() {
        return Err(PreflightError::new(
            "CDC:ErrAPIInvalidParam",
            "name is required",
        ));
    }
    crate::failpoints::disable(name)
        .await
        .map_err(|error| PreflightError::new("", error))?;
    Ok(Json(json!({})))
}
async fn list_failpoints() -> Json<Vec<crate::failpoints::Info>> {
    Json(crate::failpoints::list().await)
}
fn failpoint_router() -> Router {
    Router::new()
        .route(
            "/debug/failpoints",
            get(list_failpoints)
                .post(enable_failpoint)
                .delete(disable_failpoint),
        )
        .layer(axum::extract::DefaultBodyLimit::disable())
}

async fn preflight_catalog(
    state: Observation,
    bound: &Value,
    replica: Value,
) -> std::result::Result<crate::preflight::Catalog, PreflightError> {
    state.check().map_err(|e| PreflightError::new("", e.1))?;
    // Native GetStorage initializes the shared KV store before NewFilter,
    // including a request whose filter subsequently fails validation.
    let _visibility = state.pd.open_metadata_visibility().await?;
    let mut input = bound.clone();
    input["replica_config"] = replica;
    let request: crate::preflight::Request = serde_json::from_value(input)
        .map_err(|e| PreflightError::new("CDC:ErrAPIInvalidParam", e))?;
    let filter = request
        .filter()
        .map_err(|e| PreflightError::new(e.code, &e))?;
    if bound["start_ts"]
        .as_u64()
        .is_some_and(|ts| ts >= i64::MAX as u64 && ts != u64::MAX)
    {
        // The TiKV client rejects snapshot timestamps in this range;
        // MaxUint64 is the explicit latest-version sentinel and is permitted.
        return Err(PreflightError(None));
    }
    Ok(tokio::time::timeout(
        Duration::from_secs(30),
        crate::preflight::tables(state.pd, request, filter),
    )
    .await
    .context("metadata snapshot read timed out")??)
}
async fn all_tables(
    State(state): State<Observation>,
    selected: api_scope::Selected,
    input: Bytes,
) -> std::result::Result<Json<crate::preflight::Tables>, PreflightError> {
    let state = selected.bind_observation(state);
    // Classic native TiCDC ignores keyspace and other query parameters here.
    let bound = PreflightError::bind(&input)?;
    let replica = crate::replica_validation::normalize(&bound).map_err(|_| PreflightError(None))?;
    Ok(Json(
        preflight_catalog(state, &bound, replica).await?.tables,
    ))
}
async fn verify_table(
    State(state): State<Observation>,
    selected: api_scope::Selected,
    input: Bytes,
) -> std::result::Result<Json<crate::preflight::Tables>, PreflightError> {
    let state = selected.bind_observation(state);
    let bound = PreflightError::bind(&input)?;
    let prepared = crate::replica_validation::prepare(&bound, crate::preflight_storage::check)
        .await
        .map_err(|error| {
            if error.stage == "uri" {
                PreflightError::new("CDC:ErrSinkURIInvalid", "invalid sink URI")
            } else {
                PreflightError::new(
                    "CDC:ErrInvalidReplicaConfig",
                    format!("invalid replica config: {error}"),
                )
            }
        })?;
    let path = String::from_utf8_lossy(&prepared.uri.path);
    let topic = path.trim_matches('/');
    let mq = matches!(
        prepared.uri.scheme.as_str(),
        "kafka" | "kafka+ssl" | "pulsar" | "pulsar+ssl" | "pulsar+http" | "pulsar+https"
    );
    if mq && topic.is_empty() {
        return Err(PreflightError::new(
            "CDC:ErrSinkURIInvalid",
            "no topic is specified in sink-uri",
        ));
    }
    let config = serde_json::from_value(prepared.replica.clone())
        .map_err(|e| PreflightError::new("", format!("table verifier config: {e}")))?;
    let catalog = preflight_catalog(state, &bound, prepared.replica).await?;
    let tables: Vec<_> = catalog
        .selected
        .iter()
        .map(|(schema, info)| crate::table_verifier::Table {
            schema,
            info,
            eligible: crate::preflight::eligible(info),
        })
        .collect();
    crate::table_verifier::verify(
        &config,
        &prepared.uri.scheme,
        topic,
        &prepared.protocol,
        &tables,
    )
    .map_err(|e| PreflightError::new(&format!("CDC:{}", e.code), format!("{}: {e}", e.stage)))?;
    Ok(Json(catalog.tables))
}
async fn renew_paused_gc(
    base: Config,
    mut updates: watch::Receiver<Option<GcState>>,
    failures: tokio::sync::mpsc::Sender<(Option<u64>, Vec<(String, anyhow::Error)>)>,
) {
    let period = crate::source::gc_compat::interval().await;
    let mut timer = tokio::time::interval(period.min(Duration::from_secs(10)));
    let mut publisher = gc::Publisher::default();
    let mut previous = None;
    loop {
        let tick = tokio::select! {
            _ = timer.tick() => true,
            changed = updates.changed() => {
                if changed.is_err() { return; }
                false
            }
        };
        let Some(state) = updates.borrow_and_update().clone() else {
            continue;
        };
        let manifest = &state.manifest;
        let signature = manifest
            .feeds
            .iter()
            .map(|(id, entry)| {
                (
                    id.clone(),
                    entry.keyspace.clone(),
                    entry.state.clone(),
                    entry.start_ts,
                    entry.resume.as_ref().map(|plan| plan.ts),
                    entry.generation.clone(),
                )
            })
            .collect::<Vec<_>>();
        let signature = (signature, manifest.gc_keyspaces.clone());
        let changed = previous.as_ref() != Some(&signature);
        if !tick && !changed {
            continue;
        }
        previous = Some(signature);
        let stale = publisher.round(&base, &state, changed, period).await;
        if !stale.is_empty() {
            match failures.try_send((state.revision, stale)) {
                Ok(()) => {}
                Err(tokio::sync::mpsc::error::TrySendError::Closed(_)) => return,
                Err(tokio::sync::mpsc::error::TrySendError::Full(_)) => {
                    // A fresh round will report any still-stale checkpoints.
                    // A blocked controller must not stop other feeds' leases.
                    log::debug!("GC failure report is already queued; continue lease renewal");
                }
            }
        }
    }
}
async fn serve(base: Config, options: crate::server_options::Options) -> Result<()> {
    node::serve(base, options).await
}
struct Controller {
    router: Router,
    state: Shared,
    maintenance: JoinHandle<()>,
    progress: JoinHandle<()>,
    gc: JoinHandle<()>,
    alive: watch::Sender<bool>,
}
impl Controller {
    async fn shutdown(self) {
        self.alive.send_replace(false);
        self.maintenance.abort();
        self.progress.abort();
        self.gc.abort();
        // Await cancellation before draining workers and withdrawing the
        // candidate. An aborted task can still be polling on another thread.
        let _ = tokio::join!(self.maintenance, self.progress, self.gc);
        self.state.lock().await.shutdown().await;
    }
}
async fn start_controller(
    mut manager: Manager,
    failed: watch::Receiver<bool>,
    etcd: crate::etcdserverpb::kv_client::KvClient<tonic::transport::Channel>,
    security: crate::api_auth::Policy,
) -> Result<Controller> {
    log::debug!(
        "control identity source_cluster_id={} controller_id={} advertise_addr={}",
        manager.manifest.binding.cluster_id,
        manager.manifest.controller_id,
        manager.address
    );
    let (alive, liveness) = watch::channel(true);
    let observation = Observation {
        pd: manager.base.connect_pd().await?,
        etcd,
        cluster_id: manager.manifest.binding.cdc_cluster_id.clone(),
        alive: liveness,
        failed: failed.clone(),
    };
    // initUpstream eagerly opens native default KV storage before the API is
    // ready. An idle server must not restart the cache's zero grace period on
    // its first later metadata request.
    if manager.manifest.binding.kernel.classic() {
        let _visibility = observation.pd.open_metadata_visibility().await?;
    }
    if manager.manifest.binding.kernel.classic() {
        if let Err(error) = observation.pd.label_metadata().await {
            log::warn!("PD metadata region label initialization: {error:#}");
        }
    }
    // An empty manifest is also durable and binds this directory to endpoints.
    manager.persist(manager.manifest.clone()).await?;
    manager.adopt_native().await?;
    for id in manager.manifest.feeds.keys().cloned().collect::<Vec<_>>() {
        manager.restore_placement(&id).await?;
    }
    let (gc_failures, mut gc_failure_rx) = tokio::sync::mpsc::channel(1);
    let gc = tokio::spawn(renew_paused_gc(
        manager.base.clone(),
        manager.gc_updates.subscribe(),
        gc_failures,
    ));
    manager.enqueue_startup_recovery();
    manager.recover_startup().await;
    let lease_authority = manager.base.authority.clone();
    let message_capture = manager
        .base
        .authority
        .as_ref()
        .map(|a| a.local_capture_id.clone())
        .unwrap_or_default();
    let scope_state = api_scope::ScopeState {
        kind: manager.manifest.binding.kernel,
        pd: observation.pd.clone(),
    };
    let state = Arc::new(Mutex::new(manager));
    match tokio::time::timeout(Duration::from_secs(3), progress::round(&state)).await {
        Ok(Ok(())) => {}
        Ok(Err(error)) => log::warn!("coordinator progress recovery: {error:#}"),
        Err(_) => log::warn!("coordinator progress recovery will continue in the background"),
    }
    let progress = tokio::spawn(progress::run(state.clone()));
    let maintenance_state = state.clone();
    let maintenance = tokio::spawn(async move {
        let mut timer = tokio::time::interval(Duration::from_millis(50));
        let mut round = 0;
        loop {
            timer.tick().await;
            let mut manager = maintenance_state.lock().await;
            if manager.closing || *manager.fatal.borrow() {
                return;
            }
            manager.recover_startup().await;
            // Reap failures promptly and finish interrupted lifecycle operations.
            // GC renewal runs independently of this mutex and slow API drains.
            while let Ok((revision, failures)) = gc_failure_rx.try_recv() {
                if let Err(error) = manager.fail_stale_gc(revision, failures).await {
                    log::warn!("controller GC failure: {error:#}");
                }
            }
            if round % 200 == 0 {
                if let Err(e) = manager.maintain().await {
                    log::warn!("controller maintenance: {e:#}");
                }
            } else {
                if manager.workers.values().any(|worker| worker.task.is_finished())
                    || !manager.recovery.failures.is_empty()
                {
                    if let Err(error) = manager.reap().await {
                        log::warn!("coordinator worker recovery: {error:#}");
                    }
                }
                if let Err(e) = manager.coordinator_tick(false).await {
                    log::warn!("coordinator scheduling: {e:#}");
                }
            }
            if round % 20 == 0 {
                manager.retry_lifecycles(&maintenance_state);
            }
            manager.schedule_table_move_recovery(round % 200 == 0).await;
            round += 1;
        }
    });
    let authorization = api_scope::FeedAuth {
        manager: state.clone(),
        policy: security,
        scope: scope_state.clone(),
        etcd: observation.etcd.clone(),
    };
    let feed_auth =
        axum::middleware::from_fn_with_state(authorization.clone(), api_scope::FeedAuth::feed);
    let list_auth = axum::middleware::from_fn_with_state(authorization, api_scope::FeedAuth::list);
    let router = Router::new()
        .route(
            "/api/v2/log/redact",
            post(set_redact_mode).layer(axum::extract::DefaultBodyLimit::disable()),
        )
        .route(
            "/api/v2/log",
            post(set_log_level).layer(axum::extract::DefaultBodyLimit::disable()),
        )
        .route(
            "/api/v2/health",
            get(health).with_state(observation.clone()),
        )
        .route("/api/v2/tso", post(tso).with_state(observation.clone()))
        .merge(unsafe_ops::router(observation.clone()))
        .route(
            "/api/v2/get_all_tables",
            post(all_tables)
                .layer(axum::extract::DefaultBodyLimit::disable())
                .with_state(observation.clone()),
        )
        .route(
            "/api/v2/verify_table",
            post(verify_table)
                .layer(axum::extract::DefaultBodyLimit::disable())
                .with_state(observation.clone()),
        )
        .route("/api/v2/captures", get(captures).with_state(observation))
        .route("/api/v1/captures/drain", axum::routing::put(capture_drain::drain)
            .layer(axum::extract::DefaultBodyLimit::disable()))
        .route("/api/v2/status", get(status))
        .route(
            write_lease::PATH,
            post(write_lease::grant).with_state(lease_authority),
        )
        .route("/status", get(status))
        .route("/debug/info", get(debug_info).layer(list_auth.clone()))
        .route(
            "/debug/puller",
            get(crate::source::span_split::debug).layer(list_auth.clone()),
        )
        .route(
            "/api/v2/changefeeds",
            get(list_native)
                .layer(list_auth.clone())
                .post(create_native)
                .layer(axum::extract::DefaultBodyLimit::disable()),
        )
        .route(
            "/api/rust/changefeeds",
            get(list).layer(list_auth).post(create_legacy),
        )
        .route("/api/rust/bootstraps", get(bootstrap::list))
        .route(
            "/api/rust/maintainers/retry",
            post(maintainer::retry).layer(axum::middleware::from_fn_with_state(
                message_capture,
                crate::messaging::reply,
            )),
        )
        .route(
            "/api/rust/changefeeds/:id",
            get(get_feed_legacy)
                .delete(remove)
                .layer(feed_auth.clone())
                .put(update),
        )
        .route("/api/rust/changefeeds/:id/tables", get(tables))
        .route(
            "/api/rust/changefeeds/:id/replay-spans",
            get(replay_spans::get).put(replay_spans::put),
        )
        .route(
            "/api/rust/changefeeds/:id/source-spans",
            get(spans::get).put(spans::put),
        )
        .route(
            "/api/rust/changefeeds/:id/status",
            get(feed_status).layer(feed_auth.clone()),
        )
        .route(
            "/api/rust/changefeeds/:id/pause",
            post(pause).layer(feed_auth.clone()),
        )
        .route("/api/rust/changefeeds/:id/resume", post(resume))
        .route(
            "/api/v2/changefeeds/:id",
            get(get_feed)
                .delete(remove)
                .layer(feed_auth.clone())
                .put(update_native_api),
        )
        .route("/api/v2/changefeeds/:id/tables", get(native_tables))
        .route("/api/v2/changefeeds/:id/move_table", post(move_table))
        .route(
            "/api/v2/changefeeds/:id/split_table_by_region_count",
            post(spans::split),
        )
        .route(
            "/api/v2/changefeeds/:id/merge_table",
            post(spans::merge_table),
        )
        .route(
            "/api/v2/changefeeds/:id/move_split_table",
            post(spans::move_split),
        )
        .route(
            "/api/v2/changefeeds/:id/get_dispatcher_count",
            get(spans::count),
        )
        .route(
            "/api/v2/changefeeds/:id/status",
            get(feed_status).layer(feed_auth.clone()),
        )
        .route("/api/v2/changefeeds/:id/synced", get(synced::get))
        .route(
            "/api/v2/changefeeds/:id/pause",
            post(pause_native).layer(feed_auth),
        )
        .route(
            "/api/v2/changefeeds/:id/resume",
            post(resume_native).layer(axum::extract::DefaultBodyLimit::disable()),
        )
        .layer(axum::extract::DefaultBodyLimit::max(65536))
        .layer(axum::middleware::from_fn_with_state(
            failed.clone(),
            fence_requests,
        ))
        .layer(axum::middleware::from_fn_with_state(
            scope_state,
            api_scope::middleware,
        ))
        .with_state(state.clone())
        .merge(failpoint_router());
    Ok(Controller {
        router,
        state,
        maintenance,
        progress,
        gc,
        alive,
    })
}

async fn query_tso(args: &[String]) -> Result<()> {
    ensure!(
        args.first().is_some_and(|s| s == "query"),
        "expected cli tso query --pd URL"
    );
    let mut values = BTreeMap::new();
    let mut pending = args[1..].iter();
    while let Some(option) = pending.next() {
        if matches!(option.as_str(), "--help" | "-h") {
            println!("ticdc-rs cli tso query --pd URL [--ca PATH --cert PATH --key PATH]");
            return Ok(());
        }
        let (key, inline) = option
            .split_once('=')
            .map_or((option.as_str(), None), |(k, v)| (k, Some(v)));
        ensure!(
            matches!(
                key,
                "--pd" | "--server" | "--user" | "--password" | "--ca" | "--cert" | "--key"
            ),
            "unsupported option {key} for tso query"
        );
        let value = match inline {
            Some(v) => v.to_owned(),
            None => pending.next().context("missing tso option value")?.clone(),
        };
        values.insert(key.to_owned(), value);
    }
    let tls = crate::tls::Transport::new(crate::tls::Spec::cli(&mut values), false)?;
    let pd = values.remove("--pd").unwrap_or_default();
    crate::discovery::validate_cli_pd(&pd, tls.cli_tls_enabled())?;
    let (mut pd, _) = crate::discovery::connect_with(&pd, tls).await?;
    let (physical, logical) = pd.tso().await?;
    println!("{}", (physical as u64) << 18 | logical as u64);
    Ok(())
}

fn cli_bool(value: &str) -> Result<bool> {
    match value {
        "1" | "t" | "T" | "TRUE" | "true" | "True" => Ok(true),
        "0" | "f" | "F" | "FALSE" | "false" | "False" => Ok(false),
        _ => bail!("invalid boolean value {value}"),
    }
}

fn management_cli_args(args: &[String]) -> Result<Vec<String>> {
    ensure!(
        args.first().is_some_and(|s| s == "cli"),
        "expected cli changefeed or capture"
    );
    let mut index = 1;
    let mut options = Vec::new();
    while args
        .get(index)
        .is_some_and(|arg| !matches!(arg.as_str(), "changefeed" | "capture" | "unsafe" | "tso"))
    {
        let option = &args[index];
        let key = option
            .split_once('=')
            .map_or(option.as_str(), |(key, _)| key);
        ensure!(
            matches!(
                key,
                "--server" | "--pd" | "--user" | "--password" | "--ca" | "--cert" | "--key" | "--log-level" | "--log-file"
            ),
            "unsupported CLI option {key}"
        );
        options.push(option.clone());
        index += 1;
        if !option.contains('=') {
            options.push(args.get(index).context("missing CLI option value")?.clone());
            index += 1;
        }
    }
    let resource = args
        .get(index)
        .context("expected cli changefeed or capture")?;
    index += 1;
    while args.get(index).is_some_and(|arg| arg.starts_with('-')) {
        let option = &args[index];
        let mut key = option
            .split_once('=')
            .map_or(option.as_str(), |(key, _)| key);
        let short_inline = !key.starts_with("--") && key.len() > 2;
        if short_inline && (key.starts_with("-c") || key.starts_with("-k")) {
            key = &key[..2];
        }
        ensure!(
            matches!(
                key,
                "--server" | "--pd" | "--user" | "--password" | "--ca" | "--cert" | "--key" | "--log-level" | "--log-file"
            ) || (resource == "changefeed"
                && matches!(key, "--changefeed-id" | "-c" | "--keyspace" | "-k"))
                || (resource == "unsafe" && key == "--no-confirm"),
            "unsupported CLI option {key} before {resource} command"
        );
        options.push(option.clone());
        index += 1;
        if !option.contains('=')
            && !short_inline
            && !matches!(
                key,
                "--simple" | "-s" | "--all" | "-a" | "--no-confirm" | "--paused"
            )
        {
            options.push(args.get(index).context("missing CLI option value")?.clone());
            index += 1;
        }
    }
    let action = args.get(index).context("missing management command")?;
    let mut result = vec!["cli".into(), resource.clone(), action.clone()];
    result.extend(options);
    result.extend_from_slice(&args[index + 1..]);
    Ok(result)
}

fn table_command(action: &str) -> bool {
    matches!(
        action,
        "move-table" | "move-split-table" | "merge-table" | "split-table-by-region-count"
    )
}
async fn move_table_command(
    action: &str,
    url: &str,
    options: &mut BTreeMap<String, String>,
    credentials: &crate::api_auth::Credentials,
    tls: &crate::tls::Transport,
) -> Result<()> {
    let id = options
        .remove("--changefeed-id")
        .context("required flag changefeed-id is not set")?;
    let table = options
        .remove("--table-id")
        .context("required flag table-id is not set")?
        .parse::<i64>()?;
    let target = if matches!(action, "move-table" | "move-split-table") {
        Some(
            options
                .remove("--target-node-id")
                .context("required flag target-node-id is not set")?,
        )
    } else {
        None
    };
    let keyspace = options
        .remove("--keyspace")
        .unwrap_or_else(|| "default".into());
    let mode = options
        .remove("--mode")
        .unwrap_or_else(|| "0".into())
        .parse::<i64>()?;
    let wait = cli_bool(&options.remove("--wait").unwrap_or_else(|| "true".into()))?;
    ensure!(options.is_empty(), "unknown table move options");
    let mut endpoint = reqwest::Url::parse(url)?;
    endpoint.set_path(&format!(
        "/api/v2/changefeeds/{id}/{}",
        action.replace('-', "_")
    ));
    endpoint.set_query(None);
    endpoint
        .query_pairs_mut()
        .append_pair("keyspace", &keyspace)
        .append_pair("tableID", &table.to_string())
        .append_pair("mode", &mode.to_string());
    if let Some(target) = target {
        endpoint
            .query_pairs_mut()
            .append_pair("targetNodeID", &target);
    }
    if action == "move-table" {
        endpoint
            .query_pairs_mut()
            .append_pair("wait", &wait.to_string());
    }
    let result: Result<()> = async {
        let response = credentials
            .apply(tls.http().build()?.post(endpoint))
            .send()
            .await?;
        let status = response.status();
        if !status.is_success() {
            let body: Value = response.json().await?;
            bail!("{}", body["error_msg"].as_str().unwrap_or_default());
        }
        Ok(())
    }
    .await;
    println!(
        "{}",
        serde_json::to_string_pretty(&json!({
            "success": result.is_ok(), "error": result.err().map(|e| e.to_string()).unwrap_or_default()
        }))?
    );
    Ok(())
}

const SERVER_USAGE: &str = "Usage:\n  ticdc-rs server [--addr HOST:PORT | --listen HOST:PORT] [--advertise-addr HOST:PORT] [--pd http://HOST:PORT] [--cluster-id ID] [--data-dir PATH] [--tz ZONE] [--gc-ttl SECONDS] [--log-file PATH] [--log-level debug|info|warn|error] [--config FILE] [--changefeed-read-compatibility=legacy (Classic)]";

fn parse_management_options(
    action: &str,
    arguments: &[String],
    options: &mut BTreeMap<String, String>,
    filters: &mut Vec<String>,
    duplicate_options: &mut BTreeSet<String>,
) -> Result<()> {
    let mut pending: VecDeque<_> = arguments.iter().cloned().collect();
    while let Some(argument) = pending.pop_front() {
        let (key, inline) = if argument.starts_with('-') && !argument.starts_with("--") {
            let key = match argument.as_bytes().get(1) {
                Some(b'c') => "--changefeed-id",
                Some(b'k') => "--keyspace",
                Some(b's') => "--simple",
                Some(b'a') => "--all",
                Some(b'v') => "--verbose",
                Some(b't') if table_command(action) => "--table-id",
                Some(b'd') if matches!(action, "move-table" | "move-split-table") => {
                    "--target-node-id"
                }
                _ => bail!("unsupported option {argument}"),
            };
            let tail = &argument[2..];
            let inline = if let Some(value) = tail.strip_prefix('=') {
                Some(value)
            } else if tail.is_empty() {
                None
            } else if matches!(key, "--simple" | "--all" | "--verbose") {
                pending.push_front(format!("-{tail}"));
                None
            } else {
                Some(tail)
            };
            (key, inline)
        } else {
            argument
                .split_once('=')
                .map_or((argument.as_str(), None), |(key, value)| (key, Some(value)))
        };
        ensure!(key.starts_with("--"), "expected an option, got {key}");
        let value = if let Some(value) = inline {
            value.to_owned()
        } else if matches!(
            key,
            "--paused" | "--no-confirm" | "--simple" | "--all" | "--wait" | "--verbose" | "--disable-gc-check"
        ) {
            "true".into()
        } else {
            pending.pop_front().context("missing option value")?
        };
        if matches!(key, "--simple" | "--all" | "--no-confirm" | "--wait" | "--verbose" | "--disable-gc-check") {
            cli_bool(&value)?;
        }
        if key == "--filter" {
            filters.push(value);
            continue;
        }
        if options.insert(key.to_owned(), value).is_some() {
            duplicate_options.insert(key.to_owned());
        }
    }
    Ok(())
}

pub async fn command(args: &[String]) -> Result<()> {
    if args.first().is_some_and(|s| s == "decode-csv") {
        return crate::storage::csv::decoder::command(&args[1..]);
    }
    if args.first().is_some_and(|s| s == "decode-open") {
        return crate::open::decoder::command(&args[1..]);
    }
    if args.first().is_some_and(|s| s == "decode-debezium") {
        return crate::debezium::decoder::command(&args[1..]);
    }
    if args.first().is_some_and(|s| s == "decode-canal") {
        return crate::canal::decoder::command(&args[1..]).await;
    }
    if args.first().is_some_and(|s| s == "decode-simple") {
        return crate::simple::decoder::command(&args[1..]).await;
    }
    if args.first().is_some_and(|s| s == "decode-avro") {
        return crate::avro::decoder::command(&args[1..]).await;
    }
    if args.first().is_some_and(|s| s == "migrate-sql-metadata") {
        return crate::sql_metadata_migration::command(&args[1..]).await;
    }
    if args.first().is_some_and(|s| s == "version") {
        let mut help = false;
        let mut flags = true;
        let mut positional = false;
        for arg in &args[1..] {
            if flags && arg == "--" {
                flags = false;
                continue;
            }
            if flags {
                let (key, value) = arg.split_once('=').unwrap_or((arg, "true"));
                let help_flag = key == "--help"
                    || key.strip_prefix('-').is_some_and(|short| {
                        !short.is_empty() && short.bytes().all(|byte| byte == b'h')
                    });
                if help_flag {
                    help = cli_bool(value)?;
                    continue;
                }
                ensure!(!arg.starts_with('-') || arg == "-", "unknown flag {arg}");
            }
            positional = true;
        }
        if help {
            println!("Output version information\n\nUsage:\n  ticdc-rs version [flags]\n\nFlags:\n  -h, --help   help for version");
            return Ok(());
        }
        ensure!(!positional, "version accepts no arguments");
        println!(
            "Release Version: {}\nGit Commit Hash: {}\nGit Branch: {}\nUTC Build Time: {}\nFailpoint Build: {}\nKernel Type: {}\nImplementation: Rust",
            crate::native_create::VERSION,
            env!("TICDC_RS_GIT_COMMIT_HASH"),
            env!("TICDC_RS_GIT_BRANCH"),
            env!("TICDC_RS_UTC_BUILD_TIME"),
            cfg!(feature = "failpoints"),
            crate::kernel::Kind::compiled().name()
        );
        if let Some(source) = option_env!("TICDC_RS_INTEGRATION_SOURCE") {
            println!("Integration Source SHA-256: {source}");
        }
        return Ok(());
    }
    if args.first().is_some_and(|s| s == "redo") {
        return crate::redo::command(&args[1..]).await;
    }
    if matches!(args.first().map(String::as_str), Some("--help" | "-h")) {
        println!("ticdc-rs version\nticdc-rs decode-open [--compression none|snappy|lz4]\nticdc-rs decode-canal [--compression none|snappy|lz4] [--extension true|false] [--claim-storage URI] [--upstream MYSQL_URI]\nticdc-rs decode-debezium [--extension true|false] [--disable-schema true|false] [--time-zone ZONE]\nticdc-rs decode-simple [--encoding-format json|avro] [--compression none|snappy|lz4] [--claim-storage URI] [--upstream MYSQL_URI]\nticdc-rs decode-avro [--schema-registry URL] [--config AVRO.json]\nticdc-rs decode-csv --table-info TABLE.json --schema DATABASE [--config CSV.json]\nticdc-rs migrate-sql-metadata --downstream MYSQL_URI\nticdc-rs [server --listen 127.0.0.1:8300 --data-dir .ticdc-rs]\nticdc-rs cli tso query --pd http://127.0.0.1:2379\nticdc-rs cli changefeed move-table -c ID -t TABLE_ID -d CAPTURE_ID [--mode 0] [--wait=true]\nticdc-rs cli changefeed <create|update|list|query|pause|resume|remove> [--server URL] [--changefeed-id ID] [--table DB.TABLE | --filter RULE ...] [--case-sensitive true|false] [--sink-uri kafka://HOST:9092/TOPIC | pulsar://HOST:6650/TOPIC | s3://BUCKET/PREFIX] [--routes JSON] [--schema-registry URL] [--start-ts N] [--snapshot 0|1] [--force-replicate true|false] [--snapshot-batch-size N] [--sorter-memory-quota-bytes N] [--sorter-disk-quota-bytes N] [--redo-storage file:///ABS/BASE] [--redo-disk-quota-bytes N] [--redo-retention-seconds N|none] [--paused]\nNo subcommand: standalone replication using UPSTREAM/DOWNSTREAM/PD/STATUS/TABLE.");
        return Ok(());
    }
    if args[0] == "server" {
        let Some(mut options) = crate::server_options::Options::parse(&args[1..])
            .inspect_err(|_| eprintln!("{SERVER_USAGE}"))?
        else {
            println!("{SERVER_USAGE}");
            return Ok(());
        };
        crate::redaction::initialize(options.redact);
        crate::logging::init(options.log_file.as_deref(), options.log_level)?;
        options.puller.install()?;
        crate::sorter::set_large_txn_threshold(options.large_txn_threshold)?;
        options.event_store.install()?;
        options.schema_store.clone().install()?;
        if options.security.required && options.security.legacy_metadata_reads {
            log::info!("Classic legacy changefeed metadata reads enabled");
        }
        crate::sql_timestamp::initialize(&options.timezone)?;
        let mut base = Config::from_env_with_sorter(crate::sorter::Spec::managed())?;
        base.tls = crate::tls::Transport::new(options.tls.clone(), true)?;
        if let Some(pd) = options.pd.take() {
            let changed = pd != base.pd;
            base.pd = pd;
            if crate::kernel::Kind::compiled().classic() && (changed || base.tls.active()) {
                base.bind_source().await?;
            }
        }
        log::info!(
            "starting control server cluster-id={} pd={}",
            options.cluster_id,
            base.pd
        );
        return serve(base, options).await;
    }
    let normalized = management_cli_args(args)?;
    let args = normalized.as_slice();
    if args[1] == "tso" {
        return query_tso(&args[2..]).await;
    }
    if args[1] == "unsafe" {
        return unsafe_ops::command(&args[2..]).await;
    }
    let action = args[2].as_str();
    if args[1] == "capture" {
        ensure!(action == "list", "unsupported capture command {action}");
    }
    let mut options = BTreeMap::new();
    let mut filters = Vec::new();
    let mut duplicate_options = BTreeSet::new();
    parse_management_options(action, &args[3..], &mut options, &mut filters, &mut duplicate_options)?;
    let action_name = action;
    ensure!(
        filters.is_empty() || action_name == "create",
        "--filter is only valid for create"
    );
    for option in options.keys() {
        let allowed = matches!(
            option.as_str(),
            "--server"
                | "--pd"
                | "--keyspace"
                | "--user"
                | "--password"
                | "--ca"
                | "--cert"
                | "--key"
                | "--log-level"
                | "--log-file"
        ) || (action_name == "query" && option == "--simple")
            || (action_name == "list" && option == "--all")
            || (table_command(action_name) && matches!(option.as_str(), "--table-id" | "--mode"))
            || (matches!(action_name, "move-table" | "move-split-table")
                && option == "--target-node-id")
            || (action_name == "move-table" && option == "--wait")
            || (action_name == "update"
                && matches!(option.as_str(), "--sink-uri" | "--no-confirm" | "--config"))
            || (action_name == "resume"
                && matches!(
                    option.as_str(),
                    "--overwrite-checkpoint-ts"
                        | "--no-confirm"
                        | "--upstream-pd"
                        | "--upstream-ca"
                        | "--upstream-cert"
                        | "--upstream-key"
                        | "--verbose"
                ))
            || (action_name != "list" && option == "--changefeed-id")
            || (matches!(action_name, "create" | "update")
                && matches!(
                    option.as_str(),
                    "--sorter-memory-quota-bytes"
                        | "--target-ts"
                        | "--sorter-disk-quota-bytes"
                        | "--redo-disk-quota-bytes"
                        | "--redo-retention-seconds"
                        | "--integrity-check-level"
                        | "--corruption-handle-level"
                        | "--schema-registry"
                        | "--sort-engine"
                        | "--sort-dir"
                        | "--upstream-pd"
                        | "--upstream-ca"
                        | "--upstream-cert"
                        | "--upstream-key"
                        | "--verbose"
                ))
            || (action_name == "create"
                && matches!(
                    option.as_str(),
                    "--table"
                        | "--config"
                        | "--start-ts"
                        | "--snapshot"
                        | "--snapshot-batch-size"
                        | "--paused"
                        | "--case-sensitive"
                        | "--sink-uri"
                        | "--routes"
                        | "--redo-storage"
                        | "--force-replicate"
                        | "--tz"
                        | "--no-confirm"
                        | "--disable-gc-check"
                ));
        ensure!(allowed, "unsupported option {option} for {action_name}");
    }
    let force_replicate_requested = options.contains_key("--force-replicate");
    let id_requested = options.contains_key("--changefeed-id");
    let case_sensitive_requested = options.contains_key("--case-sensitive");
    let schema_registry_requested = options.contains_key("--schema-registry");
    let legacy_create = !filters.is_empty()
        || options.keys().any(|key| {
            matches!(
                key.as_str(),
                "--table"
                    | "--snapshot"
                    | "--snapshot-batch-size"
                    | "--paused"
                    | "--routes"
                    | "--redo-storage"
                    | "--redo-disk-quota-bytes"
                    | "--redo-retention-seconds"
                    | "--sorter-memory-quota-bytes"
                    | "--sorter-disk-quota-bytes"
            )
        });
    let native_changefeed = args[1] == "changefeed"
        && matches!(action, "create" | "update" | "resume" | "remove" | "pause" | "list" | "query")
        && !legacy_create
        && options.get("--changefeed-id").is_none_or(|id| id.is_empty() || crate::native_create::valid_id(id));
    if native_changefeed {
        return changefeed_cli::command(action, options).await;
    }
    ensure!(
        duplicate_options.is_empty() || matches!(action, "list" | "query") || table_command(action),
        "duplicate option {}", duplicate_options.first().map_or("", String::as_str)
    );
    if options.remove("--tz").is_some_and(|tz| tz != "SYSTEM") {
        println!("[WARN] --tz is deprecated in changefeed settings.");
    }
    let tls = crate::tls::Transport::new(crate::tls::Spec::cli(&mut options), false)?;
    let credentials = crate::api_auth::Credentials::from_options(&mut options);
    let mut take = |key: &str, default: &str| options.remove(key).unwrap_or_else(|| default.into());
    let server = take("--server", "");
    let pd = take("--pd", "");
    ensure!(server.is_empty() || pd.is_empty(), "Parameter --pd is deprecated, please use parameter --server instead. These two parameters cannot be specified at the same time.");
    let url = if !pd.is_empty() {
        crate::discovery::validate_cli_pd(&pd, tls.cli_tls_enabled())?;
        crate::discovery::server_with(&pd, tls.clone()).await?
    } else if !server.is_empty() {
        server
    } else {
        "127.0.0.1:8300".into()
    };
    let url = tls.uri(&url, "");
    if args[1] == "capture" {
        ensure!(
            options.is_empty() && filters.is_empty(),
            "capture list accepts only --server or --pd"
        );
        let response = tls
            .http()
            .timeout(Duration::from_secs(30))
            .build()?
            .get(format!("{}/api/v2/captures", url.trim_end_matches('/')));
        let response = credentials.apply(response).send().await?;
        let status = response.status();
        let value: Value = response.json().await?;
        ensure!(status.is_success(), "HTTP {status}: {value}");
        let items = value["items"].as_array().context("missing capture list")?;
        let captures = items
            .iter()
            .map(|item| {
                json!({
                    "id": item["id"], "is-owner": item["is_owner"],
                    "address": item["address"], "cluster-id": item["cluster_id"]
                })
            })
            .collect::<Vec<_>>();
        println!("{}", serde_json::to_string_pretty(&captures)?);
        return Ok(());
    }
    if table_command(action) {
        return move_table_command(action, &url, &mut options, &credentials, &tls).await;
    }
    let id = take("--changefeed-id", "");
    // TiCDC defaults pause/create to an empty keyspace. Rust extension
    // endpoints retain their existing default selector.
    let native_selector = (id.is_empty() || crate::native_create::valid_id(&id))
        && (action != "create" || !legacy_create);
    let keyspace = take(
        "--keyspace",
        if native_selector && matches!(action, "pause" | "create") {
            ""
        } else {
            "default"
        },
    );
    let overwrite = take("--overwrite-checkpoint-ts", "");
    let no_confirm = cli_bool(&take("--no-confirm", "false"))?;
    let simple = cli_bool(&take("--simple", "false"))?;
    let all = cli_bool(&take("--all", "false"))?;
    let resume_pd = take("--upstream-pd", "");
    let resume_ca = take("--upstream-ca", "");
    let resume_cert = take("--upstream-cert", "");
    let resume_key = take("--upstream-key", "");
    let table = take("--table", "");
    let config_file = take("--config", "");
    ensure!(config_file.is_empty() || !legacy_create, "--config requires native changefeed configuration; choose native configuration or Rust extension flags");
    let snapshot = take("--snapshot", "1");
    let start_ts = take("--start-ts", "");
    let target_ts = take("--target-ts", "");
    let batch_size = take("--snapshot-batch-size", "256");
    let paused = take("--paused", "false");
    let force_replicate = take("--force-replicate", "false").parse::<bool>()?;
    let integrity_level = take("--integrity-check-level", "");
    let corruption_level = take("--corruption-handle-level", "");
    let case_sensitive = take("--case-sensitive", "true");
    let sink_uri = take("--sink-uri", "");
    let schema_registry = take("--schema-registry", "");
    ensure!(
        schema_registry.is_empty() || !legacy_create,
        "--schema-registry requires a native changefeed"
    );
    let routes = take("--routes", "[]");
    let memory = take("--sorter-memory-quota-bytes", "");
    let disk = take("--sorter-disk-quota-bytes", "");
    let redo_storage = take("--redo-storage", "");
    let redo_disk = take("--redo-disk-quota-bytes", "");
    let redo_retention = take("--redo-retention-seconds", "");
    ensure!(
        options.is_empty(),
        "unknown CLI options: {:?}",
        options.keys()
    );
    ensure!(
        start_ts.is_empty() || action == "create",
        "--start-ts is only valid for create"
    );
    ensure!(
        matches!(
            action,
            "create" | "update" | "list" | "query" | "pause" | "resume" | "remove"
        ),
        "unknown changefeed action {action}"
    );
    if action == "query" && simple {
        ensure!(id_requested, "required flag changefeed-id is not set");
    } else if action != "list" && !(action == "create" && id.is_empty() && !legacy_create) {
        validate_id(&id)?;
    }
    let path = if action == "create" && legacy_create {
        "/api/rust/changefeeds".into()
    } else if action == "list" || action == "create" || (action == "query" && simple) {
        "/api/v2/changefeeds".into()
    } else if matches!(action, "pause" | "resume") {
        format!("/api/v2/changefeeds/{id}/{action}")
    } else {
        format!("/api/v2/changefeeds/{id}")
    };
    let mut endpoint = reqwest::Url::parse(&url)?;
    let path = if !simple && !id.is_empty() && !crate::native_create::valid_id(&id) {
        path.replace("/api/v2/", "/api/rust/")
    } else {
        path
    };
    endpoint.set_path(&path);
    endpoint.set_query(None);
    endpoint
        .query_pairs_mut()
        .append_pair("keyspace", &keyspace);
    if simple || action == "list" {
        endpoint.query_pairs_mut().append_pair("state", "all");
    }
    let client = tls.http().build()?;
    let rust_endpoint = endpoint.path().starts_with("/api/rust/");
    if action == "remove" && !rust_endpoint {
        let response = credentials
            .apply(client.get(endpoint.clone()))
            .send()
            .await?;
        let status = response.status();
        let body = response.bytes().await?;
        if !status.is_success()
            && serde_json::from_slice::<Value>(&body)
                .is_ok_and(|value| value["error_code"] == "CDC:ErrChangeFeedNotExists")
        {
            println!("Changefeed not found.\nID: {id}");
            return Ok(());
        }
        ensure!(
            status.is_success(),
            "HTTP {status}: {}",
            String::from_utf8_lossy(&body)
        );
    }
    let sorter = |mut spec: crate::sorter::Spec| -> Result<crate::sorter::Spec> {
        if !memory.is_empty() {
            spec.memory_quota_bytes = memory.parse()?;
        }
        if !disk.is_empty() {
            spec.disk_quota_bytes = disk.parse()?;
        }
        spec.validate()?;
        Ok(spec)
    };
    let request = match action {
        "create" => {
            ensure!(
                matches!(snapshot.as_str(), "0" | "1"),
                "snapshot must be 0 or 1"
            );
            let mut request = json!({"changefeed_id":id,"table":table,"snapshot":snapshot=="1","snapshot_batch_size":batch_size.parse::<usize>()?,"pause":paused=="true"});
            if !start_ts.is_empty() {
                request["start_ts"] = json!(start_ts.parse::<u64>()?);
            }
            if !target_ts.is_empty() {
                request["target_ts"] = json!(target_ts.parse::<u64>()?);
            }
            request["replica_config"] = if legacy_create {
                json!({"force_replicate":force_replicate})
            } else {
                crate::native_toml::replica("")?
            };
            request["replica_config"]["force_replicate"] = json!(force_replicate);
            if !integrity_level.is_empty() || !corruption_level.is_empty() {
                let mut integrity = crate::integrity::Spec::default();
                if !integrity_level.is_empty() {
                    integrity.integrity_check_level = integrity_level.clone();
                }
                if !corruption_level.is_empty() {
                    integrity.corruption_handle_level = corruption_level.clone();
                }
                integrity.validate()?;
                request["replica_config"]["integrity"] = json!(integrity);
            }
            if !memory.is_empty() || !disk.is_empty() {
                request["sorter"] = json!(sorter(crate::sorter::Spec::managed())?);
            }
            if !redo_storage.is_empty() {
                let mut consistent: crate::redo::managed::Consistent =
                    serde_json::from_value(json!({"level":"eventual","storage":redo_storage}))?;
                if !redo_disk.is_empty() {
                    consistent.disk_quota_bytes = redo_disk.parse()?;
                }
                if !redo_retention.is_empty() {
                    consistent.retention_seconds = if redo_retention == "none" {
                        None
                    } else {
                        Some(redo_retention.parse()?)
                    };
                }
                consistent.enabled()?;
                request["replica_config"]["consistent"] = json!(consistent);
            } else {
                ensure!(
                    redo_disk.is_empty(),
                    "--redo-disk-quota-bytes requires --redo-storage for create"
                );
                ensure!(
                    redo_retention.is_empty(),
                    "--redo-retention-seconds requires --redo-storage for create"
                );
            }
            if !sink_uri.is_empty() {
                let routes: Vec<crate::mq::Route> = serde_json::from_str(&routes)?;
                if crate::sql_sink::is_sql(&sink_uri) {
                    crate::sql_sink::connection_uri(&sink_uri)?;
                } else {
                    crate::mq::Spec::parse(&sink_uri, routes.clone())?;
                }
                request["sink_uri"] = json!(sink_uri);
                request["routes"] = json!(routes);
            } else {
                ensure!(routes == "[]", "--routes requires --sink-uri");
            }
            if !filters.is_empty() {
                ensure!(table.is_empty(), "choose --table or --filter");
                let mut rules = Vec::new();
                for rule in filters {
                    if let Some(path) = rule.strip_prefix('@') {
                        for line in fs::read_to_string(path)?.lines() {
                            ensure!(
                                !line.trim_start().starts_with('@'),
                                "recursive filter file imports are unsupported"
                            );
                            rules.push(line.to_string());
                        }
                    } else {
                        rules.push(rule);
                    }
                }
                let filter = crate::filter::Spec {
                    rules,
                    case_sensitive: case_sensitive.parse()?,
                };
                filter.compile()?;
                request["filter"] = serde_json::to_value(filter)?;
            }
            if !legacy_create {
                if !config_file.is_empty() {
                    let integrity = request["replica_config"].get("integrity").cloned();
                    request["replica_config"] =
                        crate::native_toml::replica(&fs::read_to_string(&config_file)?)?;
                    if let Some(integrity) = integrity {
                        request["replica_config"]["integrity"] = integrity;
                    }
                    if force_replicate_requested {
                        request["replica_config"]["force_replicate"] = json!(force_replicate);
                    }
                }
                if !force_replicate_requested && config_file.is_empty() {
                    request["replica_config"]
                        .as_object_mut()
                        .unwrap()
                        .remove("force_replicate");
                }
                if case_sensitive_requested {
                    request["replica_config"]["case_sensitive"] =
                        json!(case_sensitive.parse::<bool>()?);
                }
                request["replica_config"] = crate::native_toml::complete_create(
                    request["replica_config"].take(),
                    &sink_uri,
                    &schema_registry,
                )
                .await?;
                request.as_object_mut().unwrap().retain(|key, _| {
                    matches!(
                        key.as_str(),
                        "changefeed_id" | "sink_uri" | "start_ts" | "target_ts" | "replica_config"
                    )
                });
                if !rust_endpoint {
                    request["keyspace"] = json!(keyspace);
                }
            }
            client.post(endpoint).json(&request)
        }
        "update" => {
            ensure!(
                !sink_uri.is_empty()
                    || !config_file.is_empty()
                    || !memory.is_empty()
                    || !target_ts.is_empty()
                    || !disk.is_empty()
                    || !redo_disk.is_empty()
                    || !redo_retention.is_empty()
                    || !integrity_level.is_empty()
                    || !corruption_level.is_empty()
                    || schema_registry_requested,
                "provide sink URI, sorter, redo, schema registry or integrity configuration to update"
            );
            let current = credentials
                .apply(client.get(endpoint.clone()))
                .send()
                .await?
                .error_for_status()?
                .json::<Value>()
                .await?;
            let mut update = json!({});
            if !config_file.is_empty() || schema_registry_requested {
                ensure!(
                    !rust_endpoint,
                    "--config and --schema-registry require a native changefeed"
                );
                update["replica_config"] = if config_file.is_empty() {
                    current["config"].clone()
                } else {
                    crate::native_toml::update(
                        &fs::read_to_string(&config_file)?,
                        &current["config"],
                    )?
                };
                if schema_registry_requested {
                    update["replica_config"]["sink"]["schema_registry"] = json!(schema_registry);
                }
                if !no_confirm && sink_uri.is_empty() {
                    eprint!("Update changefeed {id} configuration? [y/N] ");
                    let mut answer = String::new();
                    std::io::stdin().read_line(&mut answer)?;
                    ensure!(
                        matches!(answer.trim().to_ascii_lowercase().as_str(), "y" | "yes"),
                        "update cancelled"
                    );
                }
            }
            if !sink_uri.is_empty() {
                if !no_confirm {
                    eprint!("Update changefeed {id}? [y/N] ");
                    let mut answer = String::new();
                    std::io::stdin().read_line(&mut answer)?;
                    ensure!(
                        matches!(answer.trim().to_ascii_lowercase().as_str(), "y" | "yes"),
                        "update cancelled"
                    );
                }
                update["sink_uri"] = json!(sink_uri);
            }
            if !target_ts.is_empty() {
                update["target_ts"] = json!(target_ts.parse::<u64>()?);
            }
            if !memory.is_empty() || !disk.is_empty() {
                let spec = sorter(serde_json::from_value(current["sorter"].clone())?)?;
                update["sorter"] = json!(spec);
            }
            if !redo_disk.is_empty() || !redo_retention.is_empty() {
                let mut consistent: crate::redo::managed::Consistent =
                    serde_json::from_value(current["replica_config"]["consistent"].clone())
                        .context("changefeed has no redo configuration")?;
                if !redo_disk.is_empty() {
                    consistent.disk_quota_bytes = redo_disk.parse()?;
                }
                if !redo_retention.is_empty() {
                    consistent.retention_seconds = if redo_retention == "none" {
                        None
                    } else {
                        Some(redo_retention.parse()?)
                    };
                }
                consistent.enabled()?;
                update["replica_config"] = json!({"consistent":consistent});
            }
            if !integrity_level.is_empty() || !corruption_level.is_empty() {
                let mut integrity: crate::integrity::Spec =
                    serde_json::from_value(current["replica_config"]["integrity"].clone())?;
                if !integrity_level.is_empty() {
                    integrity.integrity_check_level = integrity_level.clone();
                }
                if !corruption_level.is_empty() {
                    integrity.corruption_handle_level = corruption_level.clone();
                }
                integrity.validate()?;
                if update.get("replica_config").is_none() {
                    update["replica_config"] = json!({});
                }
                update["replica_config"]["integrity"] = json!(integrity);
            }
            client.put(endpoint).json(&update)
        }
        "resume" => {
            let mut body = json!({});
            if !overwrite.is_empty() {
                let mut tso = endpoint.clone();
                tso.set_path("/api/v2/tso");
                let response = client.post(tso).json(&json!({})).send().await?;
                let status = response.status();
                let value: Value = response.json().await?;
                ensure!(status.is_success(), "HTTP {status}: {value}");
                let now = (value["timestamp"]
                    .as_u64()
                    .context("missing TSO timestamp")?
                    << 18)
                    | value["logic_time"]
                        .as_u64()
                        .context("missing TSO logical time")?;
                let point = if overwrite.eq_ignore_ascii_case("now") {
                    now
                } else {
                    overwrite
                        .parse::<u64>()
                        .ok()
                        .filter(|v| *v != 0 && overwrite.bytes().all(|b| b.is_ascii_digit()))
                        .with_context(|| {
                            format!(
                                "[CDC:ErrCliInvalidCheckpointTs]invalid checkpoint-ts {overwrite}"
                            )
                        })?
                };
                ensure!(point<=now,"[CDC:ErrCliCheckpointTsIsInFuture]checkpoint {point} is greater than current TSO {now}");
                if !no_confirm {
                    eprint!("Overwrite checkpoint for changefeed {id} with {point}? [y/N] ");
                    let mut answer = String::new();
                    std::io::stdin().read_line(&mut answer)?;
                    ensure!(
                        answer.trim().eq_ignore_ascii_case("y")
                            || answer.trim().eq_ignore_ascii_case("yes"),
                        "resume cancelled"
                    );
                }
                body["overwrite_checkpoint_ts"] = json!(point);
            }
            if !resume_pd.is_empty() {
                body["pd_addrs"] = json!(resume_pd.split(',').collect::<Vec<_>>());
                body["ca_path"] = json!(resume_ca);
                body["cert_path"] = json!(resume_cert);
                body["key_path"] = json!(resume_key);
            }
            client.post(endpoint).json(&body)
        }
        "pause" => client.post(endpoint).json(&json!({})),
        "remove" => client.delete(endpoint),
        _ => client.get(endpoint),
    };
    let response = credentials.apply(request).send().await?;
    let status = response.status();
    let rust_output = response
        .headers()
        .get(RUST_OUTPUT_HEADER)
        .is_some_and(|value| value == "rust")
        || rust_endpoint;
    let body = response.bytes().await?;
    if !status.is_success() {
        bail!("HTTP {status}: {}", String::from_utf8_lossy(&body));
    }
    let value: Value = if action == "list" || (action == "query" && !rust_output) {
        crate::cli_output::render(if simple { "simple" } else { action }, &body, &id, all)?
    } else {
        serde_json::from_slice(&body)?
    };
    if action == "create" && !legacy_create {
        println!(
            "Create changefeed successfully!\nID: {}\nInfo: {}",
            value["id"].as_str().context("missing created feed ID")?,
            serde_json::to_string(&value)?
        );
    } else {
        println!("{}", serde_json::to_string_pretty(&value)?);
    }
    Ok(())
}

impl Manifest {
    fn validate_sorter_mode(&self, txn: bool) -> Result<()> {
        for feed in self.feeds.values().filter(|entry| entry.mq().is_none()) {
            // Legacy ordered feeds already have a complete-transaction baseline.
            let ordered =
                self.sorter_txn || feed.native.as_ref().is_some_and(|f| f.ordered_transactions);
            ensure!(
                ordered == txn,
                "changefeed {} requires a binary built {} the sorter-txn feature. Changing the SQL commit mode requires a new changefeed baseline",
                feed.id, if ordered { "with" } else { "without" }
            );
            ensure!(
                !txn || feed.redo.is_none(),
                "the sorter-txn build requires SQL delivery without redo"
            );
        }
        Ok(())
    }

    fn validate_binding(&self, binding: &Binding) -> Result<()> {
        ensure!(
            matches!(self.version, 1 | 2) && self.binding == *binding,
            "manifest belongs to different source/sink endpoints or source cluster"
        );
        self.validate_sorter_mode(crate::sorter::SORTER_TXN)
    }
    fn validate_gc_keyspaces(&self) -> Result<()> {
        for scope in self.gc_keyspaces.iter().chain(
            self.feeds
                .values()
                .filter_map(|entry| entry.keyspace.as_ref()),
        ) {
            scope.validate()?;
        }
        Ok(())
    }
    fn remember_gc_keyspaces(&mut self, previous: &Self) -> Result<()> {
        for (id, entry) in &self.feeds {
            if let Some(old) = previous.feeds.get(id) {
                ensure!(
                    old.keyspace == entry.keyspace,
                    "persisted changefeed keyspace binding changed"
                );
            }
        }
        self.gc_keyspaces
            .extend(previous.gc_keyspaces.iter().cloned());
        self.gc_keyspaces.extend(
            previous
                .feeds
                .values()
                .chain(self.feeds.values())
                .filter_map(|entry| entry.keyspace.clone()),
        );
        self.validate_gc_keyspaces()
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn native_duplicate_changefeed_error_keeps_the_rfc_message() {
        let fixture: serde_json::Value =
            serde_json::from_str(include_str!("../../../tests/fixtures/unsafe-native.json"))
                .unwrap();
        let cases = fixture["duplicates"].as_array().unwrap();
        assert_eq!(cases.len(), 3);
        for case in cases {
            assert_eq!(
                PreflightError::already_exists(case["id"].as_str().unwrap())
                    .0
                    .unwrap(),
                case["value"]
            );
        }
    }

    #[tokio::test]
    async fn blocked_native_update_keeps_coordinator_available_and_reserves_the_feed() {
        let (mut manager, _) = manager();
        let directory = manager.directory.clone();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let downstream = format!("mysql://root@{}", listener.local_addr().unwrap());
        let mut entry: Entry = serde_json::from_value(json!({
            "id":"feed", "table":"test.t", "snapshot":false, "start_ts":10,
            "batch_size":8, "state":"stopped"
        }))
        .unwrap();
        entry.native = Some(crate::native_create::Feed {
            ordered_transactions: false,
            sink_uri: manager.base.downstream.clone(),
            downstream: None,
            replica: crate::config_binding::replica_defaults(),
            created_at: String::new(),
            gid: crate::native_create::Gid::new(),
            epoch: None,
            creator_version: None,
        });
        let original = entry.native.as_ref().unwrap().sink_uri.clone();
        manager.manifest.feeds.insert("feed".into(), entry);
        let state = Arc::new(Mutex::new(manager));
        let request = tokio::spawn(update(
            State(state.clone()),
            Path("feed".into()),
            Query(ApiQuery::default()),
            Bytes::from(serde_json::to_vec(&json!({"sink_uri":downstream})).unwrap()),
        ));
        let (socket, _) = tokio::time::timeout(Duration::from_secs(2), listener.accept())
            .await
            .unwrap()
            .unwrap();
        let snapshot = tokio::time::timeout(Duration::from_secs(2), status(State(state.clone())))
            .await
            .expect("update held the coordinator lock during the SQL handshake");
        assert_eq!(snapshot.0["is_owner"], true);
        let error = pause(
            State(state.clone()),
            Path("feed".into()),
            Query(ApiQuery::default()),
        )
        .await
        .unwrap_err();
        assert_eq!(error.0, StatusCode::CONFLICT);
        assert!(!request.is_finished());
        drop(socket);
        assert!(tokio::time::timeout(Duration::from_secs(2), request)
            .await
            .unwrap()
            .unwrap()
            .is_err());
        let mut manager = state.lock().await;
        assert_eq!(
            manager.manifest.feeds["feed"]
                .native
                .as_ref()
                .unwrap()
                .sink_uri,
            original
        );
        assert!(manager.reserve_lifecycle("feed").is_ok());
        fs::remove_dir_all(directory).unwrap();
    }

    #[tokio::test]
    async fn blocked_native_resume_keeps_coordinator_available_and_reserves_the_feed() {
        let (mut manager, _) = manager();
        let directory = manager.directory.clone();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let downstream = format!("mysql://root@{}", listener.local_addr().unwrap());
        let mut entry: Entry = serde_json::from_value(json!({
            "id":"feed", "table":"test.t", "snapshot":false, "start_ts":10,
            "batch_size":8, "state":"stopped"
        }))
        .unwrap();
        entry.native = Some(crate::native_create::Feed {
            ordered_transactions: false,
            sink_uri: downstream.clone(),
            downstream: Some(downstream),
            replica: crate::config_binding::replica_defaults(),
            created_at: String::new(),
            gid: crate::native_create::Gid::new(),
            epoch: None,
            creator_version: None,
        });
        manager.manifest.feeds.insert("feed".into(), entry);
        let state = Arc::new(Mutex::new(manager));
        let request = tokio::spawn(resume_native(
            State(state.clone()),
            Path("feed".into()),
            Query(ApiQuery::default()),
            Bytes::new(),
        ));
        let (socket, _) = tokio::time::timeout(Duration::from_secs(2), listener.accept())
            .await
            .unwrap()
            .unwrap();
        let snapshot = tokio::time::timeout(Duration::from_secs(2), status(State(state.clone())))
            .await
            .expect("resume held the coordinator lock during the SQL handshake");
        assert!(snapshot.0["is_owner"].as_bool().unwrap());
        let error = pause(
            State(state.clone()),
            Path("feed".into()),
            Query(ApiQuery::default()),
        )
        .await
        .unwrap_err();
        assert_eq!(error.0, StatusCode::CONFLICT);
        assert!(!request.is_finished());
        drop(socket);
        assert!(tokio::time::timeout(Duration::from_secs(2), request)
            .await
            .unwrap()
            .unwrap()
            .is_err());
        let manager = state.lock().await;
        assert!(!manager.lifecycle_reserved("feed"));
        assert_eq!(manager.manifest.feeds["feed"].state, "stopped");
        fs::remove_dir_all(directory).unwrap();
    }
    #[test]
    fn cli_persistent_flags_before_changefeed_action_keep_their_values() {
        for input in [
            vec!["--changefeed-id", "feed", "--keyspace", "default"],
            vec!["-c", "feed", "-k", "default"],
            vec!["-cfeed", "-kdefault"],
            vec!["-c=feed", "-k=default"],
        ] {
            let mut args = vec!["cli", "--user", "alice", "changefeed"];
            args.extend(input.clone());
            args.extend(["pause", "--server", "http://127.0.0.1:8300"]);
            let args = args.into_iter().map(str::to_owned).collect::<Vec<_>>();
            let result = management_cli_args(&args).unwrap();
            let expected = ["cli", "changefeed", "pause", "--user", "alice"]
                .into_iter()
                .chain(input)
                .chain(["--server", "http://127.0.0.1:8300"])
                .map(str::to_owned)
                .collect::<Vec<_>>();
            assert_eq!(result, expected);
        }
        let invalid = ["cli", "capture", "--changefeed-id", "feed", "list"]
            .into_iter()
            .map(str::to_owned)
            .collect::<Vec<_>>();
        assert!(management_cli_args(&invalid).is_err());
    }

    #[test]
    fn startup_sql_io_failures_retry_without_hiding_configuration_or_protocol_errors() {
        for kind in [
            std::io::ErrorKind::TimedOut,
            std::io::ErrorKind::ConnectionReset,
            std::io::ErrorKind::ConnectionRefused,
            std::io::ErrorKind::UnexpectedEof,
            std::io::ErrorKind::BrokenPipe,
        ] {
            assert!(super::startup_retryable(
                &sqlx::Error::Io(kind.into()).into()
            ));
        }
        assert!(!super::startup_retryable(
            &sqlx::Error::Protocol("invalid packet".into()).into()
        ));
        assert!(!super::startup_retryable(&sqlx::Error::RowNotFound.into()));
        assert!(!super::startup_retryable(
            &sqlx::Error::Configuration("invalid DSN".into()).into()
        ));
        assert!(!super::startup_retryable(
            &sqlx::Error::Io(std::io::Error::other(sqlx::mysql::ExecutionTimeout)).into()
        ));
        assert!(!super::startup_retryable(&anyhow::anyhow!(
            "source cluster changed"
        )));
    }

    #[tokio::test]
    async fn startup_source_http_and_grpc_transport_errors_retry_but_http_status_and_invalid_rpc_do_not(
    ) {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut request = [0; 4];
            socket.read_exact(&mut request).await.unwrap();
            socket
                .write_all(
                    b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                )
                .await
                .unwrap();
        });
        let client = reqwest::Client::builder()
            .no_proxy()
            .timeout(Duration::from_secs(2))
            .build()
            .unwrap();
        let status = client
            .get(&url)
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap_err();
        server.await.unwrap();
        assert!(!super::startup_retryable(&status.into()));
        let connection = client.get(&url).send().await.unwrap_err();
        assert!(connection.is_connect());
        assert!(super::startup_retryable(
            &anyhow::Error::from(connection).context("source catalog request")
        ));
        for code in [tonic::Code::Unavailable, tonic::Code::DeadlineExceeded] {
            assert!(super::startup_retryable(
                &tonic::Status::new(code, "source temporarily unavailable").into()
            ));
        }
        assert!(!super::startup_retryable(
            &tonic::Status::invalid_argument("invalid source request").into()
        ));
    }
    use super::*;

    #[tokio::test]
    async fn oversized_manifest_does_not_fence_existing_workers() {
        let (mut manager, failed) = manager();
        manager.persist(manager.manifest.clone()).await.unwrap();
        let original = fs::read(manager.directory.join("changefeeds.json")).unwrap();
        let channel = tonic::transport::Endpoint::from_static("http://127.0.0.1:1").connect_lazy();
        manager.shared = Some(crate::presence::ManifestStore::pending_test_store(channel));
        let (stop, stopped) = watch::channel(false);
        manager.workers.insert(
            "existing".into(),
            Running {
                stop,
                task: tokio::spawn(std::future::pending()),
                ready: watch::channel(true).1,
                operation: None,
            },
        );
        let mut next = manager.manifest.clone();
        next.binding.downstream = "x".repeat(1 << 20);
        let error = manager.persist(next).await.unwrap_err();
        assert_eq!(ApiError::from(error).0, StatusCode::PAYLOAD_TOO_LARGE);
        assert!(!manager.closing && !*failed.borrow() && !*stopped.borrow());
        assert!(manager.workers["existing"].acknowledged());
        assert_eq!(
            fs::read(manager.directory.join("changefeeds.json")).unwrap(),
            original
        );
        manager.workers.remove("existing").unwrap().task.abort();
        fs::remove_dir_all(manager.directory).unwrap();
    }

    #[tokio::test]
    async fn feed_lists_keep_the_coordinator_available_during_downstream_failure() {
        let (mut manager, _) = manager();
        let directory = manager.directory.clone();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        manager.base.downstream = format!("mysql://root@{}", listener.local_addr().unwrap());
        let legacy: Entry = serde_json::from_value(json!({
            "id":"legacy", "table":"test.t", "snapshot":false, "start_ts":10, "batch_size":8, "state":"normal"
        })).unwrap();
        let mut native = legacy.clone();
        native.id = "native".into();
        native.native = Some(crate::native_create::Feed {
            ordered_transactions: false,
            sink_uri: manager.base.downstream.clone(),
            downstream: Some(manager.base.downstream.clone()),
            replica: crate::config_binding::replica_defaults(),
            created_at: String::new(),
            gid: crate::native_create::Gid::new(),
            epoch: None,
            creator_version: None,
        });
        manager.manifest.feeds.insert(legacy.id.clone(), legacy);
        manager.manifest.feeds.insert(native.id.clone(), native);
        let state = Arc::new(Mutex::new(manager));

        // A native list uses coordinator checkpoints even though the SQL
        // endpoint would stall before sending its first packet.
        let summary = tokio::time::timeout(
            Duration::from_secs(1),
            list_native(State(state.clone()), Query(ApiQuery::default()), None),
        )
        .await
        .unwrap()
        .unwrap()
        .0;
        assert_eq!(summary["total"], 2);
        assert_eq!(summary["items"][1]["checkpoint_tso"], 10);

        let request = tokio::spawn(list(State(state.clone()), Query(ApiQuery::default())));
        let (socket, _) = tokio::time::timeout(Duration::from_secs(1), listener.accept())
            .await
            .unwrap()
            .unwrap();
        let guard = tokio::time::timeout(Duration::from_secs(1), state.lock())
            .await
            .unwrap();
        assert!(!request.is_finished());
        drop(guard);
        drop(socket);
        let detail = request.await.unwrap().unwrap().0;
        assert_eq!(detail["total"], 2);
        assert_eq!(detail["items"][0]["id"], "legacy");
        assert!(detail["items"][0]["query_error"].is_string());
        assert_eq!(detail["items"][1]["checkpoint_tso"], 10);
        drop(state);
        fs::remove_dir_all(directory).unwrap();
    }

    #[tokio::test]
    async fn native_missing_delete_is_idempotent_and_retains_other_admission_checks() {
        let (manager, _failure) = manager();
        let directory = manager.directory.clone();
        let state = Arc::new(Mutex::new(manager));
        let response = remove(
            State(state.clone()),
            Path("missing-feed".into()),
            Query(ApiQuery::default()),
            "/api/v2/changefeeds/missing-feed".parse().unwrap(),
        )
        .await;
        assert_eq!(response.ok().unwrap().0, json!({}));
        let error = remove(
            State(state.clone()),
            Path("missing-feed".into()),
            Query(ApiQuery::default()),
            "/api/rust/changefeeds/missing-feed".parse().unwrap(),
        )
        .await
        .err()
        .unwrap();
        assert_eq!(error.0, StatusCode::NOT_FOUND);
        let invalid = remove(
            State(state.clone()),
            Path("bad/id".into()),
            Query(ApiQuery::default()),
            "/api/v2/changefeeds/bad/id".parse().unwrap(),
        )
        .await
        .err()
        .unwrap();
        assert_eq!(invalid.0, StatusCode::BAD_REQUEST);
        state.lock().await.closing = true;
        let stopped = remove(
            State(state.clone()),
            Path("missing-feed".into()),
            Query(ApiQuery::default()),
            "/api/v2/changefeeds/missing-feed".parse().unwrap(),
        )
        .await
        .err()
        .unwrap();
        assert_eq!(stopped.0, StatusCode::SERVICE_UNAVAILABLE);
        drop(state);
        fs::remove_dir_all(directory).unwrap();
    }

    #[tokio::test]
    async fn controller_shutdown_joins_all_background_tasks() {
        let (manager, _failed) = manager();
        let directory = manager.directory.clone();
        let (alive, liveness) = watch::channel(true);
        let controller = Controller {
            state: Arc::new(Mutex::new(manager)),
            router: Router::new(),
            maintenance: tokio::spawn(std::future::pending()),
            progress: tokio::spawn(std::future::pending()),
            gc: tokio::spawn(std::future::pending()),
            alive,
        };
        let tasks = [
            controller.maintenance.abort_handle(),
            controller.progress.abort_handle(),
            controller.gc.abort_handle(),
        ];
        controller.shutdown().await;
        assert!(!*liveness.borrow());
        assert!(tasks.iter().all(|task| task.is_finished()));
        fs::remove_dir_all(directory).unwrap();
    }

    pub(super) fn manager() -> (Manager, watch::Receiver<bool>) {
        let directory = std::env::temp_dir().join(format!(
            "ticdc-rs-control-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        fs::create_dir_all(&directory).unwrap();
        let lock = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(directory.join("controller.lock"))
            .unwrap();
        lock.try_lock().unwrap();
        let (fatal, rx) = watch::channel(false);
        let base = Config {
            kafka_capture_addr: String::new(),
            kafka_identity: None,
            authority: None,
            gc_revision: None,
            gc_ttl: crate::source::gc_compat::TTL,
            pd_binding: Default::default(),
            keyspace: None,
            tls: Default::default(),
            upstream: "mysql://root@source:4000".into(),
            downstream: "mysql://root@sink:4001".into(),
            pd: "http://pd:2379".into(),
            status: "http://source:10080".into(),
            table: "test.items".into(),
            snapshot: true,
            checkpoint_override: false,
            start_ts: None,
            target_ts: 0,
            error_stuck_duration: crate::retry::DEFAULT_LIMIT,
            force_replicate: false,
            txn_order_tables: None,
            event_filter: Default::default(),
            table_route: Default::default(),
            syncpoint: None,
            ordered_transactions: false,
            sql_progress: None,
            span_sinks: false,
            balance_move_batch_size: 1024,
            coordinator_check_balance_interval: Duration::from_secs(15),
            coordinator_max_task_concurrency: 10,
            region_split: None,
            redo_table_scheduling: false,
            redo_flush_interval: None,
            redo_collector_batch_count: None,
            isolation: None,
            allow_missing_targets: false,
            output_raw_change_event: false,
            bdr_mode: false,
            collector_batch: None,
            integrity: crate::integrity::Spec::default(),
            mq: None,
            sorter: crate::sorter::Spec::default(),
            batch_size: 8,
            sorter_dir: None,
            encryption: None,
            payload_cache: None,
            node_store: None,
            local_readers: Default::default(),
        };
        let binding = Binding {
            kernel: crate::kernel::Kind::Classic,
            upstream: base.upstream.clone(),
            downstream: base.downstream.clone(),
            pd: base.pd.clone(),
            status: base.status.clone(),
            cluster_id: 1,
            cdc_cluster_id: "default".into(),
        };
        (
            Manager {
                coordinator_operations: coordinator_schedule::Operations::new(
                    base.coordinator_max_task_concurrency,
                )
                .unwrap(),
                next_basic_schedule: std::time::Instant::now(),
                next_drain_schedule: std::time::Instant::now(),
                capture_drain: None,
                drain_session: None,
                operation_cursor: None,
                coordinator_balance: coordinator_schedule::Schedule::new(
                    base.coordinator_check_balance_interval,
                ),
                base,
                address: "127.0.0.1:8300".into(),
                manifest: Manifest {
                    sorter_txn: false,
                    gc_keyspaces: BTreeSet::new(),
                    scoped_identity_version: None,
                    version: 1,
                    controller_id: "controller-test".into(),
                    binding,
                    feeds: BTreeMap::new(),
                },
                shared: None,
                resume_staging: false,
                native_records: BTreeMap::new(),
                gc_updates: watch::channel(None).0,
                directory,
                _lock: lock,
                workers: BTreeMap::new(),
                lifecycle: BTreeMap::new(),
                lifecycle_reservations: BTreeMap::new(),
                recovery: recovery::Recovery::default(),
                placements: BTreeMap::new(),
                stats: BTreeMap::new(),
                delivery: BTreeMap::new(),
                published: BTreeMap::new(),
                progress_retry: BTreeMap::new(),
                finishing: BTreeSet::new(),
                bootstraps: BTreeMap::new(),
                closing: false,
                fatal,
            },
            rx,
        )
    }
    #[tokio::test]
    #[ignore = "requires BLACKHOLE_TEST_PD pointing to an owned test PD/etcd"]
    async fn versioned_catalog_recovers_staged_resume_after_coordinator_change() -> Result<()> {
        use crate::presence::Presence;
        use rand::{RngCore, SeedableRng};
        let endpoint = std::env::var("BLACKHOLE_TEST_PD")?;
        let cluster = format!("resume-{}", uuid::Uuid::new_v4());
        let (mut manager, _rx) = manager();
        let directory = manager.directory.clone();
        let (failed, _old) = watch::channel(false);
        let mut owner = Presence::register(&endpoint, &cluster, "127.0.0.1:1", failed).await?;
        assert!(owner.try_lead().await?);
        manager.shared = Some(owner.manifest(&cluster, 1));
        manager.manifest.binding.cdc_cluster_id = cluster.clone();
        let mut next = manager.manifest.clone();
        for id in ["feed", "other"] {
            next.feeds.insert(
                id.into(),
                serde_json::from_value(json!({
                    "id":id,"table":"test.items","snapshot":false,"start_ts":5,
                    "batch_size":8,"state":"stopped","error":null
                }))?,
            );
        }
        manager.persist(next).await?;
        let old_store = manager.shared.clone().unwrap();
        let abandoned = old_store.stage_resume(b"interrupted").await?;
        let mut noise = vec![0; 1200 * 1024];
        rand::rngs::StdRng::seed_from_u64(52).fill_bytes(&mut noise);
        let schema = json!({"comment":hex::encode(noise)});
        let inline = json!({"token":"first","ts":7,"schema":schema});
        assert!(serde_json::from_value::<crate::resume::Plan>(inline).is_err());
        let encoded = crate::catalog::native::encode_snapshot(&("first", 7, &schema))?;
        assert!(encoded.len() > crate::presence::MANIFEST_BYTES);
        let published = old_store.stage_resume(&encoded).await?;
        let plan = crate::resume::Plan {
            token: "first".into(),
            ts: 7,
            schema_ref: published.clone(),
        };
        let mut next = manager.manifest.clone();
        next.feeds.get_mut("feed").unwrap().resume = Some(plan);
        assert!(serde_json::to_vec_pretty(&next)?.len() < 8192);
        manager.persist(next).await?;
        let manifest_prefix = format!("/tidb/ticdc-rs/{cluster}/manifest/");
        let (keys, _) = manager
            .shared
            .as_ref()
            .unwrap()
            .native_key_page(manifest_prefix.as_bytes(), None)
            .await?;
        assert_eq!(keys.len(), 1, "staging leaked into manifest discovery");
        assert!(old_store.stage_resume(b"stale").await.is_err());
        assert!(old_store.resume_snapshot(&abandoned).await.is_err());
        owner.close().await;
        let (failed, _new) = watch::channel(false);
        let mut successor = Presence::register(&endpoint, &cluster, "127.0.0.1:2", failed).await?;
        assert!(successor.try_lead().await?);
        let mut store = successor.manifest(&cluster, 1);
        manager.manifest = serde_json::from_slice(&store.load().await?.unwrap())?;
        manager.shared = Some(store.clone());
        manager.resume_staging = true;
        let reset = manager.resume_target("feed")?;
        let interrupted = store.stage_resume(b"never published").await?;
        manager.persist(manager.manifest.clone()).await?;
        assert!(store.resume_snapshot(&interrupted).await.is_err());
        let loaded: Value = reset.plan.load_schema(&reset.shared).await?;
        assert_eq!(loaded, schema);
        let mut wrong = reset.plan.clone();
        wrong.ts += 1;
        assert!(wrong.load_schema::<Value>(&store).await.is_err());
        // Replacing a plan must keep the previous one available until CAS.
        let encoded_replacement =
            crate::catalog::native::encode_snapshot(&("replacement", 9, json!({"id":42})))?;
        let data = manager
            .shared
            .as_ref()
            .unwrap()
            .stage_resume(&encoded_replacement)
            .await?;
        let replacement = crate::resume::Plan {
            token: "replacement".into(),
            ts: 9,
            schema_ref: data.clone(),
        };
        let mut next = manager.manifest.clone();
        next.feeds.get_mut("feed").unwrap().resume = Some(replacement.clone());
        assert_eq!(store.resume_snapshot(&published).await?, encoded);
        manager.persist(next).await?;
        assert!(store.resume_snapshot(&published).await.is_err());
        assert_eq!(
            replacement.load_schema::<Value>(&store).await?,
            json!({"id":42})
        );
        manager.complete_resume("feed", &replacement, false).await?;
        assert!(store.resume_snapshot(&data).await.is_err());
        assert!(manager.manifest.feeds["feed"].resume.is_none());
        assert_eq!(manager.manifest.feeds["feed"].checkpoint_override, Some(9));
        assert!(manager.manifest.feeds.contains_key("other"));
        successor.close().await;
        drop(manager);
        fs::remove_dir_all(directory)?;
        Ok(())
    }

    #[tokio::test]
    #[ignore = "requires BLACKHOLE_TEST_PD pointing to an owned test PD/etcd"]
    async fn shared_sink_admission_releases_manager_and_rechecks_create_name() {
        let endpoint = std::env::var("BLACKHOLE_TEST_PD").unwrap();
        let cluster = format!("sink-admission-{}", uuid::Uuid::new_v4());
        let (mut manager, _failed) = manager();
        let mut presence = crate::presence::Presence::register(
            &endpoint,
            &cluster,
            &manager.address,
            manager.fatal.clone(),
        )
        .await
        .unwrap();
        assert!(presence.try_lead().await.unwrap());
        manager.base.authority = Some(presence.authority().unwrap());
        let directory = manager.directory.clone();
        let uri = format!("file://{}", directory.join("sink").display());
        let replica = json!({"filter":{"rules":["test.*"]}});
        let peer: Entry = serde_json::from_value(json!({
            "id":"peer", "table":"", "filter":crate::native_create::filter(&replica).unwrap(),
            "snapshot":false, "start_ts":10, "target_ts":0, "batch_size":8,
            "state":"normal", "storage":crate::storage::Spec::native(&uri, &replica).unwrap()
        }))
        .unwrap();
        manager.manifest.feeds.insert("peer".into(), peer.clone());
        let state = Mutex::new(manager);
        let mut pd = Pd::connect(&endpoint).await.unwrap();
        let request = json!({"sink_uri":uri,"start_ts":10});
        let gid = crate::native_create::Gid::new();
        let (waiting, ()) = tokio::join!(
            reserve_sink_admission(
                &state,
                state.lock().await,
                &mut pd,
                CreateAdmission {
                    id: "contender",
                    name: "contender",
                    namespace: "default",
                    gid: &gid,
                    request: &request,
                    replica: &replica,
                },
                10,
            ),
            async {
                let mut manager = tokio::time::timeout(Duration::from_secs(2), state.lock())
                    .await
                    .expect("a pending sink group must leave the manager available");
                let mut winner = peer;
                winner.id = "contender".into();
                manager.manifest.feeds.insert("contender".into(), winner);
            },
        );
        let error = waiting.err().expect("duplicate changefeed admitted");
        assert_eq!(
            error.0.unwrap()["error_code"],
            "CDC:ErrChangeFeedAlreadyExists"
        );
        presence.close().await;
        drop(state);
        fs::remove_dir_all(directory).unwrap();
    }

    #[tokio::test]
    async fn disconnected_pause_keeps_the_exact_inflight_worker_joinable() {
        let (mut manager, _) = manager();
        let (stop, _rx) = watch::channel(false);
        let done = Arc::new(tokio::sync::Notify::new());
        let operation = done.clone();
        manager.workers.insert(
            "test".into(),
            Running {
                stop,
                ready: watch::channel(true).1,
                operation: None,
                task: tokio::spawn(async move {
                    operation.notified().await;
                    Ok(())
                }),
            },
        );
        // Simulate the HTTP handler being dropped while DDL is still running.
        assert!(manager.workers["test"].acknowledged());
        assert!(
            tokio::time::timeout(Duration::from_millis(20), manager.stop("test"))
                .await
                .is_err()
        );
        assert!(manager.workers.contains_key("test"));
        assert!(*manager.workers["test"].stop.borrow());
        assert!(!manager.workers["test"].acknowledged());
        done.notify_one();
        manager.stop("test").await.unwrap();
        assert!(manager.workers.is_empty());
        fs::remove_dir_all(&manager.directory).unwrap();
    }
    #[tokio::test]
    async fn disconnected_mutations_keep_their_durable_state_when_workers_finish() {
        let (mut manager, _) = manager();
        for state in ["stopped", "removing"] {
            let (stop, _) = watch::channel(true);
            let task = tokio::spawn(async { Ok(()) });
            while !task.is_finished() {
                tokio::task::yield_now().await;
            }
            manager.manifest.feeds.insert(
                state.into(),
                Entry {
                    mq_rebind: None,
                    storage_scope_update: None,
                    broker_scope_update: None,
                    keyspace: None,
                    native: None,
                    checkpoint_override: None,
                    resume: None,
                    id: state.into(),
                    table: format!("test.{state}"),
                    filter: None,
                    redo: None,
                    generation: None,
                    draining: false,
                    snapshot: true,
                    start_ts: None,
                    target_ts: 0,
                    kafka: None,
                    pulsar: None,
                    storage: None,
                    sink_plugin: None,
                    force_replicate: false,
                    integrity: crate::integrity::Spec::default(),
                    sorter: crate::sorter::Spec::default(),
                    batch_size: 8,
                    state: state.into(),
                    error: None,
                    last_error: None,
                },
            );
            manager.workers.insert(
                state.into(),
                Running {
                    stop,
                    task,
                    ready: watch::channel(true).1,
                    operation: None,
                },
            );
        }
        manager.persist(manager.manifest.clone()).await.unwrap();
        manager.reap().await.unwrap();
        assert!(manager.workers.is_empty());
        for state in ["stopped", "removing"] {
            assert_eq!(manager.manifest.feeds[state].state, state);
        }
        let saved: Manifest =
            serde_json::from_slice(&fs::read(manager.directory.join("changefeeds.json")).unwrap())
                .unwrap();
        assert_eq!(saved.feeds["removing"].state, "removing");
        fs::remove_dir_all(&manager.directory).unwrap();
    }

    #[tokio::test]
    async fn finished_worker_persists_success_and_maintenance_does_not_relaunch_it() {
        let (mut manager, _) = manager();
        manager.manifest.feeds.insert(
            "bounded".into(),
            serde_json::from_value(json!({
                "id":"bounded", "table":"test.t", "snapshot":false, "start_ts":10,
                "target_ts":20, "batch_size":8, "state":"normal", "error":"old error"
            }))
            .unwrap(),
        );
        let (stop, _rx) = watch::channel(false);
        let task = tokio::spawn(async { Err(crate::worker::Finished.into()) });
        while !task.is_finished() {
            tokio::task::yield_now().await;
        }
        manager.workers.insert(
            "bounded".into(),
            Running {
                stop,
                task,
                ready: watch::channel(true).1,
                operation: None,
            },
        );
        manager.maintain().await.unwrap();
        let state = Arc::new(Mutex::new(manager));
        progress::round(&state).await.unwrap();
        let mut manager = state.lock().await;
        assert!(manager.workers.is_empty());
        let saved: Manifest =
            serde_json::from_slice(&fs::read(manager.directory.join("changefeeds.json")).unwrap())
                .unwrap();
        assert_eq!(saved.feeds["bounded"].state, "finished");
        assert_eq!(saved.feeds["bounded"].target_ts, 20);
        assert!(saved.feeds["bounded"].error.is_none());
        assert!(saved.feeds["bounded"].last_error.is_none());
        manager.maintain().await.unwrap();
        assert!(manager.workers.is_empty());
        fs::remove_dir_all(&manager.directory).unwrap();
    }
    #[tokio::test]
    async fn cancelling_an_inflight_manifest_rpc_fences_the_controller() {
        let (mut manager, failed) = manager();
        manager.persist(manager.manifest.clone()).await.unwrap();
        let original = fs::read(manager.directory.join("changefeeds.json")).unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let (accepted, incoming) = tokio::sync::oneshot::channel();
        // Accept the real transport but never acknowledge its HTTP/2 request.
        let peer = tokio::spawn(async move {
            let (_socket, _) = listener.accept().await.unwrap();
            accepted.send(()).unwrap();
            std::future::pending::<()>().await;
        });
        let channel = tonic::transport::Endpoint::from_shared(format!("http://{address}"))
            .unwrap()
            .connect_lazy();
        manager.shared = Some(crate::presence::ManifestStore::pending_test_store(channel));
        let mut next = manager.manifest.clone();
        next.version = 2;
        {
            let operation = manager.persist(next);
            tokio::pin!(operation);
            tokio::select! {
                result = &mut operation => panic!("RPC unexpectedly returned: {result:?}"),
                result = incoming => result.unwrap(),
            }
            // Dropping the handler future must fence even before RPC timeout.
        }
        assert!(*failed.borrow());
        assert_eq!(manager.manifest.version, 1);
        assert_eq!(
            fs::read(manager.directory.join("changefeeds.json")).unwrap(),
            original
        );
        assert!(manager.persist(manager.manifest.clone()).await.is_err());
        peer.abort();
        let _ = peer.await;
        fs::remove_dir_all(manager.directory).unwrap();
    }
    #[tokio::test]
    async fn failed_manifest_write_stops_workers_and_never_publishes_new_state() {
        let (mut manager, failed) = manager();
        let (stop, rx) = watch::channel(false);
        manager.workers.insert(
            "test".into(),
            Running {
                stop,
                ready: watch::channel(true).1,
                operation: None,
                task: tokio::spawn(async { std::future::pending().await }),
            },
        );
        manager.persist(manager.manifest.clone()).await.unwrap();
        let original = fs::read(manager.directory.join("changefeeds.json")).unwrap();
        // A directory at the temporary file path forces a real write error.
        fs::create_dir(manager.directory.join("changefeeds.tmp")).unwrap();
        let mut next = manager.manifest.clone();
        next.version = 2;
        assert!(manager.persist(next).await.is_err());
        assert!(*failed.borrow() && *rx.borrow() && manager.closing);
        assert_eq!(manager.manifest.version, 1);
        assert_eq!(
            manager
                .gc_updates
                .borrow()
                .as_ref()
                .unwrap()
                .manifest
                .version,
            1
        );
        assert_eq!(
            fs::read(manager.directory.join("changefeeds.json")).unwrap(),
            original
        );
        for (_, worker) in manager.workers {
            worker.task.abort();
        }
        fs::remove_dir_all(manager.directory).unwrap();
    }
    #[tokio::test]
    async fn only_the_build_feature_selects_transaction_dispatch_and_guards_restarts() {
        let (mut manager, _) = manager();
        for (uri, sink) in [
            (
                "mysql://root@sink:4001/",
                json!({"transaction_atomicity":"ordered"}),
            ),
            (
                "tidb://root@sink:4001/?transaction-atomicity=ordered&worker-count=8",
                json!({}),
            ),
            (
                "kafka://broker/topic",
                json!({"transaction_atomicity":"ordered"}),
            ),
        ] {
            let request = json!({"sink_uri":uri, "replica_config":{"sink":sink}});
            assert!(
                crate::replica_validation::prepare(&request, |_| async { Ok(()) })
                    .await
                    .is_err()
            );
        }
        let entry: Entry = serde_json::from_value(json!({
            "id":"sql", "table":"", "snapshot":false, "batch_size":8,
            "state":"stopped", "error":null,
            "native":{"sink_uri":"mysql://root@sink:4001/", "downstream":null,
                "replica":{}, "created_at":"test", "gid":{"high":1,"low":1}}
        }))
        .unwrap();
        for txn in [false, true] {
            let config = maintainer::project_with_mode(manager.base.clone(), &entry, txn);
            assert_eq!(config.ordered_transactions, txn);
            assert_eq!(config.span_sinks, !txn);
            assert!(!crate::sql_parallel::enabled(&config));
        }
        let manifest = &mut manager.manifest;
        manifest.feeds.clear();
        manifest.validate_sorter_mode(true).unwrap();
        manifest.feeds.insert("sql".into(), entry);
        for txn in [false, true] {
            manifest.sorter_txn = txn;
            manifest.validate_sorter_mode(txn).unwrap();
            assert!(manifest.validate_sorter_mode(!txn).is_err());
        }
        manifest.sorter_txn = false;
        let legacy = manifest
            .feeds
            .get_mut("sql")
            .unwrap()
            .native
            .as_mut()
            .unwrap();
        legacy.ordered_transactions = true;
        legacy.replica["sink"] = json!({"transaction_atomicity":"ordered"});
        manifest.validate_sorter_mode(true).unwrap();
        assert!(manifest.validate_sorter_mode(false).is_err());
        fs::remove_dir_all(manager.directory).unwrap();
    }

    #[tokio::test]
    async fn validated_native_scheduler_reaches_storage_pulsar_and_existing_sink_execution() {
        let (manager, _) = manager();
        for uri in [
            "mysql://root@sink:4001/",
            "kafka://broker:9092/scheduler?protocol=open-protocol",
            "pulsar://broker:6650/scheduler?protocol=canal-json",
            "file:///tmp/native-storage-scheduler?protocol=canal-json&enable-tidb-extension=true",
        ] {
            for across in [false, true] {
                let prepared = crate::replica_validation::prepare(
                    &json!({"sink_uri":uri,"replica_config":{"scheduler":{
                        "enable_table_across_nodes":across,"region_threshold":2
                    }}}),
                    |_| async { Ok(()) },
                )
                .await
                .unwrap();
                let ordered = crate::sql_sink::is_sql(uri) && cfg!(feature = "sorter-txn");
                crate::native_create::assert_layout_admission(&prepared.replica, uri).await;
                if ordered && across {
                    continue;
                }
                let mut entry: Entry = serde_json::from_value(json!({
                    "id":"scheduler", "table":"", "snapshot":false, "batch_size":8,
                    "state":"stopped", "error":null,
                    "native":{"sink_uri":uri,"downstream":null,
                        "replica":prepared.replica,"created_at":"test",
                        "gid":{"high":1,"low":1}}
                }))
                .unwrap();
                let sql = crate::sql_sink::is_sql(uri);
                if !sql {
                    match crate::mq::Spec::native(uri, &entry.native.as_ref().unwrap().replica)
                        .unwrap()
                    {
                        crate::mq::Spec::Kafka(spec) => entry.kafka = Some(spec),
                        crate::mq::Spec::Pulsar(spec) => entry.pulsar = Some(spec),
                        crate::mq::Spec::Storage(spec) => entry.storage = Some(spec),
                        crate::mq::Spec::Plugin(spec) => entry.sink_plugin = Some(spec),
                        crate::mq::Spec::Blackhole(_) => unreachable!(),
                    }
                }
                let config = maintainer::project(manager.base.clone(), &entry);
                assert_eq!(config.region_split.is_some(), across, "{uri}");
                if let Some(split) = config.region_split {
                    assert_eq!(split.threshold, 2, "{uri}");
                    assert_eq!(split.per_span, 2, "{uri}");
                }
                assert_eq!(config.ordered_transactions, ordered, "{uri}");
                assert_eq!(config.span_sinks, sql && !ordered, "{uri}");
                assert_eq!(config.allow_missing_targets, sql && !across, "{uri}");
                assert_eq!(config.mq.is_some(), !sql, "{uri}");
                assert!(!config.redo_table_scheduling, "{uri}");
            }
        }
        fs::remove_dir_all(manager.directory).unwrap();
    }

    #[test]
    fn native_consistency_schedules_whole_tables_without_enabling_region_splitting() {
        let (manager, _) = manager();
        let defaults: Value =
            serde_json::from_str(include_str!("../../config/preflight_config_defaults.json"))
                .unwrap();
        let defaults = defaults["replica_config"].clone();
        let mut entry: Entry = serde_json::from_value(json!({
            "id":"test", "table":"", "snapshot":false, "batch_size":8,
            "state":"normal", "error":null,
            "redo":{"level":"eventual","storage":"file:///tmp/native-whole-redo-test"},
            "native":{"sink_uri":"mysql://root@sink:4001", "downstream":null,
                "replica":defaults,"created_at":"test","gid":{"high":1,"low":1}}
        }))
        .unwrap();
        for (key, value) in [
            ("region_threshold", 20),
            ("region_count_per_span", 100),
            ("write_key_threshold", 10 * 1024 * 1024),
        ] {
            entry.native.as_mut().unwrap().replica["scheduler"][key] = json!(value);
        }
        for (across, interval) in [(false, None), (true, Some(750))] {
            entry.native.as_mut().unwrap().replica["scheduler"]["enable_table_across_nodes"] =
                json!(across);
            entry.native.as_mut().unwrap().replica["scheduler"]["region_count_per_span"] =
                json!(if across { 20 } else { 100 });
            entry.native.as_mut().unwrap().replica["consistent"]["flush_interval"] =
                json!(interval);
            let config = maintainer::project_with_mode(manager.base.clone(), &entry, false);
            assert!(config.redo_table_scheduling);
            assert_eq!(
                config.redo_flush_interval,
                Some(Duration::from_millis(interval.unwrap_or(2000)))
            );
            assert!(!config.span_sinks);
            assert_eq!(config.region_split.is_some(), across);
            if let Some(split) = &config.region_split {
                assert_eq!(split.threshold, 20);
                assert_eq!(split.write_threshold, 10 * 1024 * 1024);
            }
        }
        entry.redo = None;
        for across in [false, true] {
            entry.native.as_mut().unwrap().replica["scheduler"]["enable_table_across_nodes"] =
                json!(across);
            entry.native.as_mut().unwrap().replica["scheduler"]["region_count_per_span"] =
                json!(if across { 20 } else { 100 });
            let ordinary = maintainer::project_with_mode(manager.base.clone(), &entry, false);
            assert!(!ordinary.redo_table_scheduling);
            assert_eq!(ordinary.redo_flush_interval, None);
            assert!(ordinary.span_sinks);
            assert_eq!(ordinary.region_split.is_some(), across);
            if let Some(split) = &ordinary.region_split {
                assert_eq!(split.threshold, 20);
                assert_eq!(split.write_threshold, 10 * 1024 * 1024);
            }
            assert_eq!(ordinary.allow_missing_targets, !across);
        }
        entry.native = None;
        entry.redo = Some(crate::redo::managed::Consistent {
            level: "eventual".into(),
            storage: "file:///tmp/legacy-whole-redo-test".into(),
            disk_quota_bytes: 1 << 30,
            compression: Default::default(),
            flush_concurrency: 1,
            retention_seconds: None,
        });
        let legacy = maintainer::project_with_mode(manager.base.clone(), &entry, false);
        assert!(!legacy.redo_table_scheduling && legacy.region_split.is_none());
        assert_eq!(legacy.redo_flush_interval, None);
        fs::remove_dir_all(manager.directory).unwrap();
    }
    #[test]
    fn mutation_requests_accept_start_ts_and_reject_unknown_fields_and_checkpoint_overrides() {
        assert!(serde_json::from_value::<Create>(
            json!({"changefeed_id":"a","table":"test.a","start_ts":1})
        )
        .is_ok());
        assert!(serde_json::from_value::<Resume>(json!({"overwrite_checkpoint_ts":1})).is_err());
        assert!(serde_json::from_value::<Create>(
            json!({"changefeed_id":"a","table":"test.a","snapshot":2})
        )
        .is_err());
        for id in ["", "../../path", "a/b", "a:b", "中文"] {
            assert!(validate_id(id).is_err());
        }
        assert!(validate_id("feed_A-1").is_ok());
        assert_eq!(
            endpoint("mysql://user:secret@127.0.0.1:4001/db").unwrap(),
            "mysql://user@127.0.0.1:4001/db"
        );
    }
    #[test]
    fn default_client_id_native_projection_keeps_the_logical_feed_and_current_capture_separate() {
        let (mut manager, _) = manager();
        let defaults: Value =
            serde_json::from_str(include_str!("../../config/preflight_config_defaults.json"))
                .unwrap();
        let spec = crate::kafka::Spec::parse("kafka://localhost/events", vec![]).unwrap();
        let mut entry:Entry=serde_json::from_value(json!({
            "id":"orders-1","table":"","snapshot":false,"start_ts":10,"batch_size":8,"state":"normal","error":null,
            "kafka":spec,"native":{"sink_uri":"kafka://localhost/events","downstream":null,"replica":defaults["replica_config"],"created_at":"test","gid":{"high":1,"low":1}}
        })).unwrap();
        let saved = serde_json::to_value(&entry).unwrap();
        for address in ["capture-a:8300", "capture-b:8301"] {
            manager.base.kafka_capture_addr = address.into();
            let config = maintainer::project(manager.base.clone(), &entry);
            let identity = config
                .kafka_identity
                .as_ref()
                .expect("native Kafka feed identity projected");
            assert_eq!(identity.name, "orders-1");
            assert_eq!(identity.keyspace, "default");
            let runtime = config
                .mq
                .as_ref()
                .unwrap()
                .for_capture(&config.kafka_capture_addr, config.kafka_identity.as_ref())
                .unwrap();
            let crate::mq::Spec::Kafka(runtime) = runtime else {
                panic!("Kafka")
            };
            assert_eq!(
                runtime.client_id(),
                format!(
                    "TiCDC_producer_{}_default_orders-1",
                    address.replace(':', "_")
                ),
                "native generated identity"
            );
            assert_eq!(
                serde_json::to_value(config.mq.as_ref().unwrap()).unwrap(),
                saved["kafka"]
            );
        }
        assert_eq!(serde_json::to_value(&entry).unwrap(), saved);
        entry.native = None;
        let legacy = maintainer::project(manager.base.clone(), &entry);
        assert!(legacy.kafka_identity.is_none());
        fs::remove_dir_all(manager.directory).unwrap();
    }

    #[tokio::test]
    async fn debug_failpoint_api_matches_the_http_and_runtime_contract() {
        let fixture: Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/failpoint-api-native.json"
        ))
        .unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let (stop, stopped) = tokio::sync::oneshot::channel();
        let server = tokio::spawn(async move {
            axum::serve(listener, failpoint_router())
                .with_graceful_shutdown(async {
                    let _ = stopped.await;
                })
                .await
                .unwrap();
        });
        let client = reqwest::Client::new();
        let steps = fixture["steps"].as_array().unwrap();
        assert_eq!(steps.len(), 51);
        for step in steps {
            let method = step["method"].as_str().unwrap();
            if method == "EVAL" {
                let value = crate::failpoints::value(step["name"].as_str().unwrap()).await;
                if cfg!(feature = "failpoints") {
                    let active = step["active"].as_bool().unwrap_or(false);
                    assert_eq!(value.is_some(), active, "{step}");
                    if let Some(value) = value {
                        assert_eq!(value, step["value"], "{step}");
                    }
                } else {
                    assert!(value.is_none());
                }
                continue;
            }
            let response = client
                .request(
                    reqwest::Method::from_bytes(method.as_bytes()).unwrap(),
                    format!("http://{address}{}", step["path"].as_str().unwrap()),
                )
                .header("Content-Type", "application/json")
                .body(step["body"].as_str().unwrap_or_default().to_owned())
                .send()
                .await
                .unwrap();
            assert_eq!(
                response.status().as_u16() as u64,
                step["status"].as_u64().unwrap(),
                "{step}"
            );
            let actual: Value = response.json().await.unwrap();
            if step["status"].as_u64().unwrap() < 400 {
                assert_eq!(actual, step["response"], "{step}");
            } else {
                // TiCDC's JSON/parser diagnostics differ from serde's. Preserve the
                // HTTP/RFC classification and provide an error instead of panicking.
                assert!(!actual["error_msg"].as_str().unwrap().is_empty());
                if let Some(code) = step["response"]["error_code"].as_str() {
                    assert_eq!(actual["error_code"], code, "{step}");
                }
            }
        }
        stop.send(()).unwrap();
        server.await.unwrap();
    }

    #[tokio::test]
    async fn native_kafka_timeout_errors_keep_the_rfc_and_http_classification() {
        let mut options = crate::kafka::timeouts::Spec::default();
        let uri = crate::compat::uri::Uri::parse("kafka://host/topic?dial-timeout=0s").unwrap();
        let error = anyhow::Error::new(options.apply(&uri, None).unwrap_err());
        let response = PreflightError::new(native_sink_error_code(&error), error).into_response();
        assert_eq!(response.status(), StatusCode::INTERNAL_SERVER_ERROR);
        let bytes = axum::body::to_bytes(response.into_body(), 4096)
            .await
            .unwrap();
        let body: Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(body["error_code"], "CDC:ErrKafkaInvalidConfig");
        assert_eq!(
            body["error_msg"],
            "[CDC:ErrKafkaInvalidConfig]dial-timeout must be greater than zero"
        );
        let error = anyhow::Error::new(options.apply(&uri, None).unwrap_err());
        let response = native_runtime_guard_error(error).into_response();
        assert_eq!(response.status(), StatusCode::INTERNAL_SERVER_ERROR);
        let bytes = axum::body::to_bytes(response.into_body(), 4096)
            .await
            .unwrap();
        let body: Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(body["error_code"], "CDC:ErrKafkaInvalidConfig");
    }

    #[tokio::test]
    async fn native_kafka_retry_errors_keep_the_rfc_and_http_classification() {
        let fixture: Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/kafka-producer-retry-native.json"
        ))
        .unwrap();
        let mut compared = 0;
        for row in fixture["rows"].as_array().unwrap().iter().filter(|row| {
            row["kind"] == "uri"
                && row["error_nil"] == false
                && row["query"] != "kafka-client-id=bad%2Fid"
        }) {
            let uri = crate::compat::uri::Uri::parse(&format!(
                "kafka://host/topic?{}",
                row["query"].as_str().unwrap()
            ))
            .unwrap();
            for update in [false, true] {
                let error = anyhow::Error::new(crate::kafka::retry::configured(&uri).unwrap_err());
                let response = if update {
                    native_runtime_guard_error(error).into_response()
                } else {
                    PreflightError::new(native_sink_error_code(&error), error).into_response()
                };
                assert_eq!(
                    response.status(),
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "{row}"
                );
                let bytes = axum::body::to_bytes(response.into_body(), 4096)
                    .await
                    .unwrap();
                let body: Value = serde_json::from_slice(&bytes).unwrap();
                assert_eq!(body["error_code"], row["error_code"], "{row}");
                assert_eq!(body["error_msg"], row["error"], "{row}");
            }
            compared += 1;
        }
        assert_eq!(compared, 16);
        let response =
            native_runtime_guard_error(anyhow::anyhow!("unsupported setting")).into_response();
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        let bytes = axum::body::to_bytes(response.into_body(), 4096)
            .await
            .unwrap();
        let body: Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(body["error_code"], "CDC:ErrRustUnsupportedFeature");
    }

    #[tokio::test]
    async fn native_required_acks_errors_keep_reference_http_code_and_message() {
        let fixture: Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/kafka-required-acks-native.json"
        ))
        .unwrap();
        let rows: Vec<_> = fixture["rows"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|row| {
                row["kind"] == "config"
                    && row["error_nil"] == false
                    && !row["query"].as_str().unwrap().contains("kafka-client-id")
            })
            .collect();
        assert_eq!(rows.len(), 75);
        for row in rows {
            for update in [false, true] {
                let uri = format!(
                    "kafka://127.0.0.1:9092/events?kafka-version=0.9.0.1&{}",
                    row["query"].as_str().unwrap()
                );
                let replica = json!({"sink":{"protocol":"open-protocol","kafka_config":{"required_acks":row["file_before"]}}});
                let error = crate::kafka::Spec::parse_native(&uri, &replica).unwrap_err();
                let response = if update {
                    native_runtime_guard_error(error).into_response()
                } else {
                    PreflightError::new(native_sink_error_code(&error), error).into_response()
                };
                assert_eq!(
                    response.status(),
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "{row}"
                );
                let bytes = axum::body::to_bytes(response.into_body(), 4096)
                    .await
                    .unwrap();
                let body: Value = serde_json::from_slice(&bytes).unwrap();
                assert_eq!(body["error_code"], row["error_code"], "{row}");
                assert_eq!(body["error_msg"], row["error"], "{row}");
            }
        }
    }
}

#[cfg(test)]
mod cli_keyspace_test {
    use super::*;
    use std::sync::Mutex;

    async fn record(
        axum::extract::State(records): axum::extract::State<Arc<Mutex<Vec<serde_json::Value>>>>,
        request: axum::extract::Request,
    ) -> impl axum::response::IntoResponse {
        let (parts, body) = request.into_parts();
        let bytes = axum::body::to_bytes(body, 1 << 20).await.unwrap();
        let url = reqwest::Url::parse(&format!("http://wire{}", parts.uri)).unwrap();
        let selectors: Vec<String> = url
            .query_pairs()
            .filter(|(key, _)| key == "keyspace")
            .map(|(_, value)| value.into_owned())
            .collect();
        let body: Value = if bytes.is_empty() {
            Value::Null
        } else {
            serde_json::from_slice(&bytes).unwrap()
        };
        records.lock().unwrap().push(json!({
            "path":url.path(),"selectors":selectors,"body":body
        }));
        if url.path() == "/api/v2/tso" {
            return (
                axum::http::StatusCode::OK,
                axum::Json(json!({"timestamp":1710000000000i64,"logic_time":0})),
            );
        }
        if url.path() == "/api/v2/verify_table" {
            return (
                axum::http::StatusCode::OK,
                axum::Json(json!({"ineligible_tables":[],"eligible_tables":[],"all_tables":[]})),
            );
        }
        (
            axum::http::StatusCode::BAD_REQUEST,
            axum::Json(
                json!({"error_code":"CDC:ErrAPIInvalidParam","error_msg":"wire-probe-only"}),
            ),
        )
    }

    #[tokio::test]
    async fn actual_cli_keyspace_defaults_match_native_requests_and_preserve_rust_extensions() {
        let fixture: Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/cli-keyspace-native.json"
        ))
        .unwrap();
        assert_eq!(fixture["native_case_count"], 14);
        let cases = fixture["cases"].as_array().unwrap();
        assert_eq!(cases.len(), 16);
        let records: Arc<Mutex<Vec<Value>>> = Arc::default();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let app = axum::Router::new()
            .fallback(record)
            .with_state(records.clone());
        let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
        let server = tokio::spawn(async move {
            axum::serve(listener, app)
                .with_graceful_shutdown(async {
                    let _ = stopped.await;
                })
                .await
                .unwrap();
        });
        let mut differences = Vec::new();
        for case in cases {
            let args: Vec<String> = case["args"]
                .as_array()
                .unwrap()
                .iter()
                .map(|v| {
                    if v == "@server" {
                        endpoint.clone()
                    } else {
                        v.as_str().unwrap().into()
                    }
                })
                .collect();
            let result = super::command(&args).await;
            let observed = std::mem::take(&mut *records.lock().unwrap());
            let native_create = case["action"] == "create" && case["rust_extension"] != true;
            let expected_requests = if native_create { 3 } else { 1 };
            if result.is_ok() || observed.len() != expected_requests {
                differences.push(json!({"case":case["label"],"error":result.err().map(|e|e.to_string()),"observed":observed}));
                continue;
            }
            if native_create {
                assert_eq!(observed[0]["path"], "/api/v2/tso");
                assert_eq!(observed[0]["selectors"], json!([]));
                assert_eq!(observed[1]["path"], "/api/v2/verify_table");
                assert_eq!(observed[1]["selectors"], json!([case["expected_selector"]]));
            }
            let request = observed.last().unwrap();
            let prefix = if case["rust_extension"] == true {
                "/api/rust/"
            } else {
                "/api/v2/"
            };
            let correct = request["path"].as_str().unwrap().starts_with(prefix)
                && request["selectors"] == json!([case["expected_selector"]]);
            let body = &request["body"];
            let body_correct = if case["action"] == "create" {
                if case["rust_extension"] == true {
                    body.get("keyspace").is_none()
                } else {
                    body.get("keyspace") == Some(&case["expected_selector"])
                }
            } else {
                true
            };
            if !correct || !body_correct {
                differences.push(json!({"case":case["label"],"expected_selector":case["expected_selector"],"observed":request}));
            }
        }
        stop.send(()).unwrap();
        tokio::time::timeout(Duration::from_secs(5), server)
            .await
            .unwrap()
            .unwrap();
        assert!(
            differences.is_empty(),
            "{}",
            serde_json::to_string_pretty(&differences).unwrap()
        );
    }
}

#[cfg(test)]
mod scoped_gc_test {
    use super::*;

    fn scope(name: &str, id: u32) -> crate::source::KeyspaceIdentity {
        crate::source::KeyspaceIdentity {
            name: name.into(),
            id,
        }
    }
    fn entry(id: &str, keyspace: Option<crate::source::KeyspaceIdentity>, point: u64) -> Entry {
        serde_json::from_value(json!({"id":id,"keyspace":keyspace,"table":"test.items","snapshot":false,"start_ts":point,"resume":{"token":"test","ts":point,"schema_ref":crate::presence::SchemaRecord::new(0, b"gc")},"batch_size":8,"state":"stopped","error":null})).unwrap()
    }

    #[test]
    fn scoped_gc_persistence_keeps_legacy_json_and_projects_runtime_binding() {
        let (manager, _) = super::tests::manager();
        let classic = entry("classic", None, 100);
        let old = serde_json::to_value(&classic).unwrap();
        assert!(old.get("keyspace").is_none());
        let restored: Entry = serde_json::from_value(old.clone()).unwrap();
        assert!(restored.keyspace.is_none());
        assert_eq!(serde_json::to_value(restored).unwrap(), old);
        let mut base = manager.base.clone();
        base.keyspace = Some(scope("SYSTEM", 0xfffffe));
        let scoped = entry("scoped", Some(scope("zero", 0)), 100);
        assert_eq!(
            maintainer::project(base.clone(), &scoped).keyspace,
            scoped.keyspace
        );
        assert!(maintainer::project(base, &classic).keyspace.is_none());
        let value = serde_json::to_value(scoped).unwrap();
        let restored: Entry = serde_json::from_value(value.clone()).unwrap();
        assert_eq!(restored.keyspace, Some(scope("zero", 0)));
        assert_eq!(serde_json::to_value(restored).unwrap(), value);
        fs::remove_dir_all(&manager.directory).unwrap();
    }

    #[tokio::test]
    async fn scoped_gc_persist_retains_cleanup_history_and_rejects_feed_rebinding() {
        let (mut manager, _) = super::tests::manager();
        let mut next = manager.manifest.clone();
        let value = entry("a", Some(scope("keyspace1", 1)), 100);
        let slot = value.storage_key();
        next.feeds.insert(slot.clone(), value);
        manager.persist(next).await.unwrap();
        assert!(manager
            .manifest
            .gc_keyspaces
            .contains(&scope("keyspace1", 1)));
        let mut changed = manager.manifest.clone();
        changed.feeds.get_mut(&slot).unwrap().keyspace = Some(scope("SYSTEM", 0xfffffe));
        assert!(manager.persist(changed).await.is_err());
        assert_eq!(
            manager.manifest.feeds[&slot].keyspace,
            Some(scope("keyspace1", 1))
        );
        let mut removed = manager.manifest.clone();
        removed.feeds.clear();
        removed.gc_keyspaces.clear();
        manager.persist(removed).await.unwrap();
        let disk: Manifest =
            serde_json::from_slice(&fs::read(manager.directory.join("changefeeds.json")).unwrap())
                .unwrap();
        assert!(disk.feeds.is_empty() && disk.gc_keyspaces.contains(&scope("keyspace1", 1)));
        let mut invalid = manager.manifest.clone();
        invalid.feeds.insert(
            "bad".into(),
            entry("bad", Some(scope("keyspace1", u32::MAX)), 100),
        );
        assert!(manager.persist(invalid).await.is_err());
        assert!(!*manager.fatal.borrow());
        fs::remove_dir_all(&manager.directory).unwrap();
    }

    #[tokio::test]
    async fn scoped_gc_coordinator_protects_each_scope_through_the_actual_round() {
        let fixture = crate::source::scoped_gc_test::Fixture::new().await;
        let (mut manager, _) = super::tests::manager();
        manager.base.pd = fixture.url();
        let pd = Pd::connect(&fixture.url()).await.unwrap();
        manager.manifest.binding.cluster_id = pd.cluster_id;
        let mut manifest = manager.manifest.clone();
        manifest
            .feeds
            .insert("a".into(), entry("a", Some(scope("keyspace1", 1)), 101));
        manifest
            .feeds
            .insert("b".into(), entry("b", Some(scope("SYSTEM", 0xfffffe)), 201));
        let state = GcState {
            manifest,
            revision: None,
        };
        let mut publisher = gc::Publisher::default();
        publisher
            .round(&manager.base, &state, true, Duration::from_secs(60))
            .await;
        let points = fixture.protected_points();
        for (id, feed, point) in [(1, "a", 100), (0xfffffe, "b", 200)] {
            let key = format!(
                "ticdc-rs:keyspace:{id}:{}:managed:{}:keyspace:{id}:{feed}",
                pd.cluster_id, state.manifest.controller_id
            );
            assert!(
                points
                    .iter()
                    .any(|(actual, service, value)| *actual == Some(id)
                        && service == &key
                        && *value == point),
                "missing scoped protection: {points:?}"
            );
        }
        assert!(
            !points.iter().any(|(id, _, _)| id.is_none()),
            "coordinator must not protect scoped feeds in Classic"
        );
        fs::remove_dir_all(&manager.directory).unwrap();
    }

    #[tokio::test]
    async fn retained_native_flags_keep_recovered_classic_and_scoped_gc_protected() {
        let fixture = crate::source::scoped_gc_test::Fixture::new().await;
        let (mut manager, _) = super::tests::manager();
        manager.base.pd = fixture.url();
        manager.manifest.binding.cluster_id = Pd::connect(&fixture.url()).await.unwrap().cluster_id;
        let mut manifest = manager.manifest.clone();
        let mut expected = Vec::new();
        for keyspace in [None, Some(scope("keyspace1", 1))] {
            for monitor in [false, true] {
                for check in [false, true] {
                    let uri = "mysql://localhost/";
                    let prepared = crate::replica_validation::prepare(
                        &json!({"sink_uri":uri,"replica_config":{
                        "enable_table_monitor":monitor,"check_gc_safe_point":check}}),
                        |_| async { Ok(()) },
                    )
                    .await
                    .unwrap();
                    crate::native_create::runtime_guard(&prepared.replica, uri)
                        .await
                        .unwrap();
                    let id = format!("flags-{}", expected.len());
                    let point = 200 + expected.len() as u64;
                    let mut feed = entry(&id, keyspace.clone(), point);
                    feed.native = Some(crate::native_create::Feed {
                        ordered_transactions: false,
                        sink_uri: uri.into(),
                        downstream: None,
                        replica: prepared.replica,
                        created_at: "2026-01-01T00:00:00Z".into(),
                        gid: crate::native_create::Gid::new(),
                        epoch: None,
                        creator_version: None,
                    });
                    let service = match &keyspace {
                        Some(scope) => format!(
                            "ticdc-rs:keyspace:{}:{}:managed:{}:keyspace:{}:{id}",
                            scope.id, manifest.binding.cluster_id, manifest.controller_id, scope.id
                        ),
                        None => format!(
                            "ticdc-rs:{}:managed:{}:{id}",
                            manifest.binding.cluster_id, manifest.controller_id
                        ),
                    };
                    expected.push((keyspace.as_ref().map(|scope| scope.id), service, point - 1));
                    manifest.feeds.insert(feed.storage_key(), feed);
                }
            }
        }
        manager.persist(manifest).await.unwrap();
        let restored: Manifest =
            serde_json::from_slice(&fs::read(manager.directory.join("changefeeds.json")).unwrap())
                .unwrap();
        for (slot, feed) in &restored.feeds {
            let original = manager.manifest.feeds[slot].native.as_ref().unwrap();
            assert_eq!(feed.native.as_ref().unwrap().replica, original.replica);
        }
        let state = GcState {
            manifest: restored,
            revision: None,
        };
        gc::Publisher::default()
            .round(&manager.base, &state, true, Duration::from_secs(60))
            .await;
        let points = fixture.protected_points();
        assert_eq!(expected.len(), 8);
        assert_eq!(points.len(), expected.len());
        for point in expected {
            assert!(
                points.contains(&point),
                "missing GC protection: {point:?}; {points:?}"
            );
        }
        fs::remove_dir_all(&manager.directory).unwrap();
    }

    async fn native_gc_state(endpoint: &str, cluster: u64, id: u32) -> crate::pdpb::GcState {
        let channel = crate::tls::Transport::default()
            .channel(endpoint)
            .await
            .unwrap();
        let mut discovery = crate::pdpb::pd_client::PdClient::new(channel.clone());
        let members = discovery
            .get_members(crate::pdpb::GetMembersRequest::default())
            .await
            .unwrap()
            .into_inner();
        assert_eq!(members.header.unwrap().cluster_id, cluster);
        let leader = members.leader.unwrap().client_urls[0].clone();
        let mut client = tonic::client::Grpc::new(channel);
        client.ready().await.unwrap();
        let mut request = tonic::Request::new(crate::pdpb::GetGcStateRequest {
            header: Some(crate::pdpb::RequestHeader {
                cluster_id: cluster,
            }),
            keyspace_scope: Some(crate::pdpb::KeyspaceScope {
                keyspace: Some(crate::pdpb::keyspace_scope::Keyspace::KeyspaceId(id)),
            }),
            exclude_gc_barriers: false,
        });
        request
            .metadata_mut()
            .insert("pd-forwarded-host", leader.parse().unwrap());
        let response: tonic::Response<crate::pdpb::GetGcStateResponse> = client
            .unary(
                request,
                tonic::codegen::http::uri::PathAndQuery::from_static("/pdpb.PD/GetGCState"),
                tonic::codec::ProstCodec::default(),
            )
            .await
            .unwrap();
        let response = response.into_inner();
        assert_eq!(response.header.unwrap().cluster_id, cluster);
        let state = response.gc_state.unwrap();
        assert!(
            matches!(state.keyspace_scope.as_ref().unwrap().keyspace,Some(crate::pdpb::keyspace_scope::Keyspace::KeyspaceId(actual)) if actual==id)
        );
        assert!(state.is_keyspace_level_gc);
        state
    }
    fn barrier_point(state: &crate::pdpb::GcState, service: &str) -> Option<u64> {
        state
            .gc_barriers
            .iter()
            .find(|b| b.barrier_id == service)
            .map(|b| b.barrier_ts)
    }

    #[tokio::test]
    #[ignore = "requires the genuine owned NextGen PD/etcd/CSE stack"]
    async fn native_coordinator_gc_groups_checkpoints_and_recovers_retired_scopes() {
        tokio::time::timeout(Duration::from_secs(60),async {
        let endpoint=std::env::var("TICDC_TEST_NEXTGEN_PD").unwrap();
        let mut pd=Pd::connect(&endpoint).await.unwrap();
        let user_pd=Pd::connect_keyspace(&endpoint,Default::default(),Some("keyspace1")).await.unwrap();
        let system_pd=Pd::connect_keyspace(&endpoint,Default::default(),Some("SYSTEM")).await.unwrap();
        let user=scope("keyspace1",user_pd.codec().id().unwrap());let system=scope("SYSTEM",system_pd.codec().id().unwrap());
        let now=pd.tso().await.unwrap();let checkpoint=(now.0 as u64)<<18|now.1 as u64;
        let tag=format!("coordinator-gc-x207-{}",uuid::Uuid::new_v4());
        let (fatal,_)=watch::channel(false);
        let mut presence=crate::presence::Presence::register(&endpoint,&tag,"127.0.0.1:1",fatal).await.unwrap();
        assert!(presence.try_lead().await.unwrap());let authority=presence.authority().unwrap();
        let (mut manager,_)=super::tests::manager();manager.base.pd=endpoint.clone();manager.base.authority=Some(authority.clone());
        manager.manifest.binding.cluster_id=pd.cluster_id;manager.manifest.binding.cdc_cluster_id=tag.clone();
        manager.shared=Some(presence.manifest(&manager.manifest.binding.cdc_cluster_id, pd.cluster_id));
        let mut first=manager.manifest.clone();let a=entry("a",Some(user.clone()),checkpoint);let user_slot=a.storage_key();first.feeds.insert(user_slot.clone(),a);
        manager.persist(first.clone()).await.unwrap();
        let mut b=entry("b",Some(system.clone()),checkpoint);
        b.resume.as_mut().unwrap().schema_ref = manager.shared.as_ref().unwrap().stage_resume(b"gc").await.unwrap();
        let system_slot=b.storage_key();first.feeds.insert(system_slot.clone(),b);manager.persist(first).await.unwrap();
        let state=GcState {manifest:manager.manifest.clone(),revision:Some(manager.shared.as_ref().unwrap().revision())};
        assert!(state.revision.unwrap()>0);
        let mut publisher=gc::Publisher::default();publisher.round(&manager.base,&state,true,Duration::from_secs(60)).await;
        let service=crate::source::gc_compat::service(&tag,authority.etcd_cluster);
        let user_service=format!("{service}:keyspace:{}",user.id);let system_service=format!("{service}:keyspace:{}",system.id);
        assert_eq!(barrier_point(&native_gc_state(&endpoint,pd.cluster_id,user.id).await,&user_service),Some(checkpoint-1));
        assert_eq!(barrier_point(&native_gc_state(&endpoint,pd.cluster_id,system.id).await,&system_service),Some(checkpoint-1));
        let scoped=manager.config(&user_slot).source_pd().await.unwrap();assert_eq!(scoped.codec().id(),Some(user.id));
        let mut wrong=manager.config(&user_slot);wrong.keyspace.as_mut().unwrap().id=system.id;
        assert!(wrong.source_pd().await.is_err());
        // An unprotectable checkpoint in one scope cannot prevent the other
        // scope from publishing its own complete newer checkpoint.
        let now=pd.tso().await.unwrap();let advanced=(now.0 as u64)<<18|now.1 as u64;assert!(advanced>checkpoint);
        let mut failed=manager.manifest.clone();failed.feeds.get_mut(&user_slot).unwrap().resume.as_mut().unwrap().ts=1;
        failed.feeds.get_mut(&system_slot).unwrap().resume.as_mut().unwrap().ts=advanced;manager.persist(failed).await.unwrap();
        let state=GcState {manifest:manager.manifest.clone(),revision:Some(manager.shared.as_ref().unwrap().revision())};
        publisher.round(&manager.base,&state,true,Duration::from_secs(60)).await;
        assert_eq!(barrier_point(&native_gc_state(&endpoint,pd.cluster_id,user.id).await,&user_service),Some(checkpoint-1));
        assert_eq!(barrier_point(&native_gc_state(&endpoint,pd.cluster_id,system.id).await,&system_service),Some(advanced-1));
        // Persist removal without allowing the old publisher to observe it.
        // A new publisher must find the retired scope from durable history.
        let user_key=manager.key(&user_slot);
        let mut user_source=manager.feed_pd(&user_slot).await.unwrap();user_source.release(&user_key).await.unwrap();
        let mut removed=manager.manifest.clone();removed.feeds.remove(&user_slot);manager.persist(removed).await.unwrap();
        let mut reopened=presence.manifest(&tag, pd.cluster_id);
        let restored:Manifest=serde_json::from_slice(&reopened.load().await.unwrap().unwrap()).unwrap();
        assert!(restored.gc_keyspaces.contains(&user)&&restored.gc_keyspaces.contains(&system));
        assert!(!restored.feeds.contains_key(&user_slot));
        drop(publisher);
        let mut recovered=gc::Publisher::default();let revision=reopened.revision();
        recovered.round(&manager.base,&GcState{manifest:restored,revision:Some(revision)},true,Duration::from_secs(60)).await;
        assert_eq!(barrier_point(&native_gc_state(&endpoint,pd.cluster_id,user.id).await,&user_service),None);
        assert_eq!(barrier_point(&native_gc_state(&endpoint,pd.cluster_id,system.id).await,&system_service),Some(advanced-1));
        let system_key=manager.key(&system_slot);manager.feed_pd(&system_slot).await.unwrap().release(&system_key).await.unwrap();
        let mut empty=manager.manifest.clone();empty.feeds.clear();manager.persist(empty).await.unwrap();
        recovered.round(&manager.base,&GcState{manifest:manager.manifest.clone(),revision:Some(manager.shared.as_ref().unwrap().revision())},true,Duration::from_secs(60)).await;
        assert_eq!(barrier_point(&native_gc_state(&endpoint,pd.cluster_id,system.id).await,&system_service),None);
        let directory=manager.directory.clone();drop(manager);fs::remove_dir_all(directory).unwrap();presence.close().await;
        println!("NEXTGEN_COORDINATOR_GC user_id={} system_id={} checkpoint={} system_advanced={} incomplete_scope_retained=true persisted_cleanup_recovered=true revision_fenced=true runtime_binding_checked=true",user.id,system.id,checkpoint,advanced);
    }).await.unwrap();
    }
}

#[cfg(test)]
mod gc_ttl_test {
    use super::*;

    // A GC worker tick can stop at an older service's point. Check the result
    // of the tick, not just whether PD accepted the request.
    async fn advance_gc_worker(
        client: &mut crate::pdpb::pd_client::PdClient<tonic::transport::Channel>,
        cluster_id: u64,
        target: u64,
    ) -> u64 {
        let response = client
            .update_service_gc_safe_point(crate::pdpb::UpdateServiceGcSafePointRequest {
                header: Some(crate::pdpb::RequestHeader { cluster_id }),
                service_id: b"gc_worker".to_vec(),
                ttl: i64::MAX,
                safe_point: target,
            })
            .await
            .unwrap()
            .into_inner();
        let header = response.header.unwrap();
        assert!(header.error.is_none(), "{header:?}");
        assert_eq!(header.cluster_id, cluster_id);
        response.min_safe_point
    }

    #[tokio::test]
    #[ignore = "requires BLACKHOLE_TEST_PD pointing to an owned Classic PD/etcd"]
    async fn queued_gc_errors_do_not_block_a_healthy_feeds_native_lease_renewal() {
        tokio::time::timeout(Duration::from_secs(60), async {
        let endpoint = std::env::var("BLACKHOLE_TEST_PD").unwrap();
        let mut pd = Pd::connect(&endpoint).await.unwrap();
        let now = pd.tso().await.unwrap().0 as u64;
        let old = ((now - 120_000) << 18) + 1;
        let recent = (now << 18) + 1;
        let tag = format!("gc-queue-{}", uuid::Uuid::new_v4());
        let (fatal, _) = watch::channel(false);
        let mut presence = crate::presence::Presence::register(&endpoint, &tag, "127.0.0.1:1", fatal).await.unwrap();
        assert!(presence.try_lead().await.unwrap());
        let authority = presence.authority().unwrap();
        let (mut manager, _) = super::tests::manager();
        manager.base.pd = endpoint.clone();
        manager.base.gc_ttl = 60;
        manager.base.authority = Some(authority.clone());
        manager.manifest.binding.cluster_id = pd.cluster_id;
        manager.manifest.binding.cdc_cluster_id = tag;
        manager.shared = Some(presence.manifest(&manager.manifest.binding.cdc_cluster_id, pd.cluster_id));
        let mut next = manager.manifest.clone();
        next.feeds.insert("ttl".into(), stopped(old));
        manager.persist(next.clone()).await.unwrap();
        let mut healthy = stopped(recent);
        healthy.resume.as_mut().unwrap().schema_ref = manager.shared.as_ref().unwrap().stage_resume(b"gc").await.unwrap();
        healthy.id = "healthy".into();
        next.feeds.insert("healthy".into(), healthy);
        manager.persist(next).await.unwrap();
        let channel = tonic::transport::Endpoint::from_shared(endpoint.clone()).unwrap().connect().await.unwrap();
        let mut client = crate::pdpb::pd_client::PdClient::new(channel);
        assert_eq!(advance_gc_worker(&mut client, pd.cluster_id, old - 1).await, old - 1);
        let state = GcState { manifest: manager.manifest.clone(), revision: Some(manager.shared.as_ref().unwrap().revision()) };
        let (_updates, updates) = watch::channel(Some(state));
        let (reports, mut blocked_controller) = tokio::sync::mpsc::channel(1);
        let tick = "ticdc-rs/coordinator/InjectUpdateGCTickerInterval";
        crate::failpoints::enable(tick, "return(1)").await.unwrap();
        let task = tokio::spawn(renew_paused_gc(manager.base.clone(), updates, reports));
        let (_, first) = tokio::time::timeout(Duration::from_secs(10), blocked_controller.recv()).await.unwrap().unwrap();
        assert_eq!(first.len(), 1);
        assert_eq!(first[0].0, "ttl");
        assert_eq!(running_error_code(&first[0].1), "CDC:ErrGCTTLExceeded");
        let key = manager.key("healthy");
        let expiry = |records: &Value| records["service_gc_safe_points"].as_array().unwrap().iter()
            .find(|record| record["service_id"].as_str().unwrap().contains(&key))
            .unwrap()["expired_at"].as_i64().unwrap();
        let initial = expiry(&points(&endpoint).await);
        // Default builds ignore the failpoint and renew private leases every
        // ten seconds. Observe a renewal *after* the queue is already full.
        let mut expiry_when_full = None;
        let until = tokio::time::Instant::now() + Duration::from_secs(35);
        loop {
            let latest = expiry(&points(&endpoint).await);
            if !blocked_controller.is_empty() {
                let queued = *expiry_when_full.get_or_insert(latest);
                if latest > queued && latest >= initial + 4 { break; }
            }
            assert!(!task.is_finished());
            assert!(tokio::time::Instant::now() < until,
                "healthy feed GC renewal stalled behind queued errors: initial_expiry={initial} latest_expiry={latest} queued={}", blocked_controller.len());
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
        assert_eq!(blocked_controller.len(), 1);
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
        crate::failpoints::disable(tick).await.unwrap();
        for id in ["ttl", "healthy"] {
            manager.feed_pd(id).await.unwrap().release(&manager.key(id)).await.unwrap();
        }
        let mut empty = manager.manifest.clone();
        empty.feeds.clear();
        manager.persist(empty).await.unwrap();
        let empty = GcState { manifest: manager.manifest.clone(), revision: Some(manager.shared.as_ref().unwrap().revision()) };
        gc::Publisher::default().round(&manager.base, &empty, true, Duration::from_secs(60)).await;
        let directory = manager.directory.clone();
        drop(manager);
        fs::remove_dir_all(directory).unwrap();
        presence.close().await;
        println!("NATIVE_GC_ERROR_QUEUE_RENEWAL_COMPLETE queued=1 healthy_native_lease_keeps_renewing=true");
    }).await.unwrap();
    }

    fn stopped(checkpoint: u64) -> Entry {
        serde_json::from_value(json!({"id":"ttl","table":"test.items","snapshot":false,
        "start_ts":checkpoint,"resume":{"token":"test","ts":checkpoint,"schema_ref":crate::presence::SchemaRecord::new(0, b"gc")},
        "batch_size":8,"state":"stopped","error":null}))
        .unwrap()
    }

    #[test]
    fn gc_failed_feeds_stop_protection_but_other_failures_keep_it() {
        let mut entry = stopped(100);
        assert!(entry.needs_gc());
        for code in [
            "CDC:ErrGCTTLExceeded",
            "CDC:ErrSnapshotLostByGC",
            "CDC:ErrStartTsBeforeGC",
        ] {
            entry.state = "failed".into();
            entry.last_error = Some(RunningError {
                time: String::new(),
                addr: String::new(),
                code: code.into(),
                message: String::new(),
            });
            assert!(!entry.needs_gc());
        }
        entry.last_error.as_mut().unwrap().code = "CDC:ErrRustWorkerFailed".into();
        assert!(entry.needs_gc());
        entry.state = "finished".into();
        assert!(!entry.needs_gc());
        entry.state = "removing".into();
        assert!(!entry.needs_gc());
    }

    async fn points(endpoint: &str) -> Value {
        reqwest::Client::new()
            .get(format!("{endpoint}/pd/api/v1/gc/safepoint"))
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .json()
            .await
            .unwrap()
    }

    #[tokio::test]
    #[ignore = "requires BLACKHOLE_TEST_PD pointing to an owned Classic PD/etcd"]
    async fn gc_ttl_reaches_native_leases_fails_stale_feed_and_releases_protection() {
        tokio::time::timeout(Duration::from_secs(60), async {
        let endpoint = std::env::var("BLACKHOLE_TEST_PD").unwrap();
        let mut pd = Pd::connect(&endpoint).await.unwrap();
        let now = pd.tso().await.unwrap().0;
        let checkpoint = ((now as u64 - 120_000) << 18) + 1;
        let tag = format!("gc-ttl-{}", uuid::Uuid::new_v4());
        let (fatal, _) = watch::channel(false);
        let mut presence = crate::presence::Presence::register(&endpoint, &tag, "127.0.0.1:1", fatal).await.unwrap();
        assert!(presence.try_lead().await.unwrap());
        let authority = presence.authority().unwrap();
        let (mut manager, _) = super::tests::manager();
        manager.base.pd = endpoint.clone();
        manager.base.gc_ttl = 60;
        manager.base.authority = Some(authority.clone());
        manager.manifest.binding.cluster_id = pd.cluster_id;
        manager.manifest.binding.cdc_cluster_id = tag.clone();
        manager.shared = Some(presence.manifest(&manager.manifest.binding.cdc_cluster_id, pd.cluster_id));
        let mut next = manager.manifest.clone();
        next.feeds.insert("ttl".into(), stopped(checkpoint));
        manager.persist(next).await.unwrap();
        let state = GcState { manifest: manager.manifest.clone(), revision: Some(manager.shared.as_ref().unwrap().revision()) };
        let external = format!("external-{tag}");
        let channel = tonic::transport::Endpoint::from_shared(endpoint.clone()).unwrap()
            .connect().await.unwrap();
        let mut client = crate::pdpb::pd_client::PdClient::new(channel);
        let response = client
            .update_service_gc_safe_point(crate::pdpb::UpdateServiceGcSafePointRequest {
                header: Some(crate::pdpb::RequestHeader { cluster_id: pd.cluster_id, ..Default::default() }),
                service_id: external.as_bytes().to_vec(), ttl: 3600, safe_point: checkpoint - 2,
                ..Default::default()
            }).await.unwrap().into_inner();
        let header = response.header.unwrap();
        assert!(header.error.is_none(), "{header:?}");
        let blocked = advance_gc_worker(&mut client, pd.cluster_id, checkpoint - 1).await;
        let mut publisher = gc::Publisher::default();
        let started = pd.tso().await.unwrap().0 / 1000;
        let protected = publisher.round(&manager.base, &state, true, Duration::from_secs(60)).await;
        let records = points(&endpoint).await;
        let sampled = pd.tso().await.unwrap().0 / 1000;
        // Release the long-lived external barrier before checking the sample
        // so an assertion failure cannot leave later GC tests blocked by it.
        pd.delete_service(&external).await.unwrap();
        assert_eq!(blocked, checkpoint - 2);
        assert!(protected.is_empty(), "{protected:?}");
        let native = crate::source::gc_compat::service(&tag, authority.etcd_cluster);
        let key = manager.key("ttl");
        let services = records["service_gc_safe_points"].as_array().unwrap();
        let own = services.iter().filter(|item| {
            item["service_id"].as_str().is_some_and(|id| id == native || id.contains(&key))
        }).collect::<Vec<_>>();
        assert_eq!(own.len(), 2, "{records}");
        // PD exposes whole seconds. Older PD truncates the grant time,
        // while GC barriers round the expiration up to the next second.
        let ttl = manager.base.gc_ttl;
        for item in own {
            assert_eq!(item["safe_point"].as_u64(), Some(checkpoint - 1));
            let expiry = item["expired_at"].as_i64().unwrap();
            assert!((started + ttl..=sampled + ttl + 1).contains(&expiry), "{item}");
            assert!(expiry - sampled >= ttl - 5, "{item}");
        }
        // Failures from a superseded manifest cannot stop a current feed.
        manager.fail_stale_gc(state.revision.map(|r| r + 1), vec![("ttl".into(), crate::source::gc_ttl::Exceeded(checkpoint).into())]).await.unwrap();
        assert_eq!(manager.manifest.feeds["ttl"].state, "stopped");
        // Removing a barrier permits advancement on the next GC tick. It
        // does not itself advance the transaction safe point on newer PD.
        assert_eq!(advance_gc_worker(&mut client, pd.cluster_id, checkpoint - 1).await, checkpoint - 1);
        let failures = publisher.round(&manager.base, &state, true, Duration::from_secs(60)).await;
        assert_eq!(failures.len(), 1);
        assert_eq!(running_error_code(&failures[0].1), "CDC:ErrGCTTLExceeded");
        manager.fail_stale_gc(state.revision, failures).await.unwrap();
        assert_eq!(manager.manifest.feeds["ttl"].state, "failed");
        assert_eq!(manager.manifest.feeds["ttl"].last_error.as_ref().unwrap().code, "CDC:ErrGCTTLExceeded");
        assert!(manager.manifest.feeds["ttl"].resume.is_none());
        let failed = GcState { manifest: manager.manifest.clone(), revision: Some(manager.shared.as_ref().unwrap().revision()) };
        assert!(publisher.round(&manager.base, &failed, true, Duration::from_secs(60)).await.is_empty());
        let remaining = points(&endpoint).await;
        assert!(!remaining["service_gc_safe_points"].as_array().unwrap().iter().any(|item| {
            item["service_id"].as_str().is_some_and(|id| id == native || id.contains(&key))
        }), "{remaining}");
        let directory = manager.directory.clone();
        drop(manager);
        fs::remove_dir_all(directory).unwrap();
        presence.close().await;
        println!("NATIVE_GC_TTL_COMPLETE aggregate_ttl=60 private_ttl=60 external_protection_respected=true stale_revision_rejected=true state=failed code=CDC:ErrGCTTLExceeded protection_removed=true");
    }).await.unwrap();
    }
}

#[cfg(test)]
mod full_uri_error_mask_tests {
    use super::*;
    #[test]
    fn native_error_descriptions_mask_query_credentials_and_invalid_uris_with_results() {
        let input: Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/full-uri-masking-native.json"
        ))
        .unwrap();
        assert_eq!(input["original_sensitive"].as_array().unwrap().len(), 17);
        assert_eq!(input["original_for_error"].as_array().unwrap().len(), 4);
        for key in ["original_sensitive", "original_for_error"] {
            for case in input[key].as_array().unwrap() {
                let raw = case["uri"].as_str().unwrap();
                let expected = case["masked"].as_str().unwrap();
                let description = format!("[CDC:ErrSinkURIInvalid] source failure at {raw}");
                assert_eq!(
                    mask_description_uri(&description, raw),
                    format!("[CDC:ErrSinkURIInvalid] source failure at {expected}")
                );
            }
        }
    }
}

#[cfg(test)]
mod pinned_native_config_tests {
    //! Preserve complete original state and optional collector-field assertions.
    use super::*;

    fn original_rows(root: &str) -> Vec<Value> {
        let data: Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/original-config-assertion-operands.json"
        ))
        .unwrap();
        assert_eq!(data["commit"], "07713a9579ca948514e5e208cb8aa81a2afc6790");
        data["observations"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|row| row["root"] == root)
            .cloned()
            .collect()
    }

    #[test]
    fn feed_states_keep_every_original_resumability_decision() {
        let rows = original_rows("TestFeedStateIsResumable");
        let cases = [
            ("stopped", true),
            ("failed", true),
            ("finished", true),
            ("normal", false),
            ("warning", false),
            ("pending", false),
            ("removed", false),
            ("", false),
        ];
        assert_eq!(rows.len(), cases.len());
        for (index, ((state, expected), row)) in cases.into_iter().zip(rows).enumerate() {
            assert_eq!(row["sequence"], index + 1);
            assert_eq!(row["helper"], "Equal");
            let args = row["arguments"].as_array().unwrap();
            assert_eq!(args.len(), 2);
            for argument in args {
                assert_eq!(argument["type"], "bool");
                assert_eq!(argument["value"], expected);
            }
            assert_eq!(native_state_is_resumable(state), expected, "{state:?}");
        }
    }

    #[test]
    fn changefeed_collector_projection_retains_nil_zero_and_values() {
        let rows = original_rows("TestChangeFeedInfoToChangefeedConfigBatchFields");
        assert_eq!(rows.len(), 6);
        for (index, (count, bytes)) in [
            (None, None),
            (Some(0_u32), Some(0_u64)),
            (Some(123), Some(456)),
        ]
        .into_iter()
        .enumerate()
        {
            let replica = json!({"event_collector_batch_count":count,
            "event_collector_batch_bytes":bytes});
            let projected = crate::source::collector_batch::Spec::from_replica(&replica).unwrap();
            let actual_count = projected.and_then(|spec| spec.count);
            let actual_bytes = projected.and_then(|spec| spec.bytes);
            assert_eq!(actual_count, count);
            assert_eq!(actual_bytes, bytes);
            for (offset, actual) in [json!(actual_count), json!(actual_bytes)]
                .into_iter()
                .enumerate()
            {
                let row = &rows[index * 2 + offset];
                assert_eq!(row["sequence"], index * 2 + offset + 1);
                assert_eq!(row["helper"], "Equal");
                let args = row["arguments"].as_array().unwrap();
                assert_eq!(args.len(), 2);
                for argument in args {
                    assert_eq!(argument["type"], "*int");
                    assert_eq!(argument["value"], actual);
                }
            }
        }
    }

    #[tokio::test]
    async fn http_status_preserves_all_normalized_and_wrapped_error_cases() {
        use axum::response::IntoResponse;
        let rows: Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/native-http-classification.json"
        ))
        .unwrap();
        let rows = rows.as_array().unwrap();
        assert_eq!(rows.len(), 744);
        for row in rows {
            let expected_body = json!({"error_code":row["code"],"error_msg":row["message"]});
            let response = PreflightError::new(
                row["code"].as_str().unwrap(),
                row["message"].as_str().unwrap(),
            )
            .into_response();
            assert_eq!(
                u64::from(response.status().as_u16()),
                row["status"].as_u64().unwrap(),
                "{} / {}",
                row["name"],
                row["variant"]
            );
            let bytes = axum::body::to_bytes(response.into_body(), 1 << 20)
                .await
                .unwrap();
            let body: Value = serde_json::from_slice(&bytes).unwrap();
            assert_eq!(body, expected_body);
        }
    }
}

#[cfg(test)]
mod kafka_verification_test {
    use super::*;

    #[tokio::test]
    async fn native_sink_verification_wrappers_match_pinned_reference() {
        let rows: Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/original-kafka-api-error-boundaries.json"
        ))
        .unwrap();
        let rows = rows.as_array().unwrap();
        assert_eq!(rows.len(), 2);
        let uri = "kafka://127.0.0.1:9092/events?partition-num=3&required-acks=1";
        for (index, endpoint) in ["raw-options", "create", "update", "runtime-guard"]
            .into_iter()
            .enumerate()
        {
            let error: anyhow::Error = crate::kafka::topic_dimensions::selected(Some(3), 2)
                .unwrap_err()
                .into();
            let response = match endpoint {
                "raw-options" => native_runtime_guard_error(error).into_response(),
                "create" => native_sink_verification_error(uri, error).into_response(),
                "update" => native_mq_sink_verification_error(uri, error).into_response(),
                _ => native_mq_runtime_guard_error(uri, error).into_response(),
            };
            let expected = &rows[usize::from(index != 0)];
            assert_eq!(
                response.status().as_u16(),
                expected["status"].as_u64().unwrap() as u16
            );
            let body: Value = serde_json::from_slice(
                &axum::body::to_bytes(response.into_body(), 4096)
                    .await
                    .unwrap(),
            )
            .unwrap();
            assert_eq!(body, expected["body"], "{endpoint}");
            println!(
                "KAFKA_API_SINK_VERIFICATION {}",
                json!({"endpoint":endpoint,"status":expected["status"],"body":body})
            );
        }

        let masking: Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/full-uri-masking-native.json"
        ))
        .unwrap();
        for case in masking["original_for_error"].as_array().unwrap() {
            let uri = case["uri"].as_str().unwrap();
            let expected = case["masked"].as_str().unwrap();
            let error: anyhow::Error = crate::kafka::topic_dimensions::selected(Some(3), 2)
                .unwrap_err()
                .into();
            assert_eq!(
                native_kafka_verification_message(uri, &error),
                format!("[CDC:ErrSinkURIInvalid]sink uri invalid '{expected}': {error}")
            );
        }
        let unsupported =
            native_mq_runtime_guard_error(uri, anyhow::anyhow!("unsupported setting"))
                .into_response();
        assert_eq!(unsupported.status(), StatusCode::BAD_REQUEST);
        let body: Value = serde_json::from_slice(
            &axum::body::to_bytes(unsupported.into_body(), 4096)
                .await
                .unwrap(),
        )
        .unwrap();
        assert_eq!(body["error_code"], "CDC:ErrRustUnsupportedFeature");
    }
}
