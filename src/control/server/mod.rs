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
    description.replace(uri, &crate::go_uri::mask_sensitive_for_error(uri))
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
                            crate::event_filter::Spec::from_replica(&native.replica)?;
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
            Some(shared.prepare_records(&bytes, records)?)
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
        if let (Some(capture), Some(authority)) = (bootstrap_capture, &self.base.authority) {
            if bootstrap::schema_failure(&error) {
                let members = authority.captures().await?;
                self.retain_bootstrap(id, capture, members).await?;
            }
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
        crate::go_uri::mask_sensitive_for_error(uri)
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
    let parsed = crate::go_uri::Uri::parse(&uri)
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
    let info = target.read(info).await?;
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
        // Native Go API responses have no such header and always use typed CLI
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
            crate::resume::check_target(&mut down, cluster)
                .await
                .map_err(resume_error)?;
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
    if entry.mq().is_none() {
        let mut down = connect_feed(&downstream).await?;
        crate::resume::check_target(&mut down, pd.cluster_id)
            .await
            .map_err(resume_error)?;
    }
    if overwrite == 0 {
        // PDConfig is bound for Go wire compatibility. Native v8.5.8 does not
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
        crate::resume::Plan::new(
            token,
            overwrite,
            snapshot.tables,
            snapshot.views,
            entry.filter.clone(),
            &config,
        )
    }
    .await;
    let plan = match prepared {
        Ok(plan) => plan,
        Err(error) => {
            let _ = pd.release(&owner).await;
            return Err(resume_error(error));
        }
    };
    let target = {
        let mut manager = state.lock().await;
        let mut next = manager.manifest.clone();
        next.feeds.get_mut(id).unwrap().resume = Some(plan);
        // An ambiguous manifest write leaves bounded temporary GC protection.
        manager.persist(next).await?;
        manager.resume_target(id)?
    };
    finish_reserved_reset(state, id, target).await.map_err(resume_error)?;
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
                crate::native_create::preserve_private(
                    &mut bound["replica_config"],
                    &current.replica,
                );
            }
            if bound["sink_uri"] == crate::native_create::mask(&current.sink_uri) {
                bound["sink_uri"] = json!(current.sink_uri);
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

// These two native preflight endpoints use RFC errors and full Go JSON binding,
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
    let uri = crate::go_uri::Uri::parse(&format!("/?{}", query.unwrap_or_default()))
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

#[cfg(test)]
include!("inline_tests.rs");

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
        // client-go NewTiKVSnapshot's sanity check panics in this range;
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
    // Native Go defaults pause/create to an empty keyspace. Rust extension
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
mod tests;

#[cfg(test)]
mod cli_keyspace_test;

#[cfg(test)]
mod scoped_gc_test;

#[cfg(test)]
mod gc_ttl_test;

#[cfg(test)]
mod full_uri_error_mask_tests;

#[cfg(test)]
mod pinned_native_config_tests;

#[cfg(test)]
include!("inline_tests_4.rs");

#[cfg(test)]
mod kafka_verification_test;
