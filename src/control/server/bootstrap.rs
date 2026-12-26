//! A failed schema bootstrap remains a read-only participant until its
//! coordinator sends stop. Peer replies and schema retries cannot acknowledge data.
use super::*;
use axum::extract::State;
use std::sync::Mutex as StdMutex;

pub(super) mod normal;

const PATH: &str = "/api/rust/bootstrap";
const STOP_POINT: &str = "ticdc-rs/coordinator/BlockBeforeStopChangefeed";

pub(super) fn schema_failure(error: &anyhow::Error) -> bool {
    error.is::<crate::catalog::SnapshotLostByGc>()
        || error
            .downcast_ref::<maintainer::Failed>()
            .is_some_and(|e| e.code == "CDC:ErrSnapshotLostByGC")
}

fn key(feed: &str) -> String {
    format!("{feed}/bootstrap")
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Work {
    active: bool,
    feed: String,
    binding: Binding,
    controller: String,
    coordinator: String,
    epoch: u64,
    maintainer: String,
    entry: Entry,
    checkpoint: u64,
}

#[derive(Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
struct Request {
    feed: String,
    revision: u64,
    round: u64,
    schema: bool,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Reply {
    request: Request,
    source: u64,
    epoch: u64,
    capture: String,
    snapshot: Value,
    schema: Option<Value>,
}

fn validate(work: &Work, request: &Request, capture: &str, reply: &Reply) -> Result<()> {
    ensure!(
        reply.request == *request
            && reply.source == work.binding.cluster_id
            && reply.epoch == work.epoch
            && reply.capture == capture
            && reply.snapshot["capture_id"] == capture,
        "stale or foreign bootstrap response"
    );
    for kind in ["items", "spans"] {
        let records = reply.snapshot[kind]
            .as_array()
            .context("invalid dispatcher snapshot")?;
        ensure!(
            records.iter().all(|v| v["feed"] == work.feed),
            "foreign feed in bootstrap response"
        );
    }
    ensure!(
        request.schema == reply.schema.is_some(),
        "bootstrap response kind changed"
    );
    Ok(())
}

#[derive(Clone)]
pub(super) struct Service {
    base: Config,
    binding: Binding,
    registration: crate::presence::Authority,
    dispatchers: crate::dispatcher::Service,
    stopped: watch::Receiver<bool>,
    failed: watch::Receiver<bool>,
}
impl Service {
    pub(super) fn new(
        base: Config,
        binding: Binding,
        registration: crate::presence::Authority,
        dispatchers: crate::dispatcher::Service,
        stopped: watch::Receiver<bool>,
        failed: watch::Receiver<bool>,
    ) -> Self {
        Self {
            base,
            binding,
            registration,
            dispatchers,
            stopped,
            failed,
        }
    }
    pub(super) fn router(self) -> Router {
        let local = self.registration.local_capture_id.clone();
        Router::new()
            .route(PATH, post(serve))
            .route(normal::PATH, post(normal::serve))
            .layer(axum::extract::DefaultBodyLimit::max(1 << 20))
            .with_state(self)
            .layer(axum::middleware::from_fn_with_state(
                local,
                crate::messaging::reply,
            ))
    }
    async fn reply(&self, request: Request) -> Result<Reply> {
        self.registration.check().await?;
        let (bytes, revision) = self
            .registration
            .assignment(&key(&request.feed))
            .await?
            .context("bootstrap assignment absent")?;
        ensure!(
            revision == request.revision && request.round > 0,
            "bootstrap assignment changed"
        );
        let work: Work = serde_json::from_slice(&bytes)?;
        ensure!(
            work.active
                && work.binding == self.binding
                && work.checkpoint > 0
                && work.entry.state == "failed"
                && work.entry.filter.is_some()
                && work.feed == request.feed
                && work.feed
                    == work
                        .entry
                        .runtime_key(self.binding.cluster_id, &work.controller),
            "invalid failed-bootstrap assignment"
        );
        let authority = self
            .registration
            .assigned(&key(&request.feed), revision, &work.coordinator, work.epoch)
            .await?;
        let snapshot = self.dispatchers.bootstrap_snapshot(&work.feed);
        let schema = if request.schema {
            ensure!(
                work.maintainer == self.registration.capture_id,
                "schema retry reached another maintainer"
            );
            let mut base = self.base.clone();
            base.authority = Some(authority.clone());
            let config = maintainer::project(base, &work.entry);
            let result = async {
                let catalog = if config.native_sql() {
                    crate::catalog::native::physical_catalog(&config, &work.feed, work.checkpoint).await?
                } else {
                    let mut down = crate::sql_sink::connect(&config.downstream).await?;
                    let result = crate::catalog::physical_catalog(&mut down, &work.feed, work.checkpoint).await;
                    let closed = down.close().await;
                    let catalog = result?;
                    closed?;
                    catalog
                };
                use sha2::{Digest, Sha256};
                Ok::<_, anyhow::Error>(json!({"tables":catalog.tables.len(),
                    "catalog_sha256":format!("{:x}", Sha256::digest(serde_json::to_vec(&catalog)?))}))
            }.await;
            Some(match result {
                Ok(catalog) => json!({"ok":true,"catalog":catalog}),
                Err(error) => {
                    json!({"ok":false,"code":if error.is::<crate::catalog::SnapshotLostByGc>() {
                    "CDC:ErrSnapshotLostByGC" } else { "CDC:ErrRustBootstrapFailed" },"message":format!("{error:#}")})
                }
            })
        } else {
            None
        };
        authority.check().await?;
        Ok(Reply {
            request,
            source: self.binding.cluster_id,
            epoch: work.epoch,
            capture: self.registration.capture_id.clone(),
            snapshot,
            schema,
        })
    }
}
async fn serve(State(service): State<Service>, Json(request): Json<Request>) -> Response {
    let mut stopped = service.stopped.clone();
    let mut failed = service.failed.clone();
    let result = tokio::select! { biased;
        _=crate::presence::fenced(&mut stopped)=>Err(anyhow::anyhow!("capture stopping")),
        _=crate::presence::fenced(&mut failed)=>Err(anyhow::anyhow!("capture fenced")),
        result=service.reply(request)=>result,
    };
    match result {
        Ok(reply) => Json(reply).into_response(),
        Err(error) => (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({"error":format!("{error:#}")})),
        )
            .into_response(),
    }
}

pub(super) struct Task {
    revision: u64,
    stop: watch::Sender<bool>,
    handle: Option<JoinHandle<()>>,
    status: Arc<StdMutex<Value>>,
}
impl Task {
    async fn join(&mut self) {
        self.stop.send_replace(true);
        if let Some(handle) = self.handle.as_mut() {
            let result = handle.await;
            self.handle = None;
            if let Err(error) = result {
                log::warn!("joining failed-bootstrap observer: {error}");
            }
        }
    }
    pub(super) async fn close(mut self) {
        self.join().await;
    }
}
impl Drop for Task {
    fn drop(&mut self) {
        if let Some(handle) = &self.handle {
            handle.abort();
        }
    }
}

async fn call(
    client: &reqwest::Client,
    authority: &crate::presence::Authority,
    address: &str,
    target: &str,
    request: &Request,
) -> Result<Reply> {
    let response = crate::messaging::command(
        client.post(authority.tls.uri(address, PATH)).json(request),
        authority,
        target,
        "bootstrap/report",
    )
    .await?;
    ensure!(
        response.status().is_success(),
        "bootstrap peer returned {}",
        response.status()
    );
    let bytes = response.bytes();
    ensure!(
        bytes.len() <= 16 << 20,
        "bootstrap response exceeds size limit"
    );
    Ok(serde_json::from_slice(bytes)?)
}

async fn observe(
    work: &Work,
    revision: u64,
    authority: &crate::presence::Authority,
    status: &Arc<StdMutex<Value>>,
    mut members: Vec<(String, String)>,
) -> Result<()> {
    let client = authority
        .tls
        .http()
        .connect_timeout(Duration::from_secs(2))
        .timeout(Duration::from_secs(4))
        .redirect(reqwest::redirect::Policy::none())
        .build()?;
    let mut round = 0u64;
    let mut pending = false;
    loop {
        tokio::time::sleep(Duration::from_millis(500)).await;
        let current = authority.captures().await?;
        if current != members {
            round += 1;
            log::info!("maintainer node changed changefeedID={} round={round} prior={members:?} current={current:?}", work.entry.id);
            members = current;
            pending = true;
            let mut state = status.lock().unwrap();
            state["round"] = json!(round);
            state["members"] = json!(members);
            state["responses"] = json!({});
            state["complete"] = json!(false);
        }
        if !pending {
            continue;
        }
        let request = Request {
            feed: work.feed.clone(),
            revision,
            round,
            schema: false,
        };
        let mut replies = BTreeMap::new();
        for (capture, address) in &members {
            let result = async {
                let reply = call(&client, authority, address, capture, &request).await?;
                validate(work, &request, capture, &reply)?;
                authority.check().await?;
                Ok::<_, anyhow::Error>(reply)
            }
            .await;
            match result {
                Ok(reply) => {
                    log::info!("maintainer received bootstrap response changefeedID={} sourceNodeID={capture} round={round}", work.entry.id);
                    replies.insert(capture.clone(), reply);
                }
                Err(error) => {
                    status.lock().unwrap()["retry_error"] = json!(format!("{error:#}"));
                }
            }
        }
        // Reject a completed HTTP batch if membership changed while it ran.
        if authority.captures().await? != members || replies.len() != members.len() {
            continue;
        }
        let Some((_, address)) = members.iter().find(|(id, _)| id == &work.maintainer) else {
            continue;
        };
        let request = Request {
            schema: true,
            ..request
        };
        let schema = async {
            let reply = call(&client, authority, address, &work.maintainer, &request).await?;
            validate(work, &request, &work.maintainer, &reply)?;
            authority.check().await?;
            ensure!(
                authority.captures().await? == members,
                "bootstrap membership changed during schema retry"
            );
            Ok::<_, anyhow::Error>(reply.schema.unwrap())
        }
        .await;
        match schema {
            Ok(schema) => {
                if schema["ok"] == false {
                    log::warn!(
                        "bootstrap schema retry failed changefeed={} round={round} result={schema}",
                        work.entry.id
                    );
                }
                let mut state = status.lock().unwrap();
                state["responses"] = json!(replies);
                state["schema_retry"] = schema;
                state["complete"] = json!(true);
                state["retry_error"] = Value::Null;
                pending = false;
                drop(state);
                for (capture, reply) in &replies {
                    let spans = reply.snapshot["spans"].as_array().unwrap().len();
                    log::info!("handle bootstrap response changefeed={} nodeID={capture} checkpointTs={} spanCount={spans} round={round}", work.entry.id, work.checkpoint);
                }
            }
            Err(error) => status.lock().unwrap()["retry_error"] = json!(format!("{error:#}")),
        }
    }
}

impl Manager {
    pub(super) async fn bootstrap_checkpoint(&self, id: &str) -> Result<u64> {
        let entry = &self.manifest.feeds[id];
        let seed = entry
            .checkpoint_override
            .or(entry.start_ts)
            .context("bootstrap start timestamp absent")?;
        let config = maintainer::project(self.base.clone(), entry);
        if config.native_sql() {
            let feed = self.key(id);
            let barrier = crate::catalog::native::barrier(&config, &feed)
                .await?
                .unwrap_or(seed);
            return config.recovery_checkpoint(&feed, barrier).await;
        }
        Ok(self.info(id).await?["checkpoint_tso"]
            .as_u64()
            .filter(|ts| *ts > 0)
            .unwrap_or(seed))
    }

    pub(super) async fn retain_bootstrap(
        &mut self,
        id: &str,
        maintainer: String,
        members: Vec<(String, String)>,
        checkpoint: u64,
    ) -> Result<()> {
        self.cancel_bootstrap(id).await?;
        let coordinator = self
            .base
            .authority
            .as_ref()
            .context("bootstrap coordinator absent")?;
        let feed = self.key(id);
        let work = Work {
            active: true,
            feed: feed.clone(),
            binding: self.manifest.binding.clone(),
            controller: self.manifest.controller_id.clone(),
            coordinator: coordinator.capture_id.clone(),
            epoch: coordinator.coordinator_epoch,
            maintainer,
            entry: self.manifest.feeds[id].clone(),
            checkpoint,
        };
        let authority = coordinator
            .assign(
                &key(&feed),
                serde_json::to_vec(&work)?,
                &coordinator.capture_id,
            )
            .await?;
        let revision = authority.epoch;
        let status = Arc::new(StdMutex::new(
            json!({"feed":feed,"revision":revision,"epoch":work.epoch,
            "checkpoint":checkpoint,"error":work.entry.last_error,"members":members,"responses":{},"round":0,"complete":false}),
        ));
        let current = status.clone();
        let (stop, mut stopping) = watch::channel(false);
        let mut failed = self.fatal.subscribe();
        let handle = tokio::spawn(async move {
            let result = tokio::select! { biased;
                _=crate::presence::fenced(&mut stopping)=>Ok(()),
                _=crate::presence::fenced(&mut failed)=>Ok(()),
                _=crate::failpoints::value(STOP_POINT)=>Ok(()),
                result=observe(&work,revision,&authority,&current,members)=>result,
            };
            current.lock().unwrap()["closed"] = json!(true);
            if let Err(error) = result {
                log::warn!("failed bootstrap observer stopped: {error:#}");
            }
        });
        self.bootstraps.insert(
            id.into(),
            Task {
                revision,
                stop,
                handle: Some(handle),
                status,
            },
        );
        Ok(())
    }
    pub(super) async fn cancel_bootstrap(&mut self, id: &str) -> Result<()> {
        let Some(task) = self.bootstraps.get_mut(id) else {
            return Ok(());
        };
        let revision = task.revision;
        task.join().await;
        let Some(authority) = &self.base.authority else {
            self.bootstraps.remove(id);
            return Ok(());
        };
        let key = key(&self.key(id));
        if let Some((value, actual)) = authority.assignment(&key).await? {
            if actual == revision {
                let mut work: Work = serde_json::from_slice(&value)?;
                ensure!(
                    work.coordinator == authority.capture_id
                        && work.epoch == authority.coordinator_epoch,
                    "bootstrap coordinator changed before stop"
                );
                work.active = false;
                authority
                    .assign(&key, serde_json::to_vec(&work)?, &authority.capture_id)
                    .await?;
            }
        }
        self.bootstraps.remove(id);
        Ok(())
    }
    pub(super) async fn prune_bootstraps(&mut self) -> Result<()> {
        let done = self
            .bootstraps
            .iter()
            .filter(|(_, task)| task.handle.as_ref().is_none_or(|h| h.is_finished()))
            .map(|(id, _)| id.clone())
            .collect::<Vec<_>>();
        for id in done {
            self.cancel_bootstrap(&id).await?;
        }
        Ok(())
    }
}
pub(super) async fn list(State(state): State<Shared>) -> Json<Value> {
    let manager = state.lock().await;
    Json(
        json!({"items":manager.bootstraps.iter().map(|(id,t)|json!({"id":id,"status":t.status.lock().unwrap().clone()})).collect::<Vec<_>>() }),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    #[ignore = "requires BLACKHOLE_TEST_PD pointing to an owned test PD/etcd"]
    async fn versioned_catalog_recovers_bootstrap_progress_without_schema_replay() -> Result<()> {
        use crate::presence::{Presence, SchemaRecord};
        let (mut manager, _rx) = super::super::tests::manager();
        let directory = manager.directory.clone();
        let endpoint = std::env::var("BLACKHOLE_TEST_PD")?;
        let cluster = format!("bootstrap-{}", uuid::Uuid::new_v4());
        let mut presence =
            Presence::register(&endpoint, &cluster, &manager.address, manager.fatal.clone())
                .await?;
        assert!(presence.try_lead().await?);
        let owner = presence.authority()?;
        manager.base.authority = Some(owner.clone());
        let mut entry: Entry = serde_json::from_value(json!({"id":"test","table":"test.items",
            "snapshot":false,"start_ts":5,"checkpoint_override":10,"batch_size":8,"state":"failed","error":"GC"}))?;
        entry.native = Some(crate::native_create::Feed {
            ordered_transactions: false,
            sink_uri: "mysql://root@target:3306".into(),
            downstream: Some("mysql://root@target:3306".into()),
            replica: crate::config_binding::replica_defaults(),
            created_at: "2026-11-18T00:00:00Z".into(),
            gid: crate::native_create::Gid::new(),
            epoch: None,
            creator_version: None,
        });
        manager.manifest.feeds.insert("test".into(), entry);
        let feed = manager.key("test");
        let config = manager.config("test");
        let progress = config.sql_progress.as_ref().unwrap();
        let mut store = owner.checkpoint_store(&progress.catalog_key(&feed));
        assert_eq!(manager.bootstrap_checkpoint("test").await?, 10);
        // A valid head with deliberately absent chunks. A full read must fail.
        let mut head = b"TSCH\x02".to_vec();
        head.extend(crate::catalog::native::encode_snapshot(&json!({
            "ts":20, "versions":[{"ts":20,"snapshot":true,"data":SchemaRecord::new(0,b"missing")}]
        }))?);
        store.commit(head).await?;
        assert!(crate::catalog::native::read(&config, &feed).await.is_err());
        assert_eq!(manager.bootstrap_checkpoint("test").await?, 20);
        let mut cp = manager.progress_store("test").unwrap();
        cp.commit(serde_json::to_vec(
            &json!({"identity":progress::identity(&manager.manifest.feeds["test"]),
            "checkpoint":30}),
        )?)
        .await?;
        assert_eq!(manager.bootstrap_checkpoint("test").await?, 30);
        store.commit(b"corrupt".to_vec()).await?;
        assert!(manager.bootstrap_checkpoint("test").await.is_err());
        store.clear().await?;
        cp.clear().await?;
        presence.close().await;
        drop(manager);
        fs::remove_dir_all(directory)?;
        Ok(())
    }

    #[tokio::test]
    async fn cancelled_stop_retains_the_observer_join_until_it_can_be_retried() {
        let (stop, receiver) = watch::channel(false);
        let finished = Arc::new(tokio::sync::Notify::new());
        let child = finished.clone();
        let mut task = Task {
            revision: 9,
            stop,
            handle: Some(tokio::spawn(async move {
                child.notified().await;
            })),
            status: Arc::new(StdMutex::new(Value::Null)),
        };
        assert!(tokio::time::timeout(Duration::from_millis(20), task.join())
            .await
            .is_err());
        assert!(*receiver.borrow() && task.handle.is_some());
        finished.notify_one();
        task.join().await;
        assert!(task.handle.is_none());
        task.join().await;
    }

    #[test]
    fn bootstrap_replies_are_bound_to_the_capture_round_and_feed() {
        let work = Work {
            active: true,
            feed: "7:managed:controller:test".into(),
            binding: Binding {
                kernel: crate::kernel::Kind::Classic,
                upstream: "u".into(),
                downstream: "d".into(),
                pd: "p".into(),
                status: "s".into(),
                cluster_id: 7,
                cdc_cluster_id: "default".into(),
            },
            controller: "controller".into(),
            coordinator: "owner".into(),
            epoch: 3,
            maintainer: "a".into(),
            checkpoint: 50,
            entry: serde_json::from_value(json!({"id":"test","table":"","snapshot":false,
                "batch_size":16,"state":"failed","error":"GC"}))
            .unwrap(),
        };
        let request = Request {
            feed: work.feed.clone(),
            revision: 9,
            round: 1,
            schema: false,
        };
        let reply = Reply {
            request: request.clone(),
            source: 7,
            epoch: 3,
            capture: "a".into(),
            snapshot: json!({"capture_id":"a","items":[],"spans":[]}),
            schema: None,
        };
        validate(&work, &request, "a", &reply).unwrap();
        let mut stale = reply.clone();
        stale.request.round += 1;
        assert!(validate(&work, &request, "a", &stale).is_err());
        stale = reply.clone();
        stale.request.revision += 1;
        assert!(validate(&work, &request, "a", &stale).is_err());
        stale = reply.clone();
        stale.epoch += 1;
        assert!(validate(&work, &request, "a", &stale).is_err());
        stale = reply.clone();
        stale.source += 1;
        assert!(validate(&work, &request, "a", &stale).is_err());
        assert!(validate(&work, &request, "b", &reply).is_err());
        stale = reply.clone();
        stale.snapshot["capture_id"] = json!("b");
        assert!(validate(&work, &request, "a", &stale).is_err());
        stale = reply.clone();
        stale.snapshot["spans"] = json!([{"feed":"other","checkpoint":500}]);
        assert!(validate(&work, &request, "a", &stale).is_err());
        stale = reply;
        stale.schema = Some(json!({"ok":true}));
        assert!(validate(&work, &request, "a", &stale).is_err());
    }
}
