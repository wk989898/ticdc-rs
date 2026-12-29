//! Capture-local epoch acknowledgements. Creation gates precede every reply.
use super::*;
use crate::presence::{
    drain::{
        local::{Liveness, Observation},
        Local, Registration, Snapshot,
    },
    Authority, Presence,
};

#[derive(Clone)]
pub(super) struct Service {
    source: u64,
    registration: Authority,
    local: Local,
    maintainers: maintainer::Service,
    dispatchers: crate::dispatcher::Service,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Request {
    source: u64,
    revision: u64,
    coordinator: String,
    coordinator_epoch: u64,
    #[serde(default)]
    stopping: bool,
}

pub(super) struct Session {
    revision: u64,
    pending: BTreeSet<String>,
    cursor: Option<String>,
    acknowledged: BTreeSet<(String, u64)>,
}

#[derive(Deserialize)]
struct Ack {
    observation: Observation,
    maintainers: usize,
    remaining: usize,
}

async fn peer(
    client: &reqwest::Client,
    authority: &Authority,
    snapshot: &Snapshot,
    registration: &Registration,
    stopping: bool,
) -> Result<Ack> {
    let request = Request {
        source: snapshot.source,
        revision: snapshot.revision,
        coordinator: authority.capture_id.clone(),
        coordinator_epoch: authority.coordinator_epoch,
        stopping,
    };
    let response = tokio::time::timeout(Duration::from_secs(4), async {
        let outgoing = client
            .post(
                authority
                    .tls
                    .uri(&registration.address, "/api/rust/captures/drain"),
            )
            .json(&request);
        let response = crate::messaging::command_small(
            outgoing,
            authority,
            &registration.capture,
            "capture/drain",
        )
        .await?;
        ensure!(
            response.status().is_success(),
            "capture drain acknowledgement rejected: {}",
            response.status()
        );
        response.json::<Ack>()
    })
    .await
    .context("capture drain acknowledgement timed out")??;
    let observed = &response.observation;
    ensure!(
        observed.capture == registration.capture
            && observed.registration_epoch == registration.epoch
            && observed.source == snapshot.source
            && observed.drain_revision == snapshot.revision
            && observed.target == snapshot.target
            && response.remaining == observed.admitted.saturating_add(response.maintainers),
        "foreign or stale capture drain acknowledgement"
    );
    if snapshot.permits(&registration.capture) {
        ensure!(
            observed.liveness == Liveness::Running,
            "destination has not cleared its drain liveness"
        );
    } else {
        ensure!(
            snapshot
                .target
                .as_ref()
                .is_some_and(|target| target.registration_epoch == registration.epoch)
                && observed.liveness != Liveness::Running,
            "target has not entered draining"
        );
        if stopping {
            ensure!(
                observed.liveness == Liveness::Stopping,
                "target has not entered stopping"
            );
        }
    }
    Ok(response)
}

async fn observe_peers(
    authority: &Authority,
    snapshot: &Snapshot,
    registrations: &[Registration],
) -> Result<BTreeMap<String, Ack>> {
    let client = authority
        .tls
        .http()
        .connect_timeout(Duration::from_secs(2))
        .build()?;
    let mut acks = BTreeMap::new();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(4);
    for batch in registrations.chunks(8) {
        let mut tasks = tokio::task::JoinSet::new();
        for registration in batch {
            let (client, authority, snapshot, registration) = (
                client.clone(),
                authority.clone(),
                snapshot.clone(),
                registration.clone(),
            );
            tasks.spawn(async move {
                let result = peer(&client, &authority, &snapshot, &registration, false).await;
                (registration.capture, result)
            });
        }
        while let Ok(Some(result)) = tokio::time::timeout_at(deadline, tasks.join_next()).await {
            let (capture, result) = result?;
            match result {
                Ok(ack) => {
                    acks.insert(capture, ack);
                }
                Err(error) => log::debug!("capture drain waiting capture={capture}: {error:#}"),
            }
        }
        if tokio::time::Instant::now() >= deadline {
            break;
        }
    }
    Ok(acks)
}

impl Manager {
    fn drain_session_for(&mut self, snapshot: &Snapshot) -> &mut Session {
        if self
            .drain_session
            .as_ref()
            .is_none_or(|session| session.revision != snapshot.revision)
        {
            self.drain_session = Some(Session {
                revision: snapshot.revision,
                pending: self
                    .manifest
                    .feeds
                    .iter()
                    .filter(|(_, entry)| snapshot.target.is_some() && entry.state == "normal")
                    .map(|(id, _)| id.clone())
                    .collect(),
                cursor: None,
                acknowledged: BTreeSet::new(),
            });
        }
        self.drain_session.as_mut().unwrap()
    }

    async fn drain_peer_observations(
        &mut self,
        authority: &Authority,
        snapshot: &Snapshot,
        registrations: &[Registration],
    ) -> Result<BTreeMap<String, Ack>> {
        let session = self.drain_session_for(snapshot);
        session.acknowledged.retain(|(id, epoch)| {
            registrations
                .iter()
                .any(|r| &r.capture == id && r.epoch == *epoch)
        });
        let pending = registrations
            .iter()
            .filter(|r| {
                !session.acknowledged.contains(&(r.capture.clone(), r.epoch))
                    || snapshot
                        .target
                        .as_ref()
                        .is_some_and(|target| target.capture == r.capture)
            })
            .cloned()
            .collect::<Vec<_>>();
        let acks = observe_peers(authority, snapshot, &pending).await?;
        let session = self.drain_session_for(snapshot);
        for (capture, ack) in &acks {
            session
                .acknowledged
                .insert((capture.clone(), ack.observation.registration_epoch));
        }
        Ok(acks)
    }

    fn missing_drain_acks(&self, registrations: &[Registration]) -> usize {
        registrations.len().saturating_sub(
            self.drain_session
                .as_ref()
                .map_or(0, |session| session.acknowledged.len()),
        )
    }

    async fn drain_pending_feeds(&mut self, snapshot: &Snapshot) -> Result<usize> {
        let target = snapshot
            .target
            .as_ref()
            .context("no active capture drain")?;
        use std::ops::Bound::{Excluded, Included, Unbounded};
        let session = self.drain_session_for(snapshot);
        let mut ids = Vec::new();
        if let Some(cursor) = &session.cursor {
            ids.extend(
                session
                    .pending
                    .range((Excluded(cursor.clone()), Unbounded))
                    .take(32)
                    .cloned(),
            );
            ids.extend(
                session
                    .pending
                    .range((Unbounded, Included(cursor.clone())))
                    .take(32 - ids.len())
                    .cloned(),
            );
        } else {
            ids.extend(session.pending.iter().take(32).cloned());
        }
        let deadline = tokio::time::Instant::now() + Duration::from_secs(1);
        for id in ids {
            if tokio::time::Instant::now() >= deadline {
                break;
            }
            self.drain_session.as_mut().unwrap().cursor = Some(id.clone());
            let ready = tokio::time::timeout_at(deadline, async {
                let Some(entry) = self.manifest.feeds.get(&id) else {
                    return Ok(true);
                };
                if entry.state != "normal" {
                    return Ok(!self.workers.contains_key(&id)
                        && self.coordinator_operations.ticket(&id).is_none());
                }
                if entry.resume.is_some()
                    || entry.draining
                    || self.bootstraps.contains_key(&id)
                    || self.finishing.contains(&id)
                    || self.coordinator_operations.ticket(&id).is_some()
                    || !self
                        .workers
                        .get(&id)
                        .is_some_and(|worker| worker.acknowledged())
                {
                    return Ok(false);
                }
                let Some(placement) = self.placements.get(&id) else {
                    return Ok(false);
                };
                if !placement.work.run || placement.work.target == target.capture {
                    return Ok(false);
                }
                placement.authority.check().await?;
                let feed = self.key(&id);
                let (plan, _) =
                    crate::source::layout::Plan::load(&placement.authority, &feed).await?;
                if plan
                    .tables
                    .values()
                    .flat_map(|layout| &layout.spans)
                    .any(|replica| replica.capture == target.capture)
                {
                    return Ok(false);
                }
                // Blackhole progress and DDL acknowledgement are atomic in
                // its fenced etcd cursor, without a SQL pending_ddl registry.
                if entry.blackhole() {
                    return Ok(true);
                }
                let config = self.config(&id);
                if config.native_sql() {
                    return Ok(crate::catalog::native::pending_ts(&config, &feed)
                        .await?
                        .is_none());
                }
                let mut down = self.connect(&id).await?;
                // A persisted DDL can owe a future PASS while its node has no
                // actor or RPC. Keep the baseline pending until final commit.
                let pending: bool = sqlx::query_scalar(
                    "SELECT EXISTS(SELECT 1 FROM tidb_cdc.pending_ddl WHERE feed=?)",
                )
                .bind(&feed)
                .fetch_one(&mut down)
                .await?;
                down.close().await?;
                Ok::<bool, anyhow::Error>(!pending)
            })
            .await;
            match ready {
                Ok(Ok(true)) => {
                    self.drain_session.as_mut().unwrap().pending.remove(&id);
                }
                Ok(Ok(false)) => {}
                Ok(Err(error)) => log::debug!("capture drain waiting feed={id}: {error:#}"),
                Err(_) => break,
            }
        }
        Ok(self.drain_session.as_ref().unwrap().pending.len())
    }

    async fn poll_capture_drain(
        &mut self,
        requested: &str,
    ) -> std::result::Result<usize, ApiError> {
        let authority = self
            .base
            .authority
            .clone()
            .context("coordinator has no authority")?;
        if requested == authority.capture_id {
            return Err(bad(
                "[CDC:ErrSchedulerRequestFailed]scheduler request failed, cannot drain the owner",
            ));
        }
        let source = self.manifest.binding.cluster_id;
        let registrations = authority.capture_registrations().await?;
        let mut snapshot = authority.drain_target(source).await?;
        let requested_live = registrations.iter().any(|r| r.capture == requested);
        if !requested_live
            && snapshot
                .completed
                .as_ref()
                .is_some_and(|target| target.capture == requested)
        {
            return Ok(0);
        }
        if let Some(active) = snapshot.target.as_ref() {
            let active_live = registrations.iter().any(|r| r.capture == active.capture);
            if !active_live {
                if self.drain_pending_feeds(&snapshot).await? > 0
                    || self.drain_operator_count(&active.capture) > 0
                {
                    return Ok(1);
                }
                snapshot = authority.clear_drain(&snapshot).await?;
                self.drain_session = None;
            } else if active.capture != requested {
                return Ok(1);
            }
        }
        if snapshot.clearing.is_some() {
            self.drain_peer_observations(&authority, &snapshot, &registrations)
                .await?;
            if self.missing_drain_acks(&registrations) > 0
                || authority.capture_registrations().await? != registrations
            {
                return Ok(1);
            }
            snapshot = authority.finish_drain_clear(&snapshot).await?;
            if !requested_live
                && snapshot
                    .completed
                    .as_ref()
                    .is_some_and(|target| target.capture == requested)
            {
                return Ok(0);
            }
        }
        if !requested_live {
            return Err(bad(format!(
                "[CDC:ErrCaptureNotExist]capture not exists, {requested}"
            )));
        }
        snapshot = authority.begin_drain(source, requested).await?;
        self.next_drain_schedule = std::time::Instant::now();
        let pending = self.drain_pending_feeds(&snapshot).await?;
        let operators = self.drain_operator_count(requested);
        let acks = self
            .drain_peer_observations(&authority, &snapshot, &registrations)
            .await?;
        let missing = self.missing_drain_acks(&registrations);
        let Some(target) = acks.get(requested) else {
            return Ok(pending.max(operators).max(missing).max(1));
        };
        let remaining = pending.max(operators).max(target.remaining).max(missing);
        if remaining > 0 {
            return Ok(remaining);
        }
        let registration = registrations
            .iter()
            .find(|r| r.capture == requested)
            .unwrap();
        let client = authority
            .tls
            .http()
            .connect_timeout(Duration::from_secs(2))
            .build()
            .map_err(anyhow::Error::from)?;
        let stopped = match peer(&client, &authority, &snapshot, registration, true).await {
            Ok(ack) => ack,
            Err(error) => {
                log::debug!("capture drain waiting for STOPPING capture={requested}: {error:#}");
                return Ok(1);
            }
        };
        if stopped.remaining != 0
            || authority.capture_registrations().await? != registrations
            || authority.drain_target(source).await?.revision != snapshot.revision
        {
            return Ok(1);
        }
        authority.check().await?;
        Ok(0)
    }

    fn drain_operator_count(&self, target: &str) -> usize {
        self.manifest
            .feeds
            .keys()
            .filter(|id| match self.coordinator_operations.kind(id) {
                Some(coordinator_schedule::Kind::Move {
                    origin,
                    target: destination,
                }) => origin == target || destination == target,
                Some(_) => self
                    .placements
                    .get(*id)
                    .is_some_and(|p| p.work.target == target),
                None => false,
            })
            .count()
    }
}

pub(super) async fn drain(
    State(state): State<Shared>,
    body: Bytes,
) -> std::result::Result<Response, ApiError> {
    let request = crate::config_binding::bind_capture_drain(&body)
        .map_err(|error| bad(format!("[CDC:ErrAPIInvalidParam]{error}")))?;
    let remaining = state
        .lock()
        .await
        .poll_capture_drain(request["capture_id"].as_str().unwrap())
        .await?;
    Ok((
        StatusCode::ACCEPTED,
        Json(json!({"current_table_count":remaining})),
    )
        .into_response())
}

impl Service {
    pub(super) fn new(
        source: u64,
        registration: Authority,
        local: Local,
        maintainers: maintainer::Service,
        dispatchers: crate::dispatcher::Service,
    ) -> Self {
        Self {
            source,
            registration,
            local,
            maintainers,
            dispatchers,
        }
    }

    pub(super) fn router(self) -> Router {
        let local = self.registration.local_capture_id.clone();
        Router::new()
            .route("/api/rust/captures/drain", post(receive))
            .with_state(self)
            .layer(axum::extract::DefaultBodyLimit::max(4096))
            .layer(axum::middleware::from_fn_with_state(
                local,
                crate::messaging::reply,
            ))
    }

    async fn observe(&self, request: Request) -> Result<Value> {
        ensure!(
            request.source == self.source,
            "foreign capture drain source"
        );
        self.registration.check().await?;
        self.registration
            .verify_coordinator(&request.coordinator, request.coordinator_epoch)
            .await?;
        let snapshot = self.registration.drain_target(self.source).await?;
        ensure!(
            snapshot.revision == request.revision,
            "capture drain epoch changed"
        );
        ensure!(
            snapshot
                .target
                .as_ref()
                .is_none_or(|target| target.capture != request.coordinator),
            "draining capture must withdraw from coordinator election"
        );
        self.local.observe(&snapshot)?;
        self.dispatchers.prune_drain_work();
        let maintainers = self.maintainers.drain_remaining().await;
        let observed: Observation = if request.stopping {
            self.local
                .stopping(self.source, snapshot.revision, maintainers)?
        } else {
            self.local.observe(&snapshot)?
        };
        // Read both current fences again after the asynchronous maintainer
        // inventory. A withdrawn leader cannot acknowledge a successor's work.
        self.registration.check().await?;
        self.registration
            .verify_coordinator(&request.coordinator, request.coordinator_epoch)
            .await?;
        ensure!(
            self.registration.drain_target(self.source).await?.revision == snapshot.revision,
            "capture drain changed during acknowledgement"
        );
        Ok(json!({"observation":observed,"maintainers":maintainers,
            "remaining":observed.admitted.saturating_add(maintainers)}))
    }
}

async fn receive(State(service): State<Service>, Json(request): Json<Request>) -> Response {
    match service.observe(request).await {
        Ok(value) => Json(value).into_response(),
        Err(error) => (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({"error":format!("{error:#}")})),
        )
            .into_response(),
    }
}

pub(super) async fn campaign_allowed(
    presence: &Presence,
    source: u64,
    local: &Local,
) -> Result<bool> {
    let snapshot = presence
        .registration()
        .registered_drain_target(source)
        .await?;
    local.observe(&snapshot)?;
    Ok(snapshot.permits(&presence.capture_id))
}

#[cfg(test)]
mod public_tests {
    use super::*;

    struct Peer {
        presence: Presence,
        local: Local,
        address: String,
        router: Router,
        server: Option<JoinHandle<()>>,
        stop: watch::Sender<bool>,
        directory: PathBuf,
    }
    impl Peer {
        async fn new(endpoint: &str, cluster: &str) -> Self {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let address = listener.local_addr().unwrap().to_string();
            let (fatal, failed) = watch::channel(false);
            let presence = Presence::register(endpoint, cluster, &address, fatal)
                .await
                .unwrap();
            let local = Local::new(&presence.registration());
            local
                .observe(&presence.registration().drain_target(7).await.unwrap())
                .unwrap();
            let (manager, _) = super::super::tests::manager();
            let directory = manager.directory.clone();
            let (stop, stopping) = watch::channel(false);
            let maintainers = maintainer::Service::new(
                manager.base.clone(),
                manager.manifest.binding.clone(),
                directory.clone(),
                presence.registration(),
                stopping.clone(),
                failed.clone(),
            )
            .with_drain(local.clone());
            let dispatchers = crate::dispatcher::Service::new(
                manager.base.clone(),
                presence.registration(),
                7,
                directory.clone(),
                stopping,
                failed,
            )
            .with_drain(local.clone());
            let router = Service::new(
                7,
                presence.registration(),
                local.clone(),
                maintainers,
                dispatchers,
            )
            .router();
            // Reserve membership's advertised port until the owner router is ready.
            drop(listener);
            Self {
                presence,
                local,
                address,
                router,
                server: None,
                stop,
                directory,
            }
        }
        async fn serve(&mut self) {
            assert!(self.server.is_none());
            let listener = tokio::net::TcpListener::bind(&self.address).await.unwrap();
            let router = self.router.clone();
            self.server = Some(tokio::spawn(async move {
                axum::serve(listener, router).await.unwrap();
            }));
        }
        async fn disconnect(&mut self) {
            if let Some(server) = self.server.take() {
                server.abort();
                let _ = server.await;
            }
        }
        async fn close(&mut self) {
            self.stop.send_replace(true);
            self.disconnect().await;
            self.presence.close().await;
        }
    }
    impl Drop for Peer {
        fn drop(&mut self) {
            self.stop.send_replace(true);
            if let Some(server) = self.server.take() {
                server.abort();
            }
            let _ = fs::remove_dir_all(&self.directory);
        }
    }

    #[tokio::test]
    #[ignore = "requires BLACKHOLE_TEST_PD pointing to an owned test PD/etcd"]
    async fn native_public_drain_waits_for_every_peer_then_clears_and_accepts_the_next_target() {
        let endpoint = std::env::var("BLACKHOLE_TEST_PD").unwrap();
        let cluster = format!("public-drain-{}", uuid::Uuid::new_v4());
        let mut owner = Peer::new(&endpoint, &cluster).await;
        let mut first = Peer::new(&endpoint, &cluster).await;
        let mut second = Peer::new(&endpoint, &cluster).await;
        assert!(owner.presence.try_lead().await.unwrap());
        let root = owner.presence.authority().unwrap();
        let (mut manager, _) = super::super::tests::manager();
        let manager_dir = manager.directory.clone();
        manager.base.authority = Some(root.clone());
        manager.manifest.binding.cluster_id = 7;
        let state = Arc::new(Mutex::new(manager));
        owner.router = owner.router.clone().merge(
            Router::new()
                .route("/api/v1/captures/drain", axum::routing::put(drain))
                .with_state(state.clone()),
        );
        owner.serve().await;
        first.serve().await;
        second.serve().await;
        let client = reqwest::Client::builder()
            .timeout(Duration::from_secs(10))
            .build()
            .unwrap();
        async fn request(
            client: &reqwest::Client,
            address: &str,
            target: &str,
        ) -> (StatusCode, Value) {
            let response = client
                .put(format!("http://{address}/api/v1/captures/drain"))
                .json(&json!({"capture_id":target}))
                .send()
                .await
                .unwrap();
            (response.status(), response.json().await.unwrap())
        }
        let rejected = request(&client, &owner.address, &owner.presence.capture_id).await;
        assert_eq!(rejected.0, StatusCode::BAD_REQUEST);
        assert_eq!(rejected.1["error_code"], "CDC:ErrSchedulerRequestFailed");
        for body in [
            format!(r#"{{"capture_id":"{}"}}"#, owner.presence.capture_id),
            format!(
                r#"{{"capture_id":"absent","CAPTURE_ID":"{}","ignored":{{}}}} trailing"#,
                owner.presence.capture_id
            ),
        ] {
            let response = client
                .put(format!("http://{}/api/v1/captures/drain", owner.address))
                .body(body)
                .send()
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::BAD_REQUEST);
            assert_eq!(
                response.json::<Value>().await.unwrap()["error_code"],
                "CDC:ErrSchedulerRequestFailed"
            );
        }
        for body in ["null", r#"{"capture_id":null}"#, "{}"] {
            let response = client
                .put(format!("http://{}/api/v1/captures/drain", owner.address))
                .body(body)
                .send()
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::BAD_REQUEST);
            assert_eq!(
                response.json::<Value>().await.unwrap()["error_code"],
                "CDC:ErrCaptureNotExist"
            );
        }
        let missing = request(&client, &owner.address, "absent").await;
        assert_eq!(missing.0, StatusCode::BAD_REQUEST);
        assert_eq!(missing.1["error_code"], "CDC:ErrCaptureNotExist");
        second.disconnect().await;
        let creation = first.local.enter(7).unwrap();
        let pending = request(&client, &owner.address, &first.presence.capture_id).await;
        assert_eq!(pending.0, StatusCode::ACCEPTED);
        assert!(pending.1["current_table_count"].as_u64().unwrap() > 0);
        let other = request(&client, &owner.address, &second.presence.capture_id).await;
        assert_eq!(other.0, StatusCode::ACCEPTED);
        assert!(other.1["current_table_count"].as_u64().unwrap() > 0);
        drop(creation);
        let unacknowledged = request(&client, &owner.address, &first.presence.capture_id).await;
        assert_eq!(unacknowledged.0, StatusCode::ACCEPTED);
        assert!(unacknowledged.1["current_table_count"].as_u64().unwrap() > 0);
        assert_eq!(
            first
                .local
                .observe(&root.drain_target(7).await.unwrap())
                .unwrap()
                .liveness,
            Liveness::Draining
        );
        second.serve().await;
        let complete = request(&client, &owner.address, &first.presence.capture_id).await;
        assert_eq!(complete.0, StatusCode::ACCEPTED);
        assert_eq!(complete.1["current_table_count"], 0);
        assert!(first.local.enter_existing(7).is_err());
        assert_eq!(
            request(&client, &owner.address, &first.presence.capture_id)
                .await
                .1["current_table_count"],
            0
        );
        first.close().await;
        assert_eq!(
            request(&client, &owner.address, &first.presence.capture_id)
                .await
                .1["current_table_count"],
            0
        );
        let cleared = root.drain_target(7).await.unwrap();
        assert!(cleared.target.is_none() && cleared.clearing.is_none());
        assert_eq!(
            cleared.completed.unwrap().capture,
            first.presence.capture_id
        );
        let next = request(&client, &owner.address, &second.presence.capture_id).await;
        assert_eq!(next.0, StatusCode::ACCEPTED);
        assert_eq!(next.1["current_table_count"], 0);
        assert!(second.local.enter_existing(7).is_err());
        second.close().await;
        owner.close().await;
        drop(state);
        fs::remove_dir_all(manager_dir).unwrap();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tower::ServiceExt;

    #[tokio::test]
    #[ignore = "requires BLACKHOLE_TEST_PD pointing to an owned test PD/etcd"]
    async fn native_capture_drain_rpc_waits_for_admitted_work_and_fences_stale_commands() {
        let endpoint = std::env::var("BLACKHOLE_TEST_PD").unwrap();
        let cluster = format!("capture-drain-rpc-{}", uuid::Uuid::new_v4());
        let (fatal_a, _failed_a) = watch::channel(false);
        let (fatal_b, failed_b) = watch::channel(false);
        let mut owner = Presence::register(&endpoint, &cluster, "127.0.0.1:1", fatal_a)
            .await
            .unwrap();
        let mut worker = Presence::register(&endpoint, &cluster, "127.0.0.1:2", fatal_b)
            .await
            .unwrap();
        assert!(owner.try_lead().await.unwrap());
        let root = owner.authority().unwrap();
        let local = Local::new(&worker.registration());
        local.observe(&root.drain_target(7).await.unwrap()).unwrap();
        let creation = local.enter(7).unwrap();
        let (manager, _) = super::super::tests::manager();
        let directory = manager.directory.clone();
        let (stop, stopping) = watch::channel(false);
        let maintainers = maintainer::Service::new(
            manager.base.clone(),
            manager.manifest.binding.clone(),
            directory.clone(),
            worker.registration(),
            stopping.clone(),
            failed_b.clone(),
        )
        .with_drain(local.clone());
        let dispatchers = crate::dispatcher::Service::new(
            manager.base.clone(),
            worker.registration(),
            7,
            directory.clone(),
            stopping,
            failed_b,
        )
        .with_drain(local.clone());
        let service = Service::new(
            7,
            worker.registration(),
            local.clone(),
            maintainers,
            dispatchers,
        );
        let active = root.begin_drain(7, &worker.capture_id).await.unwrap();
        assert!(!campaign_allowed(&worker, 7, &local).await.unwrap());
        worker.withdraw_candidate().await.unwrap();
        worker.registration().check().await.unwrap();
        root.check().await.unwrap();
        async fn call(
            service: &Service,
            root: &Authority,
            revision: u64,
            stopping: bool,
            source: u64,
        ) -> (StatusCode, Value) {
            let body = json!({"source":source,"revision":revision,"coordinator":root.capture_id,
                "coordinator_epoch":root.coordinator_epoch,"stopping":stopping});
            let response = service
                .clone()
                .router()
                .oneshot(
                    axum::http::Request::builder()
                        .method("POST")
                        .uri("/api/rust/captures/drain")
                        .header("content-type", "application/json")
                        .body(axum::body::Body::from(serde_json::to_vec(&body).unwrap()))
                        .unwrap(),
                )
                .await
                .unwrap();
            let status = response.status();
            let bytes = axum::body::to_bytes(response.into_body(), 65536)
                .await
                .unwrap();
            (status, serde_json::from_slice(&bytes).unwrap())
        }
        let (status, observed) = call(&service, &root, active.revision, false, 7).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(observed["remaining"], 1);
        assert_eq!(observed["observation"]["liveness"], "draining");
        assert_eq!(
            call(&service, &root, active.revision, true, 7).await.0,
            StatusCode::SERVICE_UNAVAILABLE
        );
        assert_eq!(
            call(&service, &root, active.revision, false, 8).await.0,
            StatusCode::SERVICE_UNAVAILABLE
        );
        drop(creation);
        let (status, observed) = call(&service, &root, active.revision, true, 7).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(observed["remaining"], 0);
        assert_eq!(observed["observation"]["liveness"], "stopping");
        assert!(local.enter_existing(7).is_err());
        let clear = root.clear_drain(&active).await.unwrap();
        assert_eq!(
            call(&service, &root, active.revision, true, 7).await.0,
            StatusCode::SERVICE_UNAVAILABLE
        );
        assert_eq!(
            call(&service, &root, clear.revision, false, 7).await.0,
            StatusCode::OK
        );
        assert!(local.enter(7).is_ok());
        assert!(campaign_allowed(&worker, 7, &local).await.unwrap());
        assert!(!worker.try_lead().await.unwrap());
        stop.send_replace(true);
        drop(service);
        drop(manager);
        worker.close().await;
        owner.close().await;
        fs::remove_dir_all(directory).unwrap();
    }
}
