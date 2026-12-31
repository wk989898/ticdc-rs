//! A capture keeps its registration while waiting for coordinator election.
//! Only the elected capture owns a manager; coordinator-owned traffic is streamed
//! to the coordinator without retrying an uncertain mutating request.
use super::*;
use axum::{
    body::Body,
    extract::Request,
    http::{header, HeaderMap},
    routing::any,
};
use tokio::sync::{mpsc, oneshot};
use tower::ServiceExt;

#[derive(Clone)]
struct ElectedRoutes {
    router: Router,
    epoch: u64,
    manager: Option<Shared>,
}
struct ResignRequest {
    epoch: u64,
    accepted: oneshot::Sender<()>,
    reply: oneshot::Sender<Result<()>>,
}
impl ResignRequest {
    fn accept(self, epoch: u64) -> Option<oneshot::Sender<Result<()>>> {
        let Self {
            epoch: requested,
            accepted,
            reply,
        } = self;
        if requested == epoch && accepted.send(()).is_ok() {
            Some(reply)
        } else {
            let _ = reply.send(Err(anyhow::anyhow!(
                "coordinator changed before resignation"
            )));
            None
        }
    }
}

#[derive(Clone)]
struct Node {
    kernel: crate::kernel::Kind,
    scope_pd: Option<Pd>,
    tls: crate::tls::Transport,
    routes: watch::Receiver<Option<ElectedRoutes>>,
    resign: mpsc::Sender<ResignRequest>,
    failed: watch::Receiver<bool>,
    etcd: crate::etcdserverpb::kv_client::KvClient<tonic::transport::Channel>,
    capture: String,
    cluster: String,
    source: u64,
    client: reqwest::Client,
    security: crate::api_auth::Policy,
}
// During PD loss, a fenced capture may still explain the failure while its
// network service drains. This grants no read of changefeed state or authority.
#[derive(Clone)]
struct HttpFence {
    tls: crate::tls::Transport,
    failed: watch::Receiver<bool>,
    pd: String,
    source: u64,
}
async fn fence_http(
    State(fence): State<HttpFence>,
    request: Request,
    next: axum::middleware::Next,
) -> Response {
    let failed = *fence.failed.borrow();
    let diagnostic = request.method() == axum::http::Method::GET
        && request
            .uri()
            .path()
            .strip_prefix("/api/v2/changefeeds/")
            .and_then(|path| path.strip_suffix("/synced"))
            .is_some_and(crate::native_create::valid_id);
    if failed
        && diagnostic
        && super::synced::clock(&fence.pd, fence.source, &fence.tls)
            .await
            .is_err()
    {
        return super::synced::pd_error().into_response();
    }
    super::fence_requests(State(fence.failed), request, next).await
}

fn strip_hop_headers(headers: &mut HeaderMap) {
    let nominated = headers
        .get_all(header::CONNECTION)
        .iter()
        .filter_map(|h| h.to_str().ok())
        .flat_map(|s| s.split(','))
        .map(|s| s.trim().to_owned())
        .collect::<Vec<_>>();
    for name in nominated {
        headers.remove(name);
    }
    for name in [
        "connection",
        "keep-alive",
        "proxy-connection",
        "proxy-authenticate",
        "proxy-authorization",
        "te",
        "trailer",
        "transfer-encoding",
        "upgrade",
    ] {
        headers.remove(name);
    }
}
// Classic TiCDC always resolves native APIs in the default keyspace. Keep
// forwarding byte-for-byte; remove only this ignored selector at the owner.
fn classic_query(request: &mut Request) -> Result<()> {
    if !request.uri().path().starts_with("/api/v2/") {
        return Ok(());
    }
    let Some(query) = request.uri().query() else {
        return Ok(());
    };
    let fields = query.split('&').collect::<Vec<_>>();
    let kept = fields
        .iter()
        .copied()
        .filter(|field| {
            let key = field.split('=').next().unwrap();
            percent_encoding::percent_decode_str(key).collect::<Vec<_>>() != b"keyspace"
        })
        .collect::<Vec<_>>();
    if kept.len() != fields.len() {
        let query = kept.join("&");
        let path = if query.is_empty() {
            request.uri().path().to_owned()
        } else {
            format!("{}?{query}", request.uri().path())
        };
        *request.uri_mut() = path.parse().context("invalid classic request URI")?;
    }
    Ok(())
}

// QueryTso is capture-local in native TiCDC. The outer capture fence still
// rejects it after registration loss, independently of coordinator epochs.
fn capture_routes(state: Observation) -> Router {
    Router::new()
        .route("/api/v2/tso", axum::routing::post(tso).with_state(state))
        .route(
            "/api/v2/log/redact",
            axum::routing::post(set_redact_mode).layer(axum::extract::DefaultBodyLimit::disable()),
        )
}

// Only a request accepted by this epoch may outlive withdrawal of its routes.
// Pending sends and queued requests must not wait for follower/recovery loops.
async fn request_resignation(node: &Node, epoch: u64) -> std::result::Result<(), ApiError> {
    let unavailable = || {
        ApiError(
            StatusCode::SERVICE_UNAVAILABLE,
            "coordinator changed before resignation".into(),
        )
    };
    let (accepted, acceptance) = oneshot::channel();
    let (reply, finished) = oneshot::channel();
    let retired = async {
        let mut routes = node.routes.clone();
        loop {
            if routes
                .borrow_and_update()
                .as_ref()
                .map(|routes| routes.epoch)
                != Some(epoch)
            {
                return;
            }
            if routes.changed().await.is_err() {
                return;
            }
        }
    };
    tokio::pin!(retired);
    tokio::select! { biased;
        _ = &mut retired => return Err(unavailable()),
        sent = node.resign.send(ResignRequest { epoch, accepted, reply }) => sent.map_err(|_|unavailable())?,
    }
    tokio::select! { biased;
        // Acceptance is published before the lifecycle withdraws routes.
        // Prefer it if both signals are ready, then await the actual drain.
        accepted = acceptance => accepted.map_err(|_|unavailable())?,
        _ = &mut retired => return Err(unavailable()),
    }
    finished
        .await
        .map_err(|_| unavailable())?
        .map_err(ApiError::from)
}

async fn dispatch(State(mut node): State<Node>, request: Request) -> Response {
    match dispatch_inner(&mut node, request).await {
        Ok(response) => response,
        Err(error) => error.into_response(),
    }
}
async fn dispatch_inner(
    node: &mut Node,
    mut request: Request,
) -> std::result::Result<Response, ApiError> {
    if *node.failed.borrow() {
        return Err(ApiError(
            StatusCode::SERVICE_UNAVAILABLE,
            "capture is fenced".into(),
        ));
    }
    let routes = node.routes.borrow().clone();
    if matches!(request.uri().path(), "/api/v2/status" | "/status") {
        if request.method() != axum::http::Method::GET
            && request.method() != axum::http::Method::HEAD
        {
            return Ok((
                StatusCode::METHOD_NOT_ALLOWED,
                [(header::ALLOW, "GET,HEAD")],
            )
                .into_response());
        }
        let status = json!({"version":crate::native_create::VERSION,"git_hash":null,"pid":std::process::id(),"is_owner":routes.is_some(),"source_cluster_id":node.source});
        return Ok((
            [(header::CONTENT_TYPE, "application/json")],
            serde_json::to_string_pretty(&status).map_err(anyhow::Error::from)?,
        )
            .into_response());
    }
    if let Some(routes) = routes {
        let selected = if node.kernel.classic() {
            None
        } else {
            api_scope::select(
                node.kernel,
                node.scope_pd.as_ref().context("missing node PD binding")?,
                request.method(),
                request.uri(),
            )
            .await?
        };
        if let Some(scope) = &selected {
            request.extensions_mut().insert(scope.clone());
        }
        if node.security.required
            && crate::api_auth::node_protected(request.method(), request.uri().path(), node.kernel)
        {
            let topology = selected
                .as_ref()
                .and_then(|scope| scope.pd.as_ref())
                .map_or(
                    crate::api_auth::Topology::Classic,
                    crate::api_auth::Topology::Bound,
                );
            node.security
                .authenticate(&mut node.etcd, request.headers(), topology)
                .await
                .map_err(|message| ApiError(StatusCode::UNAUTHORIZED, message))?;
        }
        if matches!(
            request.uri().path(),
            "/api/v1/owner/resign" | "/api/v2/owner/resign"
        ) && request.method() == axum::http::Method::POST
        {
            let status = if request.uri().path() == "/api/v1/owner/resign"
                || request
                    .headers()
                    .get("from-ticdc-api-v1")
                    .is_some_and(|value| value == "true")
            {
                StatusCode::ACCEPTED
            } else {
                StatusCode::OK
            };
            request_resignation(node, routes.epoch).await?;
            return Ok((status, Json(json!({}))).into_response());
        }
        if node.kernel.classic() {
            classic_query(&mut request)?;
        }
        return Ok(routes.router.oneshot(request).await.unwrap());
    }
    let (owner, captures) = crate::discovery::members(&mut node.etcd, &node.cluster).await?;
    if owner == node.capture.as_bytes() {
        return Err(ApiError(
            StatusCode::SERVICE_UNAVAILABLE,
            "coordinator is initializing".into(),
        ));
    }
    let address = captures
        .into_iter()
        .find(|c| c["id"].as_str().is_some_and(|id| id.as_bytes() == owner))
        .and_then(|c| c["address"].as_str().map(str::to_owned))
        .ok_or_else(|| {
            ApiError(
                StatusCode::SERVICE_UNAVAILABLE,
                "coordinator capture is not registered".into(),
            )
        })?;
    let mut times = 0_u64;
    if let Some(value) = request.headers().get("ticdc-forwardtimes") {
        let value = value.to_str().map_err(|_| {
            ApiError(
                StatusCode::INTERNAL_SERVER_ERROR,
                "invalid TiCDC-ForwardTimes".into(),
            )
        })?;
        if !value.is_empty() {
            if !value.bytes().all(|b| b.is_ascii_digit()) {
                return Err(ApiError(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "invalid TiCDC-ForwardTimes".into(),
                ));
            }
            times = value.parse().map_err(|_| {
                ApiError(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "invalid TiCDC-ForwardTimes".into(),
                )
            })?;
        }
    }
    if times > 2 {
        return Err(ApiError(
            StatusCode::INTERNAL_SERVER_ERROR,
            "TiCDC cluster is unavailable, please try again later".into(),
        ));
    }
    let path = request.uri().path_and_query().map_or("/", |p| p.as_str());
    let uri = node.tls.uri(&address, path);
    let (parts, body) = request.into_parts();
    let mut headers = parts.headers;
    strip_hop_headers(&mut headers);
    headers.remove(header::HOST);
    headers.remove(header::CONTENT_LENGTH);
    headers.insert("ticdc-forwardfrom", node.capture.parse().unwrap());
    headers.insert(
        "ticdc-forwardtimes",
        (times + 1).to_string().parse().unwrap(),
    );
    let response = node
        .client
        .request(parts.method, uri)
        .headers(headers)
        .body(reqwest::Body::wrap_stream(body.into_data_stream()))
        .send()
        .await
        .map_err(anyhow::Error::from)?;
    let status = response.status();
    let mut headers = response.headers().clone();
    strip_hop_headers(&mut headers);
    let mut output = Response::new(Body::from_stream(response.bytes_stream()));
    *output.status_mut() = status;
    *output.headers_mut() = headers;
    Ok(output)
}
fn directory_lock(directory: &std::path::Path) -> Result<File> {
    fs::create_dir_all(directory)?;
    let mut options = OpenOptions::new();
    options.read(true).write(true).create(true).truncate(false);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let lock = options.open(directory.join("controller.lock"))?;
    lock.try_lock()
        .context("another server owns this data directory")?;
    Ok(lock)
}
fn validate_binding(bytes: &[u8], binding: &Binding) -> Result<()> {
    let manifest: Manifest =
        serde_json::from_slice(bytes).context("invalid shared changefeed manifest")?;
    manifest.validate_binding(binding)
}
pub(super) async fn serve(mut base: Config, options: crate::server_options::Options) -> Result<()> {
    base.balance_move_batch_size = options.balance_move_batch_size;
    base.coordinator_check_balance_interval = options.coordinator_check_balance_interval;
    base.coordinator_max_task_concurrency = options.coordinator_max_task_concurrency;
    base.gc_ttl = options.gc_ttl;
    if let Some(config) = options.encryption.filter(|config| config.enable_encryption) {
        base.encryption = Some(Arc::new(crate::encryption::sorter::Manager::new(config)?));
    }
    let listener = tokio::net::TcpListener::bind(&options.listen).await?;
    let address = options.advertise.unwrap_or(options.listen);
    base.kafka_capture_addr = address.clone();
    let lock = directory_lock(&options.directory)?;
    let pd = base.source_pd().await?;
    if crate::kernel::Kind::compiled().classic() {
        let _visibility = pd.open_metadata_visibility().await?;
    }
    let binding = Binding {
        kernel: crate::kernel::Kind::compiled(),
        upstream: endpoint(&base.upstream)?,
        downstream: endpoint(&base.downstream)?,
        pd: pd_endpoint(&base.pd)?,
        status: endpoint(&base.status)?,
        cluster_id: pd.cluster_id,
        cdc_cluster_id: options.cluster_id.clone(),
    };
    let (fatal, failed) = watch::channel(false);
    let mut presence = crate::presence::Presence::register_bound_with_ttl(
        pd.connections.clone(),
        &options.cluster_id,
        &address,
        fatal.clone(),
        base.tls.clone(),
        options.capture_session_ttl,
    )
    .await?;
    if !super::unsafe_ops::was_reset(&mut presence.client, &options.cluster_id, pd.cluster_id)
        .await?
    {
        if let Ok(bytes) = fs::read(options.directory.join("changefeeds.json")) {
            if let Ok(local) = serde_json::from_slice::<Manifest>(&bytes) {
                ensure!(
                    local.binding == binding,
                    "data directory belongs to different source/sink endpoints or source cluster"
                );
            }
        }
    }
    let mut shared = presence.manifest(&options.cluster_id, pd.cluster_id);
    if let Some(bytes) = shared.load().await? {
        validate_binding(&bytes, &binding)?;
    }
    let node_store = crate::sorter::Node::start(&options.directory.join("event-store"))?;
    log::info!("Event Store sorter-txn={}", crate::sorter::SORTER_TXN);
    // Never create an unencrypted schema cache for an encrypted capture.
    if base.encryption.is_none() {
        if let Err(error) = node_store.open_schema(&options.directory.join("schema-store")) {
            log::warn!("local schema store unavailable, using shared history: {error:#}");
        }
    }
    base.node_store = Some(node_store);
    // Older captures could leave disposable value files behind after a crash.
    // The data-directory lock excludes any previous owner of this cache.
    let legacy = options.directory.join("source-payloads");
    if legacy.join("owner.lock").is_file() {
        fs::remove_dir_all(legacy)?;
    }
    let (publish, routes) = watch::channel(None);
    let (resign, mut resigning) = mpsc::channel::<ResignRequest>(1);
    let (stop, mut stopping) = watch::channel(false);
    let capture_drain = crate::presence::drain::Local::new(&presence.registration());
    let event_service = crate::source::remote::Service::new(
        base.clone(),
        presence.registration(),
        pd.clone(),
        options.directory.clone(),
        stop.subscribe(),
        failed.clone(),
    )?
    .with_drain(capture_drain.clone());
    let maintainers = super::maintainer::Service::new(
        base.clone(),
        binding.clone(),
        options.directory.clone(),
        presence.registration(),
        stop.subscribe(),
        failed.clone(),
    )
    .with_drain(capture_drain.clone());
    // The data-directory lock excludes any previous capture process. All
    // dispatcher caches are disposable. Recovery uses the confirmed checkpoint.
    let dispatcher_cache = options.directory.join("dispatchers");
    if dispatcher_cache.exists() {
        fs::remove_dir_all(&dispatcher_cache)?;
    }
    let dispatchers = crate::dispatcher::Service::new(
        base.clone(),
        presence.registration(),
        pd.cluster_id,
        options.directory.clone(),
        stop.subscribe(),
        failed.clone(),
    )
    .with_drain(capture_drain.clone());
    let draining = dispatchers.clone();
    let drain_routes = super::capture_drain::Service::new(
        pd.cluster_id,
        presence.registration(),
        capture_drain.clone(),
        maintainers.clone(),
        dispatchers.clone(),
    )
    .router();
    let maintainer_routes = maintainers.clone().router();
    let bootstrap = super::bootstrap::Service::new(
        base.clone(),
        binding.clone(),
        presence.registration(),
        dispatchers.clone(),
        stop.subscribe(),
        failed.clone(),
    )
    .router();
    let redo_actors = crate::redo::actors::Registry::new(
        base.clone(),
        presence.registration(),
        pd.cluster_id,
        stop.subscribe(),
        failed.clone(),
    )
    .with_drain(capture_drain.clone());
    let redo_writers = crate::redo::distributed::Service::new(
        redo_actors.clone(),
        presence.registration(),
        pd.cluster_id,
        options.directory.clone(),
        stop.subscribe(),
        failed.clone(),
    )
    .router();
    let redo_replay = crate::redo::ranges::Service::new(
        presence.registration(),
        pd.cluster_id,
        options.directory.clone(),
        base.sorter.clone(),
        redo_actors.clone(),
        stop.subscribe(),
        failed.clone(),
    )
    .router();
    let (_capture_alive, capture_liveness) = watch::channel(true);
    let observation = Observation {
        pd: pd.clone(),
        etcd: presence.client.clone(),
        cluster_id: options.cluster_id.clone(),
        alive: capture_liveness,
        failed: failed.clone(),
    };
    let tls = base.tls.clone();
    let server_tls = tls.server_config()?;
    let node = Node {
        kernel: binding.kernel,
        scope_pd: Some(pd.clone()),
        tls: tls.clone(),
        routes,
        resign,
        failed: failed.clone(),
        etcd: presence.client.clone(),
        capture: presence.capture_id.clone(),
        cluster: options.cluster_id.clone(),
        source: pd.cluster_id,
        client: tls
            .http()
            .connect_timeout(Duration::from_secs(5))
            .redirect(reqwest::redirect::Policy::none())
            .build()?,
        security: options.security.clone(),
    };
    let renewals = write_lease::start(&presence, node.client.clone(), stop.subscribe());
    let http_fence = HttpFence {
        tls: tls.clone(),
        failed: failed.clone(),
        pd: base.pd.clone(),
        source: pd.cluster_id,
    };
    let diagnostic_source = http_fence.source;
    let diagnostic_pd = http_fence.pd.clone();
    let task_fatal = fatal.clone();
    let mut task_failed = failed.clone();
    let election_drain = capture_drain.clone();
    let (drained, requests_done) = oneshot::channel();
    let metrics = (
        node.routes.clone(),
        metrics::Scraper::new(&node.cluster, dispatchers.clone())?,
    );
    let elected = tokio::spawn(async move {
        let mut lifecycle = PendingManifest(Some(task_fatal.clone()));
        let result:Result<()>=async {
          loop {
            loop {
                if *stopping.borrow() {return Ok(());}
                let eligible = super::capture_drain::campaign_allowed(&presence, pd.cluster_id, &election_drain).await?;
                if !eligible { presence.withdraw_candidate().await?; }
                if eligible && presence.try_lead().await? {
                    if crate::failpoints::active("ticdc-rs/server/campaign-compacted-error").await {
                        log::warn!("failpoint injected compacted coordinator campaign; retrying");
                        tokio::time::sleep(Duration::from_millis(250)).await;
                        continue;
                    }
                    break;
                }
                tokio::select! {biased;
                    _=crate::presence::fenced(&mut stopping)=>return Ok(()),
                    _=crate::presence::fenced(&mut task_failed)=>bail!("capture lost its registration"),
                    _=tokio::time::sleep(Duration::from_millis(250))=>{}
                }
            }
            log::info!("capture {} became coordinator",presence.capture_id);
            let epoch = presence.authority()?.coordinator_epoch;
            let coordinator_fatal = presence.coordinator_failure();
            let mut coordinator_failed = coordinator_fatal.subscribe();
            let recovery_failed = coordinator_failed.clone();
            let startup = async {
                let manager=Manager::open(base.clone(),options.directory.clone(),coordinator_fatal.clone(),address.clone(),options.cluster_id.clone(),&presence,lock.try_clone()?).await?;
                start_controller(manager,recovery_failed,presence.client.clone(),options.security.clone()).await
            };
            let controller=tokio::select! {biased;
                _=crate::presence::fenced(&mut stopping)=>return Ok(()),
                _=crate::presence::fenced(&mut task_failed)=>bail!("capture lost its registration during recovery"),
                controller=startup=>match controller {
                    Ok(controller)=>controller,
                    Err(error)=>{
                        let retired = *coordinator_failed.borrow();
                        if retired || !presence.candidate_current().await? {
                            log::warn!("coordinator recovery retired: {error:#}");
                            presence.resign().await?;
                            continue;
                        }
                        return Err(error);
                    }
                },
            };
            publish.send_replace(Some(ElectedRoutes {
                router: controller.router.clone(),
                epoch,
                manager: Some(controller.state.clone()),
            }));
            let mut ownership = tokio::time::interval(Duration::from_millis(250));
            ownership.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            let mut owner_tick = std::time::Instant::now();
            // A failed ownership RPC must go through the same teardown as
            // resignation. Dropping a JoinHandle detaches the coordinator
            // for the duration of the capture's HTTP diagnostics.
            let outcome: Result<_> = async {
                loop {
                    tokio::select! {
                        biased;
                        _ = crate::presence::fenced(&mut stopping) => return Ok(None),
                        _ = crate::presence::fenced(&mut task_failed) => return Ok(None),
                        _ = crate::presence::fenced(&mut coordinator_failed) => return Ok(None),
                        _ = ownership.tick() => {
                            if !super::capture_drain::campaign_allowed(
                                &presence, pd.cluster_id, &election_drain,
                            ).await? {
                                log::info!("draining capture withdraws from coordinator election");
                                return Ok(None);
                            }
                            if crate::failpoints::active("ticdc-rs/coordinator/coordinator-run-with-error").await {
                                log::warn!("failpoint injected coordinator run failure");
                                coordinator_fatal.send_replace(true);
                                return Ok(None);
                            }
                            if !presence.candidate_current().await? {
                                log::warn!("coordinator candidate lost; retaining capture registration");
                                coordinator_fatal.send_replace(true);
                                return Ok(None);
                            }
                            let seconds = owner_tick.elapsed().as_secs();
                            if seconds > 0 {
                                crate::ticdc_metrics::CAPTURE.ownership.inc_by(seconds);
                                owner_tick += Duration::from_secs(seconds);
                            }
                        }
                        request = resigning.recv() => {
                            if let Some(reply) = request.context("coordinator request channel closed")?.accept(epoch) {
                                return Ok(Some(reply));
                            }
                        }
                    }
                }
            }
            .await;
            if outcome.is_err() {
                task_fatal.send_replace(true);
                coordinator_fatal.send_replace(true);
            }
            publish.send_replace(None);
            controller.shutdown().await;
            log::info!("coordinator tasks stopped; epoch={epoch}");
            let resign = outcome?;
            ensure!(!*task_failed.borrow(),"coordinator ownership lost or persistence was fenced");
            if *stopping.borrow() {return Ok(());}
            // Drain under the old authority, then withdraw its candidate. A
            // successor can only acquire after every old root compare fails.
            match presence.resign().await {
                Ok(()) => { if let Some(reply)=resign {let _=reply.send(Ok(()));} }
                Err(error) => {
                    if let Some(reply)=resign {let _=reply.send(Err(anyhow::anyhow!("coordinator resignation failed")));}
                    return Err(error);
                }
            }
          }
        }.await;
        // An election error can end this task before the HTTP shutdown signal.
        if result.is_err() {
            task_fatal.send_replace(true);
        }
        // A renewal checks our own registration and fences the whole capture
        // on a failed compare. Drain the requests before revoking that lease.
        let result = result.and(renewals.await.context("write lease renewal task panicked"));
        // The HTTP server and its source/dispatcher tasks can still be
        // verifying the registration after the election loop observes stop.
        if result.is_ok() {
            presence.close_after(requests_done).await;
        } else {
            presence.close().await;
        }
        if result.is_ok() {
            lifecycle.0.take();
        }
        result
    });
    let capture = node.capture.clone();
    let router = Router::new()
        .fallback(any(dispatch))
        .with_state(node)
        .route("/metrics", get(scrape_metrics).with_state(metrics))
        .merge(capture_routes(observation))
        .merge(event_service.clone().router())
        .merge(redo_writers)
        .merge(redo_replay)
        .merge(maintainer_routes)
        .merge(drain_routes)
        .merge(bootstrap)
        .merge(dispatchers.router())
        .merge(redo_actors.router())
        .merge(failpoint_router());
    #[cfg(feature = "pprof")]
    let router = router.merge(crate::profiling::router());
    let router = router.layer(axum::middleware::from_fn_with_state(http_fence, fence_http));
    let final_failure = failed.clone();
    let mut failure = failed;
    log::info!("capture API listening on {}", listener.local_addr()?);
    let request_stop = stop.clone();
    let result=crate::tls::serve(listener,router,server_tls,async move {
        tokio::select! {
            signal=crate::shutdown_signal()=>{if let Err(error)=signal{log::warn!("shutdown signal: {error}");}},
            _=crate::presence::fenced(&mut failure)=>{
                log::warn!("local fence triggered; capture={capture} reason=capture ownership or persistence fenced");
                // Stop every source/sink actor before observing PD. A healthy
                // PD retains the existing fast terminal fencing behavior.
                request_stop.send_replace(true);
                let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
                if super::synced::clock(&diagnostic_pd, diagnostic_source,&tls).await.is_err() {
                    log::warn!("PD unavailable after local fence; HTTP failure diagnostics drain for at most 30s; write paths remain fenced");
                    tokio::select! {
                        _ = tokio::time::sleep_until(deadline) => {},
                        signal = crate::shutdown_signal() => {
                            if let Err(error) = signal { log::warn!("shutdown signal: {error}"); }
                        }
                    }
                }
            }
        }
        request_stop.send_replace(true);
    }).await;
    stop.send_replace(true);
    let (actors, pools, ()) = tokio::join!(
        maintainers.wait_closed(),
        draining.wait_closed(),
        event_service.wait_closed(),
    );
    let _ = drained.send(());
    let lifecycle = elected.await.context("coordinator lifecycle task panicked");
    log::info!("server closed");
    lifecycle??;
    ensure!(
        !*final_failure.borrow(),
        "capture ownership lost or persistence was fenced"
    );
    actors?;
    pools?;
    result?;
    Ok(())
}

async fn scrape_metrics(
    State((routes, scraper)): State<(watch::Receiver<Option<ElectedRoutes>>, metrics::Scraper)>,
) -> Result<Response, ApiError> {
    let manager = routes
        .borrow()
        .as_ref()
        .and_then(|routes| routes.manager.clone());
    scraper.scrape(manager).await.map_err(ApiError::from)
}

#[cfg(test)]
mod fenced_test {
    use super::*;
    use std::sync::atomic::{AtomicU64, Ordering};

    fn router(failed: bool, calls: Arc<AtomicU64>) -> (Router, watch::Sender<bool>) {
        let (keep_alive, failed) = watch::channel(failed);
        let router = Router::new()
            .fallback(any(move || {
                let calls = calls.clone();
                async move {
                    calls.fetch_add(1, Ordering::Relaxed);
                    StatusCode::NO_CONTENT
                }
            }))
            .layer(axum::middleware::from_fn_with_state(
                HttpFence {
                    tls: Default::default(),
                    failed,
                    pd: "http://127.0.0.1:0".into(),
                    source: 1,
                },
                fence_http,
            ));
        (router, keep_alive)
    }

    #[tokio::test]
    async fn fenced_pd_diagnostics_never_admit_mutations_or_successful_feed_reads() {
        let calls = Arc::new(AtomicU64::new(0));
        let (router, _keep_alive) = router(true, calls.clone());
        let response = router
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/api/v2/changefeeds/feed-1/synced?keyspace=default")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::INTERNAL_SERVER_ERROR);
        let value: Value = serde_json::from_slice(
            &axum::body::to_bytes(response.into_body(), 4096)
                .await
                .unwrap(),
        )
        .unwrap();
        assert_eq!(value["error_code"], "CDC:ErrPDEtcdAPIError");
        assert!(!value.as_object().unwrap().contains_key("synced"));
        for (method, path) in [
            ("POST", "/api/v2/changefeeds/feed-1/synced"),
            ("POST", "/api/v2/changefeeds"),
            ("POST", "/api/v1/owner/resign"),
            ("POST", "/api/v2/owner/resign"),
            ("DELETE", "/api/v2/changefeeds/feed-1"),
            ("GET", "/api/v2/changefeeds/feed-1"),
            ("GET", "/api/v2/changefeeds/bad.id/synced"),
            ("GET", "/api/rust/maintainers"),
            ("POST", "/api/rust/maintainers/start"),
            ("POST", "/debug/failpoints"),
        ] {
            let response = router
                .clone()
                .oneshot(
                    Request::builder()
                        .method(method)
                        .uri(path)
                        .body(Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(
                response.status(),
                StatusCode::SERVICE_UNAVAILABLE,
                "{method} {path}"
            );
        }
        assert_eq!(calls.load(Ordering::Relaxed), 0);
    }

    #[tokio::test]
    async fn live_node_preserves_dispatch_without_a_diagnostic_pd_connection() {
        let calls = Arc::new(AtomicU64::new(0));
        let (router, _keep_alive) = router(false, calls.clone());
        for (method, path) in [
            ("GET", "/api/v2/changefeeds/feed-1/synced"),
            ("POST", "/api/v2/changefeeds"),
        ] {
            let response = router
                .clone()
                .oneshot(
                    Request::builder()
                        .method(method)
                        .uri(path)
                        .body(Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::NO_CONTENT);
        }
        assert_eq!(calls.load(Ordering::Relaxed), 2);
    }

    #[derive(Clone)]
    struct ClockPd {
        members: u64,
        tso_cluster: u64,
        url: String,
        requests: Arc<AtomicU64>,
    }
    fn clock_header(cluster: u64) -> Option<crate::pdpb::ResponseHeader> {
        Some(crate::pdpb::ResponseHeader {
            cluster_id: cluster,
            error: None,
        })
    }
    #[tonic::async_trait]
    impl crate::pdpb::pd_server::Pd for ClockPd {
        type TsoStream =
            tokio_stream::wrappers::ReceiverStream<Result<crate::pdpb::TsoResponse, tonic::Status>>;
        async fn get_members(
            &self,
            _: tonic::Request<crate::pdpb::GetMembersRequest>,
        ) -> Result<tonic::Response<crate::pdpb::GetMembersResponse>, tonic::Status> {
            Ok(tonic::Response::new(crate::pdpb::GetMembersResponse {
                members: Vec::new(),
                header: clock_header(self.members),
                leader: Some(crate::pdpb::Member {
                    client_urls: vec![self.url.clone()],
                }),
            }))
        }
        async fn tso(
            &self,
            request: tonic::Request<tonic::Streaming<crate::pdpb::TsoRequest>>,
        ) -> Result<tonic::Response<Self::TsoStream>, tonic::Status> {
            assert_eq!(
                request
                    .metadata()
                    .get("pd-forwarded-host")
                    .unwrap()
                    .to_str()
                    .unwrap(),
                self.url
            );
            let request = request.into_inner().message().await?.unwrap();
            assert_eq!(request.header.unwrap().cluster_id, self.members);
            assert_eq!(request.count, 1);
            self.requests.fetch_add(1, Ordering::Relaxed);
            let (tx, rx) = tokio::sync::mpsc::channel(1);
            tx.send(Ok(crate::pdpb::TsoResponse {
                header: clock_header(self.tso_cluster),
                count: 1,
                timestamp: Some(crate::pdpb::Timestamp {
                    physical: 123456789,
                    logical: 7,
                    suffix_bits: 0,
                }),
            }))
            .await
            .unwrap();
            Ok(tonic::Response::new(
                tokio_stream::wrappers::ReceiverStream::new(rx),
            ))
        }
        async fn get_region(
            &self,
            _: tonic::Request<crate::pdpb::GetRegionRequest>,
        ) -> Result<tonic::Response<crate::pdpb::GetRegionResponse>, tonic::Status> {
            Err(tonic::Status::unimplemented("clock test"))
        }
        async fn get_all_stores(
            &self,
            _: tonic::Request<crate::pdpb::GetAllStoresRequest>,
        ) -> std::result::Result<tonic::Response<crate::pdpb::GetAllStoresResponse>, tonic::Status>
        {
            Err(tonic::Status::unimplemented("unused fixture request"))
        }
        async fn get_store(
            &self,
            _: tonic::Request<crate::pdpb::GetStoreRequest>,
        ) -> Result<tonic::Response<crate::pdpb::GetStoreResponse>, tonic::Status> {
            Err(tonic::Status::unimplemented("clock test"))
        }
        async fn get_region_by_id(
            &self,
            _: tonic::Request<crate::pdpb::GetRegionByIdRequest>,
        ) -> Result<tonic::Response<crate::pdpb::GetRegionResponse>, tonic::Status> {
            Err(tonic::Status::unimplemented(
                "fixture does not resolve locks",
            ))
        }
        async fn get_gc_safe_point(
            &self,
            _: tonic::Request<crate::pdpb::GetGcSafePointRequest>,
        ) -> Result<tonic::Response<crate::pdpb::GetGcSafePointResponse>, tonic::Status> {
            Err(tonic::Status::unimplemented("clock test"))
        }
        async fn update_service_gc_safe_point(
            &self,
            _: tonic::Request<crate::pdpb::UpdateServiceGcSafePointRequest>,
        ) -> Result<tonic::Response<crate::pdpb::UpdateServiceGcSafePointResponse>, tonic::Status>
        {
            Err(tonic::Status::unimplemented("clock test"))
        }
    }

    #[tokio::test]
    async fn synced_clock_is_bound_to_the_original_source_cluster_before_allocating_tso() {
        const SOURCE: u64 = 424242;
        for (name, members, tso_cluster, allowed, expected_requests) in [
            ("same-source", SOURCE, SOURCE, true, 1),
            ("different-source-members", SOURCE + 1, SOURCE + 1, false, 0),
            ("different-source-tso", SOURCE, SOURCE + 1, false, 1),
        ] {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let url = format!("http://{}", listener.local_addr().unwrap());
            let requests = Arc::new(AtomicU64::new(0));
            let pd = ClockPd {
                members,
                tso_cluster,
                url: url.clone(),
                requests: requests.clone(),
            };
            let (tx, rx) = tokio::sync::mpsc::channel(1);
            let mut tasks = tokio::task::JoinSet::new();
            tasks.spawn(async move {
                while let Ok((stream, _)) = listener.accept().await {
                    if tx.send(Ok::<_, std::io::Error>(stream)).await.is_err() {
                        break;
                    }
                }
            });
            tasks.spawn(async move {
                tonic::transport::Server::builder()
                    .add_service(crate::pdpb::pd_server::PdServer::new(pd))
                    .serve_with_incoming(tokio_stream::wrappers::ReceiverStream::new(rx))
                    .await
                    .unwrap();
            });
            let result = crate::server::synced::clock(&url, SOURCE, &Default::default()).await;
            tasks.abort_all();
            while tasks.join_next().await.is_some() {}
            if allowed {
                assert_eq!(
                    result.ok(),
                    Some(123456789),
                    "{name}: real PD wire timestamp must be accepted"
                );
            } else {
                assert!(
                    result.is_err(),
                    "{name}: synced must reject a clock from a different Source cluster"
                );
                let error = result.err().unwrap().0.unwrap();
                assert_eq!(error["error_code"], "CDC:ErrPDEtcdAPIError", "{name}");
            }
            assert_eq!(
                requests.load(Ordering::Relaxed),
                expected_requests,
                "{name}: mismatched discovery must not request TSO"
            );
        }
    }

    #[tokio::test]
    async fn native_v1_and_v2_resignation_uses_epoch_queue_and_native_status() {
        for (path, header, status) in [
            ("/api/v1/owner/resign", None, StatusCode::ACCEPTED),
            (
                "/api/v1/owner/resign?keyspace=other",
                Some("false"),
                StatusCode::ACCEPTED,
            ),
            ("/api/v2/owner/resign", None, StatusCode::OK),
            ("/api/v2/owner/resign", Some("true"), StatusCode::ACCEPTED),
            ("/api/v2/owner/resign", Some("True"), StatusCode::OK),
            ("/api/v2/owner/resign", Some("false"), StatusCode::OK),
        ] {
            let (_publish, routes) = watch::channel(Some(ElectedRoutes {
                router: Router::new(),
                epoch: 73,
                manager: None,
            }));
            let (resign, mut requests) = mpsc::channel(1);
            let (_alive, failed) = watch::channel(false);
            let channel =
                tonic::transport::Endpoint::from_static("http://127.0.0.1:1").connect_lazy();
            let mut node = Node {
                kernel: crate::kernel::Kind::Classic,
                scope_pd: None,
                tls: Default::default(),
                security: Default::default(),
                routes,
                resign,
                failed,
                etcd: crate::etcdserverpb::kv_client::KvClient::new(channel),
                capture: "capture".into(),
                cluster: "cluster".into(),
                source: 1,
                client: reqwest::Client::new(),
            };
            let mut request = Request::builder().method("POST").uri(path);
            if let Some(value) = header {
                request = request.header("from-ticdc-api-v1", value);
            }
            let response = dispatch_inner(&mut node, request.body(Body::empty()).unwrap());
            let handoff = async {
                let request = requests.recv().await.unwrap();
                assert_eq!(request.epoch, 73);
                request.accept(73).unwrap().send(Ok(())).unwrap();
            };
            let (response, ()) = tokio::join!(response, handoff);
            let response = response.unwrap_or_else(|error| panic!("{}: {}", error.0, error.1));
            assert_eq!(response.status(), status, "{path} {header:?}");
            assert_eq!(response.headers()["content-type"], "application/json");
            assert_eq!(
                axum::body::to_bytes(response.into_body(), 1024)
                    .await
                    .unwrap()
                    .as_ref(),
                b"{}"
            );
        }
    }

    #[test]
    fn classic_native_keyspace_selector_is_ignored_without_changing_other_query_bytes() {
        for (uri, expected) in [
            (
                "/api/v2/changefeeds?keyspace=keyspace1&state=all",
                "/api/v2/changefeeds?state=all",
            ),
            (
                "/api/v2/changefeeds/main?%6beyspace=%FF&x=%2f+%20&keyspace=other",
                "/api/v2/changefeeds/main?x=%2f+%20",
            ),
            (
                "/api/v2/changefeeds?keyspace=one&keyspace=two",
                "/api/v2/changefeeds",
            ),
            (
                "/api/v2/changefeeds?state=normal&x=%2F",
                "/api/v2/changefeeds?state=normal&x=%2F",
            ),
            (
                "/api/rust/changefeeds?keyspace=other",
                "/api/rust/changefeeds?keyspace=other",
            ),
        ] {
            let mut request = Request::builder().uri(uri).body(Body::empty()).unwrap();
            classic_query(&mut request).unwrap();
            assert_eq!(request.uri().to_string(), expected);
        }
    }

    #[tokio::test]
    async fn native_tso_is_capture_local_during_election_and_preserves_registration_fence() {
        const SOURCE: u64 = 7444424242;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let requests = Arc::new(AtomicU64::new(0));
        let pd = ClockPd {
            members: SOURCE,
            tso_cluster: SOURCE,
            url: url.clone(),
            requests: requests.clone(),
        };
        let (tx, rx) = tokio::sync::mpsc::channel(1);
        let mut tasks = tokio::task::JoinSet::new();
        tasks.spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                if tx.send(Ok::<_, std::io::Error>(stream)).await.is_err() {
                    break;
                }
            }
        });
        tasks.spawn(async move {
            tonic::transport::Server::builder()
                .add_service(crate::pdpb::pd_server::PdServer::new(pd))
                .serve_with_incoming(tokio_stream::wrappers::ReceiverStream::new(rx))
                .await
                .unwrap();
        });
        let (_alive, alive) = watch::channel(true);
        let (fail, failed) = watch::channel(false);
        let channel = tonic::transport::Endpoint::from_static("http://127.0.0.1:1").connect_lazy();
        let observation = Observation {
            pd: Pd::connect(&url).await.unwrap(),
            etcd: crate::etcdserverpb::kv_client::KvClient::new(channel),
            cluster_id: "cluster".into(),
            alive,
            failed: failed.clone(),
        };
        // No elected controller is present; coordinator-owned traffic stays unavailable.
        let router = capture_routes(observation)
            .fallback(|| async { StatusCode::SERVICE_UNAVAILABLE })
            .layer(axum::middleware::from_fn_with_state(
                HttpFence {
                    tls: Default::default(),
                    failed,
                    pd: url,
                    source: SOURCE,
                },
                fence_http,
            ));
        for body in ["{}", "{", r#"{"pd_addrs":["http://127.0.0.1:1"]}"#] {
            let response = router
                .clone()
                .oneshot(
                    Request::builder()
                        .method("POST")
                        .uri("/api/v2/tso?keyspace=other")
                        .body(Body::from(body))
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::OK);
            let value: Value = serde_json::from_slice(
                &axum::body::to_bytes(response.into_body(), 4096)
                    .await
                    .unwrap(),
            )
            .unwrap();
            assert_eq!(value, json!({"timestamp":123456789,"logic_time":7}));
        }
        assert_eq!(requests.load(Ordering::Relaxed), 3);
        // Local log controls remain reachable before coordinator election. Invalid
        // inputs leave the process-global mode untouched for concurrent unit tests.
        for body in [r#"{"redact_info_log":"maker"}"#, "{}"] {
            let response = router
                .clone()
                .oneshot(
                    Request::builder()
                        .method("POST")
                        .uri("/api/v2/log/redact")
                        .body(Body::from(body))
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        }
        let response = router
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/api/v2/changefeeds")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
        fail.send_replace(true);
        for path in ["/api/v2/tso", "/api/v2/log/redact"] {
            let response = router
                .clone()
                .oneshot(
                    Request::builder()
                        .method("POST")
                        .uri(path)
                        .body(Body::from(r#"{"redact_info_log":"maker"}"#))
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
        }
        assert_eq!(requests.load(Ordering::Relaxed), 3);
        tasks.abort_all();
        while tasks.join_next().await.is_some() {}
    }
}

#[cfg(test)]
mod resign_stale_test {
    use super::*;

    fn fixture() -> (
        Node,
        watch::Sender<Option<ElectedRoutes>>,
        watch::Sender<bool>,
        Box<dyn std::any::Any + Send>,
    ) {
        let (publish, routes) = watch::channel(Some(ElectedRoutes {
            router: Router::new(),
            epoch: 7,
            manager: None,
        }));
        let (resign, pending) = mpsc::channel(1);
        let (alive, failed) = watch::channel(false);
        (
            Node {
                kernel: crate::kernel::Kind::Classic,
                scope_pd: None,
                tls: Default::default(),
                routes,
                resign,
                failed,
                etcd: crate::etcdserverpb::kv_client::KvClient::new(
                    tonic::transport::Endpoint::from_static("http://127.0.0.1:9").connect_lazy(),
                ),
                capture: "old-capture".into(),
                cluster: "default".into(),
                source: 1,
                client: reqwest::Client::new(),
                security: Default::default(),
            },
            publish,
            alive,
            Box::new(pending),
        )
    }

    async fn result(mut task: tokio::task::JoinHandle<Response>) -> Response {
        let done = tokio::time::timeout(Duration::from_secs(1), &mut task).await;
        if done.is_err() {
            task.abort();
            let _ = task.await;
            panic!("stale HTTP resignation waits for a follower/recovery loop that does not receive requests");
        }
        done.unwrap().unwrap()
    }

    fn request() -> Request {
        Request::builder()
            .method("POST")
            .uri("/api/v2/owner/resign")
            .body(Body::empty())
            .unwrap()
    }

    #[tokio::test]
    async fn queued_resignation_rejects_route_withdrawal_and_new_epoch() {
        for replacement in [None, Some(8)] {
            let (node, publish, _alive, _pending) = fixture();
            let queue = node.resign.clone();
            let task = tokio::spawn(dispatch(State(node), request()));
            tokio::time::timeout(Duration::from_secs(1), async {
                while queue.capacity() != 0 {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap();
            publish.send_replace(replacement.map(|epoch| ElectedRoutes {
                router: Router::new(),
                epoch,
                manager: None,
            }));
            assert_eq!(result(task).await.status(), StatusCode::SERVICE_UNAVAILABLE);
        }
    }

    #[tokio::test]
    async fn full_resignation_queue_does_not_hold_stale_http_requests() {
        let (node, publish, _alive, _pending) = fixture();
        let queue = node.resign.clone();
        let first = tokio::spawn(dispatch(State(node.clone()), request()));
        tokio::time::timeout(Duration::from_secs(1), async {
            while queue.capacity() != 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        let second = tokio::spawn(dispatch(State(node), request()));
        tokio::task::yield_now().await;
        publish.send_replace(None);
        assert_eq!(
            result(first).await.status(),
            StatusCode::SERVICE_UNAVAILABLE
        );
        assert_eq!(
            result(second).await.status(),
            StatusCode::SERVICE_UNAVAILABLE
        );
        assert_eq!(
            queue.capacity(),
            0,
            "canceled send must not enqueue a second request"
        );
    }
}

#[cfg(test)]
mod resign_protocol_test {
    use super::*;

    fn fixture() -> (
        Node,
        mpsc::Receiver<ResignRequest>,
        watch::Sender<Option<ElectedRoutes>>,
        watch::Sender<bool>,
    ) {
        let (publish, routes) = watch::channel(Some(ElectedRoutes {
            router: Router::new(),
            epoch: 7,
            manager: None,
        }));
        let (resign, pending) = mpsc::channel(1);
        let (alive, failed) = watch::channel(false);
        (
            Node {
                kernel: crate::kernel::Kind::Classic,
                scope_pd: None,
                tls: Default::default(),
                routes,
                resign,
                failed,
                etcd: crate::etcdserverpb::kv_client::KvClient::new(
                    tonic::transport::Endpoint::from_static("http://127.0.0.1:9").connect_lazy(),
                ),
                capture: "capture".into(),
                cluster: "default".into(),
                source: 1,
                client: reqwest::Client::new(),
                security: Default::default(),
            },
            pending,
            publish,
            alive,
        )
    }

    fn request(path: &str, classic: bool) -> Request {
        let mut request = Request::builder().method("POST").uri(path);
        if classic {
            request = request.header("from-ticdc-api-v1", "true");
        }
        request.body(Body::empty()).unwrap()
    }

    async fn response(task: tokio::task::JoinHandle<Response>) -> Response {
        tokio::time::timeout(Duration::from_secs(1), task)
            .await
            .unwrap()
            .unwrap()
    }

    #[tokio::test]
    async fn accepted_resignation_waits_for_drain_after_route_withdrawal() {
        for (path, classic, status) in [
            ("/api/v2/owner/resign", false, StatusCode::OK),
            ("/api/v1/owner/resign", false, StatusCode::ACCEPTED),
            ("/api/v2/owner/resign", true, StatusCode::ACCEPTED),
        ] {
            let (node, mut pending, publish, _alive) = fixture();
            let mut task = tokio::spawn(dispatch(State(node), request(path, classic)));
            let done = pending.recv().await.unwrap().accept(7).unwrap();
            publish.send_replace(None);
            assert!(
                tokio::time::timeout(Duration::from_millis(20), &mut task)
                    .await
                    .is_err(),
                "accepted resignation must wait for controller drain and candidate withdrawal"
            );
            done.send(Ok(())).unwrap();
            assert_eq!(response(task).await.status(), status);
        }
    }

    #[tokio::test]
    async fn stale_epoch_and_abandoned_requests_cannot_resign_a_coordinator() {
        let (node, mut pending, _publish, _alive) = fixture();
        let task = tokio::spawn(dispatch(
            State(node),
            request("/api/v2/owner/resign", false),
        ));
        assert!(pending.recv().await.unwrap().accept(8).is_none());
        assert_eq!(
            response(task).await.status(),
            StatusCode::SERVICE_UNAVAILABLE
        );

        let (node, mut pending, publish, _alive) = fixture();
        let task = tokio::spawn(dispatch(
            State(node),
            request("/api/v2/owner/resign", false),
        ));
        let queued = pending.recv().await.unwrap();
        publish.send_replace(None);
        assert_eq!(
            response(task).await.status(),
            StatusCode::SERVICE_UNAVAILABLE
        );
        assert!(
            queued.accept(7).is_none(),
            "retired HTTP request cannot trigger a later resignation"
        );
    }

    #[tokio::test]
    async fn closed_lifecycle_channels_reject_resignation() {
        for phase in 0..3 {
            let (node, mut pending, _publish, _alive) = fixture();
            let task = tokio::spawn(dispatch(
                State(node),
                request("/api/v2/owner/resign", false),
            ));
            match phase {
                0 => drop(pending),
                1 => drop(pending.recv().await.unwrap()),
                _ => drop(pending.recv().await.unwrap().accept(7).unwrap()),
            }
            assert_eq!(
                response(task).await.status(),
                StatusCode::SERVICE_UNAVAILABLE
            );
        }
    }

    #[tokio::test]
    async fn unchanged_route_notifications_do_not_retire_current_requests() {
        let (node, mut pending, publish, _alive) = fixture();
        let mut task = tokio::spawn(dispatch(
            State(node),
            request("/api/v2/owner/resign", false),
        ));
        let queued = pending.recv().await.unwrap();
        publish.send_replace(Some(ElectedRoutes {
            router: Router::new(),
            epoch: 7,
            manager: None,
        }));
        assert!(tokio::time::timeout(Duration::from_millis(20), &mut task)
            .await
            .is_err());
        queued.accept(7).unwrap().send(Ok(())).unwrap();
        assert_eq!(response(task).await.status(), StatusCode::OK);
    }
}

#[cfg(test)]
mod manifest_version_test {
    use super::*;

    fn fixture(version: u32) -> Manifest {
        Manifest {
            sorter_txn: false,
            scoped_identity_version: None,
            gc_keyspaces: BTreeSet::new(),
            version,
            controller_id: "manifest-version-regression".into(),
            binding: Binding {
                kernel: crate::kernel::Kind::compiled(),
                upstream: "mysql://root@source:4000".into(),
                downstream: "mysql://root@target:3306".into(),
                pd: "http://pd:2379".into(),
                status: "http://source:10080".into(),
                cluster_id: 17,
                cdc_cluster_id: "manifest-version-regression".into(),
            },
            feeds: BTreeMap::new(),
        }
    }

    #[test]
    fn startup_admits_original_and_migrated_manifests_through_both_checks() {
        for version in [1, 2] {
            let manifest = fixture(version);
            let bytes = serde_json::to_vec(&manifest).unwrap();
            validate_binding(&bytes, &manifest.binding).unwrap();
            manifest.validate_binding(&manifest.binding).unwrap();
            // The startup check must only validate, without changing persisted state.
            let decoded: Manifest = serde_json::from_slice(&bytes).unwrap();
            assert_eq!(decoded.version, version);
            assert_eq!(serde_json::to_vec(&decoded).unwrap(), bytes);
        }
    }

    #[test]
    fn startup_rejects_unknown_versions_malformed_state_and_changed_bindings() {
        for version in [0, 3, u32::MAX] {
            let manifest = fixture(version);
            assert!(
                validate_binding(&serde_json::to_vec(&manifest).unwrap(), &manifest.binding)
                    .is_err()
            );
            assert!(manifest.validate_binding(&manifest.binding).is_err());
        }
        for version in [1, 2] {
            let manifest = fixture(version);
            let bytes = serde_json::to_vec(&manifest).unwrap();
            for field in [
                "cluster",
                "cdc_cluster",
                "upstream",
                "downstream",
                "pd",
                "status",
                "kernel",
            ] {
                let mut changed = manifest.binding.clone();
                match field {
                    "cluster" => changed.cluster_id += 1,
                    "cdc_cluster" => changed.cdc_cluster_id.push_str("-other"),
                    "upstream" => changed.upstream.push_str("-other"),
                    "downstream" => changed.downstream.push_str("-other"),
                    "pd" => changed.pd.push_str("-other"),
                    "status" => changed.status.push_str("-other"),
                    _ => {
                        changed.kernel = if changed.kernel.classic() {
                            crate::kernel::Kind::Nextgen
                        } else {
                            crate::kernel::Kind::Classic
                        }
                    }
                }
                assert!(
                    validate_binding(&bytes, &changed).is_err(),
                    "{version}: {field}"
                );
                assert!(
                    manifest.validate_binding(&changed).is_err(),
                    "{version}: {field}"
                );
            }
            let mut unknown = serde_json::to_value(&manifest).unwrap();
            unknown["unknown_control_field"] = serde_json::json!(true);
            assert!(
                validate_binding(&serde_json::to_vec(&unknown).unwrap(), &manifest.binding)
                    .is_err()
            );
            assert!(validate_binding(b"{", &manifest.binding).is_err());
        }
    }
}
