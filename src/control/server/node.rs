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
    let payload_memory = crate::setting("SOURCE_PAYLOAD_MEMORY_QUOTA_BYTES", "0")
        .parse()
        .context("invalid SOURCE_PAYLOAD_MEMORY_QUOTA_BYTES")?;
    base.payload_cache = Some(crate::sorter::payloads::Cache::with_memory(
        &options.directory.join("source-payloads"),
        payload_memory,
    )?);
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
    // dispatcher sorters are disposable; SQL checkpoints define recovery.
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
    ).with_drain(capture_drain.clone());
    let draining = dispatchers.clone();
    let drain_routes = super::capture_drain::Service::new(pd.cluster_id,
        presence.registration(), capture_drain.clone(), maintainers.clone(), dispatchers.clone()).router();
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
    ).with_drain(capture_drain.clone());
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
    let renewals = write_lease::start(
        presence.client.clone(),
        presence.registration(),
        node.client.clone(),
        stop.subscribe(),
        failed.clone(),
    );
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
    let metrics = (node.routes.clone(), metrics::Scraper::new(&node.cluster, dispatchers.clone())?);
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
            let epoch = presence.authority()?.coordinator_epoch;
            publish.send_replace(Some(ElectedRoutes {
                router: controller.router.clone(),
                epoch,
                manager: Some(controller.state.clone()),
            }));
            let mut ownership = tokio::time::interval(Duration::from_millis(250));
            ownership.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            let mut owner_tick = std::time::Instant::now();
            let resign = loop {
                tokio::select! {biased;
                    _=crate::presence::fenced(&mut stopping)=>break None,
                    _=crate::presence::fenced(&mut task_failed)=>break None,
                    _=crate::presence::fenced(&mut coordinator_failed)=>break None,
                    _=ownership.tick()=>{
                        if !super::capture_drain::campaign_allowed(&presence, pd.cluster_id, &election_drain).await? {
                            log::info!("draining capture withdraws from coordinator election");
                            break None;
                        }
                        if crate::failpoints::active("ticdc-rs/coordinator/coordinator-run-with-error").await {
                            log::warn!("failpoint injected coordinator run failure");
                            coordinator_fatal.send_replace(true);
                            break None;
                        }
                        if !presence.candidate_current().await? {
                            log::warn!("coordinator candidate lost; retaining capture registration");
                            coordinator_fatal.send_replace(true);
                            break None;
                        }
                        let seconds = owner_tick.elapsed().as_secs();
                        if seconds > 0 {
                            crate::ticdc_metrics::CAPTURE.ownership.inc_by(seconds);
                            owner_tick += Duration::from_secs(seconds);
                        }
                    }
                    request=resigning.recv()=>{
                        if let Some(reply) = request.context("coordinator request channel closed")?.accept(epoch) {
                            break Some(reply);
                        }
                    }
                }
            };
            publish.send_replace(None);
            controller.shutdown().await;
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
        presence.close().await;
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
    let lifecycle = elected.await.context("coordinator lifecycle task panicked");
    let (actors, pools, ()) = tokio::join!(
        maintainers.wait_closed(),
        draining.wait_closed(),
        event_service.wait_closed(),
    );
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
    let manager = routes.borrow().as_ref().and_then(|routes| routes.manager.clone());
    scraper.scrape(manager).await.map_err(ApiError::from)
}

#[cfg(test)]
#[path = "node/fenced_test.rs"]
mod fenced_test;

#[cfg(test)]
#[path = "node/resign_stale_test.rs"]
mod resign_stale_test;

#[cfg(test)]
#[path = "node/resign_protocol_test.rs"]
mod resign_protocol_test;

#[cfg(test)]
#[path = "node/manifest_version_test.rs"]
mod manifest_version_test;
