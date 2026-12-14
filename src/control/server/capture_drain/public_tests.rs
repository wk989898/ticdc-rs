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
    async fn request(client: &reqwest::Client, address: &str, target: &str) -> (StatusCode, Value) {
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
