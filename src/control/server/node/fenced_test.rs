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
    ) -> Result<tonic::Response<crate::pdpb::UpdateServiceGcSafePointResponse>, tonic::Status> {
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
        let channel = tonic::transport::Endpoint::from_static("http://127.0.0.1:1").connect_lazy();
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
