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
