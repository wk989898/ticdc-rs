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
