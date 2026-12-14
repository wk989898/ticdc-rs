    use super::*;
    use crate::{
        etcdserverpb::{
            kv_server::{Kv, KvServer},
            RangeResponse,
        },
        mvccpb::KeyValue,
    };
    use serde_json::Value;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::{net::TcpListener, sync::mpsc, task::JoinHandle};
    use tokio_stream::wrappers::ReceiverStream;
    use tonic::{
        transport::{Endpoint, Server},
        Request, Response, Status,
    };

    #[test]
    fn native_saved_point_parser_and_visibility_outcomes() {
        let cases: Value =
            serde_json::from_str(include_str!("../../../tests/fixtures/gc-visibility-native.json"))
                .unwrap();
        assert_eq!(cases.as_array().unwrap().len(), 663);
        for case in cases.as_array().unwrap() {
            let input = &case["case"];
            if input["kind"] == "parse" {
                let hex = input["hex"].as_str().unwrap();
                let bytes: Vec<u8> = (0..hex.len())
                    .step_by(2)
                    .map(|i| u8::from_str_radix(&hex[i..i + 2], 16).unwrap())
                    .collect();
                let parsed = parse_point(&bytes);
                assert_eq!(
                    parsed.is_ok(),
                    case["stage"] == "valid",
                    "{}: {parsed:?}",
                    input["name"]
                );
                if let Ok(value) = parsed {
                    assert_eq!(value, case["value"].as_u64().unwrap(), "{}", input["name"]);
                }
                continue;
            }
            let now = Instant::now();
            let state = State {
                point: input["point"].as_u64().unwrap(),
                updated: now - Duration::from_millis(input["age_ms"].as_u64().unwrap()),
            };
            let stage = match state.check(input["ts"].as_u64().unwrap(), now) {
                Ok(()) => "visible",
                Err(VisibilityError::Expired) => "expired",
                Err(VisibilityError::TooEarly { .. }) => "gc",
            };
            assert_eq!(stage, case["stage"].as_str().unwrap(), "{}", input["name"]);
        }
    }

    #[test]
    fn expiry_is_strict_and_precedes_gc_including_the_latest_sentinel() {
        let now = Instant::now();
        let state = State {
            point: 42,
            updated: now,
        };
        assert!(state.check(42, now + MAX_AGE).is_ok());
        let stale = now + MAX_AGE + Duration::from_nanos(1);
        assert_eq!(state.check(0, stale), Err(VisibilityError::Expired));
        assert_eq!(state.check(u64::MAX, stale), Err(VisibilityError::Expired));
    }

    #[derive(Clone)]
    struct Node {
        result: Arc<Mutex<std::result::Result<Option<Vec<u8>>, Status>>>,
        delay: Duration,
        calls: Arc<AtomicUsize>,
    }
    #[tonic::async_trait]
    impl Kv for Node {
        async fn txn(
            &self,
            _: tonic::Request<crate::etcdserverpb::TxnRequest>,
        ) -> std::result::Result<tonic::Response<crate::etcdserverpb::TxnResponse>, tonic::Status>
        {
            Err(tonic::Status::unimplemented("read-only fixture"))
        }

        async fn range(
            &self,
            request: Request<RangeRequest>,
        ) -> std::result::Result<Response<RangeResponse>, Status> {
            assert_eq!(request.into_inner().key, SAVED_POINT);
            self.calls.fetch_add(1, Ordering::SeqCst);
            let value = self.result.lock().unwrap().clone();
            tokio::time::sleep(self.delay).await;
            Ok(Response::new(RangeResponse {
                header: None,
                kvs: value?
                    .into_iter()
                    .map(|value| KeyValue {
                        key: SAVED_POINT.to_vec(),
                        value,
                        ..Default::default()
                    })
                    .collect(),
            }))
        }
    }
    struct Fixture {
        node: Node,
        cluster: u64,
        channel: Channel,
        tasks: Vec<JoinHandle<()>>,
    }
    impl Drop for Fixture {
        fn drop(&mut self) {
            for task in &self.tasks {
                task.abort();
            }
        }
    }
    async fn fixture() -> Fixture {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let node = Node {
            result: Arc::new(Mutex::new(Ok(Some(b"42".to_vec())))),
            delay: Duration::from_millis(10),
            calls: Arc::new(AtomicUsize::new(0)),
        };
        let (sender, receiver) = mpsc::channel(8);
        let accept = tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                if sender.send(Ok::<_, std::io::Error>(stream)).await.is_err() {
                    break;
                }
            }
        });
        let service = node.clone();
        let rpc = tokio::spawn(async move {
            Server::builder()
                .add_service(KvServer::new(service))
                .serve_with_incoming(ReceiverStream::new(receiver))
                .await
                .unwrap();
        });
        let channel = Endpoint::from_shared(endpoint.clone())
            .unwrap()
            .connect()
            .await
            .unwrap();
        static NEXT_CLUSTER: std::sync::atomic::AtomicU64 =
            std::sync::atomic::AtomicU64::new(1 << 60);
        Fixture {
            node,
            cluster: NEXT_CLUSTER.fetch_add(2, Ordering::SeqCst),
            channel,
            tasks: vec![accept, rpc],
        }
    }

    #[tokio::test]
    async fn etcd_refresh_preserves_cache_on_error_and_uses_rpc_start_time() {
        let fixture = fixture().await;
        let store = Store::shared(fixture.cluster, fixture.channel.clone());
        let cache = store.open();
        assert!(cache.check(0).is_ok());
        assert_eq!(fixture.node.calls.load(Ordering::SeqCst), 0);
        let before = Instant::now();
        cache.refresh().await.unwrap();
        let updated = cache.state.lock().unwrap().updated;
        assert!(updated >= before && updated < Instant::now() - fixture.node.delay);
        assert!(cache.check(42).is_ok());
        assert!(matches!(
            cache.check(41),
            Err(VisibilityError::TooEarly { .. })
        ));
        for failure in [
            Ok(Some(b"+42".to_vec())),
            Ok(Some(b"18446744073709551616".to_vec())),
            Err(Status::unavailable("owned fixture outage")),
        ] {
            *fixture.node.result.lock().unwrap() = failure;
            assert!(cache.refresh().await.is_err());
            let state = cache.state.lock().unwrap();
            assert_eq!((state.point, state.updated), (42, updated));
        }
        *fixture.node.result.lock().unwrap() = Ok(None);
        cache.refresh().await.unwrap();
        assert!(cache.check(0).is_ok());
    }

    #[tokio::test]
    async fn stores_share_a_lazy_cache_without_cross_cluster_or_lifetime_leaks() {
        let fixture = fixture().await;
        let a = Store::shared(fixture.cluster, fixture.channel.clone());
        let b = Store::shared(fixture.cluster, fixture.channel.clone());
        assert!(Arc::ptr_eq(&a, &b));
        let other = Store::shared(fixture.cluster + 1, fixture.channel.clone());
        assert!(!Arc::ptr_eq(&a, &other));
        assert!(a.cache.get().is_none());
        let ca = a.open();
        let cb = b.open();
        assert!(Arc::ptr_eq(&ca, &cb));
        ca.refresh().await.unwrap();
        assert!(cb.check(0).is_err());
        assert!(other.open().check(0).is_ok());
        let weak = Arc::downgrade(&ca);
        drop((a, b, ca, cb));
        assert!(weak.upgrade().is_none());
        let reopened = Store::shared(fixture.cluster, fixture.channel.clone());
        assert!(reopened.open().check(0).is_ok());
    }
