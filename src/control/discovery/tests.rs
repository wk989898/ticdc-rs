    use super::*;
    use crate::etcdserverpb::{
        kv_server::{Kv, KvServer},
        RangeResponse,
    };
    use crate::mvccpb::KeyValue;
    use std::sync::{Arc, Mutex};
    use tokio::{net::TcpListener, sync::mpsc, task::JoinHandle};
    use tokio_stream::wrappers::ReceiverStream;
    use tonic::{Request, Response, Status};
    #[test]
    fn bare_pd_addresses_infer_transport_without_rewriting_explicit_proxy_urls() {
        let plain = crate::tls::Transport::default();
        assert_eq!(
            endpoints(
                "127.0.0.1:2379,pd.local:2379,[::1]:2379,https://pd.local:443/proxy",
                &plain
            )
            .unwrap(),
            [
                "http://127.0.0.1:2379",
                "http://pd.local:2379",
                "http://[::1]:2379",
                "https://pd.local:443/proxy"
            ]
        );
        let certs = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("tests/integration_tests/_certificates");
        let secure = crate::tls::Transport::new(
            crate::tls::Spec {
                ca: certs.join("ca.pem").display().to_string(),
                cert: certs.join("client.pem").display().to_string(),
                key: certs.join("client-key.pem").display().to_string(),
                ..Default::default()
            },
            false,
        )
        .unwrap();
        assert_eq!(
            endpoints("pd.local:2379,https://pd.local:443/proxy", &secure).unwrap(),
            ["https://pd.local:2379", "https://pd.local:443/proxy"]
        );
        for input in ["", "pd.local:2379,", "ftp://pd.local:2379", "http://"] {
            assert!(endpoints(input, &plain).is_err(), "{input}");
        }
    }
    #[derive(Clone)]
    struct Node {
        values: Arc<Vec<Vec<KeyValue>>>,
        requests: Arc<Mutex<Vec<RangeRequest>>>,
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
            let mut requests = self.requests.lock().unwrap();
            let step = requests.len();
            requests.push(request.into_inner());
            Ok(Response::new(RangeResponse {
                header: None,
                kvs: self.values.get(step).cloned().unwrap_or_default(),
            }))
        }
    }
    struct Fixture {
        node: Node,
        client: KvClient<Channel>,
        tasks: Vec<JoinHandle<()>>,
    }
    impl Drop for Fixture {
        fn drop(&mut self) {
            for task in &self.tasks {
                task.abort();
            }
        }
    }
    async fn fixture(values: Vec<Vec<KeyValue>>) -> Fixture {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let node = Node {
            values: Arc::new(values),
            requests: Arc::new(Mutex::new(vec![])),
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
            tonic::transport::Server::builder()
                .add_service(KvServer::new(service))
                .serve_with_incoming(ReceiverStream::new(receiver))
                .await
                .unwrap()
        });
        let client = KvClient::connect(format!("http://{address}"))
            .await
            .unwrap();
        Fixture {
            node,
            client,
            tasks: vec![accept, rpc],
        }
    }
    fn kv(key: &[u8], value: &[u8]) -> KeyValue {
        KeyValue {
            key: key.to_vec(),
            value: value.to_vec(),
            ..Default::default()
        }
    }
    fn captures() -> Vec<KeyValue> {
        vec![
            kv(b"a", br#"{"id":"a","address":"127.0.0.1:8300"}"#),
            kv(b"b", br#"{"id":"b","address":"127.0.0.1:8301"}"#),
        ]
    }
    #[test]
    fn native_capture_binding_fixture() {
        let cases: Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/capture-binding-native.json"
        ))
        .unwrap();
        assert_eq!(cases.as_array().unwrap().len(), 317);
        for case in cases.as_array().unwrap() {
            let raw = if let Some(hex) = case["raw_hex"].as_str() {
                (0..hex.len())
                    .step_by(2)
                    .map(|i| u8::from_str_radix(&hex[i..i + 2], 16).unwrap())
                    .collect::<Vec<_>>()
            } else {
                case["raw"].as_str().unwrap().as_bytes().to_vec()
            };
            let value = config_binding::bind_capture(&raw);
            if case["error"].is_string() {
                assert!(value.is_err(), "{case}: {value:?}");
            } else {
                assert_eq!(value.unwrap(), case["bound"], "{case}");
            }
        }
    }
    #[test]
    fn native_cluster_prefix_fixture() {
        let values: Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/discovery-prefix-native.json"
        ))
        .unwrap();
        assert_eq!(values.as_array().unwrap().len(), 70);
        for case in values.as_array().unwrap() {
            let accepted = case["keys"]
                .as_array()
                .unwrap()
                .iter()
                .all(|key| allowed_cluster(key.as_str().unwrap().as_bytes()));
            assert_eq!(accepted, case["accepted"].as_bool().unwrap(), "{case}");
        }
    }
    #[test]
    fn prefix_boundaries() {
        for root in [
            "default",
            "__backup__",
            "owner",
            "capture",
            "task",
            "changefeed",
            "job",
            "meta",
        ] {
            assert!(allowed_cluster(format!("/tidb/cdc/{root}").as_bytes()));
            assert!(allowed_cluster(
                format!("/tidb/cdc/{root}/child").as_bytes()
            ));
            assert!(!allowed_cluster(
                format!("/tidb/cdc/{root}-index/child").as_bytes()
            ));
        }
        assert_eq!(prefix_end(b"/foo"), b"/fop");
        assert_eq!(prefix_end(&[1, 255]), [2]);
        assert_eq!(prefix_end(&[255]), [0]);
    }
    #[tokio::test]
    async fn native_owner_range_contract_and_capture_lookup() {
        let mut f = fixture(vec![
            vec![kv(b"/tidb/cdc/default/foo", b"")],
            vec![kv(b"owner/z", b"b")],
            captures(),
        ])
        .await;
        assert_eq!(discover(&mut f.client).await.unwrap(), "127.0.0.1:8301");
        let requests = f.node.requests.lock().unwrap();
        assert_eq!(requests.len(), 3);
        assert!(requests[0].keys_only && !requests[0].serializable);
        assert_eq!(
            (
                requests[1].sort_order,
                requests[1].sort_target,
                requests[1].limit
            ),
            (1, 2, 1)
        );
        for (request, key) in requests.iter().zip([BASE, OWNER, CAPTURES]) {
            assert_eq!(request.key, key);
            assert_eq!(request.range_end, prefix_end(key));
        }
    }
    #[tokio::test]
    async fn missing_owner_and_ambiguous_cluster_stop_before_capture_lookup() {
        let mut f = fixture(vec![vec![], vec![]]).await;
        assert!(discover(&mut f.client)
            .await
            .unwrap_err()
            .to_string()
            .contains("no leader"));
        assert_eq!(f.node.requests.lock().unwrap().len(), 2);
        let mut f = fixture(vec![vec![kv(b"/tidb/cdc/default-index/x", b"")]]).await;
        assert!(discover(&mut f.client)
            .await
            .unwrap_err()
            .to_string()
            .contains("ErrMultipleCDCClustersExist"));
        assert_eq!(f.node.requests.lock().unwrap().len(), 1);
    }
    #[tokio::test]
    async fn capture_errors_are_not_hidden_by_an_earlier_owner_match() {
        let mut values = captures();
        values.push(kv(b"corrupt", b"{"));
        let mut f = fixture(vec![vec![], vec![kv(b"owner", b"a")], values]).await;
        assert!(discover(&mut f.client).await.is_err());
        let mut f = fixture(vec![vec![], vec![kv(b"owner", b"missing")], captures()]).await;
        assert!(discover(&mut f.client)
            .await
            .unwrap_err()
            .to_string()
            .contains("no capture"));
    }
