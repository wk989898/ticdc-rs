//! Fetch metadata from the ordered TiKV status addresses discovered through PD.
use super::metadata::{decode_encryption_meta, EncryptionMeta, Error};
use crate::{metapb, source::Pd, tls::Transport};
use anyhow::Result;
use std::time::Duration;

#[async_trait::async_trait]
pub trait StoreDiscovery: Send {
    async fn stores(&mut self) -> Result<Vec<metapb::Store>>;
}

#[async_trait::async_trait]
impl StoreDiscovery for Pd {
    async fn stores(&mut self) -> Result<Vec<metapb::Store>> {
        self.all_stores(true).await
    }
}

pub struct TiKvEncryptionHttpClient<D = Pd> {
    discovery: D,
    http: reqwest::Client,
    scheme: &'static str,
}

impl TiKvEncryptionHttpClient<Pd> {
    pub fn new(pd: Pd) -> Result<Self> {
        let tls = pd.tls.clone();
        Self::with_discovery(pd, &tls)
    }
}

pub fn build_status_url(scheme: &str, address: &str, keyspace_id: u32) -> String {
    let base = if address.contains("://") {
        address.trim_end_matches('/').to_owned()
    } else {
        format!("{scheme}://{address}")
    };
    format!("{base}/encryption/get-meta?keyspace_id={keyspace_id}")
}

impl<D: StoreDiscovery> TiKvEncryptionHttpClient<D> {
    fn with_discovery(discovery: D, tls: &Transport) -> Result<Self> {
        Ok(Self {
            discovery,
            http: tls.http().timeout(Duration::from_secs(5)).build()?,
            scheme: if tls.cli_tls_enabled() {
                "https"
            } else {
                "http"
            },
        })
    }

    pub async fn get_keyspace_encryption_meta(
        &mut self,
        keyspace_id: u32,
    ) -> Result<EncryptionMeta> {
        let stores = self.discovery.stores().await?;
        let mut last_error = None;
        for store in stores {
            if store.status_address.is_empty()
                || store.labels.iter().any(|label| {
                    label.key == "engine"
                        && matches!(label.value.as_str(), "tiflash" | "tiflash_compute")
                })
            {
                continue;
            }
            match self
                .fetch_from_store(&store.status_address, keyspace_id)
                .await
            {
                Ok(meta) => return Ok(meta),
                Err(error) => last_error = Some(error),
            }
        }
        Err(last_error.unwrap_or_else(|| Error::MetaNotFound.into()))
    }

    async fn fetch_from_store(&self, address: &str, keyspace_id: u32) -> Result<EncryptionMeta> {
        let url = build_status_url(self.scheme, address, keyspace_id);
        let response = self.http.get(url).send().await?;
        let status = response.status();
        let body = response.bytes().await?;
        if status == reqwest::StatusCode::NOT_FOUND {
            return Err(Error::MetaNotFound.into());
        }
        anyhow::ensure!(
            status.is_success(),
            "[{}] {}",
            status.as_u16(),
            String::from_utf8_lossy(&body)
        );
        let meta = decode_encryption_meta(&body).map_err(|error| {
            if error.native_code().is_some() {
                anyhow::Error::new(error)
            } else {
                anyhow::Error::new(error.clone())
                    .context(format!("protobuf decode failed: {error}"))
            }
        })?;
        if meta.keyspace_id != 0 && meta.keyspace_id != keyspace_id {
            log::warn!(
                "encryption meta keyspace ID mismatch: requested={keyspace_id} received={}",
                meta.keyspace_id
            );
        }
        Ok(meta)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::encryption::{format::encode_data_key_id_24be, metadata::EncryptionEpoch};
    use axum::{
        body::Body,
        http::{Request, StatusCode},
        response::IntoResponse,
        Router,
    };
    use prost::Message;
    use std::{
        collections::BTreeMap,
        sync::{Arc, Mutex},
    };

    #[derive(Clone, PartialEq, Message)]
    struct EpochPb {
        #[prost(uint64, tag = "1")]
        file_id: u64,
        #[prost(uint32, tag = "2")]
        data_key_id: u32,
        #[prost(uint64, tag = "3")]
        created_at: u64,
    }
    #[derive(Clone, PartialEq, Message)]
    struct MasterPb {
        #[prost(string, tag = "1")]
        vendor: String,
        #[prost(string, tag = "2")]
        cmek_id: String,
        #[prost(string, tag = "3")]
        region: String,
        #[prost(string, tag = "4")]
        endpoint: String,
        #[prost(bytes = "vec", tag = "5")]
        ciphertext: Vec<u8>,
    }
    #[derive(Clone, PartialEq, Message)]
    struct DataKeyPb {
        #[prost(bytes = "vec", tag = "1")]
        ciphertext: Vec<u8>,
    }
    #[derive(Clone, PartialEq, Message)]
    struct MetaPb {
        #[prost(uint32, tag = "1")]
        keyspace_id: u32,
        #[prost(message, optional, tag = "2")]
        current: Option<EpochPb>,
        #[prost(message, optional, tag = "3")]
        master_key: Option<MasterPb>,
        #[prost(btree_map = "uint32, message", tag = "4")]
        data_keys: BTreeMap<u32, DataKeyPb>,
        #[prost(message, repeated, tag = "5")]
        history: Vec<EpochPb>,
    }

    fn original_payload(first: bool) -> MetaPb {
        MetaPb {
            keyspace_id: if first { 1 } else { 2 },
            current: Some(EpochPb {
                file_id: 1,
                data_key_id: 0x010203,
                created_at: if first { 0 } else { 123 },
            }),
            master_key: Some(MasterPb {
                vendor: if first { "aws-kms" } else { "aws" }.into(),
                cmek_id: if first { "cmek-1" } else { "cmek-2" }.into(),
                region: if first { "us-west-1" } else { "eu-west-2" }.into(),
                endpoint: if first { "" } else { "http://0.0.0.0:8080" }.into(),
                ciphertext: if first {
                    (0..32).collect()
                } else {
                    vec![1, 2, 3, 4]
                },
            }),
            data_keys: BTreeMap::from([(
                0x010203,
                DataKeyPb {
                    ciphertext: if first {
                        (0..32).rev().collect()
                    } else {
                        vec![9, 8, 7, 6]
                    },
                },
            )]),
            history: if first {
                vec![]
            } else {
                vec![EpochPb {
                    file_id: 2,
                    data_key_id: 0x010203,
                    created_at: 124,
                }]
            },
        }
    }

    struct FakePd {
        stores: Vec<metapb::Store>,
        error: Option<String>,
    }
    #[async_trait::async_trait]
    impl StoreDiscovery for FakePd {
        async fn stores(&mut self) -> Result<Vec<metapb::Store>> {
            if let Some(message) = &self.error {
                anyhow::bail!("{message}")
            }
            Ok(self.stores.clone())
        }
    }
    struct HttpFixture {
        address: String,
        task: tokio::task::JoinHandle<()>,
    }
    impl Drop for HttpFixture {
        fn drop(&mut self) {
            self.task.abort();
        }
    }
    async fn server(
        name: &str,
        status: u16,
        body: Vec<u8>,
        requests: Arc<Mutex<Vec<String>>>,
        content_type: &'static str,
    ) -> HttpFixture {
        let name = name.to_owned();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap().to_string();
        let app = Router::new().fallback(move |request: Request<Body>| {
            let requests = requests.clone();
            let body = body.clone();
            let name = name.clone();
            async move {
                requests.lock().unwrap().push(format!(
                    "{name}:{}:{}",
                    request.method(),
                    request.uri()
                ));
                (
                    StatusCode::from_u16(status).unwrap(),
                    [("content-type", content_type)],
                    body,
                )
                    .into_response()
            }
        });
        HttpFixture {
            address,
            task: tokio::spawn(async move {
                axum::serve(listener, app).await.unwrap();
            }),
        }
    }
    fn store(id: u64, address: &str) -> metapb::Store {
        metapb::Store {
            id,
            status_address: address.into(),
            ..Default::default()
        }
    }
    fn client(stores: Vec<metapb::Store>) -> TiKvEncryptionHttpClient<FakePd> {
        TiKvEncryptionHttpClient::with_discovery(
            FakePd {
                stores,
                error: None,
            },
            &Transport::default(),
        )
        .unwrap()
    }
    fn code(error: &anyhow::Error) -> Option<&'static str> {
        error.downcast_ref::<Error>().and_then(Error::native_code)
    }

    #[tokio::test]
    async fn original_tikv_encryption_http_client_get_keyspace_encryption_meta() {
        let requests = Arc::new(Mutex::new(vec![]));
        let srv = server(
            "original",
            200,
            original_payload(true).encode_to_vec(),
            requests.clone(),
            "application/protobuf",
        )
        .await;
        let mut pd_store = store(1, &srv.address);
        pd_store.address = "unused".into();
        let meta = client(vec![pd_store])
            .get_keyspace_encryption_meta(1)
            .await
            .unwrap();
        assert_eq!(meta.keyspace_id, 1);
        assert_eq!(meta.current.data_key_id, 0x010203);
        assert_eq!(
            encode_data_key_id_24be(meta.current.data_key_id)
                .unwrap()
                .as_bytes(),
            &[1, 2, 3]
        );
        assert_eq!(meta.data_keys.get(&0x010203).unwrap().ciphertext.len(), 32);
        assert_eq!(
            *requests.lock().unwrap(),
            ["original:GET:/encryption/get-meta?keyspace_id=1"]
        );
    }
    #[tokio::test]
    async fn original_tikv_encryption_http_client_get_keyspace_encryption_meta_from_protobuf() {
        let requests = Arc::new(Mutex::new(vec![]));
        let srv = server(
            "original",
            200,
            original_payload(false).encode_to_vec(),
            requests,
            "application/protobuf",
        )
        .await;
        let meta = client(vec![store(1, &srv.address)])
            .get_keyspace_encryption_meta(2)
            .await
            .unwrap();
        assert_eq!(meta.keyspace_id, 2);
        assert_eq!(meta.current.data_key_id, 0x010203);
        assert_eq!(meta.master_key.vendor, "aws");
        assert_eq!(meta.data_keys[&0x010203].ciphertext, [9, 8, 7, 6]);
        assert_eq!(
            meta.history,
            [EncryptionEpoch {
                file_id: 2,
                data_key_id: 0x010203,
                created_at: 124
            }]
        );
    }
    #[tokio::test]
    async fn original_tikv_encryption_http_client_not_found_returns_meta_not_found() {
        let srv = server(
            "original",
            404,
            b"not found".to_vec(),
            Default::default(),
            "text/plain",
        )
        .await;
        let error = client(vec![store(1, &srv.address)])
            .get_keyspace_encryption_meta(1)
            .await
            .unwrap_err();
        assert_eq!(code(&error), Some("CDC:ErrEncryptionMetaNotFound"));
    }
    #[tokio::test]
    async fn original_tikv_encryption_http_client_rejects_version_zero_meta() {
        let mut payload = original_payload(true);
        payload.current.as_mut().unwrap().data_key_id = 66048;
        let key = payload.data_keys.remove(&66051).unwrap();
        payload.data_keys.insert(66048, key);
        payload.master_key.as_mut().unwrap().ciphertext = vec![0, 1, 2];
        payload.data_keys.get_mut(&66048).unwrap().ciphertext = vec![1, 2, 3];
        let srv = server(
            "original",
            200,
            payload.encode_to_vec(),
            Default::default(),
            "application/protobuf",
        )
        .await;
        let error = client(vec![store(1, &srv.address)])
            .get_keyspace_encryption_meta(1)
            .await
            .unwrap_err();
        assert_eq!(code(&error), Some("CDC:ErrEncryptionFailed"));
    }
    #[tokio::test]
    async fn original_tikv_encryption_http_client_rejects_meta_missing_current_data_key() {
        let mut payload = original_payload(true);
        payload.data_keys.clear();
        payload.data_keys.insert(
            66052,
            DataKeyPb {
                ciphertext: vec![1, 2, 3],
            },
        );
        payload.master_key.as_mut().unwrap().ciphertext = vec![0, 1, 2];
        let srv = server(
            "original",
            200,
            payload.encode_to_vec(),
            Default::default(),
            "application/protobuf",
        )
        .await;
        let error = client(vec![store(1, &srv.address)])
            .get_keyspace_encryption_meta(1)
            .await
            .unwrap_err();
        assert_eq!(code(&error), Some("CDC:ErrDataKeyNotFound"));
    }

    fn fixture() -> serde_json::Value {
        serde_json::from_str(include_str!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/fixtures/original-encryption-meta-cases.json"
        )))
        .unwrap()
    }

    #[test]
    fn status_scheme_requires_complete_tls_credentials_and_preserves_explicit_scheme() {
        let directory = concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/integration_tests/_certificates"
        );
        let ca_only = Transport::new(
            crate::tls::Spec {
                ca: format!("{directory}/ca.pem"),
                ..Default::default()
            },
            false,
        )
        .unwrap();
        assert!(ca_only.active());
        let discovery = || FakePd {
            stores: vec![],
            error: None,
        };
        let ca_client = TiKvEncryptionHttpClient::with_discovery(discovery(), &ca_only).unwrap();
        assert_eq!(ca_client.scheme, "http");
        let complete = Transport::new(
            crate::tls::Spec {
                ca: format!("{directory}/ca.pem"),
                cert: format!("{directory}/client.pem"),
                key: format!("{directory}/client-key.pem"),
                ..Default::default()
            },
            false,
        )
        .unwrap();
        let tls_client = TiKvEncryptionHttpClient::with_discovery(discovery(), &complete).unwrap();
        assert_eq!(tls_client.scheme, "https");
        assert_eq!(
            build_status_url(tls_client.scheme, "http://status:20180/", 1),
            "http://status:20180/encryption/get-meta?keyspace_id=1"
        );
    }
    #[test]
    fn status_url_observations_preserve_schemes_paths_and_slashes() {
        let fixture = fixture();
        let rows = fixture["observations"]["urls"].as_array().unwrap();
        assert_eq!(rows.len(), 12);
        for row in rows {
            assert_eq!(
                build_status_url(
                    row["scheme"].as_str().unwrap(),
                    row["address"].as_str().unwrap(),
                    u32::MAX
                ),
                row["url"]
            );
        }
    }
    #[tokio::test]
    async fn store_routing_observations_preserve_skips_retry_order_and_last_error() {
        let fixture = fixture();
        let rows = fixture["observations"]["routing"].as_array().unwrap();
        assert_eq!(rows.len(), 5);
        for row in rows {
            let requests = Arc::new(Mutex::new(vec![]));
            let first = server(
                "first",
                500,
                b"first failed".to_vec(),
                requests.clone(),
                "text/plain",
            )
            .await;
            let missing = server(
                "missing",
                404,
                b"missing".to_vec(),
                requests.clone(),
                "text/plain",
            )
            .await;
            let valid = fixture["observations"]["decode"]
                .as_array()
                .unwrap()
                .iter()
                .find(|r| r["name"] == "valid")
                .unwrap();
            let hex = valid["payload_hex"].as_str().unwrap();
            let payload = (0..hex.len())
                .step_by(2)
                .map(|n| u8::from_str_radix(&hex[n..n + 2], 16).unwrap())
                .collect();
            let ok = server("ok", 200, payload, requests.clone(), "application/protobuf").await;
            let mut error = None;
            let stores = match row["name"].as_str().unwrap() {
                "skip_engines_and_retry" => {
                    let mut a = store(1, &ok.address);
                    a.labels.push(metapb::StoreLabel {
                        key: "engine".into(),
                        value: "tiflash".into(),
                    });
                    let mut b = store(2, &ok.address);
                    b.labels.push(metapb::StoreLabel {
                        key: "engine".into(),
                        value: "tiflash_compute".into(),
                    });
                    vec![
                        a,
                        b,
                        store(3, ""),
                        store(4, &first.address),
                        store(5, &missing.address),
                        store(6, &ok.address),
                    ]
                }
                "last_not_found" => vec![store(1, &first.address), store(2, &missing.address)],
                "last_server_error" => vec![store(1, &missing.address), store(2, &first.address)],
                "no_stores" => vec![],
                "pd_error" => {
                    error = Some("PD list unavailable".into());
                    vec![]
                }
                _ => unreachable!(),
            };
            let mut client = TiKvEncryptionHttpClient::with_discovery(
                FakePd { stores, error },
                &Transport::default(),
            )
            .unwrap();
            let result = client.get_keyspace_encryption_meta(1).await;
            if row["meta"].is_null() {
                let error = result.unwrap_err();
                assert_eq!(code(&error).unwrap_or(""), row["code"]);
                assert_eq!(error.to_string(), row["error"]);
            } else {
                let meta = result.unwrap();
                assert_eq!(meta.keyspace_id, 1);
                assert_eq!(meta.current.data_key_id, 66051);
            }
            assert_eq!(
                serde_json::to_value(&*requests.lock().unwrap()).unwrap(),
                row["requests"]
            );
        }
    }

    #[tokio::test]
    async fn protobuf_decoding_ignores_content_type_and_preserves_error_classes() {
        let srv = server(
            "wrong-content-type",
            200,
            original_payload(true).encode_to_vec(),
            Default::default(),
            "application/json",
        )
        .await;
        assert_eq!(
            client(vec![store(1, &srv.address)])
                .get_keyspace_encryption_meta(1)
                .await
                .unwrap()
                .current
                .data_key_id,
            66051
        );
        let invalid = server(
            "invalid",
            200,
            b"{\"keyspace_id\":1}".to_vec(),
            Default::default(),
            "application/json",
        )
        .await;
        let error = client(vec![store(1, &invalid.address)])
            .get_keyspace_encryption_meta(1)
            .await
            .unwrap_err();
        assert!(code(&error).is_none());
        assert!(error.to_string().starts_with("protobuf decode failed:"));
    }

    #[tokio::test]
    async fn request_deadline_includes_response_body_and_cancellation_stops_retrying() {
        use tokio_stream::StreamExt;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap().to_string();
        let requests = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let observed = requests.clone();
        let app = Router::new().fallback(move || {
            observed.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            async move {
                let (sender, receiver) = tokio::sync::mpsc::channel::<Vec<u8>>(1);
                let stream =
                    tokio_stream::wrappers::ReceiverStream::new(receiver).map(move |bytes| {
                        let _ = &sender;
                        Ok::<_, std::io::Error>(bytes)
                    });
                Body::from_stream(stream)
            }
        });
        let _server = HttpFixture {
            address: address.clone(),
            task: tokio::spawn(async move {
                axum::serve(listener, app).await.unwrap();
            }),
        };
        let mut timed = client(vec![store(1, &address)]);
        let started = tokio::time::Instant::now();
        let error = tokio::time::timeout(
            Duration::from_secs(7),
            timed.get_keyspace_encryption_meta(1),
        )
        .await
        .unwrap()
        .unwrap_err();
        assert!(error.downcast_ref::<reqwest::Error>().unwrap().is_timeout());
        assert!(started.elapsed() >= Duration::from_secs(4));
        let mut cancelled = client(vec![store(1, &address), store(2, &address)]);
        assert!(tokio::time::timeout(
            Duration::from_millis(80),
            cancelled.get_keyspace_encryption_meta(1)
        )
        .await
        .is_err());
        tokio::time::sleep(Duration::from_millis(30)).await;
        assert_eq!(requests.load(std::sync::atomic::Ordering::SeqCst), 2);
    }

    mod pd {
        use super::*;
        use crate::pdpb;
        use std::sync::atomic::{AtomicUsize, Ordering};
        use tokio_stream::wrappers::{ReceiverStream, TcpListenerStream};
        use tonic::{Request, Response, Status};

        struct State {
            mode: AtomicUsize,
            members: AtomicUsize,
            requests: Mutex<Vec<(String, pdpb::GetAllStoresRequest)>>,
        }
        #[derive(Clone)]
        struct Rpc(Arc<State>);
        #[tonic::async_trait]
        impl pdpb::pd_server::Pd for Rpc {
            type TsoStream = ReceiverStream<std::result::Result<pdpb::TsoResponse, Status>>;
            async fn tso(
                &self,
                _: Request<tonic::Streaming<pdpb::TsoRequest>>,
            ) -> std::result::Result<Response<Self::TsoStream>, Status> {
                Err(Status::unimplemented("unused"))
            }
            async fn get_members(
                &self,
                _: Request<pdpb::GetMembersRequest>,
            ) -> std::result::Result<Response<pdpb::GetMembersResponse>, Status> {
                let call = self.0.members.fetch_add(1, Ordering::SeqCst) + 1;
                Ok(Response::new(pdpb::GetMembersResponse {
                    header: Some(pdpb::ResponseHeader {
                        cluster_id: 42,
                        error: None,
                    }),
                    members: vec![],
                    leader: Some(pdpb::Member {
                        client_urls: vec![format!("http://leader-{call}:2379")],
                    }),
                }))
            }
            async fn get_all_stores(
                &self,
                request: Request<pdpb::GetAllStoresRequest>,
            ) -> std::result::Result<Response<pdpb::GetAllStoresResponse>, Status> {
                let forwarded = request
                    .metadata()
                    .get("pd-forwarded-host")
                    .unwrap()
                    .to_str()
                    .unwrap()
                    .to_owned();
                self.0
                    .requests
                    .lock()
                    .unwrap()
                    .push((forwarded, request.into_inner()));
                let mode = self.0.mode.load(Ordering::SeqCst);
                if mode == 4 {
                    return Err(Status::unavailable("PD list unavailable"));
                }
                Ok(Response::new(pdpb::GetAllStoresResponse {
                    header: if mode == 3 {
                        None
                    } else {
                        Some(pdpb::ResponseHeader {
                            cluster_id: if mode == 1 { 43 } else { 42 },
                            error: if mode == 2 {
                                Some(pdpb::Error {
                                    r#type: 1,
                                    message: "PD says no".into(),
                                })
                            } else {
                                None
                            },
                        })
                    },
                    stores: vec![metapb::Store {
                        id: 17,
                        address: "kv:20160".into(),
                        status_address: "kv:20180".into(),
                        labels: vec![metapb::StoreLabel {
                            key: "engine".into(),
                            value: "tikv".into(),
                        }],
                    }],
                }))
            }
            async fn get_region(
                &self,
                _: Request<pdpb::GetRegionRequest>,
            ) -> std::result::Result<Response<pdpb::GetRegionResponse>, Status> {
                Err(Status::unimplemented("unused"))
            }
            async fn get_region_by_id(
                &self,
                _: Request<pdpb::GetRegionByIdRequest>,
            ) -> std::result::Result<Response<pdpb::GetRegionResponse>, Status> {
                Err(Status::unimplemented("unused"))
            }
            async fn get_store(
                &self,
                _: Request<pdpb::GetStoreRequest>,
            ) -> std::result::Result<Response<pdpb::GetStoreResponse>, Status> {
                Err(Status::unimplemented("unused"))
            }
            async fn get_gc_safe_point(
                &self,
                _: Request<pdpb::GetGcSafePointRequest>,
            ) -> std::result::Result<Response<pdpb::GetGcSafePointResponse>, Status> {
                Err(Status::unimplemented("unused"))
            }
            async fn update_service_gc_safe_point(
                &self,
                _: Request<pdpb::UpdateServiceGcSafePointRequest>,
            ) -> std::result::Result<Response<pdpb::UpdateServiceGcSafePointResponse>, Status>
            {
                Err(Status::unimplemented("unused"))
            }
        }

        #[tokio::test]
        async fn real_pd_store_rpc_uses_fresh_forwarding_excludes_tombstones_and_validates_headers()
        {
            let state = Arc::new(State {
                mode: AtomicUsize::new(0),
                members: AtomicUsize::new(0),
                requests: Mutex::new(vec![]),
            });
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let address = listener.local_addr().unwrap().to_string();
            let service = pdpb::pd_server::PdServer::new(Rpc(state.clone()));
            let _server = HttpFixture {
                address: address.clone(),
                task: tokio::spawn(async move {
                    tonic::transport::Server::builder()
                        .add_service(service)
                        .serve_with_incoming(TcpListenerStream::new(listener))
                        .await
                        .unwrap();
                }),
            };
            let mut pd = Pd::connect(&format!("http://{address}")).await.unwrap();
            let startup_members = state.members.load(Ordering::SeqCst);
            let stores = pd.all_stores(true).await.unwrap();
            assert_eq!(stores.len(), 1);
            assert_eq!(stores[0].id, 17);
            assert_eq!(stores[0].status_address, "kv:20180");
            assert_eq!(stores[0].labels[0].value, "tikv");
            pd.all_stores(false).await.unwrap();
            state.mode.store(1, Ordering::SeqCst);
            let error = TiKvEncryptionHttpClient::new(pd.clone())
                .unwrap()
                .get_keyspace_encryption_meta(1)
                .await
                .unwrap_err();
            assert!(error.to_string().contains("PD stores cluster mismatch"));
            assert_eq!(code(&error), None);
            for (mode, message) in [
                (2, "PD says no"),
                (3, "missing PD header"),
                (4, "PD list unavailable"),
            ] {
                state.mode.store(mode, Ordering::SeqCst);
                assert!(pd
                    .all_stores(true)
                    .await
                    .unwrap_err()
                    .to_string()
                    .contains(message));
            }
            let requests = state.requests.lock().unwrap();
            assert_eq!(requests.len(), 6);
            for (index, (forwarded, request)) in requests.iter().enumerate() {
                assert_eq!(
                    forwarded,
                    &format!("http://leader-{}:2379", startup_members + index + 1)
                );
                assert_eq!(request.header.as_ref().unwrap().cluster_id, 42);
                assert_eq!(request.exclude_tombstone_stores, index != 1);
            }
        }
    }
}
