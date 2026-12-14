use super::*;
use serde_json::Value;
use tokio::sync::oneshot;

struct Fixture {
    root: std::path::PathBuf,
    value: Value,
}
impl Fixture {
    fn new() -> Self {
        let root = std::env::temp_dir().join(format!("ticdc-tls-{}", uuid::Uuid::new_v4()));
        fs::create_dir(&root).unwrap();
        let value: Value =
            serde_json::from_str(include_str!("../../../tests/fixtures/tls-native.json")).unwrap();
        for (name, id) in value["identities"].as_object().unwrap() {
            fs::write(
                root.join(format!("{name}.pem")),
                id["cert"].as_str().unwrap(),
            )
            .unwrap();
            fs::write(
                root.join(format!("{name}-key.pem")),
                id["key"].as_str().unwrap(),
            )
            .unwrap();
        }
        Self { root, value }
    }
    fn path(&self, name: &str) -> String {
        self.root.join(name).to_string_lossy().into_owned()
    }
    fn policy(&self, value: &Value) -> Spec {
        let ca = value["ca"].as_str().unwrap();
        let id = value["identity"].as_str().unwrap();
        Spec {
            ca: if ca.is_empty() {
                String::new()
            } else {
                self.path(&format!("{ca}.pem"))
            },
            cert: if id.is_empty() {
                String::new()
            } else {
                self.path(&format!("{id}.pem"))
            },
            key: if id.is_empty() {
                String::new()
            } else {
                self.path(&format!("{id}-key.pem"))
            },
            allowed: value["allowed"].as_array().map_or_else(Vec::new, |v| {
                v.iter().map(|v| v.as_str().unwrap().to_owned()).collect()
            }),
            mtls: value["mtls"].as_bool().unwrap(),
        }
    }
}
impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.root);
    }
}
async fn server(
    transport: &Transport,
) -> (
    std::net::SocketAddr,
    oneshot::Sender<()>,
    tokio::task::JoinHandle<()>,
) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let (stop, stopped) = oneshot::channel();
    let tls = transport.server_config().unwrap();
    let task = tokio::spawn(async move {
        serve(
            listener,
            axum::Router::new().route("/", axum::routing::get(|| async { "ok" })),
            tls,
            async {
                let _ = stopped.await;
            },
        )
        .await
        .unwrap();
    });
    (address, stop, task)
}
#[tokio::test]
async fn native_tls_handshakes_enforce_verified_chain_cn_eku_expiry_and_hostname() {
    let fixture = Fixture::new();
    let cases = fixture.value["cases"].as_array().unwrap();
    assert_eq!(cases.len(), 73);
    for case in cases {
        // Native oracle calls ToTLSConfigWithVerify directly, without the
        // server constructor's separate AddSelfCommonName step.
        let inbound = Transport::new(fixture.policy(&case["server"]), false).unwrap();
        let outbound = Transport::new(fixture.policy(&case["client"]), false).unwrap();
        let (address, stop, task) = server(&inbound).await;
        let host = case["host"].as_str().unwrap();
        let client = outbound
            .http()
            .resolve(host, address)
            .pool_max_idle_per_host(0)
            .timeout(Duration::from_secs(2))
            .build()
            .unwrap();
        let result = client
            .get(format!("https://{host}:{}/", address.port()))
            .send()
            .await;
        let accepted = match result {
            Ok(response) => {
                response.status().is_success() && response.text().await.unwrap_or_default() == "ok"
            }
            Err(_) => false,
        };
        drop(client);
        let _ = stop.send(());
        task.await.unwrap();
        assert_eq!(accepted, case["ok"].as_bool().unwrap(), "{}", case["name"]);
    }
}
#[tokio::test]
async fn identities_reload_on_new_http_handshakes_and_self_cn_allows_peers() {
    let fixture = Fixture::new();
    let server_policy =
        serde_json::json!({"ca":"root","identity":"server","allowed":["client"],"mtls":false});
    let server_transport = Transport::new(fixture.policy(&server_policy), true).unwrap();
    let (address, stop, task) = server(&server_transport).await;
    // Own CN is appended to both inbound and outbound HTTP policy, as native
    // NewServer does; the same capture credentials can call another capture.
    let peer = server_transport
        .http()
        .pool_max_idle_per_host(0)
        .timeout(Duration::from_secs(2))
        .build()
        .unwrap();
    let url = format!("https://{address}/");
    assert!(peer.get(&url).send().await.unwrap().status().is_success());
    let policy = serde_json::json!({"ca":"root","identity":"client","allowed":[],"mtls":false});
    let client = Transport::new(fixture.policy(&policy), false)
        .unwrap()
        .http()
        .pool_max_idle_per_host(0)
        .timeout(Duration::from_secs(2))
        .build()
        .unwrap();
    assert!(client.get(&url).send().await.is_ok());
    fs::copy(fixture.path("unknown.pem"), fixture.path("client.pem")).unwrap();
    fs::copy(
        fixture.path("unknown-key.pem"),
        fixture.path("client-key.pem"),
    )
    .unwrap();
    assert!(client.get(&url).send().await.is_err());
    fs::write(
        fixture.path("client.pem"),
        fixture.value["identities"]["client"]["cert"]
            .as_str()
            .unwrap(),
    )
    .unwrap();
    fs::write(
        fixture.path("client-key.pem"),
        fixture.value["identities"]["client"]["key"]
            .as_str()
            .unwrap(),
    )
    .unwrap();
    assert!(client.get(&url).send().await.is_ok());
    fs::write(fixture.path("server-key.pem"), "invalid private key").unwrap();
    assert!(client.get(&url).send().await.is_err());
    fs::write(
        fixture.path("server-key.pem"),
        fixture.value["identities"]["server"]["key"]
            .as_str()
            .unwrap(),
    )
    .unwrap();
    assert!(client.get(&url).send().await.is_ok());
    drop(client);
    drop(peer);
    let _ = stop.send(());
    task.await.unwrap();
}
#[test]
fn ca_loading_and_transport_scope() {
    let fixture = Fixture::new();
    let empty = Transport::new(
        Spec {
            cert: "missing".into(),
            key: "missing".into(),
            ..Default::default()
        },
        false,
    )
    .unwrap();
    assert!(!empty.active());
    assert_eq!(empty.uri("127.0.0.1:1", "/x"), "http://127.0.0.1:1/x");
    fs::write(fixture.path("invalid.pem"), "not a certificate").unwrap();
    assert!(Transport::new(
        Spec {
            ca: fixture.path("invalid.pem"),
            ..Default::default()
        },
        false
    )
    .is_err());
    let ca_only = Transport::new(
        Spec {
            ca: fixture.path("root.pem"),
            ..Default::default()
        },
        false,
    )
    .unwrap();
    assert!(ca_only.active());
    assert_eq!(ca_only.uri("127.0.0.1:1", "/x"), "https://127.0.0.1:1/x");
    assert_eq!(
        Transport::default().uri("127.0.0.1:1", "/x"),
        "http://127.0.0.1:1/x"
    );
}

#[tokio::test]
async fn grpc_keeps_secure_origin_and_reloads_identity_without_http_cn_policy() {
    use prost::Message;
    let fixture = Fixture::new();
    let inbound = Transport::new(
        fixture.policy(
            &serde_json::json!({"ca":"root","identity":"server","allowed":["client"],"mtls":true}),
        ),
        false,
    )
    .unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let response = crate::pdpb::GetMembersResponse {
        members: Vec::new(),
        header: Some(crate::pdpb::ResponseHeader {
            cluster_id: 42,
            error: None,
        }),
        leader: None,
    };
    let data = response.encode_to_vec();
    let mut frame = vec![0];
    frame.extend((data.len() as u32).to_be_bytes());
    frame.extend(data);
    let router = axum::Router::new().route(
        "/pdpb.PD/GetMembers",
        axum::routing::post(move |request: axum::extract::Request| {
            let frame = frame.clone();
            async move {
                assert_eq!(request.uri().scheme_str(), Some("https"));
                (
                    [("content-type", "application/grpc"), ("grpc-status", "0")],
                    frame,
                )
            }
        }),
    );
    let (stop, stopped) = oneshot::channel();
    let config = inbound.server_config().unwrap();
    let task = tokio::spawn(async move {
        serve(listener, router, config, async {
            let _ = stopped.await;
        })
        .await
        .unwrap();
    });
    let mut policy=fixture.policy(&serde_json::json!({"ca":"root","identity":"client","allowed":["wrong-http-cn"],"mtls":false}));
    let outbound = Transport::new(policy.clone(), false).unwrap();
    let url = format!("https://{address}");
    async fn request(tls: &Transport, url: &str) -> Result<u64> {
        let channel = tls.channel(url).await?;
        Ok(crate::pdpb::pd_client::PdClient::new(channel)
            .get_members(crate::pdpb::GetMembersRequest::default())
            .await?
            .into_inner()
            .header
            .unwrap()
            .cluster_id)
    }
    assert_eq!(request(&outbound, &url).await.unwrap(), 42);
    fs::copy(fixture.path("unknown.pem"), fixture.path("client.pem")).unwrap();
    fs::copy(
        fixture.path("unknown-key.pem"),
        fixture.path("client-key.pem"),
    )
    .unwrap();
    assert!(request(&outbound, &url).await.is_err());
    fs::write(
        fixture.path("client.pem"),
        fixture.value["identities"]["client"]["cert"]
            .as_str()
            .unwrap(),
    )
    .unwrap();
    fs::write(
        fixture.path("client-key.pem"),
        fixture.value["identities"]["client"]["key"]
            .as_str()
            .unwrap(),
    )
    .unwrap();
    assert_eq!(request(&outbound, &url).await.unwrap(), 42);
    policy.ca = fixture.path("foreign.pem");
    assert!(request(&Transport::new(policy, false).unwrap(), &url)
        .await
        .is_err());
    assert!(
        request(&outbound, &format!("https://localhost:{}", address.port()))
            .await
            .is_err()
    );
    let _ = stop.send(());
    task.await.unwrap();
}
