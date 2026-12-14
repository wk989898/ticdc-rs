use super::{native_wire_tests::Peer, *};
use ::pulsar::{message::proto::command_get_topics_of_namespace::Mode, TopicLookup};
use serde_json::json;
use std::sync::atomic::{AtomicUsize, Ordering};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

struct HttpPeer {
    url: String,
    requests: Arc<Mutex<Vec<(String, String)>>>,
    accepted: Arc<AtomicUsize>,
    task: tokio::task::JoinHandle<()>,
}

impl HttpPeer {
    async fn start(
        broker: &str,
        partitions: u32,
        tls: Option<tokio_rustls::TlsAcceptor>,
        status: u16,
        delay: Duration,
    ) -> Self {
        Self::start_timing(broker, partitions, tls, status, delay, Duration::ZERO).await
    }

    async fn start_timing(
        broker: &str,
        partitions: u32,
        tls: Option<tokio_rustls::TlsAcceptor>,
        status: u16,
        delay: Duration,
        handshake_delay: Duration,
    ) -> Self {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!(
            "{}://{}",
            if tls.is_some() { "https" } else { "http" },
            listener.local_addr().unwrap()
        );
        let requests = Arc::new(Mutex::new(Vec::new()));
        let captured = requests.clone();
        let accepted = Arc::new(AtomicUsize::new(0));
        let connections_accepted = accepted.clone();
        let broker = broker.to_owned();
        let task = tokio::spawn(async move {
            let mut connections = tokio::task::JoinSet::new();
            loop {
                let (stream, _) = listener.accept().await.unwrap();
                connections_accepted.fetch_add(1, Ordering::SeqCst);
                let (tls, captured, broker) = (tls.clone(), captured.clone(), broker.clone());
                connections.spawn(async move {
                    match tls {
                        Some(tls) => {
                            tokio::time::sleep(handshake_delay).await;
                            if let Ok(stream) = tls.accept(stream).await {
                                http_connection(
                                    stream, captured, broker, partitions, status, delay,
                                )
                                .await;
                            }
                        }
                        None => {
                            http_connection(stream, captured, broker, partitions, status, delay)
                                .await
                        }
                    }
                });
            }
        });
        Self {
            url,
            requests,
            accepted,
            task,
        }
    }
}

impl Drop for HttpPeer {
    fn drop(&mut self) {
        self.task.abort();
    }
}

async fn http_connection<S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin>(
    mut stream: S,
    requests: Arc<Mutex<Vec<(String, String)>>>,
    broker: String,
    partitions: u32,
    status: u16,
    delay: Duration,
) {
    let mut header = Vec::new();
    while !header.ends_with(b"\r\n\r\n") {
        let byte = match stream.read_u8().await {
            Ok(byte) => byte,
            Err(_) => return,
        };
        header.push(byte);
        assert!(header.len() < 32 * 1024);
    }
    let header = String::from_utf8(header).unwrap();
    let path = header
        .lines()
        .next()
        .unwrap()
        .split_whitespace()
        .nth(1)
        .unwrap()
        .to_owned();
    let auth = header
        .lines()
        .find_map(|line| {
            let (name, value) = line.split_once(':')?;
            name.eq_ignore_ascii_case("authorization")
                .then(|| value.trim().to_owned())
        })
        .unwrap_or_default();
    requests.lock().await.push((path.clone(), auth));
    tokio::time::sleep(delay).await;
    let body = if path.ends_with("/topics") || path.ends_with("/destinations") {
        json!(["persistent://public/default/native-options"]).to_string()
    } else if path.contains("/partitions?") {
        json!({"partitions":partitions}).to_string()
    } else {
        json!({"brokerUrl":broker,"brokerUrlTls":broker}).to_string()
    };
    let reply = format!("HTTP/1.1 {status} fixture\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len());
    let _ = stream.write_all(reply.as_bytes()).await;
}

fn native_spec(http: &HttpPeer, topic: &str, config: Value) -> Spec {
    let uri = format!("{}/{}", http.url.replacen("http", "pulsar+http", 1), topic);
    let replica = json!({"sink":{"pulsar_config":config}});
    let mut spec = Spec::parse_native(&uri, &replica).unwrap();
    spec.apply_replica(&replica).unwrap();
    spec
}

async fn send(spec: &Spec) -> Result<()> {
    let client = spec.client().await?;
    let mut producer = client
        .producer()
        .with_topic(&spec.topic)
        .with_options(spec.native_options.as_ref().unwrap().producer_options())
        .build()
        .await?;
    spec.publish(
        &mut producer,
        ::pulsar::producer::Message {
            payload: b"http-discovered-producer".to_vec(),
            ..Default::default()
        },
    )
    .await?;
    producer.close().await?;
    Ok(())
}

#[tokio::test]
async fn native_http_discovery_drives_partitioned_producers_and_namespace_queries() {
    let broker = Peer::start(Duration::ZERO, false).await;
    let http = HttpPeer::start(&broker.uri, 2, None, 200, Duration::ZERO).await;
    let spec = native_spec(&http, "native-options", json!({"batching_max_messages":1}));
    send(&spec).await.unwrap();
    let client = spec.client().await.unwrap();
    assert_eq!(
        client
            .get_topics_of_namespace("public/default".into(), Mode::All)
            .await
            .unwrap(),
        ["persistent://public/default/native-options"]
    );
    let requests = http.requests.lock().await;
    for expected in [
        "/admin/v2/persistent/public/default/native-options/partitions?checkAllowAutoCreation=true",
        "/lookup/v2/topic/persistent/public/default/native-options-partition-0",
        "/lookup/v2/topic/persistent/public/default/native-options-partition-1",
        "/admin/v2/namespaces/public/default/topics",
    ] {
        assert!(
            requests.iter().any(|(path, _)| path == expected),
            "{expected}: {requests:?}"
        );
    }
}

#[tokio::test]
async fn native_http_legacy_topic_discovery_and_basic_auth_reach_the_broker() {
    let broker = Peer::start(Duration::ZERO, false).await;
    let http = HttpPeer::start(&broker.uri, 0, None, 200, Duration::ZERO).await;
    let spec = native_spec(
        &http,
        "persistent://tenant/cluster/namespace/events",
        json!({
            "basic_user_name":"fixture-user", "basic_password":"fixture-password", "batching_max_messages":1
        }),
    );
    send(&spec).await.unwrap();
    let requests = http.requests.lock().await;
    assert!(requests.iter().any(
        |(path, _)| path == "/lookup/v2/destination/persistent/tenant/cluster/namespace/events"
    ));
    assert!(requests.iter().any(|(path, _)| path == "/admin/persistent/tenant/cluster/namespace/events/partitions?checkAllowAutoCreation=true"));
    use base64::Engine as _;
    let expected = format!(
        "Basic {}",
        base64::engine::general_purpose::STANDARD.encode(b"fixture-user:fixture-password")
    );
    assert!(requests.iter().all(|(_, auth)| auth == &expected));
    assert!(broker
        .authentication
        .lock()
        .await
        .iter()
        .all(|(method, data)| method == "basic" && data == b"fixture-user:fixture-password"));
}

#[tokio::test]
async fn native_http_shares_credential_state_and_preserves_authentication_errors() {
    use ::pulsar::{authentication::Authentication as AuthProvider, error::AuthenticationError};
    struct Auth(Arc<std::sync::atomic::AtomicUsize>);
    #[async_trait::async_trait]
    impl AuthProvider for Auth {
        fn auth_method_name(&self) -> String {
            "token".into()
        }
        async fn initialize(&mut self) -> std::result::Result<(), AuthenticationError> {
            self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Ok(())
        }
        async fn auth_data(&mut self) -> std::result::Result<Vec<u8>, AuthenticationError> {
            Ok(format!(
                "fixture-{}",
                self.0.load(std::sync::atomic::Ordering::SeqCst)
            )
            .into_bytes())
        }
    }
    let broker = Peer::start(Duration::ZERO, false).await;
    let http = HttpPeer::start(&broker.uri, 0, None, 200, Duration::ZERO).await;
    let spec = native_spec(&http, "native-options", json!({}));
    let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let mut auth = http_lookup::SharedAuth::new(Box::new(Auth(calls.clone())));
    auth.initialize().await.unwrap();
    let lookup = http_lookup::Lookup::new(&spec, Some(auth.clone())).unwrap();
    lookup.lookup_topic(&spec.topic).await.unwrap();
    calls.store(2, std::sync::atomic::Ordering::SeqCst);
    assert_eq!(auth.auth_data().await.unwrap(), b"fixture-2");
    lookup
        .lookup_partitioned_topic_number(&spec.topic)
        .await
        .unwrap();
    let requests = http.requests.lock().await;
    assert_eq!(requests[0].1, "Bearer fixture-1");
    assert_eq!(requests[1].1, "Bearer fixture-2");
}

fn tls_server(mtls: bool) -> tokio_rustls::TlsAcceptor {
    let base = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/integration_tests/_certificates");
    let mut roots = rustls::RootCertStore::empty();
    for cert in crate::tls::certificates(&std::fs::read(base.join("ca.pem")).unwrap()) {
        roots.add(cert).unwrap();
    }
    let builder = rustls::ServerConfig::builder_with_provider(Arc::new(
        rustls::crypto::ring::default_provider(),
    ))
    .with_safe_default_protocol_versions()
    .unwrap();
    let builder = if mtls {
        builder.with_client_cert_verifier(
            rustls::server::WebPkiClientVerifier::builder_with_provider(
                Arc::new(roots),
                Arc::new(rustls::crypto::ring::default_provider()),
            )
            .build()
            .unwrap(),
        )
    } else {
        builder.with_no_client_auth()
    };
    let cert = crate::tls::certificates(&std::fs::read(base.join("server.pem")).unwrap());
    let key = rustls_pemfile::private_key(&mut std::io::Cursor::new(
        std::fs::read(base.join("server-key.pem")).unwrap(),
    ))
    .unwrap()
    .unwrap();
    tokio_rustls::TlsAcceptor::from(Arc::new(builder.with_single_cert(cert, key).unwrap()))
}

#[tokio::test]
async fn native_https_lookup_and_binary_broker_share_mutual_tls_identity() {
    let broker = Peer::start_tls(Duration::ZERO, false, Some(tls_server(true))).await;
    let http = HttpPeer::start(&broker.uri, 0, Some(tls_server(true)), 200, Duration::ZERO).await;
    let base = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/integration_tests/_certificates");
    let spec = native_spec(
        &http,
        "native-options",
        json!({
            "tls_trust_certs_file_path":base.join("ca.pem"),
            "auth_tls_certificate_path":base.join("client.pem"),
            "auth_tls_private_key_path":base.join("client-key.pem"),
            "batching_max_messages":1
        }),
    );
    send(&spec).await.unwrap();
    assert!(http.requests.lock().await.len() >= 2);
    assert!(broker
        .authentication
        .lock()
        .await
        .iter()
        .any(|(method, _)| method == "tls"));
    let mut missing_identity = spec.clone();
    missing_identity.tls = security::Spec::from_config(
        &json!({"tls_trust_certs_file_path":base.join("ca.pem")}),
        false,
    )
    .unwrap();
    missing_identity
        .native_options
        .as_mut()
        .unwrap()
        .operation_timeout_ns = 150_000_000;
    let lookup = http_lookup::Lookup::new(&missing_identity, None).unwrap();
    assert!(lookup.lookup_topic(&spec.topic).await.is_err());
}

#[tokio::test]
async fn native_http_errors_and_per_request_retry_deadlines_match_go() {
    use ::pulsar::error::ServiceDiscoveryError;
    use ::pulsar::message::proto::ServerError;
    for (status, code) in [
        (401, ServerError::AuthenticationError),
        (403, ServerError::AuthorizationError),
        (404, ServerError::TopicNotFound),
        (503, ServerError::ServiceNotReady),
    ] {
        let http = HttpPeer::start("pulsar://127.0.0.1:1", 0, None, status, Duration::ZERO).await;
        let spec = native_spec(
            &http,
            "native-options",
            json!({"authentication_token":"fixture-secret"}),
        );
        let lookup = http_lookup::Lookup::new(&spec, None).unwrap();
        let error = lookup.lookup_topic(&spec.topic).await.unwrap_err();
        assert!(matches!(error, ServiceDiscoveryError::Query(Some(actual), _) if actual == code));
        assert!(!error.to_string().contains("fixture-secret"));
    }
    let http = HttpPeer::start(
        "pulsar://127.0.0.1:1",
        0,
        None,
        200,
        Duration::from_millis(500),
    )
    .await;
    let mut spec = native_spec(&http, "native-options", json!({}));
    spec.native_options.as_mut().unwrap().operation_timeout_ns = 80_000_000;
    let lookup = http_lookup::Lookup::new(&spec, None).unwrap();
    let start = std::time::Instant::now();
    assert!(lookup.lookup_topic(&spec.topic).await.is_err());
    assert!(start.elapsed() >= Duration::from_millis(350));
    assert!(start.elapsed() < Duration::from_millis(800));
    assert_eq!(http.requests.lock().await.len(), 2);
}

#[tokio::test]
#[ignore = "requires the retained pinned Go SDK producer reference binary"]
async fn native_original_go_sdk_uses_the_same_http_discovery_paths() {
    let program =
        std::env::var_os("TICDC_PINNED_GO_PULSAR_PRODUCER").expect("pinned Go reference binary");
    for topic in [
        "persistent://public/default/native-options",
        "persistent://tenant/cluster/namespace/events",
    ] {
        let broker = Peer::start(Duration::ZERO, false).await;
        let http = HttpPeer::start(&broker.uri, 0, None, 200, Duration::ZERO).await;
        let output = tokio::time::timeout(
            Duration::from_secs(8),
            tokio::process::Command::new(&program)
                .args(["-url", &http.url, "-topic", topic, "-batch=false"])
                .kill_on_drop(true)
                .output(),
        )
        .await
        .unwrap()
        .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let result: Value = serde_json::from_slice(&output.stdout).unwrap();
        assert_eq!(result["success"], true, "{result}");
        let go = http.requests.lock().await.clone();
        http.requests.lock().await.clear();
        let spec = native_spec(&http, topic, json!({"batching_max_messages":1}));
        send(&spec).await.unwrap();
        let rust = http.requests.lock().await.clone();
        for (path, _) in &go {
            assert!(
                rust.iter().any(|(actual, _)| actual == path),
                "Go {go:?}; Rust {rust:?}"
            );
        }
        println!(
            "ORIGINAL_GO_HTTP {}",
            json!({"topic":topic,"result":result,"go_requests":go,"rust_requests":rust})
        );
    }
    // Each side uses the identical HTTP peer; the request deadline and retry window
    // are independent, while negative operation timeouts leave this request uncapped.
    for (name, operation, operation_ns, success) in [
        ("http_per_request_and_retry", "50ms", 50_000_000, false),
        ("http_negative_request_timeout", "-50ms", -50_000_000, true),
    ] {
        let http = HttpPeer::start(
            "pulsar://127.0.0.1:1",
            2,
            None,
            200,
            Duration::from_millis(200),
        )
        .await;
        let topic = "persistent://public/default/native-options";
        let output = tokio::time::timeout(
            Duration::from_secs(8),
            tokio::process::Command::new(&program)
                .args([
                    "-url",
                    &http.url,
                    "-topic",
                    topic,
                    "-partitions-only",
                    "-connection-timeout",
                    "-1s",
                    "-operation-timeout",
                    operation,
                ])
                .kill_on_drop(true)
                .output(),
        )
        .await
        .unwrap()
        .unwrap();
        assert!(
            output.status.success(),
            "{name}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        let go: Value = serde_json::from_slice(&output.stdout).unwrap();
        assert_eq!(go["success"], success, "{name}: {go}");
        let go_requests = http.requests.lock().await.clone();
        http.requests.lock().await.clear();
        let mut spec = native_spec(&http, topic, json!({"connection_timeout":-1}));
        spec.native_options.as_mut().unwrap().operation_timeout_ns = operation_ns;
        let started = std::time::Instant::now();
        let rust = tokio::time::timeout(Duration::from_secs(2), async {
            let client = spec.client().await?;
            spec.operation(client.lookup_partitioned_topic_number(&spec.topic))
                .await
        })
        .await
        .unwrap();
        let elapsed = started.elapsed();
        assert_eq!(rust.is_ok(), success, "{name}: {rust:?}");
        let rust_requests = http.requests.lock().await.clone();
        assert_eq!(go_requests.len(), if success { 1 } else { 2 });
        assert_eq!(rust_requests.len(), go_requests.len());
        assert!(go_requests.iter().chain(&rust_requests).all(|(path, _)| path == "/admin/v2/persistent/public/default/native-options/partitions?checkAllowAutoCreation=true"));
        let minimum_ms = if success { 200 } else { 290 };
        assert!(
            go["elapsed_ns"].as_u64().unwrap() >= minimum_ms * 1_000_000,
            "{name}: {go}"
        );
        assert!(elapsed >= Duration::from_millis(minimum_ms));
        if success {
            assert_eq!(go["partitions"].as_array().unwrap().len(), 2);
            assert_eq!(rust.unwrap(), 2);
        }
        println!(
            "ORIGINAL_GO_TIMEOUT {}",
            json!({
                "case":name,"go":go,"rust_success":success,"rust_elapsed_ns":elapsed.as_nanos(),
                "go_requests":go_requests,"rust_requests":rust_requests,"operation_timeout_ns":operation_ns
            })
        );
    }

    // HTTP uses its own TLS deadline even when the binary dial budget is shorter.
    // Neither peer reaches certificate verification before this delayed handshake.
    let http = HttpPeer::start_timing(
        "pulsar://127.0.0.1:1",
        2,
        Some(tls_server(false)),
        200,
        Duration::ZERO,
        Duration::from_secs(12),
    )
    .await;
    let topic = "persistent://public/default/native-options";
    let output = tokio::time::timeout(
        Duration::from_secs(15),
        tokio::process::Command::new(&program)
            .args([
                "-url",
                &http.url,
                "-topic",
                topic,
                "-partitions-only",
                "-connection-timeout",
                "1s",
                "-operation-timeout",
                "-50ms",
            ])
            .kill_on_drop(true)
            .output(),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let go: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(go["success"], false, "{go}");
    assert!(
        go["error"]
            .as_str()
            .unwrap()
            .contains("TLS handshake timeout"),
        "{go}"
    );
    assert!(go["elapsed_ns"].as_u64().unwrap() >= 9_000_000_000, "{go}");
    assert_eq!(http.accepted.load(Ordering::SeqCst), 1);
    assert!(http.requests.lock().await.is_empty());
    let mut spec = native_spec(&http, topic, json!({"connection_timeout":1}));
    spec.native_options.as_mut().unwrap().operation_timeout_ns = -50_000_000;
    let started = std::time::Instant::now();
    let rust = tokio::time::timeout(Duration::from_secs(15), async {
        let client = spec.client().await?;
        spec.operation(client.lookup_partitioned_topic_number(&spec.topic))
            .await
    })
    .await
    .unwrap();
    let elapsed = started.elapsed();
    let error = rust.unwrap_err();
    assert!(error.to_string().contains("timed out"), "{error:?}");
    assert!(
        elapsed >= Duration::from_secs(9) && elapsed < Duration::from_secs(12),
        "{elapsed:?}"
    );
    assert_eq!(http.accepted.load(Ordering::SeqCst), 2);
    assert!(http.requests.lock().await.is_empty());
    println!(
        "ORIGINAL_GO_HTTP_TLS_TIMEOUT {}",
        json!({
            "case":"https_handshake_deadline", "go":go, "rust_success":false,
            "rust_elapsed_ns":elapsed.as_nanos(), "handshake_delay_ms":12000,
            "go_connections":1, "rust_connections":1, "http_requests":0,
            "binary_connection_timeout_ns":1_000_000_000, "operation_timeout_ns":-50_000_000,
            "native_HTTP_connection_budget_seconds":30, "native_HTTP_TLS_budget_seconds":10,
        })
    );
}

#[tokio::test]
async fn native_http_negative_operation_and_connection_timeouts_preserve_go_semantics() {
    let http = HttpPeer::start(
        "pulsar://127.0.0.1:1",
        2,
        None,
        200,
        Duration::from_millis(200),
    )
    .await;
    let mut spec = native_spec(
        &http,
        "native-options",
        json!({"connection_timeout":-1,"operation_timeout":-1}),
    );
    // Use a shorter native duration to keep this protocol fixture inexpensive.
    spec.native_options.as_mut().unwrap().operation_timeout_ns = -50_000_000;
    let client = spec.client().await.unwrap();
    let start = std::time::Instant::now();
    let partitions = tokio::time::timeout(
        Duration::from_secs(2),
        spec.operation(client.lookup_partitioned_topic_number(&spec.topic)),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(partitions, 2);
    assert!(start.elapsed() >= Duration::from_millis(200));
    assert_eq!(http.requests.lock().await.len(), 1);
}

#[tokio::test]
async fn native_negative_tls_dial_timeout_fails_before_the_protocol_handshake() {
    let peer = Peer::start_tls(Duration::ZERO, false, Some(tls_server(false))).await;
    let base = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/integration_tests/_certificates");
    let replica = json!({"sink":{"pulsar_config":{"connection_timeout":-1,
        "tls_trust_certs_file_path":base.join("ca.pem")}}});
    let mut spec = Spec::parse_native(&format!("{}/native-options", peer.uri), &replica).unwrap();
    spec.apply_replica(&replica).unwrap();
    let result = tokio::time::timeout(Duration::from_secs(1), spec.client())
        .await
        .unwrap();
    assert!(result.is_err());
    assert!(peer.authentication.lock().await.is_empty());
}

struct DelayedDns(Duration);
impl reqwest::dns::Resolve for DelayedDns {
    fn resolve(&self, name: reqwest::dns::Name) -> reqwest::dns::Resolving {
        assert_eq!(name.as_str(), "localhost");
        let delay = self.0;
        Box::pin(async move {
            tokio::time::sleep(delay).await;
            Ok(Box::new(std::iter::once(std::net::SocketAddr::from((
                [127, 0, 0, 1],
                0,
            )))) as reqwest::dns::Addrs)
        })
    }
}

fn component_phase_client(dns: Duration, separate: bool) -> reqwest::Client {
    let builder = reqwest::Client::builder()
        .use_rustls_tls()
        .http1_only()
        .no_proxy()
        .danger_accept_invalid_certs(true)
        .dns_resolver(Arc::new(DelayedDns(dns)));
    let builder = if separate {
        builder.rustls_phase_timeouts(Duration::from_millis(200), Duration::from_millis(200))
    } else {
        builder.connect_timeout(Duration::from_millis(200))
    };
    builder.build().unwrap()
}

#[tokio::test]
async fn native_rustls_phase_budgets_allow_dns_plus_tls_beyond_a_combined_limit() {
    for separate in [false, true] {
        let http = HttpPeer::start_timing(
            "pulsar://127.0.0.1:1",
            2,
            Some(tls_server(false)),
            200,
            Duration::ZERO,
            Duration::from_millis(120),
        )
        .await;
        let url = format!("{}/admin/v2/persistent/public/default/native-options/partitions?checkAllowAutoCreation=true",
            http.url.replace("127.0.0.1","localhost"));
        let client = component_phase_client(Duration::from_millis(120), separate);
        let started = std::time::Instant::now();
        let response = client.get(url).send().await;
        assert_eq!(http.accepted.load(Ordering::SeqCst), 1);
        if separate {
            assert_eq!(
                response.unwrap().json::<Value>().await.unwrap()["partitions"],
                2
            );
            assert!(started.elapsed() >= Duration::from_millis(240));
            assert_eq!(http.requests.lock().await.len(), 1);
        } else {
            assert!(response.unwrap_err().is_timeout());
            assert!(http.requests.lock().await.is_empty());
        }
    }
}

#[tokio::test]
async fn native_rustls_phase_budgets_bound_dns_and_tls_independently() {
    for (dns, tls, accepted) in [(400, 0, 0), (0, 400, 1)] {
        let http = HttpPeer::start_timing(
            "pulsar://127.0.0.1:1",
            2,
            Some(tls_server(false)),
            200,
            Duration::ZERO,
            Duration::from_millis(tls),
        )
        .await;
        let url = format!("{}/admin/v2/persistent/public/default/native-options/partitions?checkAllowAutoCreation=true",
            http.url.replace("127.0.0.1","localhost"));
        let client = component_phase_client(Duration::from_millis(dns), true);
        let started = std::time::Instant::now();
        let error = client.get(url).send().await.unwrap_err();
        assert!(error.is_timeout(), "{error:?}");
        assert!(
            started.elapsed() >= Duration::from_millis(190)
                && started.elapsed() < Duration::from_millis(600)
        );
        assert_eq!(http.accepted.load(Ordering::SeqCst), accepted);
        assert!(http.requests.lock().await.is_empty());
    }
}
