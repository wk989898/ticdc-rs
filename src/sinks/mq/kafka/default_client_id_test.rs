use super::*;
use serde_json::json;
use tokio::io::AsyncReadExt;

#[test]
fn default_client_id_matches_complete_native_options_oracle() {
    let rows: Vec<Value> = serde_json::from_str(include_str!(
        "../../../../tests/fixtures/kafka-default-client-native.json"
    ))
    .unwrap();
    assert_eq!(rows.len(), 39);
    for row in rows {
        let replica = json!({"sink":{"protocol":"open-protocol","kafka_config":{"kafka_client_id":row["file"]}}});
        let uri = format!(
            "kafka://localhost/events?{}",
            row["query"].as_str().unwrap()
        );
        let spec = Spec::parse_native(&uri, &replica);
        let identity = client_id::Identity {
            keyspace: row["keyspace"].as_str().unwrap().into(),
            name: row["name"].as_str().unwrap().into(),
        };
        let actual = spec
            .and_then(|spec| spec.for_capture(row["capture"].as_str().unwrap(), Some(&identity)));
        assert_eq!(actual.is_err(), row["error"].as_bool().unwrap(), "{row}");
        if let Ok(actual) = actual {
            assert_eq!(
                actual.client_id(),
                row["id"].as_str().unwrap(),
                "native generated identity {row}"
            );
        }
    }
}

#[test]
fn default_client_id_is_runtime_only_and_refreshes_after_binding_restore() {
    let spec = Spec::parse_native(
        "kafka://localhost/events",
        &json!({"sink":{"protocol":"open-protocol"}}),
    )
    .unwrap();
    let saved = serde_json::to_value(&spec).unwrap();
    assert!(saved.get("client_id").is_none());
    let identity = client_id::Identity::native("orders-1");
    let first = spec.for_capture("capture-a:8300", Some(&identity)).unwrap();
    assert_eq!(
        first.client_id(),
        "TiCDC_producer_capture-a_8300_default_orders-1",
        "native generated identity"
    );
    assert_eq!(serde_json::to_value(&first).unwrap(), saved);
    let restored: Spec = serde_json::from_value(saved.clone()).unwrap();
    let second = restored
        .for_capture("capture-b:8301", Some(&identity))
        .unwrap();
    assert_eq!(
        second.client_id(),
        "TiCDC_producer_capture-b_8301_default_orders-1"
    );
    assert_eq!(serde_json::to_value(&second).unwrap(), saved);
    assert_ne!(first.client_id(), second.client_id());
}

#[test]
fn default_client_id_keeps_explicit_and_legacy_omitted_bindings_stable() {
    let identity = client_id::Identity::native("orders-1");
    let explicit = Spec::parse(
        "kafka://localhost/events?kafka-client-id=explicit.ID_1",
        vec![],
    )
    .unwrap();
    let saved = serde_json::to_value(&explicit).unwrap();
    for address in ["capture-a:8300", "中文", "[::1]:8300"] {
        let effective = explicit.for_capture(address, Some(&identity)).unwrap();
        assert_eq!(effective.client_id(), "explicit.ID_1");
        assert_eq!(serde_json::to_value(effective).unwrap(), saved);
    }
    let legacy = Spec::parse("kafka://localhost/events", vec![]).unwrap();
    let before = serde_json::to_value(&legacy).unwrap();
    assert_eq!(
        legacy
            .for_capture("capture-a:8300", None)
            .unwrap()
            .client_id(),
        "ticdc-rs"
    );
    assert_eq!(serde_json::to_value(legacy).unwrap(), before);
}

#[tokio::test]
async fn default_client_id_context_reaches_metadata_tls_and_automatic_producer() {
    let root = std::env::temp_dir().join(format!("default-client-id-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir(&root).unwrap();
    let fixture: Value =
        serde_json::from_str(include_str!("../../../../tests/fixtures/tls-native.json")).unwrap();
    for (name, identity) in fixture["identities"].as_object().unwrap() {
        std::fs::write(
            root.join(format!("{name}.pem")),
            identity["cert"].as_str().unwrap(),
        )
        .unwrap();
        std::fs::write(
            root.join(format!("{name}-key.pem")),
            identity["key"].as_str().unwrap(),
        )
        .unwrap();
    }
    let path = |name: &str| {
        root.join(format!("{name}.pem"))
            .to_string_lossy()
            .into_owned()
    };
    let server = crate::tls::Transport::new(
        crate::tls::Spec {
            ca: path("root"),
            cert: path("server"),
            key: path("server-key"),
            allowed: vec!["client".into()],
            mtls: true,
        },
        false,
    )
    .unwrap();
    let acceptor = tokio_rustls::TlsAcceptor::from(server.server_config().unwrap().unwrap());
    for (tls, version, producer) in [
        (false, None, false),
        (false, Some("0.9.0.1"), false),
        (true, None, false),
        (true, Some("0.9.0.1"), false),
        (false, None, true),
    ] {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let accepted = acceptor.clone();
        let observed = tokio::spawn(async move {
            let (socket, _) = listener.accept().await.unwrap();
            let mut stream: security::Connection = if tls {
                Box::new(accepted.accept(socket).await.unwrap())
            } else {
                Box::new(socket)
            };
            let length = stream.read_i32().await.unwrap();
            assert!((10..1 << 20).contains(&length));
            let mut bytes = vec![0; length as usize];
            stream.read_exact(&mut bytes).await.unwrap();
            let size = i16::from_be_bytes(bytes[8..10].try_into().unwrap()) as usize;
            assert!(10 + size <= bytes.len());
            String::from_utf8(bytes[10..10 + size].to_vec()).unwrap()
        });
        let uri = format!(
            "kafka://{address}/events{}",
            version
                .map(|v| format!("?kafka-version={v}"))
                .unwrap_or_default()
        );
        let replica = if tls {
            json!({"sink":{"protocol":"open-protocol","kafka_config":{"enable_tls":true,"ca":path("root"),"cert":path("client"),"key":path("client-key")}}})
        } else {
            json!({"sink":{"protocol":"open-protocol"}})
        };
        let identity = client_id::Identity::native("orders-1");
        let result = tokio::time::timeout(Duration::from_secs(8), async {
            if producer {
                let spec = Spec::parse_native(&uri, &replica)
                    .unwrap()
                    .for_capture("capture-a:8300", Some(&identity))
                    .unwrap();
                Clients::open(&spec).unwrap().cluster().await.map(|_| ())
            } else {
                probe_native_metadata_at(
                    &uri,
                    Some(&replica),
                    false,
                    Some(("capture-a:8300", &identity)),
                )
                .await
            }
        })
        .await;
        assert!(result.is_ok(), "metadata request did not terminate");
        assert!(
            result.unwrap().is_err(),
            "capture peer sends no Kafka response"
        );
        assert_eq!(
            observed.await.unwrap(),
            "TiCDC_producer_capture-a_8300_default_orders-1",
            "native generated identity tls={tls},version={version:?},producer={producer}"
        );
    }
    std::fs::remove_dir_all(root).unwrap();
}
