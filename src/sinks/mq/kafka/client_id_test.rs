use super::*;
use serde_json::json;
use tokio::io::AsyncReadExt;

#[tokio::test]
async fn native_client_id_precedence_validation_and_persisted_bindings() {
    let prepared = crate::replica_validation::prepare(
        &json!({"sink_uri":"kafka://localhost/events", "replica_config":{"sink":{"protocol":"open-protocol","kafka_config":{"kafka_client_id":"file_ID.1"}}}}),
        |_| async { Ok(()) },
    ).await.unwrap();
    for (query, expected) in [
        ("", "file_ID.1"),
        ("?kafka-client-id=", "file_ID.1"),
        ("?kafka-client-id=uri-ID_2", "uri-ID_2"),
        ("?kafka-client-id=first&kafka-client-id=second", "first"),
        ("?kafka-client-id=&kafka-client-id=second", "file_ID.1"),
        ("?kafka-client-id=%41%2E%5F%2D09", "A._-09"),
    ] {
        let uri = format!("kafka://localhost/events{query}");
        crate::native_create::runtime_guard(&prepared.replica, &uri)
            .await
            .unwrap();
        let crate::mq::Spec::Kafka(spec) =
            crate::mq::Spec::native(&uri, &prepared.replica).unwrap()
        else {
            panic!("not Kafka");
        };
        let saved = serde_json::to_value(&spec).unwrap();
        assert_eq!(saved["client_id"], expected, "{query}");
        let restored: Spec = serde_json::from_value(saved.clone()).unwrap();
        restored.validate().unwrap();
        assert_eq!(serde_json::to_value(restored).unwrap(), saved);
    }
    let mut invalid_file = prepared.replica.clone();
    invalid_file["sink"]["kafka_config"]["kafka_client_id"] = json!("bad/file");
    let crate::mq::Spec::Kafka(valid) = crate::mq::Spec::native(
        "kafka://localhost/events?kafka-client-id=uri-valid",
        &invalid_file,
    )
    .unwrap() else {
        panic!("not Kafka");
    };
    assert_eq!(
        serde_json::to_value(valid).unwrap()["client_id"],
        "uri-valid"
    );
    assert!(
        crate::mq::Spec::native("kafka://localhost/events?kafka-client-id=", &invalid_file)
            .is_err()
    );
    for raw in [
        "^invalid$",
        "a+b",
        "a%2Bb",
        "%E4%B8%AD%E6%96%87",
        "a%00b",
        "a/b",
        "%FF",
    ] {
        assert!(
            Spec::parse(
                &format!("kafka://localhost/events?kafka-client-id={raw}"),
                vec![]
            )
            .is_err(),
            "{raw}"
        );
    }
    for suffix in ["", "?kafka-client-id="] {
        let spec = Spec::parse(&format!("kafka://localhost/events{suffix}"), vec![]).unwrap();
        let saved = serde_json::to_value(&spec).unwrap();
        assert!(saved.get("client_id").is_none());
        assert_eq!(serde_json::from_value::<Spec>(saved).unwrap(), spec);
    }
    let mut corrupt =
        serde_json::to_value(Spec::parse("kafka://localhost/events", vec![]).unwrap()).unwrap();
    corrupt["client_id"] = json!("bad/id");
    assert!(serde_json::from_value::<Spec>(corrupt)
        .unwrap()
        .validate()
        .is_err());
}

#[tokio::test]
async fn native_client_id_reaches_admission_and_automatic_producer_requests() {
    let root = std::env::temp_dir().join(format!("client-id-{}", uuid::Uuid::new_v4()));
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
    for (serial, (tls, version, producer)) in [
        (false, None, false),
        (false, Some("0.9.0.1"), false),
        (true, None, false),
        (true, Some("0.9.0.1"), false),
        (false, None, true),
    ]
    .into_iter()
    .enumerate()
    {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let expected = format!("client_ID-{serial}");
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
            "kafka://{address}/events?kafka-client-id={expected}{}",
            version
                .map(|v| format!("&kafka-version={v}"))
                .unwrap_or_default()
        );
        let replica = if tls {
            json!({"sink":{"kafka_config":{"enable_tls":true,"ca":path("root"),"cert":path("client"),"key":path("client-key")}}})
        } else {
            Value::Null
        };
        let result = tokio::time::timeout(Duration::from_secs(8), async {
            if producer {
                let spec = Spec::parse(&uri, vec![]).unwrap();
                Clients::open(&spec).unwrap().cluster().await.map(|_| ())
            } else {
                probe_native_metadata(&uri, Some(&replica), false).await
            }
        })
        .await;
        assert!(result.is_ok(), "metadata request did not terminate");
        assert!(
            result.unwrap().is_err(),
            "capture peer returns no Kafka response"
        );
        assert_eq!(
            observed.await.unwrap(),
            expected,
            "tls={tls},version={version:?},producer={producer}"
        );
    }
    std::fs::remove_dir_all(root).unwrap();
}
