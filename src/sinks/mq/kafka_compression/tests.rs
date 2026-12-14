    use super::*;
    use serde_json::json;
    #[tokio::test]
    async fn native_uri_precedence_normalization_and_persisted_bindings() {
        let uri="kafka://localhost/events?protocol=canal-json&enable-tidb-extension=true&kafka-version=3.4.0";
        let prepared=crate::replica_validation::prepare(&json!({"sink_uri":uri,"replica_config":{"sink":{"kafka_config":{"compression":" ZSTD "}}}}),|_|async{Ok(())}).await.unwrap();
        crate::native_create::runtime_guard(&prepared.replica, uri)
            .await
            .unwrap();
        for (suffix, expected) in [
            ("", Compression::Zstd),
            ("&compression=snappy", Compression::Snappy),
            ("&compression=", Compression::Zstd),
            ("&compression=unknown", Compression::None),
            ("&compression=%20GZ%C4%B0P%20", Compression::Gzip),
        ] {
            let crate::mq::Spec::Kafka(spec) =
                crate::mq::Spec::native(&format!("{uri}{suffix}"), &prepared.replica).unwrap()
            else {
                panic!("not Kafka")
            };
            assert_eq!(spec.compression, expected);
            let json = serde_json::to_value(&spec).unwrap();
            assert_eq!(json.get("compression").is_none(), expected.is_none());
            assert_eq!(
                serde_json::from_value::<crate::kafka::Spec>(json).unwrap(),
                spec
            );
        }
        let legacy = crate::kafka::Spec::parse("kafka://localhost/events", vec![]).unwrap();
        assert!(serde_json::to_value(legacy)
            .unwrap()
            .get("compression")
            .is_none());
        assert!(crate::kafka::Spec::parse(
            "kafka://localhost/events?kafka-version=0.8.2.0&compression=lz4",
            vec![]
        )
        .is_err());
        assert!(crate::kafka::Spec::parse(
            "kafka://localhost/events?kafka-version=2.0.0&compression=zstd",
            vec![]
        )
        .is_err());
    }
