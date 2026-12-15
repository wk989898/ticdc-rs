    use super::*;
    #[test]
    fn librdkafka_retransmission_lower_bound_handles_enqueue_bursts_and_resets() {
        let mut tracker = MessageTransmissions::default();
        assert_eq!(tracker.observe(7, 5), 0);
        assert_eq!(tracker.observe(7, 9), 2);
        assert_eq!(tracker.observe(11, 9), 0);
        assert_eq!(tracker.observe(11, 13), 0);
        assert_eq!(tracker.observe(11, 14), 1);
        assert_eq!(tracker.observe(1, 2), 1);
    }

    #[test]
    fn cached_kafka_transport_is_exact_to_effective_capture_binding() {
        let spec =
            Spec::parse("kafka://127.0.0.1:9092/events?kafka-version=2.6.0", vec![]).unwrap();
        let transport = Transport {
            requested: spec.clone(),
            effective: spec.max_message_bytes,
            clients: Arc::new(Mutex::new(Clients::open(&spec).unwrap())),
        };
        assert!(transport.matches(&spec));
        let mut changed = spec.clone();
        changed.runtime_client_id = Some(Arc::from("another-capture"));
        assert!(!transport.matches(&changed));
        changed = spec.clone();
        changed.max_message_bytes += 1;
        assert!(!transport.matches(&changed));
        changed = spec.clone();
        changed.brokers = "127.0.0.1:9093".into();
        assert!(!transport.matches(&changed));
    }

    #[test]
    fn open_packets_keep_mixed_table_frames_in_partition_order() {
        let fixture: Value =
            serde_json::from_str(include_str!("../../../../tests/fixtures/sql-compaction-native.json"))
                .unwrap();
        let mut schema = fixture["table"].clone();
        schema["name"] = serde_json::json!({"O":"a","L":"a"});
        let a = Table::from_value(&schema, "test", "a").unwrap();
        schema["name"] = serde_json::json!({"O":"b","L":"b"});
        let b = Table::from_value(&schema, "test", "b").unwrap();
        let values = [Value::from(1), Value::from(2), Value::from(3)];
        let frames = [(&a, 10), (&b, 10), (&a, 20)]
            .into_iter()
            .map(|(table, ts)| Frame::row(table, ts, None, Some(&values), None, None).unwrap())
            .collect();
        let packets = crate::open::packets(frames, 1024 * 1024, 16).unwrap();
        assert_eq!(packets.len(), 1);
        let mut key = &packets[0].key[8..];
        let mut headers = Vec::new();
        while !key.is_empty() {
            let len = u64::from_be_bytes(key[..8].try_into().unwrap()) as usize;
            let header: Value = serde_json::from_slice(&key[8..8 + len]).unwrap();
            headers.push((
                header["tbl"].as_str().unwrap().to_owned(),
                header["ts"].as_u64().unwrap(),
            ));
            key = &key[8 + len..];
        }
        assert_eq!(
            headers,
            [("a".into(), 10), ("b".into(), 10), ("a".into(), 20)]
        );
    }

    #[test]
    fn startup_retries_only_structured_transport_errors() {
        for code in [
            RDKafkaErrorCode::BrokerTransportFailure,
            RDKafkaErrorCode::AllBrokersDown,
            RDKafkaErrorCode::OperationTimedOut,
            RDKafkaErrorCode::LeaderNotAvailable,
            RDKafkaErrorCode::ReplicaNotAvailable,
            RDKafkaErrorCode::NotController,
        ] {
            assert!(unavailable(
                &anyhow::Error::new(KafkaError::MetadataFetch(code))
                    .context("Kafka initialization")
            ));
        }
        assert!(unavailable(
            &KafkaError::AdminOp(RDKafkaErrorCode::RequestTimedOut).into()
        ));
        for code in [
            RDKafkaErrorCode::TopicAuthorizationFailed,
            RDKafkaErrorCode::UnknownTopicOrPartition,
            RDKafkaErrorCode::InvalidTopic,
        ] {
            assert!(!unavailable(&KafkaError::MetadataFetch(code).into()));
            assert!(!reconnectable(&KafkaError::MetadataFetch(code).into()));
        }
        let ambiguous = anyhow::Error::new(KafkaError::MessageProduction(
            RDKafkaErrorCode::MessageTimedOut,
        ))
        .context("Kafka delivery was not acknowledged");
        assert!(reconnectable(&ambiguous));
        assert!(!unavailable(&ambiguous));
        assert!(!unavailable(
            &Fatal("Kafka partition count changed".into()).into()
        ));
        assert!(!unavailable(&anyhow::anyhow!("BrokerTransportFailure")));
    }
    #[test]
    fn uri_rejects_unsupported_or_ambiguous_delivery_options() {
        let good = Spec::parse(
            "kafka://host1:9092,host2:9092/events?protocol=open-protocol&partition-num=3",
            vec![],
        )
        .unwrap();
        assert_eq!(good.brokers, "host1:9092,host2:9092");
        // Native Go query binding takes the first partition value.
        assert_eq!(
            Spec::parse("kafka://host/a?partition-num=1&partition-num=2", vec![])
                .unwrap()
                .partitions,
            Some(1)
        );
        for uri in [
            "kafka://host/",
            "kafka://host/a?partition-num=0",
            "kafka://user:secret@host/a",
            "kafka://host/__consumer_offsets",
            "kafka://host/a?transactional-id=x",
        ] {
            assert!(Spec::parse(uri, vec![]).is_err(), "{uri}");
        }
        assert!(Spec::parse(
            "kafka://host/default",
            vec![Route {
                matcher: vec!["db.*".into()],
                topic: "{unknown}".into()
            }]
        )
        .is_err());
        assert_eq!(table_hash("test", "items"), 0xb942b399);
    }
    #[test]
    fn codec_options_preserve_old_open_bindings_and_reject_protocol_mixes() {
        let open = Spec::parse("kafka://host/events", vec![]).unwrap();
        let saved = serde_json::to_value(&open).unwrap();
        assert!(saved.get("canal").is_none());
        assert_eq!(serde_json::from_value::<Spec>(saved).unwrap(), open);
        let canal=Spec::parse("kafka://host/events?protocol=canal-json&enable-tidb-extension=true&content-compatible=true",vec![]).unwrap();
        assert_eq!(
            canal.canal,
            Some(crate::canal::Config {
                enable_tidb_extension: true,
                content_compatible: true,
                ..Default::default()
            })
        );
        for uri in [
            "kafka://host/events?enable-tidb-extension=true",
            "kafka://host/events?protocol=canal-json&content-compatible=1",
        ] {
            assert!(Spec::parse(uri, vec![]).is_err(), "{uri}");
        }
    }
