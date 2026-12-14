    use super::*;
    use base64::{engine::general_purpose::STANDARD, Engine};
    use serde_json::json;
    use std::io::Read;

    fn decoded(bytes: &[u8], method: Compression) -> Value {
        let raw = match method {
            Compression::None => bytes.to_vec(),
            Compression::Snappy => snap::raw::Decoder::new().decompress_vec(bytes).unwrap(),
            Compression::Lz4 => {
                let mut out = Vec::new();
                lz4_flex::frame::FrameDecoder::new(bytes)
                    .read_to_end(&mut out)
                    .unwrap();
                out
            }
        };
        let mut result: Value = serde_json::from_slice(&raw).unwrap();
        result["ts"] = json!(0);
        result
    }

    #[test]
    fn native_go_compressed_rows_and_control_messages() {
        let fixture: Value =
            serde_json::from_str(include_str!("../../../tests/fixtures/canal-large-native.json"))
                .unwrap();
        assert_eq!(fixture["overhead"], RECORD_OVERHEAD);
        assert_eq!(fixture["cases"].as_array().unwrap().len(), 648);
        for (number, case) in fixture["cases"].as_array().unwrap().iter().enumerate() {
            let table = crate::codec::Table::from_value_mode(
                &fixture["tables"][case["mode"].as_str().unwrap()],
                "large",
                "items",
                true,
            )
            .unwrap();
            let method: Compression = serde_json::from_value(case["compression"].clone()).unwrap();
            let config = crate::canal::Config {
                enable_tidb_extension: true,
                large_message: Some(Spec {
                    compression: method,
                    handle_key_only: case["option"] == "handle-key-only",
                    claim_check: None,
                }),
                ..Default::default()
            };
            let max = case["limit"].as_u64().unwrap() as usize;
            let actual = crate::canal::row(
                &table,
                470232271403876354,
                case["after"].as_array().map(Vec::as_slice),
                case["before"].as_array().map(Vec::as_slice),
                &config,
                max,
            );
            if case["error"] == true {
                assert!(actual
                    .err()
                    .unwrap_or_else(|| panic!(
                        "native error accepted, case {number}: {} {} {} {}",
                        case["mode"], case["compression"], case["payload"], case["operation"]
                    ))
                    .is::<TooLarge>());
            } else {
                let message = actual.unwrap_or_else(|e| panic!("case {number}: {e}"));
                assert!(
                    message.value.len() + RECORD_OVERHEAD <= max,
                    "case {number}"
                );
                let go_wire = STANDARD.decode(case["wire"].as_str().unwrap()).unwrap();
                assert_eq!(
                    decoded(&go_wire, method),
                    case["expected"],
                    "native wire {number}"
                );
                assert_eq!(
                    decoded(&message.value, method),
                    case["expected"],
                    "case {number}"
                );
            }
        }
        for case in fixture["control"].as_array().unwrap() {
            let method: Compression = serde_json::from_value(case["compression"].clone()).unwrap();
            let config = crate::canal::Config {
                enable_tidb_extension: true,
                large_message: Some(Spec {
                    compression: method,
                    handle_key_only: false,
                    claim_check: None,
                }),
                ..Default::default()
            };
            let message = if case["kind"] == "ddl" {
                crate::canal::ddl(
                    "large",
                    "items",
                    470232271403876354,
                    5,
                    "ALTER TABLE large.items ADD n INT",
                    &config,
                    1,
                )
                .unwrap()
            } else {
                crate::canal::resolved(470232271403876354, &config, 1)
                    .unwrap()
                    .unwrap()
            };
            assert_eq!(decoded(&message.value, method), case["expected"]);
        }
    }

    #[tokio::test]
    async fn native_config_reaches_the_persisted_kafka_codec_without_allowing_other_options() {
        let uri = "kafka://localhost/events?protocol=canal-json&enable-tidb-extension=true&max-message-bytes=1000";
        for method in ["none", "snappy", "lz4"] {
            let prepared = crate::replica_validation::prepare(
                &json!({
                    "sink_uri":uri,
                    "replica_config":{"sink":{"kafka_config":{"large_message_handle":{
                        "large_message_handle_option":"handle-key-only",
                        "large_message_handle_compression":method
                    }}}}
                }),
                |_| async { Ok(()) },
            )
            .await
            .unwrap();
            crate::native_create::runtime_guard(&prepared.replica, uri)
                .await
                .unwrap();
            let crate::mq::Spec::Kafka(spec) =
                crate::mq::Spec::native(uri, &prepared.replica).unwrap()
            else {
                panic!("wrong sink")
            };
            let config = spec.canal.unwrap();
            let large = config.large_message.unwrap();
            assert!(large.handle_key_only);
            assert_eq!(serde_json::to_value(large.compression).unwrap(), method);
            let mut configured = prepared.replica;
            configured["sink"]["kafka_config"]["partition_num"] = json!(4);
            crate::native_create::runtime_guard(&configured, uri)
                .await
                .unwrap();
            let crate::mq::Spec::Kafka(spec) = crate::mq::Spec::native(uri, &configured).unwrap()
            else {
                panic!("wrong sink")
            };
            assert_eq!(spec.partitions, Some(4));
            let large = spec.canal.unwrap().large_message.unwrap();
            assert!(large.handle_key_only);
            assert_eq!(serde_json::to_value(large.compression).unwrap(), method);
            let mut unsupported = configured;
            unsupported["sink"]["kafka_config"]["worker_count"] = json!(64);
            assert!(crate::native_create::runtime_guard(&unsupported, uri)
                .await
                .is_err());
        }
    }

    #[test]
    fn native_projection_preserves_legacy_bindings_and_validates_extensions() {
        assert!(Spec::from_replica(&json!({})).unwrap().is_none());
        let prior = json!({"enable_tidb_extension":true,"only_output_updated_columns":false,"content_compatible":false});
        let config: crate::canal::Config = serde_json::from_value(prior.clone()).unwrap();
        assert_eq!(serde_json::to_value(config).unwrap(), prior);
        let spec = Spec {
            compression: Compression::Snappy,
            handle_key_only: true,
            claim_check: None,
        };
        assert!(spec.validate(false).is_err());
        assert!(spec.validate(true).is_ok());
    }
