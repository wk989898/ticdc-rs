use super::*;
use serde_json::json;

#[tokio::test]
async fn native_file_and_uri_limits_reach_the_runtime_binding() {
    let fixture: Value = serde_json::from_str(include_str!(
        "../../../../tests/fixtures/codec-file-limit-api-witnesses.json"
    ))
    .unwrap();
    let producer_fixture: Value = serde_json::from_str(include_str!(
        "../../../../tests/fixtures/kafka-producer-codec-bind-boundary.json"
    ))
    .unwrap();
    let producer_rows = producer_fixture["rows"].as_array().unwrap();
    assert_eq!(producer_rows.len(), 36);
    let mut producer_boundaries = 0;
    for row in fixture["cases"].as_array().unwrap() {
        let uri = row["uri"].as_str().unwrap();
        let bound = crate::config_binding::bind(
            &serde_json::to_vec(&json!({
                "sink_uri":uri,"replica_config":row["api_replica"]
            }))
            .unwrap(),
        )
        .unwrap();
        let prepared = crate::replica_validation::prepare(&bound, |_| async {
            panic!("disabled consistency must not access storage")
        })
        .await
        .unwrap();
        let result = crate::mq::Spec::native(uri, &prepared.replica);
        let expected_error = if row["apply_error"]["nil"] == false {
            &row["apply_error"]
        } else {
            &row["validation_error"]
        };
        if expected_error["nil"] == false {
            let error = result.err().expect("invalid codec limits must be rejected");
            if let Some(producer) = producer_rows
                .iter()
                .find(|sample| sample["id"] == row["id"])
            {
                // The full producer binds URL integers before the codec helper.
                // Replay the helper separately to retain every original codec assertion.
                assert_eq!(producer["uri"], row["uri"]);
                assert_eq!(producer["api_replica"], row["api_replica"]);
                assert_eq!(error.to_string(), producer["error"].as_str().unwrap());
                assert_eq!(producer["error_code"], "CDC:ErrKafkaInvalidConfig");
                let mut codec = crate::codec_config::Limits::default();
                let helper_error = codec
                    .apply(
                        &crate::go_uri::Uri::parse(uri).unwrap(),
                        Some(&prepared.replica["sink"]["kafka_config"]),
                    )
                    .unwrap_err();
                assert_eq!(helper_error.code, expected_error["code"].as_str().unwrap());
                assert_eq!(
                    helper_error.to_string(),
                    expected_error["message"].as_str().unwrap()
                );
                producer_boundaries += 1;
            } else {
                let error = error.downcast_ref::<crate::codec_config::Error>().unwrap();
                assert_eq!(error.code, expected_error["code"].as_str().unwrap());
            }
        } else {
            let crate::mq::Spec::Kafka(spec) = result.unwrap() else {
                panic!("wrong sink")
            };
            assert_eq!(
                spec.max_message_bytes as u64,
                row["after"]["max_message_bytes"].as_u64().unwrap()
            );
            assert_eq!(
                spec.max_batch_size as u64,
                row["after"]["max_batch_size"].as_u64().unwrap()
            );
            crate::native_create::runtime_guard(&prepared.replica, uri)
                .await
                .unwrap();
        }
    }
    assert_eq!(producer_boundaries, 36);
    let mut replica = crate::config_binding::replica_defaults();
    replica["sink"]["protocol"] = json!("open-protocol");
    replica["sink"]["kafka_config"] = json!({"codec_config":{
        "max_batch_size":10001,"enable_tidb_extension":true
    }});
    assert!(
        crate::native_create::runtime_guard(&replica, "kafka://127.0.0.1:9092/topic")
            .await
            .is_err()
    );
}

#[test]
fn encoder_budget_and_librdkafka_transport_limits_remain_independent() {
    for requested in [1, 255, 256, 100000001, 1_000_000_000, i64::MAX as usize] {
        let spec = Spec::parse(
            &format!(
                "kafka://127.0.0.1:9092/topic?max-message-bytes={requested}&max-batch-size=10001"
            ),
            vec![],
        )
        .unwrap();
        assert_eq!(spec.max_message_bytes, requested);
        let producer: rdkafka::producer::BaseProducer = rdkafka::ClientConfig::new()
            // No bootstrap servers: verify the real SDK's config range without
            // opening a broker connection or sending any records.
            .set("log_level", "0")
            .set(
                "message.max.bytes",
                crate::codec_config::transport_max_bytes(requested).to_string(),
            )
            .create()
            .unwrap();
        drop(producer);
    }
    let schema: Value = serde_json::from_str(include_str!(
        "../../../../tests/fixtures/debezium-ddl-original-assertions.json"
    ))
    .unwrap();
    let native = schema["observations"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["kind"] == "codec_call")
        .unwrap();
    let table = Table::from_value(&native["table_info"], "test", "table2").unwrap();
    let frame =
        |id| crate::open::Frame::row(&table, 10, None, Some(&[json!(id)]), None, None).unwrap();
    let error = crate::open::packets(vec![frame(1)], 1, 10001)
        .err()
        .expect("actual row exceeds one-byte codec budget");
    assert!(error.is::<crate::large_message::TooLarge>());
    let packets = crate::open::packets(vec![frame(1), frame(2)], i64::MAX as usize, 10001).unwrap();
    assert_eq!(packets.len(), 1);
    assert!(!packets[0].key.is_empty() && !packets[0].value.is_empty());
}
