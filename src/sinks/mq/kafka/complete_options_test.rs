use super::*;
use serde_json::json;

#[test]
fn original_complete_options_assertions_match_pinned_go() {
    let fixture: Value = serde_json::from_str(include_str!(
        "../../../../tests/fixtures/original-kafka-complete-options-native.json"
    ))
    .unwrap();
    let rows = fixture["rows"].as_array().unwrap();
    assert_eq!(rows.len(), 14);
    for (index, row) in rows.iter().enumerate() {
        assert_eq!(row["index"], json!(index));
        let uri = row["uri"].as_str().unwrap();
        assert!(crate::go_uri::Uri::parse(uri).is_ok(), "{row}");
        let result = Spec::parse(uri, vec![]);
        assert_eq!(result.is_ok(), row["error_nil"].as_bool().unwrap(), "{row}");
        let mut options = Value::Null;
        let error = match result {
            Ok(spec) => {
                options = json!({
                    "partitions":spec.partitions.unwrap_or(0),
                    "replication_factor":spec.replication_factor,
                    "version":spec.version.as_deref().unwrap_or("2.4.0"),
                    "max_message_bytes":spec.max_message_bytes,
                    "required_acks":spec.required_acks.unwrap_or(-1),
                    "max_retry":spec.max_retry.unwrap_or(retry::DEFAULT),
                    "brokers":spec.brokers.split(',').collect::<Vec<_>>(),
                    "auto_create":spec.auto_create,
                    "compression":spec.compression,
                });
                for key in [
                    "partitions",
                    "replication_factor",
                    "version",
                    "max_message_bytes",
                    "required_acks",
                    "max_retry",
                    "brokers",
                    "auto_create",
                    "compression",
                ] {
                    assert_eq!(options[key], row[key], "{index}: {key}: {row}");
                }
                if index == 0 {
                    assert_eq!(spec.client_id, "unit-test");
                    assert_eq!(spec.max_batch_size, 5);
                }
                String::new()
            }
            Err(error) => {
                let error = error.to_string();
                assert!(
                    error.starts_with("[CDC:ErrKafkaInvalidConfig]"),
                    "{row}: {error}"
                );
                match index {
                    2 | 5 | 6 | 7 => assert!(error.contains("invalid syntax"), "{error}"),
                    3 => assert!(error.contains("invalid replication-factor 0"), "{error}"),
                    4 => assert!(error.contains("invalid replication-factor -1"), "{error}"),
                    8 => assert!(error.contains("invalid partition num"), "{error}"),
                    9 => assert!(error.contains("invalid required acks 3"), "{error}"),
                    10 => {}
                    _ => panic!("unexpected failing original case {index}: {error}"),
                }
                error
            }
        };
        println!(
            "ORIGINAL_KAFKA_COMPLETE_OPTIONS {}",
            json!({"index":index,"uri":uri,"error":error,"options":options})
        );
    }
}
