use super::*;
use serde_json::json;

fn rows() -> Vec<Value> {
    let fixture: Value = serde_json::from_str(include_str!(
        "../../../../tests/fixtures/kafka-string-options-native.json"
    ))
    .unwrap();
    fixture["rows"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|row| row["kind"] == "config")
        .cloned()
        .collect()
}

#[test]
fn merged_string_options_and_factory_errors_match_actual_go() {
    let rows = rows();
    assert_eq!(rows.len(), 432);
    for row in rows {
        let uri = format!(
            "kafka://127.0.0.1:9092/events?{}",
            row["query"].as_str().unwrap()
        );
        let config = json!({"sink":{"protocol":"open-protocol","kafka_config":row["file_before"]}});
        let result = Spec::parse_native(&uri, &config);
        let error = result
            .as_ref()
            .err()
            .map(ToString::to_string)
            .unwrap_or_default();
        assert_eq!(error, row["runtime_error"], "{row}");
        let mut effective = Value::Null;
        if let Ok(spec) = result {
            let version = if row["version_assigned"] == true {
                Some(row["version"].as_str().unwrap().to_owned())
            } else {
                None
            };
            assert_eq!(spec.version, version, "{row}");
            assert_eq!(
                json!(spec.compression as u8),
                row["compression_code"],
                "{row}"
            );
            let client = client_id::Identity::native("string-witness")
                .resolve(row["capture_addr"].as_str().unwrap(), &spec.client_id)
                .unwrap();
            assert_eq!(json!(client), row["client_id"], "{row}");
            assert_eq!(
                serde_json::to_value(spec.timeouts.unwrap_or_default()).unwrap(),
                row["timeouts"],
                "{row}"
            );
            let saved = serde_json::to_value(&spec).unwrap();
            let restored: Spec = serde_json::from_value(saved.clone()).unwrap();
            restored.validate().unwrap();
            assert_eq!(restored, spec, "{row}");
            effective = json!({"version":spec.version,"compression_code":spec.compression as u8,"client_id":client,"timeouts":spec.timeouts.unwrap_or_default()});
        }
        println!(
            "KAFKA_STRING_CONFIG {}",
            json!({"index":row["index"],"error":error,"effective":effective})
        );
    }
}

#[test]
fn existing_string_file_pointer_mutations_and_apply_error_priority_match_go() {
    let rows = rows();
    assert_eq!(rows.len(), 432);
    for row in rows {
        let uri = format!(
            "kafka://127.0.0.1:9092/events?{}",
            row["query"].as_str().unwrap()
        );
        let parsed = crate::go_uri::Uri::parse(&uri).unwrap();
        let mut file = row["file_before"].clone();
        let result = (|| -> Result<()> {
            retry::configured(&parsed)?;
            let acknowledgements = acks::Bound::bind(&parsed)?;
            let dimensions = topic_dimensions::Bound::bind(&parsed)?;
            string_options::apply_file_overrides(&parsed, &mut file);
            dimensions.apply_file_overrides(&mut file);
            acknowledgements.apply_file_overrides(&mut file);
            dimensions.configured(Some(&file))?;
            client_id::configured(&uri, Some(&file))?;
            timeouts::Spec::configured(&parsed, Some(&file))?;
            acknowledgements.configured(Some(&file))?;
            Ok(())
        })();
        let error = result
            .err()
            .map(|error| error.to_string())
            .unwrap_or_default();
        assert_eq!(error, row["apply_error"], "{row}");
        assert_eq!(file, row["file_after"], "{row}");
        println!(
            "KAFKA_STRING_FILE {}",
            json!({"index":row["index"],"error":error,"file_after":file})
        );
    }
}

#[tokio::test]
async fn string_file_overrides_survive_native_admission_persistence_and_empty_uri_updates() {
    let uri = "kafka://localhost/events?protocol=open-protocol&kafka-version=2.6.0&compression=gzip&kafka-client-id=uri-client&dial-timeout=4s&write-timeout=5s&read-timeout=6s";
    let input = json!({"sink_uri":uri,"replica_config":{"sink":{"protocol":"open-protocol","kafka_config":{"kafka_version":"2.4.1","compression":" ZSTD ","kafka_client_id":"file-client","dial_timeout":"1s","write_timeout":"2s","read_timeout":"3s"}}}});
    let bound = crate::config_binding::bind(&serde_json::to_vec(&input).unwrap()).unwrap();
    let mut prepared = crate::replica_validation::prepare(&bound, |_| async { Ok(()) })
        .await
        .unwrap();
    crate::native_create::runtime_guard(&prepared.replica, uri)
        .await
        .unwrap();
    let initial = crate::mq::Spec::native(uri, &prepared.replica).unwrap();
    string_options::preserve_file_overrides(uri, &mut prepared.replica).unwrap();
    let restored: Value =
        serde_json::from_slice(&serde_json::to_vec(&prepared.replica).unwrap()).unwrap();
    for (field, expected) in [
        ("kafka_version", "2.6.0"),
        ("compression", "gzip"),
        ("kafka_client_id", "uri-client"),
        ("dial_timeout", "4s"),
        ("write_timeout", "5s"),
        ("read_timeout", "6s"),
    ] {
        assert_eq!(restored["sink"]["kafka_config"][field], expected, "{field}");
    }
    let empty = "kafka://localhost/events?protocol=open-protocol&kafka-version=&compression=&kafka-client-id=&dial-timeout=&write-timeout=&read-timeout=";
    crate::native_create::runtime_guard(&restored, empty)
        .await
        .unwrap();
    let updated = crate::mq::Spec::native(empty, &restored).unwrap();
    assert_eq!(
        serde_json::to_value(initial).unwrap(),
        serde_json::to_value(updated).unwrap()
    );
    let mut nil = json!({"sink":{"kafka_config":{"kafka_version":null,"compression":null,"kafka_client_id":null,"dial_timeout":null,"write_timeout":null,"read_timeout":null}}});
    let before = nil.clone();
    string_options::preserve_file_overrides(uri, &mut nil).unwrap();
    assert_eq!(nil, before);
    println!(
        "KAFKA_STRING_PERSISTENCE {}",
        json!({"existing_fields":6,"restored_fields":6,"empty_update_retained":true,"nil_fields_created":false})
    );
}
