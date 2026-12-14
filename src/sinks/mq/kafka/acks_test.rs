use super::*;
use serde_json::json;

#[test]
fn complete_required_acks_configuration_matches_actual_go() {
    let fixture: Value = serde_json::from_str(include_str!(
        "../../../../tests/fixtures/kafka-required-acks-native.json"
    ))
    .unwrap();
    let rows: Vec<_> = fixture["rows"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|row| row["kind"] == "config")
        .collect();
    assert_eq!(rows.len(), 125);
    for row in rows {
        let uri = format!(
            "kafka://127.0.0.1:9092/events?kafka-version=0.9.0.1&{}",
            row["query"].as_str().unwrap()
        );
        let config = json!({"sink":{"protocol":"open-protocol","kafka_config":{"required_acks":row["file_before"]}}});
        let result = Spec::parse_native(&uri, &config);
        let error = result
            .as_ref()
            .err()
            .map(ToString::to_string)
            .unwrap_or_default();
        let actual = result
            .as_ref()
            .ok()
            .map(|spec| spec.required_acks.unwrap_or(acks::ALL));
        assert_eq!(
            result.is_ok(),
            row["error_nil"].as_bool().unwrap(),
            "{row}: {error}"
        );
        assert_eq!(error, row["error"].as_str().unwrap(), "{row}");
        assert_eq!(json!(actual), row["producer_required_acks"], "{row}");
        if let Ok(spec) = result {
            let saved = serde_json::to_value(&spec).unwrap();
            let restored: Spec = serde_json::from_value(saved.clone()).unwrap();
            restored.validate().unwrap();
            assert_eq!(restored, spec);
            assert_eq!(serde_json::to_value(restored).unwrap(), saved);
        }
        println!(
            "KAFKA_REQUIRED_ACKS_CONFIG {}",
            json!({"index":row["index"],"query":row["query"],"file_before":row["file_before"],"error_nil":error.is_empty(),"error":error,"producer_required_acks":actual})
        );
    }
}

#[tokio::test]
async fn required_acks_and_auto_create_file_options_reach_native_admission() {
    for ack in [-1, 0, 1] {
        let uri = "kafka://localhost/events?protocol=open-protocol";
        let replica = json!({"sink":{"protocol":"open-protocol","kafka_config":{"required_acks":ack,"auto_create_topic":false}}});
        let bound = crate::config_binding::bind(
            &serde_json::to_vec(&json!({"sink_uri":uri,"replica_config":replica})).unwrap(),
        )
        .unwrap();
        let normalized = crate::replica_validation::prepare(&bound, |_| async { Ok(()) })
            .await
            .unwrap()
            .replica;
        crate::native_create::runtime_guard(&normalized, uri)
            .await
            .unwrap();
        let spec = Spec::parse_native(uri, &normalized).unwrap();
        assert_eq!(spec.required_acks, Some(ack));
        assert!(!spec.auto_create);
        assert!(matches!(*Clients::open(&spec).unwrap(), Clients::Wire(_)));
    }
    let original = Spec::parse("kafka://localhost/events", vec![]).unwrap();
    let saved = serde_json::to_value(&original).unwrap();
    assert!(saved.get("required_acks").is_none());
    let mut restored: Spec = serde_json::from_value(saved).unwrap();
    assert_eq!(restored.required_acks, None);
    restored.required_acks = Some(2);
    assert!(restored.validate().unwrap_err().is::<retry::Error>());
}

#[test]
fn existing_file_pointer_mutations_match_actual_go() {
    let fixture: Value = serde_json::from_str(include_str!(
        "../../../../tests/fixtures/kafka-required-acks-native.json"
    ))
    .unwrap();
    let rows: Vec<_> = fixture["rows"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|row| row["kind"] == "config")
        .collect();
    assert_eq!(rows.len(), 125);
    for row in rows {
        let uri = format!(
            "kafka://127.0.0.1:9092/events?kafka-version=0.9.0.1&{}",
            row["query"].as_str().unwrap()
        );
        let parsed = crate::go_uri::Uri::parse(&uri).unwrap();
        let mut file = if row["file_before"].is_null() {
            None
        } else {
            Some(json!({"required_acks":row["file_before"]}))
        };
        let result = (|| -> Result<i16> {
            retry::configured(&parsed)?;
            let bound = acks::Bound::bind(&parsed)?;
            if let Some(file) = file.as_mut() {
                bound.apply_file_overrides(file);
            }
            client_id::configured(&uri, file.as_ref())?;
            timeouts::Spec::configured(&parsed, file.as_ref())?;
            Ok(bound.configured(file.as_ref())?.unwrap_or(acks::ALL))
        })();
        let after = file.as_ref().map(|file| file["required_acks"].clone());
        let error = result
            .as_ref()
            .err()
            .map(ToString::to_string)
            .unwrap_or_default();
        assert_eq!(json!(after), row["file_after"], "{row}");
        assert_eq!(result.is_ok(), row["error_nil"].as_bool().unwrap(), "{row}");
        assert_eq!(error, row["error"].as_str().unwrap(), "{row}");
        assert_eq!(json!(result.ok()), row["producer_required_acks"], "{row}");
        println!(
            "KAFKA_REQUIRED_ACKS_FILE_OVERRIDE {}",
            json!({"index":row["index"],"file_after":after,"error":error})
        );
    }
}

#[test]
fn saved_nonzero_file_override_controls_later_zero_uri_update() {
    for before in [None, Some(-1), Some(0), Some(1), Some(2)] {
        let uri = "kafka://localhost/events?protocol=open-protocol&required-acks=1";
        let mut replica =
            json!({"sink":{"protocol":"open-protocol","kafka_config":{"required_acks":before}}});
        let initial = Spec::parse_native(uri, &replica).unwrap();
        assert_eq!(initial.required_acks, Some(1));
        acks::preserve_file_overrides(uri, &mut replica).unwrap();
        let saved = serde_json::to_vec(&replica).unwrap();
        let restored: Value = serde_json::from_slice(&saved).unwrap();
        assert_eq!(
            restored["sink"]["kafka_config"]["required_acks"],
            json!(before.map(|_| 1))
        );
        let updated_uri = uri.replace("required-acks=1", "required-acks=0");
        let updated = Spec::parse_native(&updated_uri, &restored).unwrap();
        assert_eq!(
            updated.required_acks,
            Some(if before.is_some() { 1 } else { 0 })
        );
        assert_eq!(
            Kafka::shared_topic_format(&initial).unwrap(),
            Kafka::shared_topic_format(&updated).unwrap()
        );
        assert_eq!(saved, serde_json::to_vec(&restored).unwrap());
    }
}
