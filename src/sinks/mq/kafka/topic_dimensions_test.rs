use super::*;
use serde_json::json;

fn fixture() -> Value {
    serde_json::from_str(include_str!(
        "../../../../tests/fixtures/kafka-topic-dimensions-native.json"
    ))
    .unwrap()
}

#[test]
fn complete_topic_dimension_options_match_actual_go() {
    let data = fixture();
    let rows = data["rows"].as_array().unwrap();
    assert_eq!(rows.len(), 210);
    for row in rows {
        let uri = format!(
            "kafka://127.0.0.1:9092/events?{}",
            row["query"].as_str().unwrap()
        );
        let config = json!({"sink":{"protocol":"open-protocol","kafka_config":{"partition_num":row["partition_before"],"replication_factor":row["replication_before"]}}});
        let result = Spec::parse_native(&uri, &config);
        let error = result
            .as_ref()
            .err()
            .map(ToString::to_string)
            .unwrap_or_default();
        assert_eq!(
            result.is_ok(),
            row["error_nil"].as_bool().unwrap(),
            "{row}: {error}"
        );
        assert_eq!(error, row["error"].as_str().unwrap(), "{row}");
        let options = result
            .as_ref()
            .ok()
            .map(|spec| (spec.partitions.unwrap_or(0), spec.replication_factor));
        if let Some((partition, replication)) = options {
            assert_eq!(json!(partition), row["partition_num"], "{row}");
            assert_eq!(json!(replication), row["replication_factor"], "{row}");
            let spec = result.unwrap();
            let saved = serde_json::to_value(&spec).unwrap();
            let restored: Spec = serde_json::from_value(saved.clone()).unwrap();
            restored.validate().unwrap();
            assert_eq!(serde_json::to_value(restored).unwrap(), saved);
        }
        println!(
            "KAFKA_TOPIC_DIMENSIONS_CONFIG {}",
            json!({"index":row["index"],"error_nil":error.is_empty(),"error":error,"options":options})
        );
    }
}

#[test]
fn file_topic_dimensions_and_error_priority_match_actual_go() {
    let data = fixture();
    let rows = data["rows"].as_array().unwrap();
    assert_eq!(rows.len(), 210);
    for row in rows {
        let uri = format!(
            "kafka://127.0.0.1:9092/events?{}",
            row["query"].as_str().unwrap()
        );
        let parsed = crate::go_uri::Uri::parse(&uri).unwrap();
        let mut file = json!({"partition_num":row["partition_before"],"replication_factor":row["replication_before"]});
        let result = (|| -> Result<topic_dimensions::Options> {
            retry::configured(&parsed)?;
            let acknowledgements = acks::Bound::bind(&parsed)?;
            let bound = topic_dimensions::Bound::bind(&parsed)?;
            bound.apply_file_overrides(&mut file);
            acknowledgements.apply_file_overrides(&mut file);
            let options = bound.configured(Some(&file))?;
            client_id::configured(&uri, Some(&file))?;
            timeouts::Spec::configured(&parsed, Some(&file))?;
            acknowledgements.configured(Some(&file))?;
            Ok(options)
        })();
        assert_eq!(file["partition_num"], row["partition_after"], "{row}");
        assert_eq!(
            file["replication_factor"], row["replication_after"],
            "{row}"
        );
        let error = result
            .as_ref()
            .err()
            .map(ToString::to_string)
            .unwrap_or_default();
        assert_eq!(result.is_ok(), row["error_nil"].as_bool().unwrap(), "{row}");
        assert_eq!(error, row["error"].as_str().unwrap(), "{row}");
        if let Ok(options) = result {
            assert_eq!(
                json!(options.partitions.unwrap_or(0)),
                row["derived_partition_num"]
            );
            assert_eq!(
                json!(options.replication_factor),
                row["derived_replication_factor"]
            );
        }
        println!(
            "KAFKA_TOPIC_DIMENSIONS_FILE {}",
            json!({"index":row["index"],"partition_after":file["partition_num"],"replication_after":file["replication_factor"],"error":error})
        );
    }
}

#[test]
fn original_set_partition_num_assertions_match_go() {
    let selected = topic_dimensions::selected(None, 2);
    assert!(selected.is_ok());
    assert_eq!(selected.unwrap(), 2);
    let selected = topic_dimensions::selected(Some(1), 2);
    assert!(selected.is_ok());
    assert_eq!(selected.unwrap(), 1);
    let selected = topic_dimensions::selected(Some(3), 2);
    assert!(selected.is_err());
    assert_eq!(selected.unwrap_err().to_string(),"[CDC:ErrKafkaInvalidConfig]the number of partition (3) specified in sink-uri is more than that of actual topic (2)");
}

#[tokio::test]
async fn file_topic_dimensions_survive_admission_and_later_zero_uri_updates() {
    let uri="kafka://localhost/events?protocol=open-protocol&partition-num=4&replication-factor=3&required-acks=1";
    let input = json!({"sink_uri":uri,"replica_config":{"sink":{"protocol":"open-protocol","kafka_config":{"partition_num":2,"replication_factor":1,"required_acks":-1}}}});
    let bound = crate::config_binding::bind(&serde_json::to_vec(&input).unwrap()).unwrap();
    let mut prepared = crate::replica_validation::prepare(&bound, |_| async { Ok(()) })
        .await
        .unwrap();
    crate::native_create::runtime_guard(&prepared.replica, uri)
        .await
        .unwrap();
    let initial = Spec::parse_native(uri, &prepared.replica).unwrap();
    assert_eq!(
        (
            initial.partitions,
            initial.replication_factor,
            initial.required_acks
        ),
        (Some(4), 3, Some(1))
    );
    topic_dimensions::preserve_file_overrides(uri, &mut prepared.replica).unwrap();
    let saved = serde_json::to_vec(&prepared.replica).unwrap();
    let restored: Value = serde_json::from_slice(&saved).unwrap();
    assert_eq!(restored["sink"]["kafka_config"]["partition_num"], 4);
    assert_eq!(restored["sink"]["kafka_config"]["replication_factor"], 3);
    assert_eq!(restored["sink"]["kafka_config"]["required_acks"], 1);
    let updated_uri = uri
        .replace("partition-num=4", "partition-num=0")
        .replace("replication-factor=3", "replication-factor=0")
        .replace("required-acks=1", "required-acks=0");
    crate::native_create::runtime_guard(&restored, &updated_uri)
        .await
        .unwrap();
    let updated = Spec::parse_native(&updated_uri, &restored).unwrap();
    assert_eq!(updated, initial);
    let mut invalid = restored.clone();
    invalid["sink"]["kafka_config"]["partition_num"] = json!(0);
    assert!(crate::native_create::runtime_guard(
        &invalid,
        "kafka://localhost/events?protocol=open-protocol"
    )
    .await
    .unwrap_err()
    .is::<retry::Error>());
    let mut invalid = initial;
    invalid.partitions = Some(0);
    assert!(invalid.validate().unwrap_err().is::<retry::Error>());
}
