use super::*;
use serde_json::json;

#[tokio::test]
async fn native_go_timeout_options_reach_binding_and_the_runtime_guard() {
    let fixture: Value = serde_json::from_str(include_str!(
        "../../../../tests/fixtures/kafka-timeout-original-assertions.json"
    ))
    .unwrap();
    for row in fixture["supplemental_observations"].as_array().unwrap() {
        let uri = row["uri"].as_str().unwrap();
        let bound = crate::config_binding::bind(&serde_json::to_vec(&json!({
            "sink_uri":uri,"replica_config":{"sink":{"protocol":"open-protocol","kafka_config":row["file"]}}
        })).unwrap()).unwrap();
        let prepared = crate::replica_validation::prepare(&bound, |_| async {
            panic!("disabled consistency must not access storage")
        })
        .await
        .unwrap();
        match crate::mq::Spec::native(uri, &prepared.replica) {
            Err(error) => {
                assert_eq!(row["error_nil"], false, "{row}");
                let error = error.downcast_ref::<timeouts::Error>().unwrap();
                assert_eq!(error.code(), row["error_code"].as_str().unwrap());
                assert_eq!(error.to_string(), row["error"].as_str().unwrap());
                let error = probe_native_metadata(uri, Some(&prepared.replica), false)
                    .await
                    .unwrap_err();
                assert_eq!(
                    error.downcast_ref::<timeouts::Error>().unwrap().code(),
                    "CDC:ErrKafkaInvalidConfig"
                );
            }
            Ok(crate::mq::Spec::Kafka(spec)) => {
                assert_eq!(row["error_nil"], true, "{row}");
                assert_eq!(
                    serde_json::to_value(spec.timeouts.unwrap_or_default()).unwrap(),
                    row["after"]
                );
                crate::native_create::runtime_guard(&prepared.replica, uri)
                    .await
                    .unwrap();
                let clients = Clients::open(&spec).unwrap();
                assert!(matches!(&*clients, Clients::Wire(_)));
            }
            Ok(_) => panic!("wrong sink"),
        }
    }
    let plain = Spec::parse("kafka://host/topic", vec![]).unwrap();
    let json = serde_json::to_value(&plain).unwrap();
    assert!(json.get("timeouts").is_none());
    assert_eq!(serde_json::from_value::<Spec>(json).unwrap(), plain);
    let mut replica = crate::config_binding::replica_defaults();
    replica["sink"]["kafka_config"] = json!({"dial_timeout":"1s","unknown_timeout":"1s"});
    assert!(
        crate::native_create::runtime_guard(&replica, "kafka://host/topic")
            .await
            .is_err()
    );
}
