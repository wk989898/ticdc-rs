// Original assertions: TiCDC v8.5.8 pkg/config/replica_config_test.go.
use crate::{config_binding, replica_validation};
use serde_json::{json, Value};

fn fixture() -> Value {
    serde_json::from_str(include_str!(
        "../../../tests/fixtures/original-replica-batch-config-cases.json"
    ))
    .unwrap()
}

async fn validate(input: &Value, case: &Value) -> Result<(), replica_validation::Error> {
    let request = json!({"sink_uri":input["sink_uri"],"replica_config":{
        "event_collector_batch_count":case["count"],"event_collector_batch_bytes":case["bytes"]}});
    let bound = config_binding::bind(&serde_json::to_vec(&request).unwrap()).unwrap();
    replica_validation::prepare(&bound, |_| async {
        panic!("unexpected storage callback for disabled consistency")
    })
    .await
    .map(|_| ())
}

#[tokio::test]
async fn pinned_go_replica_batch_configuration_preserves_all_original_assertions() {
    let input = fixture();
    assert_eq!(input["maximum_count"], 8192);
    let originals = input["cases"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|case| case["original"] == true)
        .collect::<Vec<_>>();
    assert_eq!(originals.len(), 7);
    for case in originals {
        let result = validate(&input, case).await;
        let contains = case["contains"].as_str().unwrap();
        if contains.is_empty() {
            result.unwrap();
        } else {
            let error = result.unwrap_err().to_string();
            assert!(error.contains(contains), "{}: {error}", case["name"]);
        }
    }
}

#[tokio::test]
async fn pinned_go_replica_batch_diagnostics_preserve_native_messages_and_precedence() {
    let input = fixture();
    let cases = input["cases"].as_array().unwrap();
    assert_eq!(cases.len(), 10);
    for case in cases {
        let actual = validate(&input, case)
            .await
            .err()
            .map(|error| error.to_string())
            .unwrap_or_default();
        assert_eq!(actual, case["error"].as_str().unwrap(), "{}", case["name"]);
    }
}
