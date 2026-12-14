//! Original test calls observed from pinned TiCDC v8.5.8 without changing assertions.
use super::*;

fn fixture() -> Value {
    serde_json::from_str(include_str!(
        "../../../tests/fixtures/original-sink-config-diagnostics.json"
    ))
    .unwrap()
}

fn assert_native_error(result: Result<()>, row: &Value) {
    match result {
        Ok(()) => assert_eq!(row["error"], "", "{}", row["test"]),
        Err(error) => {
            assert_eq!(error.to_string(), row["error"], "{}", row["test"]);
            let expected = if row["invalid_replica_config"] == true {
                Some("CDC:ErrInvalidReplicaConfig")
            } else {
                assert_eq!(row["invalid_sink_config"], true);
                Some("CDC:ErrSinkInvalidConfig")
            };
            assert_eq!(error.code, expected, "{}", row["test"]);
        }
    }
}

#[test]
fn pinned_go_csv_configuration_preserves_original_cases_and_errors() {
    let data = fixture();
    assert_eq!(data["commit"], "07713a9579ca948514e5e208cb8aa81a2afc6790");
    let rows: Vec<_> = data["observations"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|row| row["kind"] == "csv")
        .collect();
    assert_eq!(rows.len(), 12);
    for row in rows {
        assert_eq!(row["root"], "TestValidateAndAdjustCSVConfig");
        let value = row["input"].clone();
        assert_native_error(csv(&value), row);
        assert_eq!(value, row["output"], "{}", row["test"]);
    }
}

#[test]
fn pinned_go_large_message_configuration_preserves_original_calls_and_states() {
    let data = fixture();
    let mut validations = 0;
    let mut getters = 0;
    let mut roots = std::collections::BTreeSet::new();
    for row in data["observations"].as_array().unwrap() {
        if row["kind"] == "csv" {
            continue;
        }
        roots.insert(row["root"].as_str().unwrap());
        let mut value = row["input"].clone();
        if row["kind"] == "disabled" {
            assert_eq!(
                large_message_disabled(&value),
                row["disabled"].as_bool().unwrap(),
                "{}",
                row["test"]
            );
            getters += 1;
        } else {
            assert_eq!(row["kind"], "large");
            let uri = Uri::parse(row["request"]["sink_uri"].as_str().unwrap()).unwrap();
            assert_native_error(
                large_message(&mut value, row["protocol"].as_str().unwrap(), &uri),
                row,
            );
            assert_eq!(value, row["output"], "{}", row["test"]);
            validations += 1;
        }
    }
    assert_eq!((roots.len(), validations, getters), (9, 29, 7));
}

#[tokio::test]
async fn pinned_go_sink_config_errors_survive_native_binding_and_prepare() {
    let data = fixture();
    let mut validations = 0;
    for row in data["observations"].as_array().unwrap() {
        if row["kind"] == "disabled" {
            continue;
        }
        let bound = config_binding::bind(&serde_json::to_vec(&row["request"]).unwrap()).unwrap();
        let result = prepare(&bound, |_| async {
            panic!("consistency is disabled in original sink configuration cases")
        })
        .await;
        match result {
            Ok(prepared) => {
                assert_eq!(row["error"], "", "{}", row["test"]);
                let actual = if row["kind"] == "csv" {
                    &prepared.replica["sink"]["csv"]
                } else {
                    &prepared.replica["sink"]["kafka_config"]["large_message_handle"]
                };
                assert_eq!(actual, &row["output"], "{}", row["test"]);
            }
            Err(error) => {
                assert_eq!(error.stage, "validate", "{}", row["test"]);
                assert_native_error(Err(error), row);
            }
        }
        validations += 1;
    }
    assert_eq!(validations, 41);
}
