use super::*;
use serde_json::{json, Value};

fn fixture() -> Value {
    serde_json::from_str(include_str!(
        "../../../../../tests/fixtures/kafka-timeout-original-assertions.json"
    ))
    .unwrap()
}

#[test]
fn original_timeout_defaults_and_uri_values() {
    let mut options = Spec::default();
    assert_eq!(options.dial_timeout, 10_000_000_000);
    assert_eq!(options.read_timeout, 10_000_000_000);
    assert_eq!(options.write_timeout, 10_000_000_000);
    let uri = Uri::parse(
        "kafka://127.0.0.1:9092/kafka-test?dial-timeout=5s&read-timeout=1000ms&write-timeout=2m",
    )
    .unwrap();
    options.apply(&uri, None).unwrap();
    assert_eq!(options.dial_timeout, 5_000_000_000);
    assert_eq!(options.read_timeout, 1_000_000_000);
    assert_eq!(options.write_timeout, 120_000_000_000);
    let data = fixture();
    let call = data["observations"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["root"] == "TestTimeout" && row["kind"] == "config_call")
        .unwrap();
    assert_eq!(serde_json::to_value(options).unwrap(), call["after"]);
}

#[test]
fn original_apply_rejects_each_non_positive_timeout() {
    let data = fixture();
    let calls = data["observations"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|row| {
            row["root"] == "TestApplyRejectsNonPositiveTimeout" && row["kind"] == "config_call"
        })
        .collect::<Vec<_>>();
    assert_eq!(calls.len(), 6);
    for call in calls {
        let uri = Uri::parse(call["uri"].as_str().unwrap()).unwrap();
        let mut options = Spec::default();
        let error = options.apply(&uri, None).unwrap_err();
        let parameter = call["test"].as_str().unwrap().split_once('/').unwrap().1;
        let field = parameter.split_once('=').unwrap().0;
        assert!(error
            .to_string()
            .contains(&format!("{field} must be greater than zero")));
        assert_eq!(error.code(), "CDC:ErrKafkaInvalidConfig");
        assert_eq!(error.code(), call["error_code"].as_str().unwrap());
        assert_eq!(error.to_string(), call["error"].as_str().unwrap());
        assert_eq!(serde_json::to_value(options).unwrap(), call["after"]);
    }
}

#[test]
fn actual_go_timeout_file_uri_boundaries_and_error_order() {
    let data = fixture();
    let rows = data["supplemental_observations"].as_array().unwrap();
    assert_eq!(rows.len(), 121);
    for row in rows {
        let mut options = Spec::default();
        let uri = Uri::parse(row["uri"].as_str().unwrap()).unwrap();
        let result = options.apply(&uri, Some(&row["file"]));
        assert_eq!(result.is_ok(), row["error_nil"].as_bool().unwrap(), "{row}");
        if let Err(error) = result {
            assert_eq!(error.code(), row["error_code"].as_str().unwrap());
            assert_eq!(error.to_string(), row["error"].as_str().unwrap());
        }
        assert_eq!(
            serde_json::to_value(options).unwrap(),
            row["after"],
            "{row}"
        );
    }
    let configured = json!({"dial_timeout":"5s","read_timeout":"1ns","write_timeout":"2m"});
    let options = Spec::configured(
        &Uri::parse("kafka://host/topic?dial-timeout=").unwrap(),
        Some(&configured),
    )
    .unwrap()
    .unwrap();
    assert_eq!(options.dial(), Duration::from_secs(5));
    assert_eq!(options.read(), Duration::from_nanos(1));
    assert_eq!(options.write(), Duration::from_secs(120));
    assert!(Spec::configured(
        &Uri::parse("kafka://host/topic?dial-timeout=10s").unwrap(),
        None
    )
    .unwrap()
    .is_none());
}
