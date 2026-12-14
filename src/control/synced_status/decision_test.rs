use super::*;

#[test]
fn native_synced_decision_matches_exact_go_thresholds_and_time_format() {
    let cases: Vec<Value> = serde_json::from_str(include_str!(
        "../../../tests/fixtures/synced-status-native.json"
    ))
    .unwrap();
    assert_eq!(cases.len(), 498);
    for case in cases {
        let input = &case["input"];
        let intervals = Intervals::from_replica(&json!({"synced_status":{
            "synced_check_interval":input["synced_interval"],
            "checkpoint_interval":input["checkpoint_interval"]
        }}));
        let actual = response(
            input["now_ms"].as_i64().unwrap(),
            input["checkpoint_tso"].as_u64().unwrap(),
            input["source_resolved_tso"].as_u64().unwrap(),
            input["last_synced_tso"].as_u64().unwrap(),
            intervals,
        )
        .unwrap();
        assert_eq!(actual, case["expected"], "{}", input["name"]);
    }
}
