//! Original config-method observations, plus pointer and storage check ordering.
use super::*;
use sink_uri_parameters::check_compatibility;

#[test]
fn pinned_go_sink_update_compatibility_preserves_all_four_original_cases() {
    let fixture: Value = serde_json::from_str(include_str!(
        "../../../tests/fixtures/original-sink-update-bootstrap-cases.json"
    ))
    .unwrap();
    assert_eq!(
        fixture["commit"],
        "07713a9579ca948514e5e208cb8aa81a2afc6790"
    );
    let mut count = 0;
    for row in fixture["observations"].as_array().unwrap() {
        if row["root"] != "TestCheckCompatibilityWithSinkURI" {
            continue;
        }
        assert_eq!(row["kind"], "compatibility");
        let mut value = row["input"].clone();
        let previous = row["previous_input"].clone();
        let result = check_compatibility(&mut value, &previous, row["sink_uri"].as_str().unwrap());
        let error = result
            .as_ref()
            .err()
            .map(ToString::to_string)
            .unwrap_or_default();
        let code = result.as_ref().err().and_then(|error| error.code);
        assert_eq!(error, row["error"]);
        assert_eq!(code, row["code"].as_str());
        assert_eq!(value, row["output"]);
        assert_eq!(previous, row["previous_output"]);
        println!(
            "SINK_CONFIG_ORIGINAL_WITNESS {}",
            json!({
                "root": row["root"], "sequence": row["sequence"], "kind": "compatibility",
                "input": row["input"], "previous_input": row["previous_input"], "sink_uri": row["sink_uri"],
                "error": error, "code": code, "output": value, "previous_output": previous,
            })
        );
        count += 1;
    }
    assert_eq!(count, 4);
}

fn conflict_parameters(error: &str) -> (Vec<&str>, Vec<&str>) {
    let message = error
        .strip_prefix("[CDC:ErrIncompatibleSinkConfig]incompatible configuration in sink uri(")
        .unwrap();
    let message = message
        .strip_suffix("), please try to update the configuration only through sink uri")
        .unwrap();
    let (uri, file) = message.split_once(") and config file(").unwrap();
    let mut uri: Vec<_> = uri.split(", ").collect();
    let mut file: Vec<_> = file.split(", ").collect();
    uri.sort_unstable();
    file.sort_unstable();
    (uri, file)
}

#[test]
fn native_go_scalar_pointer_and_storage_path_edges_match_all_2466_cases() {
    let fixture: Value = serde_json::from_str(include_str!(
        "../../../tests/fixtures/sink-compatibility-edge-native.json"
    ))
    .unwrap();
    assert_eq!(
        fixture["commit"],
        "07713a9579ca948514e5e208cb8aa81a2afc6790"
    );
    assert_eq!(fixture["original_root_credit"], 0);
    let rows = fixture["observations"].as_array().unwrap();
    assert_eq!(rows.len(), 2466);
    let (mut conflicts, mut invalid) = (0, 0);
    for row in rows {
        let mut value = row["input"].clone();
        let previous = row["previous_input"].clone();
        let result = check_compatibility(&mut value, &previous, row["sink_uri"].as_str().unwrap());
        let error = result
            .as_ref()
            .err()
            .map(ToString::to_string)
            .unwrap_or_default();
        let code = result.as_ref().err().and_then(|error| error.code);
        assert_eq!(code, row["code"].as_str(), "{}", row["name"]);
        if code == Some("CDC:ErrIncompatibleSinkConfig") {
            // Go renders these two parameter maps in nondeterministic order.
            assert_eq!(
                conflict_parameters(&error),
                conflict_parameters(row["error"].as_str().unwrap()),
                "{}",
                row["name"]
            );
            conflicts += 1;
        } else {
            assert_eq!(error, row["error"], "{}", row["name"]);
            invalid += usize::from(code.is_some());
        }
        assert_eq!(value, row["output"], "{}", row["name"]);
        assert_eq!(previous, row["previous_output"], "{}", row["name"]);
    }
    println!(
        "SINK_CONFIG_EDGE_WITNESS {}",
        json!({"cases": rows.len(), "conflicts": conflicts, "invalid_uri": invalid})
    );
}

#[tokio::test]
async fn creation_keeps_uri_precedence_while_config_compatibility_reports_conflict() {
    let request = json!({"sink_uri": "kafka://host/events?protocol=canal-json", "replica_config": {"sink": {"protocol": "simple"}}});
    let prepared = prepare(&request, |_| async {
        panic!("no consistency check expected")
    })
    .await
    .unwrap();
    assert_eq!(prepared.protocol, "canal-json");
    let mut value = request["replica_config"]["sink"].clone();
    let error = check_compatibility(
        &mut value,
        &prepared.replica["sink"],
        request["sink_uri"].as_str().unwrap(),
    )
    .unwrap_err();
    assert_eq!(error.code, Some("CDC:ErrIncompatibleSinkConfig"));
    assert_eq!(value["protocol"], "canal-json");
}
