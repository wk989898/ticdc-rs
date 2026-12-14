use super::*;

fn fixture() -> Value {
    serde_json::from_str(include_str!(
        "../../../tests/fixtures/original-storage-scheduler-cases.json"
    ))
    .unwrap()
}

fn observations<'a>(native: &'a Value, root: &str) -> Vec<&'a Value> {
    native["observations"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|row| row["root"] == root)
        .collect()
}

// This is a field-name projection using the existing generated Go contract.
// Validation and every adjustment still run in the production functions.
fn project(value: &Value, schema: &Value) -> Value {
    if value.is_null() {
        return Value::Null;
    }
    match schema["kind"].as_str().unwrap() {
        "struct" => Value::Object(
            value
                .as_object()
                .unwrap()
                .iter()
                .map(|(name, value)| {
                    let field = &schema["fields"][name];
                    assert!(!field.is_null(), "unmapped Go configuration field {name}");
                    (
                        field["json"].as_str().unwrap().to_owned(),
                        project(value, field),
                    )
                })
                .collect(),
        ),
        "slice" => Value::Array(
            value
                .as_array()
                .unwrap()
                .iter()
                .map(|value| project(value, &schema["element"]))
                .collect(),
        ),
        _ => value.clone(),
    }
}

#[tokio::test]
async fn pinned_go_storage_index_width_repeats_full_validation() {
    let native = fixture();
    let rows = observations(&native, "TestValidateAndAdjustStorageConfig");
    assert_eq!(rows.len(), 4);
    assert_eq!(rows[0]["kind"], "default");
    let uri = rows[1]["sink_uri"].as_str().unwrap();
    assert_eq!(uri, "s3://bucket?protocol=csv");
    let mut replica = config_binding::replica_defaults();
    assert!(replica["sink"]["file_index_width"].is_null());
    for (index, row) in rows[1..].iter().enumerate() {
        assert_eq!(row["kind"], "adjust");
        assert_eq!(row["sequence"], index + 2);
        assert_eq!(row["sink_uri"], uri);
        if index == 2 {
            // Preserve the original test's explicit pointer assignment.
            replica["sink"]["file_index_width"] = json!(16);
        }
        assert_eq!(
            replica["sink"]["file_index_width"].as_i64(),
            row["input"]["sink"]["file-index-digit"].as_i64()
        );
        let bound = config_binding::bind(
            &serde_json::to_vec(&json!({"sink_uri":uri,"replica_config":replica})).unwrap(),
        )
        .unwrap();
        let prepared = prepare(&bound, |_| async {
            panic!("disabled consistency must not open a storage check")
        })
        .await;
        assert_eq!(
            prepared
                .as_ref()
                .err()
                .map(ToString::to_string)
                .unwrap_or_default(),
            row["error"].as_str().unwrap()
        );
        replica = prepared.unwrap().replica;
        assert_eq!(
            replica["sink"]["file_index_width"],
            row["output"]["sink"]["file-index-digit"]
        );
    }
    assert_eq!(replica["sink"]["file_index_width"], 16);
}

#[test]
fn pinned_go_scheduler_default_preserves_present_false_value() {
    let native = fixture();
    let rows = observations(
        &native,
        "TestReplicaConfig_EnableSplittableCheck_DefaultValue",
    );
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0]["kind"], "default");
    let config = config_binding::replica_defaults();
    assert!(config["scheduler"].is_object());
    assert!(rows[0]["output"]["scheduler"].is_object());
    assert_eq!(config["scheduler"]["enable_splittable_check"], false);
    assert_eq!(
        config["scheduler"]["enable_splittable_check"],
        rows[0]["output"]["scheduler"]["enable-splittable-check"]
    );
}

#[test]
fn pinned_go_scheduler_adjustment_stage_preserves_all_original_calls() {
    let native = fixture();
    let schema: Value = serde_json::from_str(include_str!("../native_toml/native_toml_schema.json")).unwrap();
    let schema = &schema["schema"]["fields"]["scheduler"];
    let rows = observations(
        &native,
        "TestReplicaConfig_EnableSplittableCheck_AutoAdjust",
    );
    assert_eq!(rows.len(), 8);
    for (index, row) in rows.iter().enumerate() {
        assert_eq!(row["kind"], "adjust");
        assert_eq!(row["sequence"], index + 1);
        let mut value = project(&row["input"]["scheduler"], schema);
        let uri = Uri::parse(row["sink_uri"].as_str().unwrap()).unwrap();
        let actual = scheduler(&mut value, &uri);
        assert_eq!(
            actual
                .err()
                .map(|error| error.to_string())
                .unwrap_or_default(),
            row["error"].as_str().unwrap(),
            "{}",
            row["test"]
        );
        assert_eq!(value, project(&row["output"]["scheduler"], schema));
        if index == 5 {
            // The raw nil pointer survives; GetOrZero in the Go assertion is false.
            assert!(value["enable_splittable_check"].is_null());
        }
    }
}
