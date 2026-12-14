//! Exact partial ReplicaConfig inputs from the original Go full validation root.
use super::*;

fn project_scheduler(value: &Value, schema: &Value) -> Value {
    if value.is_null() {
        return Value::Null;
    }
    Value::Object(
        value
            .as_object()
            .unwrap()
            .iter()
            .map(|(name, value)| {
                let field = &schema["fields"][name];
                assert!(!field.is_null(), "unknown scheduler field {name}");
                (field["json"].as_str().unwrap().to_owned(), value.clone())
            })
            .collect(),
    )
}

fn project(value: &Value) -> Value {
    let schema: Value = serde_json::from_str(include_str!("../native_toml/native_toml_schema.json")).unwrap();
    Value::Object(
        value
            .as_object()
            .unwrap()
            .iter()
            .map(|(name, value)| {
                let (name, value) = match name.as_str() {
                    "scheduler" => (
                        "scheduler",
                        project_scheduler(value, &schema["schema"]["fields"]["scheduler"]),
                    ),
                    "memory-quota" => ("memory_quota", value.clone()),
                    "enable-table-monitor" => ("enable_table_monitor", value.clone()),
                    "integrity" => {
                        assert!(value.is_null());
                        ("integrity", Value::Null)
                    }
                    "sql-mode" => ("sql_mode", value.clone()),
                    other => panic!("unmapped original partial-config field {other}"),
                };
                (name.to_owned(), value)
            })
            .collect(),
    )
}

#[tokio::test]
async fn original_splittable_adjustment_validates_complete_partial_configs() {
    let fixture: Value = serde_json::from_str(include_str!(
        "../../../tests/fixtures/original-storage-scheduler-cases.json"
    ))
    .unwrap();
    let rows = fixture["observations"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|row| row["root"] == "TestReplicaConfig_EnableSplittableCheck_AutoAdjust")
        .collect::<Vec<_>>();
    assert_eq!(rows.len(), 8);
    for row in rows {
        assert_eq!(row["error"], "");
        let input = project(&row["input"]);
        assert!(input["sink"].is_null() && input["consistent"].is_null());
        let uri = Uri::parse(row["sink_uri"].as_str().unwrap()).unwrap();
        let prepared = validate_and_adjust(input, uri, |_| async {
            panic!("the original partial config has no consistency storage")
        })
        .await
        .unwrap();
        assert_eq!(prepared.replica, project(&row["output"]), "{}", row["test"]);
        assert!(prepared.protocol.is_empty());
        assert!(!prepared.replica.as_object().unwrap().contains_key("sink"));
        assert!(!prepared
            .replica
            .as_object()
            .unwrap()
            .contains_key("consistent"));
        println!(
            "PINNED_PARTIAL_REPLICA {}",
            json!({"test":row["test"],
            "sequence":row["sequence"],"output":prepared.replica,"completed":true})
        );
    }
    // API requests still populate their own defaults before validation.
    let request =
        config_binding::bind(br#"{"sink_uri":"kafka://localhost:9092/test","replica_config":{}}"#)
            .unwrap();
    let api = prepare(&request, |_| async {
        panic!("default consistency is disabled")
    })
    .await
    .unwrap_err();
    assert_eq!(api.code, Some("CDC:ErrSinkUnknownProtocol"));
    // Native FixScheduler fills a nil scheduler without applying the separate
    // explicit-scheduler SQL adjustment to that freshly supplied default.
    let empty = validate_and_adjust(
        json!({}),
        Uri::parse("mysql://localhost/").unwrap(),
        |_| async { panic!("nil consistency must not call storage") },
    )
    .await
    .unwrap();
    assert_eq!(empty.replica["memory_quota"], 1_073_741_824_u64);
    assert_eq!(
        empty.replica["scheduler"],
        config_binding::replica_defaults()["scheduler"]
    );
    assert_eq!(empty.replica["scheduler"]["enable_splittable_check"], false);
    assert!(!empty.replica.as_object().unwrap().contains_key("integrity"));
    let sync = validate_and_adjust(
        json!({"enable_sync_point":true}),
        Uri::parse("mysql://localhost/").unwrap(),
        |_| async { panic!("nil consistency must not call storage") },
    )
    .await
    .unwrap();
    assert!(!sync
        .replica
        .as_object()
        .unwrap()
        .contains_key("sync_point_interval"));
    assert!(!sync
        .replica
        .as_object()
        .unwrap()
        .contains_key("sync_point_retention"));
    for (uri, config) in [
        ("kafka://localhost/test", json!({"enable_sync_point":true})),
        (
            "mysql://localhost/",
            json!({"enable_sync_point":true,"sync_point_interval":1}),
        ),
        (
            "mysql://localhost/",
            json!({"enable_sync_point":true,"sync_point_retention":1}),
        ),
    ] {
        let error = validate_and_adjust(config, Uri::parse(uri).unwrap(), |_| async {
            panic!("nil consistency must not call storage")
        })
        .await
        .unwrap_err();
        assert_eq!(error.code, Some("CDC:ErrInvalidReplicaConfig"));
    }
}
