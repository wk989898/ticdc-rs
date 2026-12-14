use super::*;

fn original_keyless_job_schema() -> (Value, String, String) {
    let fixture: Value = serde_json::from_str(include_str!(
        "../../../tests/fixtures/mq-partition-original-native.json"
    ))
    .unwrap();
    let record = fixture["records"]
        .as_array()
        .unwrap()
        .iter()
        .find(|record| {
            record["root"] == "TestColumnsDispatcher"
                && record["kind"] == "assertion"
                && record["data"]["helper"] == "NotNil"
        })
        .unwrap();
    let job = &record["data"]["arguments"]["items"][0]["value"];
    (
        job["binlog"]["TableInfo"].clone(),
        job["schema_name"].as_str().unwrap().into(),
        job["table_name"].as_str().unwrap().into(),
    )
}

#[test]
fn original_keyless_partition_metadata_keeps_replication_policy_unchanged() {
    let (schema, db, name) = original_keyless_job_schema();
    assert!(schema.get("force_replicate").is_none());
    let error = Table::from_value(&schema, &db, &name).err().unwrap();
    assert!(error
        .to_string()
        .contains("requires a PRIMARY KEY or a UNIQUE key with all columns NOT NULL"));
    let table = Table::from_metadata(&schema, &db, &name).unwrap();
    assert!(table.present() && table.keyless());
    assert!(!table.force_replicate);
    assert_eq!(table.id, schema["id"].as_i64().unwrap());
    assert_eq!((&table.db, &table.name), (&db, &name));
    let expected: Vec<_> = schema["cols"]
        .as_array()
        .unwrap()
        .iter()
        .map(|column| column["name"]["O"].as_str().unwrap())
        .collect();
    let actual: Vec<_> = table
        .columns
        .iter()
        .map(|column| column.name.as_str())
        .collect();
    assert_eq!(actual, expected);
    let normalized: Value = serde_json::from_str(&table.fingerprint).unwrap();
    assert!(normalized.get("force_replicate").is_none());
}

#[test]
fn metadata_entrypoint_still_rejects_nonpublic_columns_before_key_eligibility() {
    let (mut schema, db, name) = original_keyless_job_schema();
    schema["cols"][0]["state"] = serde_json::json!(0);
    let strict = Table::from_value(&schema, &db, &name).err().unwrap();
    let metadata = Table::from_metadata(&schema, &db, &name).err().unwrap();
    assert_eq!(strict.to_string(), "requires public columns");
    assert_eq!(metadata.to_string(), strict.to_string());
}
