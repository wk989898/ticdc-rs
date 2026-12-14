use super::*;
use base64::{engine::general_purpose::STANDARD, Engine};
use std::io::{BufRead, BufReader};

fn original_records(root: &str) -> Vec<Value> {
    let raw = include_bytes!("../../../tests/fixtures/debezium-original-data-type-suites.jsonl.gz");
    let records: Vec<Value> = BufReader::new(flate2::read::GzDecoder::new(raw.as_slice()))
        .lines()
        .map(|line| serde_json::from_str(&line.unwrap()).unwrap())
        .filter(|row: &Value| row["root"] == root)
        .collect();
    assert_eq!(records.len(), 16);
    for (index, record) in records.iter().enumerate() {
        assert_eq!(record["sequence"], index + 1);
        assert_eq!(record["test"], format!("{root}/TestDataTypes"));
    }
    records
}

fn operation<'a>(records: &'a [Value], kind: &str) -> &'a Value {
    let mut found = records.iter().filter(|row| row["kind"] == kind);
    let result = &found.next().unwrap()["data"];
    assert!(
        found.next().is_none(),
        "duplicate original operation {kind}"
    );
    result
}

fn binary(raw: &Value) -> Vec<u8> {
    STANDARD.decode(raw.as_str().unwrap()).unwrap()
}

fn original_json(raw: &[u8]) -> Value {
    fn numbers(value: &mut Value) {
        match value {
            Value::Number(number) => *value = json!(number.as_f64().unwrap()),
            Value::Array(values) => values.iter_mut().for_each(numbers),
            Value::Object(values) => values.values_mut().for_each(numbers),
            _ => {}
        }
    }
    let mut value: Value = serde_json::from_slice(raw).unwrap();
    numbers(&mut value);
    // The Go filter checks membership in ignoredRecordPaths. Its bool value
    // is unused, so schema is ignored for both suite configurations.
    value.as_object_mut().unwrap().remove("schema");
    let payload = value["payload"].as_object_mut().unwrap();
    payload.remove("source");
    payload.remove("ts_ms");
    value
}

fn replay(root: &str, disable_schema: bool) {
    let records = original_records(root);
    let original_ddl = include_str!("../../../tests/fixtures/debezium-original-datatype.ddl.sql");
    let original_dml = include_str!("../../../tests/fixtures/debezium-original-datatype.dml.sql");
    let golden_value = include_bytes!("../../../tests/fixtures/debezium-original-datatype.dbz.json");
    let golden_key = include_bytes!("../../../tests/fixtures/debezium-original-datatype.dbz.key.json");
    // These compile-time reads preserve the original four successful file reads.
    assert!(original_ddl.starts_with("CREATE TABLE foo("));
    assert!(original_dml.starts_with("INSERT INTO foo VALUES ("));
    let _: Value = serde_json::from_slice(golden_value).unwrap();
    let _: Value = serde_json::from_slice(golden_key).unwrap();
    let ctor = operation(&records, "new_row_encoder");
    assert_eq!(ctor["time_zone"], "UTC");
    assert_eq!(ctor["returned_non_nil"], true);
    assert!(ctor["error"].is_null());
    let native = &ctor["config"];
    assert_eq!(native["DebeziumDisableSchema"], disable_schema);
    assert_eq!(native["EnableTiDBExtension"], false);
    let config = Config {
        extension: native["EnableTiDBExtension"].as_bool().unwrap(),
        disable_schema: native["DebeziumDisableSchema"].as_bool().unwrap(),
        old_value: native["DebeziumOutputOldValue"].as_bool().unwrap(),
        cluster_id: ctor["cluster_id"].as_str().unwrap().into(),
        ..Default::default()
    };
    let append = operation(&records, "append_row");
    assert!(append["error"].is_null());
    let input = &append["input"];
    assert_eq!(input["source_schema"], "test");
    assert_eq!(input["source_table"], "foo");
    assert!(input["before"].is_null());
    assert_eq!(input["commit_ts"], 1);
    let mut table = Table::from_value_mode(
        &input["table_info"],
        input["source_schema"].as_str().unwrap(),
        input["source_table"].as_str().unwrap(),
        true,
    )
    .unwrap();
    table
        .set_target(crate::table_route::Name::new(
            input["target_schema"].as_str().unwrap(),
            input["target_table"].as_str().unwrap(),
        ))
        .unwrap();
    assert!(table.present());
    let row = &input["after"];
    assert_eq!(row["native_reencoded_same_chunk"], true);
    assert_eq!(row["synthetic_key_is_not_physical_TiKV_capture"], true);
    let mut lookup = vec![b't'];
    lookup.extend_from_slice(&((table.id as u64) ^ (1 << 63)).to_be_bytes());
    lookup.extend_from_slice(b"_r");
    lookup.extend_from_slice(&((row["handle"].as_i64().unwrap() as u64) ^ (1 << 63)).to_be_bytes());
    let values = table.wire_values(&lookup, &binary(&row["row_v2"])).unwrap();
    assert_eq!(values.len(), row["columns"].as_array().unwrap().len());
    let build = operation(&records, "build");
    assert_eq!(build["encoder_id"], ctor["object_id"]);
    assert_eq!(append["encoder_id"], ctor["object_id"]);
    assert_eq!(build["messages"].as_array().unwrap().len(), 1);
    let packet = &build["messages"][0];
    let native_value: Value = serde_json::from_slice(&binary(&packet["value"])).unwrap();
    let native_key: Value = serde_json::from_slice(&binary(&packet["key"])).unwrap();
    let produced = row_values(
        &table,
        1,
        Some(&values),
        None,
        &config,
        None,
        native_value["payload"]["ts_ms"].as_i64().unwrap(),
    )
    .unwrap();
    // Full native packet comparisons supplement the narrower original golden
    // comparator. In particular, the complete enabled schema is checked here.
    assert_eq!(
        serde_json::from_slice::<Value>(&produced.key).unwrap(),
        native_key
    );
    assert_eq!(
        serde_json::from_slice::<Value>(&produced.value).unwrap(),
        native_value
    );
    assert_eq!(native_value.get("schema").is_none(), disable_schema);
    let comparisons: Vec<_> = records
        .iter()
        .filter(|row| row["kind"] == "original_JSON_compare")
        .collect();
    assert_eq!(comparisons.len(), 2);
    for ((comparison, golden), actual) in comparisons
        .iter()
        .zip([golden_value.as_slice(), golden_key.as_slice()])
        .zip([produced.value.as_slice(), produced.key.as_slice()])
    {
        let comparison = &comparison["data"];
        assert_eq!(binary(&comparison["expected"]), golden);
        assert_eq!(comparison["disable_schema"], disable_schema);
        assert_eq!(comparison["original_comparator_passed"], true);
        assert_eq!(original_json(actual), original_json(golden));
    }
    let mut assertions = [0; 3];
    for record in records.iter().filter(|row| row["kind"] == "assertion") {
        let data = &record["data"];
        assert_eq!(data["original_assertion_passed"], true);
        match data["helper"].as_str().unwrap() {
            "NotNil" => {
                assert!(table.present());
                assertions[0] += 1;
            }
            "Nil" => {
                assert!(data["arguments"][0].is_null());
                assertions[1] += 1;
            }
            "Len" => {
                assert_eq!(data["arguments"][1]["value"], 1);
                assertions[2] += 1;
            }
            helper => panic!("unmapped original assertion {helper}"),
        }
    }
    assert_eq!(assertions, [1, 9, 1]);
    println!("DEBEZIUM_ORIGINAL_SUITE {root};11 assertions;2 golden comparisons;{} native source columns;complete native key/value/schema", values.len());
}

#[test]
fn original_suite_enable_schema() {
    replay("TestDebeziumSuiteEnableSchema", false);
}

#[test]
fn original_suite_disable_schema() {
    replay("TestDebeziumSuiteDisableSchema", true);
}
