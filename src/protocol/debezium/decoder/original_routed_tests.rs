use super::*;
use crate::codec::Table;
use base64::{engine::general_purpose::STANDARD, Engine};
use serde_json::{json, Value};
use std::io::{BufRead, BufReader};
fn records(root: &str) -> Vec<Value> {
    let rows: Vec<Value> = BufReader::new(flate2::read::GzDecoder::new(
        include_bytes!("../../../../tests/fixtures/debezium-original-routed-contracts.jsonl.gz")
            .as_slice(),
    ))
    .lines()
    .map(|l| serde_json::from_str(&l.unwrap()).unwrap())
    .filter(|r: &Value| r["root"] == root)
    .collect();
    assert_eq!(rows.len(), if root.contains("DML") { 16 } else { 13 });
    assert_eq!(rows.iter().filter(|r| r["kind"] == "assertion").count(), 7);
    assert!(rows
        .iter()
        .filter(|r| r["kind"] == "assertion")
        .all(|r| r["data"]["original_assertion_passed"] == true));
    rows
}
fn operation<'a>(rows: &'a [Value], kind: &str) -> &'a Value {
    let mut found = rows.iter().filter(|r| r["kind"] == kind);
    let result = &found.next().unwrap()["data"];
    assert!(found.next().is_none());
    result
}
fn config(rows: &[Value]) -> Config {
    let ctor = operation(rows, "new_row_encoder");
    let cfg = &ctor["config"];
    assert!(ctor["error"].is_null());
    assert_eq!(ctor["returned_non_nil"], true);
    assert_eq!(ctor["time_zone"], "UTC");
    Config {
        extension: cfg["EnableTiDBExtension"].as_bool().unwrap(),
        disable_schema: cfg["DebeziumDisableSchema"].as_bool().unwrap(),
        old_value: cfg["DebeziumOutputOldValue"].as_bool().unwrap(),
        cluster_id: ctor["cluster_id"].as_str().unwrap().into(),
        ..Default::default()
    }
}
fn data(raw: &Value) -> Vec<u8> {
    STANDARD.decode(raw.as_str().unwrap()).unwrap()
}
fn packet(packet: &crate::message::Message, native: &Value) {
    assert_eq!(
        serde_json::from_slice::<Value>(&packet.key).unwrap(),
        serde_json::from_slice::<Value>(&data(&native["key"])).unwrap()
    );
    assert_eq!(
        serde_json::from_slice::<Value>(&packet.value).unwrap(),
        serde_json::from_slice::<Value>(&data(&native["value"])).unwrap()
    );
}
fn decoder(rows: &[Value], cfg: Config) -> Decoder {
    let ctor = operation(rows, "new_decoder");
    assert_eq!(ctor["idx"], 0);
    assert_eq!(ctor["upstream_DB_nil"], true);
    Decoder::new(cfg, chrono_tz::UTC, 65536).unwrap()
}
#[test]
fn original_encode_routed_dml_event_uses_target_names() {
    let root = "TestEncodeRoutedDMLEventUsesTargetNames";
    let rows = records(root);
    let config = config(&rows);
    let append = operation(&rows, "append_row");
    assert!(append["error"].is_null());
    let input = &append["input"];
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
    let mut key = vec![b't'];
    key.extend_from_slice(&((table.id as u64) ^ (1 << 63)).to_be_bytes());
    key.extend_from_slice(b"_r");
    key.extend_from_slice(
        &((input["after"]["handle"].as_i64().unwrap() as u64) ^ (1 << 63)).to_be_bytes(),
    );
    let after = table
        .wire_values(&key, &data(&input["after"]["row_v2"]))
        .unwrap();
    let build = operation(&rows, "build");
    assert_eq!(build["messages"].as_array().unwrap().len(), 1);
    let native = &build["messages"][0];
    let value: Value = serde_json::from_slice(&data(&native["value"])).unwrap();
    let produced = crate::debezium::row_values(
        &table,
        input["commit_ts"].as_u64().unwrap(),
        Some(&after),
        None,
        &config,
        None,
        value["payload"]["ts_ms"].as_i64().unwrap(),
    )
    .unwrap();
    packet(&produced, native);
    let mut decoder = decoder(&rows, config);
    decoder
        .add_key_value(&produced.key, &produced.value)
        .unwrap();
    assert_eq!(decoder.has_next().unwrap(), Some(MessageType::Row));
    let message = decoder.next_dml_message().unwrap();
    let actual = message.materialize().unwrap();
    assert_eq!(
        (actual.schema.as_str(), actual.table.as_str()),
        ("target_db", "target_table")
    );
    let native = operation(&rows, "materialized_dml");
    assert_eq!(actual.table_info(), &native["table_info"]);
    let all = native_tests::cases();
    let expected = &all
        .iter()
        .find(|c| c["input"]["id"] == format!("original:{root}"))
        .unwrap()["expected"]["event"]["rows"][0];
    assert_eq!(
        native_tests::columns(&actual.columns, &expected["after"]),
        2
    );
    native_tests::columns(&actual.before, &expected["before"]);
    let compared = operation(&rows, "compare_row");
    assert_eq!(compared["original_comparator_passed"], true);
    for column in actual.columns.as_ref().unwrap() {
        let fields = compared["origin_after"]["columns"].as_array().unwrap();
        let field = fields.iter().find(|f| f["name"] == column.name).unwrap();
        assert_eq!(column.mysql_type, field["type"]);
        match &column.value {
            Scalar::Signed(n) => assert_eq!(json!(n), field["value"]),
            Scalar::Bytes(bytes) => assert_eq!(
                bytes.iter().map(|b| format!("{b:02x}")).collect::<String>(),
                field["bytes_hex"]
            ),
            other => panic!("unexpected routed scalar {other:?}"),
        }
    }
    assert!(decoder.has_next().unwrap().is_none());
    println!("DEBEZIUM_ORIGINAL_ROUTED {root};7 assertions;actual producer and consumer;complete native metadata;2 source fields;original CompareRow");
}
#[test]
fn original_encode_routed_ddl_event_uses_target_names() {
    let root = "TestEncodeRoutedDDLEventUsesTargetNames";
    let rows = records(root);
    let config = config(&rows);
    let encoded = operation(&rows, "encode_ddl");
    assert!(encoded["error"].is_null());
    let input = &encoded["input"];
    let native = &encoded["message"];
    assert!(!native.is_null());
    let value: Value = serde_json::from_slice(&data(&native["value"])).unwrap();
    let produced = crate::debezium::ddl(
        input["target_schema"].as_str().unwrap(),
        input["target_table"].as_str().unwrap(),
        input["commit_ts"].as_u64().unwrap(),
        input["type"].as_u64().unwrap(),
        input["query"].as_str().unwrap(),
        Some(&input["table_info"]),
        None,
        &config,
        value["payload"]["ts_ms"].as_i64().unwrap(),
    )
    .unwrap()
    .unwrap();
    packet(&produced, native);
    let mut decoder = decoder(&rows, config);
    decoder
        .add_key_value(&produced.key, &produced.value)
        .unwrap();
    assert_eq!(decoder.has_next().unwrap(), Some(MessageType::Ddl));
    let decoded = decoder.next_ddl_event().unwrap();
    assert_eq!(
        (decoded.schema.as_str(), decoded.table.as_str()),
        ("target_db", "target_table")
    );
    assert_eq!(decoded.query, input["query"]);
    let expected = operation(&rows, "decoded_ddl");
    assert_eq!(decoded.action, expected["type"]);
    assert_eq!(decoded.commit_ts, expected["commit_ts"]);
    assert!(decoder.has_next().unwrap().is_none());
    println!("DEBEZIUM_ORIGINAL_ROUTED {root};7 assertions;actual producer and consumer;complete native packet;target names and original query");
}
