use super::*;

fn fixture() -> Value {
    serde_json::from_str(include_str!(
        "../../../tests/fixtures/debezium-ddl-original-assertions.json"
    ))
    .unwrap()
}

fn encode(call: &Value, batch: bool) -> Result<Option<Message>> {
    let cfg = Config {
        cluster_id: call["config"]["cluster_id"].as_str().unwrap().into(),
        disable_schema: call["config"]["disable_schema"].as_bool().unwrap(),
        extension: call["config"]["extension"].as_bool().unwrap(),
        old_value: call["config"]["old_value"].as_bool().unwrap(),
        ..Default::default()
    };
    let previous = Some((
        call["previous_db"].as_str().unwrap(),
        call["previous_table"].as_str().unwrap(),
    ));
    let db = call["db"].as_str().unwrap();
    let table = call["table"].as_str().unwrap();
    let ts = call["ts"].as_u64().unwrap();
    let kind = call["kind_code"].as_u64().unwrap();
    let query = call["query"].as_str().unwrap();
    let info = Some(&call["table_info"]);
    let now = call["config"]["now_ms"].as_i64().unwrap();
    if batch {
        ddl(db, table, ts, kind, query, info, previous, &cfg, now)
    } else {
        super::ddl::encode_ddl(db, table, ts, kind, query, info, previous, &cfg, now).map(Some)
    }
}

fn verify(root: &str, assertions: usize, calls: usize, json_count: usize, contains_count: usize) {
    let fixture = fixture();
    assert_eq!(fixture["original_assertions"], 16);
    assert_eq!(fixture["codec_calls"], 5);
    let rows: Vec<_> = fixture["observations"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|row| row["root"] == root)
        .collect();
    assert_eq!(rows.len(), assertions + calls);
    let setup = rows.iter().find(|row| row["kind"] == "codec_call").unwrap();
    let mut last: Option<(&Value, Result<Option<Message>>)> = None;
    let (mut checked, mut encoded, mut json_checked, mut contains_checked) = (0, 0, 0, 0);
    for (index, row) in rows.iter().enumerate() {
        assert_eq!(row["sequence"], index + 1);
        if row["kind"] == "codec_call" {
            let result = encode(row, false);
            if row["error_nil"] == true {
                let packet = result.as_ref().unwrap().as_ref().unwrap();
                // Compare the complete observed Go output, including its exact
                // uint64 TSO. No JSON fields or integer values are normalized.
                for (output, data) in [("key", &packet.key), ("value", &packet.value)] {
                    let expected: Value =
                        serde_json::from_str(row[output].as_str().unwrap()).unwrap();
                    let actual: Value = serde_json::from_slice(data).unwrap();
                    assert_eq!(expected, actual, "{root} {output} at {}", row["site"]);
                }
            }
            last = Some((row, result));
            encoded += 1;
            continue;
        }
        checked += 1;
        let site = row["site"].as_str().unwrap();
        match row["helper"].as_str().unwrap() {
            "NotNil" => {
                assert_eq!(row["not_nil"], true);
                let table = Table::from_value(
                    &setup["table_info"],
                    setup["origin_db"].as_str().unwrap(),
                    setup["origin_table"].as_str().unwrap(),
                )
                .unwrap();
                assert!(table.present());
                assert!(!table.columns.is_empty());
            }
            "Nil" | "NoError" => {
                assert_eq!(row["nil"], true);
                assert!(last.as_ref().unwrap().1.is_ok(), "{root} {site}");
            }
            "ErrorIs" => {
                let (call, result) = last.as_ref().unwrap();
                let error = result.as_ref().err().expect("expected codec error");
                assert!(error.is::<super::ddl::UnsupportedDdlType>());
                assert_eq!(row["matched"], true);
                assert_eq!(row["code"], super::ddl::UnsupportedDdlType::CODE);
                assert_eq!(row["expected_code"], super::ddl::UnsupportedDdlType::CODE);
                assert_eq!(error.to_string(), call["error"].as_str().unwrap());
                assert_eq!(call["batch_omitted_without_error"], true);
                assert!(encode(call, true).unwrap().is_none());
            }
            "JSONEq" | "Contains" => {
                assert_eq!(
                    row["expected"],
                    fixture["assertion_sites"][site]["expected_literal"]
                );
                let (call, result) = last.as_ref().unwrap();
                let packet = result.as_ref().unwrap().as_ref().unwrap();
                let data = if row["actual"] == call["key"] {
                    &packet.key
                } else {
                    assert_eq!(row["actual"], call["value"]);
                    &packet.value
                };
                if row["helper"] == "JSONEq" {
                    let expected: Value =
                        serde_json::from_str(row["expected"].as_str().unwrap()).unwrap();
                    let actual: Value = serde_json::from_slice(data).unwrap();
                    assert_eq!(expected, actual, "original {root} assertion {site}");
                    json_checked += 1;
                } else {
                    assert!(
                        std::str::from_utf8(data)
                            .unwrap()
                            .contains(row["expected"].as_str().unwrap()),
                        "original {root} assertion {site}"
                    );
                    contains_checked += 1;
                }
            }
            other => panic!("unmapped original assertion {other}"),
        }
    }
    assert_eq!(
        (checked, encoded, json_checked, contains_checked),
        (assertions, calls, json_count, contains_count)
    );
}

#[test]
fn original_ddl_event() {
    verify("TestDDLEvent", 10, 4, 6, 0);
}

#[test]
fn original_table_route_ddl_rename_uses_target_names() {
    verify("TestTableRouteDDLRenameUsesTargetNames", 6, 1, 0, 4);
}

#[test]
fn batch_skips_only_unsupported_ddl_errors() {
    let cfg = Config::default();
    for kind in [0, 255, 1024] {
        let error = super::ddl::encode_ddl("test", "table", 1, kind, "DDL", None, None, &cfg, 0)
            .err()
            .expect("expected codec error");
        assert!(error.is::<super::ddl::UnsupportedDdlType>());
        assert!(ddl("test", "table", 1, kind, "DDL", None, None, &cfg, 0)
            .unwrap()
            .is_none());
    }
    for kind in [3, 14] {
        let error = ddl("test", "table", 1, kind, "DDL", None, None, &cfg, 0)
            .err()
            .expect("expected codec error");
        assert!(!error.is::<super::ddl::UnsupportedDdlType>());
        assert!(error.to_string().contains("lacks table metadata"));
    }
}
