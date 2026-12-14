use super::*;
use crate::{canal::row_batch, codec::Table};
use base64::{engine::general_purpose::STANDARD, Engine};
use std::{
    io::{BufRead, BufReader},
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    },
};

fn records(root: &str) -> Vec<Value> {
    let compressed =
        include_bytes!("../../../../tests/fixtures/canal-original-scalar-contracts.jsonl.gz");
    BufReader::new(flate2::read::GzDecoder::new(compressed.as_slice()))
        .lines()
        .map(|line| serde_json::from_str::<Value>(&line.unwrap()).unwrap())
        .filter(|record| record["root"] == root)
        .collect()
}

fn table(input: &Value) -> Table {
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
    table
}

fn values(table: &Table, native: &Value) -> Option<Vec<Value>> {
    if native.is_null() {
        return None;
    }
    assert_eq!(native["native_reencoded_same_chunk"], true);
    // The original mockstore chunk is retained; this lookup key is synthetic.
    let mut key = vec![b't'];
    key.extend_from_slice(&((table.id as u64) ^ (1 << 63)).to_be_bytes());
    key.extend_from_slice(b"_r");
    key.extend_from_slice(&((native["handle"].as_i64().unwrap() as u64) ^ (1 << 63)).to_be_bytes());
    Some(
        table
            .wire_values(
                &key,
                &STANDARD.decode(native["row_v2"].as_str().unwrap()).unwrap(),
            )
            .unwrap(),
    )
}

fn document(bytes: &[u8]) -> Value {
    let mut value: Value = serde_json::from_slice(bytes).unwrap();
    assert!(value["ts"].as_u64().unwrap() > 0);
    value.as_object_mut().unwrap().remove("ts");
    value
}

fn materialized(event: &DmlEvent, native: &Value) -> usize {
    assert_eq!(event.table_info(), &native["table_info"]);
    assert_eq!(Some(event.table_id), native["table_id"].as_i64());
    assert_eq!(Some(event.commit_ts), native["commit_ts"].as_u64());
    assert_eq!(event.schema, native["schema"].as_str().unwrap());
    assert_eq!(event.table, native["table"].as_str().unwrap());
    assert_eq!(event.kind, RowKind::Insert);
    assert!(!event.partial);
    let expected = &native["rows"][0];
    assert_eq!(expected["row_type"], 1);
    let mut fields = 0;
    for (side, actual) in [("after", &event.columns), ("before", &event.before)] {
        if expected[side].is_null() {
            assert!(actual.is_none());
            continue;
        }
        let actual = actual.as_ref().unwrap();
        let expected = expected[side].as_array().unwrap();
        assert_eq!(actual.len(), expected.len());
        for ((actual, expected), field) in actual.iter().zip(expected).zip(&event.metadata.fields) {
            assert_eq!(actual.name, expected["name"].as_str().unwrap());
            assert_eq!(Some(actual.mysql_type), expected["tp"].as_u64());
            assert_eq!(Some(actual.flags), expected["flags"].as_u64());
            assert_eq!(
                super::stream_tests::scalar(&actual.value, field.length),
                expected["value"],
                "{}",
                actual.name
            );
            fields += 1;
        }
    }
    fields
}

fn integer_sql(event: &DmlEvent, native: &[Value]) {
    let expected: Vec<&str> = native
        .iter()
        .filter(|r| r["kind"] == "assertion" && r["data"]["helper"] == "NotZero")
        .map(|r| r["data"]["arguments"][0]["value"].as_str().unwrap())
        .collect();
    assert_eq!(expected.len(), 3);
    // These are the exact strings captured from the original three getters.
    let actual = [
        event.pre_insert_sql(),
        event.pre_update_sql(),
        event.pre_replace_sql(),
    ];
    assert_eq!(actual.as_slice(), expected.as_slice());
    assert!(actual.iter().all(|sql| !sql.is_empty()));
    // Rendering SQL must not turn synthetic decoder metadata into feed metadata.
    assert!(event.table_info()["cols"]
        .as_array()
        .unwrap()
        .iter()
        .all(|c| c["state"] == 0));
}

fn replay(root: &str, expected_sessions: usize) {
    let records = records(root);
    let canonical: Vec<Value> = serde_json::from_str(include_str!(
        "../../../../tests/fixtures/canal-DML-stream-native.json"
    ))
    .unwrap();
    let mut traces = canonical.iter().filter(|r| r["root"] == root);
    let trace = traces.next().unwrap();
    assert!(traces.next().is_none());
    let starts: Vec<usize> = records
        .iter()
        .enumerate()
        .filter(|(_, r)| r["kind"] == "new_row_encoder")
        .map(|(i, _)| i)
        .collect();
    assert_eq!(starts.len(), expected_sessions);
    let (mut packets, mut rows, mut fields, mut comparisons) = (0, 0, 0, 0);
    for (session, start) in starts.iter().copied().enumerate() {
        let end = starts.get(session + 1).copied().unwrap_or(records.len());
        let constructor = &records[start]["data"];
        assert_eq!(constructor["returned_non_nil"], true);
        assert_eq!(constructor["error"], Value::Null);
        let native_config = &constructor["config"];
        assert_eq!(native_config["Protocol"], 5);
        assert_eq!(
            native_config["LargeMessageHandle"]["large-message-handle-option"],
            "none"
        );
        assert_eq!(
            native_config["LargeMessageHandle"]["large-message-handle-compression"],
            "none"
        );
        let config = crate::canal::Config {
            enable_tidb_extension: native_config["EnableTiDBExtension"].as_bool().unwrap(),
            only_output_updated_columns: native_config["OnlyOutputUpdatedColumns"]
                .as_bool()
                .unwrap(),
            content_compatible: native_config["ContentCompatible"].as_bool().unwrap(),
            ..Default::default()
        };
        let callbacks = Arc::new(AtomicUsize::new(0));
        let mut encoder = row_batch::Encoder::new(
            &config,
            native_config["MaxMessageBytes"].as_u64().unwrap() as usize,
        );
        let (mut packet, mut decoder, mut message, mut event) =
            (None, None, None::<DmlMessage>, None::<DmlEvent>);
        for record in &records[start..end] {
            let d = &record["data"];
            match record["kind"].as_str().unwrap() {
                "new_row_encoder" => {}
                "append_row" => {
                    assert_eq!(d["error"], Value::Null);
                    let input = &d["input"];
                    let table = table(input);
                    let after = values(&table, &input["after"]);
                    let before = values(&table, &input["before"]);
                    assert!(after.is_some());
                    let row_key = input["row_key"]
                        .as_str()
                        .map(|v| STANDARD.decode(v).unwrap());
                    encoder
                        .append(row_batch::Event {
                            table: &table,
                            commit_ts: input["commit_ts"].as_u64().unwrap(),
                            after: after.as_deref(),
                            before: before.as_deref(),
                            row_key: row_key.as_deref(),
                            selector: None,
                            callback: Some({
                                let callbacks = Arc::clone(&callbacks);
                                Arc::new(move || {
                                    callbacks.fetch_add(1, Ordering::SeqCst);
                                })
                            }),
                        })
                        .unwrap();
                }
                "build" => {
                    let mut actual = encoder.build();
                    let expected = d["messages"].as_array().unwrap();
                    assert_eq!(actual.len(), expected.len());
                    assert_eq!(actual.len(), 1);
                    let actual = actual.pop().unwrap();
                    assert_eq!(actual.rows, 1);
                    assert_eq!(expected[0]["rows"], 1);
                    assert_eq!(expected[0]["callback_non_nil"], true);
                    assert_eq!(callbacks.load(Ordering::SeqCst), 0);
                    // Supplemental Rust API check; the original Go type tests
                    // left their no-op hooks unused.
                    actual.post_flush();
                    assert_eq!(callbacks.load(Ordering::SeqCst), 1);
                    assert!(actual.packet.key.is_empty());
                    assert_eq!(
                        document(&actual.packet.value),
                        document(
                            &STANDARD
                                .decode(expected[0]["value"].as_str().unwrap())
                                .unwrap()
                        )
                    );
                    packet = Some(actual.packet);
                    assert!(encoder.build().is_empty());
                    packets += 1;
                }
                "new_decoder" => {
                    assert_eq!(d["returned_non_nil"], true);
                    assert_eq!(d["error"], Value::Null);
                    decoder = Some(
                        Decoder::new(
                            d["config"]["EnableTiDBExtension"].as_bool().unwrap(),
                            Compression::None,
                            d["config"]["MaxMessageBytes"].as_u64().unwrap() as usize,
                        )
                        .unwrap(),
                    );
                }
                "decoder_input" => {
                    let packet = packet.as_ref().unwrap();
                    assert_eq!(
                        document(&packet.value),
                        document(&STANDARD.decode(d["value"].as_str().unwrap()).unwrap())
                    );
                    decoder
                        .as_mut()
                        .unwrap()
                        .add_key_value(&packet.key, &packet.value)
                        .unwrap();
                }
                "has_next" => {
                    assert_eq!(d["exists"], true);
                    assert_eq!(d["type"], 1);
                    assert_eq!(
                        decoder.as_mut().unwrap().has_next().unwrap(),
                        Some(MessageType::Row)
                    );
                }
                "decoded_dml_message" => {
                    let actual = decoder.as_ref().unwrap().next_dml_message().unwrap();
                    assert_eq!(Some(actual.table_id), d["table_id"].as_i64());
                    assert_eq!(Some(actual.commit_ts), d["commit_ts"].as_u64());
                    assert_eq!(actual.schema, d["schema"].as_str().unwrap());
                    assert_eq!(actual.table, d["table"].as_str().unwrap());
                    assert_eq!(actual.kind, RowKind::Insert);
                    message = Some(actual);
                }
                "materialized_dml" => {
                    let actual = message.as_ref().unwrap().materialize().unwrap();
                    let native = trace["steps"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .find(|r| {
                            r["sequence"] == record["sequence"] && r["kind"] == "materialized_dml"
                        })
                        .unwrap();
                    fields += materialized(&actual, &native["data"]);
                    if root == "TestIntegerTypes" {
                        integer_sql(&actual, &records[start..end]);
                    }
                    event = Some(actual);
                    rows += 1;
                }
                "compare_row" => {
                    assert_eq!(d["original_comparator_passed"], true);
                    let event = event.as_ref().unwrap();
                    assert_eq!(
                        event.columns.as_ref().unwrap().len(),
                        d["obtained_after"]["columns"].as_array().unwrap().len()
                    );
                    assert_eq!(
                        event.columns.as_ref().unwrap().len(),
                        d["origin_after"]["columns"].as_array().unwrap().len()
                    );
                    comparisons += 1;
                }
                "assertion" => assert_eq!(d["original_assertion_passed"], true),
                kind => panic!("unhandled original scalar operation {kind}"),
            }
        }
        assert!(event.is_some());
    }
    assert_eq!((packets, rows), (expected_sessions, expected_sessions));
    assert_eq!(
        comparisons,
        if root == "TestIntegerContentCompatible" {
            0
        } else {
            expected_sessions
        }
    );
    println!("CANAL_RUST_POST_FLUSH_PRESENCE {root};{packets} callbacks;original Go type hooks were not invoked");
    println!("CANAL_ORIGINAL_SCALAR {root};{packets} complete packets;{rows} materialized rows;{fields} exact native fields");
}

#[test]
fn original_integer_content_compatible() {
    replay("TestIntegerContentCompatible", 1);
}
#[test]
fn original_integer_types() {
    replay("TestIntegerTypes", 4);
}
#[test]
fn original_float_types() {
    replay("TestFloatTypes", 1);
}
#[test]
fn original_time_types() {
    replay("TestTimeTypes", 1);
}
#[test]
fn original_string_types() {
    replay("TestStringTypes", 1);
}
#[test]
fn original_blob_types() {
    replay("TestBlobTypes", 1);
}
#[test]
fn original_text_types() {
    replay("TestTextTypes", 1);
}
#[test]
fn original_other_types() {
    replay("TestOtherTypes", 1);
}

#[test]
fn pre_sql_templates_quote_names_and_preserve_synthetic_metadata() {
    let input = serde_json::json!({"database":"d`b", "table":"t`x", "type":"INSERT",
        "mysqlType":{"z":"int","a`b":"int"}, "data":[{"z":"2","a`b":"1"}]});
    let mut decoder = Decoder::new(false, Compression::None, 4096).unwrap();
    decoder
        .add_key_value(&[], &serde_json::to_vec(&input).unwrap())
        .unwrap();
    assert_eq!(decoder.has_next().unwrap(), Some(MessageType::Row));
    let event = decoder.next_dml_message().unwrap().materialize().unwrap();
    let native = event.table_info().clone();
    assert_eq!(
        event.pre_insert_sql(),
        "INSERT INTO `d``b`.`t``x` (`a``b`,`z`) VALUES (?,?)"
    );
    assert_eq!(
        event.pre_replace_sql(),
        "REPLACE INTO `d``b`.`t``x` (`a``b`,`z`) VALUES (?,?)"
    );
    assert_eq!(
        event.pre_update_sql(),
        "UPDATE `d``b`.`t``x` SET `a``b` = ?,`z` = ?"
    );
    let first = event.pre_insert_sql().as_ptr();
    assert_eq!(first, event.pre_insert_sql().as_ptr());
    assert_eq!(event.table_info(), &native);
}

#[test]
fn pre_sql_templates_remain_bound_to_each_schema_version_after_ddl() {
    let mut decoder = Decoder::new(true, Compression::None, 4096).unwrap();
    let row = |ts, column: &str| {
        serde_json::to_vec(&serde_json::json!({"database":"test", "table":"t",
        "type":"INSERT", "mysqlType":{(column):"int"}, "data":[{(column):"1"}], "_tidb":{"commitTs":ts}})).unwrap()
    };
    decoder.add_key_value(&[], &row(100, "old_column")).unwrap();
    assert_eq!(decoder.has_next().unwrap(), Some(MessageType::Row));
    let first = decoder.next_dml_message().unwrap().materialize().unwrap();
    let old_sql = first.pre_insert_sql().to_owned();
    decoder.observe_ddl("test", "t", 200).unwrap();
    decoder.add_key_value(&[], &row(300, "new_column")).unwrap();
    assert_eq!(decoder.has_next().unwrap(), Some(MessageType::Row));
    let second = decoder.next_dml_message().unwrap().materialize().unwrap();
    assert_eq!(old_sql, "INSERT INTO `test`.`t` (`old_column`) VALUES (?)");
    assert_eq!(
        second.pre_insert_sql(),
        "INSERT INTO `test`.`t` (`new_column`) VALUES (?)"
    );
    assert!(!Arc::ptr_eq(&first.metadata, &second.metadata));
    drop(decoder);
    assert_eq!(first.pre_insert_sql(), old_sql);
    assert_eq!(
        first.pre_update_sql(),
        "UPDATE `test`.`t` SET `old_column` = ?"
    );
    assert_eq!(
        second.pre_replace_sql(),
        "REPLACE INTO `test`.`t` (`new_column`) VALUES (?)"
    );
}
