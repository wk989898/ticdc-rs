//! Replay the writer's native physical chunk inputs through production batching.
use super::*;
use crate::sql_compaction::{self, Change, Event};
use serde_json::{json, Value};
use std::time::{Duration, Instant};

fn fixture() -> Value {
    serde_json::from_str(include_str!(
        "../../../../tests/fixtures/mysql-writer-original-native.json"
    ))
    .unwrap()
}

fn raw_bytes(text: &str) -> Vec<u8> {
    assert_eq!(text.len() % 2, 0);
    (0..text.len())
        .step_by(2)
        .map(|offset| u8::from_str_radix(&text[offset..offset + 2], 16).unwrap())
        .collect()
}

fn events(input: &Value, table: &Table) -> Vec<Event> {
    input["items"]
        .as_array()
        .unwrap()
        .iter()
        .map(|input| {
            let value = &input["value"];
            assert_eq!(value["physical_chunk_rows_are_source_input_not_KV"], true);
            let types = value["row_types"]["items"].as_array().unwrap();
            let rows = value["physical_chunk_rows"].as_array().unwrap();
            assert_eq!(rows.len(), types.len());
            let info = &value["table_info"];
            let columns = info["table_info"]["cols"].as_array().unwrap();
            let metadata = Table::from_value(
                &info["table_info"],
                info["schema"].as_str().unwrap(),
                info["table"].as_str().unwrap(),
            )
            .unwrap();
            assert_eq!(table.fingerprint, metadata.fingerprint);
            Event {
                commit: value["event"]["commit_ts"].as_u64().unwrap(),
                replicating: value["event"]["replicating_ts"].as_u64().unwrap(),
                rows: rows
                    .iter()
                    .zip(types)
                    .map(|(row, kind)| {
                        assert_eq!(kind["value"], 1, "native generateBatchSQL input kind");
                        let row = row.as_array().unwrap();
                        let values = table
                            .columns
                            .iter()
                            .map(|column| {
                                let position = columns
                                    .iter()
                                    .position(|raw| raw["id"] == column.id)
                                    .unwrap();
                                let raw = &row[position];
                                assert_eq!(raw["column_index"], position);
                                if raw["is_null"] == true {
                                    return "NULL".to_owned();
                                }
                                let bytes = raw_bytes(raw["raw_hex"].as_str().unwrap());
                                match column.tp {
                                    3 | 8 => {
                                        i64::from_le_bytes(bytes.try_into().unwrap()).to_string()
                                    }
                                    15 | 253 | 254 => crate::codec::hex_literal(&bytes),
                                    other => panic!("unexpected native chunk type {other}"),
                                }
                            })
                            .collect::<Vec<_>>();
                        Change {
                            kind: Kind::Insert,
                            before: Vec::new(),
                            after: table
                                .compaction_key(&table.key_literals(&values).unwrap())
                                .unwrap(),
                            row: Row {
                                keys: Vec::new(),
                                values,
                                audit: None,
                            },
                        }
                    })
                    .collect(),
            }
        })
        .collect()
}

fn argument(arg: &Arg) -> Value {
    match arg {
        Arg::Null => json!({"go_type":"<nil>","value":null}),
        Arg::Signed(value) => json!({"go_type":"int64","value":value}),
        Arg::Text(value) => json!({"go_type":"string","value":value}),
        Arg::TextBytes(value) => {
            json!({"go_type":"string","value":std::str::from_utf8(value).unwrap()})
        }
        other => panic!("unexpected native writer argument {other:?}"),
    }
}
fn expected_argument(arg: &Value) -> Value {
    if let Some(bytes) = arg["bytes_hex"].as_str() {
        assert_eq!(raw_bytes(bytes), arg["value"].as_str().unwrap().as_bytes());
    }
    json!({"go_type":arg["go_type"],"value":arg["value"]})
}
fn sorted_tuples(arguments: Vec<Value>, columns: usize) -> Vec<Vec<Value>> {
    assert_eq!(arguments.len() % columns, 0);
    let mut tuples = arguments
        .chunks_exact(columns)
        .map(<[Value]>::to_vec)
        .collect::<Vec<_>>();
    tuples.sort_by_key(|tuple| serde_json::to_string(tuple).unwrap());
    tuples
}

#[test]
fn original_generate_batch_sql_preserves_native_chunks_tuples_and_thousand_row_budget() {
    let native = fixture();
    let mut observed = Vec::new();
    for call in native["records"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|row| row["kind"] == "operation_Writer.generateBatchSQL")
    {
        let input = &call["data"]["arguments"]["items"];
        let cfg = &input[0]["value"]["config"]["exported"];
        let info = &input[1]["items"][0]["value"]["table_info"];
        let table = Table::from_value(
            &info["table_info"],
            info["schema"].as_str().unwrap(),
            info["table"].as_str().unwrap(),
        )
        .unwrap();
        let spec = crate::sql_batch::Spec {
            max_rows: cfg["MaxTxnRow"].as_u64().unwrap() as usize,
            ..Default::default()
        };
        let forced = cfg["SafeMode"].as_bool().unwrap();
        let start = Instant::now();
        let prepared = sql_compaction::prepare(
            events(&input[1], &table),
            &table,
            &spec,
            forced,
            input[0]["value"]["error_caused_safe_mode"]
                .as_bool()
                .unwrap(),
            Some(true),
        )
        .unwrap();
        let mut commands = Vec::new();
        for batch in prepared {
            assert!(!batch.normal);
            let rows = batch
                .rows
                .into_iter()
                .map(|change| change.row)
                .collect::<Vec<_>>();
            for rows in rows.chunks(spec.max_rows) {
                commands.push(
                    Command::grouped(&table, rows, Kind::Insert, batch.safe, true, true).unwrap(),
                );
            }
        }
        let duration = start.elapsed();
        let expected = &call["data"]["returns"]["items"];
        assert_eq!(
            commands.len(),
            expected[0]["items"].as_array().unwrap().len()
        );
        assert_eq!(
            commands.len(),
            expected[1]["items"].as_array().unwrap().len()
        );
        assert_eq!(
            commands.len(),
            expected[2]["items"].as_array().unwrap().len()
        );
        for (position, command) in commands.iter().enumerate() {
            assert_eq!(command.template, expected[0]["items"][position]["value"]);
            assert_eq!(expected[2]["items"][position]["value"], 1);
            let actual = command.args.iter().map(argument).collect::<Vec<_>>();
            let expected = expected[1]["items"][position]["items"]
                .as_array()
                .unwrap()
                .iter()
                .map(expected_argument)
                .collect::<Vec<_>>();
            if forced {
                // The original assertion admits all six complete-tuple
                // permutations for three safe-mode INSERT rows.
                assert_eq!(
                    sorted_tuples(actual, table.columns.len()),
                    sorted_tuples(expected, table.columns.len())
                );
            } else {
                assert_eq!(actual, expected);
            }
        }
        if spec.max_rows == 1000 {
            assert!(
                duration < Duration::from_millis(500),
                "1000 rows took {duration:?}"
            );
            assert_eq!(commands.len(), 1);
            assert_eq!(commands[0].args.len(), 2000);
            assert_eq!(commands[0].template.matches('?').count(), 2000);
        }
        observed.push(
            json!({"sequence":call["sequence"],"sql_count":commands.len(),
            "arguments":commands.iter().map(|command|command.args.len()).collect::<Vec<_>>(),
            "duration_ns":duration.as_nanos(),"safe":forced}),
        );
    }
    assert_eq!(observed.len(), 3);
    println!("MYSQL_WRITER_NATIVE_BATCH {}", json!(observed));
}
