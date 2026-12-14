use super::*;

fn verify_original_codec(root: &str, assertions: usize, calls: usize, json_assertions: usize) {
    let fixture: Value = serde_json::from_str(include_str!(
        "../../../tests/fixtures/debezium-codec-original-assertions.json"
    ))
    .unwrap();
    assert_eq!(fixture["original_assertions"], 39);
    assert_eq!(fixture["codec_calls"], 15);
    let rows = fixture["observations"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|r| r["root"] == root)
        .collect::<Vec<_>>();
    assert_eq!(rows.len(), assertions + calls);
    let first = rows.iter().find(|r| r["kind"] == "codec_call").unwrap();
    let setup_rows = match root {
        "TestCheckPointEvent" => vec![],
        "TestEncodeInsert" => vec![first["after"].as_array()],
        "TestEncodeUpdate" => vec![first["before"].as_array(), first["after"].as_array()],
        "TestEncodeDelete" => vec![first["before"].as_array()],
        _ => panic!("unknown original root"),
    };
    let setup_table = if root == "TestCheckPointEvent" {
        None
    } else {
        Some(
            Table::from_value(
                &first["table_info"],
                first["db"].as_str().unwrap(),
                first["table"].as_str().unwrap(),
            )
            .unwrap(),
        )
    };
    let mut last: Option<(&Value, Result<Message>)> = None;
    let (mut checked, mut encoded, mut json_checked, mut nil_checked, mut present, mut next_row) =
        (0, 0, 0, 0, 0, 0);
    for (i, row) in rows.iter().enumerate() {
        assert_eq!(row["sequence"].as_u64().unwrap(), i as u64 + 1);
        if row["kind"] == "codec_call" {
            encoded += 1;
            let native = &row["config"];
            let mut cfg = Config {
                cluster_id: native["cluster_id"].as_str().unwrap().into(),
                disable_schema: native["disable_schema"].as_bool().unwrap(),
                old_value: native["old_value"].as_bool().unwrap(),
                extension: native["extension"].as_bool().unwrap(),
                ..Default::default()
            };
            let ts = row["ts"].as_u64().unwrap();
            let now = native["now_ms"].as_i64().unwrap();
            let result = if row["helper"] == "EncodeCheckpointEvent" {
                // The Go root calls the low-level serializer, bypassing its
                // BatchEncoder extension gate. Rust exposes the gated entry.
                // Check that gate, then enable it to test the same serializer.
                assert!(!cfg.extension);
                assert!(watermark(ts, &cfg, now).unwrap().is_none());
                cfg.extension = true;
                watermark(ts, &cfg, now).map(|packet| packet.expect("enabled checkpoint packet"))
            } else {
                (|| -> Result<Message> {
                    let table = Table::from_value(
                        &row["table_info"],
                        row["db"].as_str().unwrap(),
                        row["table"].as_str().unwrap(),
                    )?;
                    row_values(
                        &table,
                        ts,
                        row["after"].as_array().map(Vec::as_slice),
                        row["before"].as_array().map(Vec::as_slice),
                        &cfg,
                        None,
                        now,
                    )
                })()
            };
            last = Some((row, result));
            continue;
        }
        checked += 1;
        let helper = row["helper"].as_str().unwrap();
        match helper {
            "NotNil" | "True" => {
                // Go's fixture obtains chunk rows from its in-process TiDB.
                // Load that actual native schema and its retained row values.
                let ordinal = if helper == "NotNil" {
                    &mut present
                } else {
                    &mut next_row
                };
                let input = setup_rows[*ordinal].expect("original source row must exist");
                let table = setup_table
                    .as_ref()
                    .expect("original source table must exist");
                assert!(table.present());
                assert_eq!(input.len(), table.columns.len());
                assert!(!input.is_empty());
                *ordinal += 1;
            }
            "Nil" => {
                assert_eq!(row["nil"], true);
                let (_, packet) = last.as_ref().unwrap();
                assert!(
                    packet.is_ok(),
                    "original {root} codec error at {}: {:?}",
                    row["site"],
                    packet.as_ref().err()
                );
                nil_checked += 1;
            }
            "JSONEq" => {
                let site = row["site"].as_str().unwrap();
                assert_eq!(
                    row["expected"],
                    fixture["assertion_sites"][site]["expected_literal"]
                );
                let expected: Value =
                    serde_json::from_str(row["expected"].as_str().unwrap()).unwrap();
                let native_actual: Value =
                    serde_json::from_str(row["actual"].as_str().unwrap()).unwrap();
                assert_eq!(expected, native_actual);
                let (call, packet) = last.as_ref().unwrap();
                let packet = packet.as_ref().unwrap();
                let key = match call["helper"].as_str().unwrap() {
                    "EncodeKey" => {
                        assert_eq!(row["actual"], call["output"]);
                        true
                    }
                    "EncodeValue" => {
                        assert_eq!(row["actual"], call["output"]);
                        false
                    }
                    "EncodeCheckpointEvent" => {
                        if row["actual"] == call["key"] {
                            true
                        } else {
                            assert_eq!(row["actual"], call["value"]);
                            false
                        }
                    }
                    _ => panic!("unknown native encoder call"),
                };
                let actual: Value =
                    serde_json::from_slice(if key { &packet.key } else { &packet.value }).unwrap();
                assert_eq!(expected, actual, "original {root} JSON assertion {site}");
                json_checked += 1;
            }
            _ => panic!("unmapped original assertion {helper}"),
        }
    }
    assert_eq!(
        (checked, encoded, json_checked, nil_checked),
        (assertions, calls, json_assertions, calls)
    );
    assert_eq!((present, next_row), (setup_rows.len(), setup_rows.len()));
}

#[test]
fn original_encode_insert() {
    verify_original_codec("TestEncodeInsert", 10, 4, 4);
}

#[test]
fn original_encode_update() {
    verify_original_codec("TestEncodeUpdate", 16, 6, 6);
}

#[test]
fn original_encode_delete() {
    verify_original_codec("TestEncodeDelete", 10, 4, 4);
}

#[test]
fn original_checkpoint_event() {
    verify_original_codec("TestCheckPointEvent", 3, 1, 2);
}
