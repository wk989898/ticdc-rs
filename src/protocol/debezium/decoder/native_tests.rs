use super::*;
use base64::{engine::general_purpose::STANDARD, Engine};
use serde_json::{json, Value};
use std::io::Read;

pub(super) fn cases() -> Vec<Value> {
    let mut raw = Vec::new();
    flate2::read::GzDecoder::new(
        include_bytes!("../../../../tests/fixtures/debezium-decoder-native-contracts-v4.json.gz")
            .as_slice(),
    )
    .read_to_end(&mut raw)
    .unwrap();
    serde_json::from_slice(&raw).unwrap()
}
fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}
pub(super) fn kind(kind: RowKind) -> u64 {
    match kind {
        RowKind::Insert => 1,
        RowKind::Update => 2,
        RowKind::Delete => 0,
    }
}
pub(super) fn scalar(column: &Column) -> Value {
    match &column.value {
        Scalar::Null => json!({"kind":"null"}),
        Scalar::Signed(n) => json!({"kind":"signed","value":n}),
        Scalar::Unsigned(n) => json!({"kind":"unsigned","value":n}),
        Scalar::Float32(n) => json!({"kind":"float32","bits":n.to_bits()}),
        Scalar::Float64(n) => json!({"kind":"float64","bits":n.to_bits()}),
        Scalar::Bytes(bytes) => json!({"kind":"bytes","hex":hex(bytes)}),
        Scalar::Decimal(n) => json!({"kind":"decimal","value":n}),
        Scalar::DateTime(t) => {
            json!({"kind":"date_time","fsp":column.time_fsp.unwrap(),"value":[t.year as u32,t.month as u32,t.day as u32,t.hour as u32,t.minute as u32,t.second as u32,t.micro]})
        }
        Scalar::DurationMicros(n) => {
            json!({"kind":"duration_micros","value":n,"fsp":column.time_fsp.unwrap(),"nanos":column.duration_nanos.unwrap()})
        }
        Scalar::Bit(n) => {
            json!({"kind":"bit","value":n,"native_literal_hex":hex(column.bit_literal.as_ref().unwrap())})
        }
        Scalar::Enum(n) => json!({"kind":"enum","value":n}),
        Scalar::Set(n) => json!({"kind":"set","value":n}),
        Scalar::Json(bytes) => json!({"kind":"json","hex":hex(bytes)}),
        Scalar::Vector(bytes) => json!({"kind":"vector","hex":hex(bytes)}),
    }
}
pub(super) fn columns(actual: &Option<Vec<Column>>, expected: &Value) -> usize {
    if expected.is_null() {
        assert!(actual.is_none());
        return 0;
    }
    let actual = actual.as_ref().unwrap();
    let expected = expected.as_array().unwrap();
    assert_eq!(actual.len(), expected.len());
    for (column, native) in actual.iter().zip(expected) {
        assert_eq!(column.name, native["name"]);
        assert_eq!(column.mysql_type, native["tp"]);
        assert_eq!(column.flags, native["flags"]);
        assert_eq!(scalar(column), native["value"], "column {}", column.name);
    }
    actual.len()
}
fn run(input: &Value, expected: &Value) -> Result<usize, (&'static str, String)> {
    macro_rules! call {
        ($stage:literal,$value:expr) => {
            $value.map_err(|error| ($stage, error.to_string()))?
        };
    }
    let mut decoder = call!(
        "new_decoder",
        Decoder::with_tables(
            Config {
                extension: input["extension"].as_bool().unwrap(),
                disable_schema: input["disable_schema"].as_bool().unwrap(),
                ..Default::default()
            },
            input["time_zone"]
                .as_str()
                .unwrap_or("UTC")
                .parse()
                .unwrap(),
            32 * 1024 * 1024,
            input["index"].as_u64().unwrap() as usize,
            SharedTables::default()
        )
    );
    let key = STANDARD.decode(input["key"].as_str().unwrap()).unwrap();
    let value = STANDARD.decode(input["value"].as_str().unwrap()).unwrap();
    call!("add_key_value", decoder.add_key_value(&key, &value));
    if input["double_add"] == true {
        call!("double_add", decoder.add_key_value(&key, &value));
    }
    let typ = call!("has_next", decoder.has_next()).unwrap();
    assert_eq!(
        match typ {
            MessageType::Row => 1,
            MessageType::Ddl => 2,
            MessageType::Resolved => 3,
        },
        expected["kind"]
    );
    let mut count = 0;
    match typ {
        MessageType::Row => {
            let message = call!("next_dml_message", decoder.next_dml_message());
            assert_eq!(
                json!({"table_id":message.table_id,"schema":message.schema,"table":message.table,"commit_ts":message.commit_ts,"row_type":kind(message.kind)}),
                expected["message"]
            );
            assert!(call!("has_next_after_message", decoder.has_next()).is_none());
            let actual = call!("materialize_dml", message.materialize());
            let event = &expected["event"];
            assert_eq!(actual.table_info(), &event["table_info"]);
            assert_eq!(actual.pre_insert_sql(), event["pre_insert_sql"]);
            assert_eq!(actual.pre_replace_sql(), event["pre_replace_sql"]);
            assert_eq!(actual.pre_update_sql(), event["pre_update_sql"]);
            assert_eq!(actual.start_ts, event["start_ts"]);
            assert_eq!(actual.commit_ts, event["commit_ts"]);
            assert_eq!(actual.table_id, event["table_id"]);
            assert_eq!(kind(actual.kind), event["rows"][0]["row_type"]);
            count += columns(&actual.columns, &event["rows"][0]["after"]);
            count += columns(&actual.before, &event["rows"][0]["before"]);
        }
        MessageType::Ddl => {
            let event = call!("next_ddl_event", decoder.next_ddl_event());
            let native = &expected["ddl"];
            assert_eq!(event.schema, native["schema"]);
            assert_eq!(event.table, native["table"]);
            assert_eq!(event.commit_ts, native["commit_ts"]);
            assert_eq!(event.query, native["query"]);
            assert_eq!(event.action, native["action"]);
            assert_eq!(
                event.extra_schema.as_deref().unwrap_or(""),
                native["extra_schema"]
            );
            assert_eq!(
                event.extra_table.as_deref().unwrap_or(""),
                native["extra_table"]
            );
            if let Some(blocked) = event.blocked {
                use crate::open::decoder::Influence;
                assert_eq!(
                    match blocked.influence {
                        Influence::Normal => 2,
                        Influence::Database => 1,
                        Influence::All => 0,
                    },
                    native["blocked"]["InfluenceType"]
                );
                if native["blocked"]["TableIDs"].is_null() {
                    assert!(blocked.table_ids.is_empty())
                } else {
                    assert_eq!(json!(blocked.table_ids), native["blocked"]["TableIDs"])
                }
            } else {
                assert!(native["blocked"].is_null())
            }
        }
        MessageType::Resolved => {
            assert_eq!(
                call!("next_resolved_event", decoder.next_resolved_event()),
                expected["resolved"]
            );
        }
    }
    assert!(call!("has_next_after_consume", decoder.has_next()).is_none());
    Ok(count)
}
#[test]
fn actual_go_types_metadata_lazy_results_and_rejection_stages() {
    let cases = cases();
    assert_eq!(cases.len(), 959);
    let (mut accepted, mut rejected, mut fields) = (0, 0, 0);
    let mut failures = Vec::new();
    for case in &cases {
        let checked = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let input = &case["input"];
            let expected = &case["expected"];
            match run(input, expected) {
                Ok(count) => {
                    assert_eq!(
                        expected["completed"], true,
                        "unexpected acceptance: {}",
                        input["id"]
                    );
                    accepted += 1;
                    fields += count;
                }
                Err((stage, error)) => {
                    assert_eq!(
                        expected["completed"], false,
                        "unexpected rejection at {stage}: {error}; {}",
                        input["id"]
                    );
                    assert_eq!(stage, expected["panic_stage"], "{}: {error}", input["id"]);
                    rejected += 1;
                }
            }
        }));
        if checked.is_err() {
            failures.push(case["input"]["id"].as_str().unwrap().to_owned());
        }
    }
    assert!(failures.is_empty(), "native mismatches: {:?}", failures);
    assert_eq!((accepted, rejected, fields), (730, 229, 1209));
    println!("DEBEZIUM_NATIVE_DECODER 959 cases;730 accepted;229 rejected at native stages;1209 fields;all metadata and scalars compared");
}
#[test]
fn command_streams_rows_and_watermarks_and_reports_line_errors() {
    let cases = cases();
    let row = cases
        .iter()
        .find(|c| c["input"]["id"] == "original:TestEncodeRoutedDMLEventUsesTargetNames")
        .unwrap();
    let watermark = cases
        .iter()
        .find(|c| c["input"]["provenance"]["kind"] == "watermark")
        .unwrap();
    let mut input = Vec::new();
    for case in [row, watermark] {
        serde_json::to_writer(&mut input, &case["input"]).unwrap();
        input.push(b'\n');
    }
    let mut output = Vec::new();
    command::decode(
        &mut std::io::Cursor::new(input),
        &mut output,
        Decoder::new(
            Config {
                extension: true,
                ..Default::default()
            },
            chrono_tz::UTC,
            65536,
        )
        .unwrap(),
        65536,
    )
    .unwrap();
    let lines: Vec<Value> = output
        .split(|b| *b == b'\n')
        .filter(|l| !l.is_empty())
        .map(|l| serde_json::from_slice(l).unwrap())
        .collect();
    assert_eq!(lines.len(), 2);
    assert_eq!(
        lines[0]["table_info"],
        row["expected"]["event"]["table_info"]
    );
    assert_eq!(
        lines[1],
        json!({"type":"resolved","ts":watermark["expected"]["resolved"]})
    );
    let mut output = Vec::new();
    let error = command::decode(
        &mut std::io::Cursor::new(b"{\"key\":\"!\",\"value\":\"\"}\n"),
        &mut output,
        Decoder::new(
            Config {
                extension: true,
                ..Default::default()
            },
            chrono_tz::UTC,
            65536,
        )
        .unwrap(),
        65536,
    )
    .unwrap_err();
    assert!(error.to_string().contains("line 1"));
    assert!(output.is_empty());
}
fn sequences() -> Vec<Value> {
    let mut raw = Vec::new();
    flate2::read::GzDecoder::new(
        include_bytes!("../../../../tests/fixtures/debezium-decoder-native-sequences.json.gz")
            .as_slice(),
    )
    .read_to_end(&mut raw)
    .unwrap();
    serde_json::from_slice(&raw).unwrap()
}
fn event(actual: &DmlEvent, native: &Value) {
    assert_eq!(actual.table_info(), &native["table_info"]);
    assert_eq!(actual.table_id, native["table_id"]);
    assert_eq!(actual.start_ts, native["start_ts"]);
    assert_eq!(actual.commit_ts, native["commit_ts"]);
    assert_eq!(actual.pre_insert_sql(), native["pre_insert_sql"]);
    assert_eq!(actual.pre_replace_sql(), native["pre_replace_sql"]);
    assert_eq!(actual.pre_update_sql(), native["pre_update_sql"]);
    columns(&actual.columns, &native["rows"][0]["after"]);
    columns(&actual.before, &native["rows"][0]["before"]);
}
#[test]
fn captured_messages_survive_lookahead_and_allocator_resets() {
    let cases = sequences();
    assert_eq!(cases.len(), 3);
    let first_case = &cases[0];
    assert_eq!(first_case["input"]["sequence"], "lookahead_reset");
    let input = &first_case["input"];
    let native = &first_case["expected"];
    let key = STANDARD.decode(input["key"].as_str().unwrap()).unwrap();
    let value = STANDARD.decode(input["value"].as_str().unwrap()).unwrap();
    let tables = SharedTables::default();
    let cfg = Config {
        extension: true,
        ..Default::default()
    };
    let mut decoder =
        Decoder::with_tables(cfg.clone(), chrono_tz::UTC, 65536, 0, tables.clone()).unwrap();
    decoder.add_key_value(&key, &value).unwrap();
    let first = decoder.next_dml_message().unwrap();
    let mut next: Value = serde_json::from_slice(&value).unwrap();
    next["payload"]["source"]["table"] = json!("later");
    next["payload"]["source"]["commit_ts"] = json!(999);
    decoder
        .add_key_value(&key, &serde_json::to_vec(&next).unwrap())
        .unwrap();
    let second = decoder.next_dml_message().unwrap();
    assert_eq!(
        json!([first.table_id, second.table_id]),
        native["message_ids"]
    );
    assert!(decoder.has_next().unwrap().is_none());
    event(&first.materialize().unwrap(), &native["first"]);
    event(&second.materialize().unwrap(), &native["second"]);
    let mut other = Decoder::with_tables(cfg.clone(), chrono_tz::UTC, 65536, 1, tables).unwrap();
    next["payload"]["source"]["table"] = json!("different_first");
    other
        .add_key_value(&key, &serde_json::to_vec(&next).unwrap())
        .unwrap();
    assert_eq!(
        other.next_dml_message().unwrap().table_id,
        native["new_namespace_first_message_id"]
    );
    event(&first.materialize().unwrap(), &native["first_after_reset"]);
    assert_eq!(first.table_id, native["captured_first_message_id"]);
    for case in &cases[1..] {
        let native = &case["expected"];
        let index = usize::from(case["input"]["sequence"] == "lane_one_ddl");
        let mut decoder = Decoder::with_tables(
            cfg.clone(),
            chrono_tz::UTC,
            65536,
            index,
            SharedTables::default(),
        )
        .unwrap();
        let mut ddl: Value = serde_json::from_slice(&value).unwrap();
        ddl["payload"].as_object_mut().unwrap().remove("op");
        ddl["payload"]["ddl"] = json!("ALTER TABLE t COMMENT='native'");
        decoder
            .add_key_value(&key, &serde_json::to_vec(&ddl).unwrap())
            .unwrap();
        assert_eq!(decoder.has_next().unwrap(), Some(MessageType::Ddl));
        let result = decoder.next_ddl_event();
        if native["ddl_panic"] == "" {
            let ddl = result.unwrap();
            assert_eq!(ddl.action, native["ddl"]["action"]);
            assert!(ddl.blocked.is_none());
        } else {
            assert!(result.is_err());
        }
        assert!(decoder.has_next().unwrap().is_none());
        next["payload"]["source"]["table"] = json!("later");
        next["payload"]["source"]["commit_ts"] = json!(999);
        decoder
            .add_key_value(&key, &serde_json::to_vec(&next).unwrap())
            .unwrap();
        let message = decoder.next_dml_message().unwrap();
        assert_eq!(message.table_id, native["next_message_id"]);
        event(&message.materialize().unwrap(), &native["next_event"]);
    }
    println!("DEBEZIUM_NATIVE_SEQUENCES 3 traces;10 fields;15 SQL templates;lookahead/reset/error-clear/lane-one");
}

#[test]
fn actual_go_bit_widths_and_raw_duration_storage() {
    let mut raw = Vec::new();
    flate2::read::GzDecoder::new(
        include_bytes!("../../../../tests/fixtures/debezium-decoder-bit-width-native.json.gz")
            .as_slice(),
    )
    .read_to_end(&mut raw)
    .unwrap();
    let cases: Vec<Value> = serde_json::from_slice(&raw).unwrap();
    assert_eq!(cases.len(), 3);
    for case in &cases {
        let expected = &case["expected"];
        match run(&case["input"], expected) {
            Ok(fields) => {
                assert_eq!(expected["completed"], true);
                assert_eq!(fields, 2)
            }
            Err((stage, _)) => {
                assert_eq!(expected["completed"], false);
                assert_eq!(stage, expected["panic_stage"]);
            }
        }
    }
    let mut raw = Vec::new();
    flate2::read::GzDecoder::new(
        include_bytes!("../../../../tests/fixtures/debezium-decoder-duration-native.json.gz")
            .as_slice(),
    )
    .read_to_end(&mut raw)
    .unwrap();
    let extra: Vec<Value> = serde_json::from_slice(&raw).unwrap();
    assert_eq!(extra.len(), 2);
    for case in &extra {
        assert_eq!(run(&case["input"], &case["expected"]).unwrap(), 2);
    }
    println!("DEBEZIUM_NATIVE_BIT_WIDTH 3 cases;false1 byte;7/9-byte strings rejected;native metadata and SQL compared");
    println!("DEBEZIUM_NATIVE_DURATION 2 wrapped inputs;raw nanoseconds and native FSP preserved");
}
