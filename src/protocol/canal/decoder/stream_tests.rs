use super::*;
use crate::open::decoder::Scalar;
use serde_json::json;
use std::collections::BTreeMap;

fn native_row_kind(kind: RowKind) -> u64 {
    match kind {
        RowKind::Delete => 0,
        RowKind::Insert => 1,
        RowKind::Update => 2,
    }
}

pub(super) fn scalar(value: &Scalar, width: i64) -> Value {
    let hex = |bytes: &[u8]| bytes.iter().map(|b| format!("{b:02x}")).collect::<String>();
    match value {
        Scalar::Null => json!({"kind":"null"}),
        Scalar::Signed(value) => json!({"kind":"signed","value":value}),
        Scalar::Unsigned(value) => json!({"kind":"unsigned","value":value}),
        Scalar::Float32(value) => json!({"kind":"float32","bits":value.to_bits()}),
        Scalar::Float64(value) => json!({"kind":"float64","bits":value.to_bits()}),
        Scalar::Bytes(value) => json!({"kind":"bytes","hex":hex(value)}),
        Scalar::Decimal(value) => json!({"kind":"decimal","value":value}),
        Scalar::DateTime(value) => json!({"kind":"date_time","value":[value.year as u32,
            value.month as u32,value.day as u32,value.hour as u32,value.minute as u32,
            value.second as u32,value.micro]}),
        Scalar::DurationMicros(value) => json!({"kind":"duration_micros","value":value}),
        Scalar::Enum(value) => json!({"kind":"enum","value":value}),
        Scalar::Set(value) => json!({"kind":"set","value":value}),
        Scalar::Bit(value) => json!({"kind":"bit","value":value,
            "native_literal_hex":hex(&value.to_be_bytes()[8-((width+7)>>3) as usize..])}),
        Scalar::Json(value) => json!({"kind":"json","hex":hex(value)}),
        Scalar::Vector(value) => json!({"kind":"vector","hex":hex(value)}),
    }
}

#[test]
fn complete_native_DML_and_watermark_traces_use_actual_decoder_and_lazy_messages() {
    let fixtures: Vec<Value> = serde_json::from_str(include_str!(
        "../../../../tests/fixtures/canal-DML-stream-native.json"
    ))
    .unwrap();
    let (mut materialized, mut fields, mut watermarks) = (0, 0, 0);
    for fixture in &fixtures {
        let tables = SharedTables::default();
        let mut decoders = BTreeMap::new();
        let mut messages = BTreeMap::new();
        let mut pointers = BTreeMap::new();
        let mut active = String::new();
        for step in fixture["steps"].as_array().unwrap() {
            let d = &step["data"];
            let label = format!("{} {}", fixture["root"], step["sequence"]);
            match step["kind"].as_str().unwrap() {
                "new_decoder" => {
                    let decoder = Decoder::with_tables(
                        d["config"]["EnableTiDBExtension"].as_bool().unwrap(),
                        Compression::None,
                        32 << 20,
                        Arc::clone(&tables),
                    )
                    .unwrap();
                    decoders.insert(d["object_id"].as_str().unwrap().to_owned(), decoder);
                }
                "decoder_input" => {
                    let bytes: Vec<u8> = serde_json::from_value(d["bytes"].clone()).unwrap();
                    decoders
                        .get_mut(d["decoder_id"].as_str().unwrap())
                        .unwrap()
                        .add_key_value(&[], &bytes)
                        .unwrap();
                }
                "has_next" => {
                    active = d["decoder_id"].as_str().unwrap().to_owned();
                    let kind = decoders.get_mut(&active).unwrap().has_next().unwrap();
                    assert_eq!(kind.is_some(), d["exists"].as_bool().unwrap(), "{label}");
                    if let Some(kind) = kind {
                        let native = match kind {
                            MessageType::Row => 1,
                            MessageType::Ddl => 2,
                            MessageType::Resolved => 3,
                        };
                        assert_eq!(Some(native), d["type"].as_u64(), "{label}");
                    }
                }
                "decoded_dml_message" => {
                    let message = decoders
                        .get(d["decoder_id"].as_str().unwrap())
                        .unwrap()
                        .next_dml_message()
                        .unwrap();
                    assert_eq!(message.table_id, d["table_id"].as_i64().unwrap(), "{label}");
                    assert_eq!(
                        message.commit_ts,
                        d["commit_ts"].as_u64().unwrap(),
                        "{label}"
                    );
                    assert_eq!(message.schema, d["schema"].as_str().unwrap(), "{label}");
                    assert_eq!(message.table, d["table"].as_str().unwrap(), "{label}");
                    assert_eq!(
                        Some(native_row_kind(message.kind)),
                        d["row_type"].as_u64(),
                        "{label}"
                    );
                    messages.insert(d["message_id"].as_str().unwrap().to_owned(), message);
                }
                "materialized_dml" => {
                    let event = messages
                        .get(d["message_id"].as_str().unwrap())
                        .unwrap()
                        .materialize()
                        .unwrap();
                    assert_eq!(event.table_info(), &d["table_info"], "{label}");
                    assert_eq!(event.table_id, d["table_id"].as_i64().unwrap(), "{label}");
                    assert_eq!(event.commit_ts, d["commit_ts"].as_u64().unwrap(), "{label}");
                    let pointer = Arc::as_ptr(&event.metadata) as usize;
                    if let Some(previous) = pointers.insert(
                        d["table_info_pointer"].as_str().unwrap().to_owned(),
                        pointer,
                    ) {
                        assert_eq!(pointer, previous, "native schema pointer identity: {label}");
                    }
                    let expected = &d["rows"][0];
                    assert_eq!(
                        Some(native_row_kind(event.kind)),
                        expected["row_type"].as_u64(),
                        "{label}"
                    );
                    for (side, actual) in [("after", &event.columns), ("before", &event.before)] {
                        if expected[side].is_null() {
                            assert!(actual.is_none(), "{label}");
                            continue;
                        }
                        let actual = actual.as_ref().unwrap();
                        let expected = expected[side].as_array().unwrap();
                        assert_eq!(actual.len(), expected.len(), "{label}");
                        for ((actual, expected), field) in
                            actual.iter().zip(expected).zip(&event.metadata.fields)
                        {
                            assert_eq!(actual.name, expected["name"].as_str().unwrap(), "{label}");
                            assert_eq!(Some(actual.mysql_type), expected["tp"].as_u64(), "{label}");
                            assert_eq!(Some(actual.flags), expected["flags"].as_u64(), "{label}");
                            assert_eq!(
                                scalar(&actual.value, field.length),
                                expected["value"],
                                "{label} {}",
                                actual.name
                            );
                            fields += 1;
                        }
                    }
                    materialized += 1;
                }
                "decoded_checkpoint" => {
                    assert_eq!(
                        decoders
                            .get(&active)
                            .unwrap()
                            .next_resolved_event()
                            .unwrap(),
                        d["commit_ts"].as_u64().unwrap(),
                        "{label}"
                    );
                    watermarks += 1;
                }
                other => panic!("unhandled native trace operation {other}"),
            }
        }
    }
    assert_eq!(
        (fixtures.len(), materialized, fields, watermarks),
        (16, 22, 324, 2)
    );
    println!("CANAL_NATIVE_DML_STREAM {} roots;{materialized} DML;{fields} fields;{watermarks} watermarks",fixtures.len());
}

fn row(ts: u64, value: i64) -> Vec<u8> {
    serde_json::to_vec(&json!({"database":"test","table":"t","type":"INSERT",
        "mysqlType":{"id":"int"},"pkNames":["id"],"data":[{"id":value.to_string()}],"_tidb":{"commitTs":ts}})).unwrap()
}

#[test]
fn queued_messages_keep_owned_envelopes_after_decoder_and_cache_advance() {
    let mut decoder = Decoder::new(true, Compression::None, 4096).unwrap();
    decoder.add_key_value(&[], &row(100, 1)).unwrap();
    assert_eq!(decoder.has_next().unwrap(), Some(MessageType::Row));
    let first = decoder.next_dml_message().unwrap();
    decoder.observe_ddl("test", "t", 200).unwrap();
    // Native HasNext gates on the external bytes.Buffer length. Keep each
    // captured record in its own Add, as in the native consumer trace.
    decoder.add_key_value(&[], &row(300, 2)).unwrap();
    assert_eq!(decoder.has_next().unwrap(), Some(MessageType::Row));
    let second = decoder.next_dml_message().unwrap();
    assert_eq!(decoder.has_next().unwrap(), None);
    let second = second.materialize().unwrap();
    drop(decoder);
    let first = first.materialize().unwrap();
    assert_eq!(first.commit_ts, 100);
    assert_eq!(second.commit_ts, 300);
    assert_eq!(first.columns.as_ref().unwrap()[0].value, Scalar::Signed(1));
    assert_eq!(second.columns.as_ref().unwrap()[0].value, Scalar::Signed(2));
    assert!(!Arc::ptr_eq(&first.metadata, &second.metadata));
}

#[test]
fn compression_limits_and_fragmented_input_preserve_unconsumed_records() {
    let input = row(123, 7);
    for compression in [Compression::None, Compression::Snappy, Compression::Lz4] {
        let mut decoder = Decoder::new(true, compression, 4096).unwrap();
        let cut = input.len() / 2;
        let encoded = compression.encode(input[..cut].to_vec()).unwrap();
        decoder.add_key_value(&[], &encoded).unwrap();
        assert!(decoder.has_next().is_err());
        let encoded = compression.encode(input[cut..].to_vec()).unwrap();
        decoder.add_key_value(&[], &encoded).unwrap();
        // A scanner error remains sticky after a later Add, matching the
        // pinned native partial-object-poisons-reader cases.
        assert!(decoder.has_next().is_err());
        let mut decoder = Decoder::new(true, compression, 4096).unwrap();
        for bytes in [&input[..cut], &input[cut..]] {
            decoder
                .add_key_value(&[], &compression.encode(bytes.to_vec()).unwrap())
                .unwrap();
        }
        assert_eq!(decoder.has_next().unwrap(), Some(MessageType::Row));
        assert_eq!(
            decoder
                .next_dml_message()
                .unwrap()
                .materialize()
                .unwrap()
                .commit_ts,
            123
        );
        assert_eq!(decoder.has_next().unwrap(), None);
        let mut small = Decoder::new(true, compression, 16).unwrap();
        assert!(small
            .add_key_value(&[], &compression.encode(input.clone()).unwrap())
            .is_err());
    }
}
