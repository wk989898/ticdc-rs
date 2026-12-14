//! Replays original Go calls against the production Open codec and consumer.
use super::*;
use base64::{engine::general_purpose::STANDARD, Engine};
use decoder::{Decoder, Event, MessageType, RowChange, RowKind, Scalar, SharedTables};
use std::collections::BTreeMap;

fn records(root: &str) -> Vec<Value> {
    include_str!("../../../tests/fixtures/original-open-contract-go.jsonl")
        .lines()
        .map(|l| serde_json::from_str::<Value>(l).unwrap())
        .filter(|r| r["root"] == root)
        .collect()
}
fn bytes(value: &Value) -> Vec<u8> {
    STANDARD.decode(value.as_str().unwrap()).unwrap()
}
fn config(raw: &Value) -> Config {
    Config {
        output_old_value: raw["OpenOutputOldValue"].as_bool().unwrap(),
        only_output_updated_columns: raw["OnlyOutputUpdatedColumns"].as_bool().unwrap(),
        delete_only_handle_key_columns: raw["DeleteOnlyHandleKeyColumns"].as_bool().unwrap(),
    }
}
fn compression(raw: &Value) -> Compression {
    serde_json::from_value(raw["LargeMessageHandle"]["large-message-handle-compression"].clone())
        .unwrap()
}
fn large(raw: &Value) -> Option<Spec> {
    let method = compression(raw);
    let option = raw["LargeMessageHandle"]["large-message-handle-option"]
        .as_str()
        .unwrap();
    assert!(matches!(option, "none" | "handle-key-only"));
    (method != Compression::None || option == "handle-key-only").then_some(Spec {
        compression: method,
        handle_key_only: option == "handle-key-only",
        claim_check: None,
    })
}
fn values(table: &Table, row: &Value) -> Option<Vec<Value>> {
    if row.is_null() {
        return None;
    }
    let mut key = table.prefix.clone();
    key.extend_from_slice(&(row["handle"].as_i64().unwrap() as u64 ^ (1 << 63)).to_be_bytes());
    Some(table.wire_values(&key, &bytes(&row["row_v2"])).unwrap())
}
fn input(raw: &Value, flags: Option<&Value>) -> Result<Frame> {
    let mut table = Table::from_value_mode(
        &raw["table_info"],
        raw["source_schema"].as_str().unwrap(),
        raw["source_table"].as_str().unwrap(),
        true,
    )?;
    table.set_target(crate::table_route::Name::new(
        raw["target_schema"].as_str().unwrap(),
        raw["target_table"].as_str().unwrap(),
    ))?;
    let selected = raw["selected"]
        .as_object()
        .unwrap()
        .iter()
        .filter(|(_, v)| v.as_bool() == Some(true))
        .map(|(n, _)| n.clone())
        .collect::<Vec<_>>();
    let selector = crate::filter::ColumnFilter::compile(&selected)?;
    let after = values(&table, &raw["after"]);
    let before = values(&table, &raw["before"]);
    let flags = flags.map(|f| {
        f.as_object()
            .unwrap()
            .iter()
            .map(|(n, v)| (n.clone(), v.as_u64().unwrap()))
            .collect::<BTreeMap<_, _>>()
    });
    Frame::row_with_column_flags(
        &table,
        raw["commit_ts"].as_u64().unwrap(),
        raw["is_partition"]
            .as_bool()
            .unwrap()
            .then(|| raw["physical_table_id"].as_i64().unwrap()),
        after.as_deref(),
        before.as_deref(),
        Some(&selector),
        flags.as_ref(),
    )
}
fn check_error(result: Result<Frame>, expected: &Value) -> Option<Frame> {
    if expected.is_null() {
        return Some(result.unwrap());
    }
    let error = result.err().expect("original Go call rejected this input");
    assert_eq!(
        error.is::<TooLarge>(),
        expected["message_too_large"].as_bool().unwrap()
    );
    assert_eq!(
        error.is::<InvalidData>(),
        expected["invalid_data"].as_bool().unwrap()
    );
    None
}
fn packet_rows(packet: &Packet) -> usize {
    let mut decoder = Decoder::new(Compression::None, 16 * 1024 * 1024).unwrap();
    decoder.add_key_value(&packet.key, &packet.value).unwrap();
    let mut count = 0;
    while decoder.has_next().unwrap().is_some() {
        assert!(matches!(decoder.next_event().unwrap(), Event::Row(_)));
        count += 1
    }
    count
}
fn packet(actual: &Packet, expected: &Value) {
    assert_eq!(
        actual.key,
        bytes(&expected["key"]),
        "exact original Go key bytes"
    );
    assert_eq!(
        actual.value,
        bytes(&expected["value"]),
        "exact original Go value bytes"
    );
    assert_eq!(
        actual.key.len() + actual.value.len() + RECORD_OVERHEAD,
        expected["length"].as_u64().unwrap() as usize
    );
}
fn cells(row: &Value) -> BTreeMap<u64, Option<Vec<u8>>> {
    let raw = bytes(&row["row_v2"]);
    assert_eq!(&raw[..2], &[128, 0]);
    let n = u16::from_le_bytes(raw[2..4].try_into().unwrap()) as usize;
    let null = u16::from_le_bytes(raw[4..6].try_into().unwrap()) as usize;
    let ids = &raw[6..6 + n + null];
    let start = 6 + n + null + 2 * n;
    let mut out = BTreeMap::new();
    let mut last = 0;
    for (i, id) in ids.iter().enumerate() {
        let cell = if i < n {
            let end = u16::from_le_bytes(
                raw[6 + n + null + 2 * i..8 + n + null + 2 * i]
                    .try_into()
                    .unwrap(),
            ) as usize;
            let v = raw[start + last..start + end].to_vec();
            last = end;
            Some(v)
        } else {
            None
        };
        assert!(out.insert(u64::from(*id), cell).is_none());
    }
    assert_eq!(start + last, raw.len());
    out
}
fn columns(actual: &[decoder::Column], expected: &Value) -> usize {
    let source = expected["columns"].as_array().unwrap();
    assert_eq!(actual.len(), source.len());
    let cells = cells(expected);
    for original in source {
        let column = actual
            .iter()
            .find(|c| c.name == original["name"].as_str().unwrap())
            .unwrap();
        assert_eq!(column.mysql_type, original["type"].as_u64().unwrap());
        let cell = cells[&original["id"].as_u64().unwrap()].as_deref();
        match &column.value {
            Scalar::Null => assert!(original["value"].is_null() && cell.is_none()),
            Scalar::Signed(v) => assert_eq!(Some(*v), original["value"].as_i64()),
            Scalar::Unsigned(v) => assert_eq!(Some(*v), original["value"].as_u64()),
            Scalar::Bytes(v) | Scalar::Json(v) => assert_eq!(Some(v.as_slice()), cell),
            Scalar::Decimal(v) => assert_eq!(v, original["source_text"].as_str().unwrap()),
            other => panic!("unexpected original remaining-root scalar {other:?}"),
        }
    }
    source.len()
}
fn kind(value: &Value) -> RowKind {
    match value.as_u64().unwrap() {
        0 => RowKind::Delete,
        1 => RowKind::Insert,
        2 => RowKind::Update,
        _ => panic!("row kind"),
    }
}
fn change(actual: &RowChange, before: &Value, after: &Value) -> usize {
    let mut fields = 0;
    if after.is_null() {
        assert_eq!(actual.kind, RowKind::Delete);
        assert!(actual.before.is_none());
        fields += columns(&actual.columns, before)
    } else {
        fields += columns(&actual.columns, after);
        if before.is_null() {
            assert_eq!(actual.kind, RowKind::Insert);
            assert!(actual.before.is_none())
        } else {
            assert_eq!(actual.kind, RowKind::Update);
            fields += columns(actual.before.as_ref().unwrap(), before)
        }
    }
    fields
}
fn row(actual: &RowChange, expected: &Value) -> usize {
    assert_eq!(actual.table_id, expected["table_id"].as_i64().unwrap());
    assert_eq!(actual.commit_ts, expected["commit_ts"].as_u64().unwrap());
    assert_eq!(actual.schema, expected["schema"].as_str().unwrap());
    assert_eq!(actual.table, expected["table"].as_str().unwrap());
    let rows = expected["rows"].as_array().unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(actual.kind, kind(&rows[0]["row_type"]));
    let indices = expected["table_info"]["index_info"]
        .as_array()
        .map(Vec::as_slice)
        .unwrap_or_default();
    assert_eq!(actual.indices.len(), indices.len());
    for (index, go) in actual.indices.iter().zip(indices) {
        assert_eq!(index.id, go["id"].as_i64().unwrap());
        assert_eq!(index.name, go["idx_name"]["O"].as_str().unwrap());
        assert_eq!(index.primary, go["is_primary"].as_bool().unwrap());
        assert_eq!(index.unique, go["is_unique"].as_bool().unwrap());
        let cols = go["idx_cols"].as_array().unwrap();
        assert_eq!(index.columns.len(), cols.len());
        for (a, b) in index.columns.iter().zip(cols) {
            assert_eq!(a.name, b["name"]["O"].as_str().unwrap());
            assert_eq!(a.offset, b["offset"].as_u64().unwrap() as usize)
        }
    }
    change(actual, &rows[0]["before"], &rows[0]["after"])
}
fn ddl(actual: Event, expected: &Value) {
    let Event::Ddl {
        commit_ts,
        schema,
        table,
        query,
        action,
        blocked,
        extra_schema,
        extra_table,
    } = actual
    else {
        panic!("DDL")
    };
    assert_eq!(commit_ts, expected["commit_ts"].as_u64().unwrap());
    assert_eq!(schema, expected["schema"].as_str().unwrap());
    assert_eq!(table, expected["table"].as_str().unwrap());
    assert_eq!(query, expected["query"].as_str().unwrap());
    assert_eq!(action, expected["type"].as_u64().unwrap());
    assert_eq!(
        extra_schema.as_deref().unwrap_or_default(),
        expected["extra_schema"].as_str().unwrap()
    );
    assert_eq!(
        extra_table.as_deref().unwrap_or_default(),
        expected["extra_table"].as_str().unwrap()
    );
    if expected["blocked"].is_null() {
        assert!(blocked.is_none())
    } else {
        let blocked = blocked.unwrap();
        let go = &expected["blocked"];
        let influence = match go["InfluenceType"].as_u64().unwrap() {
            0 => decoder::Influence::All,
            1 => decoder::Influence::Database,
            2 => decoder::Influence::Normal,
            _ => panic!("barrier"),
        };
        assert_eq!(blocked.influence, influence);
        let mut actual = blocked.table_ids;
        actual.sort_unstable();
        let mut expected = go["TableIDs"]
            .as_array()
            .map(|v| v.iter().map(|v| v.as_i64().unwrap()).collect::<Vec<_>>())
            .unwrap_or_default();
        expected.sort_unstable();
        assert_eq!(actual, expected);
    }
}
fn message_row(raw: &[u8]) -> RowChange {
    let frame = Frame {
        key: serde_json::to_vec(&json!({"ts":1,"scm":"test","tbl":"message","t":1})).unwrap(),
        value: raw.to_vec(),
        ..Default::default()
    };
    let packet = control(frame, Compression::None).unwrap();
    let mut decoder = Decoder::new(Compression::None, 1024 * 1024).unwrap();
    decoder.add_key_value(&packet.key, &packet.value).unwrap();
    assert_eq!(decoder.has_next().unwrap(), Some(MessageType::Row));
    let Event::Row(row) = decoder.next_event().unwrap() else {
        panic!("row")
    };
    row
}

fn check(root: &str) {
    let records = records(root);
    assert!(!records.is_empty());
    let shared = SharedTables::default();
    let mut decoders = BTreeMap::new();
    let mut encoder = None;
    let mut pending = Vec::new();
    let mut last = None;
    let mut low_key = Vec::new();
    let mut low_value = Vec::new();
    let mut go_key = Vec::new();
    let mut go_value = Vec::new();
    let mut fields = 0;
    let mut builds = 0;
    let mut ddl_count = 0;
    let mut assertions = 0;
    let mut producer_packets = 0;
    for (offset, record) in records.iter().enumerate() {
        assert_eq!(record["sequence"].as_u64().unwrap(), offset as u64 + 1);
        let data = &record["data"];
        match record["kind"].as_str().unwrap() {
            "new_encoder" => {
                assert!(data["error"].is_null());
                let cfg = data["config"].clone();
                crate::codec_config::validate_sizes(
                    cfg["MaxMessageBytes"].as_u64().unwrap() as usize,
                    cfg["MaxBatchSize"].as_u64().unwrap() as usize,
                )
                .unwrap();
                if let Some(large) = large(&cfg) {
                    large.validate_open().unwrap()
                }
                encoder = Some(cfg);
            }
            "append" => {
                let cfg = encoder.as_ref().unwrap();
                let maximum = cfg["MaxMessageBytes"].as_u64().unwrap() as usize;
                let result = input(&data["input"], None)
                    .and_then(|f| f.configured(&config(cfg)))
                    .and_then(|f| f.prepare(large(cfg).as_ref(), maximum))
                    .and_then(|f| f.finish(maximum));
                if let Some(frame) = check_error(result, &data["error"]) {
                    pending.push(frame)
                }
            }
            "build" => {
                let cfg = encoder.as_ref().unwrap();
                let expected = data["messages"].as_array().unwrap();
                let actual = packets(
                    std::mem::take(&mut pending),
                    cfg["MaxMessageBytes"].as_u64().unwrap() as usize,
                    cfg["MaxBatchSize"].as_u64().unwrap() as usize,
                )
                .unwrap();
                assert_eq!(actual.len(), expected.len());
                for (a, b) in actual.iter().zip(expected) {
                    packet(a, b);
                    assert_eq!(packet_rows(a), b["rows"].as_u64().unwrap() as usize)
                }
                producer_packets += actual.len();
                builds += 1;
            }
            "encode_ddl" | "encode_resolved" => {
                assert!(data["error"].is_null());
                let cfg = encoder.as_ref().unwrap();
                let source = &data["input"];
                let frame = if record["kind"] == "encode_ddl" {
                    Frame::ddl(
                        source["target_schema"].as_str().unwrap(),
                        source["target_table"].as_str().unwrap(),
                        source["commit_ts"].as_u64().unwrap(),
                        source["type"].as_u64().unwrap(),
                        source["query"].as_str().unwrap(),
                    )
                    .unwrap()
                } else {
                    Frame::resolved(data["ts"].as_u64().unwrap()).unwrap()
                };
                packet(&control(frame, compression(cfg)).unwrap(), &data["message"]);
            }
            "new_decoder" => {
                let lane = data["lane"].as_u64().unwrap() as usize;
                decoders.insert(
                    lane,
                    Decoder::with_tables(
                        compression(&data["config"]),
                        16 * 1024 * 1024,
                        lane,
                        shared.clone(),
                    )
                    .unwrap(),
                );
            }
            "decode_packet" => decoders
                .get_mut(&(data["lane"].as_u64().unwrap() as usize))
                .unwrap()
                .add_key_value(&bytes(&data["key"]), &bytes(&data["value"]))
                .unwrap(),
            "has_next" => {
                let actual = decoders
                    .get_mut(&(data["lane"].as_u64().unwrap() as usize))
                    .unwrap()
                    .has_next()
                    .unwrap();
                let expected = if !data["exists"].as_bool().unwrap() {
                    None
                } else {
                    Some(match data["type"].as_u64().unwrap() {
                        1 => MessageType::Row,
                        2 => MessageType::Ddl,
                        3 => MessageType::Resolved,
                        _ => panic!("message type"),
                    })
                };
                assert_eq!(actual, expected);
            }
            "decoded_dml_message" => {
                let event = decoders
                    .get_mut(&(data["lane"].as_u64().unwrap() as usize))
                    .unwrap()
                    .next_event()
                    .unwrap();
                let Event::Row(row) = &event else {
                    panic!("row")
                };
                assert_eq!(row.table_id, data["table_id"].as_i64().unwrap());
                assert_eq!(row.commit_ts, data["commit_ts"].as_u64().unwrap());
                assert_eq!(row.schema, data["schema"].as_str().unwrap());
                assert_eq!(row.table, data["table"].as_str().unwrap());
                assert_eq!(row.kind, kind(&data["row_type"]));
                last = Some(event);
            }
            "materialized_dml" => {
                let Some(Event::Row(actual)) = &last else {
                    panic!("row")
                };
                fields += row(actual, data)
            }
            "decoded_ddl" => {
                ddl(
                    decoders
                        .get_mut(&(data["lane"].as_u64().unwrap() as usize))
                        .unwrap()
                        .next_event()
                        .unwrap(),
                    &data["event"],
                );
                ddl_count += 1
            }
            "decoded_resolved" => {
                let event = decoders
                    .get_mut(&(data["lane"].as_u64().unwrap() as usize))
                    .unwrap()
                    .next_event()
                    .unwrap();
                let Event::Resolved { ts } = event else {
                    panic!("resolved")
                };
                assert_eq!(ts, data["ts"].as_u64().unwrap())
            }
            "compare_row" => {
                let Some(Event::Row(actual)) = &last else {
                    panic!("row")
                };
                fields += change(actual, &data["source_before"], &data["source_after"])
            }
            "encode_row" => {
                assert_eq!(data["claim_location"], "");
                let cfg = &data["config"];
                let result = input(&data["input"], Some(&data["explicit_column_flags"]))
                    .and_then(|f| f.configured(&config(cfg)))
                    .and_then(|f| {
                        if data["handle_only"] == true {
                            f.handle_only(None)
                        } else {
                            Ok(f)
                        }
                    })
                    .and_then(|mut f| {
                        f.value = compression(cfg).encode(f.value)?;
                        Ok(f)
                    });
                if let Some(frame) = check_error(result, &data["error"]) {
                    assert_eq!(frame.key, bytes(&data["key"]));
                    assert_eq!(frame.value, bytes(&data["value"]));
                    assert_eq!(frame.length(), data["length"].as_u64().unwrap() as usize);
                    go_key = bytes(&data["key"]);
                    go_value = bytes(&data["value"]);
                    low_key = frame.key;
                    low_value = frame.value;
                } else {
                    go_key.clear();
                    go_value.clear();
                    low_key.clear();
                    low_value.clear()
                }
            }
            "message_row_encode" | "message_row_decode" => {
                let raw = bytes(&data["bytes"]);
                let model: RowValue = serde_json::from_slice(&raw).unwrap();
                let encoded = serde_json::to_vec(&model).unwrap();
                assert_eq!(encoded, raw);
                let expected = if record["kind"] == "message_row_encode" {
                    &data["input"]
                } else {
                    &data["output"]
                };
                assert_eq!(serde_json::to_value(model).unwrap(), *expected);
                let decoded = message_row(&encoded);
                assert_eq!(decoded.columns.len(), 1);
                if root == "TestVarBinaryCol" {
                    assert_eq!(
                        decoded.columns[0].value,
                        Scalar::Bytes(b"\x89PNG\r\n\x1a\n".to_vec())
                    )
                }
            }
            "format_column" => {
                let encoded = serde_json::to_vec(&json!({"u":{"test":data["input"]}})).unwrap();
                let actual = message_row(&encoded);
                assert_eq!(
                    actual.columns[0].value,
                    Scalar::Bytes(bytes(&data["output_value"]["value"]))
                );
            }
            "callback" => {
                // Callback completion is checked by the real stream/ack tests.
                assert!(matches!(
                    root,
                    "TestEncoderOneMessage" | "TestEncoderMultipleMessage"
                ));
            }
            "assertion" => {
                assertions += 1;
                if matches!(data["helper"].as_str(), Some("Contains" | "NotContains"))
                    && record["site"]
                        .as_str()
                        .unwrap()
                        .starts_with("codec_test.go:")
                {
                    let args = data["arguments"].as_array().unwrap();
                    let original = args[0]["value"].as_str().unwrap().as_bytes();
                    let actual = if original == go_key.as_slice() {
                        &low_key
                    } else {
                        assert_eq!(original, go_value.as_slice());
                        &low_value
                    };
                    let text = std::str::from_utf8(actual).unwrap();
                    assert_eq!(
                        text.contains(args[1]["value"].as_str().unwrap()),
                        data["helper"] == "Contains"
                    );
                }
            }
            other => panic!("unhandled original Go call {other}"),
        }
    }
    assert!(pending.is_empty());
    assert!(assertions > 0);
    println!(
        "OPEN_CONTRACT_CASE {}",
        json!({"root":root,"records":records.len(),"original_dynamic_assertions":assertions,"producer_builds":builds,"producer_packets":producer_packets,"decoded_ddls":ddl_count,"native_field_comparisons":fields,"original_observation_order_checked":true,"callback_completion_requires_stream_ack_tests":matches!(root,"TestEncoderOneMessage"|"TestEncoderMultipleMessage")})
    );
}

macro_rules! original {
    ($name:ident,$root:literal) => {
        #[test]
        fn $name() {
            check($root)
        }
    };
}
original!(original_create_table_ddl, "TestCreateTableDDL");
original!(original_ddl_sequence, "TestDDLSequence");
original!(original_dml_event, "TestDMLEvent");
original!(
    original_dml_event_with_column_selector,
    "TestDMLEventWithColumnSelector"
);
original!(original_e2_e_partition_table, "TestE2EPartitionTable");
original!(original_encode_checkpoint, "TestEncodeCheckpoint");
original!(
    original_encode_routed_ddl_event_uses_target_names,
    "TestEncodeRoutedDDLEventUsesTargetNames"
);
original!(
    original_encode_routed_dml_event_uses_target_names,
    "TestEncodeRoutedDMLEventUsesTargetNames"
);
original!(
    original_encoder_multiple_message,
    "TestEncoderMultipleMessage"
);
original!(original_encoder_one_message, "TestEncoderOneMessage");
original!(original_format_col, "TestFormatCol");
original!(original_generate_column, "TestGenerateColumn");
original!(original_handle_only_event, "TestHandleOnlyEvent");
original!(
    original_large_message_with_handle_enable_handle_key_only,
    "TestLargeMessageWithHandleEnableHandleKeyOnly"
);
original!(
    original_large_message_without_handle,
    "TestLargeMessageWithoutHandle"
);
original!(original_message_too_large, "TestMessageTooLarge");
original!(original_non_binary_string_col, "TestNonBinaryStringCol");
original!(
    original_only_output_updated_column,
    "TestOnlyOutputUpdatedColumn"
);
original!(
    original_only_output_updated_event,
    "TestOnlyOutputUpdatedEvent"
);
original!(original_pk_with_uk, "TestPKWithUK");
original!(original_rename_table, "TestRenameTable");
original!(
    original_row_changed2_msg_only_handle_key_columns,
    "TestRowChanged2MsgOnlyHandleKeyColumns"
);
original!(
    original_unique_key_without_pkdml_event,
    "TestUniqueKeyWithoutPKDMLEvent"
);
original!(original_var_binary_col, "TestVarBinaryCol");
