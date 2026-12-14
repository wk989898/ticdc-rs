use super::*;
use base64::{engine::general_purpose::STANDARD, Engine};
use std::collections::BTreeMap;

fn fixture() -> Value {
    serde_json::from_str(include_str!(
        "../../../../tests/fixtures/avro-original-native.json"
    ))
    .unwrap()
}
fn bytes(value: &Value) -> Option<Vec<u8>> {
    value.as_str().map(|s| STANDARD.decode(s).unwrap())
}
fn config(native: &Value) -> Config {
    Config {
        decimal: native["AvroDecimalHandlingMode"].as_str().unwrap().into(),
        unsigned: native["AvroBigintUnsignedHandlingMode"]
            .as_str()
            .unwrap()
            .into(),
        extension: native["EnableTiDBExtension"].as_bool().unwrap(),
        watermark: native["AvroEnableWatermark"].as_bool().unwrap(),
        checksum: native["EnableRowChecksum"].as_bool().unwrap(),
        ..Default::default()
    }
}
fn cell(row: &Value, id: u64) -> Vec<u8> {
    let raw = bytes(&row["row_v2"]).unwrap();
    assert_eq!(raw[0], 128);
    let count = u16::from_le_bytes(raw[2..4].try_into().unwrap()) as usize;
    let nulls = u16::from_le_bytes(raw[4..6].try_into().unwrap()) as usize;
    let (width, offset) = if raw[1] & 1 != 0 { (4, 4) } else { (1, 2) };
    let number = |bytes: &[u8]| {
        bytes
            .iter()
            .enumerate()
            .fold(0u64, |n, (i, b)| n | (u64::from(*b) << (8 * i)))
    };
    let ends = 6 + (count + nulls) * width;
    let start = ends + count * offset;
    let mut begin = 0;
    for i in 0..count {
        let end = number(&raw[ends + i * offset..ends + (i + 1) * offset]) as usize;
        if number(&raw[6 + i * width..6 + (i + 1) * width]) == id {
            return raw[start + begin..start + end].to_vec();
        }
        begin = end;
    }
    panic!("missing native cell {id}")
}
fn columns(actual: &[Column], row: &Value) {
    let expected = row["columns"].as_array().unwrap();
    assert_eq!(actual.len(), expected.len());
    for (actual, expected) in actual.iter().zip(expected) {
        assert_eq!(actual.name, expected["name"].as_str().unwrap());
        assert_eq!(actual.mysql_type, expected["type"].as_u64().unwrap());
        assert_eq!(actual.flags, expected["flags"].as_u64().unwrap());
        match &actual.value {
            Scalar::Null => assert_eq!(expected["go_type"], "<nil>"),
            Scalar::Signed(n) => assert_eq!(Some(*n), expected["value"].as_i64()),
            Scalar::Unsigned(n) => assert_eq!(Some(*n), expected["value"].as_u64()),
            Scalar::Float32(n) => assert_eq!(
                u64::from(n.to_bits()),
                expected["float_bits"].as_u64().unwrap()
            ),
            Scalar::Float64(n) => assert_eq!(n.to_bits(), expected["float_bits"].as_u64().unwrap()),
            Scalar::Bytes(bytes) => assert_eq!(
                bytes.iter().map(|b| format!("{b:02x}")).collect::<String>(),
                expected["bytes_hex"].as_str().unwrap()
            ),
            Scalar::Decimal(value) => assert_eq!(value, expected["source_text"].as_str().unwrap()),
            Scalar::Enum(n) | Scalar::Set(n) => {
                assert_eq!(Some(*n), expected["value"]["Value"].as_u64())
            }
            Scalar::Bit(n) => assert_eq!(
                *n,
                bytes(&expected["value"])
                    .unwrap()
                    .iter()
                    .fold(0u64, |n, b| n << 8 | u64::from(*b))
            ),
            Scalar::Json(bytes) | Scalar::Vector(bytes) => {
                assert_eq!(bytes, &cell(row, expected["id"].as_u64().unwrap()))
            }
            Scalar::DurationMicros(n) => {
                assert_eq!(*n * 1000, expected["value"]["Duration"].as_i64().unwrap())
            }
            Scalar::DateTime(value) => {
                let expected = crate::storage::csv::decoder::value::parse_datetime(
                    expected["source_text"].as_str().unwrap(),
                    actual.mysql_type as u8,
                    6,
                )
                .unwrap();
                assert_eq!(
                    [
                        u32::from(value.year),
                        u32::from(value.month),
                        u32::from(value.day),
                        u32::from(value.hour),
                        u32::from(value.minute),
                        u32::from(value.second),
                        value.micro
                    ],
                    expected
                );
            }
        }
    }
}
fn event(actual: &DmlEvent, expected: &Value) {
    assert_eq!(actual.table_id, expected["table_id"].as_i64().unwrap());
    assert_eq!(actual.commit_ts, expected["commit_ts"].as_u64().unwrap());
    assert_eq!(actual.start_ts, expected["start_ts"].as_u64().unwrap());
    assert_eq!(
        actual.schema,
        expected["table_info"]["schema"].as_str().unwrap()
    );
    assert_eq!(
        actual.table,
        expected["table_info"]["table"].as_str().unwrap()
    );
    assert_eq!(actual.table_info(), &expected["table_info"]["table_info"]);
    for (i, key) in ["pre_insert", "pre_replace", "pre_update"]
        .iter()
        .enumerate()
    {
        assert_eq!(
            actual.pre_sqls()[i],
            expected["table_info"][*key].as_str().unwrap()
        );
    }
    let native = &expected["rows"][0];
    if actual.kind == RowKind::Delete {
        assert!(actual.columns.is_none());
        columns(actual.before.as_ref().unwrap(), native);
    } else {
        assert!(actual.before.is_none());
        columns(actual.columns.as_ref().unwrap(), native);
    }
    assert_eq!(
        actual.kind == RowKind::Delete,
        bytes(&expected["row_types"]).unwrap()[0] == 0
    );
}

#[tokio::test]
async fn original_decoder_streams_registry_lookup_metadata_and_all_native_rows() {
    let f = fixture();
    let mut counts = [0usize; 4];
    for root in f["roots"].as_array().unwrap() {
        let peer = super::super::original_registry_tests::Peer::new().await;
        let mut active = BTreeMap::<String, Decoder>::new();
        let mut messages = BTreeMap::<String, DmlMessage>::new();
        for record in f["records"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|r| &r["root"] == root)
        {
            let data = &record["data"];
            let identity = data["decoder"]["identity"].as_str().unwrap_or_default();
            match record["kind"].as_str().unwrap() {
                "append_row" => {
                    if data["error"].is_null() {
                        peer.schemas(&data["schema_cache"]);
                    }
                }
                "encode_key" | "encode_value" => {
                    if data["error"].is_null() {
                        peer.schemas(&data["cache"]);
                    }
                }
                "new_decoder" => {
                    let registry = Arc::new(Registry::open(&peer.url).await.unwrap());
                    let decoder = Decoder::new(
                        config(&data["config"]),
                        data["decoder"]["idx"].as_u64().unwrap() as usize,
                        Some(registry),
                        data["decoder"]["topic"].as_str().unwrap().into(),
                        64 << 20,
                    )
                    .unwrap();
                    active.insert(identity.into(), decoder);
                    counts[0] += 1;
                }
                "add" => {
                    active
                        .get_mut(identity)
                        .unwrap()
                        .add_key_value(
                            bytes(&data["key"]).as_deref(),
                            bytes(&data["value"]).as_deref(),
                        )
                        .unwrap();
                }
                "has_next" => {
                    let actual = active[identity].has_next().unwrap();
                    let expected = match data["kind"].as_u64().unwrap() {
                        0 => None,
                        1 => Some(MessageType::Row),
                        2 => Some(MessageType::Ddl),
                        3 => Some(MessageType::Resolved),
                        _ => panic!(),
                    };
                    assert_eq!(actual, expected);
                }
                "dml" => {
                    let msg = active.get_mut(identity).unwrap().next_dml().await.unwrap();
                    let expected = &data["message"];
                    assert_eq!(msg.table_id, expected["table_id"].as_i64().unwrap());
                    assert_eq!(msg.schema, expected["schema"].as_str().unwrap());
                    assert_eq!(msg.table, expected["table"].as_str().unwrap());
                    assert_eq!(msg.commit_ts, expected["commit_ts"].as_u64().unwrap());
                    assert_eq!(msg.kind == RowKind::Delete, expected["row_type"] == 0);
                    messages.insert(expected["identity"].as_str().unwrap().into(), msg);
                }
                "materialize" => {
                    let msg = &messages[data["message"]["identity"].as_str().unwrap()];
                    event(&msg.materialize().unwrap().unwrap(), &data["event"]);
                    counts[1] += 1;
                }
                "ddl" => {
                    let actual = active.get_mut(identity).unwrap().next_ddl().unwrap();
                    let expected = &data["event"];
                    assert_eq!(actual.schema, expected["schema"].as_str().unwrap());
                    assert_eq!(actual.table, expected["table"].as_str().unwrap());
                    assert_eq!(actual.query, expected["query"].as_str().unwrap());
                    assert_eq!(actual.commit_ts, expected["commit_ts"].as_u64().unwrap());
                    assert_eq!(actual.action, expected["action"].as_u64().unwrap());
                    let blocked = actual.blocked.as_ref().unwrap();
                    assert_eq!(
                        blocked.table_ids,
                        expected["blocked_tables"]["TableIDs"]
                            .as_array()
                            .into_iter()
                            .flatten()
                            .map(|n| n.as_i64().unwrap())
                            .collect::<Vec<_>>()
                    );
                    counts[2] += 1;
                }
                "resolved" => {
                    assert_eq!(
                        active.get_mut(identity).unwrap().next_resolved().unwrap(),
                        data["ts"].as_u64().unwrap()
                    );
                    counts[3] += 1;
                }
                _ => {}
            }
        }
    }
    assert_eq!(counts, [9, 6, 2, 1]);
}

#[test]
fn bounded_input_and_control_markers_keep_consumed_state() {
    let mut decoder = Decoder::new(Config::default(), 1, None, "test".into(), 9).unwrap();
    assert!(decoder.add_key_value(None, Some(&[0; 10])).is_err());
    assert_eq!(decoder.has_next().unwrap(), None);
    let mut marker = vec![2];
    marker.extend(u64::MAX.to_be_bytes());
    decoder.add_key_value(None, Some(&marker)).unwrap();
    assert!(decoder.add_key_value(None, Some(&marker)).is_err());
    assert_eq!(decoder.next_resolved().unwrap(), u64::MAX);
    assert_eq!(decoder.has_next().unwrap(), None);
    decoder.add_key_value(None, Some(&[])).unwrap();
    assert!(decoder.has_next().is_err());
}

#[tokio::test]
async fn lazy_row_owns_native_schema_and_values_after_later_input() {
    let f = fixture();
    let rows = f["records"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|r| r["root"] == "TestEncodeRoutedDMLEventUsesTargetNames")
        .collect::<Vec<_>>();
    let find = |kind: &str| rows.iter().copied().find(|r| r["kind"] == kind).unwrap();
    let peer = super::super::original_registry_tests::Peer::new().await;
    peer.schemas(&find("append_row")["data"]["schema_cache"]);
    let constructor = &find("new_decoder")["data"];
    let registry = Arc::new(Registry::open(&peer.url).await.unwrap());
    let mut decoder = Decoder::new(
        config(&constructor["config"]),
        0,
        Some(registry),
        constructor["decoder"]["topic"].as_str().unwrap().into(),
        64 << 20,
    )
    .unwrap();
    let packet = &find("add")["data"];
    decoder
        .add_key_value(
            bytes(&packet["key"]).as_deref(),
            bytes(&packet["value"]).as_deref(),
        )
        .unwrap();
    let message = decoder.next_dml().await.unwrap();
    let mut marker = vec![2];
    marker.extend(991u64.to_be_bytes());
    decoder.add_key_value(None, Some(&marker)).unwrap();
    assert_eq!(decoder.next_resolved().unwrap(), 991);
    assert_eq!(decoder.has_next().unwrap(), None);
    event(
        &message.materialize().unwrap().unwrap(),
        &find("materialize")["data"]["event"],
    );
}
