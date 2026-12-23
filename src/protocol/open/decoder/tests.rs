//! Original SQL/table/chunk/message observations from the pinned Go tests.
//! Native rowcodec bytes independently anchor binary JSON and binary strings.
use super::*;
use crate::{
    cdcpb::event::Row,
    codec::Table,
    open::{self, Frame},
};
use serde_json::json;
use sha2::{Digest, Sha256};

fn fixture() -> Vec<Value> {
    include_str!("../../../../tests/fixtures/original-open-native-types-go.jsonl")
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect()
}
fn cells(raw: &[u8]) -> std::collections::BTreeMap<i64, Option<&[u8]>> {
    assert_eq!(&raw[..2], &[128, 0]);
    let n = u16::from_le_bytes(raw[2..4].try_into().unwrap()) as usize;
    let null = u16::from_le_bytes(raw[4..6].try_into().unwrap()) as usize;
    let ids = &raw[6..6 + n + null];
    let start = 6 + n + null + 2 * n;
    let mut result = std::collections::BTreeMap::new();
    let mut last = 0;
    for (i, id) in ids.iter().enumerate() {
        let cell = if i < n {
            let end = u16::from_le_bytes(
                raw[6 + n + null + 2 * i..8 + n + null + 2 * i]
                    .try_into()
                    .unwrap(),
            ) as usize;
            let cell = &raw[start + last..start + end];
            last = end;
            Some(cell)
        } else {
            None
        };
        assert!(result.insert(i64::from(*id), cell).is_none());
    }
    assert_eq!(start + last, raw.len());
    result
}
fn compare(column: &Column, source: &Value, cell: Option<&[u8]>) {
    assert_eq!(column.name, source["name"].as_str().unwrap());
    assert_eq!(column.mysql_type, source["type"].as_u64().unwrap());
    if source["value"].is_null() {
        assert_eq!(column.value, Scalar::Null);
        return;
    }
    let raw = cell.unwrap();
    match &column.value {
        Scalar::Signed(value) => assert_eq!(Some(*value), source["value"].as_i64()),
        Scalar::Unsigned(value) => assert_eq!(Some(*value), source["value"].as_u64()),
        Scalar::Float32(value) => assert_eq!(
            u64::from(value.to_bits()),
            source["float_bits"].as_u64().unwrap()
        ),
        Scalar::Float64(value) => {
            assert_eq!(value.to_bits(), source["float_bits"].as_u64().unwrap())
        }
        Scalar::Bytes(value) | Scalar::Json(value) | Scalar::Vector(value) => {
            assert_eq!(value, raw)
        }
        Scalar::Decimal(value) => assert_eq!(value, source["source_text"].as_str().unwrap()),
        Scalar::Bit(value) => assert_eq!(
            *value,
            STANDARD
                .decode(source["value"].as_str().unwrap())
                .unwrap()
                .iter()
                .fold(0, |n, b| (n << 8) | u64::from(*b))
        ),
        Scalar::Enum(value) | Scalar::Set(value) => {
            assert_eq!(Some(*value), source["value"]["Value"].as_u64())
        }
        Scalar::DurationMicros(value) => {
            let mut bytes = [if raw.last().unwrap() & 128 == 0 {
                0
            } else {
                255
            }; 8];
            bytes[..raw.len()].copy_from_slice(raw);
            assert_eq!(*value, i64::from_le_bytes(bytes) / 1000);
        }
        Scalar::DateTime(value) => {
            let mut bytes = [0; 8];
            bytes[..raw.len()].copy_from_slice(raw);
            let packed = u64::from_le_bytes(bytes);
            let ym = packed >> 46;
            let hms = (packed >> 24) & 0x1ffff;
            assert_eq!(
                (
                    u64::from(value.year),
                    u64::from(value.month),
                    u64::from(value.day)
                ),
                (ym / 13, ym % 13, (packed >> 41) & 31)
            );
            assert_eq!(
                (
                    u64::from(value.hour),
                    u64::from(value.minute),
                    u64::from(value.second),
                    u64::from(value.micro)
                ),
                (hms >> 12, (hms >> 6) & 63, hms & 63, packed & 0xffffff)
            );
        }
        Scalar::Null => panic!("unexpected null column"),
    }
}
fn check(root: &str, builds: usize) {
    let mut checked = 0;
    for record in fixture().iter().filter(|record| record["root"] == root) {
        let row = &record["rows"][0];
        let source = &row["after"];
        let raw = STANDARD.decode(source["row_v2"].as_str().unwrap()).unwrap();
        assert_eq!(
            format!("{:x}", Sha256::digest(&raw)),
            source["row_v2_sha256"].as_str().unwrap()
        );
        let cells = cells(&raw);
        let packet = &record["messages"][0];
        let key = STANDARD.decode(packet["key"].as_str().unwrap()).unwrap();
        let value = STANDARD.decode(packet["value"].as_str().unwrap()).unwrap();
        let mut decoder = Decoder::new(Compression::None, 1024 * 1024).unwrap();
        assert_eq!(decoder.has_next().unwrap(), None);
        decoder.add_key_value(&key, &value).unwrap();
        assert_eq!(decoder.has_next().unwrap(), Some(MessageType::Row));
        let Event::Row(decoded) = decoder.next_event().unwrap() else {
            panic!("not a row")
        };
        assert_eq!(decoded.commit_ts, row["commit_ts"].as_u64().unwrap());
        assert_eq!(decoded.schema, row["target_schema"].as_str().unwrap());
        assert_eq!(decoded.table, row["target_table"].as_str().unwrap());
        assert_eq!(decoded.kind, RowKind::Insert);
        assert!(decoded.before.is_none());
        assert_eq!(
            decoded.columns.len(),
            source["columns"].as_array().unwrap().len()
        );
        for original in source["columns"].as_array().unwrap() {
            let column = decoded
                .columns
                .iter()
                .find(|c| c.name == original["name"].as_str().unwrap())
                .unwrap();
            compare(column, original, cells[&original["id"].as_i64().unwrap()]);
            assert_eq!(
                column.flags,
                row["column_flags"][&column.name].as_u64().unwrap()
            );
            assert_eq!(column.handle_key, column.flags & 2 != 0);
        }
        assert_eq!(decoder.has_next().unwrap(), None);
        // Exercise the real producer from the same Go-native row and catalog,
        // then decode its output through the same consumer used by the CLI.
        let table = Table::from_value(
            &row["table_info"],
            row["source_schema"].as_str().unwrap(),
            row["source_table"].as_str().unwrap(),
        )
        .unwrap();
        let mut native_key = table.prefix.clone();
        native_key.extend_from_slice(
            &(source["handle"].as_i64().unwrap() as u64 ^ (1 << 63)).to_be_bytes(),
        );
        let native = Row {
            key: native_key,
            value: raw,
            commit_ts: decoded.commit_ts,
            op_type: 1,
            ..Default::default()
        };
        let produced = open::row(&table, &native, None).unwrap().unwrap();
        let [produced]: [_; 1] = open::packets(vec![produced], 1024 * 1024, 64)
            .unwrap()
            .try_into()
            .ok()
            .unwrap();
        assert_eq!(
            serde_json::from_slice::<Value>(&produced.key[16..]).unwrap(),
            serde_json::from_slice::<Value>(&key[16..]).unwrap()
        );
        assert_eq!(
            serde_json::from_slice::<Value>(&produced.value[8..]).unwrap(),
            serde_json::from_slice::<Value>(&value[8..]).unwrap()
        );
        decoder
            .add_key_value(&produced.key, &produced.value)
            .unwrap();
        assert_eq!(decoder.has_next().unwrap(), Some(MessageType::Row));
        let Event::Row(roundtrip) = decoder.next_event().unwrap() else {
            panic!("not a row")
        };
        assert_eq!(roundtrip.columns, decoded.columns);
        assert_eq!(decoder.has_next().unwrap(), None);
        println!(
            "OPEN_ORIGINAL_BUILD {}",
            json!({"root":root,"encoder":record["encoder"],
            "Go_key":packet["key"],"Go_value":packet["value"],"Rust_key":STANDARD.encode(&produced.key),
            "Rust_value":STANDARD.encode(&produced.value),"decoded":decoded})
        );
        checked += 1;
    }
    assert_eq!(checked, builds);
}
#[test]
fn original_encode_flag() {
    check("TestEncodeFlag", 1);
}
#[test]
fn original_integer_types() {
    check("TestIntegerTypes", 2);
}
#[test]
fn original_float_types() {
    check("TestFloatTypes", 1);
}
#[test]
fn original_time_types() {
    check("TestTimeTypes", 1);
}
#[test]
fn original_string_types() {
    check("TestStringTypes", 1);
}
#[test]
fn original_blob_types() {
    check("TestBlobTypes", 1);
}
#[test]
fn original_text_types() {
    check("TestTextTypes", 1);
}
#[test]
fn original_vector_type() {
    check("TestVectorType", 1);
}
#[test]
fn original_collation() {
    check("TestCollation", 1);
}
#[test]
fn original_other_types() {
    check("TestOtherTypes", 1);
}

fn packet(value: &str) -> crate::message::Message {
    open::packets(
        vec![Frame {
            key: br#"{"ts":19,"scm":"s","tbl":"t","t":1}"#.to_vec(),
            value: value.as_bytes().to_vec(),
            ..Default::default()
        }],
        1_000_000,
        4,
    )
    .unwrap()
    .remove(0)
}
#[test]
fn batched_update_delete_compression_and_control_events() {
    for compression in [Compression::None, Compression::Snappy, Compression::Lz4] {
        let values = [
            r#"{"u":{"a":{"t":8,"f":0,"v":2},"b":{"t":15,"f":0,"v":"unchanged"}},"p":{"a":{"t":8,"f":0,"v":1}}}"#,
            r#"{"d":{"a":{"t":8,"f":0,"v":2}}}"#,
        ];
        let frames = values
            .iter()
            .map(|v| {
                let mut p = packet(v);
                Frame {
                    key: p.key.drain(16..).collect(),
                    value: compression.encode(p.value.drain(8..).collect()).unwrap(),
                    ..Default::default()
                }
            })
            .collect();
        let p = open::packets(frames, 1_000_000, 4).unwrap().remove(0);
        let mut d = Decoder::new(compression, 1_000_000).unwrap();
        d.add_key_value(&p.key, &p.value).unwrap();
        assert_eq!(d.has_next().unwrap(), Some(MessageType::Row));
        assert_eq!(d.has_next().unwrap(), Some(MessageType::Row));
        assert!(d.add_key_value(&p.key, &p.value).is_err());
        let Event::Row(row) = d.next_event().unwrap() else {
            panic!()
        };
        assert_eq!(row.kind, RowKind::Update);
        let old = row.before.unwrap();
        assert_eq!(old[0].value, Scalar::Signed(1));
        assert_eq!(old[1], row.columns[1]);
        assert_eq!(d.has_next().unwrap(), Some(MessageType::Row));
        let Event::Row(row) = d.next_event().unwrap() else {
            panic!()
        };
        assert_eq!(row.kind, RowKind::Delete);
        assert_eq!(d.has_next().unwrap(), None);
        let ddl = open::control(
            Frame::ddl("s", "t", 20, 3, "create table t(a int)").unwrap(),
            compression,
        )
        .unwrap();
        d.add_key_value(&ddl.key, &ddl.value).unwrap();
        assert_eq!(d.has_next().unwrap(), Some(MessageType::Ddl));
        assert!(matches!(
            d.next_event().unwrap(),
            Event::Ddl {
                commit_ts: 20,
                action: 3,
                ..
            }
        ));
        assert_eq!(d.has_next().unwrap(), None);
        let resolved = open::control(Frame::resolved(21).unwrap(), compression).unwrap();
        d.add_key_value(&resolved.key, &resolved.value).unwrap();
        assert_eq!(d.has_next().unwrap(), Some(MessageType::Resolved));
        assert!(matches!(
            d.next_event().unwrap(),
            Event::Resolved { ts: 21 }
        ));
        assert_eq!(d.has_next().unwrap(), None);
    }
}
#[test]
fn sparse_preimages_merge_in_column_order_and_reject_invalid_columns() {
    let decode = |previous: &str| -> Result<RowChange> {
        let current =
            r#"{"d":{"t":8,"f":0,"v":4},"a":{"t":8,"f":0,"v":1},"b":{"t":8,"f":0,"v":2}}"#;
        let p = packet(&format!(r#"{{"u":{current},"p":{{{previous}}}}}"#));
        let mut decoder = Decoder::new(Compression::None, 1024)?;
        decoder.add_key_value(&p.key, &p.value)?;
        assert_eq!(decoder.has_next()?, Some(MessageType::Row));
        let Event::Row(row) = decoder.next_event()? else {
            panic!("expected row")
        };
        Ok(row)
    };
    let row = decode(r#""d":{"t":8,"f":0,"v":40},"a":{"t":8,"f":0,"v":null}"#).unwrap();
    let before = row.before.unwrap();
    assert_eq!(before.len(), 3);
    assert_eq!(before[0].value, Scalar::Null);
    assert_eq!(before[1], row.columns[1]);
    assert_eq!(before[2].value, Scalar::Signed(40));
    assert_eq!(row.columns[2].value, Scalar::Signed(4));

    for (previous, error) in [
        (r#""c":{"t":8,"f":0,"v":3}"#, "unknown column"),
        (r#""z":{"t":8,"f":0,"v":3}"#, "unknown column"),
        (r#""b":{"t":8,"f":128,"v":3}"#, "metadata differs"),
        (r#""b":{"t":3,"f":0,"v":3}"#, "metadata differs"),
        (
            r#""d":{"t":8,"f":0,"v":1},"a":{"t":8,"f":0,"v":2},"d":{"t":8,"f":0,"v":3}"#,
            "duplicate Open column d",
        ),
    ] {
        assert!(decode(previous).unwrap_err().to_string().contains(error));
    }
}

#[test]
fn uncompressed_values_are_borrowed_and_decompression_respects_exact_limits() {
    let raw = b"Open payload";
    assert!(matches!(
        decompress(Compression::None, raw, raw.len()).unwrap(),
        Cow::Borrowed(_)
    ));
    for method in [Compression::None, Compression::Lz4, Compression::Snappy] {
        let encoded = method.encode(raw.to_vec()).unwrap();
        assert!(decompress(method, &encoded, raw.len() - 1).is_err());
        for limit in [raw.len(), usize::MAX] {
            assert_eq!(decompress(method, &encoded, limit).unwrap().as_ref(), raw);
        }
    }
}

#[test]
fn malformed_frames_types_and_decompression_are_bounded() {
    for (key, value) in [(vec![], vec![]), (2u64.to_be_bytes().to_vec(), vec![])] {
        assert!(Decoder::new(Compression::None, 100)
            .unwrap()
            .add_key_value(&key, &value)
            .is_err());
    }
    for value in [
        r#"{"u":{"a":{"t":8,"f":0,"v":18446744073709551615}}}"#,
        r#"{"u":{"a":{"t":8,"f":128,"v":-1}}}"#,
        r#"{"u":{"a":{"t":15,"f":1,"v":"\\xzz"}}}"#,
        r#"{"u":{"a":{"t":10,"f":0,"v":"2020-02-30"}}}"#,
        r#"{"u":{"a":{"t":99,"f":0,"v":1}}}"#,
        r#"{"u":{"a":{"t":8,"f":0,"v":1},"a":{"t":8,"f":0,"v":2}}}"#,
    ] {
        let p = packet(value);
        let mut d = Decoder::new(Compression::None, 1_000_000).unwrap();
        d.add_key_value(&p.key, &p.value).unwrap();
        d.has_next().unwrap();
        assert!(d.next_event().is_err(), "{value}");
    }
    let p = packet(r#"{"u":{"a":{"t":8,"f":0,"v":1}}}"#);
    for n in 8..p.key.len() {
        let mut d = Decoder::new(Compression::None, 1_000_000).unwrap();
        d.add_key_value(&p.key[..n], &p.value).unwrap();
        assert!(d.has_next().is_err());
    }
    for n in 0..p.value.len() {
        let mut d = Decoder::new(Compression::None, 1_000_000).unwrap();
        d.add_key_value(&p.key, &p.value[..n]).unwrap();
        if d.has_next().is_ok() {
            assert!(d.next_event().is_err());
        }
    }
    for compression in [Compression::Snappy, Compression::Lz4] {
        let bytes = compression.encode(vec![b'x'; 4096]).unwrap();
        assert!(decompress(compression, &bytes, 100).is_err());
    }
    for value in [r#"{"ts":1,"t":1,"ccl":"file:///x"}"#] {
        let mut key = 1u64.to_be_bytes().to_vec();
        key.extend((value.len() as u64).to_be_bytes());
        key.extend(value.bytes());
        let mut d = Decoder::new(Compression::None, 1000).unwrap();
        d.add_key_value(&key, &p.value).unwrap();
        assert!(d.has_next().is_err());
    }
    assert!(Decoder::new(Compression::None, 0).is_err());
    assert_eq!(
        unquote(r#"\x00\xff\u4e2d\U0001f642\a\v\\\""#).unwrap(),
        [&[0, 255][..], "中🙂".as_bytes(), &[7, 11, 92, 34]].concat()
    );
    assert!(unquote(r"\uD800").is_err());
    let quotation: Value = serde_json::from_str(include_str!(
        "../../../../tests/fixtures/go-routing-string-quotation.json"
    ))
    .unwrap();
    let table_row = fixture()
        .into_iter()
        .find(|r| r["root"] == "TestStringTypes")
        .unwrap();
    let table = Table::from_value(&table_row["rows"][0]["table_info"], "test", "t").unwrap();
    let column = table.columns.iter().find(|c| c.name == "c").unwrap();
    let cases = quotation["quote_cases"].as_array().unwrap();
    assert_eq!(cases.len(), 7);
    for case in cases {
        let bytes = STANDARD.decode(case["bytes"].as_str().unwrap()).unwrap();
        let hex = bytes.iter().map(|b| format!("{b:02X}")).collect::<String>();
        let wire = column.wire_literal(&format!("X'{hex}'")).unwrap();
        let quoted = case["quoted"].as_str().unwrap();
        assert_eq!(
            open::wire_value(column, &wire).unwrap(),
            Value::String(quoted[1..quoted.len() - 1].to_owned())
        );
    }

    assert_eq!(duration("-838:59:59.123456").unwrap(), -3_020_399_123_456);
    assert_eq!(date_time("0000-00-00", true).unwrap().year, 0);
}
#[test]
fn jsonl_consumer_uses_typed_decoder_and_rejects_oversized_input() {
    let rows = fixture();
    let mut output = Vec::new();
    let lines = rows
        .iter()
        .map(|r| serde_json::to_string(&r["messages"][0]).unwrap() + "\n")
        .collect::<String>();
    command::decode(
        &mut lines.as_bytes(),
        &mut output,
        Compression::None,
        1_000_000,
    )
    .unwrap();
    let events = String::from_utf8(output)
        .unwrap()
        .lines()
        .map(|l| serde_json::from_str::<Value>(l).unwrap())
        .collect::<Vec<_>>();
    assert_eq!(events.len(), 11);
    assert!(events.iter().all(|e| e["type"] == "row"));
    assert!(command::decode(
        &mut lines.as_bytes(),
        &mut Vec::new(),
        Compression::None,
        32
    )
    .is_err());
    assert_eq!(
        binary_json::parse(r#"{"key1":"value1"}"#).unwrap(),
        vec![
            1, 1, 0, 0, 0, 30, 0, 0, 0, 19, 0, 0, 0, 4, 0, 12, 23, 0, 0, 0, 107, 101, 121, 49, 6,
            118, 97, 108, 117, 101, 49
        ]
    );
}
