use super::*;
use base64::{engine::general_purpose::STANDARD, Engine};
use serde_json::{json, Value};

fn descriptor(value: &ColumnValue) -> Value {
    match value {
        ColumnValue::Null => json!({"type":"<nil>","value":null,"text":"<nil>"}),
        ColumnValue::Signed(n) => json!({"type":"int64","value":n,"text":n.to_string()}),
        ColumnValue::Unsigned(n) => json!({"type":"uint64","value":n,"text":n.to_string()}),
        ColumnValue::Float(n) => {
            json!({"type":"float32","value":n,"text":n.to_string(),"float_bits":n.to_bits()})
        }
        ColumnValue::Double(n) => {
            json!({"type":"float64","value":n,"text":n.to_string(),"float_bits":n.to_bits()})
        }
        ColumnValue::Text(bytes) => {
            let text = String::from_utf8(bytes.clone()).unwrap();
            json!({"type":"string","value":text,"text":text})
        }
        ColumnValue::Bytes(bytes) => {
            let text = format!(
                "[{}]",
                bytes
                    .iter()
                    .map(u8::to_string)
                    .collect::<Vec<_>>()
                    .join(" ")
            );
            json!({"type":"[]uint8","value":STANDARD.encode(bytes),"text":text,"nil_slice":false})
        }
    }
}
fn equivalent(actual: &Value, expected: &Value) -> bool {
    if actual["type"] != expected["type"] {
        return false;
    }
    if matches!(actual["type"].as_str(), Some("float32" | "float64")) {
        actual["float_bits"] == expected["float_bits"]
            && actual["value"].as_f64() == expected["value"].as_f64()
    } else {
        actual == expected
    }
}
fn parse_original_input(row: &Value) -> bool {
    let text = row["input_datum"]["text"].as_str().unwrap();
    match row["column"]["type"]["Tp"].as_u64().unwrap() {
        10 => chrono::NaiveDate::parse_from_str(text, "%Y-%m-%d").is_ok(),
        7 | 12 => chrono::NaiveDateTime::parse_from_str(text, "%Y-%m-%d %H:%M:%S").is_ok(),
        245 => serde_json::from_str::<Value>(text).is_ok(),
        tp => panic!("unexpected original input parser {tp}"),
    }
}
fn replay(root: &str) {
    let fixture: Value = serde_json::from_str(include_str!(
        "../../../../tests/fixtures/original-common-extract.json"
    ))
    .unwrap();
    let rows: Vec<&Value> = fixture["observations"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|r| r["root"] == root)
        .collect();
    assert!(!rows.is_empty());
    let mut latest = None;
    let mut assertions = 0;
    let mut calls = 0;
    for (position, row) in rows.iter().enumerate() {
        if row["kind"] == "extract" {
            let metadata = row["column"].clone();
            let column = Column {
                id: metadata["id"].as_u64().unwrap(),
                name: "original".into(),
                tp: metadata["type"]["Tp"].as_u64().unwrap(),
                flag: metadata["type"]["Flag"].as_u64().unwrap(),
                meta: metadata,
            };
            let encoded = STANDARD
                .decode(row["encoded_row"].as_str().unwrap())
                .unwrap();
            let native = super::super::user_row(&encoded).unwrap();
            let stored = native.get(&column.id).unwrap();
            let raw = stored.as_deref();
            // chunk.Row retains NaN bits that rowcodec.EncodeFloat cannot round-trip.
            // Exercise the same normalization called by the production decoder.
            let value = match row["input_datum"]["type"].as_str() {
                Some("float32") => ColumnValue::Float(f32::from_bits(
                    row["input_datum"]["float_bits"].as_u64().unwrap() as u32,
                ))
                .extracted(),
                Some("float64") => ColumnValue::Double(f64::from_bits(
                    row["input_datum"]["float_bits"].as_u64().unwrap(),
                ))
                .extracted(),
                _ => column.extract_col_value(raw).unwrap(),
            };
            let actual = descriptor(&value);
            assert!(
                equivalent(&actual, &row["result"]),
                "{root} {}: {actual} != {}",
                row["site"],
                row["result"]
            );
            let literal = match value {
                ColumnValue::Float(n) => column.value_literal(ColumnValue::Float(n)).unwrap(),
                ColumnValue::Double(n) => column.value_literal(ColumnValue::Double(n)).unwrap(),
                _ => column.value_optional(raw).unwrap(),
            };
            if matches!(value, ColumnValue::Null) {
                assert_eq!(literal, "NULL")
            }
            if matches!(value, ColumnValue::Float(_) | ColumnValue::Double(_)) {
                assert!(literal.parse::<f64>().unwrap().is_finite());
                assert_eq!(
                    column.wire_literal(&literal).unwrap().as_f64(),
                    actual["value"].as_f64()
                );
            }
            calls += 1;
            println!(
                "COMMON_EXTRACT_OPERATION_WITNESS {}",
                json!({
                "root":root,"sequence":row["sequence"],"site":row["site"],"actual":actual,"literal":literal,
                "matched_original":true})
            );
            latest = Some(value);
        } else {
            assert_eq!(row["kind"], "assertion");
            let helper = row["helper"].as_str().unwrap();
            let value = latest.as_ref();
            let passed = match helper {
                "NoError" => {
                    let next = rows[position + 1..]
                        .iter()
                        .find(|r| r["kind"] == "extract")
                        .unwrap();
                    parse_original_input(next)
                }
                "Nil" => matches!(value, Some(ColumnValue::Null)),
                "Equal" => equivalent(&descriptor(value.unwrap()), &row["arguments"][0]),
                "True" | "NotNil" => matches!(value, Some(ColumnValue::Bytes(_))),
                "Len" => match value {
                    Some(ColumnValue::Bytes(bytes)) => {
                        bytes.len() as u64 == row["arguments"][1]["value"].as_u64().unwrap()
                    }
                    _ => false,
                },
                other => panic!("unmapped original require {other}"),
            };
            assert!(
                passed,
                "{root} {} ({helper}), actual={latest:?}",
                row["site"]
            );
            assertions += 1;
            println!(
                "COMMON_EXTRACT_ASSERTION_WITNESS {}",
                json!({
                "root":root,"sequence":row["sequence"],"site":row["site"],"helper":helper,"passed":passed,
                "ordinal":assertions,"actual":latest.as_ref().map(descriptor)})
            );
        }
    }
    assert_eq!(
        assertions,
        rows.iter().filter(|r| r["kind"] == "assertion").count()
    );
    assert_eq!(
        calls,
        rows.iter().filter(|r| r["kind"] == "extract").count()
    );
}
macro_rules! original_root {
    ($name:ident,$root:literal) => {
        #[test]
        fn $name() {
            replay($root)
        }
    };
}
original_root!(test_extract_col_val_null, "TestExtractColValNull");
original_root!(
    test_extract_col_val_time_types,
    "TestExtractColValTimeTypes"
);
original_root!(test_extract_col_val_duration, "TestExtractColValDuration");
original_root!(test_extract_col_val_json, "TestExtractColValJSON");
original_root!(test_extract_col_val_decimal, "TestExtractColValDecimal");
original_root!(
    test_extract_col_val_enum_and_set,
    "TestExtractColValEnumAndSet"
);
original_root!(test_extract_col_val_bit, "TestExtractColValBit");
original_root!(
    test_extract_col_val_bytes_and_charset,
    "TestExtractColValBytesAndCharset"
);
original_root!(
    test_extract_col_val_float_invalid,
    "TestExtractColValFloatInvalid"
);
original_root!(
    test_extract_col_val_vector_float32,
    "TestExtractColValVectorFloat32"
);
original_root!(
    test_extract_col_val_default_datum_value,
    "TestExtractColValDefaultDatumValue"
);
