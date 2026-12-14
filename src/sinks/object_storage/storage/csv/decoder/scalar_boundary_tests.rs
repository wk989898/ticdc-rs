use super::*;
use serde_json::json;
use std::io::{BufReader, Cursor};

fn records() -> Vec<Value> {
    include_str!("../../../../../../tests/fixtures/csv-native-scalar-boundaries-go.jsonl")
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect()
}
fn decoded_hex(text: &str) -> Vec<u8> {
    text.as_bytes()
        .chunks_exact(2)
        .map(|pair| u8::from_str_radix(std::str::from_utf8(pair).unwrap(), 16).unwrap())
        .collect()
}
fn native_scalar(actual: &Scalar, go: &Value) {
    let raw = STANDARD
        .decode(go["native_row_v2"].as_str().unwrap())
        .unwrap();
    let cells = crate::codec::decode_row(&raw).unwrap();
    let cell = cells[&1].unwrap();
    match actual {
        Scalar::Null => assert!(go["null"].as_bool().unwrap()),
        Scalar::Signed(v) => assert_eq!(Some(*v), go["signed"].as_i64()),
        Scalar::Unsigned(v) => assert_eq!(Some(*v), go["unsigned"].as_u64()),
        Scalar::Float32(v) => assert_eq!(Some(u64::from(v.to_bits())), go["float_bits"].as_u64()),
        Scalar::Float64(v) => assert_eq!(Some(v.to_bits()), go["float_bits"].as_u64()),
        Scalar::Bytes(v) => {
            assert_eq!(v, &decoded_hex(go["bytes_hex"].as_str().unwrap()));
            assert_eq!(v, cell);
        }
        Scalar::Json(v) | Scalar::Vector(v) => assert_eq!(v, cell),
        Scalar::Bit(v) => assert_eq!(
            *v,
            decoded_hex(go["bytes_hex"].as_str().unwrap())
                .into_iter()
                .fold(0u64, |n, b| (n << 8) | u64::from(b))
        ),
        Scalar::Enum(v) | Scalar::Set(v) => assert_eq!(Some(*v), go["ordinal"].as_u64()),
        Scalar::Decimal(v) => assert_eq!(v, go["native_text"].as_str().unwrap()),
        Scalar::DurationMicros(v) => assert_eq!(Some(*v), go["duration_micros"].as_i64()),
        Scalar::DateTime(v) => assert_eq!(
            json!([v.year, v.month, v.day, v.hour, v.minute, v.second, v.micro]),
            go["time_components"]
        ),
    }
}

#[test]
fn original_forward_scalars_match_native_reverse_calls_with_explicit_catalog_metadata() {
    let mut successes = 0;
    let mut errors = 0;
    for go in records()
        .into_iter()
        .filter(|r| r["kind"] == "scalar" && r["label"].as_str().unwrap().starts_with("original-"))
    {
        let column = json!({"type":go["input_field_type"]});
        let actual = value::scalar(
            &column,
            go["input"].as_str().map(str::as_bytes),
            go["encoding"].as_str().unwrap(),
        );
        if go["completed"] == true {
            let actual = actual.unwrap_or_else(|error| panic!("{}: {error:#}", go["label"]));
            native_scalar(&actual, &go);
            successes += 1;
        } else {
            // The separate catalog bridge marks the four TEXT fields binary.
            // These calls fail in native Go too; this is no claim that the
            // original producer test asserted a decoder round trip.
            assert!(go["metadata"]["catalog_bridge_only"] == true);
            assert!(actual.is_err(), "{}", go["label"]);
            errors += 1;
        }
    }
    assert_eq!((successes, errors), (40, 4));
    println!(
        "CSV_SCALAR_REVERSE {}",
        json!({"fields":44,"successful_native_values":successes,"native_errors":errors,"catalog_bridge_only":true,"new_original_root_credit":0})
    );
}

#[test]
fn streaming_binary_columns_match_go_base64_tail_bits_hex_and_rejection_boundaries() {
    let mut cases = 0;
    let mut successes = 0;
    for go in records().into_iter().filter(|r| {
        r["kind"] == "scalar"
            && r["label"].as_str().is_some_and(|label| {
                label.starts_with("micro-base64-") || label.starts_with("micro-hex-")
            })
    }) {
        let config = Config {
            include_commit_ts: true,
            binary_encoding_method: go["encoding"].as_str().unwrap().into(),
            ..Config::default()
        };
        let metadata = json!({"id":1,"name":{"O":"t","L":"t"},"cols":[
            {"id":1,"name":{"O":"b","L":"b"},"type":{"Tp":15,"Flag":128,"Charset":"binary"}}
        ]});
        let raw = format!(
            "\"I\",\"t\",\"s\",1,\"{}\"\n",
            go["input"].as_str().unwrap()
        );
        let mut decoder = Decoder::new(
            config,
            metadata,
            "s",
            BufReader::with_capacity(1, Cursor::new(raw.into_bytes())),
            "\n",
            1024,
        )
        .unwrap();
        assert!(decoder.has_next().unwrap());
        let message = decoder.next_message().unwrap();
        assert_eq!(message.record.commit_ts, 1);
        let actual = message.materialize();
        if go["completed"] == true {
            let event = actual.unwrap_or_else(|error| panic!("{}: {error:#}", go["label"]));
            assert_eq!(event.columns.len(), 1);
            native_scalar(&event.columns[0].value, &go);
            successes += 1;
        } else {
            assert!(actual.is_err(), "{}", go["label"]);
        }
        assert!(!decoder.has_next().unwrap());
        cases += 1;
    }
    assert_eq!((cases, successes), (14, 7));
    println!(
        "CSV_BINARY_BOUNDARIES {}",
        json!({"cases":cases,"successful_native_values":successes,"native_errors":cases-successes,"one_byte_streaming":true,"new_original_root_credit":0})
    );
}
