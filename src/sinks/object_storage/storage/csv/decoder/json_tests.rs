use super::*;
use serde_json::json;
use std::io::{BufReader, Cursor};

#[test]
fn command_json_preserves_all_native_float_bits_nonfinite_categories_and_errors() {
    let mut converted = 0;
    let mut rejected = 0;
    let mut nonfinite = [[0usize; 3]; 2];
    let mut negative_zero = [0usize; 2];
    for line in include_str!("../../../../../../tests/fixtures/csv-float-native-matrix-go.jsonl").lines()
    {
        let go: Value = serde_json::from_str(line).unwrap();
        if go["kind"] != "scalar" {
            continue;
        }
        let input = go["input"].as_str().unwrap();
        let tp = go["field_type"]["Tp"].as_u64().unwrap();
        let metadata = json!({"id":114,"name":{"O":"matrix","L":"matrix"},"cols":[
            {"id":9,"name":{"O":"f","L":"f"},"type":go["field_type"]}
        ]});
        let csv = format!(
            "\"I\",\"matrix\",\"float_json_ref\",{},\"{}\"\n",
            u64::MAX,
            input.replace('"', "\"\"")
        );
        let mut output = Vec::new();
        let result = command::decode(
            BufReader::with_capacity(1, Cursor::new(csv.into_bytes())),
            &mut output,
            Config {
                include_commit_ts: true,
                ..Default::default()
            },
            metadata,
            "float_json_ref",
            "\n",
            4096,
        );
        let error = result.as_ref().err().map(|e| format!("{e:#}"));
        if go["conversion_completed"] == true {
            result.unwrap_or_else(|e| panic!("{} input={input:?}: {e:#}", go["label"]));
            assert!(output.ends_with(b"\n"));
            let row: Value = serde_json::from_slice(&output).unwrap();
            assert_eq!(row["table_id"], 114);
            assert_eq!(row["physical_table_id"], 0);
            assert_eq!(row["schema"], "float_json_ref");
            assert_eq!(row["table"], "matrix");
            assert_eq!(row["kind"], "insert");
            assert_eq!(row["commit_ts"].as_u64(), Some(u64::MAX));
            assert_eq!(row["start_ts"], row["commit_ts"]);
            let column = &row["columns"][0];
            assert_eq!(row["columns"].as_array().unwrap().len(), 1);
            assert_eq!(column["id"], 9);
            assert_eq!(column["name"], "f");
            assert_eq!(column["mysql_type"], tp);
            assert_eq!(column["flags"], go["field_type"]["Flag"]);
            let index = (tp - 4) as usize;
            let bits = go["float_bits"].as_u64().unwrap();
            let number = if tp == 4 {
                f64::from(f32::from_bits(bits as u32))
            } else {
                f64::from_bits(bits)
            };
            let scalar = &column["value"];
            assert_eq!(scalar["kind"], if tp == 4 { "float32" } else { "float64" });
            if number.is_finite() {
                let actual = scalar["value"].as_f64().unwrap();
                let actual_bits = if tp == 4 {
                    u64::from((actual as f32).to_bits())
                } else {
                    actual.to_bits()
                };
                assert_eq!(actual_bits, bits, "{}", go["label"]);
                if number == 0.0 && number.is_sign_negative() {
                    negative_zero[index] += 1;
                }
            } else {
                let category = if number.is_nan() {
                    0
                } else if number.is_sign_negative() {
                    2
                } else {
                    1
                };
                assert_eq!(
                    scalar["value"],
                    ["NaN", "+Inf", "-Inf"][category],
                    "{}",
                    go["label"]
                );
                nonfinite[index][category] += 1;
            }
            converted += 1;
        } else {
            assert!(result.is_err(), "{}", go["label"]);
            assert!(output.is_empty(), "{}", go["label"]);
            assert!(error
                .as_ref()
                .unwrap()
                .contains("convert CSV field to native MySQL value"));
            rejected += 1;
        }
        println!(
            "CSV_FLOAT_JSON_CASE {}",
            json!({"label":go["label"],"type":tp,"output":String::from_utf8(output).unwrap(),"error":error})
        );
    }
    assert_eq!((converted, rejected), (1521, 481));
    assert!(nonfinite.iter().all(|v| v.iter().all(|&n| n > 0)));
    assert!(negative_zero.iter().all(|&n| n > 0));
    println!(
        "CSV_FLOAT_JSON_MATRIX {}",
        json!({"cases":2002,"converted":converted,"rejected":rejected,"nonfinite_nan_posinf_neginf":nonfinite,"negative_zero":negative_zero,"one_byte_streaming":true,"new_original_root_credit":0})
    );
}

#[test]
fn csv_json_keeps_other_scalar_bytes_and_shared_open_serialization() {
    let values = [
        Scalar::Null,
        Scalar::Signed(i64::MIN),
        Scalar::Signed(i64::MAX),
        Scalar::Unsigned(u64::MAX),
        Scalar::Float32(0.0),
        Scalar::Float32(-0.0),
        Scalar::Float32(f32::from_bits(1)),
        Scalar::Float32(f32::MAX),
        Scalar::Float64(0.0),
        Scalar::Float64(-0.0),
        Scalar::Float64(f64::from_bits(1)),
        Scalar::Float64(f64::MAX),
        Scalar::Bytes(vec![0, 255, 128, 34, 92, 10]),
        Scalar::Bytes(b"NaN,+Inf,-Inf,null".to_vec()),
        Scalar::Decimal("12345678901234567890.123456789".into()),
        Scalar::DateTime(crate::open::decoder::DateTime {
            year: 2026,
            month: 11,
            day: 28,
            hour: 13,
            minute: 14,
            second: 15,
            micro: 123456,
        }),
        Scalar::DurationMicros(-3_020_399_000_000),
        Scalar::Bit(u64::MAX),
        Scalar::Enum(3),
        Scalar::Set(u64::MAX),
        Scalar::Json(br#"{"NaN":"+Inf"}"#.to_vec()),
        Scalar::Vector(vec![0, 0, 0, 0]),
    ];
    #[derive(serde::Deserialize)]
    struct RawColumn {
        value: Box<serde_json::value::RawValue>,
    }
    for (index, value) in values.into_iter().enumerate() {
        let original = serde_json::to_string(&value).unwrap();
        let column = Column {
            id: 9,
            name: "v\"\\".into(),
            mysql_type: 5,
            flags: u64::MAX,
            value,
        };
        let encoded = serde_json::to_vec(&column).unwrap();
        let actual: RawColumn = serde_json::from_slice(&encoded).unwrap();
        assert_eq!(actual.value.get(), original);
        let row: Value = serde_json::from_slice(&encoded).unwrap();
        assert_eq!(row.as_object().unwrap().len(), 5);
        assert_eq!(row["id"], 9);
        assert_eq!(row["name"], "v\"\\");
        assert_eq!(row["mysql_type"], 5);
        assert_eq!(row["flags"].as_u64(), Some(u64::MAX));
        println!(
            "CSV_JSON_UNCHANGED_CASE {}",
            json!({"index":index,"original_scalar":original,"csv_scalar":actual.value.get()})
        );
    }
    for (width, value) in [
        (32, Scalar::Float32(f32::INFINITY)),
        (64, Scalar::Float64(f64::NEG_INFINITY)),
    ] {
        let original = serde_json::to_value(value).unwrap();
        assert_eq!(
            original["kind"],
            if width == 32 { "float32" } else { "float64" }
        );
        assert!(original["value"].is_null());
    }
    println!("CSV_JSON_UNCHANGED_SCALARS 22;shared Open nonfinite serialization preserved");
}
