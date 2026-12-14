//! Match the original Go converter's values and dynamic scalar types.
use super::scalar::Scalar;
use super::*;
use serde_json::json;
use sha2::{Digest, Sha256};

#[test]
fn original_converter_preserves_all_44_scalar_values_and_native_types() {
    let fixture: Vec<Value> = serde_json::from_str(include_str!(
        "../../../../../tests/fixtures/original-csv-typed-kv-go.json"
    ))
    .unwrap();
    let mut checked = 0;
    for group in fixture.iter().filter(|row| row["kind"] == "row") {
        let raw = STANDARD.decode(group["row_v2"].as_str().unwrap()).unwrap();
        assert_eq!(
            format!("{:x}", Sha256::digest(&raw)),
            group["row_v2_sha256"].as_str().unwrap()
        );
        assert_eq!(group["catalog_bridge_only"], true);
        assert_eq!(group["original_column_info_unchanged"], true);
        let table = Table::from_value(
            &group["decode_table_info"],
            group["source_schema"].as_str().unwrap(),
            group["source_table"].as_str().unwrap(),
        )
        .unwrap();
        let mut key = table.prefix.clone();
        key.extend_from_slice(&[0x80, 0, 0, 0, 0, 0, 0, 1]);
        let values = table.wire_values(&key, &raw).unwrap();
        let config = Config {
            binary_encoding_method: group["binary_encoding_method"].as_str().unwrap().into(),
            ..Default::default()
        };
        for original in fixture
            .iter()
            .filter(|row| row["kind"] == "column" && row["group"] == group["group"])
        {
            let index = original["index"].as_u64().unwrap() as usize;
            let column = &table.columns[index];
            let actual = config
                .scalar(column, &values[index], column.metadata())
                .unwrap();
            assert_eq!(original["actual"], original["expected"]);
            assert_eq!(original["actual_go_type"], original["expected_go_type"]);
            let expected = &original["expected"];
            let (native_type, value, bits) = match &actual {
                Scalar::Signed(value) => {
                    assert_eq!(*value, expected.as_i64().unwrap());
                    ("int64", json!(value), Value::Null)
                }
                Scalar::Unsigned(value) => {
                    assert_eq!(*value, expected.as_u64().unwrap());
                    ("uint64", json!(value), Value::Null)
                }
                Scalar::Float32(value) => {
                    let expected = expected.as_f64().unwrap() as f32;
                    assert_eq!(value.to_bits(), expected.to_bits());
                    ("float32", json!(value), json!(value.to_bits()))
                }
                Scalar::Float64(value) => {
                    let expected = expected.as_f64().unwrap();
                    assert_eq!(value.to_bits(), expected.to_bits());
                    ("float64", json!(value), json!(value.to_bits()))
                }
                Scalar::Text(value) => {
                    assert_eq!(value, expected.as_str().unwrap());
                    ("string", json!(value), Value::Null)
                }
                Scalar::Null => panic!("the original 44 converter inputs are non-null"),
            };
            assert_eq!(native_type, original["expected_go_type"].as_str().unwrap());
            println!(
                "CSV_TYPED_SCALAR {}",
                json!({"group":group["group"],"index":index,"name":original["name"],
                    "native_type":native_type,"value":value,"bits":bits})
            );
            checked += 1;
        }
    }
    assert_eq!(checked, 44);
}
