use super::*;

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

#[test]
fn original_canal_scalar_text_matches_materialized_native_fields() {
    let cases: Vec<Value> = serde_json::from_str(include_str!(
        "../../../../../tests/fixtures/canal-scalar-native.json"
    ))
    .unwrap();
    let mut types = std::collections::BTreeSet::new();
    for case in &cases {
        let ft = &case["field"];
        let field = Field {
            id: 0,
            name: case["name"].as_str().unwrap().into(),
            tp: ft["Tp"].as_u64().unwrap() as u8,
            flags: ft["Flag"].as_u64().unwrap(),
            length: ft["Flen"].as_i64().unwrap(),
            fraction: ft["Decimal"].as_i64().unwrap(),
            elements: None,
        };
        let value = parse(&field, &case["input"]).unwrap_or_else(|err| {
            panic!(
                "{} {} {}: {err:#}",
                case["root"], case["sequence"], field.name
            )
        });
        let expected = &case["expected"];
        let actual = match value {
            Scalar::Null => serde_json::json!({"kind":"null"}),
            Scalar::Signed(value) => serde_json::json!({"kind":"signed","value":value}),
            Scalar::Unsigned(value) => serde_json::json!({"kind":"unsigned","value":value}),
            Scalar::Float32(value) => serde_json::json!({"kind":"float32","bits":value.to_bits()}),
            Scalar::Float64(value) => serde_json::json!({"kind":"float64","bits":value.to_bits()}),
            Scalar::Bytes(value) => serde_json::json!({"kind":"bytes","hex":hex(&value)}),
            Scalar::Decimal(value) => serde_json::json!({"kind":"decimal","value":value}),
            Scalar::DateTime(value) => {
                serde_json::json!({"kind":"date_time","value":[value.year as u32,
                value.month as u32,value.day as u32,value.hour as u32,value.minute as u32,
                value.second as u32,value.micro]})
            }
            Scalar::DurationMicros(value) => {
                serde_json::json!({"kind":"duration_micros","value":value})
            }
            Scalar::Enum(value) => serde_json::json!({"kind":"enum","value":value}),
            Scalar::Set(value) => serde_json::json!({"kind":"set","value":value}),
            Scalar::Bit(value) => {
                let bytes = value.to_be_bytes();
                let width = ((field.length + 7) >> 3) as usize;
                serde_json::json!({"kind":"bit","value":value,
                    "native_literal_hex":hex(&bytes[8-width..])})
            }
            Scalar::Json(value) => serde_json::json!({"kind":"json","hex":hex(&value)}),
            Scalar::Vector(value) => serde_json::json!({"kind":"vector","hex":hex(&value)}),
        };
        assert_eq!(
            &actual, expected,
            "{} {} {} {}",
            case["root"], case["sequence"], case["side"], field.name
        );
        types.insert(field.tp);
    }
    assert_eq!(types.len(), 24);
    assert_eq!(cases.len(), 788);
    println!(
        "CANAL_NATIVE_SCALARS {} fields;24 MySQL type codes",
        cases.len()
    );
}
