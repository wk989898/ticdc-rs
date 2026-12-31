//! Canal scalar text uses MySQL flags and column precision from the cached schema.
use super::schema::Field;
use crate::open::decoder::{DateTime, Scalar};
use crate::storage::csv::decoder::value as native;
use anyhow::{bail, ensure, Context, Result};
use serde_json::Value;

pub(super) fn parse(field: &Field, value: &Value) -> Result<Scalar> {
    if value.is_null() {
        return Ok(Scalar::Null);
    }
    let text = value.as_str().context("Canal scalar must be a string")?;
    if field.flags & 128 != 0 {
        let bytes = text
            .chars()
            .map(|ch| u8::try_from(u32::from(ch)).context("invalid Canal ISO-8859-1 byte"))
            .collect::<Result<Vec<_>>>()?;
        return Ok(Scalar::Bytes(bytes));
    }
    Ok(match field.tp {
        1 | 2 | 3 | 8 | 9 if field.flags & 32 != 0 => Scalar::Unsigned(native::commit(text)?),
        1 | 2 | 3 | 8 | 9 | 13 => Scalar::Signed(text.parse()?),
        4 => Scalar::Float32(f32::from_bits(native::parse_float(text, true)? as u32)),
        5 => Scalar::Float64(f64::from_bits(native::parse_float(text, false)?)),
        15 | 253 | 254 | 249..=252 => Scalar::Bytes(text.as_bytes().to_vec()),
        246 => Scalar::Decimal(native::parse_decimal(text)?),
        7 | 10 | 12 => {
            let [year, month, day, hour, minute, second, micro] =
                native::parse_datetime(text, field.tp, field.fraction)?;
            Scalar::DateTime(DateTime {
                year: year as u16,
                month: month as u8,
                day: day as u8,
                hour: hour as u8,
                minute: minute as u8,
                second: second as u8,
                micro,
            })
        }
        11 => Scalar::DurationMicros(native::parse_duration(text, field.fraction)?),
        247 => Scalar::Enum(native::commit(text)?),
        248 => Scalar::Set(native::commit(text)?),
        16 => {
            let number = native::commit(text)?;
            let bytes = field
                .length
                .checked_add(7)
                .context("Canal BIT width overflow")?
                >> 3;
            ensure!(
                bytes == -1 || (1..=8).contains(&bytes),
                "invalid Canal BIT width"
            );
            Scalar::Bit(if bytes == -1 || bytes == 8 {
                number
            } else {
                number & ((1u64 << (bytes * 8)) - 1)
            })
        }
        245 => Scalar::Json(crate::open::decoder::binary_json::parse(text)?),
        225 => Scalar::Vector(crate::vector::encode(text)?),
        other => bail!("unsupported Canal MySQL type {other}"),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn hex(bytes: &[u8]) -> String {
        bytes.iter().map(|b| format!("{b:02x}")).collect()
    }

    #[test]
    fn original_canal_scalar_text_matches_materialized_native_fields() {
        let cases: Vec<Value> = serde_json::from_str(include_str!(
            "../../../../tests/fixtures/canal-scalar-native.json"
        ))
        .unwrap();
        let mut types = crate::compat::collections::BTreeSet::new();
        for case in &cases {
            let ft = &case["field"];
            let field = Field {
                name: case["name"].as_str().unwrap().into(),
                tp: ft["Tp"].as_u64().unwrap() as u8,
                flags: ft["Flag"].as_u64().unwrap(),
                length: ft["Flen"].as_i64().unwrap(),
                fraction: ft["Decimal"].as_i64().unwrap(),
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
                Scalar::Float32(value) => {
                    serde_json::json!({"kind":"float32","bits":value.to_bits()})
                }
                Scalar::Float64(value) => {
                    serde_json::json!({"kind":"float64","bits":value.to_bits()})
                }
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
}
