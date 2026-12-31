use super::{Column, Datum, Scalar};
use crate::compat::collections::BTreeMap;
use crate::{open::decoder::DateTime, storage::csv::decoder::value as native};
use anyhow::{bail, ensure, Context, Result};
use serde_json::{json, Value};

fn text(value: &Datum) -> Result<&str> {
    if let Datum::String(s) = value {
        Ok(s)
    } else {
        bail!("Avro column is not a string")
    }
}
fn scalar(value: &Datum, tp: u64, unsigned: bool, field: &Value, holder: &Value) -> Result<Scalar> {
    if *value == Datum::Null {
        return Ok(Scalar::Null);
    }
    Ok(match tp {
        3 | 8 | 13 => {
            let number = match value {
                Datum::Int(n) => i64::from(*n),
                Datum::Long(n) => *n,
                Datum::String(s) => native::commit(s)? as i64,
                _ => bail!("invalid Avro integer"),
            };
            if unsigned && tp != 13 {
                Scalar::Unsigned(number as u64)
            } else {
                Scalar::Signed(number)
            }
        }
        4 => {
            let Datum::Float(n) = value else {
                bail!("invalid Avro float")
            };
            Scalar::Float32(*n)
        }
        5 => {
            let Datum::Double(n) = value else {
                bail!("invalid Avro double")
            };
            Scalar::Float64(*n)
        }
        15 | 251 => Scalar::Bytes(match value {
            Datum::Bytes(bytes) => bytes.clone(),
            Datum::String(s) => s.as_bytes().to_vec(),
            _ => bail!("invalid Avro bytes column"),
        }),
        16 => {
            let Datum::Bytes(bytes) = value else {
                bail!("invalid Avro BIT")
            };
            ensure!(bytes.len() <= 8, "Avro BIT exceeds 64 bits");
            let mut full = [0; 8];
            full[8 - bytes.len()..].copy_from_slice(bytes);
            Scalar::Bit(u64::from_be_bytes(full))
        }
        246 => {
            let decimal = match value {
                Datum::String(s) => s.clone(),
                Datum::Bytes(bytes) => {
                    let kind = field["type"]
                        .as_array()
                        .and_then(|a| a.iter().find(|v| v.is_object()))
                        .unwrap_or(&field["type"]);
                    let scale =
                        usize::try_from(kind["scale"].as_u64().context("Avro decimal scale")?)?;
                    // The pinned consumer converts goavro's big.Rat through
                    // Float64 before constructing a TiDB decimal.
                    let exact = super::super::datum::decimal(bytes, scale)?;
                    exact.parse::<f64>()?.to_string()
                }
                _ => bail!("invalid Avro decimal"),
            };
            Scalar::Decimal(native::parse_decimal(&decimal)?)
        }
        7 | 10 | 12 => {
            let [year, month, day, hour, minute, second, micro] =
                native::parse_datetime(text(value)?, tp as u8, 6)?;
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
        11 => Scalar::DurationMicros(native::parse_duration(text(value)?, 6)?),
        247 | 248 => {
            let elements = holder["allowed"]
                .as_str()
                .context("Avro ENUM/SET labels")?
                .split(',')
                .collect::<Vec<_>>();
            let metadata = json!({"type":{"Tp":tp,"Flag":0,"Collate":"","Elems":elements}});
            native::scalar(&metadata, Some(text(value)?.as_bytes()), "base64")?
        }
        245 => Scalar::Json(crate::open::decoder::binary_json::parse(text(value)?)?),
        225 => Scalar::Vector(crate::vector::encode(text(value)?)?),
        _ => bail!("unsupported Avro MySQL type {tp}"),
    })
}
pub(super) fn columns(
    schema: &Value,
    values: &BTreeMap<String, Datum>,
    key: &BTreeMap<String, Datum>,
) -> Result<Vec<Column>> {
    let mut columns = Vec::new();
    for field in schema["fields"].as_array().context("Avro schema fields")? {
        let name = field["name"].as_str().context("Avro column name")?;
        if matches!(name, "_tidb_op" | "_ticdc_before") {
            break;
        }
        let holder = super::metadata::holder(field)?;
        let kind = holder["tidb_type"]
            .as_str()
            .context("Avro TiDB type name")?;
        let tp = super::metadata::mysql_type(kind)?;
        let unsigned = kind.contains("UNSIGNED");
        columns.push(Column {
            name: name.into(),
            mysql_type: tp,
            flags: if unsigned { 32 } else { 0 },
            handle_key: key.contains_key(name),
            value: scalar(
                values.get(name).context("Avro column value is missing")?,
                tp,
                unsigned,
                field,
                holder,
            )?,
        });
    }
    Ok(columns)
}
