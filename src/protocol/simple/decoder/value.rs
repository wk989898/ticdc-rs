use super::{schema::Schema, Column, Scalar};
use crate::{open::decoder::DateTime, storage::csv::decoder::value as native};
use anyhow::{bail, ensure, Context, Result};
use serde_json::{Map, Value};

fn source_text(value: &Value) -> String {
    value
        .as_str()
        .map(str::to_owned)
        .unwrap_or_else(|| value.to_string())
}
fn scalar(col: &Value, value: &Value) -> Result<Scalar> {
    if value.is_null() {
        return Ok(Scalar::Null);
    }
    let tp = col["type"]["Tp"].as_u64().context("Simple column type")?;
    let flags = col["type"]["Flag"].as_u64().unwrap_or(0);
    let precision = col["type"]["Decimal"].as_i64().unwrap_or(0);
    let text = source_text(value);
    Ok(match tp {
        1 | 2 | 3 | 8 | 9 | 13 => {
            if let Some(number) = value["value"].as_i64() {
                Scalar::Unsigned(number as u64)
            } else if flags & 32 != 0 && tp != 13 {
                Scalar::Unsigned(if let Some(n) = value.as_i64() {
                    n as u64
                } else {
                    native::commit(&text)?
                })
            } else {
                Scalar::Signed(text.parse()?)
            }
        }
        4 => Scalar::Float32(if let Some(n) = value.as_f64() {
            n as f32
        } else {
            f32::from_bits(native::parse_float(&text, true)? as u32)
        }),
        5 => Scalar::Float64(if let Some(n) = value.as_f64() {
            n
        } else {
            f64::from_bits(native::parse_float(&text, false)?)
        }),
        7 | 10 | 12 => {
            let text = if tp == 7 {
                value["value"].as_str().context("Simple timestamp value")?
            } else {
                &text
            };
            let [year, month, day, hour, minute, second, micro] =
                native::parse_datetime(text, tp as u8, precision)?;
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
        11 => Scalar::DurationMicros(native::parse_duration(&text, precision)?),
        15 | 253 | 254 | 249..=252 => Scalar::Bytes(if flags & 128 != 0 {
            native::parse_base64(text.as_bytes())?
        } else {
            text.into_bytes()
        }),
        16 => Scalar::Bit(native::commit(&text)?),
        245 => Scalar::Json(crate::open::decoder::binary_json::parse(&text)?),
        246 => Scalar::Decimal(native::parse_decimal(&text)?),
        247 | 248 => {
            let number = if let Some(n) = value.as_i64() {
                n as u64
            } else {
                native::commit(&text)?
            };
            let count = col["type"]["Elems"].as_array().map_or(0, Vec::len);
            if tp == 247 {
                ensure!(number <= count as u64, "invalid Simple ENUM ordinal");
                Scalar::Enum(number)
            } else {
                ensure!(
                    count >= 64 || number >> count == 0,
                    "invalid Simple SET ordinal"
                );
                Scalar::Set(number)
            }
        }
        225 => Scalar::Vector(crate::vector::encode(&text)?),
        6 => Scalar::Null,
        other => bail!("unsupported Simple MySQL type {other}"),
    })
}
pub(super) fn columns(schema: &Schema, data: Option<&Map<String, Value>>) -> Result<Vec<Column>> {
    schema.native["cols"]
        .as_array()
        .into_iter()
        .flatten()
        .map(|col| {
            let name = col["name"]["O"].as_str().context("Simple column name")?;
            let flags = col["type"]["Flag"].as_u64().unwrap_or(0);
            Ok(Column {
                name: name.into(),
                mysql_type: col["type"]["Tp"].as_u64().context("Simple column type")?,
                flags,
                handle_key: flags & 2 != 0,
                value: scalar(col, data.and_then(|d| d.get(name)).unwrap_or(&Value::Null))?,
            })
        })
        .collect()
}
fn time_text(value: &DateTime, date: bool, precision: usize) -> String {
    let mut text = format!("{:04}-{:02}-{:02}", value.year, value.month, value.day);
    if !date {
        text.push_str(&format!(
            " {:02}:{:02}:{:02}",
            value.hour, value.minute, value.second
        ));
        if precision > 0 {
            text.push('.');
            text.push_str(&format!("{:06}", value.micro)[..precision.min(6)]);
        }
    }
    text
}
pub(super) fn checksum(columns: &[Column], metadata: &Schema) -> Result<u32> {
    checksum_native(columns, &metadata.native)
}
pub(crate) fn checksum_native(columns: &[Column], metadata: &Value) -> Result<u32> {
    let crc = crc::Crc::<u32>::new(&crc::CRC_32_ISO_HDLC);
    let mut digest = crc.digest();
    for (i, col) in columns.iter().enumerate() {
        let precision = metadata["cols"][i]["type"]["Decimal"].as_u64().unwrap_or(0) as usize;
        let number = match &col.value {
            Scalar::Null => continue,
            Scalar::Signed(n) => Some(*n as u64),
            Scalar::Unsigned(n) | Scalar::Bit(n) | Scalar::Enum(n) | Scalar::Set(n) => Some(*n),
            Scalar::Float32(n) => Some(if n.is_finite() {
                f64::from(*n).to_bits()
            } else {
                0
            }),
            Scalar::Float64(n) => Some(if n.is_finite() { n.to_bits() } else { 0 }),
            _ => None,
        };
        if let Some(number) = number {
            digest.update(&number.to_le_bytes());
            continue;
        }
        let bytes = match &col.value {
            Scalar::Bytes(bytes) => bytes.clone(),
            Scalar::Decimal(text) => text.as_bytes().to_vec(),
            Scalar::DateTime(time) => time_text(time, col.mysql_type == 10, precision).into_bytes(),
            Scalar::DurationMicros(value) => {
                let absolute = value.unsigned_abs();
                let seconds = absolute / 1_000_000;
                let mut text = format!(
                    "{}{:02}:{:02}:{:02}",
                    if *value < 0 { "-" } else { "" },
                    seconds / 3600,
                    seconds / 60 % 60,
                    seconds % 60
                );
                if precision > 0 {
                    text.push('.');
                    text.push_str(&format!("{:06}", absolute % 1_000_000)[..precision.min(6)]);
                }
                text.into_bytes()
            }
            Scalar::Json(bytes) => crate::json::checksum_text(bytes)?.into_bytes(),
            Scalar::Vector(bytes) => crate::vector::decode(bytes, None)?.into_bytes(),
            _ => unreachable!(),
        };
        digest.update(&u32::try_from(bytes.len())?.to_le_bytes());
        digest.update(&bytes);
    }
    Ok(digest.finalize())
}
