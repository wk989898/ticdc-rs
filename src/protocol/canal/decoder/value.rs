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
#[path = "value/tests.rs"]
mod tests;
