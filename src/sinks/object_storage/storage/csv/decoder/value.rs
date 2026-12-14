use super::*;
use base64::engine::general_purpose::{GeneralPurpose, GeneralPurposeConfig};
mod collation;
#[cfg(test)]
#[path = "value/collation_boundary_tests.rs"]
mod collation_boundary_tests;
mod decimal;
mod enum_set;
mod float;
mod integer;
mod temporal;

// Go StdEncoding requires padding but accepts nonzero unused trailing bits.
const CSV_BASE64: GeneralPurpose = GeneralPurpose::new(
    &base64::alphabet::STANDARD,
    GeneralPurposeConfig::new().with_decode_allow_trailing_bits(true),
);

pub(crate) fn parse_base64(raw: &[u8]) -> Result<Vec<u8>> {
    Ok(CSV_BASE64.decode(
        raw.iter()
            .copied()
            .filter(|b| !matches!(b, b'\r' | b'\n'))
            .collect::<Vec<_>>(),
    )?)
}

fn unsigned(text: &str, base_zero: bool) -> Result<u64> {
    integer::unsigned(text.as_bytes(), base_zero).map_err(anyhow::Error::msg)
}
pub(crate) fn commit(text: &str) -> Result<u64> {
    unsigned(text, false)
}

// Canal also receives scalar text. Share the native numeric/temporal parsers;
// its binary, ENUM and SET wire representations are handled by that decoder.
pub(crate) fn parse_float(text: &str, single: bool) -> Result<u64> {
    float::bits(text, single).map_err(anyhow::Error::msg)
}
pub(crate) fn parse_decimal(text: &str) -> Result<String> {
    decimal::parse(text).map_err(anyhow::Error::msg)
}
pub(crate) fn timestamp_fsp(text: &str) -> u8 {
    temporal::source_fsp(text)
}
pub(crate) fn parse_datetime(text: &str, tp: u8, precision: i64) -> Result<[u32; 7]> {
    temporal::datetime_with_precision(text, tp, precision).map_err(anyhow::Error::msg)
}
pub(crate) fn parse_duration(text: &str, precision: i64) -> Result<i64> {
    temporal::duration_with_precision(text, precision).map_err(anyhow::Error::msg)
}

fn enum_set(column: &Value, raw: &[u8], set: bool) -> Result<u64> {
    let elems = column["type"]["Elems"]
        .as_array()
        .context("missing CSV ENUM/SET elements")?
        .iter()
        .map(|v| {
            v.as_str()
                .context("invalid CSV ENUM/SET element")
                .map(str::as_bytes)
        })
        .collect::<Result<Vec<_>>>()?;
    enum_set::parse(
        &elems,
        raw,
        column["type"]["Collate"].as_str().unwrap_or(""),
        set,
    )
    .map_err(anyhow::Error::msg)
}

pub(crate) fn scalar(column: &Value, raw: Option<&[u8]>, binary: &str) -> Result<Scalar> {
    let Some(raw) = raw else {
        return Ok(Scalar::Null);
    };
    let tp = column["type"]["Tp"]
        .as_u64()
        .context("missing CSV column type")?;
    let flags = column["type"]["Flag"].as_u64().unwrap_or(0);
    if matches!(tp, 15 | 253 | 254 | 249..=252) {
        let data = if column["type"]["Charset"] == "binary" {
            match binary {
                "base64" => parse_base64(raw)?,
                "hex" => {
                    ensure!(raw.len() % 2 == 0, "invalid CSV hexadecimal length");
                    raw.chunks_exact(2)
                        .map(|pair| Ok(u8::from_str_radix(std::str::from_utf8(pair)?, 16)?))
                        .collect::<Result<Vec<_>>>()?
                }
                other => bail!("unsupported binary encoding method {other}"),
            }
        } else {
            raw.to_vec()
        };
        return Ok(Scalar::Bytes(data));
    }
    if matches!(tp, 247 | 248) {
        let ordinal = enum_set(column, raw, tp == 248)?;
        return Ok(if tp == 248 {
            Scalar::Set(ordinal)
        } else {
            Scalar::Enum(ordinal)
        });
    }
    let text = std::str::from_utf8(raw).context("invalid UTF-8 in CSV scalar")?;
    let value = match tp {
        1 | 2 | 3 | 8 | 9 if flags & 32 != 0 => {
            return Ok(Scalar::Unsigned(unsigned(text, false)?))
        }
        1 | 2 | 3 | 8 | 9 | 13 => return Ok(Scalar::Signed(text.parse()?)),
        4 => {
            return float::bits(text, true)
                .map(|bits| Scalar::Float32(f32::from_bits(bits as u32)))
                .map_err(anyhow::Error::msg)
        }
        5 => {
            return float::bits(text, false)
                .map(|bits| Scalar::Float64(f64::from_bits(bits)))
                .map_err(anyhow::Error::msg)
        }
        6 => return Ok(Scalar::Null),
        7 | 10 | 12 => {
            let [year, month, day, hour, minute, second, micro] =
                temporal::datetime(text, tp as u8).map_err(anyhow::Error::msg)?;
            return Ok(Scalar::DateTime(crate::open::decoder::DateTime {
                year: year as u16,
                month: month as u8,
                day: day as u8,
                hour: hour as u8,
                minute: minute as u8,
                second: second as u8,
                micro,
            }));
        }
        11 => {
            return temporal::duration(text)
                .map(Scalar::DurationMicros)
                .map_err(anyhow::Error::msg)
        }
        16 => return Ok(Scalar::Bit(unsigned(text, false)?)),
        246 => {
            return decimal::parse(text)
                .map(Scalar::Decimal)
                .map_err(anyhow::Error::msg)
        }
        _ => Value::String(text.to_owned()),
    };
    // Share the already native-verified JSON and vector
    // conversion. No Open packet or consumer-local table ID is constructed.
    crate::open::decoder::scalar(tp, 0, &value)
}
