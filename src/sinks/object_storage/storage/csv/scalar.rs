//! Retain native scalar types until the CSV formatter consumes the value.
use super::*;

#[derive(Debug, PartialEq)]
pub(super) enum Scalar {
    Null,
    Signed(i64),
    Unsigned(u64),
    Float32(f32),
    Float64(f64),
    Text(String),
}

impl Config {
    pub(super) fn scalar(&self, col: &Column, value: &Value, meta: &Value) -> Result<Scalar> {
        if value.is_null() {
            return Ok(Scalar::Null);
        }
        if matches!(col.tp, 15 | 253 | 254 | 249..=252) {
            let text = value.as_str().context("invalid string wire value")?;
            let bytes = if matches!(col.tp, 249..=252) {
                STANDARD.decode(text)?
            } else if col.flag & 128 != 0 {
                ensure!(text.len() % 4 == 0, "invalid binary wire value");
                text.as_bytes()
                    .chunks_exact(4)
                    .map(|b| {
                        ensure!(&b[..2] == b"\\x", "invalid binary escape");
                        Ok(u8::from_str_radix(std::str::from_utf8(&b[2..])?, 16)?)
                    })
                    .collect::<Result<Vec<_>>>()?
            } else {
                text.as_bytes().to_vec()
            };
            return Ok(Scalar::Text(if col.flag & 128 != 0 {
                if self.binary_encoding_method == "hex" {
                    bytes.iter().map(|b| format!("{b:02x}")).collect()
                } else {
                    STANDARD.encode(bytes)
                }
            } else {
                String::from_utf8(bytes)?
            }));
        }
        if matches!(col.tp, 247 | 248) {
            let n = value.as_u64().context("invalid ENUM/SET wire value")?;
            let elems = meta["type"]["Elems"]
                .as_array()
                .context("missing ENUM/SET elements")?;
            let name = if col.tp == 247 {
                if n == 0 {
                    String::new()
                } else {
                    elems
                        .get(n as usize - 1)
                        .and_then(Value::as_str)
                        .context("ENUM value out of range")?
                        .to_string()
                }
            } else {
                elems
                    .iter()
                    .enumerate()
                    .filter(|(i, _)| n & (1u64 << i) != 0)
                    .map(|(_, v)| v.as_str().context("invalid SET element"))
                    .collect::<Result<Vec<_>>>()?
                    .join(",")
            };
            return Ok(Scalar::Text(name));
        }
        if col.tp == 16 || (matches!(col.tp, 1 | 2 | 3 | 8 | 9) && col.flag & 32 != 0) {
            return Ok(Scalar::Unsigned(
                value
                    .as_u64()
                    .context("invalid unsigned integer wire value")?,
            ));
        }
        if matches!(col.tp, 1 | 2 | 3 | 8 | 9 | 13) {
            return Ok(Scalar::Signed(
                value
                    .as_i64()
                    .context("invalid signed integer wire value")?,
            ));
        }
        if matches!(col.tp, 4 | 5) {
            let n = value.as_f64().context("invalid floating wire value")?;
            return Ok(if col.tp == 4 {
                Scalar::Float32(n as f32)
            } else {
                Scalar::Float64(n)
            });
        }
        let text = value
            .as_str()
            .context("invalid decimal/temporal/JSON wire value")?;
        Ok(Scalar::Text(if col.tp == 245 {
            crate::json::checksum_from_text(text)?
        } else {
            text.to_owned()
        }))
    }
}
