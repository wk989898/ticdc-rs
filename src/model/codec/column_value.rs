//! Native chunk column values, before SQL quoting or JSON transport projection.
use super::{decimal, sint, temporal, uint, Column};
use anyhow::{ensure, Context, Result};

#[cfg(test)]
#[path = "column_value/original_tests.rs"]
mod original_tests;

#[derive(Debug, PartialEq)]
pub(crate) enum ColumnValue {
    Null,
    Signed(i64),
    Unsigned(u64),
    Float(f32),
    Double(f64),
    Text(Vec<u8>),
    Bytes(Vec<u8>),
}

impl ColumnValue {
    pub(crate) fn extracted(self) -> Self {
        match self {
            Self::Float(value) if !value.is_finite() => {
                log::warn!("the value is invalid in column: {value}");
                Self::Float(0.0)
            }
            Self::Double(value) if !value.is_finite() => {
                log::warn!("the value is invalid in column: {value}");
                Self::Double(0.0)
            }
            value => value,
        }
    }
}

pub(super) fn packed_float(raw: &[u8]) -> Result<f64> {
    ensure!(raw.len() == 8, "invalid float length");
    let bits = u64::from_be_bytes(raw.try_into()?);
    Ok(f64::from_bits(if bits & (1 << 63) != 0 {
        bits & !(1 << 63)
    } else {
        !bits
    }))
}

impl Column {
    /// Mirrors common.ExtractColVal, including its result width and byte kind.
    pub(crate) fn extract_col_value(&self, raw: Option<&[u8]>) -> Result<ColumnValue> {
        let Some(raw) = raw else {
            return Ok(ColumnValue::Null);
        };
        let text = |text: String| Ok(ColumnValue::Text(text.into_bytes()));
        match self.tp {
            13 => Ok(ColumnValue::Signed(sint(raw)?)),
            1 | 2 | 3 | 8 | 9 if self.flag & 32 == 0 => Ok(ColumnValue::Signed(sint(raw)?)),
            1 | 2 | 3 | 8 | 9 | 16 | 247 | 248 => Ok(ColumnValue::Unsigned(uint(raw)?)),
            4 => Ok(ColumnValue::Float(packed_float(raw)? as f32).extracted()),
            5 => Ok(ColumnValue::Double(packed_float(raw)?).extracted()),
            7 | 10 | 11 | 12 | 14 => {
                // Partial ColumnInfo in native helper calls can leave Decimal=-1.
                let fsp = if matches!(self.tp, 10 | 14)
                    || self.meta["type"]["Decimal"].as_i64() == Some(-1)
                {
                    0
                } else {
                    self.fsp()?
                };
                let literal = temporal(raw, if self.tp == 14 { 10 } else { self.tp }, fsp)?;
                text(
                    literal
                        .strip_prefix('\'')
                        .and_then(|v| v.strip_suffix('\''))
                        .context("invalid extracted temporal literal")?
                        .to_owned(),
                )
            }
            245 => text(crate::json::checksum_text(raw)?),
            246 => text(decimal(raw)?),
            225 => text(crate::vector::decode(raw, self.vector_dimension()?)?),
            _ => {
                let charset = self.meta["type"]["Charset"].as_str().unwrap_or("");
                if !charset.is_empty() && charset != "binary" {
                    Ok(ColumnValue::Text(raw.to_vec()))
                } else {
                    // Vec::new is a present empty value, preserving Go EmptyBytes.
                    Ok(ColumnValue::Bytes(raw.to_vec()))
                }
            }
        }
    }

    pub(super) fn value_optional(&self, raw: Option<&[u8]>) -> Result<String> {
        // Keep binary JSON's typed SQL representation rather than reparse its text.
        if self.tp == 245 {
            if let Some(raw) = raw {
                return crate::json::binary_sql(raw);
            }
        }
        self.value_literal(self.extract_col_value(raw)?)
    }

    pub(super) fn value_literal(&self, value: ColumnValue) -> Result<String> {
        Ok(match value {
            ColumnValue::Null => "NULL".into(),
            ColumnValue::Signed(value) => value.to_string(),
            ColumnValue::Unsigned(value) => value.to_string(),
            ColumnValue::Float(value) => format!("{:e}", f64::from(value)),
            ColumnValue::Double(value) => format!("{value:e}"),
            ColumnValue::Text(bytes) if matches!(self.tp, 7 | 10 | 11 | 12 | 14 | 225) => {
                format!("'{}'", String::from_utf8(bytes)?)
            }
            ColumnValue::Text(bytes) if self.tp == 246 => String::from_utf8(bytes)?,
            ColumnValue::Text(bytes) | ColumnValue::Bytes(bytes) => super::hex_literal(&bytes),
        })
    }
}
