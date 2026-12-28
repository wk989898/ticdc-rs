use super::{
    schema::{Field, Plan},
    Checksum,
};
use anyhow::{ensure, Context, Result};
use base64::{engine::general_purpose::STANDARD, Engine};
use serde_json::Value;

pub(super) struct Writer(pub(super) Vec<u8>);
impl Writer {
    pub(super) fn long(&mut self, value: i64) {
        let mut n = ((value as u64) << 1) ^ ((value >> 63) as u64);
        while n >= 128 {
            self.0.push(n as u8 | 128);
            n >>= 7;
        }
        self.0.push(n as u8);
    }
    pub(super) fn bytes(&mut self, bytes: &[u8]) {
        self.long(bytes.len() as i64);
        self.0.extend_from_slice(bytes);
    }
    pub(super) fn string(&mut self, text: &str) {
        self.bytes(text.as_bytes());
    }
    fn field(&mut self, field: &Field, value: &Value) -> Result<()> {
        if field.nullable {
            self.long(i64::from(value.is_null() != field.null_first));
        }
        if value.is_null() {
            ensure!(field.nullable, "null in nonnullable Avro column");
            return Ok(());
        }
        let text = || {
            value
                .as_str()
                .map(str::to_owned)
                .unwrap_or_else(|| value.to_string())
        };
        match field.kind.as_str() {
            "int" => self.long(text().parse::<i64>()? as i32 as i64),
            "long" => self.long(if field.flag & 32 != 0 {
                text().parse::<u64>()? as i64
            } else {
                text().parse::<i64>()?
            }),
            "float" => self.0.extend(text().parse::<f32>()?.to_le_bytes()),
            "double" => self.0.extend(text().parse::<f64>()?.to_le_bytes()),
            "decimal" => self.bytes(&decimal(&text(), field.scale)?),
            _ => {
                let bytes = match field.tp {
                    16 => {
                        let n = text().parse::<u64>()?;
                        ensure!(field.length <= 64, "Avro BIT width exceeds 64");
                        n.to_be_bytes()[8 - field.length.div_ceil(8)..].to_vec()
                    }
                    249..=252 => STANDARD.decode(value.as_str().context("Avro BLOB value")?)?,
                    15 | 253 | 254 if field.flag & 128 != 0 => value
                        .as_str()
                        .context("Avro binary value")?
                        .split("\\x")
                        .skip(1)
                        .map(|b| u8::from_str_radix(b, 16))
                        .collect::<std::result::Result<Vec<_>, _>>()?,
                    247 => {
                        let n = text().parse::<usize>()?;
                        if n == 0 {
                            Vec::new()
                        } else {
                            field
                                .elements
                                .get(n - 1)
                                .context("invalid Avro enum ordinal")?
                                .as_bytes()
                                .to_vec()
                        }
                    }
                    248 => {
                        let n = text().parse::<u64>()?;
                        ensure!(
                            field.elements.len() == 64 || n >> field.elements.len() == 0,
                            "invalid Avro set ordinal"
                        );
                        field
                            .elements
                            .iter()
                            .enumerate()
                            .filter(|(i, _)| n & (1u64 << i) != 0)
                            .map(|(_, s)| s.as_str())
                            .collect::<Vec<_>>()
                            .join(",")
                            .into_bytes()
                    }
                    245 => {
                        crate::json::checksum_from_text(value.as_str().context("Avro JSON value")?)?
                            .into_bytes()
                    }
                    _ => text().into_bytes(),
                };
                self.bytes(&bytes);
            }
        }
        Ok(())
    }
}
impl Plan {
    fn write_columns(&self, out: &mut Writer, values: &[Value]) -> Result<()> {
        for field in &self.fields {
            out.field(
                field,
                values
                    .get(field.index)
                    .context("Avro column count mismatch")?,
            )?;
        }
        Ok(())
    }
    pub fn encode(
        &self,
        after: Option<&[Value]>,
        before: Option<&[Value]>,
        ts: u64,
        checksum: Option<&Checksum>,
    ) -> Result<Vec<u8>> {
        let mut out = Writer(Vec::new());
        self.write_columns(&mut out, after.or(before).context("Avro row has no data")?)?;
        if self.include_before_value {
            out.long(i64::from(before.is_some()));
            if let Some(values) = before {
                self.write_columns(&mut out, values)?;
            }
        }
        if self.extension || self.include_before_value {
            out.string(match (after, before) {
                (None, _) => "d",
                (_, Some(_)) => "u",
                _ => "c",
            });
        }
        if self.extension {
            out.long(ts as i64);
            out.long((ts >> 18) as i64);
            if self.checksum {
                let value = checksum.map(|c| {
                    if after.is_some() {
                        c.current
                    } else {
                        c.previous
                    }
                });
                out.string(&value.map(|v| v.to_string()).unwrap_or_default());
                out.0.push(u8::from(checksum.is_some_and(|c| c.corrupted)));
                out.long(checksum.map_or(0, |c| i64::from(c.version)));
            }
        }
        Ok(out.0)
    }
}
// TiDB DECIMAL has at most 65 digits. Base-256 arithmetic preserves every digit
// without converting through floating point or a bounded machine integer.
pub(super) fn decimal(text: &str, scale: usize) -> Result<Vec<u8>> {
    let negative = text.starts_with('-');
    let text = text.trim_start_matches(['-', '+']);
    let (integer, fraction) = text.split_once('.').unwrap_or((text, ""));
    ensure!(
        integer.len() + fraction.len() <= 67 && scale <= 65 && fraction.len() <= scale,
        "invalid Avro decimal scale"
    );
    let mut bytes = vec![0u8];
    for digit in integer
        .bytes()
        .chain(fraction.bytes())
        .chain(std::iter::repeat_n(b'0', scale - fraction.len()))
    {
        ensure!(digit.is_ascii_digit(), "invalid Avro decimal digit");
        let mut carry = u16::from(digit - b'0');
        for byte in bytes.iter_mut().rev() {
            let n = u16::from(*byte) * 10 + carry;
            *byte = n as u8;
            carry = n >> 8;
        }
        if carry != 0 {
            bytes.insert(0, carry as u8);
        }
    }
    if bytes[0] & 128 != 0 {
        bytes.insert(0, 0);
    }
    if negative && bytes.iter().any(|b| *b != 0) {
        let mut carry = 1u16;
        for byte in bytes.iter_mut().rev() {
            let n = u16::from(!*byte) + carry;
            *byte = n as u8;
            carry = n >> 8;
        }
        if bytes.len() > 1 && bytes[0] == 255 && bytes[1] & 128 != 0 {
            bytes.remove(0);
        }
    }
    Ok(bytes)
}
