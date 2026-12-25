//! The MessagePack subset used by TiCDC redo v2. Float width and binary values
//! are retained because the reference decoder distinguishes float32 and float64.
use anyhow::{bail, ensure, Context, Result};
#[derive(Clone, Debug, PartialEq)]
pub enum Value {
    Nil,
    Bool(bool),
    UInt(u64),
    Int(i64),
    F32(f32),
    F64(f64),
    String(String),
    // Source strings can contain arbitrary bytes while retaining a string tag.
    RawString(Vec<u8>),
    Binary(Vec<u8>),
    Array(Vec<Value>),
    Map(Vec<(Value, Value)>),
}
impl Value {
    pub fn map(fields: impl IntoIterator<Item = (&'static str, Value)>) -> Self {
        Self::Map(
            fields
                .into_iter()
                .map(|(k, v)| (Self::String(k.into()), v))
                .collect(),
        )
    }
    pub fn get(&self, key: &str) -> &Self {
        match self {
            Self::Map(items) => items
                .iter()
                .find(|(k, _)| matches!(k,Self::String(s)if s==key))
                .map(|(_, v)| v)
                .unwrap_or(&Self::Nil),
            _ => &Self::Nil,
        }
    }
    pub fn from_string_bytes(bytes: Vec<u8>) -> Self {
        match String::from_utf8(bytes) {
            Ok(text) => Self::String(text),
            Err(error) => Self::RawString(error.into_bytes()),
        }
    }
    #[cfg(test)]
    pub fn string_bytes(&self) -> Result<&[u8]> {
        match self {
            Self::String(text) => Ok(text.as_bytes()),
            Self::RawString(bytes) => Ok(bytes),
            _ => bail!("expected MessagePack string bytes"),
        }
    }
    pub fn text(&self) -> Result<&str> {
        match self {
            Self::String(s) => Ok(s),
            _ => bail!("expected MessagePack string"),
        }
    }
    pub fn uint(&self) -> Result<u64> {
        match self {
            Self::UInt(n) => Ok(*n),
            Self::Int(n) if *n >= 0 => Ok(*n as u64),
            _ => bail!("expected unsigned MessagePack integer"),
        }
    }
    pub fn int(&self) -> Result<i64> {
        match self {
            Self::Int(n) => Ok(*n),
            Self::UInt(n) => Ok((*n).try_into()?),
            _ => bail!("expected MessagePack integer"),
        }
    }
    pub fn array(&self) -> Result<&[Value]> {
        match self {
            Self::Array(v) => Ok(v),
            _ => bail!("expected MessagePack array"),
        }
    }
    pub fn is_nil(&self) -> bool {
        matches!(self, Self::Nil)
    }
    pub fn json(value: &serde_json::Value) -> Self {
        match value {
            serde_json::Value::Null => Self::Nil,
            serde_json::Value::Bool(b) => Self::Bool(*b),
            serde_json::Value::String(s) => Self::String(s.clone()),
            serde_json::Value::Number(n) => {
                if let Some(n) = n.as_u64() {
                    Self::UInt(n)
                } else if let Some(n) = n.as_i64() {
                    Self::Int(n)
                } else {
                    Self::F64(n.as_f64().unwrap())
                }
            }
            serde_json::Value::Array(v) => Self::Array(v.iter().map(Self::json).collect()),
            serde_json::Value::Object(m) => Self::Map(
                m.iter()
                    .map(|(k, v)| (Self::String(k.clone()), Self::json(v)))
                    .collect(),
            ),
        }
    }
    pub fn encode(&self, out: &mut Vec<u8>) -> Result<()> {
        match self {
            Self::Nil => out.push(0xc0),
            Self::Bool(v) => out.push(if *v { 0xc3 } else { 0xc2 }),
            Self::UInt(n) => {
                if *n <= 127 {
                    out.push(*n as u8)
                } else if let Ok(v) = u8::try_from(*n) {
                    out.extend([0xcc, v]);
                } else if let Ok(v) = u16::try_from(*n) {
                    out.push(0xcd);
                    out.extend(v.to_be_bytes());
                } else if let Ok(v) = u32::try_from(*n) {
                    out.push(0xce);
                    out.extend(v.to_be_bytes());
                } else {
                    out.push(0xcf);
                    out.extend(n.to_be_bytes());
                }
            }
            Self::Int(n) => {
                if (-32..=127).contains(n) {
                    out.push(*n as u8);
                } else if let Ok(v) = i8::try_from(*n) {
                    out.extend([0xd0, v as u8]);
                } else if let Ok(v) = i16::try_from(*n) {
                    out.push(0xd1);
                    out.extend(v.to_be_bytes());
                } else if let Ok(v) = i32::try_from(*n) {
                    out.push(0xd2);
                    out.extend(v.to_be_bytes());
                } else {
                    out.push(0xd3);
                    out.extend(n.to_be_bytes());
                }
            }
            Self::F32(n) => {
                ensure!(n.is_finite(), "non-finite redo float");
                out.push(0xca);
                out.extend(n.to_bits().to_be_bytes());
            }
            Self::F64(n) => {
                ensure!(n.is_finite(), "non-finite redo double");
                out.push(0xcb);
                out.extend(n.to_bits().to_be_bytes());
            }
            Self::String(s) => {
                length(out, s.len(), 0xa0, 31, [0xd9, 0xda, 0xdb])?;
                out.extend(s.as_bytes());
            }
            Self::RawString(bytes) => {
                length(out, bytes.len(), 0xa0, 31, [0xd9, 0xda, 0xdb])?;
                out.extend(bytes);
            }
            Self::Binary(v) => {
                length(out, v.len(), 0, 0, [0xc4, 0xc5, 0xc6])?;
                out.extend(v);
            }
            Self::Array(v) => {
                collection(out, v.len(), 0x90, 0xdc, 0xdd)?;
                for value in v {
                    value.encode(out)?;
                }
            }
            Self::Map(v) => {
                collection(out, v.len(), 0x80, 0xde, 0xdf)?;
                for (k, v) in v {
                    k.encode(out)?;
                    v.encode(out)?;
                }
            }
        }
        Ok(())
    }
}
fn length(out: &mut Vec<u8>, n: usize, fix: u8, limit: usize, markers: [u8; 3]) -> Result<()> {
    if fix != 0 && n <= limit {
        out.push(fix | n as u8);
    } else if let Ok(n) = u8::try_from(n) {
        out.extend([markers[0], n]);
    } else if let Ok(n) = u16::try_from(n) {
        out.push(markers[1]);
        out.extend(n.to_be_bytes());
    } else {
        out.push(markers[2]);
        out.extend(u32::try_from(n)?.to_be_bytes());
    }
    Ok(())
}
fn collection(out: &mut Vec<u8>, n: usize, fix: u8, medium: u8, large: u8) -> Result<()> {
    if n < 16 {
        out.push(fix | n as u8);
    } else if let Ok(n) = u16::try_from(n) {
        out.push(medium);
        out.extend(n.to_be_bytes());
    } else {
        out.push(large);
        out.extend(u32::try_from(n)?.to_be_bytes());
    }
    Ok(())
}
struct Decoder<'a> {
    raw: &'a [u8],
    items: usize,
}
impl<'a> Decoder<'a> {
    fn take(&mut self, n: usize) -> Result<&'a [u8]> {
        ensure!(n <= self.raw.len(), "truncated MessagePack payload");
        let (head, tail) = self.raw.split_at(n);
        self.raw = tail;
        Ok(head)
    }
    fn number(&mut self, n: usize) -> Result<u64> {
        let mut bytes = [0; 8];
        bytes[8 - n..].copy_from_slice(self.take(n)?);
        Ok(u64::from_be_bytes(bytes))
    }
    fn string(&mut self, n: usize) -> Result<Value> {
        Ok(Value::from_string_bytes(self.take(n)?.to_vec()))
    }
    fn values(&mut self, n: usize, depth: usize, map: bool) -> Result<Value> {
        ensure!(
            n <= 1_000_000 && n <= self.raw.len(),
            "invalid MessagePack collection length"
        );
        if map {
            let mut values = Vec::with_capacity(n.min(4096));
            for _ in 0..n {
                values.push((self.value(depth + 1)?, self.value(depth + 1)?));
            }
            Ok(Value::Map(values))
        } else {
            let mut values = Vec::with_capacity(n.min(4096));
            for _ in 0..n {
                values.push(self.value(depth + 1)?);
            }
            Ok(Value::Array(values))
        }
    }
    fn value(&mut self, depth: usize) -> Result<Value> {
        ensure!(
            depth <= 128 && self.items < 2_000_000,
            "redo MessagePack nesting/item limit exceeded"
        );
        self.items += 1;
        let marker = self.take(1)?[0];
        Ok(match marker {
            0x00..=0x7f => Value::UInt(marker as u64),
            0xe0..=0xff => Value::Int(marker as i8 as i64),
            0xc0 => Value::Nil,
            0xc2 => Value::Bool(false),
            0xc3 => Value::Bool(true),
            0xcc => Value::UInt(self.number(1)?),
            0xcd => Value::UInt(self.number(2)?),
            0xce => Value::UInt(self.number(4)?),
            0xcf => Value::UInt(self.number(8)?),
            0xd0 => Value::Int(self.number(1)? as i8 as i64),
            0xd1 => Value::Int(self.number(2)? as i16 as i64),
            0xd2 => Value::Int(self.number(4)? as i32 as i64),
            0xd3 => Value::Int(self.number(8)? as i64),
            0xca => {
                let f = f32::from_bits(self.number(4)? as u32);
                ensure!(f.is_finite(), "non-finite redo float");
                Value::F32(f)
            }
            0xcb => {
                let f = f64::from_bits(self.number(8)?);
                ensure!(f.is_finite(), "non-finite redo double");
                Value::F64(f)
            }
            0xa0..=0xbf => self.string((marker & 31) as usize)?,
            0xd9..=0xdb => {
                let n = self.number(1 << (marker - 0xd9))? as usize;
                self.string(n)?
            }
            0xc4..=0xc6 => {
                let n = self.number(1 << (marker - 0xc4))? as usize;
                Value::Binary(self.take(n)?.to_vec())
            }
            0x90..=0x9f => self.values((marker & 15) as usize, depth, false)?,
            0x80..=0x8f => self.values((marker & 15) as usize, depth, true)?,
            0xdc | 0xdd => {
                let n = self.number(if marker == 0xdc { 2 } else { 4 })? as usize;
                self.values(n, depth, false)?
            }
            0xde | 0xdf => {
                let n = self.number(if marker == 0xde { 2 } else { 4 })? as usize;
                self.values(n, depth, true)?
            }
            _ => bail!("unsupported MessagePack marker {marker:#x}"),
        })
    }
}
pub fn decode(raw: &[u8]) -> Result<Value> {
    let mut decoder = Decoder { raw, items: 0 };
    let value = decoder.value(0).context("decode redo MessagePack")?;
    ensure!(decoder.raw.is_empty(), "trailing MessagePack bytes");
    Ok(value)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn preserves_interface_types_and_rejects_truncated_or_hostile_inputs() {
        let value = Value::map([(
            "values",
            Value::Array(vec![
                Value::UInt(u64::MAX),
                Value::Int(i64::MIN),
                Value::F32(0.1),
                Value::F64(5e-324),
                Value::Binary(vec![0, 255, 39, 92]),
                Value::Binary(vec![]),
                Value::String("中文".into()),
                Value::from_string_bytes(vec![0xff, 0x00, 0x80]),
                Value::Nil,
            ]),
        )]);
        let mut bytes = Vec::new();
        value.encode(&mut bytes).unwrap();
        assert_eq!(decode(&bytes).unwrap(), value);
        for end in 0..bytes.len() {
            assert!(decode(&bytes[..end]).is_err());
        }
        for raw in [
            &[0xdd, 255, 255, 255, 255][..],
            &[0xdb, 255, 255, 255, 255],
            &[0xc1],
            &[0xc0, 0xc0],
        ] {
            assert!(decode(raw).is_err());
        }
    }
}
