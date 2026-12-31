//! Schema-bound Avro values retain binary data and scalar widths.
use crate::compat::collections::{BTreeMap, BTreeSet};
use anyhow::{bail, ensure, Context, Result};
use serde_json::Value;

#[derive(Clone, Debug, PartialEq)]
pub enum Datum {
    Null,
    Boolean(bool),
    Int(i32),
    Long(i64),
    Float(f32),
    Double(f64),
    Bytes(Vec<u8>),
    String(String),
    Record(BTreeMap<String, Datum>),
    Array(Vec<Datum>),
    Map(BTreeMap<String, Datum>),
}

#[derive(Debug)]
pub struct Codec {
    text: String,
    schema: Value,
    names: BTreeMap<String, Value>,
}
impl Codec {
    pub fn parse(text: &str) -> Result<Self> {
        Self::with_string_null(text, false)
    }
    pub fn with_string_null(text: &str, string_null: bool) -> Result<Self> {
        let schema: Value = serde_json::from_str(text)?;
        let mut result = Self {
            text: text.into(),
            schema,
            names: BTreeMap::new(),
        };
        result.collect(&result.schema.clone(), "", 0)?;
        result.validate(&result.schema, string_null, 0)?;
        Ok(result)
    }
    pub fn schema(&self) -> &Value {
        &self.schema
    }
    pub fn text(&self) -> &str {
        &self.text
    }
    fn collect(&mut self, schema: &Value, namespace: &str, depth: usize) -> Result<()> {
        ensure!(depth <= 64, "Avro schema depth limit exceeded");
        if let Some(branches) = schema.as_array() {
            for branch in branches {
                self.collect(branch, namespace, depth + 1)?;
            }
        } else if let Some(object) = schema.as_object() {
            let kind = object.get("type").and_then(Value::as_str).unwrap_or("");
            let mut next_namespace = namespace.to_owned();
            if matches!(kind, "record" | "enum" | "fixed") {
                let name = schema["name"]
                    .as_str()
                    .context("Avro named type has no name")?;
                let full = if name.contains('.') {
                    name.to_owned()
                } else {
                    let ns = schema["namespace"].as_str().unwrap_or(namespace);
                    if ns.is_empty() {
                        name.into()
                    } else {
                        format!("{ns}.{name}")
                    }
                };
                next_namespace = full
                    .rsplit_once('.')
                    .map_or("", |(prefix, _)| prefix)
                    .into();
                ensure!(
                    self.names.insert(full.clone(), schema.clone()).is_none(),
                    "duplicate Avro named type"
                );
                self.names
                    .entry(name.rsplit('.').next().unwrap_or(name).into())
                    .or_insert_with(|| schema.clone());
            }
            match kind {
                "record" => {
                    for field in schema["fields"].as_array().context("Avro record fields")? {
                        self.collect(&field["type"], &next_namespace, depth + 1)?;
                    }
                }
                "array" => self.collect(&schema["items"], namespace, depth + 1)?,
                "map" => self.collect(&schema["values"], namespace, depth + 1)?,
                _ => {}
            }
        }
        Ok(())
    }
    fn validate(&self, schema: &Value, string_null: bool, depth: usize) -> Result<()> {
        ensure!(depth <= 64, "Avro schema depth limit exceeded");
        if let Some(branches) = schema.as_array() {
            ensure!(!branches.is_empty(), "empty Avro union");
            for branch in branches {
                self.validate(branch, string_null, depth + 1)?;
            }
            return Ok(());
        }
        let schema_kind = kind(schema)?;
        match schema_kind {
            "record" => {
                let mut names = BTreeSet::new();
                for field in schema["fields"].as_array().context("Avro record fields")? {
                    ensure!(
                        names.insert(field["name"].as_str().context("Avro field name")?),
                        "duplicate Avro field name"
                    );
                    self.validate(&field["type"], string_null, depth + 1)?;
                    if let Some(default) = field.get("default") {
                        let first = field["type"]
                            .as_array()
                            .and_then(|v| v.first())
                            .unwrap_or(&field["type"]);
                        let default_null = default.is_null() || string_null && default == "null";
                        ensure!(
                            kind(first)? == "null" || !default_null,
                            "null default in nonnull first Avro branch"
                        );
                        ensure!(
                            kind(first)? != "null" || default_null,
                            "nonnull default in null first Avro branch"
                        );
                    }
                }
            }
            "array" => self.validate(&schema["items"], string_null, depth + 1)?,
            "map" => self.validate(&schema["values"], string_null, depth + 1)?,
            "enum" => {
                ensure!(
                    schema["symbols"].as_array().is_some_and(|v| !v.is_empty()),
                    "empty Avro enum"
                );
            }
            "fixed" => {
                schema["size"].as_u64().context("Avro fixed size")?;
            }
            "null" | "boolean" | "int" | "long" | "float" | "double" | "bytes" | "string" => {}
            name => {
                ensure!(
                    self.names.contains_key(name),
                    "unknown Avro named type {name}"
                );
            }
        }
        Ok(())
    }
    pub fn decode(&self, bytes: &[u8]) -> Result<(Datum, usize)> {
        let mut reader = Reader {
            bytes,
            remaining: bytes.len().saturating_add(1024),
            codec: self,
        };
        let value = reader.value(&self.schema, 0)?;
        Ok((value, bytes.len() - reader.bytes.len()))
    }
}
fn kind(schema: &Value) -> Result<&str> {
    schema
        .as_str()
        .or_else(|| schema["type"].as_str())
        .context("invalid Avro schema type")
}
struct Reader<'a> {
    bytes: &'a [u8],
    remaining: usize,
    codec: &'a Codec,
}
impl Reader<'_> {
    fn take(&mut self, count: usize) -> Result<&[u8]> {
        let result = self.bytes.get(..count).context("truncated Avro value")?;
        self.bytes = &self.bytes[count..];
        Ok(result)
    }
    fn long(&mut self) -> Result<i64> {
        let mut value = 0u64;
        for shift in (0..70).step_by(7) {
            let byte = self.take(1)?[0];
            ensure!(shift < 63 || byte <= 1, "Avro integer overflow");
            value |= u64::from(byte & 127) << shift;
            if byte & 128 == 0 {
                return Ok(((value >> 1) as i64) ^ -((value & 1) as i64));
            }
        }
        bail!("Avro integer overflow")
    }
    fn bytes(&mut self) -> Result<Vec<u8>> {
        let length = usize::try_from(self.long()?).context("negative Avro byte length")?;
        Ok(self.take(length)?.to_vec())
    }
    fn text(&mut self) -> Result<String> {
        Ok(String::from_utf8(self.bytes()?)?)
    }
    fn value(&mut self, schema: &Value, depth: usize) -> Result<Datum> {
        ensure!(
            depth <= 64 && self.remaining > 0,
            "Avro structure limit exceeded"
        );
        self.remaining -= 1;
        if let Some(branches) = schema.as_array() {
            let index = usize::try_from(self.long()?).context("negative Avro union index")?;
            return self.value(
                branches.get(index).context("invalid Avro union index")?,
                depth + 1,
            );
        }
        Ok(match kind(schema)? {
            "null" => Datum::Null,
            "boolean" => {
                let byte = self.take(1)?[0];
                ensure!(byte <= 1, "invalid Avro boolean");
                Datum::Boolean(byte != 0)
            }
            "int" => Datum::Int(i32::try_from(self.long()?).context("Avro int overflow")?),
            "long" => Datum::Long(self.long()?),
            "float" => Datum::Float(f32::from_le_bytes(self.take(4)?.try_into()?)),
            "double" => Datum::Double(f64::from_le_bytes(self.take(8)?.try_into()?)),
            "bytes" => Datum::Bytes(self.bytes()?),
            "string" => Datum::String(self.text()?),
            "fixed" => Datum::Bytes(
                self.take(usize::try_from(
                    schema["size"].as_u64().context("Avro fixed size")?,
                )?)?
                .to_vec(),
            ),
            "enum" => {
                let index = usize::try_from(self.long()?).context("negative Avro enum index")?;
                Datum::String(
                    schema["symbols"]
                        .as_array()
                        .and_then(|s| s.get(index))
                        .and_then(Value::as_str)
                        .context("invalid Avro enum index")?
                        .into(),
                )
            }
            "record" => {
                let mut values = BTreeMap::new();
                for field in schema["fields"].as_array().context("Avro record fields")? {
                    values.insert(
                        field["name"].as_str().context("Avro field name")?.into(),
                        self.value(&field["type"], depth + 1)?,
                    );
                }
                Datum::Record(values)
            }
            "array" | "map" => {
                let map = kind(schema)? == "map";
                let mut values = Vec::new();
                let mut fields = BTreeMap::new();
                loop {
                    let count = self.long()?;
                    if count == 0 {
                        break;
                    }
                    let (count, size) = if count < 0 {
                        (
                            count.checked_neg().context("Avro block count overflow")?,
                            Some(
                                usize::try_from(self.long()?)
                                    .context("negative Avro block size")?,
                            ),
                        )
                    } else {
                        (count, None)
                    };
                    let count = usize::try_from(count)?;
                    ensure!(count <= self.remaining, "Avro collection limit exceeded");
                    let before = self.bytes.len();
                    for _ in 0..count {
                        if map {
                            let name = self.text()?;
                            fields.insert(name, self.value(&schema["values"], depth + 1)?);
                        } else {
                            values.push(self.value(&schema["items"], depth + 1)?);
                        }
                    }
                    if let Some(size) = size {
                        ensure!(before - self.bytes.len() == size, "invalid Avro block size");
                    }
                }
                if map {
                    Datum::Map(fields)
                } else {
                    Datum::Array(values)
                }
            }
            name => {
                let target = self
                    .codec
                    .names
                    .get(name)
                    .context("unknown Avro named type")?
                    .clone();
                self.value(&target, depth + 1)?
            }
        })
    }
}

pub(super) fn decimal(bytes: &[u8], scale: usize) -> Result<String> {
    ensure!(
        !bytes.is_empty() && bytes.len() <= 128 && scale <= 65,
        "invalid Avro decimal"
    );
    let negative = bytes[0] & 128 != 0;
    let mut magnitude = bytes.to_vec();
    if negative {
        let mut carry = 1u16;
        for byte in magnitude.iter_mut().rev() {
            let next = u16::from(!*byte) + carry;
            *byte = next as u8;
            carry = next >> 8;
        }
    }
    let mut digits = vec![0u8];
    for byte in magnitude {
        let mut carry = u16::from(byte);
        for digit in &mut digits {
            let next = u16::from(*digit) * 256 + carry;
            *digit = (next % 10) as u8;
            carry = next / 10;
        }
        while carry > 0 {
            digits.push((carry % 10) as u8);
            carry /= 10;
        }
    }
    while digits.len() > 1 && digits.last() == Some(&0) {
        digits.pop();
    }
    let nonzero = digits.iter().any(|n| *n != 0);
    while digits.len() <= scale {
        digits.push(0);
    }
    let mut result: String = digits.iter().rev().map(|d| char::from(b'0' + d)).collect();
    if scale > 0 {
        result.insert(result.len() - scale, '.');
    }
    if negative && nonzero {
        result.insert(0, '-');
    }
    Ok(result)
}
