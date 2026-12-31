//! The pinned Simple Avro schema uses a root union and named payload records.
use crate::compat::collections::BTreeMap;
use crate::large_message::Compression;
use anyhow::{bail, ensure, Context, Result};
use base64::{engine::general_purpose::STANDARD, Engine};
use serde_json::{json, Map, Value};
use std::{io::Read, sync::OnceLock};

pub(super) fn decompress(method: Compression, bytes: &[u8], limit: usize) -> Result<Vec<u8>> {
    let result = match method {
        Compression::None => bytes.to_vec(),
        Compression::Snappy => {
            ensure!(
                snap::raw::decompress_len(bytes)? <= limit,
                "Simple decompression limit exceeded"
            );
            snap::raw::Decoder::new().decompress_vec(bytes)?
        }
        Compression::Lz4 => {
            let mut result = Vec::new();
            lz4_flex::frame::FrameDecoder::new(bytes)
                .take(limit as u64 + 1)
                .read_to_end(&mut result)?;
            result
        }
    };
    ensure!(result.len() <= limit, "Simple decompression limit exceeded");
    Ok(result)
}

pub(super) fn parse(bytes: &[u8], avro: bool) -> Result<Value> {
    if !avro {
        let value: Value = serde_json::from_slice(bytes)?;
        ensure!(value.is_object(), "Simple message must be an object");
        return Ok(value);
    }
    static SCHEMA: OnceLock<Value> = OnceLock::new();
    let schema = SCHEMA.get_or_init(|| {
        serde_json::from_str(include_str!("../message.avsc")).expect("embedded Simple schema")
    });
    let mut names = BTreeMap::new();
    for record in schema.as_array().context("Simple Avro root schema")? {
        if let Some(name) = record["name"].as_str() {
            names.insert(name, record);
        }
    }
    let mut reader = Reader {
        bytes,
        names,
        remaining_values: bytes.len().saturating_add(1024),
    };
    let mut root = reader.value(schema, 0)?;
    let payload = root
        .get_mut("payload")
        .context("Simple Avro root is not Message")?
        .take();
    ensure!(payload.is_object(), "invalid Simple Avro payload");
    let mut result = payload;
    result
        .as_object_mut()
        .context("invalid Simple Avro payload")?
        .retain(|_, value| !value.is_null());
    if result.get("type").is_none() {
        result["type"] = root["type"].clone();
    }
    // Avro uses signed longs for these unsigned protocol counters.
    for name in ["commitTs", "schemaVersion"] {
        if let Some(value) = result[name].as_i64() {
            result[name] = json!(value as u64);
        }
    }
    if result.get("version").is_none() {
        result["version"] = json!(0);
    }
    Ok(result)
}

struct Reader<'a> {
    bytes: &'a [u8],
    names: BTreeMap<&'static str, &'static Value>,
    remaining_values: usize,
}
impl Reader<'_> {
    fn take(&mut self, count: usize) -> Result<&[u8]> {
        let value = self
            .bytes
            .get(..count)
            .context("truncated Simple Avro value")?;
        self.bytes = &self.bytes[count..];
        Ok(value)
    }
    fn long(&mut self) -> Result<i64> {
        let mut value = 0u64;
        for shift in (0..70).step_by(7) {
            let byte = self.take(1)?[0];
            ensure!(shift != 63 || byte <= 1, "Simple Avro integer overflow");
            value |= u64::from(byte & 127) << shift;
            if byte & 128 == 0 {
                return Ok(((value >> 1) as i64) ^ -((value & 1) as i64));
            }
        }
        bail!("Simple Avro integer overflow")
    }
    fn bytes(&mut self) -> Result<Vec<u8>> {
        let length = usize::try_from(self.long()?).context("negative Simple Avro length")?;
        Ok(self.take(length)?.to_vec())
    }
    fn text(&mut self) -> Result<String> {
        Ok(String::from_utf8_lossy(&self.bytes()?).into_owned())
    }
    fn value(&mut self, schema: &Value, depth: usize) -> Result<Value> {
        ensure!(
            depth <= 64 && self.remaining_values > 0,
            "Simple Avro structure limit exceeded"
        );
        self.remaining_values -= 1;
        if let Some(branches) = schema.as_array() {
            let index =
                usize::try_from(self.long()?).context("negative Simple Avro union index")?;
            return self.value(
                branches
                    .get(index)
                    .context("invalid Simple Avro union index")?,
                depth + 1,
            );
        }
        let kind = schema
            .as_str()
            .or_else(|| schema["type"].as_str())
            .context("invalid Simple Avro schema")?;
        Ok(match kind {
            "null" => Value::Null,
            "boolean" => {
                let value = self.take(1)?[0];
                ensure!(value <= 1, "invalid Simple Avro boolean");
                json!(value == 1)
            }
            "int" => json!(i32::try_from(self.long()?).context("Simple Avro int overflow")?),
            "long" => json!(self.long()?),
            "float" => {
                let value = f32::from_le_bytes(self.take(4)?.try_into()?);
                if value.is_finite() {
                    json!(value)
                } else {
                    json!(value.to_string())
                }
            }
            "double" => {
                let value = f64::from_le_bytes(self.take(8)?.try_into()?);
                if value.is_finite() {
                    json!(value)
                } else {
                    json!(value.to_string())
                }
            }
            "string" => json!(self.text()?),
            "bytes" => json!(STANDARD.encode(self.bytes()?)),
            "enum" => {
                let index =
                    usize::try_from(self.long()?).context("negative Simple Avro enum index")?;
                schema["symbols"]
                    .as_array()
                    .and_then(|symbols| symbols.get(index))
                    .context("invalid Simple Avro enum index")?
                    .clone()
            }
            "record" => {
                let mut value = Map::new();
                for field in schema["fields"].as_array().context("Simple Avro fields")? {
                    let name = field["name"].as_str().context("Simple Avro field name")?;
                    if schema["name"] == "ColumnSchema" && name == "default" {
                        match self.long()? {
                            0 => {
                                value.insert(name.into(), Value::Null);
                            }
                            1 => {
                                let bytes = self.bytes()?;
                                value.insert(name.into(), json!(String::from_utf8_lossy(&bytes)));
                                value
                                    .insert("_default_bytes".into(), json!(STANDARD.encode(bytes)));
                            }
                            _ => bail!("invalid Simple Avro column default union"),
                        }
                    } else {
                        value.insert(name.into(), self.value(&field["type"], depth + 1)?);
                    }
                }
                Value::Object(value)
            }
            "array" | "map" => {
                let mut values = Vec::new();
                let mut map = Map::new();
                loop {
                    let count = self.long()?;
                    if count == 0 {
                        break;
                    }
                    let (count, block_size) = if count < 0 {
                        (
                            count
                                .checked_neg()
                                .context("Simple Avro block count overflow")?,
                            Some(
                                usize::try_from(self.long()?)
                                    .context("negative Simple Avro block size")?,
                            ),
                        )
                    } else {
                        (count, None)
                    };
                    let count = usize::try_from(count)?;
                    ensure!(
                        count <= self.remaining_values,
                        "Simple Avro collection limit exceeded"
                    );
                    let before = self.bytes.len();
                    for _ in 0..count {
                        if kind == "map" {
                            let name = self.text()?;
                            map.insert(name, self.value(&schema["values"], depth + 1)?);
                        } else {
                            values.push(self.value(&schema["items"], depth + 1)?);
                        }
                    }
                    if let Some(size) = block_size {
                        ensure!(
                            before - self.bytes.len() == size,
                            "invalid Simple Avro block size"
                        );
                    }
                }
                if kind == "map" {
                    Value::Object(map)
                } else {
                    Value::Array(values)
                }
            }
            name => {
                let target = *self
                    .names
                    .get(name.rsplit('.').next().unwrap_or(name))
                    .context("unknown Simple Avro named type")?;
                self.value(target, depth + 1)?
            }
        })
    }
}
