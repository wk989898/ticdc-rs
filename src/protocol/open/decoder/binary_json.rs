//! Match TiDB ParseBinaryJSONFromString's typed large-container encoding.
use anyhow::{ensure, Result};
use serde_json::Value;

pub(crate) fn parse(text: &str) -> Result<Vec<u8>> {
    let (kind, payload) = encode(&serde_json::from_str(text)?, 1)?;
    let mut out = vec![kind];
    out.extend(payload);
    Ok(out)
}
fn encode(value: &Value, depth: usize) -> Result<(u8, Vec<u8>)> {
    ensure!(depth <= 100, "JSON exceeds 100 levels");
    Ok(match value {
        Value::Null => (4, vec![0]),
        Value::Bool(true) => (4, vec![1]),
        Value::Bool(false) => (4, vec![2]),
        Value::Number(n) => {
            if let Some(n) = n.as_i64() {
                (9, n.to_le_bytes().to_vec())
            } else if let Some(n) = n.as_u64() {
                (10, n.to_le_bytes().to_vec())
            } else {
                (11, n.as_f64().unwrap().to_le_bytes().to_vec())
            }
        }
        Value::String(s) => {
            let mut length = s.len() as u64;
            let mut out = Vec::new();
            while length >= 128 {
                out.push((length as u8 & 127) | 128);
                length >>= 7;
            }
            out.push(length as u8);
            out.extend_from_slice(s.as_bytes());
            (12, out)
        }
        Value::Array(values) => (3, container(None, values.iter().collect(), depth)?),
        Value::Object(values) => {
            let mut fields = values.iter().collect::<Vec<_>>();
            fields.sort_by(|a, b| a.0.cmp(b.0));
            (
                1,
                container(
                    Some(fields.iter().map(|(k, _)| k.as_str()).collect()),
                    fields.iter().map(|(_, v)| *v).collect(),
                    depth,
                )?,
            )
        }
    })
}
fn container(keys: Option<Vec<&str>>, values: Vec<&Value>, depth: usize) -> Result<Vec<u8>> {
    let count = values.len();
    let value_start = 8 + if keys.is_some() { count * 6 } else { 0 };
    let mut out = vec![0; value_start + count * 5];
    out[..4].copy_from_slice(&u32::try_from(count)?.to_le_bytes());
    if let Some(keys) = keys {
        for (i, key) in keys.iter().enumerate() {
            let start = 8 + i * 6;
            let offset = u32::try_from(out.len())?;
            let length = u16::try_from(key.len())?;
            out[start..start + 4].copy_from_slice(&offset.to_le_bytes());
            out[start + 4..start + 6].copy_from_slice(&length.to_le_bytes());
            out.extend_from_slice(key.as_bytes());
        }
    }
    for (i, value) in values.into_iter().enumerate() {
        let (kind, payload) = encode(value, depth + 1)?;
        let start = value_start + i * 5;
        out[start] = kind;
        if kind == 4 {
            out[start + 1] = payload[0];
        } else {
            let offset = u32::try_from(out.len())?;
            out[start + 1..start + 5].copy_from_slice(&offset.to_le_bytes());
            out.extend(payload);
        }
    }
    let size = u32::try_from(out.len())?;
    out[4..8].copy_from_slice(&size.to_le_bytes());
    Ok(out)
}
