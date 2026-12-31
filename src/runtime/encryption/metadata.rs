//! TiKV's protobuf encryption metadata and its pinned TiCDC validation order.
use crate::compat::collections::BTreeMap;
use std::fmt;

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct EncryptionEpoch {
    pub file_id: u64,
    pub data_key_id: u32,
    pub created_at: u64,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct MasterKey {
    pub vendor: String,
    pub cmek_id: String,
    pub region: String,
    pub endpoint: String,
    pub ciphertext: Vec<u8>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct DataKey {
    pub ciphertext: Vec<u8>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EncryptionMeta {
    pub keyspace_id: u32,
    pub current: EncryptionEpoch,
    pub master_key: MasterKey,
    pub data_keys: BTreeMap<u32, DataKey>,
    pub history: Vec<EncryptionEpoch>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Error {
    MetaNotFound,
    VersionZero,
    CurrentKeyNotFound,
    Protobuf(String),
}
impl Error {
    pub fn native_code(&self) -> Option<&'static str> {
        match self {
            Self::MetaNotFound => Some("CDC:ErrEncryptionMetaNotFound"),
            Self::VersionZero => Some("CDC:ErrEncryptionFailed"),
            Self::CurrentKeyNotFound => Some("CDC:ErrDataKeyNotFound"),
            Self::Protobuf(_) => None,
        }
    }
}
impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::MetaNotFound => "[CDC:ErrEncryptionMetaNotFound]encryption meta not found",
            Self::VersionZero => {
                "[CDC:ErrEncryptionFailed]encryption failed: version must be non-zero"
            }
            Self::CurrentKeyNotFound => {
                "[CDC:ErrDataKeyNotFound]data key not found: current data key not found"
            }
            Self::Protobuf(message) => message,
        })
    }
}
impl std::error::Error for Error {}
pub type Result<T> = std::result::Result<T, Error>;

fn eof() -> Error {
    Error::Protobuf("unexpected EOF".into())
}

fn varint(input: &mut &[u8]) -> Result<u64> {
    let mut value = 0;
    for shift in (0..70).step_by(7) {
        let (&byte, rest) = input.split_first().ok_or_else(eof)?;
        *input = rest;
        if shift == 63 && byte > 1 {
            return Err(Error::Protobuf("proto: integer overflow".into()));
        }
        value |= u64::from(byte & 127) << shift;
        if byte < 128 {
            return Ok(value);
        }
    }
    unreachable!()
}

fn take<'a>(input: &mut &'a [u8], length: u64) -> Result<&'a [u8]> {
    let length = usize::try_from(length).map_err(|_| eof())?;
    if length > input.len() {
        return Err(eof());
    }
    let (value, rest) = input.split_at(length);
    *input = rest;
    Ok(value)
}

enum Value<'a> {
    Number(u64),
    Bytes(&'a [u8]),
    Other,
}

fn value<'a>(input: &mut &'a [u8], wire: u64) -> Result<Value<'a>> {
    Ok(match wire {
        0 => Value::Number(varint(input)?),
        1 => {
            take(input, 8)?;
            Value::Other
        }
        5 => {
            take(input, 4)?;
            Value::Other
        }
        2 => {
            let length = varint(input)?;
            Value::Bytes(take(input, length)?)
        }
        3 => {
            // Unknown groups need no recursive allocation or retained payload.
            let mut depth = 1usize;
            while depth != 0 {
                let key = varint(input)?;
                if key >> 3 == 0 {
                    return Err(Error::Protobuf("proto: illegal tag 0".into()));
                }
                match key & 7 {
                    3 => depth += 1,
                    4 => depth -= 1,
                    wire => {
                        value(input, wire)?;
                    }
                }
            }
            Value::Other
        }
        _ => {
            return Err(Error::Protobuf(format!(
                "proto: can't skip unknown wire type {wire}"
            )))
        }
    })
}

fn fields(input: &[u8], mut merge: impl FnMut(u64, Value<'_>) -> Result<()>) -> Result<()> {
    let mut input = input;
    while !input.is_empty() {
        let key = varint(&mut input)?;
        let tag = key >> 3;
        if tag == 0 {
            return Err(Error::Protobuf("proto: illegal tag 0".into()));
        }
        // The original reflection decoder skips fields with an unexpected wire
        // type, rather than treating a known tag as proof of a matching type.
        merge(tag, value(&mut input, key & 7)?)?;
    }
    Ok(())
}

fn epoch(input: &[u8], output: &mut EncryptionEpoch) -> Result<()> {
    fields(input, |tag, field| {
        match (tag, field) {
            (1, Value::Number(n)) => output.file_id = n,
            (2, Value::Number(n)) => output.data_key_id = n as u32,
            (3, Value::Number(n)) => output.created_at = n,
            _ => {}
        }
        Ok(())
    })
}

fn master(input: &[u8], output: &mut MasterKey) -> Result<()> {
    fields(input, |tag, field| {
        if let Value::Bytes(bytes) = field {
            let (name, target) = match tag {
                1 => ("vendor", Some(&mut output.vendor)),
                2 => ("cmek_id", Some(&mut output.cmek_id)),
                3 => ("region", Some(&mut output.region)),
                4 => ("endpoint", Some(&mut output.endpoint)),
                5 => {
                    output.ciphertext = bytes.to_vec();
                    return Ok(());
                }
                _ => ("", None),
            };
            if let Some(target) = target {
                *target = std::str::from_utf8(bytes)
                    .map_err(|_| {
                        Error::Protobuf(format!("proto: field \".{name}\" contains invalid UTF-8"))
                    })?
                    .to_owned();
            }
        }
        Ok(())
    })
}

fn data_key(input: &[u8], output: &mut DataKey) -> Result<()> {
    fields(input, |tag, field| {
        if let (1, Value::Bytes(bytes)) = (tag, field) {
            output.ciphertext = bytes.to_vec();
        }
        Ok(())
    })
}

pub fn decode_encryption_meta(input: &[u8]) -> Result<EncryptionMeta> {
    let mut keyspace_id = 0;
    let mut current = None;
    let mut master_key = None;
    let mut data_keys = BTreeMap::new();
    let mut history = Vec::new();
    fields(input, |tag, field| {
        match (tag, field) {
            (1, Value::Number(n)) => keyspace_id = n as u32,
            (2, Value::Bytes(bytes)) => {
                epoch(bytes, current.get_or_insert_with(EncryptionEpoch::default))?
            }
            (3, Value::Bytes(bytes)) => {
                master(bytes, master_key.get_or_insert_with(MasterKey::default))?
            }
            (4, Value::Bytes(bytes)) => {
                let mut id = 0;
                let mut key = None;
                fields(bytes, |tag, field| {
                    match (tag, field) {
                        (1, Value::Number(n)) => id = n as u32,
                        (2, Value::Bytes(bytes)) => {
                            data_key(bytes, key.get_or_insert_with(DataKey::default))?
                        }
                        _ => {}
                    }
                    Ok(())
                })?;
                // Last entry wins even when its value is absent. Remove absent
                // values only after parsing the whole map, as in the upstream client.
                data_keys.insert(id, key);
            }
            (5, Value::Bytes(bytes)) => {
                let mut item = EncryptionEpoch::default();
                epoch(bytes, &mut item)?;
                history.push(item);
            }
            _ => {}
        }
        Ok(())
    })?;
    if keyspace_id == 0
        && current.is_none()
        && master_key.is_none()
        && data_keys.is_empty()
        && history.is_empty()
    {
        return Err(Error::Protobuf(
            "protobuf payload does not contain encryption meta fields".into(),
        ));
    }
    let current = current.unwrap_or_default();
    if current.data_key_id == 0 {
        return Err(Error::MetaNotFound);
    }
    if current.data_key_id & 255 == 0 {
        return Err(Error::VersionZero);
    }
    let data_keys: BTreeMap<_, _> = data_keys
        .into_iter()
        .filter_map(|(id, key)| key.map(|key| (id, key)))
        .collect();
    if !data_keys.contains_key(&current.data_key_id) {
        return Err(Error::CurrentKeyNotFound);
    }
    Ok(EncryptionMeta {
        keyspace_id,
        current,
        master_key: master_key.unwrap_or_default(),
        data_keys,
        history,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use base64::{engine::general_purpose::STANDARD, Engine};
    use serde_json::Value;

    fn hex(value: &str) -> Vec<u8> {
        (0..value.len())
            .step_by(2)
            .map(|n| u8::from_str_radix(&value[n..n + 2], 16).unwrap())
            .collect()
    }
    fn number(value: &Value, field: &str) -> u64 {
        value[field].as_u64().unwrap_or(0)
    }
    fn bytes(value: &Value) -> Vec<u8> {
        STANDARD.decode(value.as_str().unwrap_or("")).unwrap()
    }
    fn expected_epoch(value: &Value) -> EncryptionEpoch {
        EncryptionEpoch {
            file_id: number(value, "file_id"),
            data_key_id: number(value, "data_key_id") as u32,
            created_at: number(value, "created_at"),
        }
    }

    #[test]
    fn protobuf_metadata_preserves_values_presence_and_validation_order() {
        let fixture: Value = serde_json::from_str(include_str!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/fixtures/original-encryption-meta-cases.json"
        )))
        .unwrap();
        assert_eq!(
            fixture["commit"],
            "07713a9579ca948514e5e208cb8aa81a2afc6790"
        );
        assert_eq!(fixture["original_test_inputs_unmodified"], true);
        let cases = fixture["observations"]["decode"].as_array().unwrap();
        assert_eq!(cases.len(), 25);
        for case in cases {
            let result = decode_encryption_meta(&hex(case["payload_hex"].as_str().unwrap()));
            if case["meta"].is_null() {
                let error = result.unwrap_err();
                assert_eq!(
                    error.native_code().unwrap_or(""),
                    case["code"].as_str().unwrap(),
                    "{}",
                    case["name"]
                );
                assert_eq!(
                    error.to_string(),
                    case["error"].as_str().unwrap(),
                    "{}",
                    case["name"]
                );
            } else {
                let value = &case["meta"];
                let master = &case["master_hex"];
                let actual = result.unwrap();
                let expected = EncryptionMeta {
                    keyspace_id: number(value, "keyspace_id") as u32,
                    current: expected_epoch(&value["current"]),
                    master_key: MasterKey {
                        vendor: String::from_utf8(hex(master["vendor"].as_str().unwrap())).unwrap(),
                        cmek_id: String::from_utf8(hex(master["cmek_id"].as_str().unwrap()))
                            .unwrap(),
                        region: String::from_utf8(hex(master["region"].as_str().unwrap())).unwrap(),
                        endpoint: String::from_utf8(hex(master["endpoint"].as_str().unwrap()))
                            .unwrap(),
                        ciphertext: hex(master["ciphertext"].as_str().unwrap()),
                    },
                    data_keys: value["data_keys"]
                        .as_object()
                        .unwrap()
                        .iter()
                        .map(|(id, key)| {
                            (
                                id.parse().unwrap(),
                                DataKey {
                                    ciphertext: bytes(&key["ciphertext"]),
                                },
                            )
                        })
                        .collect(),
                    history: value["history"]
                        .as_array()
                        .map_or_else(Vec::new, |rows| rows.iter().map(expected_epoch).collect()),
                };
                assert_eq!(actual, expected, "{}", case["name"]);
            }
        }
    }
}
