//! Consumer reads use the configured storage and the reference's final path segment.
use super::*;
use serde::de::{self, MapAccess, SeqAccess, Visitor};
use std::fmt;

pub struct Reader {
    backend: Backend,
    raw_value: bool,
    limit: usize,
}

impl Reader {
    pub async fn open(spec: Spec, limit: usize) -> Result<Self> {
        ensure!(
            limit > 0 && limit < usize::MAX,
            "invalid claim-check read limit"
        );
        Ok(Self {
            backend: Backend::open(&spec).await?,
            raw_value: spec.raw_value,
            limit,
        })
    }

    pub async fn read(&self, location: &str) -> Result<Vec<u8>> {
        // Match filepath.Split on the native Linux consumer. The reference URI
        // does not select a backend, and its basename need not be a producer UUID.
        let name = location.rsplit('/').next().unwrap_or_default();
        let bytes = match &self.backend {
            Backend::File(root) => {
                let file = tokio::fs::File::open(root.join(name)).await?;
                ensure!(
                    file.metadata().await?.len() <= self.limit as u64,
                    "claim-check file exceeds read limit"
                );
                let mut bytes = Vec::new();
                file.take(self.limit as u64 + 1)
                    .read_to_end(&mut bytes)
                    .await?;
                bytes
            }
            Backend::Object { store, prefix, .. } => {
                let path = ObjectPath::parse(if prefix.is_empty() {
                    name.to_owned()
                } else {
                    format!("{prefix}/{name}")
                })?;
                let get = store.get(&path).await?;
                ensure!(
                    get.meta.size <= self.limit as u64,
                    "claim-check object exceeds read limit"
                );
                let mut stream = get.into_stream();
                let mut bytes = Vec::new();
                while let Some(chunk) = stream.next().await {
                    let chunk = chunk?;
                    ensure!(
                        chunk.len() <= self.limit - bytes.len(),
                        "claim-check object exceeds read limit"
                    );
                    bytes.extend_from_slice(&chunk);
                }
                bytes
            }
            Backend::Noop => Vec::new(),
        };
        ensure!(
            bytes.len() <= self.limit,
            "claim-check file exceeds read limit"
        );
        if self.raw_value {
            Ok(bytes)
        } else {
            Ok(serde_json::from_slice::<Envelope>(&bytes)?.0)
        }
    }
}

// Go encoding/json accepts []byte as padded base64, byte arrays, or null.
// A map visitor preserves duplicate-field order and validates the unused key.
#[derive(Default)]
struct Envelope(Vec<u8>);
impl<'de> Deserialize<'de> for Envelope {
    fn deserialize<D: serde::Deserializer<'de>>(decoder: D) -> std::result::Result<Self, D::Error> {
        struct Fields;
        impl<'de> Visitor<'de> for Fields {
            type Value = Envelope;
            fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
                f.write_str("a claim-check object or null")
            }
            fn visit_unit<E: de::Error>(self) -> std::result::Result<Self::Value, E> {
                Ok(Envelope::default())
            }
            fn visit_map<M: MapAccess<'de>>(
                self,
                mut map: M,
            ) -> std::result::Result<Self::Value, M::Error> {
                let mut value = Vec::new();
                while let Some(key) = map.next_key::<String>()? {
                    match key.to_lowercase().as_str() {
                        "key" => {
                            let _ = map.next_value::<Bytes>()?;
                        }
                        "value" => value = map.next_value::<Bytes>()?.0,
                        _ => {
                            let _ = map.next_value::<de::IgnoredAny>()?;
                        }
                    }
                }
                Ok(Envelope(value))
            }
        }
        decoder.deserialize_any(Fields)
    }
}

struct Bytes(Vec<u8>);
impl<'de> Deserialize<'de> for Bytes {
    fn deserialize<D: serde::Deserializer<'de>>(decoder: D) -> std::result::Result<Self, D::Error> {
        struct ByteSlice;
        impl<'de> Visitor<'de> for ByteSlice {
            type Value = Bytes;
            fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
                f.write_str("base64, a byte array, or null")
            }
            fn visit_unit<E: de::Error>(self) -> std::result::Result<Bytes, E> {
                Ok(Bytes(Vec::new()))
            }
            fn visit_str<E: de::Error>(self, value: &str) -> std::result::Result<Bytes, E> {
                let engine = base64::engine::general_purpose::GeneralPurpose::new(
                    &base64::alphabet::STANDARD,
                    base64::engine::general_purpose::GeneralPurposeConfig::new()
                        .with_decode_allow_trailing_bits(true),
                );
                let bytes: Vec<_> = value
                    .bytes()
                    .filter(|b| !matches!(b, b'\r' | b'\n'))
                    .collect();
                engine.decode(bytes).map(Bytes).map_err(E::custom)
            }
            fn visit_seq<S: SeqAccess<'de>>(
                self,
                mut seq: S,
            ) -> std::result::Result<Bytes, S::Error> {
                let mut bytes = Vec::new();
                while let Some(byte) = seq.next_element::<Option<u8>>()? {
                    bytes.push(byte.unwrap_or_default());
                }
                Ok(Bytes(bytes))
            }
        }
        decoder.deserialize_any(ByteSlice)
    }
}

#[cfg(test)]
#[path = "reader/tests.rs"]
mod tests;
