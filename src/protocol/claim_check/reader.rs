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
mod tests {
    use super::*;

    #[test]
    fn wrapper_byte_slices_match_native_go_acceptance_and_values() {
        let fixture: Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/canal-claim-consumer-native.json"
        ))
        .unwrap();
        let cases = fixture["wrapper_cases"].as_array().unwrap();
        assert_eq!(cases.len(), 15);
        for case in cases {
            let result = serde_json::from_str::<Envelope>(case["input"].as_str().unwrap());
            assert_eq!(
                result.is_ok(),
                case["accepted"].as_bool().unwrap(),
                "{case}"
            );
            if let Ok(value) = result {
                assert_eq!(json!(value.0), case["value"], "{case}");
            }
        }
        println!("CANAL_CLAIM_WRAPPER 15 native Go byte-slice cases");
    }

    #[tokio::test]
    async fn file_and_object_reads_obey_configured_backend_basename_and_size_limit() {
        let root = std::env::var_os("TMPDIR")
            .map(PathBuf::from)
            .unwrap_or_else(std::env::temp_dir)
            .join(format!("rust-claim-reader-{}", uuid::Uuid::new_v4()));
        tokio::fs::create_dir(&root).await.unwrap();
        for raw_value in [false, true] {
            let payload = b"external data";
            let bytes = if raw_value {
                payload.to_vec()
            } else {
                serde_json::to_vec(&json!({"key":null,"value":STANDARD.encode(payload)})).unwrap()
            };
            tokio::fs::write(root.join("arbitrary%2Fname.bin"), &bytes)
                .await
                .unwrap();
            let spec = Spec {
                storage_uri: format!("file://{}", root.display()),
                raw_value,
            };
            let file = Reader::open(spec.clone(), bytes.len()).await.unwrap();
            let object_store: Arc<dyn ObjectStore> =
                Arc::new(object_store::memory::InMemory::new());
            object_store
                .put(
                    &ObjectPath::parse("prefix/arbitrary%2Fname.bin").unwrap(),
                    bytes.clone().into(),
                )
                .await
                .unwrap();
            let object = Reader {
                backend: Backend::Object {
                    store: Arc::clone(&object_store),
                    prefix: "prefix".into(),
                    attributes: Attributes::new(),
                },
                raw_value,
                limit: bytes.len(),
            };
            for reader in [&file, &object] {
                assert_eq!(
                    reader
                        .read("s3://another/location/arbitrary%2Fname.bin")
                        .await
                        .unwrap(),
                    payload
                );
                assert!(reader.read("does-not-exist").await.is_err());
            }
            assert!(Reader::open(spec, bytes.len() - 1)
                .await
                .unwrap()
                .read("arbitrary%2Fname.bin")
                .await
                .is_err());
            let small_object = Reader {
                limit: bytes.len() - 1,
                ..object
            };
            assert!(small_object.read("arbitrary%2Fname.bin").await.is_err());
        }
        let spec = Spec {
            storage_uri: format!("file://{}", root.display()),
            raw_value: true,
        };
        assert!(Reader::open(spec.clone(), 0).await.is_err());
        assert!(Reader::open(spec, usize::MAX).await.is_err());
        tokio::fs::remove_dir_all(root).await.unwrap();
    }
}
