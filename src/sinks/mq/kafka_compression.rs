//! Kafka transport compression, independent of codec-level large-message handling.
use anyhow::{ensure, Result};
use serde::{Deserialize, Serialize};
use std::io::Write;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
#[repr(u8)]
pub enum Compression {
    #[default]
    None = 0,
    Gzip = 1,
    Snappy = 2,
    Lz4 = 3,
    Zstd = 4,
}
impl Compression {
    pub fn is_none(&self) -> bool {
        *self == Self::None
    }
    pub fn native(raw: &str) -> Self {
        match crate::filter::simple_lowercase(raw.trim()).as_ref() {
            "none" => Self::None,
            "gzip" => Self::Gzip,
            "snappy" => Self::Snappy,
            "lz4" => Self::Lz4,
            "zstd" => Self::Zstd,
            _ => Self::None, // Native Sarama config warns and falls back to none.
        }
    }
    pub fn name(self) -> &'static str {
        match self {
            Self::None => "none",
            Self::Gzip => "gzip",
            Self::Snappy => "snappy",
            Self::Lz4 => "lz4",
            Self::Zstd => "zstd",
        }
    }
    pub fn validate(self, version: Option<&str>) -> Result<()> {
        if let Some(version) = version {
            let version = crate::kafka_wire::Version::parse(version)?.0;
            ensure!(
                self != Self::Lz4 || version >= [0, 10, 0, 0],
                "kafka: invalid configuration (lz4 compression requires Version >= V0_10_0_0)"
            );
            ensure!(
                self != Self::Zstd || version >= [2, 1, 0, 0],
                "kafka: invalid configuration (zstd compression requires Version >= V2_1_0_0)"
            );
        }
        Ok(())
    }
    pub fn encode(self, raw: Vec<u8>) -> Result<Vec<u8>> {
        match self {
            Self::None => Ok(raw),
            Self::Gzip => {
                let mut encoder =
                    flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
                encoder.write_all(&raw)?;
                Ok(encoder.finish()?)
            }
            // Sarama uses the Xerial Snappy framing format, whose output
            // is a raw Snappy block. Its Decode accepts Xerial streams too.
            Self::Snappy => Ok(snap::raw::Encoder::new().compress_vec(&raw)?),
            Self::Lz4 => {
                let mut encoder = lz4_flex::frame::FrameEncoder::new(Vec::new());
                encoder.write_all(&raw)?;
                Ok(encoder.finish()?)
            }
            Self::Zstd => Ok(zstd::stream::encode_all(raw.as_slice(), 0)?),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    #[tokio::test]
    async fn native_uri_precedence_normalization_and_persisted_bindings() {
        let uri="kafka://localhost/events?protocol=canal-json&enable-tidb-extension=true&kafka-version=3.4.0";
        let prepared=crate::replica_validation::prepare(&json!({"sink_uri":uri,"replica_config":{"sink":{"kafka_config":{"compression":" ZSTD "}}}}),|_|async{Ok(())}).await.unwrap();
        crate::native_create::runtime_guard(&prepared.replica, uri)
            .await
            .unwrap();
        for (suffix, expected) in [
            ("", Compression::Zstd),
            ("&compression=snappy", Compression::Snappy),
            ("&compression=", Compression::Zstd),
            ("&compression=unknown", Compression::None),
            ("&compression=%20GZ%C4%B0P%20", Compression::Gzip),
        ] {
            let crate::mq::Spec::Kafka(spec) =
                crate::mq::Spec::native(&format!("{uri}{suffix}"), &prepared.replica).unwrap()
            else {
                panic!("not Kafka")
            };
            assert_eq!(spec.compression, expected);
            let json = serde_json::to_value(&spec).unwrap();
            assert_eq!(json.get("compression").is_none(), expected.is_none());
            assert_eq!(
                serde_json::from_value::<crate::kafka::Spec>(json).unwrap(),
                *spec
            );
        }
        let legacy = crate::kafka::Spec::parse("kafka://localhost/events", vec![]).unwrap();
        assert!(serde_json::to_value(legacy)
            .unwrap()
            .get("compression")
            .is_none());
        assert!(crate::kafka::Spec::parse(
            "kafka://localhost/events?kafka-version=0.8.2.0&compression=lz4",
            vec![]
        )
        .is_err());
        assert!(crate::kafka::Spec::parse(
            "kafka://localhost/events?kafka-version=2.0.0&compression=zstd",
            vec![]
        )
        .is_err());
    }
}
