//! Native codec compression and oversized-row policy. Each protocol applies
//! compression and size limits before its record framing and delivery.
use anyhow::{ensure, Result};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::io::Write;

mod snappy_better;

pub const RECORD_OVERHEAD: usize = 36; // codec/common.MaxRecordOverhead

#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum Compression {
    #[default]
    None,
    Snappy,
    Lz4,
}
impl Compression {
    pub fn encode(self, bytes: Vec<u8>) -> Result<Vec<u8>> {
        match self {
            Self::None => Ok(bytes),
            Self::Snappy => Ok(snappy_better::encode(&bytes)),
            Self::Lz4 => {
                let info = lz4_flex::frame::FrameInfo::new()
                    .block_size(lz4_flex::frame::BlockSize::Max4MB)
                    .content_checksum(true);
                let mut encoder = lz4_flex::frame::FrameEncoder::with_frame_info(info, Vec::new());
                encoder.write_all(&bytes)?;
                Ok(encoder.finish()?)
            }
        }
    }
}
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Spec {
    pub compression: Compression,
    pub handle_key_only: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub claim_check: Option<crate::claim_check::Spec>,
}
impl Spec {
    pub fn from_replica(replica: &Value) -> Result<Option<Self>> {
        let value = &replica["sink"]["kafka_config"]["large_message_handle"];
        if value.is_null() {
            return Ok(None);
        }
        let compression = match value["large_message_handle_compression"]
            .as_str()
            .unwrap_or("none")
        {
            "" | "none" => Compression::None,
            "snappy" => Compression::Snappy,
            "lz4" => Compression::Lz4,
            other => anyhow::bail!("unsupported large message compression {other}"),
        };
        let handle_key_only = match value["large_message_handle_option"]
            .as_str()
            .unwrap_or("none")
        {
            "" | "none" => false,
            "handle-key-only" => true,
            "claim-check" => false,
            other => anyhow::bail!("large-message execution is not implemented for {other}"),
        };
        let claim_check = if value["large_message_handle_option"] == "claim-check" {
            Some(crate::claim_check::Spec {
                storage_uri: value["claim_check_storage_uri"]
                    .as_str()
                    .unwrap_or_default()
                    .into(),
                raw_value: value["claim_check_raw_value"].as_bool().unwrap_or(false),
            })
        } else {
            None
        };
        if let Some(claim) = &claim_check {
            claim.validate()?;
        }
        if compression == Compression::None && !handle_key_only && claim_check.is_none() {
            return Ok(None);
        }
        ensure!(
            matches!(
                replica["sink"]["protocol"].as_str(),
                Some("canal-json" | "open-protocol" | "simple")
            ),
            "large-message execution requires canal-json, open-protocol or simple"
        );
        Ok(Some(Self {
            compression,
            handle_key_only,
            claim_check,
        }))
    }
    pub fn validate_open(&self) -> Result<()> {
        self.validate(true)?;
        ensure!(
            self.claim_check.as_ref().is_none_or(|c| !c.raw_value),
            "Open Protocol claim-check does not support raw-value"
        );
        Ok(())
    }
    pub fn validate(&self, extension: bool) -> Result<()> {
        ensure!(
            !(self.handle_key_only || self.claim_check.is_some()) || extension,
            "large-message references require enable-tidb-extension=true"
        );
        ensure!(
            !(self.handle_key_only && self.claim_check.is_some()),
            "conflicting large-message policies"
        );
        if let Some(claim) = &self.claim_check {
            claim.validate()?;
        }
        Ok(())
    }
}
#[derive(Debug)]
pub struct TooLarge(pub usize, pub usize);
impl std::fmt::Display for TooLarge {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "[CDC:ErrMessageTooLarge]message exceeds max-message-bytes: {}>{}",
            self.0, self.1
        )
    }
}
impl std::error::Error for TooLarge {}

#[cfg(test)]
mod tests {
    use super::*;
    use base64::{engine::general_purpose::STANDARD, Engine};
    use serde_json::json;
    use std::io::Read;

    fn decoded(bytes: &[u8], method: Compression) -> Value {
        let raw = match method {
            Compression::None => bytes.to_vec(),
            Compression::Snappy => snap::raw::Decoder::new().decompress_vec(bytes).unwrap(),
            Compression::Lz4 => {
                let mut out = Vec::new();
                lz4_flex::frame::FrameDecoder::new(bytes)
                    .read_to_end(&mut out)
                    .unwrap();
                out
            }
        };
        let mut result: Value = serde_json::from_slice(&raw).unwrap();
        result["ts"] = json!(0);
        result
    }

    #[test]
    fn compressed_rows_and_control_messages() {
        let fixture: Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/canal-large-native.json"
        ))
        .unwrap();
        assert_eq!(fixture["overhead"], RECORD_OVERHEAD);
        assert_eq!(fixture["cases"].as_array().unwrap().len(), 648);
        for (number, case) in fixture["cases"].as_array().unwrap().iter().enumerate() {
            let table = crate::codec::Table::from_value_mode(
                &fixture["tables"][case["mode"].as_str().unwrap()],
                "large",
                "items",
                true,
            )
            .unwrap();
            let method: Compression = serde_json::from_value(case["compression"].clone()).unwrap();
            let config = crate::canal::Config {
                enable_tidb_extension: true,
                large_message: Some(Spec {
                    compression: method,
                    handle_key_only: case["option"] == "handle-key-only",
                    claim_check: None,
                }),
                ..Default::default()
            };
            let max = case["limit"].as_u64().unwrap() as usize;
            let actual = crate::canal::row(
                &table,
                470232271403876354,
                case["after"].as_array().map(Vec::as_slice),
                case["before"].as_array().map(Vec::as_slice),
                &config,
                max,
            );
            if case["error"] == true {
                assert!(actual
                    .err()
                    .unwrap_or_else(|| panic!(
                        "native error accepted, case {number}: {} {} {} {}",
                        case["mode"], case["compression"], case["payload"], case["operation"]
                    ))
                    .is::<TooLarge>());
            } else {
                let message = actual.unwrap_or_else(|e| panic!("case {number}: {e}"));
                assert!(
                    message.value.len() + RECORD_OVERHEAD <= max,
                    "case {number}"
                );
                let reference_wire = STANDARD.decode(case["wire"].as_str().unwrap()).unwrap();
                assert_eq!(
                    decoded(&reference_wire, method),
                    case["expected"],
                    "native wire {number}"
                );
                assert_eq!(
                    decoded(&message.value, method),
                    case["expected"],
                    "case {number}"
                );
            }
        }
        for case in fixture["control"].as_array().unwrap() {
            let method: Compression = serde_json::from_value(case["compression"].clone()).unwrap();
            let config = crate::canal::Config {
                enable_tidb_extension: true,
                large_message: Some(Spec {
                    compression: method,
                    handle_key_only: false,
                    claim_check: None,
                }),
                ..Default::default()
            };
            let message = if case["kind"] == "ddl" {
                crate::canal::ddl(
                    "large",
                    "items",
                    470232271403876354,
                    5,
                    "ALTER TABLE large.items ADD n INT",
                    &config,
                    1,
                )
                .unwrap()
            } else {
                crate::canal::resolved(470232271403876354, &config, 1)
                    .unwrap()
                    .unwrap()
            };
            assert_eq!(decoded(&message.value, method), case["expected"]);
        }
    }

    #[tokio::test]
    async fn native_config_reaches_the_persisted_kafka_codec_without_allowing_other_options() {
        let uri = "kafka://localhost/events?protocol=canal-json&enable-tidb-extension=true&max-message-bytes=1000";
        for method in ["none", "snappy", "lz4"] {
            let prepared = crate::replica_validation::prepare(
                &json!({
                    "sink_uri":uri,
                    "replica_config":{"sink":{"kafka_config":{"large_message_handle":{
                        "large_message_handle_option":"handle-key-only",
                        "large_message_handle_compression":method
                    }}}}
                }),
                |_| async { Ok(()) },
            )
            .await
            .unwrap();
            crate::native_create::runtime_guard(&prepared.replica, uri)
                .await
                .unwrap();
            let crate::mq::Spec::Kafka(spec) =
                crate::mq::Spec::native(uri, &prepared.replica).unwrap()
            else {
                panic!("wrong sink")
            };
            let config = spec.canal.unwrap();
            let large = config.large_message.unwrap();
            assert!(large.handle_key_only);
            assert_eq!(serde_json::to_value(large.compression).unwrap(), method);
            let mut configured = prepared.replica;
            configured["sink"]["kafka_config"]["partition_num"] = json!(4);
            crate::native_create::runtime_guard(&configured, uri)
                .await
                .unwrap();
            let crate::mq::Spec::Kafka(spec) = crate::mq::Spec::native(uri, &configured).unwrap()
            else {
                panic!("wrong sink")
            };
            assert_eq!(spec.partitions, Some(4));
            let large = spec.canal.unwrap().large_message.unwrap();
            assert!(large.handle_key_only);
            assert_eq!(serde_json::to_value(large.compression).unwrap(), method);
            let mut unsupported = configured;
            unsupported["sink"]["kafka_config"]["worker_count"] = json!(64);
            assert!(crate::native_create::runtime_guard(&unsupported, uri)
                .await
                .is_err());
        }
    }

    #[test]
    fn native_projection_preserves_legacy_bindings_and_validates_extensions() {
        assert!(Spec::from_replica(&json!({})).unwrap().is_none());
        let prior = json!({"enable_tidb_extension":true,"only_output_updated_columns":false,"content_compatible":false});
        let config: crate::canal::Config = serde_json::from_value(prior.clone()).unwrap();
        assert_eq!(serde_json::to_value(config).unwrap(), prior);
        let spec = Spec {
            compression: Compression::Snappy,
            handle_key_only: true,
            claim_check: None,
        };
        assert!(spec.validate(false).is_err());
        assert!(spec.validate(true).is_ok());
    }
}
