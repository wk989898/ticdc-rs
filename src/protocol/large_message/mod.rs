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
mod tests;
