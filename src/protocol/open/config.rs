//! Row projection options are applied before compression and packet sizing.
use super::{Frame, RowValue};
use crate::ddl::Fatal;
use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(default, deny_unknown_fields)]
pub struct Config {
    pub output_old_value: bool,
    pub only_output_updated_columns: bool,
    pub delete_only_handle_key_columns: bool,
}
impl Default for Config {
    fn default() -> Self {
        Self {
            output_old_value: true,
            only_output_updated_columns: false,
            delete_only_handle_key_columns: false,
        }
    }
}
impl Config {
    pub fn is_default(&self) -> bool {
        *self == Self::default()
    }
    pub(crate) fn configured(uri: &str, replica: Option<&Value>) -> Result<Self> {
        let parsed = crate::go_uri::Uri::parse(uri)?;
        let sink = replica.map(|v| &v["sink"]).unwrap_or(&Value::Null);
        let file_updated = sink["only_output_updated_columns"]
            .as_bool()
            .unwrap_or(false)
            || sink["content_compatible"].as_bool().unwrap_or(false);
        let query_updated = parsed
            .query
            .get(b"only-output-updated-columns".as_slice())
            .and_then(|v| v.first())
            .map(|v| match v.as_slice() {
                b"" | b"0" | b"f" | b"F" | b"FALSE" | b"false" | b"False" => Ok(false),
                b"1" | b"t" | b"T" | b"TRUE" | b"true" | b"True" => Ok(true),
                bytes => Err(Fatal(format!(
                    "[CDC:ErrSinkInvalidConfig]sink config invalid: strconv.ParseBool: parsing {}: invalid syntax",
                    crate::replica_validation::go_quote::quote_bytes(bytes)
                ))),
            })
            .transpose()?;
        // Pinned mergo.WithOverride descends into an existing bool pointer;
        // a zero URI value does not overwrite an existing true file value.
        let config = Self {
            output_old_value: sink
                .get("open")
                .filter(|v| !v.is_null())
                .map(|v| v["output_old_value"].as_bool().unwrap_or(false))
                .unwrap_or(true),
            only_output_updated_columns: file_updated || query_updated.unwrap_or(false),
            delete_only_handle_key_columns: sink["delete_only_output_handle_key_columns"]
                .as_bool()
                .unwrap_or(false),
        };
        if config.delete_only_handle_key_columns
            && replica.is_some_and(|v| v["force_replicate"].as_bool() == Some(true))
        {
            return Err(Fatal("[CDC:ErrCodecInvalidConfig]force-replicate must be disabled when configuration \"delete-only-output-handle-key-columns\" is true.".into()).into());
        }
        Ok(config)
    }
}

#[derive(Debug)]
pub(crate) struct InvalidData;
impl std::fmt::Display for InvalidData {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("[CDC:ErrOpenProtocolCodecInvalidData]not found handle key columns for the delete event")
    }
}
impl std::error::Error for InvalidData {}
pub(super) fn invalid_data() -> anyhow::Error {
    anyhow::Error::new(InvalidData).context(Fatal(InvalidData.to_string()))
}

impl Frame {
    pub(crate) fn configured(self, config: &Config) -> Result<Self> {
        if config.is_default() {
            return Ok(self);
        }
        let mut value: RowValue =
            serde_json::from_slice(&self.value).context("invalid Open row payload")?;
        if let Some(after) = &value.u {
            if !config.output_old_value {
                value.p = None;
            } else if config.only_output_updated_columns {
                if let Some(before) = &mut value.p {
                    before.0.retain(|(name, col)| {
                        after
                            .0
                            .iter()
                            .find(|(n, _)| n == name)
                            .is_none_or(|(_, updated)| col.v != updated.v)
                    });
                }
            }
        } else if config.delete_only_handle_key_columns {
            if let Some(deleted) = &mut value.d {
                deleted.0.retain(|(_, col)| col.h == Some(true));
                if deleted.0.is_empty() {
                    return Err(invalid_data());
                }
            }
        }
        Ok(Self {
            key: self.key,
            value: serde_json::to_vec(&value)?,
            log_info: self.log_info,
        })
    }
}
