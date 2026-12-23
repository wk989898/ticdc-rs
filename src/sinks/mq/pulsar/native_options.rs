//! The pinned native constructor keeps file values separate from SDK defaults.
use anyhow::{bail, ensure, Context, Result};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::time::Duration;

pub(crate) const KEYS: [&str; 6] = [
    "connection_timeout",
    "operation_timeout",
    "send_timeout",
    "batching_max_messages",
    "batching_max_publish_delay",
    "compression_type",
];

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum Compression {
    #[default]
    None,
    Lz4,
    Zlib,
    Zstd,
}

impl Compression {
    #[cfg(test)]
    pub(super) fn code(self) -> i32 {
        match self {
            Self::None => 0,
            Self::Lz4 => 1,
            Self::Zlib => 2,
            Self::Zstd => 3,
        }
    }

    fn sdk(self) -> ::pulsar::compression::Compression {
        use ::pulsar::compression::*;
        match self {
            Self::None => ::pulsar::compression::Compression::None,
            Self::Lz4 => ::pulsar::compression::Compression::Lz4(CompressionLz4::default()),
            Self::Zlib => ::pulsar::compression::Compression::Zlib(CompressionZlib::default()),
            Self::Zstd => ::pulsar::compression::Compression::Zstd(CompressionZstd::default()),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Options {
    pub connection_timeout_ns: i64,
    pub operation_timeout_ns: i64,
    pub send_timeout_ns: i64,
    pub batching_max_messages: u64,
    pub batching_max_publish_delay_ns: i64,
    pub compression: Compression,
}

impl Default for Options {
    fn default() -> Self {
        Self {
            connection_timeout_ns: 5_000_000_000,
            operation_timeout_ns: 30_000_000_000,
            send_timeout_ns: 30_000_000_000,
            batching_max_messages: 1000,
            batching_max_publish_delay_ns: 10_000_000,
            compression: Compression::None,
        }
    }
}

fn field<'a>(value: &'a Value, key: &str) -> Option<&'a Value> {
    value
        .get(key)
        .or_else(|| value.get(key.replace('_', "-")))
        .filter(|value| !value.is_null())
}

impl Options {
    pub(super) fn from_config(config: &Value) -> Result<Self> {
        let duration = |key: &str, default: i64, unit: i64| {
            field(config, key)
                .map(|value| {
                    value
                        .as_i64()
                        .with_context(|| format!("Pulsar {key} must be a signed integer"))
                        // Go time.Duration multiplication wraps in int64.
                        .map(|value| value.wrapping_mul(unit))
                })
                .unwrap_or(Ok(default))
        };
        let defaults = Self::default();
        let compression = field(config, "compression_type")
            .map(|value| {
                value
                    .as_str()
                    .context("Pulsar compression_type must be a string")
            })
            .transpose()?
            .unwrap_or_default();
        Ok(Self {
            connection_timeout_ns: duration(
                "connection_timeout",
                defaults.connection_timeout_ns,
                1_000_000_000,
            )?,
            operation_timeout_ns: duration(
                "operation_timeout",
                defaults.operation_timeout_ns,
                1_000_000_000,
            )?,
            send_timeout_ns: duration("send_timeout", defaults.send_timeout_ns, 1_000_000_000)?,
            batching_max_messages: field(config, "batching_max_messages")
                .map(|value| {
                    value
                        .as_u64()
                        .context("Pulsar batching_max_messages must be an unsigned integer")
                })
                .transpose()?
                .unwrap_or(defaults.batching_max_messages),
            batching_max_publish_delay_ns: duration(
                "batching_max_publish_delay",
                defaults.batching_max_publish_delay_ns,
                1_000_000,
            )?,
            compression: match crate::filter::go_lowercase(compression).as_ref() {
                "lz4" => Compression::Lz4,
                "zlib" => Compression::Zlib,
                "zstd" => Compression::Zstd,
                _ => Compression::None,
            },
        })
    }

    pub(super) fn operation_timeout(&self) -> Duration {
        match self.operation_timeout_ns {
            0 => Duration::from_secs(30),
            value => Duration::from_nanos(value.max(0) as u64),
        }
    }

    pub(super) fn connection_timeout(&self) -> Duration {
        Duration::from_nanos(self.connection_timeout_ns.max(0) as u64)
    }

    pub(super) fn producer_options(&self) -> ::pulsar::ProducerOptions {
        let send_timeout = match self.send_timeout_ns {
            0 => Duration::from_secs(30),
            value => Duration::from_nanos(value.max(0) as u64),
        };
        ::pulsar::ProducerOptions {
            batching_enabled: Some(true),
            batch_size: Some(if self.batching_max_messages == 0 {
                1000
            } else {
                self.batching_max_messages
            }),
            batch_byte_size: Some(128 * 1024),
            batch_timeout: Some(if self.batching_max_publish_delay_ns <= 0 {
                Duration::from_millis(10)
            } else {
                Duration::from_nanos(self.batching_max_publish_delay_ns as u64)
            }),
            compression: Some(self.compression.sdk()),
            send_timeout: Some(send_timeout),
            access_mode: Some(::pulsar::message::proto::ProducerAccessMode::Shared as i32),
            block_queue_if_full: true,
            ..Default::default()
        }
    }
}

/// Configuration returned by the native constructor, before a broker is contacted.
pub(super) struct Config {
    pub broker_url: String,
    #[cfg(test)]
    pub sink_uri: String,
    pub default_topic: Vec<u8>,
    pub options: Options,
}

impl Config {
    pub(super) fn new(raw: &str, config: &Value) -> Result<Self> {
        let uri = crate::go_uri::Uri::parse(raw).map_err(|error| {
            let mut message = error.to_string();
            if message == "invalid URL escape" {
                if let Some(position) = raw.as_bytes().iter().enumerate().find_map(|(i, &byte)| {
                    (byte == b'%'
                        && (i + 2 >= raw.len()
                            || !raw.as_bytes()[i + 1..i + 3]
                                .iter()
                                .all(u8::is_ascii_hexdigit)))
                    .then_some(i)
                }) {
                    let end = (position + 3).min(raw.len());
                    message = format!(
                        "invalid URL escape {}",
                        crate::replica_validation::go_quote::quote_bytes(
                            &raw.as_bytes()[position..end]
                        )
                    );
                }
            }
            anyhow::anyhow!(
                "parse {}: {message}",
                crate::replica_validation::go_quote::quote_bytes(raw.as_bytes())
            )
        })?;
        ensure!(!uri.scheme.is_empty(), "scheme is empty");
        ensure!(!uri.host.is_empty(), "host is empty");
        ensure!(!uri.path.is_empty(), "path is empty");
        let scheme = match uri.scheme.as_str() {
            "pulsar" => "pulsar",
            "pulsar+ssl" => "pulsar+ssl",
            "pulsar+http" => "http",
            "pulsar+https" => "https",
            other => bail!("invalid pulsar scheme {other}"),
        };
        Ok(Self {
            broker_url: format!("{scheme}://{}", std::str::from_utf8(&uri.host)?),
            #[cfg(test)]
            sink_uri: uri.string(),
            default_topic: uri.path[1..].to_vec(),
            options: Options::from_config(config)?,
        })
    }
}

#[cfg(test)]
#[path = "native_options/native_options_tests.rs"]
mod tests;
