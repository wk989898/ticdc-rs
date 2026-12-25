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
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn original_constructor_observations_preserve_all_37_native_cases() {
        let inputs: Value = serde_json::from_str(include_str!(
            "../../../../tests/fixtures/original-pulsar-constructor-options-inputs.json"
        ))
        .unwrap();
        let native: Value = serde_json::from_str(include_str!(
            "../../../../tests/fixtures/original-pulsar-constructor-options.json"
        ))
        .unwrap();
        let cases = inputs["cases"].as_array().unwrap();
        let rows = native["rows"].as_array().unwrap();
        assert_eq!(cases.len(), 37);
        assert_eq!(rows.len(), cases.len());
        let mut successes = 0;
        for (case, row) in cases.iter().zip(rows) {
            assert_eq!(case["index"], row["index"]);
            let config = if case["nil_config"] == true {
                &Value::Null
            } else {
                &case["config"]
            };
            let actual = Config::new(case["uri"].as_str().unwrap(), config);
            if !row["error"].as_str().unwrap().is_empty() {
                assert_eq!(
                    actual.err().unwrap().to_string(),
                    row["error"],
                    "{}",
                    case["name"]
                );
                continue;
            }
            let actual = actual.unwrap();
            let values = &row["values"];
            let options = &actual.options;
            assert_eq!(actual.broker_url, values["broker_url"]);
            assert_eq!(actual.sink_uri, values["sink_uri"]);
            let topic_hex = actual
                .default_topic
                .iter()
                .map(|byte| format!("{byte:02x}"))
                .collect::<String>();
            assert_eq!(topic_hex, values["default_topic_hex"], "{}", case["name"]);
            assert_eq!(
                options.connection_timeout_ns,
                values["connection_timeout_ns"]
            );
            assert_eq!(options.operation_timeout_ns, values["operation_timeout_ns"]);
            assert_eq!(options.send_timeout_ns, values["send_timeout_ns"]);
            assert_eq!(
                options.batching_max_messages,
                values["batching_max_messages"]
            );
            assert_eq!(
                options.batching_max_publish_delay_ns,
                values["batching_max_publish_delay_ns"]
            );
            assert_eq!(options.compression.code(), values["compression"]);
            successes += 1;
        }
        assert_eq!(successes, 32);
    }

    #[test]
    fn pinned_go_test_pulsar_config_exact_original_assertions() {
        let config = json!({"compression-type":"lz4", "connection-timeout":5,
        "operation-timeout":998, "send-timeout":123,
        "batching-max-messages":1000, "batching-max-publish-delay":10});
        let valid = Config::new("pulsar://127.0.0.1:6650/persistent://tenant/namespace/test-topic?send-timeout=0123&compression=lz4&operation-timeout=998", &config).unwrap();
        assert_eq!(valid.options.compression.code(), 1);
        assert_eq!(valid.broker_url, "pulsar://127.0.0.1:6650");
        assert_eq!(valid.options.connection_timeout_ns, 5_000_000_000);
        assert_eq!(valid.options.operation_timeout_ns, 998_000_000_000);
        assert_eq!(valid.options.batching_max_messages, 1000);
        assert_eq!(valid.options.batching_max_publish_delay_ns, 10_000_000);
        assert_eq!(valid.options.send_timeout_ns, 123_000_000_000);
        assert!(Config::new("pulsar://?send-timeout=123&compression=lz4", &config).is_err());
    }

    #[test]
    fn pinned_go_test_get_broker_url_exact_original_assertion() {
        let config = Config::new("pulsar://localhost:6650/test", &Value::Null).unwrap();
        assert_eq!(config.broker_url, "pulsar://localhost:6650");
    }

    #[test]
    fn pinned_go_test_get_sink_uri_exact_original_assertion() {
        let uri = "pulsar://127.0.0.1:6650/persistent://tenant/namespace/test-topic?max-message-bytes=5000&compression=lz4";
        let config = Config::new(uri, &Value::Null).unwrap();
        let expected = crate::go_uri::Uri::parse(uri).unwrap();
        assert_eq!(config.sink_uri, expected.string());
    }

    #[test]
    fn pinned_go_test_get_default_topic_name_exact_original_assertions() {
        for (uri, topic) in [
            ("pulsar://localhost:6650/test", "test"),
            (
                "pulsar://127.0.0.1:6650/persistent://tenant/namespace/test-topic",
                "persistent://tenant/namespace/test-topic",
            ),
        ] {
            assert_eq!(
                Config::new(uri, &Value::Null).unwrap().default_topic,
                topic.as_bytes()
            );
        }
    }

    #[tokio::test]
    async fn pinned_go_test_new_pulsar_config_failure_exact_original_validation_order() {
        let uri = "pulsar+htp://127.0.0.1:6650/persistent://public/default/test?protocol=canal-json&pulsar-version=v2.10.0&enable-tidb-extension=true&authentication-token=eyJhbcGcixxxxxxxxxxxxxx";
        crate::go_uri::Uri::parse(uri).unwrap();
        let bound =
            json!({"sink_uri": uri, "replica_config": crate::config_binding::replica_defaults()});
        let prepared =
            crate::replica_validation::prepare(&bound, |_| async { panic!("no storage check") })
                .await
                .unwrap();
        assert!(Config::new(uri, &prepared.replica["sink"]["pulsar_config"]).is_err());
    }

    #[test]
    fn sdk_settings_keep_independent_timeouts_batching_and_go_default_rules() {
        let options = Options::from_config(&json!({"connection-timeout":2,"operation-timeout":3,
        "send-timeout":7,"batching-max-messages":1,"batching-max-publish-delay":23,"compression-type":"ZSTD"})).unwrap();
        assert_eq!(options.connection_timeout(), Duration::from_secs(2));
        assert_eq!(options.operation_timeout(), Duration::from_secs(3));
        let sdk = options.producer_options();
        assert_eq!(sdk.send_timeout, Some(Duration::from_secs(7)));
        assert_eq!(sdk.batching_enabled, Some(true));
        assert_eq!(sdk.batch_size, Some(1));
        assert_eq!(sdk.batch_timeout, Some(Duration::from_millis(23)));
        assert!(matches!(
            sdk.compression,
            Some(::pulsar::compression::Compression::Zstd(_))
        ));
        let zero = Options::from_config(
            &json!({"connection-timeout":0,"operation-timeout":0,"send-timeout":0,
        "batching-max-messages":0,"batching-max-publish-delay":0}),
        )
        .unwrap();
        assert!(zero.connection_timeout().is_zero());
        assert_eq!(zero.operation_timeout(), Duration::from_secs(30));
        assert_eq!(
            zero.producer_options().send_timeout,
            Some(Duration::from_secs(30))
        );
        assert_eq!(zero.producer_options().batch_size, Some(1000));
        assert_eq!(
            zero.producer_options().batch_timeout,
            Some(Duration::from_millis(10))
        );
        let negative = Options::from_config(&json!({"send-timeout":-1})).unwrap();
        assert_eq!(
            negative.producer_options().send_timeout,
            Some(Duration::ZERO)
        );
    }

    #[tokio::test]
    async fn native_client_settings_round_trip_and_preserve_legacy_topic_binding() {
        let uri = "pulsar://localhost/events?protocol=canal-json&enable-tidb-extension=true&send-timeout=99&compression=zlib";
        let mut replica = crate::config_binding::replica_defaults();
        replica["sink"]["pulsar_config"] =
            json!({"operation-timeout":2,"send-timeout":7,"compression-type":"lz4"});
        crate::native_create::runtime_guard(&replica, uri)
            .await
            .unwrap();
        let crate::mq::Spec::Pulsar(spec) = crate::mq::Spec::native(uri, &replica).unwrap() else {
            panic!()
        };
        let configured = spec.native_options.as_ref().unwrap();
        assert_eq!(configured.operation_timeout_ns, 2_000_000_000);
        assert_eq!(configured.send_timeout_ns, 7_000_000_000);
        assert_eq!(configured.compression, Compression::Lz4); // URI values are not applied by the Go constructor.
        let saved = serde_json::to_value(&spec).unwrap();
        let restored: crate::pulsar::Spec = serde_json::from_value(saved).unwrap();
        assert_eq!(restored, spec);
        let mut legacy = spec.clone();
        legacy.native_options = None;
        assert_eq!(
            crate::pulsar::Pulsar::shared_topic_format(&spec).unwrap(),
            crate::pulsar::Pulsar::shared_topic_format(&legacy).unwrap()
        );
        assert_eq!(
            serde_json::to_value(spec.without_inline_auth().as_ref()).unwrap(),
            serde_json::to_value(legacy).unwrap()
        );
        replica["sink"]["pulsar_config"]["pulsar-producer-cache-size"] = json!(5);
        assert!(crate::native_create::runtime_guard(&replica, uri)
            .await
            .is_err());
    }
}
