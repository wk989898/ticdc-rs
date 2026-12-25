//! Native codec limits are positive signed Go ints, independently of the
//! transport's request-buffer configuration and broker-adjusted message limit.
use crate::go_uri::Uri;
use serde_json::Value;
use std::{fmt, num::IntErrorKind};

#[derive(Debug)]
pub(crate) struct Error {
    pub code: &'static str,
    message: String,
}
impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "[{}]{}", self.code, self.message)
    }
}
impl std::error::Error for Error {}

fn invalid(field: &str, value: impl fmt::Display) -> Error {
    Error {
        code: "CDC:ErrCodecInvalidConfig",
        message: format!("invalid {field} {value}"),
    }
}

fn integer(bytes: &[u8]) -> Result<i64, Error> {
    // Gin's integer binder treats a present empty parameter as zero.
    if bytes.is_empty() {
        return Ok(0);
    }
    let parsed = std::str::from_utf8(bytes).ok().map(str::parse::<i64>);
    if let Some(Ok(value)) = &parsed {
        return Ok(*value);
    }
    let reason = match parsed {
        Some(Err(ref error))
            if matches!(
                error.kind(),
                IntErrorKind::PosOverflow | IntErrorKind::NegOverflow
            ) =>
        {
            "value out of range"
        }
        _ => "invalid syntax",
    };
    Err(Error {
        code: "CDC:ErrSinkInvalidConfig",
        message: format!(
            "sink config invalid: strconv.ParseInt: parsing {}: {reason}",
            crate::replica_validation::go_quote::quote_bytes(bytes)
        ),
    })
}

fn configured(config: Option<&Value>, pointer: &str) -> Result<Option<i64>, Error> {
    let Some(value) = config
        .and_then(|v| v.pointer(pointer))
        .filter(|v| !v.is_null())
    else {
        return Ok(None);
    };
    value.as_i64().map(Some).ok_or_else(|| Error {
        code: "CDC:ErrSinkInvalidConfig",
        message: format!("sink config invalid: {pointer} must be a signed integer"),
    })
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Limits {
    pub max_message_bytes: i64,
    pub max_batch_size: i64,
}
impl Default for Limits {
    fn default() -> Self {
        Self {
            max_message_bytes: 10 * 1024 * 1024,
            max_batch_size: 16,
        }
    }
}
impl Limits {
    pub fn apply(&mut self, uri: &Uri, config: Option<&Value>) -> Result<(), Error> {
        let query = |key: &str| -> Result<Option<i64>, Error> {
            uri.query
                .get(key.as_bytes())
                .and_then(|v| v.first())
                .map(|v| integer(v))
                .transpose()
        };
        // Bind the complete query before mutating the config, in the native
        // urlConfig declaration order. Duplicate query values use the first.
        let batch = query("max-batch-size")?;
        let bytes = query("max-message-bytes")?;
        let file_batch = configured(config, "/codec_config/max_batch_size")?;
        let file_bytes = configured(config, "/max_message_bytes")?;
        // mergo.WithOverride descends through an existing file pointer and
        // keeps its value when the URI integer is empty (zero). A URI zero
        // still applies when no file pointer exists.
        let merge = |uri: Option<i64>, file: Option<i64>, current| {
            uri.filter(|value| *value != 0 || file.is_none())
                .or(file)
                .unwrap_or(current)
        };
        self.max_batch_size = merge(batch, file_batch, self.max_batch_size);
        self.max_message_bytes = merge(bytes, file_bytes, self.max_message_bytes);
        Ok(())
    }

    pub fn validate(&self) -> Result<(), Error> {
        if self.max_message_bytes <= 0 {
            return Err(invalid("max-message-bytes", self.max_message_bytes));
        }
        if self.max_batch_size <= 0 {
            return Err(invalid("max-batch-size", self.max_batch_size));
        }
        Ok(())
    }
}

pub(crate) fn validate_sizes(bytes: usize, batch: usize) -> Result<(), Error> {
    Limits {
        max_message_bytes: i64::try_from(bytes).map_err(|_| invalid("max-message-bytes", bytes))?,
        max_batch_size: i64::try_from(batch).map_err(|_| invalid("max-batch-size", batch))?,
    }
    .validate()
}

pub(crate) fn transport_max_bytes(requested: usize) -> usize {
    // The pinned librdkafka message.max.bytes range is 1000..=1_000_000_000.
    // This transport buffer does not replace the requested encoder limit.
    requested.saturating_add(128).clamp(1000, 1_000_000_000)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn original() -> Value {
        serde_json::from_str(include_str!(
            "../../../tests/fixtures/codec-config-original-assertions.json"
        ))
        .unwrap()
    }

    fn assert_values(actual: &Limits, expected: &Value) {
        assert_eq!(
            actual.max_message_bytes,
            expected["max_message_bytes"].as_i64().unwrap()
        );
        assert_eq!(
            actual.max_batch_size,
            expected["max_batch_size"].as_i64().unwrap()
        );
    }

    fn assert_error(result: &Result<(), Error>, nil: bool, code: &Value, text: &Value) {
        assert_eq!(result.is_ok(), nil, "{result:?}");
        if let Err(error) = result {
            assert_eq!(error.code, code.as_str().unwrap());
            assert_eq!(error.to_string(), text.as_str().unwrap());
        }
    }

    fn verify_original(root: &str, expected_assertions: usize, expected_calls: usize) {
        let fixture = original();
        assert_eq!(fixture["original_assertions"], 9);
        assert_eq!(fixture["config_calls"], 3);
        let rows: Vec<_> = fixture["observations"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|row| row["root"] == root)
            .collect();
        assert_eq!(rows.len(), expected_assertions + expected_calls);
        let uri = rows
            .iter()
            .find(|row| row["helper"] == "Apply")
            .map(|row| Uri::parse(row["uri"].as_str().unwrap()));
        let mut last: Option<Result<(), Error>> = None;
        let (mut assertions, mut calls) = (0, 0);
        for (index, row) in rows.iter().enumerate() {
            assert_eq!(row["sequence"], index + 1);
            if row["kind"] == "config_call" {
                let mut limits = Limits::default();
                let result = match row["helper"].as_str().unwrap() {
                    "Apply" => {
                        assert_values(&limits, &row["before"]);
                        limits.apply(uri.as_ref().unwrap().as_ref().unwrap(), None)
                    }
                    "Validate" => {
                        // Preserve the original cfg := NewConfig followed by the
                        // two case-table assignments, including both defaults.
                        match calls {
                            0 => limits.max_message_bytes = 0,
                            1 => limits.max_batch_size = 0,
                            _ => panic!("unknown original adjustment"),
                        }
                        assert_values(&limits, &row["before"]);
                        limits.validate()
                    }
                    other => panic!("unmapped original method {other}"),
                };
                assert_values(&limits, &row["after"]);
                assert_error(
                    &result,
                    row["error_nil"].as_bool().unwrap(),
                    &row["error_code"],
                    &row["error"],
                );
                last = Some(result);
                calls += 1;
                continue;
            }
            assertions += 1;
            match row["helper"].as_str().unwrap() {
                "NoError" => {
                    assert_eq!(row["nil"], true);
                    assert!(uri.as_ref().unwrap().is_ok());
                }
                "True" => {
                    assert_eq!(row["actual"], true);
                    assert!(!last.as_ref().unwrap().as_ref().unwrap_err().code.is_empty());
                }
                "Equal" => {
                    assert_eq!(row["expected"], row["actual"]);
                    assert_eq!(
                        last.as_ref().unwrap().as_ref().unwrap_err().code,
                        row["expected"].as_str().unwrap()
                    );
                }
                "ErrorContains" => {
                    assert!(fixture["expected_error_contains"]
                        .as_array()
                        .unwrap()
                        .contains(&row["expected"]));
                    assert!(last
                        .as_ref()
                        .unwrap()
                        .as_ref()
                        .unwrap_err()
                        .to_string()
                        .contains(row["expected"].as_str().unwrap()));
                }
                other => panic!("unmapped original assertion {other}"),
            }
        }
        assert_eq!((assertions, calls), (expected_assertions, expected_calls));
    }

    #[test]
    fn original_apply_returns_sink_invalid_config_for_query_binding_error() {
        verify_original(
            "TestApplyReturnsSinkInvalidConfigForQueryBindingError",
            3,
            1,
        );
    }

    #[test]
    fn original_validate_message_limits() {
        verify_original("TestValidateMessageLimits", 6, 2);
    }

    #[test]
    fn actual_go_codec_limit_boundaries_and_query_binding() {
        let fixture = original();
        let rows = fixture["supplemental_observations"].as_array().unwrap();
        assert!(rows.len() >= 108);
        for row in rows {
            let before = &row["before"];
            let mut limits = Limits {
                max_message_bytes: before["max_message_bytes"].as_i64().unwrap(),
                max_batch_size: before["max_batch_size"].as_i64().unwrap(),
            };
            let result = match row["helper"].as_str().unwrap() {
                "Apply" => limits.apply(&Uri::parse(row["uri"].as_str().unwrap()).unwrap(), None),
                "Validate" => limits.validate(),
                other => panic!("unmapped additional Go method {other}"),
            };
            assert_values(&limits, &row["after"]);
            assert_error(
                &result,
                row["error_nil"].as_bool().unwrap(),
                &row["error_code"],
                &row["error"],
            );
        }
    }

    #[test]
    fn actual_go_api_file_uri_and_producer_limit_precedence() {
        let fixture: Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/codec-file-limit-api-witnesses.json"
        ))
        .unwrap();
        let rows = fixture["cases"].as_array().unwrap();
        assert_eq!(rows.len(), 252);
        for row in rows {
            let uri = Uri::parse(row["uri"].as_str().unwrap()).unwrap();
            let mut limits = Limits::default();
            assert_values(&limits, &row["before"]);
            let result = limits.apply(&uri, Some(&row["file_config"]));
            let error = &row["apply_error"];
            assert_error(
                &result,
                error["nil"].as_bool().unwrap(),
                &error["code"],
                &error["message"],
            );
            assert_values(&limits, &row["after"]);
            if result.is_ok() {
                let error = &row["validation_error"];
                assert_error(
                    &limits.validate(),
                    error["nil"].as_bool().unwrap(),
                    &error["code"],
                    &error["message"],
                );
                // The real Go sink helper replaces the requested byte limit with
                // its supplied producer limit after applying file and URI values.
                limits.max_message_bytes = row["producer_limit"].as_i64().unwrap();
            }
            let helper_result = result.and_then(|_| limits.validate());
            assert_eq!(
                helper_result.is_ok(),
                row["helper_error"]["nil"].as_bool().unwrap()
            );
            if let Err(error) = helper_result {
                assert_eq!(row["helper_error"]["code"], "CDC:ErrSinkInvalidConfig");
                assert!(row["helper_error"]["message"]
                    .as_str()
                    .unwrap()
                    .contains(&error.to_string()));
            } else {
                assert_values(&limits, &row["helper_config"]);
            }
        }
    }
}
