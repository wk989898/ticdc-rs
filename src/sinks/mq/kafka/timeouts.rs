//! Native Kafka socket timeouts retain nanoseconds and independent deadlines.
use crate::compat::uri::Uri;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{fmt, time::Duration};

pub(crate) const KEYS: [&str; 3] = ["dial-timeout", "read-timeout", "write-timeout"];

#[derive(Debug)]
pub(crate) struct Error(String);
impl Error {
    pub(crate) fn code(&self) -> &'static str {
        "CDC:ErrKafkaInvalidConfig"
    }
}
impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "[{}]{}", self.code(), self.0)
    }
}
impl std::error::Error for Error {}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(crate) struct Spec {
    pub dial_timeout: i64,
    pub read_timeout: i64,
    pub write_timeout: i64,
}
impl Default for Spec {
    fn default() -> Self {
        Self {
            dial_timeout: 10_000_000_000,
            read_timeout: 10_000_000_000,
            write_timeout: 10_000_000_000,
        }
    }
}
impl Spec {
    pub(crate) fn apply(&mut self, uri: &Uri, configured: Option<&Value>) -> Result<(), Error> {
        // Native options.Apply validates and assigns Dial, Write, then Read.
        // A later invalid field preserves the assignments already made.
        for (key, field, target) in [
            ("dial-timeout", "dial_timeout", &mut self.dial_timeout),
            ("write-timeout", "write_timeout", &mut self.write_timeout),
            ("read-timeout", "read_timeout", &mut self.read_timeout),
        ] {
            let query = uri.query.get(key.as_bytes()).and_then(|v| v.first());
            let file = configured
                .and_then(|v| v.get(field))
                .filter(|v| !v.is_null())
                .map(|v| {
                    v.as_str().map(str::as_bytes).ok_or_else(|| {
                        Error(format!("kafka config invalid: {field} must be a string"))
                    })
                })
                .transpose()?;
            // An empty URI string does not overwrite an existing file string.
            let text = query
                .map(Vec::as_slice)
                .filter(|v| !v.is_empty())
                .or(file)
                .filter(|v| !v.is_empty());
            if let Some(text) = text {
                let nanos = crate::compat::duration::parse(text)
                    .map_err(|error| Error(format!("kafka config invalid: {error}")))?;
                if nanos <= 0 {
                    return Err(Error(format!("{key} must be greater than zero")));
                }
                *target = nanos;
            }
        }
        Ok(())
    }

    pub(crate) fn configured(uri: &Uri, config: Option<&Value>) -> Result<Option<Self>, Error> {
        let mut spec = Self::default();
        spec.apply(uri, config)?;
        // None is the native ten-second default. Keep old binding bytes stable.
        Ok((spec != Self::default()).then_some(spec))
    }

    pub(crate) fn validate(&self) -> Result<(), Error> {
        for (key, value) in [
            ("dial-timeout", self.dial_timeout),
            ("write-timeout", self.write_timeout),
            ("read-timeout", self.read_timeout),
        ] {
            if value <= 0 {
                return Err(Error(format!("{key} must be greater than zero")));
            }
        }
        Ok(())
    }

    pub(crate) fn dial(self) -> Duration {
        Duration::from_nanos(self.dial_timeout as u64)
    }
    pub(crate) fn read(self) -> Duration {
        Duration::from_nanos(self.read_timeout as u64)
    }
    pub(crate) fn write(self) -> Duration {
        Duration::from_nanos(self.write_timeout as u64)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{json, Value};

    fn fixture() -> Value {
        serde_json::from_str(include_str!(
            "../../../../tests/fixtures/kafka-timeout-original-assertions.json"
        ))
        .unwrap()
    }

    #[test]
    fn original_timeout_defaults_and_uri_values() {
        let mut options = Spec::default();
        assert_eq!(options.dial_timeout, 10_000_000_000);
        assert_eq!(options.read_timeout, 10_000_000_000);
        assert_eq!(options.write_timeout, 10_000_000_000);
        let uri = Uri::parse(
        "kafka://127.0.0.1:9092/kafka-test?dial-timeout=5s&read-timeout=1000ms&write-timeout=2m",
    )
    .unwrap();
        options.apply(&uri, None).unwrap();
        assert_eq!(options.dial_timeout, 5_000_000_000);
        assert_eq!(options.read_timeout, 1_000_000_000);
        assert_eq!(options.write_timeout, 120_000_000_000);
        let data = fixture();
        let call = data["observations"]
            .as_array()
            .unwrap()
            .iter()
            .find(|row| row["root"] == "TestTimeout" && row["kind"] == "config_call")
            .unwrap();
        assert_eq!(serde_json::to_value(options).unwrap(), call["after"]);
    }

    #[test]
    fn original_apply_rejects_each_non_positive_timeout() {
        let data = fixture();
        let calls = data["observations"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|row| {
                row["root"] == "TestApplyRejectsNonPositiveTimeout" && row["kind"] == "config_call"
            })
            .collect::<Vec<_>>();
        assert_eq!(calls.len(), 6);
        for call in calls {
            let uri = Uri::parse(call["uri"].as_str().unwrap()).unwrap();
            let mut options = Spec::default();
            let error = options.apply(&uri, None).unwrap_err();
            let parameter = call["test"].as_str().unwrap().split_once('/').unwrap().1;
            let field = parameter.split_once('=').unwrap().0;
            assert!(error
                .to_string()
                .contains(&format!("{field} must be greater than zero")));
            assert_eq!(error.code(), "CDC:ErrKafkaInvalidConfig");
            assert_eq!(error.code(), call["error_code"].as_str().unwrap());
            assert_eq!(error.to_string(), call["error"].as_str().unwrap());
            assert_eq!(serde_json::to_value(options).unwrap(), call["after"]);
        }
    }

    #[test]
    fn timeout_file_uri_boundaries_and_error_order() {
        let data = fixture();
        let rows = data["supplemental_observations"].as_array().unwrap();
        assert_eq!(rows.len(), 121);
        for row in rows {
            let mut options = Spec::default();
            let uri = Uri::parse(row["uri"].as_str().unwrap()).unwrap();
            let result = options.apply(&uri, Some(&row["file"]));
            assert_eq!(result.is_ok(), row["error_nil"].as_bool().unwrap(), "{row}");
            if let Err(error) = result {
                assert_eq!(error.code(), row["error_code"].as_str().unwrap());
                assert_eq!(error.to_string(), row["error"].as_str().unwrap());
            }
            assert_eq!(
                serde_json::to_value(options).unwrap(),
                row["after"],
                "{row}"
            );
        }
        let configured = json!({"dial_timeout":"5s","read_timeout":"1ns","write_timeout":"2m"});
        let options = Spec::configured(
            &Uri::parse("kafka://host/topic?dial-timeout=").unwrap(),
            Some(&configured),
        )
        .unwrap()
        .unwrap();
        assert_eq!(options.dial(), Duration::from_secs(5));
        assert_eq!(options.read(), Duration::from_nanos(1));
        assert_eq!(options.write(), Duration::from_secs(120));
        assert!(Spec::configured(
            &Uri::parse("kafka://host/topic?dial-timeout=10s").unwrap(),
            None
        )
        .unwrap()
        .is_none());
    }
}
