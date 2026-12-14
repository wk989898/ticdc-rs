//! Native Kafka socket timeouts retain nanoseconds and independent deadlines.
use crate::go_uri::Uri;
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
                let nanos = crate::go_duration::parse(text)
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
#[path = "timeouts/tests.rs"]
mod tests;
