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
mod tests;
