//! Native producer retry budgets follow the producer URL binder, not metadata retries.
use crate::go_uri::Uri;
use std::{fmt, num::IntErrorKind};

pub(crate) const DEFAULT: u64 = 5;

#[derive(Debug)]
pub(crate) struct Error(String);

impl Error {
    pub(super) fn wrapped(reason: impl fmt::Display) -> Self {
        Self(format!("kafka config invalid: {reason}"))
    }
    pub(super) fn invalid(reason: impl Into<String>) -> Self {
        Self(reason.into())
    }
}
impl fmt::Display for Error {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "[CDC:ErrKafkaInvalidConfig]{}", self.0)
    }
}
impl std::error::Error for Error {}

pub(super) fn integer(bytes: &[u8], bits: u8) -> Result<i64, Error> {
    // Gin binds a present empty integer to zero, including max-retry.
    if bytes.is_empty() {
        return Ok(0);
    }
    let parsed = std::str::from_utf8(bytes).ok().map(str::parse::<i64>);
    if let Some(Ok(value)) = parsed.as_ref() {
        if bits == 64 || (-1_i64 << (bits - 1)..1_i64 << (bits - 1)).contains(value) {
            return Ok(*value);
        }
    }
    let overflow = matches!(parsed, Some(Ok(_)))
        || matches!(parsed, Some(Err(ref error)) if matches!(error.kind(), IntErrorKind::PosOverflow | IntErrorKind::NegOverflow));
    let reason = if overflow {
        "value out of range"
    } else {
        "invalid syntax"
    };
    Err(Error::wrapped(format!(
        "strconv.ParseInt: parsing {}: {reason}",
        crate::replica_validation::go_quote::quote_bytes(bytes)
    )))
}

pub(crate) fn configured(uri: &Uri) -> Result<Option<u64>, Error> {
    let mut retry = None;
    // These earlier fields are bound before max-retry in the original urlConfig.
    // Preserve its integer widths and first-error order before validating clients,
    // timeouts, or the separate codec max-batch-size parameter.
    for (key, bits) in [
        ("partition-num", 32),
        ("replication-factor", 16),
        ("max-message-bytes", 64),
        ("max-retry", 64),
    ] {
        if let Some(bytes) = uri
            .query
            .get(key.as_bytes())
            .and_then(|values| values.first())
        {
            let value = integer(bytes, bits)?;
            if key == "max-retry" {
                retry = Some(u64::try_from(value).unwrap_or(DEFAULT));
            }
        }
    }
    Ok(retry)
}
