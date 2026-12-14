//! New topics using all-replica acknowledgements must satisfy broker min ISR.
use super::*;
use std::{fmt, num::IntErrorKind};

#[derive(Debug)]
pub(crate) struct Error(String);
impl fmt::Display for Error {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "[CDC:ErrKafkaAdminAPI]kafka admin API parse-config failed: min.insync.replicas: {}",
            self.0
        )
    }
}
impl std::error::Error for Error {}

fn validate(replication_factor: i32, raw: &[u8]) -> Result<()> {
    let parsed = std::str::from_utf8(raw).ok().map(str::parse::<i64>);
    let minimum = match parsed {
        Some(Ok(value)) => value,
        _ => {
            let reason = if matches!(parsed, Some(Err(ref error)) if matches!(error.kind(), IntErrorKind::PosOverflow | IntErrorKind::NegOverflow))
            {
                "value out of range"
            } else {
                "invalid syntax"
            };
            return Err(Error(format!(
                "strconv.Atoi: parsing {}: {reason}",
                crate::replica_validation::go_quote::quote_bytes(raw)
            ))
            .into());
        }
    };
    if i64::from(replication_factor) < minimum {
        return Err(retry::Error::invalid(format!(
            "TiCDC Kafka sink's `request.required.acks` defaults to -1, TiCDC cannot deliver messages when the `replication-factor` {replication_factor} is smaller than the `min.insync.replicas` {minimum} of broker"
        )).into());
    }
    Ok(())
}

impl Clients {
    pub(super) async fn validate_replication_factor(
        self: &Arc<Self>,
        spec: &Spec,
        cluster: &str,
    ) -> Result<()> {
        if spec.required_acks.unwrap_or(acks::ALL) != acks::ALL {
            return Ok(());
        }
        match self
            .configuration(None, "min.insync.replicas", cluster)
            .await
        {
            Ok(Some(raw)) => validate(spec.replication_factor, raw.as_bytes()),
            Ok(None) => {
                log::warn!("Kafka broker min.insync.replicas not found; skipping replication factor validation");
                Ok(())
            }
            Err(error) => {
                log::warn!("Kafka broker configuration lookup failed; skipping replication factor validation: {error:#}");
                Ok(())
            }
        }
    }
}

#[cfg(test)]
#[path = "replication/tests.rs"]
mod tests;
