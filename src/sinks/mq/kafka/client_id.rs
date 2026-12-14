//! Configured Kafka client identity follows native URI/config precedence.
use anyhow::{ensure, Context, Result};
use serde_json::Value;

pub(crate) fn configured(uri: &str, configured: Option<&Value>) -> Result<String> {
    let uri = crate::go_uri::Uri::parse(uri)?;
    let file = configured
        .and_then(|v| v.get("kafka_client_id"))
        .filter(|v| !v.is_null());
    let first = uri
        .query
        .get(b"kafka-client-id".as_slice())
        .and_then(|v| v.first());
    let id = match first {
        Some(value) if !value.is_empty() || file.is_none() => value.as_slice(),
        _ => file
            .map(|v| {
                v.as_str()
                    .context("Kafka client ID config must be a string")
            })
            .transpose()?
            .unwrap_or_default()
            .as_bytes(),
    };
    validate_bytes(id)?;
    Ok(std::str::from_utf8(id)?.to_owned())
}

pub(crate) fn validate(id: &str) -> Result<()> {
    validate_bytes(id.as_bytes())
}

fn validate_bytes(id: &[u8]) -> Result<()> {
    ensure!(
        id.iter()
            .all(|c| c.is_ascii_alphanumeric() || b"._-".contains(c)),
        "[CDC:ErrKafkaInvalidConfig]invalid kafka client ID {}",
        crate::replica_validation::go_quote::quote_bytes(id)
    );
    Ok(())
}

#[derive(Clone, Debug, serde::Serialize, serde::Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(crate) struct Identity {
    pub keyspace: String,
    pub name: String,
}
impl Identity {
    pub fn native(name: &str) -> Self {
        Self {
            keyspace: "default".into(),
            name: name.into(),
        }
    }
    pub fn resolve(&self, capture: &str, configured: &str) -> Result<String> {
        let id: String = if configured.is_empty() {
            format!("TiCDC_producer_{}_{}_{}", capture, self.keyspace, self.name)
                .chars()
                .map(|character| {
                    if matches!(character, '?' | ':' | ',' | '"') {
                        '_'
                    } else {
                        character
                    }
                })
                .collect()
        } else {
            configured.into()
        };
        validate(&id)?;
        Ok(id)
    }
}
