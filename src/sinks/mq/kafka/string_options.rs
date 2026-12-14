//! Native string URL options merge through existing non-nil file pointers.
use super::retry::Error;
use crate::{go_uri::Uri, kafka_wire::Version};
use serde_json::Value;

const FIELDS: [(&str, &str); 6] = [
    ("kafka-version", "kafka_version"),
    ("compression", "compression"),
    ("kafka-client-id", "kafka_client_id"),
    ("dial-timeout", "dial_timeout"),
    ("write-timeout", "write_timeout"),
    ("read-timeout", "read_timeout"),
];

pub(super) fn json_string(mut bytes: &[u8]) -> String {
    let mut output = String::with_capacity(bytes.len());
    while !bytes.is_empty() {
        match std::str::from_utf8(bytes) {
            Ok(text) => {
                output.push_str(text);
                break;
            }
            Err(error) => {
                let valid = error.valid_up_to();
                output.push_str(std::str::from_utf8(&bytes[..valid]).unwrap());
                // Go's JSON encoder replaces each invalid byte, including
                // every byte of a truncated multibyte sequence.
                output.push('\u{fffd}');
                bytes = &bytes[valid + 1..];
            }
        }
    }
    output
}

pub(crate) fn configured(
    uri: &Uri,
    configured: Option<&Value>,
    key: &str,
    field: &str,
) -> Result<Option<String>, Error> {
    let query = uri.query.get(key.as_bytes()).and_then(|v| v.first());
    let file = configured
        .and_then(|v| v.get(field))
        .filter(|v| !v.is_null());
    match query {
        Some(value) if !value.is_empty() || file.is_none() => Ok(Some(json_string(value))),
        _ => file
            .map(|v| {
                v.as_str()
                    .map(str::to_owned)
                    .ok_or_else(|| Error::wrapped(format!("{field} must be a string")))
            })
            .transpose(),
    }
}

pub(crate) fn parse_version(raw: &str) -> Result<Version, Error> {
    Version::parse(raw).map_err(|_| {
        let parts: Vec<_> = raw.split('.').collect();
        let legacy = raw.starts_with('0');
        // Sarama validates the entire decimal syntax before scanning uint64s.
        let syntax = parts.len() == if legacy { 4 } else { 3 }
            && (!legacy || parts[0] == "0")
            && parts
                .iter()
                .all(|part| !part.is_empty() && part.bytes().all(|byte| byte.is_ascii_digit()));
        let reason = if let Some(part) = parts
            .iter()
            .find(|part| syntax && part.parse::<u64>().is_err())
        {
            format!(
                "strconv.ParseUint: parsing {}: value out of range",
                crate::replica_validation::go_quote::quote_bytes(part.as_bytes())
            )
        } else {
            format!("invalid version `{raw}`")
        };
        Error::wrapped(reason)
    })
}

pub(crate) fn apply_file_overrides(uri: &Uri, configured: &mut Value) {
    for (key, field) in FIELDS {
        if let Some(value) = uri
            .query
            .get(key.as_bytes())
            .and_then(|values| values.first())
            .filter(|value| !value.is_empty())
        {
            if let Some(file) = configured.get_mut(field).filter(|value| !value.is_null()) {
                *file = Value::String(json_string(value));
            }
        }
    }
}

/// Admission commits these mutations only after all sink checks succeed.
pub(crate) fn preserve_file_overrides(uri: &str, replica: &mut Value) -> anyhow::Result<()> {
    let parsed = Uri::parse(uri)?;
    if let Some(configured) = replica.pointer_mut("/sink/kafka_config") {
        apply_file_overrides(&parsed, configured);
    }
    super::topic_dimensions::preserve_file_overrides(uri, replica)
}
