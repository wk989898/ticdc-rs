//! Producer URL binding precedes client identity, timeout and enum validation.
use super::retry::{integer, Error};
use crate::go_uri::Uri;
use serde_json::Value;

pub(crate) const ALL: i16 = -1;

#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct Bound {
    pub auto_create: Option<bool>,
    required_acks: Option<i64>,
}

pub(super) fn boolean(bytes: &[u8]) -> Result<bool, Error> {
    match bytes {
        b"1" | b"t" | b"T" | b"TRUE" | b"true" | b"True" => Ok(true),
        b"" | b"0" | b"f" | b"F" | b"FALSE" | b"false" | b"False" => Ok(false),
        _ => Err(Error::wrapped(format!(
            "strconv.ParseBool: parsing {}: invalid syntax",
            crate::replica_validation::go_quote::quote_bytes(bytes)
        ))),
    }
}

impl Bound {
    pub(crate) fn bind(uri: &Uri) -> Result<Self, Error> {
        let first = |key: &str| {
            uri.query
                .get(key.as_bytes())
                .and_then(|values| values.first())
        };
        // Gin's declaration order binds the boolean before required-acks.
        let auto_create = first("auto-create-topic")
            .map(|value| boolean(value))
            .transpose()?;
        let required_acks = first("required-acks")
            .map(|value| integer(value, 64))
            .transpose()?;
        Ok(Self {
            auto_create,
            required_acks,
        })
    }

    pub(crate) fn configured(self, configured: Option<&Value>) -> Result<Option<i16>, Error> {
        let file = configured
            .and_then(|value| value.get("required_acks"))
            .filter(|value| !value.is_null())
            .map(|value| {
                value
                    .as_i64()
                    .ok_or_else(|| Error::wrapped("required_acks must be an integer"))
            })
            .transpose()?;
        // WithOverride preserves a pointed-to file integer when the URI is zero.
        let value = self
            .required_acks
            .filter(|value| *value != 0 || file.is_none())
            .or(file);
        value
            .map(|value| match value {
                -1 | 0 | 1 => Ok(value as i16),
                _ => Err(Error::invalid(format!(
                    "invalid required acks {value}, only support these values: 0(NoResponse), 1(WaitForLocal) and -1(WaitForAll)"
                ))),
            })
            .transpose()
    }

    pub(crate) fn apply_file_overrides(self, configured: &mut Value) {
        // mergo.WithOverride writes through existing non-nil file pointers.
        // A zero URI value leaves that pointer unchanged; absent file pointers
        // are not allocated by merging into the separate URL configuration.
        if let Some(value) = self.required_acks.filter(|value| *value != 0) {
            if let Some(file) = configured.get_mut("required_acks").filter(|v| !v.is_null()) {
                *file = Value::from(value);
            }
        }
        if self.auto_create == Some(true) {
            if let Some(file) = configured
                .get_mut("auto_create_topic")
                .filter(|v| !v.is_null())
            {
                *file = Value::Bool(true);
            }
        }
    }

    pub(crate) fn auto_create(self, configured: Option<&Value>) -> Result<bool, Error> {
        let file = configured
            .and_then(|value| value.get("auto_create_topic"))
            .filter(|value| !value.is_null())
            .map(|value| {
                value
                    .as_bool()
                    .ok_or_else(|| Error::wrapped("auto_create_topic must be a boolean"))
            })
            .transpose()?;
        Ok(self
            .auto_create
            .filter(|value| *value || file.is_none())
            .or(file)
            .unwrap_or(true))
    }
}

/// Commit the file-pointer side effects after sink admission succeeds. The
/// caller edits a private candidate replica, preserving atomic refusal on error.
pub(crate) fn preserve_file_overrides(uri: &str, replica: &mut Value) -> anyhow::Result<()> {
    let bound = Bound::bind(&Uri::parse(uri)?)?;
    if let Some(configured) = replica.pointer_mut("/sink/kafka_config") {
        bound.apply_file_overrides(configured);
    }
    Ok(())
}
