//! Native topic dimensions bind before client identity and socket options.
use super::retry::{integer, Error};
use crate::compat::uri::Uri;
use serde_json::Value;

#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct Bound {
    partitions: Option<i64>,
    replication: Option<i64>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Options {
    pub partitions: Option<i32>,
    pub replication_factor: i32,
}

fn file_integer(configured: Option<&Value>, field: &str, bits: u8) -> Result<Option<i64>, Error> {
    configured
        .and_then(|value| value.get(field))
        .filter(|value| !value.is_null())
        .map(|value| {
            let value = value
                .as_i64()
                .ok_or_else(|| Error::wrapped(format!("{field} must be an integer")))?;
            let valid = match bits {
                32 => (i32::MIN as i64..=i32::MAX as i64).contains(&value),
                16 => (i16::MIN as i64..=i16::MAX as i64).contains(&value),
                _ => unreachable!(),
            };
            if !valid {
                return Err(Error::wrapped(format!(
                    "{field} exceeds the signed {bits}-bit range"
                )));
            }
            Ok(value)
        })
        .transpose()
}

impl Bound {
    pub(crate) fn bind(uri: &Uri) -> Result<Self, Error> {
        let first = |key: &str, bits| {
            uri.query
                .get(key.as_bytes())
                .and_then(|values| values.first())
                .map(|value| integer(value, bits))
                .transpose()
        };
        Ok(Self {
            partitions: first("partition-num", 32)?,
            replication: first("replication-factor", 16)?,
        })
    }

    pub(crate) fn configured(self, configured: Option<&Value>) -> Result<Options, Error> {
        let file_partitions = file_integer(configured, "partition_num", 32)?;
        let file_replication = file_integer(configured, "replication_factor", 16)?;
        let merge = |uri: Option<i64>, file: Option<i64>| {
            uri.filter(|value| *value != 0 || file.is_none()).or(file)
        };
        let partitions = merge(self.partitions, file_partitions).map(|value| value as i32);
        let replication_factor = merge(self.replication, file_replication).unwrap_or(1) as i32;
        validate(partitions, replication_factor)?;
        Ok(Options {
            partitions,
            replication_factor,
        })
    }

    pub(crate) fn apply_file_overrides(self, configured: &mut Value) {
        for (key, value) in [
            ("partition_num", self.partitions),
            ("replication_factor", self.replication),
        ] {
            if let Some(value) = value.filter(|value| *value != 0) {
                if let Some(file) = configured.get_mut(key).filter(|value| !value.is_null()) {
                    *file = Value::from(value);
                }
            }
        }
    }
}

pub(crate) fn validate(partitions: Option<i32>, replication_factor: i32) -> Result<(), Error> {
    if let Some(value) = partitions.filter(|value| *value <= 0) {
        return Err(Error::invalid(format!("invalid partition num {value}")));
    }
    if !(1..=i16::MAX as i32).contains(&replication_factor) {
        return Err(Error::invalid(format!(
            "invalid replication-factor {replication_factor}"
        )));
    }
    Ok(())
}

pub(crate) fn selected(partitions: Option<i32>, actual: i32) -> Result<i32, Error> {
    let selected = partitions.unwrap_or(actual);
    if selected > actual {
        return Err(Error::invalid(format!(
            "the number of partition ({selected}) specified in sink-uri is more than that of actual topic ({actual})"
        )));
    }
    Ok(selected)
}

/// Commit URL overrides to existing file fields only after sink validation.
pub(crate) fn preserve_file_overrides(uri: &str, replica: &mut Value) -> anyhow::Result<()> {
    let bound = Bound::bind(&Uri::parse(uri)?)?;
    if let Some(configured) = replica.pointer_mut("/sink/kafka_config") {
        bound.apply_file_overrides(configured);
    }
    super::acks::preserve_file_overrides(uri, replica)
}
