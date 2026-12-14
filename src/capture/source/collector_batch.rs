//! Native collector limits are independent of sorter/SQL transaction limits.
use anyhow::{ensure, Context, Result};
use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Spec {
    pub count: Option<u32>,
    pub bytes: Option<u64>,
}
impl Spec {
    pub fn redo_count(value: &Value) -> Result<Option<u32>> {
        if value.is_null() {
            return Ok(None);
        }
        let count = value.as_u64().context("invalid redo collector count")?;
        ensure!(count <= 8192, "invalid redo collector count");
        Ok(Some(count as u32))
    }
    pub fn from_consistent(replica: &Value) -> Result<Option<u32>> {
        // Native validation leaves disabled consistency settings inert.
        if replica["consistent"]["level"] != "eventual" {
            return Ok(None);
        }
        Self::redo_count(&replica["consistent"]["event_collector_batch_count"])
    }
    pub fn redo(count: Option<u32>) -> Result<Option<Self>> {
        let Some(count) = count else {
            return Ok(None);
        };
        // Customized max-log-size remains guarded. The pinned redo sink's
        // default byte limit is the 64 MiB default log size, not a SQL packet.
        let spec = Self {
            count: Some(count),
            bytes: Some(64 << 20),
        };
        spec.validate()?;
        Ok(Some(spec))
    }
    pub fn from_replica(replica: &Value) -> Result<Option<Self>> {
        let unsigned = |name: &str| -> Result<Option<u64>> {
            let value = &replica[name];
            if value.is_null() {
                Ok(None)
            } else {
                Ok(Some(
                    value.as_u64().with_context(|| format!("invalid {name}"))?,
                ))
            }
        };
        let count = unsigned("event_collector_batch_count")?;
        ensure!(
            count.is_none_or(|count| count <= 8192),
            "invalid collector count"
        );
        let bytes = unsigned("event_collector_batch_bytes")?;
        let spec = Self {
            count: count.map(|count| count as u32),
            bytes,
        };
        spec.validate()?;
        Ok((count.is_some() || bytes.is_some()).then_some(spec))
    }
    pub fn validate(&self) -> Result<()> {
        ensure!(
            self.count.is_none_or(|count| count <= 8192)
                && self.bytes.is_none_or(|bytes| bytes <= i64::MAX as u64),
            "invalid event collector limits"
        );
        Ok(())
    }
    pub fn resolve(self, count: usize, bytes: u64) -> Limits {
        Limits::new(
            self.count
                .map_or(count.min(i64::MAX as usize) as i64, i64::from),
            self.bytes.unwrap_or(bytes).min(i64::MAX as u64) as i64,
        )
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Limits {
    pub count: usize,
    pub bytes: u64,
}
impl Limits {
    pub fn new(count: i64, bytes: i64) -> Self {
        Self {
            count: count.clamp(1, 8192) as usize,
            bytes: bytes.max(0) as u64,
        }
    }
    pub fn may_append(self, count: usize, bytes: u64, first: Class, next: Class) -> bool {
        // Match dynstream: test the current batch before appending. The last
        // event may exceed the byte limit; its complete allocation stays charged.
        first.batchable
            && next.batchable
            && first.group == next.group
            && if self.bytes == 0 {
                count < self.count
            } else {
                count < self.count * 4 && bytes < self.bytes
            }
    }
}

#[derive(Clone, Copy)]
pub(crate) struct Class {
    pub group: u8,
    pub batchable: bool,
}

#[cfg(test)]
#[path = "collector_batch/tests.rs"]
mod tests;
