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
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn redo_collector_count_is_enabled_separately_and_preserves_explicit_zero() {
        for count in [0, 1, 3, 8192] {
            let replica = json!({"event_collector_batch_count":7,"event_collector_batch_bytes":11,
                "consistent":{"level":"eventual","event_collector_batch_count":count}});
            let value = Spec::from_consistent(&replica).unwrap();
            assert_eq!(value, Some(count));
            let spec = Spec::redo(value).unwrap().unwrap();
            assert_eq!(
                spec.resolve(4096, 0),
                Limits::new(i64::from(count), 64 << 20)
            );
            assert_eq!(
                Spec::from_replica(&replica).unwrap().unwrap().count,
                Some(7)
            );
            assert_eq!(
                Spec::from_replica(&replica).unwrap().unwrap().bytes,
                Some(11)
            );
        }
        assert_eq!(Spec::redo(None).unwrap(), None);
        for count in [json!(-1), json!(8193), json!("3"), json!(1.5), json!(true)] {
            let mut replica =
                json!({"consistent":{"level":"none","event_collector_batch_count":count}});
            assert_eq!(Spec::from_consistent(&replica).unwrap(), None);
            replica["consistent"]["level"] = json!("eventual");
            assert!(Spec::from_consistent(&replica).is_err());
        }
        assert!(Spec::redo(Some(8193)).is_err());
    }
    #[test]
    fn native_batch_limits_match_reference_dynamic_stream_batches() {
        let fixture: Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/event-collector-batch-native.json"
        ))
        .unwrap();
        assert_eq!(fixture["cases"].as_array().unwrap().len(), 10);
        for case in fixture["cases"].as_array().unwrap() {
            let limits = Limits::new(
                case["count"].as_i64().unwrap(),
                case["bytes"].as_i64().unwrap(),
            );
            let extra = case["event_extra_size"].as_u64().unwrap();
            let mut batches = Vec::<Vec<Value>>::new();
            let mut batch = Vec::new();
            let mut bytes = 0;
            let class = |event: &Value| Class {
                group: event["group"].as_u64().unwrap() as u8,
                batchable: event["kind"] != "control",
            };
            for event in case["input"].as_array().unwrap() {
                if !batch.is_empty()
                    && !limits.may_append(batch.len(), bytes, class(&batch[0]), class(event))
                {
                    batches.push(std::mem::take(&mut batch));
                    bytes = 0;
                }
                batch.push(event.clone());
                // This test uses the reference event sizes including its
                // measured wrapper, rather than Rust allocation sizes.
                bytes += event["size"].as_u64().unwrap() + extra;
            }
            if !batch.is_empty() {
                batches.push(batch);
            }
            assert_eq!(json!(batches), case["batches"], "{}", case["name"]);
        }
    }

    #[test]
    fn optional_native_batch_limits_preserve_zero_and_sink_inheritance() {
        assert_eq!(Spec::from_replica(&json!({})).unwrap(), None);
        for (replica, expected) in [
            (
                json!({"event_collector_batch_count":0}),
                Limits::new(0, 4096),
            ),
            (json!({"event_collector_batch_bytes":0}), Limits::new(15, 0)),
            (
                json!({"event_collector_batch_count":3,"event_collector_batch_bytes":19}),
                Limits::new(3, 19),
            ),
        ] {
            let spec = Spec::from_replica(&replica).unwrap().unwrap();
            assert_eq!(spec.resolve(15, 4096), expected);
            assert_eq!(serde_json::from_value::<Spec>(json!(spec)).unwrap(), spec);
        }
        for replica in [
            json!({"event_collector_batch_count":-1}),
            json!({"event_collector_batch_count":8193}),
            json!({"event_collector_batch_count":"3"}),
            json!({"event_collector_batch_bytes":-1}),
            json!({"event_collector_batch_bytes":true}),
            json!({"event_collector_batch_bytes":u64::MAX}),
        ] {
            assert!(Spec::from_replica(&replica).is_err(), "{replica}");
        }
    }
}
