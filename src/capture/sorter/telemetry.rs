//! Batch-level counters and timings shared by a changefeed's worker and readers.
use crate::compat::collections::BTreeMap;
use serde::{Deserialize, Serialize};
use std::{sync::Mutex, time::Duration};

// Non-cumulative bins, with the final bin reserved for values above 60 s.
pub(crate) const LIMITS_MS: [u64; 13] =
    [1, 2, 5, 10, 25, 50, 100, 250, 500, 1000, 2500, 10000, 60000];

#[derive(Clone, Default, Serialize, Deserialize)]
pub(crate) struct Sample {
    pub count: u64,
    pub errors: u64,
    pub rows: u64,
    pub bytes: u64,
    pub elapsed_ns: u64,
    pub bins: [u64; LIMITS_MS.len() + 1],
}

pub(crate) type Snapshot = BTreeMap<String, Sample>;

#[derive(Default)]
pub(crate) struct Telemetry(Mutex<Snapshot>);

impl Telemetry {
    pub fn record(
        &self,
        stage: &'static str,
        elapsed: Duration,
        success: bool,
        rows: u64,
        bytes: u64,
    ) {
        let mut samples = self.0.lock().unwrap();
        let sample = if let Some(sample) = samples.get_mut(stage) {
            sample
        } else {
            samples.entry(stage.into()).or_default()
        };
        let ns = elapsed.as_nanos().min(u128::from(u64::MAX)) as u64;
        let bin = LIMITS_MS.partition_point(|ms| ms * 1_000_000 < ns);
        sample.count += 1;
        sample.bins[bin] += 1;
        sample.elapsed_ns = sample.elapsed_ns.saturating_add(ns);
        if success {
            sample.rows += rows;
            sample.bytes += bytes;
        } else {
            sample.errors += 1;
        }
    }

    pub fn snapshot(&self) -> Snapshot {
        self.0.lock().unwrap().clone()
    }

    pub fn replace(&self, snapshot: Snapshot) {
        *self.0.lock().unwrap() = snapshot;
    }
}
