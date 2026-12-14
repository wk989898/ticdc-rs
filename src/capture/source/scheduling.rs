//! Admission for initializing split replicas. Working streams do not consume
//! capacity; every physical table and capture has an independent group.
use super::regions::Split;
use anyhow::Result;
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex, Weak},
};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

#[derive(Clone, Default)]
pub(super) struct Admission {
    limit: Option<usize>,
    groups: Arc<Mutex<BTreeMap<(String, i64), Weak<Semaphore>>>>,
}
impl Admission {
    pub(super) fn new(split: Option<&Split>) -> Self {
        Self {
            // Go accepts any positive int. Counts beyond Tokio's semaphore
            // representation are effectively unbounded for a finite layout.
            limit: split.map(|s| {
                s.tuning
                    .scheduling_task_count_per_node
                    .clamp(1, Semaphore::MAX_PERMITS)
            }),
            groups: Arc::default(),
        }
    }
    pub(super) async fn acquire(
        &self,
        capture: &str,
        physical: Option<i64>,
    ) -> Result<Option<OwnedSemaphorePermit>> {
        let Some((limit, physical)) = self.limit.zip(physical) else {
            return Ok(None);
        };
        let gate = {
            let mut groups = self.groups.lock().unwrap();
            groups.retain(|_, gate| gate.strong_count() != 0);
            let key = (capture.to_owned(), physical);
            match groups.get(&key).and_then(Weak::upgrade) {
                Some(gate) => gate,
                None => {
                    let gate = Arc::new(Semaphore::new(limit));
                    groups.insert(key, Arc::downgrade(&gate));
                    gate
                }
            }
        };
        Ok(Some(gate.acquire_owned().await?))
    }
}

#[cfg(test)]
#[path = "scheduling/tests.rs"]
mod tests;
