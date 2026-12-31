//! Admission for initializing split replicas. Working streams do not consume
//! capacity; every physical table and capture has an independent group.
use super::regions::Split;
use crate::compat::collections::BTreeMap;
use anyhow::Result;
use std::sync::{Arc, Mutex, Weak};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

type Groups = BTreeMap<(String, i64), Weak<Semaphore>>;

#[derive(Clone, Default)]
pub(super) struct Admission {
    limit: Option<usize>,
    groups: Arc<Mutex<Groups>>,
}
impl Admission {
    pub(super) fn new(split: Option<&Split>) -> Self {
        Self {
            // TiCDC accepts any positive int. Counts beyond Tokio's semaphore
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
mod tests {
    use super::*;
    use std::time::Duration;

    #[tokio::test]
    async fn large_native_scheduling_counts_do_not_panic_or_truncate_to_zero() {
        for limit in [
            Semaphore::MAX_PERMITS,
            Semaphore::MAX_PERMITS + 1,
            i64::MAX as usize,
        ] {
            let split = Split {
                threshold: 1,
                per_span: 1,
                write_threshold: 0,
                check_splittable: true,
                tuning: super::super::regions::Tuning {
                    scheduling_task_count_per_node: limit,
                    ..Default::default()
                },
            };
            let admission = Admission::new(Some(&split));
            let permit = admission.acquire("a", Some(100)).await.unwrap();
            assert!(permit.is_some());
            let groups = admission.groups.lock().unwrap();
            let gate = groups.values().next().unwrap().upgrade().unwrap();
            assert_eq!(
                gate.available_permits(),
                limit.min(Semaphore::MAX_PERMITS) - 1
            );
        }
    }
    #[tokio::test]
    async fn split_initialization_capacity_is_per_physical_table_and_capture() {
        for limit in [1, 3] {
            let split = Split {
                threshold: 1,
                per_span: 1,
                write_threshold: 0,
                check_splittable: true,
                tuning: super::super::regions::Tuning {
                    scheduling_task_count_per_node: limit,
                    ..Default::default()
                },
            };
            let admission = Admission::new(Some(&split));
            let mut active = Vec::new();
            for _ in 0..limit {
                active.push(admission.acquire("a", Some(100)).await.unwrap());
            }
            assert!(tokio::time::timeout(
                Duration::from_millis(10),
                admission.clone().acquire("a", Some(100)),
            )
            .await
            .is_err());
            let other_table = admission.acquire("a", Some(102)).await.unwrap();
            let other_capture = admission.acquire("b", Some(100)).await.unwrap();
            assert!(other_table.is_some() && other_capture.is_some());
            assert!(admission.acquire("a", None).await.unwrap().is_none());
            assert!(Admission::default()
                .acquire("a", Some(100))
                .await
                .unwrap()
                .is_none());
            // Working, failed and cancelled initializations all release their
            // owned permit. A cancelled waiter must not consume the next slot.
            active.pop();
            let next =
                tokio::time::timeout(Duration::from_secs(1), admission.acquire("a", Some(100)))
                    .await
                    .unwrap()
                    .unwrap();
            assert!(next.is_some());
            drop((active, next, other_table, other_capture));
            let last = admission.acquire("c", Some(104)).await.unwrap();
            assert_eq!(admission.groups.lock().unwrap().len(), 1);
            drop(last);
        }
    }
}
