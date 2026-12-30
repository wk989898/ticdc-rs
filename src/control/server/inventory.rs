//! Retry a complete native inventory only when its revision proof changed.
use anyhow::Result;
use std::{fmt, future::Future, time::Duration};

use super::{exists, progress, ApiError, Config, Manager, RedoLaunch, Shared, StatusCode};
use std::sync::Arc;

// The coordinator can pause, replace or reassign a feed while a peer is
// answering. Validate the observed feed, not unrelated manifest revisions.
#[derive(PartialEq)]
struct Revision {
    state: String,
    progress: String,
    native: Option<(u64, u64, Option<u64>)>,
    placement: Option<(String, u64)>,
    worker: Option<tokio::task::Id>,
}

impl Revision {
    fn new(manager: &Manager, id: &str) -> Self {
        let entry = &manager.manifest.feeds[id];
        Self {
            state: entry.state.clone(),
            progress: progress::identity(entry),
            native: entry
                .native
                .as_ref()
                .map(|n| (n.gid.low, n.gid.high, n.epoch)),
            placement: manager
                .placements
                .get(id)
                .map(|p| (p.work.target.clone(), p.authority.epoch)),
            worker: manager.workers.get(id).map(|w| w.task.id()),
        }
    }
}

/// Capture only owned inputs. Network reads and retry sleeps must not hold the
/// manager mutex. Remote assignment comparisons still fence each observation.
pub(super) struct Target {
    revision: Revision,
    pub(super) feed: String,
    pub(super) config: Config,
    pub(super) downstream: String,
    pub(super) cluster_id: u64,
    pub(super) authority: Option<crate::presence::Authority>,
    pub(super) redo: Option<RedoLaunch>,
    pub(super) filtered: bool,
    pub(super) blackhole: bool,
    pub(super) local: Option<tokio::task::AbortHandle>,
    pub(super) stats: Option<Arc<crate::sorter::Stats>>,
}

impl Target {
    pub(super) fn new(manager: &Manager, id: &str) -> Result<Self> {
        let entry = &manager.manifest.feeds[id];
        Ok(Self {
            revision: Revision::new(manager, id),
            feed: manager.key(id),
            config: manager.config(id),
            downstream: entry.downstream(&manager.base.downstream).to_owned(),
            cluster_id: manager.manifest.binding.cluster_id,
            authority: manager.base.authority.clone(),
            redo: manager.redo(id)?,
            filtered: entry.filter.is_some(),
            blackhole: entry.blackhole(),
            local: manager
                .workers
                .get(id)
                .filter(|_| !manager.placements.contains_key(id))
                .map(|w| w.task.abort_handle()),
            stats: manager.stats.get(id).cloned(),
        })
    }

    pub(super) fn active(&self) -> bool {
        self.revision.state == "normal"
    }

    pub(super) fn placement(&self) -> Option<&str> {
        self.revision
            .placement
            .as_ref()
            .map(|(capture, _)| capture.as_str())
    }

    pub(super) async fn validate(&self, state: &Shared, id: &str) -> Result<(), ApiError> {
        let manager = state.lock().await;
        exists(&manager, id)?;
        if self.feed != manager.key(id) || self.revision != Revision::new(&manager, id) {
            return Err(ApiError(
                StatusCode::CONFLICT,
                "changefeed changed during inventory read".into(),
            ));
        }
        Ok(())
    }
}

#[derive(Debug)]
pub(super) struct Changed(pub(super) &'static str);
impl fmt::Display for Changed {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} dispatcher inventory changed during the read", self.0)
    }
}
impl std::error::Error for Changed {}

pub(super) async fn read<T, F, Fut>(mut snapshot: F) -> Result<T>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<T>>,
{
    for attempt in 0..5 {
        match snapshot().await {
            Err(error) if error.is::<Changed>() && attempt < 4 => {
                // Discard every partial observation. The next attempt reloads
                // the layout, parent, actors and final revision comparisons.
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            result => return result,
        }
    }
    unreachable!()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[tokio::test]
    async fn inventory_retry_returns_only_the_fresh_revision_after_a_read_race() {
        let calls = AtomicUsize::new(0);
        let current = read(|| async {
            let revision = calls.fetch_add(1, Ordering::SeqCst) + 1;
            if revision < 3 {
                return Err(anyhow::Error::new(Changed("SQL")).context("native tables"));
            }
            Ok(vec![(revision, "current physical dispatcher")])
        })
        .await
        .unwrap();
        assert_eq!(current, vec![(3, "current physical dispatcher")]);
        assert_eq!(calls.load(Ordering::SeqCst), 3);
    }

    #[tokio::test]
    async fn inventory_retry_stops_after_five_revision_races_without_an_inventory() {
        let calls = AtomicUsize::new(0);
        let error = read::<Vec<String>, _, _>(|| async {
            calls.fetch_add(1, Ordering::SeqCst);
            Err(Changed("redo").into())
        })
        .await
        .unwrap_err();
        assert!(error.is::<Changed>());
        assert_eq!(
            error.to_string(),
            "redo dispatcher inventory changed during the read"
        );
        assert_eq!(calls.load(Ordering::SeqCst), 5);
    }

    #[tokio::test]
    async fn inventory_retry_preserves_authority_and_network_errors_immediately() {
        for fenced in [true, false] {
            let calls = AtomicUsize::new(0);
            let error = read::<Vec<String>, _, _>(|| async {
                calls.fetch_add(1, Ordering::SeqCst);
                if fenced {
                    Err(crate::presence::AssignmentChanged.into())
                } else {
                    anyhow::bail!("peer connection failed")
                }
            })
            .await
            .unwrap_err();
            assert_eq!(calls.load(Ordering::SeqCst), 1);
            if fenced {
                assert!(error.is::<crate::presence::AssignmentChanged>());
            } else {
                assert_eq!(error.to_string(), "peer connection failed");
            }
        }
    }
}
