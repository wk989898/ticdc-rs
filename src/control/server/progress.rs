//! Coordinator publication is independent of SQL commit and maintainer
//! placement. A coordinator-only failpoint must also work with remote workers.
use super::*;
use std::sync::atomic::Ordering;
use std::time::Instant;

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Record {
    identity: String,
    checkpoint: u64,
    #[serde(default, skip_serializing_if = "is_zero")]
    last_synced: u64,
}

fn is_zero(ts: &u64) -> bool {
    *ts == 0
}

/// The maintainer reads exactly the Coordinator's record. Recreating a feed
/// changes the key and an explicit resume/reset changes the record identity.
#[derive(Clone)]
pub(crate) struct SqlProgress {
    identity: String,
    name: String,
}

impl SqlProgress {
    pub(super) fn new(entry: &Entry) -> Self {
        Self {
            identity: identity(entry),
            name: entry
                .native
                .as_ref()
                .map(|native| format!("{:016x}{:016x}", native.gid.high, native.gid.low))
                .unwrap_or_else(|| "rust".into()),
        }
    }

    fn store(
        &self,
        authority: &crate::presence::Authority,
        feed: &str,
    ) -> crate::presence::ManifestStore {
        authority.checkpoint_store(&format!("{feed}/coordinator/{}", self.name))
    }

    pub(crate) async fn load(
        &self,
        authority: &crate::presence::Authority,
        feed: &str,
    ) -> Result<u64> {
        let Some(bytes) = self.store(authority, feed).load().await? else {
            return Ok(0);
        };
        let saved: Record = serde_json::from_slice(&bytes)?;
        Ok(if saved.identity == self.identity {
            saved.checkpoint
        } else {
            0
        })
    }
}

#[derive(Clone)]
pub(super) struct Published {
    current: Record,
    persisted: Option<Record>,
    store: Option<crate::presence::ManifestStore>,
    flush_at: Instant,
    reload: bool,
}

pub(super) fn identity(entry: &Entry) -> String {
    format!(
        "{:?}/{:?}/{:?}",
        entry.start_ts, entry.checkpoint_override, entry.generation
    )
}

pub(super) fn seed(entry: &Entry) -> u64 {
    entry.checkpoint_override.or(entry.start_ts).unwrap_or(0)
}

impl Published {
    async fn publish(
        &mut self,
        observed: u64,
        frozen: bool,
        manifest: Option<&crate::presence::ManifestStore>,
    ) -> Result<()> {
        if self.reload {
            if let Some(store) = &mut self.store {
                self.persisted = store
                    .load()
                    .await?
                    .map(|bytes| serde_json::from_slice::<Record>(&bytes))
                    .transpose()?;
                if let Some(saved) = self
                    .persisted
                    .as_ref()
                    .filter(|saved| saved.identity == self.current.identity)
                {
                    self.current.checkpoint = self.current.checkpoint.max(saved.checkpoint);
                    self.current.last_synced = self.current.last_synced.max(saved.last_synced);
                }
            }
            self.reload = false;
        }
        if !frozen {
            self.current.checkpoint = self.current.checkpoint.max(observed);
        }
        if self.persisted.as_ref() != Some(&self.current)
            && (frozen || self.flush_at.elapsed() >= Duration::from_secs(1))
        {
            if let Some(store) = &mut self.store {
                // A failed reply can hide a successful CAS. Reload before retrying.
                if let Err(error) = store
                    .commit_at_manifest(serde_json::to_vec(&self.current)?, manifest)
                    .await
                {
                    self.reload = true;
                    return Err(error);
                }
            }
            self.persisted = Some(self.current.clone());
            self.flush_at = Instant::now();
        }
        Ok(())
    }
}

pub(super) async fn run(state: Shared) {
    let mut timer = tokio::time::interval(Duration::from_millis(200));
    timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        timer.tick().await;
        if let Err(error) = round(&state).await {
            log::warn!("coordinator progress: {error:#}");
        }
        let manager = state.lock().await;
        if manager.closing || *manager.fatal.borrow() {
            return;
        }
    }
}

pub(super) async fn round(state: &Shared) -> Result<()> {
    let (mut jobs, manifest) = {
        let manager = state.lock().await;
        if manager.closing || *manager.fatal.borrow() {
            return Ok(());
        }
        let jobs = manager
            .manifest
            .feeds
            .iter()
            .filter(|(id, entry)| {
                entry.state != "removing"
                    && manager
                        .progress_retry
                        .get(*id)
                        .is_none_or(|retry| *retry <= Instant::now())
            })
            .filter_map(|(id, entry)| {
                let identity = identity(entry);
                let mut value = manager
                    .published
                    .get(id)
                    .filter(|value| value.current.identity == identity)
                    .cloned()
                    .unwrap_or_else(|| Published {
                        current: Record {
                            identity,
                            checkpoint: seed(entry),
                            last_synced: 0,
                        },
                        persisted: None,
                        store: manager.progress_store(id),
                        flush_at: Instant::now() - Duration::from_secs(1),
                        reload: true,
                    });
                let delivery = manager
                    .placements
                    .get(id)
                    .and_then(|placement| placement.delivery())
                    .or_else(|| manager.delivery.get(id).map(|delivery| delivery.snapshot()));
                let observed = delivery
                    .as_ref()
                    .and_then(|value| value["checkpoint_tso"].as_u64())
                    .unwrap_or(0)
                    .max(manager.stats.get(id).map_or(seed(entry), |stats| {
                        stats.sink_checkpoint_ts.load(Ordering::Relaxed)
                    }));
                let last = delivery
                    .as_ref()
                    .and_then(|value| value["last_synced_tso"].as_u64())
                    .unwrap_or(0)
                    .max(
                        manager
                            .stats
                            .get(id)
                            .map_or(0, |stats| stats.last_synced_ts.load(Ordering::Relaxed)),
                    );
                if last <= observed {
                    value.current.last_synced = value.current.last_synced.max(last);
                }
                (value.reload
                    || value.persisted.as_ref() != Some(&value.current)
                    || observed > value.current.checkpoint)
                    .then(|| (id.clone(), value, observed))
            })
            .collect::<VecDeque<_>>();
        (jobs, manager.shared.clone())
    };
    let revision = manifest.as_ref().map(|store| store.revision());
    let frozen =
        crate::failpoints::active("ticdc-rs/coordinator/CoordinatorDontUpdateChangefeedCheckpoint")
            .await;
    let mut inflight = tokio::task::JoinSet::new();
    loop {
        while inflight.len() < 8 {
            let Some((id, mut value, observed)) = jobs.pop_front() else {
                break;
            };
            let manifest = manifest.clone();
            inflight.spawn(async move {
                let result = value.publish(observed, frozen, manifest.as_ref()).await;
                (id, value, result)
            });
        }
        let Some(result) = inflight.join_next().await else {
            break;
        };
        let (id, value, result) = result?;
        let mut manager = state.lock().await;
        if manager.shared.as_ref().map(|store| store.revision()) != revision {
            // Refresh CAS revisions and observations on the next round.
            break;
        }
        if manager.manifest.feeds.get(&id).is_some_and(|entry| {
            entry.state != "removing" && identity(entry) == value.current.identity
        }) {
            if let Err(error) = result {
                log::warn!("coordinator progress feed={id}: {error:#}");
                manager
                    .progress_retry
                    .insert(id.clone(), Instant::now() + Duration::from_secs(1));
            } else {
                manager.progress_retry.remove(&id);
            }
            manager.published.insert(id, value);
        }
    }
    state.lock().await.finish_published_progress().await
}

impl Manager {
    // Another owner can only recover confirmed progress from the store.
    pub(super) fn coordinator_checkpoint(&self, id: &str) -> u64 {
        let entry = &self.manifest.feeds[id];
        self.published
            .get(id)
            .and_then(|value| value.persisted.as_ref())
            .filter(|saved| saved.identity == identity(entry))
            .map_or_else(|| seed(entry), |saved| saved.checkpoint.max(seed(entry)))
    }

    pub(super) fn coordinator_last_synced(&self, id: &str) -> u64 {
        self.published
            .get(id)
            .and_then(|p| p.persisted.as_ref())
            .filter(|saved| saved.identity == identity(&self.manifest.feeds[id]))
            .map_or(0, |saved| saved.last_synced)
    }

    pub(super) fn progress_store(&self, id: &str) -> Option<crate::presence::ManifestStore> {
        let progress = SqlProgress::new(&self.manifest.feeds[id]);
        self.base
            .authority
            .as_ref()
            .map(|authority| progress.store(authority, &self.key(id)))
    }

    async fn finish_published_progress(&mut self) -> Result<()> {
        let finished = self
            .finishing
            .iter()
            .filter(|id| {
                self.manifest.feeds.get(*id).is_some_and(|entry| {
                    entry.state == "normal" && self.coordinator_checkpoint(id) >= entry.target_ts
                })
            })
            .cloned()
            .collect::<Vec<_>>();
        if !finished.is_empty() {
            let mut next = self.manifest.clone();
            for id in &finished {
                let feed = next.feeds.get_mut(id).unwrap();
                feed.state = "finished".into();
                feed.draining = false;
                feed.error = None;
                feed.last_error = None;
            }
            self.persist(next).await?;
            for id in finished {
                log::info!("changefeed={id} finished");
            }
        }
        Ok(())
    }
}

#[cfg(test)]
include!("progress/progress_inline_tests.rs");
