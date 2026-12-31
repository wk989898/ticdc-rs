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
#[derive(Clone, Serialize, Deserialize)]
pub(crate) struct SqlProgress {
    // This descriptor travels with native SQL assignments. Keep the durable
    // checkpoint record and the assignment's outer wire format unchanged.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub(crate) low_latency: bool,
    identity: String,
    name: String,
}

impl SqlProgress {
    pub(super) fn new(entry: &Entry) -> Self {
        Self {
            low_latency: entry.low_latency(),
            identity: identity(entry),
            name: entry
                .native
                .as_ref()
                .map(|native| format!("{:016x}{:016x}", native.gid.high, native.gid.low))
                .unwrap_or_else(|| "rust".into()),
        }
    }

    pub(crate) fn native(&self) -> bool {
        self.name != "rust"
    }

    pub(crate) fn catalog_key(&self, feed: &str) -> String {
        format!("{feed}/catalog/{}", self.name)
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

#[cfg(test)]
impl SqlProgress {
    // Live fixtures run the real workers without a Manager. Give each feed
    // one identity across restarts and publish only observed sink progress.
    pub(crate) fn for_test_feed(feed: &str) -> Self {
        Self {
            low_latency: false,
            identity: feed.to_owned(),
            name: "rust".into(),
        }
    }

    pub(crate) async fn publish_for_test(
        &self,
        authority: &crate::presence::Authority,
        feed: &str,
        observed: u64,
    ) -> Result<()> {
        let mut published = Published {
            current: Record {
                identity: self.identity.clone(),
                checkpoint: 0,
                last_synced: 0,
            },
            persisted: None,
            store: Some(self.store(authority, feed)),
            flush_at: Instant::now() - Duration::from_secs(1),
            reload: true,
        };
        published.publish(observed, false, None).await?;
        ensure!(
            self.load(authority, feed).await? == observed,
            "coordinator did not persist the observed checkpoint"
        );
        Ok(())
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
    fn flush_due(&self, observed: u64, frozen: bool) -> bool {
        let elapsed = self.flush_at.elapsed();
        if frozen || elapsed >= Duration::from_secs(1) {
            return true;
        }
        // A delayed sink may confirm several seconds of source progress
        // in one round. Catch up sooner only for newly covered data. Keep
        // idle heartbeats on the normal cadence and bound metadata writes.
        elapsed >= Duration::from_millis(400)
            && self.persisted.as_ref().is_some_and(|saved| {
                saved.identity == self.current.identity
                    && self.current.last_synced > saved.checkpoint
                    && (observed.max(self.current.checkpoint) >> 18)
                        .saturating_sub(saved.checkpoint >> 18)
                        >= 1000
            })
    }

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
        if self.persisted.as_ref() != Some(&self.current) && self.flush_due(observed, frozen) {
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
            self.confirm();
        }
        Ok(())
    }

    fn confirm(&mut self) {
        self.persisted = Some(self.current.clone());
        self.flush_at = Instant::now();
    }

    fn batchable(&self, observed: u64, frozen: bool) -> bool {
        self.store.is_some() && !self.reload && self.flush_due(observed, frozen)
    }
}

type Job = (String, Published, u64);

async fn publish_batch(
    jobs: &mut [Job],
    frozen: bool,
    manifest: Option<&crate::presence::ManifestStore>,
) -> Result<()> {
    let mut updates = Vec::with_capacity(jobs.len());
    for (_, value, observed) in jobs.iter_mut() {
        if !frozen {
            value.current.checkpoint = value.current.checkpoint.max(*observed);
        }
        if value.persisted.as_ref() != Some(&value.current) {
            updates.push((
                value.store.as_mut().context("missing checkpoint store")?,
                serde_json::to_vec(&value.current)?,
            ));
        }
    }
    if !updates.is_empty() {
        crate::presence::ManifestStore::commit_progress(updates, manifest).await?;
        for (_, value, _) in jobs {
            if value.persisted.as_ref() != Some(&value.current) {
                value.confirm();
            }
        }
    }
    Ok(())
}

pub(super) async fn run(state: Shared) {
    let mut timer = tokio::time::interval(Duration::from_millis(50));
    let mut tick = 0u8;
    timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        timer.tick().await;
        let only_fast = tick != 0;
        tick = (tick + 1) % 4;
        if let Err(error) = round_for(&state, only_fast).await {
            log::warn!("coordinator progress: {error:#}");
        }
        let manager = state.lock().await;
        if manager.closing || *manager.fatal.borrow() {
            return;
        }
    }
}

pub(super) async fn round(state: &Shared) -> Result<()> {
    round_for(state, false).await
}

async fn round_for(state: &Shared, only_fast: bool) -> Result<()> {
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
                (!only_fast || entry.low_latency())
                    && entry.state != "removing"
                    && !entry.draining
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
                let (observed, last) = manager.observed_progress(id, entry);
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
    // Reloads and failed batches always run individually. A stale key or
    // uncertain reply cannot repeatedly poison the same group of feeds.
    let mut ready = VecDeque::new();
    let mut singles = VecDeque::new();
    for job in jobs.drain(..) {
        if job.1.batchable(job.2, frozen) {
            ready.push_back(job);
        } else {
            singles.push_back(job);
        }
    }
    let mut inflight = tokio::task::JoinSet::new();
    loop {
        while inflight.len() < 8 {
            let mut batch = if !ready.is_empty() {
                ready.drain(..ready.len().min(64)).collect::<Vec<_>>()
            } else if let Some(job) = singles.pop_front() {
                vec![job]
            } else {
                break;
            };
            let manifest = manifest.clone();
            inflight.spawn(async move {
                let result = if batch.len() == 1 {
                    let (_, value, observed) = &mut batch[0];
                    value.publish(*observed, frozen, manifest.as_ref()).await
                } else {
                    publish_batch(&mut batch, frozen, manifest.as_ref()).await
                };
                (batch, result)
            });
        }
        let Some(result) = inflight.join_next().await else {
            break;
        };
        let (batch, result) = result?;
        let mut manager = state.lock().await;
        if manager.shared.as_ref().map(|store| store.revision()) != revision {
            // Refresh CAS revisions and observations on the next round.
            break;
        }
        if let (true, Err(error)) = (batch.len() > 1, &result) {
            log::warn!(
                "checkpoint batch failed, reloading {} feeds individually: {:#}",
                batch.len(),
                error
            );
            for (id, mut value, observed) in batch {
                value.reload = true;
                singles.push_back((id, value, observed));
            }
            continue;
        }
        for (id, value, _) in batch {
            if manager.manifest.feeds.get(&id).is_some_and(|entry| {
                entry.state != "removing" && identity(entry) == value.current.identity
            }) {
                if let Err(error) = &result {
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

    // A native SQL catalog head is a schema barrier. Row delivery may have
    // advanced past it since the last periodic coordinator flush.
    fn observed_progress(&self, id: &str, entry: &Entry) -> (u64, u64) {
        let delivery = self
            .placements
            .get(id)
            .and_then(|placement| placement.delivery())
            .or_else(|| self.delivery.get(id).map(|delivery| delivery.snapshot()));
        let observed = delivery
            .as_ref()
            .and_then(|value| value["checkpoint_tso"].as_u64())
            .unwrap_or(0)
            .max(self.stats.get(id).map_or(seed(entry), |stats| {
                stats.sink_checkpoint_ts.load(Ordering::Relaxed)
            }));
        let last = delivery
            .as_ref()
            .and_then(|value| value["last_synced_tso"].as_u64())
            .unwrap_or(0)
            .max(
                self.stats
                    .get(id)
                    .map_or(0, |stats| stats.last_synced_ts.load(Ordering::Relaxed)),
            );
        (observed, last)
    }

    /// A pause acknowledgement must not race the periodic checkpoint writer.
    /// The draining manifest fences prior rounds. Publish the last confirmed
    /// delivery before clearing draining and accepting a sink change.
    pub(super) async fn publish_drained(&mut self, id: &str, ts: u64) -> Result<()> {
        let entry = &self.manifest.feeds[id];
        ensure!(
            entry.draining && entry.state == "stopped",
            "paused changefeed state changed"
        );
        if crate::failpoints::active(
            "ticdc-rs/coordinator/CoordinatorDontUpdateChangefeedCheckpoint",
        )
        .await
        {
            return Ok(());
        }
        let (observed, last) = self.observed_progress(id, entry);
        let checkpoint = ts.max(observed).max(self.coordinator_checkpoint(id));
        let mut last_synced = self.coordinator_last_synced(id);
        if last <= checkpoint {
            last_synced = last_synced.max(last);
        }
        let mut value = Published {
            current: Record {
                identity: identity(entry),
                checkpoint,
                last_synced,
            },
            persisted: None,
            store: self.progress_store(id),
            flush_at: Instant::now() - Duration::from_secs(1),
            reload: true,
        };
        value
            .publish(checkpoint, false, self.shared.as_ref())
            .await?;
        self.published.insert(id.into(), value);
        self.progress_retry.remove(id);
        Ok(())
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
mod tests {
    use super::*;

    #[tokio::test]
    async fn early_publication_requires_new_data_and_a_large_confirmed_advance() {
        let saved = Record {
            identity: "feed".to_owned(),
            checkpoint: (1000 << 18) + 1,
            last_synced: 900 << 18,
        };
        let mut progress = Published {
            current: saved.clone(),
            persisted: Some(saved.clone()),
            store: None,
            flush_at: Instant::now() - Duration::from_millis(500),
            reload: false,
        };
        let caught_up = 2000 << 18;
        assert!(!progress.flush_due(caught_up, false)); // idle
        progress.current.last_synced = 1500 << 18;
        assert!(!progress.flush_due(caught_up - 1, false));
        assert!(progress.flush_due(caught_up, false));
        progress.flush_at = Instant::now();
        progress.publish(caught_up, false, None).await.unwrap();
        assert_eq!(progress.current.checkpoint, caught_up);
        assert_eq!(
            progress.persisted.as_ref().unwrap().checkpoint,
            saved.checkpoint
        );
        progress.flush_at -= Duration::from_millis(500);
        progress.publish(caught_up, false, None).await.unwrap();
        assert_eq!(progress.persisted.as_ref().unwrap().checkpoint, caught_up);
        progress.publish(4000 << 18, true, None).await.unwrap();
        assert_eq!(progress.persisted.as_ref().unwrap().checkpoint, caught_up);
    }

    #[tokio::test]
    async fn native_sql_detail_returns_published_progress_without_opening_the_sink() {
        let (mut manager, _) = super::super::tests::manager();
        let directory = manager.directory.clone();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let uri = format!("mysql://root@{}", listener.local_addr().unwrap());
        let mut entry: Entry = serde_json::from_value(json!({
            "id":"test", "table":"test.items", "snapshot":false, "start_ts":100,
            "batch_size":8, "state":"normal"
        }))
        .unwrap();
        entry.native = Some(crate::native_create::Feed {
            ordered_transactions: false,
            sink_uri: uri.clone(),
            downstream: Some(uri),
            replica: crate::config_binding::replica_defaults(),
            created_at: String::new(),
            gid: crate::native_create::Gid::new(),
            epoch: None,
            creator_version: None,
        });
        let saved = Record {
            identity: identity(&entry),
            checkpoint: 200,
            last_synced: 175,
        };
        manager.manifest.feeds.insert("test".into(), entry);
        manager.published.insert(
            "test".into(),
            Published {
                current: Record {
                    checkpoint: 300,
                    ..saved.clone()
                },
                persisted: Some(saved),
                store: None,
                flush_at: Instant::now(),
                reload: false,
            },
        );
        let detail = get_feed(
            State(Arc::new(Mutex::new(manager))),
            Path("test".into()),
            Query(ApiQuery::default()),
            None,
            Default::default(),
        );
        let response = tokio::select! {
            _ = listener.accept() => panic!("changefeed detail opened the SQL sink"),
            result = detail => result.unwrap_or_else(|e| panic!("detail failed: {:?}", e.0)),
        };
        let bytes = axum::body::to_bytes(response.into_body(), 1 << 20)
            .await
            .unwrap();
        let info: Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(info["state"], "normal");
        assert_eq!(info["checkpoint_ts"], 200);
        assert_eq!(info["resolved_ts"], 200);
        fs::remove_dir_all(directory).unwrap();
    }

    #[tokio::test]
    async fn pause_publishes_final_sql_delivery_beyond_the_ddl_barrier() {
        let (mut manager, _) = super::super::tests::manager();
        let entry: Entry = serde_json::from_value(json!({
            "id":"test", "table":"test.items", "snapshot":false,"batch_size":8,
            "state":"stopped","draining":true,"start_ts":100
        }))
        .unwrap();
        manager.manifest.feeds.insert("test".into(), entry);
        let stats = manager.stats.entry("test".into()).or_default();
        stats.sink_checkpoint_ts.store(300, Ordering::Relaxed);
        stats.last_synced_ts.store(280, Ordering::Relaxed);
        manager.publish_drained("test", 200).await.unwrap();
        assert_eq!(manager.coordinator_checkpoint("test"), 300);
        assert_eq!(manager.coordinator_last_synced("test"), 280);
        fs::remove_dir_all(&manager.directory).unwrap();
    }

    #[tokio::test]
    async fn coordinator_exposes_only_confirmed_progress_for_the_current_incarnation() {
        let (mut manager, _) = super::super::tests::manager();
        let entry: Entry = serde_json::from_value(json!({
            "id":"test","table":"test.items","snapshot":false,"batch_size":8,
            "state":"stopped","error":null,"start_ts":100
        }))
        .unwrap();
        let saved = Record {
            identity: identity(&entry),
            checkpoint: 200,
            last_synced: 175,
        };
        manager.manifest.feeds.insert("test".into(), entry);
        manager.published.insert(
            "test".into(),
            Published {
                current: Record {
                    checkpoint: 300,
                    ..saved.clone()
                },
                persisted: Some(saved),
                store: None,
                flush_at: Instant::now() - Duration::from_secs(1),
                reload: false,
            },
        );

        let state = Arc::new(Mutex::new(manager));
        assert_eq!(state.lock().await.coordinator_checkpoint("test"), 200);
        assert_eq!(state.lock().await.coordinator_last_synced("test"), 175);
        round(&state).await.unwrap();
        assert_eq!(state.lock().await.coordinator_checkpoint("test"), 300);

        for token in ["rewind-1", "rewind-2"] {
            {
                let mut manager = state.lock().await;
                let mut next = manager.manifest.clone();
                let entry = next.feeds.get_mut("test").unwrap();
                entry.checkpoint_override = Some(150);
                entry.generation = Some(token.into());
                manager.persist(next).await.unwrap();
                assert_eq!(manager.coordinator_checkpoint("test"), 150);
                assert_eq!(manager.coordinator_last_synced("test"), 0);
                assert!(!manager.stats.contains_key("test"));
            }
            round(&state).await.unwrap();
            assert_eq!(state.lock().await.coordinator_checkpoint("test"), 150);

            let mut manager = state.lock().await;
            manager
                .stats
                .entry("test".into())
                .or_default()
                .sink_checkpoint_ts
                .store(250, Ordering::Relaxed);
            manager.published.get_mut("test").unwrap().flush_at -= Duration::from_secs(1);
            drop(manager);
            round(&state).await.unwrap();
            assert_eq!(state.lock().await.coordinator_checkpoint("test"), 250);
        }
        fs::remove_dir_all(&state.lock().await.directory).unwrap();
    }

    #[tokio::test]
    async fn coordinator_progress_isolates_a_stalled_and_failed_feed() {
        let (mut manager, _) = super::super::tests::manager();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let channel = tonic::transport::Endpoint::from_shared(format!(
            "http://{}",
            listener.local_addr().unwrap()
        ))
        .unwrap()
        .connect_lazy();
        for id in ["a", "b"] {
            let entry: Entry = serde_json::from_value(json!({
                "id":id, "table":"test.items", "snapshot":false, "start_ts":100,
                "batch_size":8, "state":"normal", "error":null, "target_ts":200,
            }))
            .unwrap();
            manager.manifest.feeds.insert(id.into(), entry);
            manager
                .stats
                .entry(id.into())
                .or_default()
                .sink_checkpoint_ts
                .store(200, Ordering::Relaxed);
        }
        manager.published.insert(
            "a".into(),
            Published {
                current: Record {
                    identity: identity(&manager.manifest.feeds["a"]),
                    checkpoint: 100,
                    last_synced: 0,
                },
                persisted: None,
                store: Some(crate::presence::ManifestStore::pending_test_store(channel)),
                flush_at: Instant::now(),
                reload: true,
            },
        );
        manager.finishing.insert("b".into());
        let state = Arc::new(Mutex::new(manager));
        let publication = tokio::spawn({
            let state = state.clone();
            async move { round(&state).await }
        });
        let (socket, _) = listener.accept().await.unwrap();
        tokio::time::timeout(Duration::from_secs(1), async {
            loop {
                if state.lock().await.coordinator_checkpoint("b") == 200 {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("a stalled feed held the manager or blocked an unrelated checkpoint");
        drop(listener);
        drop(socket);
        publication.await.unwrap().unwrap();
        let manager = state.lock().await;
        assert!(manager.progress_retry.contains_key("a"));
        assert_eq!(manager.manifest.feeds["b"].state, "finished");
        fs::remove_dir_all(&manager.directory).unwrap();
    }

    #[test]
    fn coordinator_reads_legacy_progress_without_creating_event_evidence() {
        let bytes = br#"{"identity":"previous","checkpoint":123}"#;
        let saved: Record = serde_json::from_slice(bytes).unwrap();
        assert_eq!(saved.checkpoint, 123);
        assert_eq!(saved.last_synced, 0);
        assert_eq!(serde_json::to_vec(&saved).unwrap(), bytes);
    }
}
