//! Per-region 2PC matching and one resolved frontier, backed by the disk sorter.
use crate::{
    cdcpb::event::{LogType, Row},
    sorter::{self, Store},
};
use anyhow::{bail, ensure, Result};
use std::collections::{BTreeSet, HashMap, HashSet};
struct Region {
    initialized: bool,
    resolved: u64,
}
pub struct Pipeline {
    regions: HashMap<u64, Region>,
    resolved: BTreeSet<(u64, u64)>,
    pub store: Store,
    pub checkpoint: u64,
    pub feed: String,
}
impl Pipeline {
    pub(crate) async fn reader(&self, memory: u64) -> Result<Self> {
        Ok(Self {
            regions: HashMap::new(),
            resolved: BTreeSet::new(),
            store: self.store.reader(memory).await?,
            checkpoint: self.checkpoint,
            feed: self.feed.clone(),
        })
    }
    #[cfg(test)]
    pub async fn new(
        ids: impl IntoIterator<Item = u64>,
        checkpoint: u64,
        feed: &str,
        root: &std::path::Path,
        spec: sorter::Spec,
        stats: std::sync::Arc<sorter::Stats>,
    ) -> Result<Self> {
        let store = Store::open(root, feed, spec, stats).await?;
        Ok(Self::with_store(ids, checkpoint, feed, store))
    }

    fn with_store(
        ids: impl IntoIterator<Item = u64>,
        checkpoint: u64,
        feed: &str,
        store: Store,
    ) -> Self {
        let mut pipeline = Self {
            regions: HashMap::new(),
            resolved: BTreeSet::new(),
            store,
            checkpoint,
            feed: feed.into(),
        };
        for id in ids {
            pipeline.insert_region(id, checkpoint);
        }
        pipeline
    }

    pub(crate) async fn new_shared(
        ids: impl IntoIterator<Item = u64>,
        checkpoint: u64,
        feed: &str,
        control: &crate::worker::Control,
        spec: sorter::Spec,
    ) -> Result<Self> {
        let mut store = Store::open_on(
            &control.sorter_dir,
            feed,
            spec,
            control.stats.clone(),
            control.payload_cache.clone(),
            control.node_store.clone(),
        )
        .await?;
        if control.node_store.is_none() && control.ordered_transactions {
            store.use_transaction_order()?;
        }
        Ok(Self::with_store(ids, checkpoint, feed, store))
    }
    pub async fn push(&mut self, region: u64, row: Row) -> Result<()> {
        self.push_admitted(region, row, &mut || std::future::ready(true))
            .await?;
        Ok(())
    }
    /// Only fully assembled data can be declined. The caller must retire the
    /// request and replay that Region before accepting another watermark.
    pub(crate) async fn push_admitted<F, Fut>(
        &mut self,
        region: u64,
        row: Row,
        admit: &mut F,
    ) -> Result<bool>
    where
        F: FnMut() -> Fut,
        Fut: std::future::Future<Output = bool>,
    {
        let state = self
            .regions
            .get_mut(&region)
            .ok_or_else(|| anyhow::anyhow!("unknown region {region}"))?;
        match LogType::try_from(row.r#type)? {
            LogType::Prewrite if state.initialized => self.store.live_prewrite(region, row).await?,
            LogType::Prewrite => self.store.prewrite(region, &row).await?,
            LogType::Commit if !state.initialized => {
                self.store.remember("commits", region, &row).await?
            }
            LogType::Commit => {
                if let Some(row) = self.store.commit(region, row).await? {
                    if row.commit_ts > self.checkpoint {
                        if !admit().await {
                            return Ok(false);
                        }
                        self.store.committed(&row).await?;
                    }
                }
            }
            LogType::Committed => {
                if row.commit_ts > self.checkpoint && !admit().await {
                    return Ok(false);
                }
                if !state.initialized {
                    self.store.remember("scanned", region, &row).await?;
                }
                if row.commit_ts > self.checkpoint {
                    self.store.committed(&row).await?;
                }
            }
            LogType::Rollback if !state.initialized => {
                self.store.remember("rollbacks", region, &row).await?
            }
            LogType::Rollback => self.store.rollback(region, &row).await?,
            LogType::Initialized => {
                ensure!(!state.initialized, "duplicate INITIALIZED");
                if !self
                    .store
                    .initialize_admitted(region, self.checkpoint, admit)
                    .await?
                {
                    return Ok(false);
                }
                state.initialized = true;
            }
            LogType::Unknown => bail!("unknown CDC log type"),
        }
        Ok(true)
    }
    pub fn resolve(&mut self, ids: &[u64], ts: u64) {
        for id in ids {
            if let Some(region) = self.regions.get_mut(id) {
                if region.initialized && ts > region.resolved {
                    self.resolved.remove(&(region.resolved, *id));
                    region.resolved = ts;
                    self.resolved.insert((ts, *id));
                }
            }
        }
    }
    pub async fn restart_region(&mut self, id: u64) -> Result<u64> {
        let region = self
            .regions
            .get_mut(&id)
            .ok_or_else(|| anyhow::anyhow!("unknown region {id}"))?;
        self.store.restart_region(id).await?;
        region.initialized = false;
        // Retained committed rows cover the interval between the global
        // checkpoint and this region's resolved point; do not rescan peers.
        if region.resolved < self.checkpoint {
            self.resolved.remove(&(region.resolved, id));
            region.resolved = self.checkpoint;
            self.resolved.insert((region.resolved, id));
        }
        Ok(region.resolved)
    }
    pub fn region_resolved(&self, id: u64) -> Result<u64> {
        self.regions
            .get(&id)
            .map(|region| region.resolved.max(self.checkpoint))
            .ok_or_else(|| anyhow::anyhow!("unknown region {id}"))
    }
    pub(crate) fn region_initialized(&self, id: u64) -> bool {
        self.regions
            .get(&id)
            .is_some_and(|region| region.initialized)
    }
    /// The caller holds one sorter transaction across the topology change.
    pub async fn replace_regions(&mut self, removed: &[u64], added: &[(u64, u64)]) -> Result<()> {
        let retiring = removed.iter().copied().collect::<HashSet<_>>();
        let mut replacements = HashSet::with_capacity(added.len());
        for &(id, resolved) in added {
            ensure!(replacements.insert(id), "duplicate replacement region {id}");
            ensure!(resolved >= self.checkpoint, "region checkpoint regressed");
            ensure!(
                !self.regions.contains_key(&id) || retiring.contains(&id),
                "replacement overlaps an active region"
            );
        }
        for &id in removed {
            self.store.restart_region(id).await?;
            if let Some(region) = self.regions.remove(&id) {
                self.resolved.remove(&(region.resolved, id));
            }
        }
        for &(id, resolved) in added {
            self.insert_region(id, resolved);
        }
        Ok(())
    }
    pub(crate) async fn rebind_sources(mut self, ids: Vec<u64>, through: u64) -> Result<Self> {
        ensure!(
            self.store.can_resume() && through == self.frontier() && through > self.checkpoint,
            "source handoff has no complete clean prefix"
        );
        ensure!(
            !ids.is_empty()
                && ids
                    .iter()
                    .copied()
                    .collect::<std::collections::BTreeSet<_>>()
                    .len()
                    == ids.len(),
            "invalid replacement source identities"
        );
        self.store.begin().await?;
        for id in self.regions.keys() {
            self.store.restart_region(*id).await?;
        }
        self.store.finish().await?;
        self.regions.clear();
        self.resolved.clear();
        for id in ids {
            self.insert_region(id, through);
        }
        Ok(self)
    }
    fn insert_region(&mut self, id: u64, resolved: u64) {
        if let Some(previous) = self.regions.insert(
            id,
            Region {
                initialized: false,
                resolved,
            },
        ) {
            self.resolved.remove(&(previous.resolved, id));
        }
        self.resolved.insert((resolved, id));
    }
    pub(crate) fn initialized(&self) -> bool {
        !self.regions.is_empty() && self.regions.values().all(|region| region.initialized)
    }
    pub fn frontier(&self) -> u64 {
        self.resolved.first().map_or(self.checkpoint, |&(ts, _)| ts)
    }
    pub async fn acknowledge(&mut self, ts: u64) -> Result<()> {
        ensure!(
            ts >= self.checkpoint && ts <= self.frontier(),
            "acknowledgement is outside the resolved frontier"
        );
        self.store.acknowledge(ts).await?;
        self.checkpoint = ts;
        Ok(())
    }
}

#[cfg(test)]
impl Pipeline {
    async fn ready(&mut self) -> (u64, Vec<Row>) {
        let frontier = self.frontier();
        let mut rows = Vec::new();
        let mut ts = self.store.first(frontier).await.unwrap();
        while let Some(current) = ts {
            let mut after = Vec::new();
            loop {
                let batch = self.store.batch(current, &after, None).await.unwrap();
                if batch.is_empty() {
                    break;
                }
                after = batch.last().unwrap().key.clone();
                rows.extend(batch);
            }
            ts = self.store.next_stamp(current, frontier).await.unwrap();
        }
        (frontier, rows)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    async fn new(ids: impl IntoIterator<Item = u64>, checkpoint: u64) -> Pipeline {
        let root = std::env::temp_dir().join(format!(
            "ticdc-rs-sorter-test-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        Pipeline::new(
            ids,
            checkpoint,
            "unit",
            &root,
            crate::sorter::Spec::default(),
            std::sync::Arc::default(),
        )
        .await
        .unwrap()
    }
    fn row(kind: LogType, key: &str, start: u64, commit: u64, value: &str) -> Row {
        Row {
            r#type: kind as i32,
            key: key.as_bytes().into(),
            start_ts: start,
            commit_ts: commit,
            value: value.as_bytes().into(),
            op_type: 1,
            ..Row::default()
        }
    }
    async fn init(p: &mut Pipeline, id: u64) {
        p.push(id, row(LogType::Initialized, "", 0, 0, ""))
            .await
            .unwrap();
    }
    #[tokio::test]
    async fn collector_admission_waits_for_2pc_and_declines_before_pending() {
        let mut p = new([1], 10).await;
        init(&mut p, 1).await;
        let calls = std::cell::Cell::new(0);
        let mut reject = || {
            calls.set(calls.get() + 1);
            std::future::ready(false)
        };
        let mut prewrite = row(LogType::Prewrite, "a", 11, 0, "new");
        prewrite.old_value = b"old".to_vec();
        assert!(p
            .push_admitted(1, prewrite.clone(), &mut reject)
            .await
            .unwrap());
        assert_eq!(calls.get(), 0);
        assert!(!p
            .push_admitted(1, row(LogType::Commit, "a", 11, 20, ""), &mut reject)
            .await
            .unwrap());
        assert_eq!(calls.get(), 1);
        assert!(p.store.batch(20, &[], None).await.unwrap().is_empty());
        // A malformed transaction must still fail before the admission hook.
        assert!(p
            .push_admitted(1, row(LogType::Commit, "missing", 12, 25, ""), &mut reject)
            .await
            .is_err());
        assert_eq!(calls.get(), 1);
        assert_eq!(p.restart_region(1).await.unwrap(), 10);
        init(&mut p, 1).await;
        p.push(1, prewrite).await.unwrap();
        p.push(1, row(LogType::Commit, "a", 11, 20, ""))
            .await
            .unwrap();
        let rows = p.store.batch(20, &[], None).await.unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].value, b"new");
        assert_eq!(rows[0].old_value, b"old");
    }

    #[tokio::test]
    async fn collector_declined_initialization_preserves_admitted_rows_for_replay() {
        let mut p = new([1], 10).await;
        let calls = std::cell::Cell::new(0);
        let mut admit_first = || {
            calls.set(calls.get() + 1);
            std::future::ready(calls.get() == 1)
        };
        for (key, start, commit) in [("a", 11, 20), ("b", 12, 25)] {
            assert!(p
                .push_admitted(
                    1,
                    row(LogType::Commit, key, start, commit, ""),
                    &mut admit_first
                )
                .await
                .unwrap());
            assert!(p
                .push_admitted(
                    1,
                    row(LogType::Prewrite, key, start, 0, key),
                    &mut admit_first
                )
                .await
                .unwrap());
        }
        assert_eq!(calls.get(), 0);
        assert!(!p
            .push_admitted(1, row(LogType::Initialized, "", 0, 0, ""), &mut admit_first)
            .await
            .unwrap());
        assert_eq!(calls.get(), 2);
        p.resolve(&[1], 100);
        assert_eq!(p.frontier(), 10);
        assert_eq!(p.store.batch(20, &[], None).await.unwrap().len(), 1);
        assert!(p.store.batch(25, &[], None).await.unwrap().is_empty());
        assert_eq!(p.restart_region(1).await.unwrap(), 10);
        for (key, start, commit) in [("a", 11, 20), ("b", 12, 25)] {
            p.push(1, row(LogType::Committed, key, start, commit, key))
                .await
                .unwrap();
        }
        init(&mut p, 1).await;
        p.resolve(&[1], 30);
        assert_eq!(p.ready().await.1.len(), 2);
        assert_eq!(p.checkpoint, 10);
    }

    #[tokio::test]
    async fn collector_admission_ignores_control_and_acknowledged_data() {
        let mut p = new([1], 10).await;
        let mut reject = || std::future::ready(false);
        assert!(!p
            .push_admitted(
                1,
                row(LogType::Committed, "dropped", 11, 20, "new"),
                &mut reject
            )
            .await
            .unwrap());
        assert!(p.store.batch(20, &[], None).await.unwrap().is_empty());
        let mut unexpected = || -> std::future::Ready<bool> {
            panic!("control or acknowledged row consumed data admission")
        };
        for row in [
            row(LogType::Committed, "old", 1, 10, "old"),
            row(LogType::Rollback, "aborted", 5, 0, ""),
            row(LogType::Initialized, "", 0, 0, ""),
            row(LogType::Prewrite, "paired-old", 6, 0, "old"),
            row(LogType::Commit, "paired-old", 6, 9, ""),
            row(LogType::Rollback, "other", 7, 0, ""),
        ] {
            assert!(p.push_admitted(1, row, &mut unexpected).await.unwrap());
        }
        p.resolve(&[1], 30);
        assert!(p.ready().await.1.is_empty());
    }

    #[tokio::test]
    async fn shared_ddl_dml_timestamp_keeps_both_rows_until_the_whole_boundary_is_acknowledged() {
        let mut p = new([1], 10).await;
        init(&mut p, 1).await;
        p.push(1, row(LogType::Committed, "jobs/501", 11, 20, "ddl"))
            .await
            .unwrap();
        p.push(1, row(LogType::Committed, "user/4", 12, 20, "data"))
            .await
            .unwrap();
        assert_eq!(p.checkpoint, 10);
        assert_eq!(p.store.batch(20, &[], None).await.unwrap().len(), 2);
        p.resolve(&[1], 20);
        p.acknowledge(19).await.unwrap();
        assert_eq!(p.store.batch(20, &[], None).await.unwrap().len(), 2);
        p.acknowledge(20).await.unwrap();
        assert!(p.store.batch(20, &[], None).await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn global_frontier_keeps_cross_region_transaction_together() {
        let mut p = new([1, 2], 10).await;
        init(&mut p, 1).await;
        init(&mut p, 2).await;
        p.push(1, row(LogType::Committed, "b", 11, 30, "later"))
            .await
            .unwrap();
        p.push(1, row(LogType::Committed, "a", 11, 20, "first-half"))
            .await
            .unwrap();
        p.resolve(&[1], 40);
        assert_eq!(p.ready().await.0, 10);
        assert!(p.ready().await.1.is_empty());
        p.push(2, row(LogType::Committed, "z", 11, 20, "second-half"))
            .await
            .unwrap();
        p.resolve(&[2], 20);
        let (ts, rows) = p.ready().await;
        assert_eq!(ts, 20);
        assert_eq!(
            rows.iter().map(|r| r.key.clone()).collect::<Vec<_>>(),
            [b"a".to_vec(), b"z".to_vec()]
        );
        assert_eq!(p.checkpoint, 10); // Reading ready rows never acknowledges them.
        assert_eq!(p.ready().await.1.len(), 2);
        p.acknowledge(ts).await.unwrap();
        p.resolve(&[2], 40);
        assert_eq!(p.ready().await.1[0].value, b"later");
    }

    #[tokio::test]
    async fn duplicate_replacements_leave_the_original_region_and_frontier_intact() {
        let mut p = new([1], 10).await;
        init(&mut p, 1).await;
        p.resolve(&[1], 20);
        p.store.begin().await.unwrap();
        assert!(p.replace_regions(&[1], &[(2, 20), (2, 80)]).await.is_err());
        assert!(p.region_initialized(1));
        assert!(p.region_resolved(2).is_err());
        assert_eq!(p.frontier(), 20);
        p.replace_regions(&[1], &[(1, 20)]).await.unwrap();
        p.store.finish().await.unwrap();
        assert!(!p.region_initialized(1));
        assert_eq!(p.frontier(), 20);
    }

    #[tokio::test]
    async fn frontier_tracks_replaced_and_replayed_regions() {
        let mut p = new([1, 2], 10).await;
        init(&mut p, 1).await;
        init(&mut p, 2).await;
        p.resolve(&[1], 40);
        p.resolve(&[2], 30);
        assert_eq!(p.frontier(), 30);

        p.store.begin().await.unwrap();
        p.replace_regions(&[2], &[(3, 25), (4, 35)]).await.unwrap();
        p.store.finish().await.unwrap();
        p.resolve(&[3, 4], 99);
        assert_eq!(p.frontier(), 25);
        init(&mut p, 3).await;
        p.resolve(&[3], 42);
        assert_eq!(p.frontier(), 35);
        assert_eq!(p.restart_region(3).await.unwrap(), 42);
        init(&mut p, 4).await;
        p.resolve(&[4], 45);
        assert_eq!(p.frontier(), 40);
        p.resolve(&[1], 50);
        assert_eq!(p.frontier(), 42);
    }

    #[tokio::test]
    async fn matches_commit_before_scan_prewrite_and_ignores_empty_heartbeat() {
        let mut p = new([1], 10).await;
        p.push(1, row(LogType::Commit, "a", 11, 20, ""))
            .await
            .unwrap();
        p.push(1, row(LogType::Prewrite, "a", 11, 0, "correct"))
            .await
            .unwrap();
        p.push(1, row(LogType::Prewrite, "a", 11, 0, ""))
            .await
            .unwrap();
        p.resolve(&[1], 30);
        assert!(p.ready().await.1.is_empty());
        init(&mut p, 1).await;
        p.resolve(&[1], 30);
        assert_eq!(p.ready().await.1[0].value, b"correct");
    }

    #[tokio::test]
    async fn initial_scan_duplicates_and_rollback_are_safe() {
        let mut p = new([1], 10).await;
        p.push(1, row(LogType::Commit, "a", 11, 20, ""))
            .await
            .unwrap();
        p.push(1, row(LogType::Committed, "a", 11, 20, "once"))
            .await
            .unwrap();
        p.push(1, row(LogType::Committed, "a", 11, 20, "once"))
            .await
            .unwrap();
        p.push(1, row(LogType::Rollback, "b", 12, 0, ""))
            .await
            .unwrap();
        p.push(1, row(LogType::Prewrite, "b", 12, 0, "aborted"))
            .await
            .unwrap();
        p.push(1, row(LogType::Committed, "old", 1, 10, "replay"))
            .await
            .unwrap();
        init(&mut p, 1).await;
        p.resolve(&[1], 30);
        assert_eq!(p.ready().await.1.len(), 1);
        assert_eq!(p.store.prewrite_count().unwrap(), 0);
        assert!(p
            .push(1, row(LogType::Commit, "missing", 12, 25, ""))
            .await
            .is_err());
    }

    #[tokio::test]
    async fn restart_replays_only_after_durable_checkpoint() {
        let mut p = new([1], 20).await;
        init(&mut p, 1).await;
        p.push(1, row(LogType::Committed, "old", 1, 20, "done"))
            .await
            .unwrap();
        p.push(1, row(LogType::Committed, "new", 21, 30, "pending"))
            .await
            .unwrap();
        p.resolve(&[1], 40);
        p.resolve(&[1], 25); // Regressing region watermarks do not regress progress.
        assert_eq!(p.ready().await.0, 40);
        assert_eq!(p.ready().await.1.len(), 1);
        assert_eq!(p.ready().await.1[0].key, b"new");
    }

    #[tokio::test]
    async fn delete_commit_keeps_operation_when_prewrite_is_an_empty_heartbeat() {
        let mut p = new([1], 10).await;
        init(&mut p, 1).await;
        let mut heartbeat = row(LogType::Prewrite, "a", 11, 0, "");
        heartbeat.op_type = 0;
        p.push(1, heartbeat).await.unwrap();
        let mut delete = row(LogType::Commit, "a", 11, 20, "");
        delete.op_type = 2;
        p.push(1, delete).await.unwrap();
        p.resolve(&[1], 30);
        assert_eq!(p.ready().await.1[0].op_type, 2);
    }

    #[tokio::test]
    async fn old_values_survive_delete_heartbeats_and_commit_before_prewrite() {
        let mut p = new([1], 10).await;
        let mut commit = row(LogType::Commit, "a", 11, 20, "");
        commit.op_type = 2;
        p.push(1, commit).await.unwrap();
        p.push(1, row(LogType::Prewrite, "a", 11, 0, ""))
            .await
            .unwrap();
        let mut prewrite = row(LogType::Prewrite, "a", 11, 0, "");
        prewrite.op_type = 2;
        prewrite.old_value = b"old row".to_vec();
        p.push(1, prewrite.clone()).await.unwrap();
        let mut heartbeat = row(LogType::Prewrite, "a", 11, 0, "");
        heartbeat.generation = 3;
        p.push(1, heartbeat).await.unwrap();
        init(&mut p, 1).await;
        p.resolve(&[1], 30);
        assert_eq!(p.ready().await.1[0].old_value, prewrite.old_value);
        let mut update = row(LogType::Prewrite, "b", 12, 0, "new row");
        update.old_value = b"before update".to_vec();
        p.push(1, update).await.unwrap();
        let mut heartbeat = row(LogType::Prewrite, "b", 12, 0, "");
        heartbeat.generation = 3;
        heartbeat.old_value = b"old heartbeat".to_vec();
        p.push(1, heartbeat).await.unwrap();
        p.push(1, row(LogType::Commit, "b", 12, 25, ""))
            .await
            .unwrap();
        assert_eq!(p.ready().await.1[1].value, b"new row");
        assert_eq!(p.ready().await.1[1].old_value, b"before update");
    }
}
