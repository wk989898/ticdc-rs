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
include!("pipeline/pipeline_inline_tests.rs");

#[cfg(test)]
#[path = "pipeline/tests.rs"]
mod tests;
