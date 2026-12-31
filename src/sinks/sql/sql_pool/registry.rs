//! Retain independent data/control pools across dispatcher requests while
//! the feed's coordinator assignment and downstream configuration are unchanged.
use super::Pool;
use crate::compat::collections::BTreeMap;
use crate::presence::Authority;
use anyhow::{ensure, Context, Result};
use std::{
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::sync::watch;

pub(crate) struct Pools {
    pub dml: Arc<Pool>,
    pub control: Arc<Pool>,
}
impl Pools {
    async fn open(uri: &str) -> Result<Arc<Self>> {
        let dml = Pool::open(uri).await?;
        match crate::sql_control::open(uri).await {
            Ok(control) => Ok(Arc::new(Self { dml, control })),
            Err(error) => {
                let _ = dml.close().await;
                Err(error)
            }
        }
    }
    async fn close(&self) -> Result<()> {
        let dml = self.dml.close().await;
        let control = self.control.close().await;
        dml?;
        control?;
        Ok(())
    }
}
struct Entry {
    parent: u64,
    uri: String,
    pools: Arc<Pools>,
    // Keep each empty sorter with its own dispatcher and scratch directory.
    ordered: BTreeMap<String, Box<crate::pipeline::Pipeline>>,
}
#[derive(Default)]
struct State {
    closed: bool,
    entries: BTreeMap<String, Entry>,
}
#[derive(Clone)]
pub(crate) struct Registry {
    state: Arc<Mutex<State>>,
    finished: watch::Receiver<bool>,
}
impl Registry {
    pub fn new(
        registration: Authority,
        mut stopped: watch::Receiver<bool>,
        mut failed: watch::Receiver<bool>,
    ) -> Self {
        let (finished, completion) = watch::channel(false);
        let registry = Self {
            state: Arc::default(),
            finished: completion,
        };
        let weak = Arc::downgrade(&registry.state);
        tokio::spawn(async move {
            loop {
                let prune = async {
                    tokio::time::sleep(Duration::from_millis(500)).await;
                    let Some(state) = weak.upgrade() else {
                        return false;
                    };
                    if let Err(error) = Self::prune(&state, &registration).await {
                        log::debug!("SQL pool assignment check: {error:#}");
                    }
                    true
                };
                tokio::select! { biased;
                    _ = crate::presence::fenced(&mut stopped) => break,
                    _ = crate::presence::fenced(&mut failed) => break,
                    alive = prune => if !alive { break; },
                }
            }
            if let Some(state) = weak.upgrade() {
                let entries = {
                    let mut state = state.lock().unwrap();
                    state.closed = true;
                    std::mem::take(&mut state.entries)
                };
                if *failed.borrow() {
                    log::warn!(
                        "dispatcher orchestrator local fence triggered; capture={}",
                        registration.capture_id
                    );
                }
                log::info!(
                    "stopping dispatcher manager write path; capture={} pools={}",
                    registration.capture_id,
                    entries.len()
                );
                for entry in entries.into_values() {
                    if let Err(error) = entry.pools.close().await {
                        log::debug!("closing retired SQL pool: {error}");
                    }
                }
            }
            finished.send_replace(true);
        });
        registry
    }
    pub(crate) fn take_ordered(
        &self,
        feed: &str,
        parent: u64,
        role: &str,
    ) -> Option<Box<crate::pipeline::Pipeline>> {
        let mut state = self.state.lock().unwrap();
        let entry = state.entries.get_mut(feed)?;
        (entry.parent == parent).then_some(())?;
        entry.ordered.remove(role)
    }

    pub(crate) fn put_ordered(
        &self,
        parent: u64,
        role: String,
        pipeline: Box<crate::pipeline::Pipeline>,
    ) {
        let mut state = self.state.lock().unwrap();
        if let Some(entry) = state
            .entries
            .get_mut(&pipeline.feed)
            .filter(|e| e.parent == parent)
        {
            entry.ordered.insert(role, pipeline);
        }
    }

    pub async fn wait_closed(&self) -> Result<()> {
        let mut finished = self.finished.clone();
        while !*finished.borrow_and_update() {
            finished
                .changed()
                .await
                .context("SQL pool cleanup task stopped before draining")?;
        }
        Ok(())
    }
    pub async fn release_idle_roles(&self, feed: &str, parent: u64) -> Result<usize> {
        let pool = self
            .state
            .lock()
            .unwrap()
            .entries
            .get(feed)
            .filter(|entry| entry.parent <= parent)
            .map(|entry| entry.pools.dml.clone());
        match pool {
            Some(pool) => Ok(pool.release_idle_roles().await?),
            None => Ok(0),
        }
    }
    async fn prune(state: &Arc<Mutex<State>>, authority: &Authority) -> Result<()> {
        let entries = state
            .lock()
            .unwrap()
            .entries
            .iter()
            .map(|(feed, entry)| (feed.clone(), entry.parent, entry.pools.clone()))
            .collect::<Vec<_>>();
        for batch in entries.chunks(128) {
            let identities = batch
                .iter()
                .map(|(feed, parent, _)| (feed.clone(), *parent))
                .collect::<Vec<_>>();
            if authority.assignments_unchanged(&identities).await? {
                continue;
            }
            for (feed, parent, pool) in batch {
                if authority.assignment(feed).await?.as_ref().map(|(_, r)| r) == Some(parent) {
                    continue;
                }
                let removed = {
                    let mut state = state.lock().unwrap();
                    if state
                        .entries
                        .get(feed)
                        .is_some_and(|e| e.parent == *parent && Arc::ptr_eq(&e.pools, pool))
                    {
                        state.entries.remove(feed)
                    } else {
                        None
                    }
                };
                if let Some(entry) = removed {
                    entry.pools.close().await?;
                }
            }
        }
        Ok(())
    }
    /// The dispatcher's per-feed lane serializes callers of this method.
    pub async fn get(&self, feed: &str, parent: u64, uri: &str) -> Result<Arc<Pools>> {
        let old = {
            let mut state = self.state.lock().unwrap();
            ensure!(!state.closed, "SQL pool registry is stopped");
            if let Some(entry) = state.entries.get(feed) {
                if entry.parent == parent
                    && entry.uri == uri
                    && !entry.pools.dml.slots.is_closed()
                    && !entry.pools.control.slots.is_closed()
                {
                    return Ok(entry.pools.clone());
                }
            }
            state.entries.remove(feed)
        };
        if let Some(entry) = old {
            if let Err(error) = entry.pools.close().await {
                log::debug!("replacing SQL pool: {error}");
            }
        }
        let pool = Pools::open(uri).await?;
        let inserted = {
            let mut state = self.state.lock().unwrap();
            if state.closed {
                false
            } else {
                state.entries.insert(
                    feed.into(),
                    Entry {
                        parent,
                        uri: uri.into(),
                        pools: pool.clone(),
                        ordered: BTreeMap::new(),
                    },
                );
                true
            }
        };
        if !inserted {
            pool.close().await?;
            anyhow::bail!("SQL pool registry stopped while connecting");
        }
        Ok(pool)
    }
}
