//! Native cache affinity: assignment releases same-cache dependers; commits
//! release dependers that join different caches. SQL execution stays FIFO.
#[cfg(test)]
#[path = "schedule/pinned_mysql_sink_tests.rs"]
mod pinned_mysql_sink_tests;

use anyhow::{Context, Result};
use std::collections::{BTreeMap, BTreeSet, VecDeque};

struct Dependency {
    writer: Option<u32>,
    done: bool,
}

pub(super) struct Node {
    primary: i64,
    target: String,
    rows: usize,
    dependencies: BTreeMap<u64, Dependency>,
    following: BTreeSet<u64>,
    writer: Option<u32>,
    pub done: bool,
}
struct Lane {
    target: String,
    cache: usize,
    queue: VecDeque<u64>,
    buffered: VecDeque<u64>,
    blocked: bool,
    busy: bool,
}
impl Lane {
    fn push(&mut self, ts: u64) -> bool {
        // Native WaitEmpty permits Size+1 entries, then refuses new entries
        // until the receiver drains the complete channel, excluding its buffer.
        if self.blocked && self.queue.is_empty() {
            self.blocked = false;
        }
        if self.blocked || self.queue.len() > 1024 {
            self.blocked = true;
            return false;
        }
        self.queue.push_back(ts);
        true
    }
}
pub(super) struct Flush {
    pub writer: u32,
    pub cache: u32,
    pub primary: i64,
    pub target: String,
    pub commits: Vec<u64>,
}
pub(super) struct Graph {
    pub nodes: BTreeMap<u64, Node>,
    notifications: VecDeque<u64>,
    #[cfg(test)]
    attempts: BTreeMap<u64, Vec<usize>>,
    lanes: Vec<Lane>,
    next: BTreeMap<String, usize>,
    workers: usize,
    max_rows: usize,
}
impl Graph {
    pub fn new(workers: usize, max_rows: usize) -> Self {
        assert!(workers > 0 && max_rows > 0);
        Self {
            nodes: BTreeMap::new(),
            notifications: VecDeque::new(),
            #[cfg(test)]
            attempts: BTreeMap::new(),
            lanes: Vec::new(),
            next: BTreeMap::new(),
            workers,
            max_rows,
        }
    }
    pub fn add(
        &mut self,
        ts: u64,
        primary: i64,
        target: String,
        rows: usize,
        dependencies: BTreeSet<u64>,
    ) -> Result<()> {
        let mut deps = BTreeMap::new();
        for d in dependencies {
            if let Some(node) = self.nodes.get_mut(&d).filter(|n| !n.done) {
                node.following.insert(ts);
                deps.insert(
                    d,
                    Dependency {
                        writer: node.writer,
                        done: false,
                    },
                );
            }
        }
        assert!(self
            .nodes
            .insert(
                ts,
                Node {
                    primary,
                    target,
                    rows,
                    dependencies: deps,
                    following: BTreeSet::new(),
                    writer: None,
                    done: false,
                }
            )
            .is_none());
        if self.resolve(ts)? {
            self.notifications.push_back(ts);
        }
        if crate::logging::scenario_diagnostics() {
            log::debug!("SQL transaction planned commit_ts={ts}");
        }
        Ok(())
    }
    pub fn assign(&mut self) -> Result<()> {
        // Dependency callbacks run FIFO. Only unconstrained full-cache retries
        // reschedule themselves; defer those until the next pump iteration so
        // a saturated sink cannot prevent SQL completions or cancellation.
        let mut retry = VecDeque::new();
        while let Some(ts) = self.notifications.pop_front() {
            if self.resolve(ts)? {
                retry.push_back(ts);
            }
        }
        self.notifications = retry;
        Ok(())
    }
    fn resolve(&mut self, ts: u64) -> Result<bool> {
        let Some(n) = self.nodes.get(&ts) else {
            return Ok(false);
        };
        let all_done = n.dependencies.values().all(|d| d.done);
        let affinity = n.dependencies.values().next().and_then(|d| d.writer);
        let same = affinity.filter(|w| {
            n.dependencies.values().all(|d| d.writer == Some(*w))
                && self.lanes[*w as usize].target == n.target
        });
        let writer = if all_done {
            let next = self.next.entry(n.target.clone()).or_default();
            *next = (*next + 1) % self.workers;
            let cache = *next;
            // Native maybeResolve selects a cache before tryAssignTo sees
            // an already assigned node. Preserve that round-robin step.
            if n.writer.is_some() {
                return Ok(false);
            }
            if let Some(id) = self
                .lanes
                .iter()
                .position(|l| l.target == n.target && l.cache == cache)
            {
                id as u32
            } else {
                let id = u32::try_from(self.lanes.len())
                    .context("SQL cache count exceeds dispatcher IDs")?;
                self.lanes.push(Lane {
                    target: n.target.clone(),
                    cache,
                    queue: VecDeque::new(),
                    buffered: VecDeque::new(),
                    blocked: false,
                    busy: false,
                });
                id
            }
        } else if let Some(w) = same {
            if n.writer.is_some() {
                return Ok(false);
            }
            w
        } else {
            return Ok(false);
        };
        #[cfg(test)]
        self.attempts
            .entry(ts)
            .or_default()
            .push(self.lanes[writer as usize].cache);
        if !self.lanes[writer as usize].push(ts) {
            if !all_done {
                log::debug!(
                    "SQL affinity cache full capture={} cache={} ts={} queued={}",
                    self.lanes[writer as usize].target,
                    self.lanes[writer as usize].cache,
                    ts,
                    self.lanes[writer as usize].queue.len()
                );
            }
            return Ok(all_done);
        }
        let node = self.nodes.get_mut(&ts).unwrap();
        node.writer = Some(writer);
        for next in node.following.clone() {
            self.nodes
                .get_mut(&next)
                .unwrap()
                .dependencies
                .get_mut(&ts)
                .unwrap()
                .writer = Some(writer);
            self.notifications.push_back(next);
        }
        Ok(false)
    }
    pub fn flushes(&mut self, memory: u64) -> Vec<Flush> {
        let mut out = Vec::new();
        for (writer, lane) in self.lanes.iter_mut().enumerate() {
            if lane.busy {
                continue;
            }
            if lane.buffered.is_empty() {
                // GetMultipleNoGroup caps events, then Sink.runDMLWriter caps
                // their combined row count without splitting a complete event.
                let count = self
                    .max_rows
                    .min((memory / 64).max(1) as usize)
                    .min(lane.queue.len());
                lane.buffered.extend(lane.queue.drain(..count));
            }
            let mut commits = Vec::new();
            let mut rows = 0usize;
            while let Some(ts) = lane.buffered.front() {
                let size = self.nodes[ts].rows;
                if !commits.is_empty() && rows.saturating_add(size) > self.max_rows {
                    break;
                }
                rows = rows.saturating_add(size);
                commits.push(lane.buffered.pop_front().unwrap());
            }
            if !commits.is_empty() {
                // Only independent events can enter FIFO in an inverted TSO
                // order. Canonicalize the receipt set for the source SQL scan.
                commits.sort_unstable();
                let first = &commits[0];
                lane.busy = true;
                out.push(Flush {
                    writer: writer as u32,
                    cache: lane.cache as u32,
                    primary: self.nodes[first].primary,
                    target: lane.target.clone(),
                    commits,
                });
            }
        }
        out
    }
    pub fn finish(&mut self, commits: &[u64], writer: u32) {
        self.lanes[writer as usize].busy = false;
        for ts in commits {
            let node = self.nodes.get_mut(ts).unwrap();
            assert_eq!(node.writer, Some(writer));
            node.done = true;
            for next in std::mem::take(&mut node.following) {
                self.nodes
                    .get_mut(&next)
                    .unwrap()
                    .dependencies
                    .get_mut(ts)
                    .unwrap()
                    .done = true;
                self.notifications.push_back(next);
            }
        }
    }
    pub fn through(&self, scanned: u64) -> u64 {
        self.nodes
            .iter()
            .find(|(_, n)| !n.done)
            .map_or(scanned, |(ts, _)| scanned.min(ts - 1))
    }
}
#[cfg(test)]
#[path = "schedule/tests.rs"]
mod tests;
