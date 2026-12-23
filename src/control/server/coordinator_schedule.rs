//! Coordinator changefeed balancing. Maintainer span balancing has its own clock.
use anyhow::{ensure, Result};
use rand::seq::SliceRandom;
mod operations;
pub(super) use operations::{Kind, Operations, Ticket};
use std::{
    collections::{BTreeMap, BTreeSet},
    time::{Duration, Instant},
};

// Native coordinator default; live admission reads the configured capacity.
#[cfg(test)]
const DEFAULT_MAX_TASKS: usize = 10;

pub(super) struct Schedule {
    interval: Duration,
    next_due: Instant,
}
impl Schedule {
    pub(super) fn new(interval: Duration) -> Self {
        Self::new_at(interval, Instant::now())
    }
    fn new_at(interval: Duration, now: Instant) -> Self {
        Self {
            interval,
            next_due: now + interval,
        }
    }
    pub(super) fn due(&self, now: Instant) -> bool {
        now >= self.next_due
    }
    pub(super) fn begin(&mut self, now: Instant) -> bool {
        if !self.due(now) {
            return false;
        }
        self.next_due = now + self.interval;
        true
    }
    pub(super) fn defer(&mut self, now: Instant) {
        self.next_due = now + self.interval;
    }
}

// The public drain protocol has one active origin per source. In-flight moves
// already contribute to their reserved destinations in this inventory.
pub(super) fn drain_plan(
    assignments: &[(String, String, bool)],
    captures: &[(String, String)],
    origin: &str,
    busy: &BTreeSet<String>,
    limit: usize,
) -> Result<Vec<(String, String, String)>> {
    ensure!(!origin.is_empty(), "empty drain origin");
    let mut counts = BTreeMap::<String, usize>::new();
    for (id, _) in captures {
        ensure!(
            !id.is_empty() && counts.insert(id.clone(), 0).is_none(),
            "invalid drain destination inventory"
        );
    }
    counts.remove(origin);
    let mut feeds = BTreeSet::new();
    for (id, owner, _) in assignments {
        ensure!(
            !id.is_empty() && feeds.insert(id),
            "duplicate or empty drain feed"
        );
        if let Some(count) = counts.get_mut(owner) {
            *count += 1;
        }
    }
    if counts.is_empty() {
        return Ok(vec![]);
    }
    let mut moves = Vec::new();
    for (id, owner, movable) in assignments {
        if moves.len() == limit {
            break;
        }
        if owner != origin || !movable || busy.contains(id) {
            continue;
        }
        let target = counts
            .iter()
            .min_by_key(|(id, count)| (**count, *id))
            .unwrap()
            .0
            .clone();
        *counts.get_mut(&target).unwrap() += 1;
        moves.push((id.clone(), origin.into(), target));
    }
    Ok(moves)
}

// Each assignment is (feed ID, capture ID, movable). Pinned tasks count toward
// load, but cannot be selected. Virtual counts prevent selecting a feed twice.
pub(super) fn plan(
    assignments: &[(String, String, bool)],
    captures: &[(String, String)],
    limit: usize,
) -> Result<Vec<(String, String)>> {
    let mut counts = BTreeMap::new();
    for (id, _) in captures {
        ensure!(
            !id.is_empty() && counts.insert(id.clone(), 0usize).is_none(),
            "invalid coordinator capture inventory"
        );
    }
    let mut feeds = BTreeSet::new();
    let mut eligible: BTreeMap<String, Vec<String>> = BTreeMap::new();
    for (id, owner, movable) in assignments {
        ensure!(
            !id.is_empty() && feeds.insert(id),
            "duplicate or empty coordinator feed ID"
        );
        *counts
            .get_mut(owner)
            .ok_or_else(|| anyhow::anyhow!("unknown maintainer capture {owner}"))? += 1;
        if *movable {
            eligible.entry(owner.clone()).or_default().push(id.clone());
        }
    }
    if counts.len() < 2 || limit == 0 {
        return Ok(vec![]);
    }
    for candidates in eligible.values_mut() {
        candidates.shuffle(&mut rand::rng());
    }
    // Go only fills captures below floor(total / captures). The remainder may
    // stay on any capture; e.g. [4,2,2] on three captures needs no movement.
    let floor = assignments.len() / counts.len();
    let needed: usize = counts.values().map(|n| floor.saturating_sub(*n)).sum();
    let mut moves = Vec::new();
    for _ in 0..needed.min(limit) {
        let target = counts
            .iter()
            .min_by_key(|(id, count)| (**count, *id))
            .unwrap()
            .0
            .clone();
        let source = counts
            .iter()
            .filter(|(id, count)| {
                **count > floor && eligible.get(*id).is_some_and(|ids| !ids.is_empty())
            })
            .max_by_key(|(id, count)| (**count, *id))
            .map(|(id, _)| id.clone());
        let Some(source) = source else { break };
        let id = eligible.get_mut(&source).unwrap().pop().unwrap();
        *counts.get_mut(&source).unwrap() -= 1;
        *counts.get_mut(&target).unwrap() += 1;
        moves.push((id, target));
    }
    Ok(moves)
}

#[cfg(test)]
#[path = "coordinator_schedule/tests.rs"]
mod tests;
