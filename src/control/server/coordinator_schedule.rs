//! Coordinator changefeed balancing. Maintainer span balancing has its own clock.
use anyhow::{ensure, Result};
use rand::seq::SliceRandom;
mod operations;
use crate::compat::collections::{BTreeMap, BTreeSet};
pub(super) use operations::{Kind, Operations, Ticket};
use std::time::{Duration, Instant};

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
    // TiCDC only fills captures below floor(total / captures). The remainder may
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
mod tests {
    use super::*;
    fn captures() -> Vec<(String, String)> {
        ["a", "b", "c"]
            .into_iter()
            .map(|id| (id.into(), id.into()))
            .collect()
    }
    fn assignments(counts: [usize; 3]) -> Vec<(String, String, bool)> {
        counts
            .into_iter()
            .enumerate()
            .flat_map(|(node, count)| {
                (0..count)
                    .map(move |feed| (format!("{node}-{feed}"), ["a", "b", "c"][node].into(), true))
            })
            .collect()
    }
    #[test]
    fn clock_waits_and_keeps_fractional_interval_without_catchup_burst() {
        let now = Instant::now();
        let mut clock = Schedule::new_at(Duration::from_millis(1500), now);
        assert!(!clock.begin(now + Duration::from_millis(1499)));
        assert!(clock.begin(now + Duration::from_millis(1500)));
        assert!(!clock.begin(now + Duration::from_millis(2999)));
        assert!(clock.begin(now + Duration::from_secs(6)));
        assert!(!clock.begin(now + Duration::from_secs(6)));
        assert!(clock.begin(now + Duration::from_millis(7500)));
    }
    #[test]
    fn native_toml_drives_coordinator_clock_and_preserves_span_period() {
        let path = std::env::temp_dir().join(format!("coordinator-{}.toml", uuid::Uuid::new_v4()));
        std::fs::write(&path, "[debug.scheduler]\ncheck-balance-interval='1.5s'").unwrap();
        let options =
            crate::server_options::Options::parse(&["--config".into(), path.display().to_string()])
                .unwrap()
                .unwrap();
        std::fs::remove_file(path).unwrap();
        let now = Instant::now();
        let mut clock = Schedule::new_at(options.coordinator_check_balance_interval, now);
        assert!(!clock.begin(now + Duration::from_millis(1499)));
        assert!(clock.begin(now + Duration::from_millis(1500)));
        assert_eq!(
            crate::source::default_balance::PERIOD,
            Duration::from_secs(5)
        );
    }
    #[test]
    fn production_plan_obeys_batch_budget_and_never_reselects_a_feed() {
        let tasks = assignments([7, 0, 0]);
        for (limit, expected) in [(1, 1), (3, 3), (DEFAULT_MAX_TASKS, 4)] {
            let moves = plan(&tasks, &captures(), limit).unwrap();
            assert_eq!(moves.len(), expected);
            assert_eq!(
                moves
                    .iter()
                    .map(|(id, _)| id)
                    .collect::<BTreeSet<_>>()
                    .len(),
                expected
            );
            let mut updated = tasks.clone();
            for (id, target) in moves {
                updated
                    .iter_mut()
                    .find(|(feed, _, _)| *feed == id)
                    .unwrap()
                    .1 = target;
            }
            if limit == DEFAULT_MAX_TASKS {
                assert!(plan(&updated, &captures(), limit).unwrap().is_empty());
            }
        }
    }
    #[test]
    fn native_floor_avoids_remainder_churn() {
        assert!(
            plan(&assignments([4, 2, 2]), &captures(), DEFAULT_MAX_TASKS)
                .unwrap()
                .is_empty()
        );
    }
    #[test]
    fn pinned_local_redo_counts_as_load_without_being_moved() {
        let mut tasks = assignments([7, 0, 0]);
        for task in tasks.iter_mut().take(6) {
            task.2 = false;
        }
        let moves = plan(&tasks, &captures(), DEFAULT_MAX_TASKS).unwrap();
        assert_eq!(moves.len(), 1);
        assert_eq!(moves[0].0, tasks[6].0);
    }
    #[test]
    fn invalid_inventories_fail_and_zero_budget_does_no_work() {
        let tasks = assignments([7, 0, 0]);
        assert!(plan(&tasks, &captures(), 0).unwrap().is_empty());
        assert!(plan(&[], &[], DEFAULT_MAX_TASKS).unwrap().is_empty());
        assert!(plan(
            &tasks,
            &[("a".into(), "a".into()), ("a".into(), "b".into())],
            10
        )
        .is_err());
        assert!(plan(&[("x".into(), "absent".into(), true)], &captures(), 10).is_err());
        assert!(plan(&[tasks[0].clone(), tasks[0].clone()], &captures(), 10).is_err());
    }
    #[test]
    fn drain_evacuates_below_floor_and_spreads_the_whole_reserved_batch() {
        let tasks = assignments([5, 0, 0]);
        let moves = drain_plan(&tasks, &captures(), "a", &BTreeSet::new(), 3).unwrap();
        assert_eq!(
            moves,
            vec![
                ("0-0".into(), "a".into(), "b".into()),
                ("0-1".into(), "a".into(), "c".into()),
                ("0-2".into(), "a".into(), "b".into())
            ]
        );
        // Evacuation must move the last task even when ordinary balancing
        // would retain it as a valid floor/remainder placement.
        assert_eq!(
            drain_plan(
                &assignments([1, 3, 3]),
                &captures(),
                "a",
                &BTreeSet::new(),
                10
            )
            .unwrap()
            .len(),
            1
        );
    }
    #[test]
    fn drain_skips_busy_and_host_local_tasks_without_losing_destination_load() {
        let mut tasks = assignments([5, 2, 0]);
        tasks[0].2 = false;
        let busy = BTreeSet::from([tasks[1].0.clone()]);
        let moves = drain_plan(&tasks, &captures(), "a", &busy, 10).unwrap();
        assert_eq!(moves.len(), 3);
        assert_eq!(
            moves
                .iter()
                .map(|(_, _, target)| target.as_str())
                .collect::<Vec<_>>(),
            ["c", "c", "b"]
        );
        assert!(drain_plan(&tasks, &captures()[..1], "a", &busy, 10)
            .unwrap()
            .is_empty());
        assert!(drain_plan(&tasks, &captures(), "a", &busy, 0)
            .unwrap()
            .is_empty());
        assert!(drain_plan(
            &[tasks[0].clone(), tasks[0].clone()],
            &captures(),
            "a",
            &busy,
            10
        )
        .is_err());
    }
}
