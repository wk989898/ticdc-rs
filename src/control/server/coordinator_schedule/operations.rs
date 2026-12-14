//! Coordinator operation reservations survive asynchronous start/stop requests.
//! Drain moves have their own origin-scoped budget; basic admission counts all
//! operations. A completion must carry the exact reservation generation.
use anyhow::{ensure, Context, Result};
use std::collections::{BTreeMap, BTreeSet};

#[derive(Clone, Debug, PartialEq, Eq)]
pub(in crate::server) enum Kind {
    Add,
    Move { origin: String, target: String },
    Stop,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(in crate::server) struct Ticket {
    pub feed: String,
    pub generation: u64,
}

pub(in crate::server) struct Operations {
    limit: usize,
    generation: u64,
    pending: BTreeMap<String, (u64, Kind)>,
}

impl Operations {
    pub(in crate::server) fn new(limit: usize) -> Result<Self> {
        ensure!(limit > 0, "max-task-concurrency must be larger than 0");
        Ok(Self {
            limit,
            generation: 0,
            pending: BTreeMap::new(),
        })
    }

    pub(in crate::server) fn len(&self) -> usize {
        self.pending.len()
    }
    pub(in crate::server) fn is_empty(&self) -> bool {
        self.pending.is_empty()
    }
    pub(in crate::server) fn limit(&self) -> usize {
        self.limit
    }
    pub(in crate::server) fn starts(&self) -> Vec<Ticket> {
        self.pending
            .iter()
            .filter(|(_, (_, kind))| *kind != Kind::Stop)
            .map(|(feed, (generation, _))| Ticket {
                feed: feed.clone(),
                generation: *generation,
            })
            .collect()
    }
    pub(in crate::server) fn execution_batch(&self, cursor: Option<&str>) -> Vec<(Ticket, Kind)> {
        use std::ops::Bound::{Excluded, Unbounded};
        let mut batch = Vec::with_capacity(self.limit.min(self.pending.len()));
        let item = |(feed, (generation, kind)): (&String, &(u64, Kind))| {
            (
                Ticket {
                    feed: feed.clone(),
                    generation: *generation,
                },
                kind.clone(),
            )
        };
        if let Some(cursor) = cursor {
            batch.extend(
                self.pending
                    .range((Excluded(cursor.to_owned()), Unbounded))
                    .take(self.limit)
                    .map(item),
            );
            batch.extend(
                self.pending
                    .range(..=cursor.to_owned())
                    .take(self.limit - batch.len())
                    .map(item),
            );
        } else {
            batch.extend(self.pending.iter().take(self.limit).map(item));
        }
        batch
    }

    pub(in crate::server) fn basic_budget(&self) -> usize {
        let available = self.limit.saturating_sub(self.pending.len());
        if available < self.limit / 2 {
            0
        } else {
            available
        }
    }
    pub(in crate::server) fn basic_delay(&self, has_absent: bool) -> std::time::Duration {
        let available = self.limit.saturating_sub(self.pending.len());
        std::time::Duration::from_millis(
            if has_absent && available > 0 && available < self.limit / 2 {
                100
            } else {
                500
            },
        )
    }

    pub(in crate::server) fn drain_budget(&self, origins: &BTreeSet<String>) -> usize {
        let moving = self
            .pending
            .values()
            .filter(
                |(_, kind)| matches!(kind, Kind::Move { origin, .. } if origins.contains(origin)),
            )
            .count();
        self.limit.saturating_sub(moving)
    }

    pub(in crate::server) fn balance_budget(&self, absent: bool) -> usize {
        if absent || !self.pending.is_empty() {
            0
        } else {
            self.limit
        }
    }

    pub(in crate::server) fn ticket(&self, feed: &str) -> Option<Ticket> {
        self.pending.get(feed).map(|(generation, _)| Ticket {
            feed: feed.into(),
            generation: *generation,
        })
    }

    pub(in crate::server) fn kind(&self, feed: &str) -> Option<&Kind> {
        self.pending.get(feed).map(|(_, kind)| kind)
    }

    fn reserve(&mut self, batch: &[(String, Kind)]) -> Result<Vec<Ticket>> {
        let mut unique = BTreeSet::new();
        for (feed, kind) in batch {
            ensure!(
                !feed.is_empty() && unique.insert(feed) && !self.pending.contains_key(feed),
                "duplicate, empty or already scheduled changefeed"
            );
            if let Kind::Move { origin, target } = kind {
                ensure!(
                    !origin.is_empty() && !target.is_empty() && origin != target,
                    "invalid maintainer movement"
                );
            }
        }
        self.generation
            .checked_add(u64::try_from(batch.len())?)
            .context("coordinator operation generation exhausted")?;
        let mut tickets = Vec::with_capacity(batch.len());
        for (feed, kind) in batch {
            self.generation += 1;
            self.pending
                .insert(feed.clone(), (self.generation, kind.clone()));
            tickets.push(Ticket {
                feed: feed.clone(),
                generation: self.generation,
            });
        }
        Ok(tickets)
    }

    pub(in crate::server) fn basic(&mut self, feeds: &[String]) -> Result<Vec<Ticket>> {
        ensure!(
            feeds.len() <= self.basic_budget(),
            "basic operation capacity exhausted"
        );
        self.reserve(
            &feeds
                .iter()
                .map(|id| (id.clone(), Kind::Add))
                .collect::<Vec<_>>(),
        )
    }

    pub(in crate::server) fn balance(
        &mut self,
        moves: &[(String, String, String)],
        absent: bool,
    ) -> Result<Vec<Ticket>> {
        ensure!(
            moves.len() <= self.balance_budget(absent),
            "coordinator is not stable for balance"
        );
        self.reserve(
            &moves
                .iter()
                .map(|(id, origin, target)| {
                    (
                        id.clone(),
                        Kind::Move {
                            origin: origin.clone(),
                            target: target.clone(),
                        },
                    )
                })
                .collect::<Vec<_>>(),
        )
    }

    pub(in crate::server) fn drain(
        &mut self,
        moves: &[(String, String, String)],
        origins: &BTreeSet<String>,
    ) -> Result<Vec<Ticket>> {
        ensure!(
            moves.len() <= self.drain_budget(origins),
            "drain operation capacity exhausted"
        );
        ensure!(
            moves
                .iter()
                .all(|(_, origin, target)| origins.contains(origin) && !origins.contains(target)),
            "drain movement does not evacuate a draining origin"
        );
        self.reserve(
            &moves
                .iter()
                .map(|(id, origin, target)| {
                    (
                        id.clone(),
                        Kind::Move {
                            origin: origin.clone(),
                            target: target.clone(),
                        },
                    )
                })
                .collect::<Vec<_>>(),
        )
    }

    // Stop supersedes add/move for this feed. It is never refused by an add
    // capacity limit, but occupies a global slot until its own acknowledgement.
    pub(in crate::server) fn stop(&mut self, feed: &str) -> Result<Ticket> {
        ensure!(!feed.is_empty(), "empty stopped changefeed");
        let generation = self
            .generation
            .checked_add(1)
            .context("coordinator operation generation exhausted")?;
        self.generation = generation;
        self.pending.insert(feed.into(), (generation, Kind::Stop));
        Ok(Ticket {
            feed: feed.into(),
            generation,
        })
    }

    pub(in crate::server) fn complete(&mut self, ticket: &Ticket) -> bool {
        if self
            .pending
            .get(&ticket.feed)
            .is_some_and(|(generation, _)| *generation == ticket.generation)
        {
            self.pending.remove(&ticket.feed);
            true
        } else {
            false
        }
    }
}

#[cfg(test)]
#[path = "operations/tests.rs"]
mod tests;
