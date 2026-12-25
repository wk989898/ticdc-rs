//! The remote collector owns pending frames independently of transport buffers.
//! Releasing a path keeps its handed frame, and replays from consumed progress.
use super::{cdcpb::event::Event, Received};
use anyhow::Result;
use std::{
    collections::{BTreeMap, VecDeque},
    sync::{Arc, Mutex, Weak},
    time::{Duration, Instant},
};
use tokio::sync::{watch, Notify};

fn feedback_limits(area: u64, budget: u32, count: usize) -> (f64, f64) {
    let count = count.max(1);
    match count {
        1 => (0.8, 0.4),
        2 => (0.5, 0.25),
        _ => {
            let area = area as f64 / f64::from(budget);
            let (pause, resume) = [
                (0.5, 0.2, 0.1),
                (0.8, 0.1, 0.05),
                (1.0, 0.05, 0.01),
                (1.2, 0.01, 0.005),
                (1.5, 0.005, 0.001),
            ]
            .into_iter()
            .find(|(limit, _, _)| area <= *limit)
            .map_or((0.0, 0.0), |(_, pause, resume)| (pause, resume));
            let penalty = 1.0 - 0.5 / count as f64;
            (pause / penalty, resume / penalty)
        }
    }
}

fn feedback_at(paused: bool, path: u64, budget: u32, (pause, resume): (f64, f64)) -> (bool, bool) {
    let ratio = path as f64 / f64::from(budget);
    (!paused && ratio > pause, paused && ratio < resume)
}

#[cfg(test)]
fn feedback(paused: bool, path: u64, area: u64, budget: u32, count: usize) -> (bool, bool) {
    feedback_at(paused, path, budget, feedback_limits(area, budget, count))
}

#[derive(Clone, Copy)]
struct Dropped {
    ts: u64,
    rows: usize,
    gap: Option<(Option<u64>, Option<u64>)>,
}
#[derive(Clone, Copy)]
struct Progress {
    generation: u64,
    checkpoint: u64,
    paused: bool,
    closed: bool,
    dropped: Option<Dropped>,
}
struct Path {
    pending: VecDeque<Received>,
    bytes: u64,
    busy: bool,
    sink_busy: usize,
    last_handled: u64,
    progress: watch::Sender<Progress>,
}
impl Path {
    fn new(checkpoint: u64) -> Self {
        let (progress, _) = watch::channel(Progress {
            generation: 0,
            checkpoint,
            paused: false,
            closed: false,
            dropped: None,
        });
        Self {
            pending: VecDeque::new(),
            bytes: 0,
            busy: false,
            sink_busy: 0,
            last_handled: checkpoint,
            progress,
        }
    }
}
struct State {
    batch_count: usize,
    batch_bytes: u64,
    native_batch: Option<super::collector_batch::Limits>,
    paths: BTreeMap<u64, Path>,
    order: VecDeque<u64>,
    bytes: u64,
    error: Option<anyhow::Error>,
    feedback_limits: (f64, f64),
    closed: bool,
    last_append: Instant,
    last_decrease: Instant,
    last_release: Option<Instant>,
}
struct Inner {
    budget: u32,
    state: Mutex<State>,
    ready: Notify,
}
#[derive(Clone)]
pub(super) struct Controller(Arc<Inner>);
pub(super) struct Receiver(Controller);

pub(super) struct Delivery {
    inner: Weak<Inner>,
    path: u64,
    generation: u64,
}

/// A data handler stays blocked until its SQL delivery task completes. The
/// source may keep queuing frames, and release may replace its generation,
/// without retiring this already admitted handler.
pub(crate) struct SinkDelivery {
    inner: Weak<Inner>,
    paths: Vec<u64>,
}
impl Drop for SinkDelivery {
    fn drop(&mut self) {
        if let Some(inner) = self.inner.upgrade() {
            let mut state = inner.state.lock().unwrap();
            for id in &self.paths {
                if let Some(path) = state.paths.get_mut(id) {
                    path.sink_busy -= 1;
                }
            }
            drop(state);
            inner.ready.notify_one();
        }
    }
}
impl Delivery {
    pub(super) fn path(&self) -> u64 {
        self.path
    }
    pub(super) fn complete(self, resolved: u64) {
        if let Some(inner) = self.inner.upgrade() {
            let mut state = inner.state.lock().unwrap();
            if let Some(path) = state.paths.get_mut(&self.path) {
                path.progress.send_if_modified(|progress| {
                    if progress.generation == self.generation && resolved > progress.checkpoint {
                        progress.checkpoint = resolved;
                        true
                    } else {
                        false
                    }
                });
            }
        }
        // Drop releases the handed slot even if its generation was replaced.
    }
}
impl Drop for Delivery {
    fn drop(&mut self) {
        if let Some(inner) = self.inner.upgrade() {
            if let Some(path) = inner.state.lock().unwrap().paths.get_mut(&self.path) {
                path.busy = false;
            }
            inner.ready.notify_one();
        }
    }
}

impl Controller {
    pub(super) fn new(ids: &[u64], checkpoint: u64, budget: u32) -> (Self, Receiver) {
        let now = Instant::now();
        let controller = Self(Arc::new(Inner {
            budget,
            state: Mutex::new(State {
                batch_count: 1,
                batch_bytes: u64::MAX,
                native_batch: None,
                paths: ids.iter().map(|id| (*id, Path::new(checkpoint))).collect(),
                order: ids.iter().copied().collect(),
                bytes: 0,
                error: None,
                feedback_limits: feedback_limits(0, budget, ids.len()),
                closed: false,
                last_append: now,
                last_decrease: now,
                last_release: None,
            }),
            ready: Notify::new(),
        }));
        (controller.clone(), Receiver(controller))
    }
    pub(super) fn add(&self, ids: &[u64], checkpoint: u64) -> Result<()> {
        let mut state = self.0.state.lock().unwrap();
        let unique = ids
            .iter()
            .copied()
            .collect::<std::collections::BTreeSet<_>>();
        anyhow::ensure!(
            !state.closed
                && unique.len() == ids.len()
                && ids.iter().all(|id| !state.paths.contains_key(id)),
            "invalid collector extension"
        );
        for id in ids {
            state.paths.insert(*id, Path::new(checkpoint));
            state.order.push_back(*id);
        }
        self.update_feedback(&mut state, None);
        drop(state);
        self.0.ready.notify_one();
        Ok(())
    }
    pub(super) fn cursor(&self, id: u64) -> (u64, u64) {
        let state = self.0.state.lock().unwrap();
        let progress = state.paths[&id].progress.borrow();
        (progress.generation, progress.checkpoint)
    }
    pub(super) fn batch_limits(&self, count: usize, bytes: usize) {
        let mut state = self.0.state.lock().unwrap();
        state.batch_count = count.max(1);
        state.batch_bytes = bytes.max(1) as u64;
    }
    pub(super) fn native_batch_limits(&self, limits: super::collector_batch::Limits) {
        self.0.state.lock().unwrap().native_batch = Some(limits);
    }
    pub(super) fn sequence_gap(
        &self,
        id: u64,
        generation: u64,
        expected: Option<u64>,
        received: Option<u64>,
    ) {
        let state = self.0.state.lock().unwrap();
        let progress = *state.paths[&id].progress.borrow();
        if state.closed || progress.generation != generation || progress.dropped.is_some() {
            return;
        }
        state.paths[&id].progress.send_modify(|progress| {
            progress.dropped = Some(Dropped {
                ts: progress.checkpoint,
                rows: 0,
                gap: Some((expected, received)),
            })
        });
        drop(state);
        self.0.ready.notify_one();
    }
    pub(super) fn sink_delivery(&self, ids: &[u64], first: u64) -> SinkDelivery {
        let mut state = self.0.state.lock().unwrap();
        let mut paths = ids.to_vec();
        paths.sort_unstable();
        paths.dedup();
        for id in &paths {
            let path = state.paths.get_mut(id).expect("unknown SQL source path");
            if path.sink_busy == 0 {
                path.last_handled = first;
            }
            path.sink_busy += 1;
        }
        SinkDelivery {
            inner: Arc::downgrade(&self.0),
            paths,
        }
    }
    pub(super) async fn reset(&self, id: u64, generation: u64) -> Option<u64> {
        let mut progress = self.0.state.lock().unwrap().paths[&id].progress.subscribe();
        loop {
            let state = *progress.borrow_and_update();
            if state.closed {
                return None;
            }
            if state.generation != generation {
                return Some(state.checkpoint);
            }
            if progress.changed().await.is_err() {
                return None;
            }
        }
    }
    pub(super) async fn readable(&self, id: u64, generation: u64) -> bool {
        let mut progress = self.0.state.lock().unwrap().paths[&id].progress.subscribe();
        loop {
            let state = *progress.borrow_and_update();
            if state.closed || state.generation != generation {
                return false;
            }
            if !state.paused && state.dropped.is_none() {
                return true;
            }
            if progress.changed().await.is_err() {
                return false;
            }
        }
    }
    fn update_feedback(&self, state: &mut State, changed: Option<u64>) {
        let budget = self.0.budget;
        let limits = feedback_limits(state.bytes, budget, state.paths.len());
        let update = |path: &mut Path| {
            path.progress.send_if_modified(|progress| {
                let (pause, resume) = feedback_at(progress.paused, path.bytes, budget, limits);
                if pause || resume {
                    progress.paused = pause;
                    true
                } else {
                    false
                }
            });
        };
        if limits != state.feedback_limits || changed.is_none() {
            state.feedback_limits = limits;
            state.paths.values_mut().for_each(update);
        } else if let Some(path) = changed.and_then(|id| state.paths.get_mut(&id)) {
            update(path);
        }
    }
    // The caller owns the lock. No OnDrop hook runs for discarded pending data.
    fn release(state: &mut State, id: u64, now: Instant) {
        let path = state.paths.get_mut(&id).unwrap();
        state.bytes -= path.bytes;
        path.bytes = 0;
        path.pending.clear();
        path.progress.send_modify(|progress| {
            progress.generation += 1;
            progress.paused = false;
            progress.dropped = None;
        });
        state.last_decrease = now;
    }
    fn release_memory(&self, state: &mut State, now: Instant) {
        if state
            .last_release
            .is_some_and(|last| now.duration_since(last) < Duration::from_secs(1))
        {
            return;
        }
        state.last_release = Some(now);
        let mut paths = state
            .paths
            .iter()
            .filter(|(_, path)| (path.busy || path.sink_busy != 0) && path.bytes >= 256)
            .map(|(id, path)| (*id, path.last_handled, path.bytes))
            .collect::<Vec<_>>();
        paths.sort_by_key(|(_, ts, _)| std::cmp::Reverse(*ts));
        let target = (state.bytes as f64 * 0.6) as u64;
        let mut released = 0;
        for (id, _, bytes) in paths {
            if released >= target {
                break;
            }
            Self::release(state, id, now);
            released += bytes;
            log::info!("release dispatcher memory in DS; region={id} bytes={bytes}");
        }
        state.last_decrease = now;
    }
    pub(super) async fn enqueue_with_drop(
        &self,
        id: u64,
        generation: u64,
        frame: Received,
        forced_drop: bool,
    ) -> bool {
        let forced =
            crate::failpoints::active("ticdc-rs/collector/InjectDeadlock")
                .await;
        self.enqueue_at(id, generation, frame, forced, forced_drop, Instant::now())
    }
    fn enqueue_at(
        &self,
        id: u64,
        generation: u64,
        frame: Received,
        forced: bool,
        forced_drop: bool,
        now: Instant,
    ) -> bool {
        let mut state = self.0.state.lock().unwrap();
        let progress = *state.paths[&id].progress.borrow();
        if state.closed || progress.generation != generation || progress.dropped.is_some() {
            return false;
        }
        state.last_append = now;
        // Periodic resolved signals replace one another before memory feedback.
        let path = state.paths.get_mut(&id).unwrap();
        if matches!(frame.message.events[0].event, Some(Event::ResolvedTs(_)))
            && path.pending.back().is_some_and(|old| {
                matches!(old.message.events[0].event, Some(Event::ResolvedTs(_)))
            })
        {
            let old = path.pending.pop_back().unwrap();
            let old_bytes = old._charge.bytes;
            path.bytes = path.bytes - old_bytes + frame._charge.bytes;
            state.bytes = state.bytes - old_bytes + frame._charge.bytes;
            state.paths.get_mut(&id).unwrap().pending.push_back(frame);
            self.update_feedback(&mut state, Some(id));
            return true;
        }
        let idle = now.duration_since(state.last_append) < Duration::from_secs(5)
            && now.duration_since(state.last_decrease) > Duration::from_secs(5)
            && state.bytes as f64 / f64::from(self.0.budget) > 0.6;
        let over_quota = state.bytes as f64 / f64::from(self.0.budget) >= 1.5;
        if forced || idle || over_quota {
            self.release_memory(&mut state, now);
        }
        let path = state.paths.get_mut(&id).unwrap();
        if path.progress.borrow().generation != generation {
            self.update_feedback(&mut state, Some(id));
            return false;
        }
        let dropped = if let Some(part) = &frame.interval {
            Some(Dropped {
                ts: part.first,
                rows: part.rows as usize,
                gap: None,
            })
        } else {
            match &frame.message.events[0].event {
                Some(Event::Entries(entries)) if !entries.entries.is_empty() => Some(Dropped {
                    ts: entries.entries[0].commit_ts,
                    rows: entries.entries.len(),
                    gap: None,
                }),
                _ => None,
            }
        };
        let accept = !(over_quota || forced_drop) || dropped.is_none();
        if accept {
            let bytes = frame._charge.bytes;
            path.bytes += bytes;
            path.pending.push_back(frame);
            state.bytes += bytes;
        } else {
            // The lightweight OnDrop marker follows every admitted frame.
            // Stop reading this body until that ordered marker resets it;
            // neither its payload nor a later watermark enters the sorter.
            path.progress
                .send_modify(|progress| progress.dropped = dropped);
            drop(frame);
            log::debug!(
                "Drop event; region={id} rows={} commit_ts={} over_quota={over_quota}",
                dropped.unwrap().rows,
                dropped.unwrap().ts
            );
        }
        self.update_feedback(&mut state, Some(id));
        drop(state);
        self.0.ready.notify_one();
        accept
    }
    pub(super) fn fail(&self, error: anyhow::Error) {
        let mut state = self.0.state.lock().unwrap();
        if !state.closed && state.error.is_none() {
            state.error = Some(error);
        }
        drop(state);
        self.0.ready.notify_one();
    }
}
#[cfg(test)]
include!("collector/collector_inline_tests.rs");

#[cfg(test)]
include!("collector/collector_inline_tests_2.rs");


impl Receiver {
    pub(super) async fn recv(&mut self) -> Option<Result<Received>> {
        loop {
            let notified = self.0 .0.ready.notified();
            {
                let mut state = self.0 .0.state.lock().unwrap();
                if state.closed {
                    return None;
                }
                if let Some(error) = state.error.take() {
                    return Some(Err(error));
                }
                for _ in 0..state.order.len() {
                    let id = state.order.pop_front().unwrap();
                    state.order.push_back(id);
                    let (batch_count, batch_bytes) = (state.batch_count, state.batch_bytes);
                    let native_batch = state.native_batch;
                    let path = state.paths.get_mut(&id).unwrap();
                    if path.busy || path.sink_busy != 0 {
                        continue;
                    }
                    if path.pending.is_empty() {
                        let dropped = path.progress.borrow().dropped;
                        if let Some(dropped) = dropped {
                            if let Some((expected, received)) = dropped.gap {
                                log::info!("handle event sequence gap in DS; region={id} expected={expected:?} received={received:?}");
                            } else {
                                log::info!(
                                "handle ordered dropEvent in DS; region={id} rows={} commit_ts={}",
                                dropped.rows,
                                dropped.ts
                            );
                            }
                            Controller::release(&mut state, id, Instant::now());
                            self.0.update_feedback(&mut state, Some(id));
                        }
                        continue;
                    }
                    if let Some(mut frame) = path.pending.pop_front() {
                        let mut bytes = frame._charge.bytes;
                        let mut count = 1;
                        // Native DML and resolved signals share a batch group.
                        // All frames stay charged until this sorter transaction
                        // completes; a single oversized frame still progresses.
                        let first = frame.batch_class();
                        while frame.interval.is_none()
                            && path.pending.front().is_some_and(|next| {
                                if next.interval.is_some() {
                                    return false;
                                }
                                if let Some(limits) = native_batch {
                                    limits.may_append(count, bytes, first, next.batch_class())
                                } else {
                                    count < batch_count
                                        && bytes.saturating_add(next._charge.bytes) <= batch_bytes
                                }
                            })
                        {
                            let next = path.pending.pop_front().unwrap();
                            bytes += next._charge.bytes;
                            frame.message.events.extend(next.message.events);
                            frame._batch_charges.push(next._charge);
                            frame._batch_charges.extend(next._batch_charges);
                            count += 1;
                        }
                        if native_batch.is_some() {
                            use std::sync::atomic::Ordering::Relaxed;
                            frame._charge.stats.collector_batches.fetch_add(1, Relaxed);
                            frame
                                ._charge
                                .stats
                                .collector_max_batch_frames
                                .fetch_max(count as u64, Relaxed);
                            frame
                                ._charge
                                .stats
                                .collector_max_batch_bytes
                                .fetch_max(bytes, Relaxed);
                        }
                        path.bytes -= bytes;
                        path.busy = true;
                        path.last_handled = match &frame.message.events[0].event {
                            Some(Event::ResolvedTs(ts)) => *ts,
                            Some(Event::Entries(entries)) => frame.interval.as_ref().map_or_else(
                                || entries.entries.first().map_or(0, |r| r.commit_ts),
                                |p| p.first,
                            ),
                            _ => 0,
                        };
                        frame.delivery = Some(Delivery {
                            inner: Arc::downgrade(&self.0 .0),
                            path: id,
                            generation: path.progress.borrow().generation,
                        });
                        state.bytes -= bytes;
                        state.last_decrease = Instant::now();
                        self.0.update_feedback(&mut state, Some(id));
                        return Some(Ok(frame));
                    }
                }
            }
            notified.await;
        }
    }
}
impl Drop for Receiver {
    fn drop(&mut self) {
        let mut state = self.0 .0.state.lock().unwrap();
        state.closed = true;
        state.bytes = 0;
        for path in state.paths.values_mut() {
            path.pending.clear();
            path.bytes = 0;
            path.progress.send_modify(|progress| progress.closed = true);
        }
    }
}

#[cfg(test)]
#[path = "collector/tests.rs"]
mod tests;
