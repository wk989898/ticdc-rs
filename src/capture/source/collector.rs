//! The remote collector owns pending frames independently of transport buffers.
//! Releasing a path keeps its handed frame, and replays from consumed progress.
use super::{cdcpb::event::Event, Received};
use crate::compat::collections::BTreeMap;
use anyhow::Result;
use std::{
    collections::VecDeque,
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
            .collect::<crate::compat::collections::BTreeSet<_>>();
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
        let forced = crate::failpoints::active("ticdc-rs/collector/InjectDeadlock").await;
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
impl Controller {
    pub(super) fn generation(&self, id: u64) -> u64 {
        self.cursor(id).0
    }
    pub(super) fn release_for_test(&self, id: u64) {
        let mut state = self.0.state.lock().unwrap();
        Self::release(&mut state, id, Instant::now());
        self.update_feedback(&mut state, Some(id));
    }

    pub(super) async fn enqueue(&self, id: u64, generation: u64, frame: Received) {
        self.enqueue_with_drop(id, generation, frame, false).await;
    }
}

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
mod tests {
    use super::*;
    use crate::{cdcpb, source::Charge};
    use std::sync::atomic::Ordering;
    use tokio::sync::Semaphore;

    async fn frame(
        stats: &Arc<crate::sorter::Stats>,
        id: u64,
        ts: u64,
        bytes: u64,
        resolved: bool,
    ) -> Received {
        let limit = Arc::new(Semaphore::new(bytes as usize));
        let permit = limit.acquire_many_owned(bytes as u32).await.unwrap();
        stats.queued_bytes.fetch_add(bytes, Ordering::Relaxed);
        Received {
            interval: None,
            message: cdcpb::ChangeDataEvent {
                events: vec![cdcpb::Event {
                    region_id: id,
                    request_id: 1,
                    event: Some(if resolved {
                        Event::ResolvedTs(ts)
                    } else {
                        Event::Entries(cdcpb::event::Entries {
                            entries: vec![cdcpb::event::Row {
                                commit_ts: ts,
                                ..Default::default()
                            }],
                        })
                    }),
                }],
                ..Default::default()
            },
            _charge: Charge {
                _permit: permit,
                bytes,
                stats: stats.clone(),
            },
            delivery: None,
            _batch_charges: Vec::new(),
        }
    }
    fn finish(mut frame: Received, resolved: u64) {
        frame.delivery.take().unwrap().complete(resolved);
    }

    #[tokio::test]
    async fn adding_a_path_keeps_existing_sql_pending_frames_and_generation() {
        let stats = Arc::default();
        let (controller, mut receiver) = Controller::new(&[1], 5, 4096);
        let sql = controller.sink_delivery(&[1], 10);
        controller
            .enqueue(1, 0, frame(&stats, 1, 30, 32, true).await)
            .await;
        controller.add(&[2], 20).unwrap();
        assert!(controller.add(&[2, 3], 20).is_err());
        assert_eq!(controller.0.state.lock().unwrap().paths.len(), 2);
        assert_eq!(controller.cursor(1), (0, 5));
        assert_eq!(stats.queued_bytes.load(Ordering::Relaxed), 32);
        controller
            .enqueue(2, 0, frame(&stats, 2, 40, 32, true).await)
            .await;
        let other = receiver.recv().await.unwrap().unwrap();
        assert_eq!(other.delivery.as_ref().unwrap().path(), 2);
        finish(other, 40);
        assert_eq!(controller.cursor(1), (0, 5));
        assert_eq!(controller.cursor(2), (0, 40));
        drop(sql);
        finish(receiver.recv().await.unwrap().unwrap(), 30);
        assert_eq!(controller.cursor(1), (0, 30));
        assert_eq!(stats.queued_bytes.load(Ordering::Relaxed), 0);
    }

    #[tokio::test]
    async fn sequence_gap_waits_for_sql_and_queued_prefix_without_resetting_siblings() {
        let stats = Arc::default();
        let (controller, mut receiver) = Controller::new(&[1, 2], 5, 4096);
        let sql = controller.sink_delivery(&[1], 10);
        controller
            .enqueue(1, 0, frame(&stats, 1, 20, 32, false).await)
            .await;
        controller
            .enqueue(1, 0, frame(&stats, 1, 25, 32, true).await)
            .await;
        controller.sequence_gap(1, 0, Some(3), Some(4));
        controller
            .enqueue(2, 0, frame(&stats, 2, 40, 32, true).await)
            .await;
        let sibling = receiver.recv().await.unwrap().unwrap();
        assert_eq!(sibling.delivery.as_ref().unwrap().path(), 2);
        finish(sibling, 40);
        assert!(
            tokio::time::timeout(Duration::from_millis(30), receiver.recv())
                .await
                .is_err()
        );
        assert_eq!(controller.cursor(1), (0, 5));
        drop(sql);
        finish(receiver.recv().await.unwrap().unwrap(), 5);
        assert_eq!(controller.cursor(1), (0, 5));
        finish(receiver.recv().await.unwrap().unwrap(), 25);
        assert_eq!(controller.cursor(1), (0, 25));
        assert!(
            tokio::time::timeout(Duration::from_millis(30), receiver.recv())
                .await
                .is_err()
        );
        assert_eq!(controller.cursor(1), (1, 25));
        assert_eq!(controller.cursor(2), (0, 40));
        // A delayed marker from the retired stream cannot reset its successor.
        controller.sequence_gap(1, 0, Some(4), Some(5));
        controller
            .enqueue(1, 1, frame(&stats, 1, 50, 32, true).await)
            .await;
        finish(receiver.recv().await.unwrap().unwrap(), 50);
        assert_eq!(controller.cursor(1), (1, 50));
        assert_eq!(stats.queued_bytes.load(Ordering::Relaxed), 0);
    }

    #[tokio::test]
    async fn sql_delivery_blocks_only_its_path_until_the_completion_guard_drops() {
        let stats = Arc::default();
        let (controller, mut receiver) = Controller::new(&[1, 2], 5, 4096);
        let delivery = controller.sink_delivery(&[1], 10);
        for id in [1, 2] {
            controller
                .enqueue(id, 0, frame(&stats, id, 20, 32, false).await)
                .await;
        }
        let other = receiver.recv().await.unwrap().unwrap();
        assert_eq!(other.delivery.as_ref().unwrap().path(), 2);
        finish(other, 20);
        assert!(
            tokio::time::timeout(Duration::from_millis(30), receiver.recv())
                .await
                .is_err()
        );
        drop(delivery);
        let own = receiver.recv().await.unwrap().unwrap();
        assert_eq!(own.delivery.as_ref().unwrap().path(), 1);
        finish(own, 20);
        assert_eq!(stats.queued_bytes.load(Ordering::Relaxed), 0);
    }

    #[tokio::test]
    async fn releasing_a_sql_blocked_path_fences_pending_frames_but_keeps_its_handler() {
        let stats = Arc::default();
        let (controller, mut receiver) = Controller::new(&[1, 2], 5, 4096);
        let delivery = controller.sink_delivery(&[1], 10);
        for ts in [20, 30] {
            controller
                .enqueue(1, 0, frame(&stats, 1, ts, 128, false).await)
                .await;
        }
        controller.enqueue_at(
            2,
            0,
            frame(&stats, 2, 40, 32, false).await,
            true,
            false,
            Instant::now(),
        );
        assert_eq!(controller.cursor(1), (1, 5));
        {
            let state = controller.0.state.lock().unwrap();
            assert_eq!(state.paths[&1].sink_busy, 1);
            assert_eq!(state.paths[&1].last_handled, 10);
            assert_eq!(state.paths[&1].bytes, 0);
        }
        controller
            .enqueue(1, 0, frame(&stats, 1, 50, 32, false).await)
            .await;
        controller
            .enqueue(1, 1, frame(&stats, 1, 50, 32, false).await)
            .await;
        let sibling = receiver.recv().await.unwrap().unwrap();
        assert_eq!(sibling.delivery.as_ref().unwrap().path(), 2);
        finish(sibling, 40);
        assert!(
            tokio::time::timeout(Duration::from_millis(30), receiver.recv())
                .await
                .is_err()
        );
        drop(delivery);
        finish(receiver.recv().await.unwrap().unwrap(), 50);
        assert_eq!(controller.cursor(1), (1, 50));
        assert_eq!(stats.queued_bytes.load(Ordering::Relaxed), 0);
    }

    #[tokio::test]
    async fn shared_source_path_stays_blocked_until_every_handler_finishes_or_is_cancelled() {
        let stats = Arc::default();
        let (controller, mut receiver) = Controller::new(&[1], 5, 4096);
        let first = controller.sink_delivery(&[1, 1], 10);
        let second = controller.sink_delivery(&[1], 20);
        assert_eq!(controller.0.state.lock().unwrap().paths[&1].sink_busy, 2);
        assert_eq!(
            controller.0.state.lock().unwrap().paths[&1].last_handled,
            10
        );
        controller
            .enqueue(1, 0, frame(&stats, 1, 30, 32, false).await)
            .await;
        drop(first);
        assert!(
            tokio::time::timeout(Duration::from_millis(30), receiver.recv())
                .await
                .is_err()
        );
        let task = tokio::spawn(async move {
            let _delivery = second;
            std::future::pending::<()>().await;
        });
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
        finish(receiver.recv().await.unwrap().unwrap(), 30);
        assert_eq!(stats.queued_bytes.load(Ordering::Relaxed), 0);
    }

    fn checkpoint(controller: &Controller, id: u64) -> u64 {
        controller.0.state.lock().unwrap().paths[&id]
            .progress
            .borrow()
            .checkpoint
    }
    fn release(controller: &Controller, id: u64) {
        controller.release_for_test(id);
    }
    #[tokio::test]
    async fn ordered_drop_waits_for_sql_and_queued_prefix_without_blocking_a_sibling() {
        let stats = Arc::default();
        let (controller, mut receiver) = Controller::new(&[1, 2], 5, 4096);
        let sql = controller.sink_delivery(&[1], 10);
        for (ts, resolved) in [(10, false), (15, true)] {
            controller
                .enqueue(1, 0, frame(&stats, 1, ts, 32, resolved).await)
                .await;
        }
        assert!(
            !controller
                .enqueue_with_drop(1, 0, frame(&stats, 1, 20, 400, false).await, true)
                .await
        );
        assert_eq!(stats.queued_bytes.load(Ordering::Relaxed), 64);
        assert_eq!(controller.cursor(1), (0, 5));
        assert!(
            tokio::time::timeout(Duration::from_millis(10), controller.readable(1, 0))
                .await
                .is_err()
        );
        controller
            .enqueue(2, 0, frame(&stats, 2, 25, 32, false).await)
            .await;
        let sibling = receiver.recv().await.unwrap().unwrap();
        assert_eq!(sibling.delivery.as_ref().unwrap().path(), 2);
        finish(sibling, 5);
        assert!(
            tokio::time::timeout(Duration::from_millis(10), receiver.recv())
                .await
                .is_err()
        );
        assert_eq!(controller.cursor(1), (0, 5));
        drop(sql);
        finish(receiver.recv().await.unwrap().unwrap(), 5);
        assert_eq!(controller.cursor(1), (0, 5));
        finish(receiver.recv().await.unwrap().unwrap(), 15);
        assert_eq!(controller.cursor(1), (0, 15));
        assert!(
            tokio::time::timeout(Duration::from_millis(10), receiver.recv())
                .await
                .is_err()
        );
        assert_eq!(controller.reset(1, 0).await, Some(15));
        controller
            .enqueue(1, 0, frame(&stats, 1, 100, 32, true).await)
            .await;
        controller
            .enqueue(1, 1, frame(&stats, 1, 20, 32, false).await)
            .await;
        finish(receiver.recv().await.unwrap().unwrap(), 15);
        assert_eq!(controller.cursor(1), (1, 15));
        assert_eq!(stats.queued_bytes.load(Ordering::Relaxed), 0);
    }
    #[tokio::test]
    async fn quota_drop_uses_the_preappend_area_ratio_and_preserves_resolved_signals() {
        let stats = Arc::default();
        let (controller, mut receiver) = Controller::new(&[1, 2, 3], 5, 1024);
        controller
            .enqueue(1, 0, frame(&stats, 1, 10, 1536, false).await)
            .await;
        assert!(
            !controller
                .enqueue_with_drop(2, 0, frame(&stats, 2, 20, 400, false).await, false)
                .await
        );
        assert!(
            controller
                .enqueue_with_drop(3, 0, frame(&stats, 3, 30, 32, true).await, true)
                .await
        );
        assert_eq!(controller.cursor(1), (0, 5));
        assert_eq!(controller.cursor(2), (0, 5));
        assert_eq!(controller.0.state.lock().unwrap().bytes, 1568);
        finish(receiver.recv().await.unwrap().unwrap(), 5);
        let resolved = receiver.recv().await.unwrap().unwrap();
        assert_eq!(resolved.delivery.as_ref().unwrap().path(), 3);
        finish(resolved, 30);
        assert_eq!(controller.cursor(2), (1, 5));
        assert_eq!(controller.cursor(3), (0, 30));
        assert_eq!(stats.queued_bytes.load(Ordering::Relaxed), 0);
    }
    #[tokio::test]
    async fn quota_release_keeps_the_handed_frame_and_drops_the_incoming_sibling_data() {
        let stats = Arc::default();
        let (controller, mut receiver) = Controller::new(&[1, 2], 5, 1024);
        controller
            .enqueue(1, 0, frame(&stats, 1, 10, 32, false).await)
            .await;
        let handed = receiver.recv().await.unwrap().unwrap();
        controller
            .enqueue(1, 0, frame(&stats, 1, 20, 1536, false).await)
            .await;
        assert!(
            !controller
                .enqueue_with_drop(2, 0, frame(&stats, 2, 30, 400, false).await, false)
                .await
        );
        assert_eq!(controller.cursor(1), (1, 5));
        assert_eq!(stats.queued_bytes.load(Ordering::Relaxed), 32);
        assert!(
            tokio::time::timeout(Duration::from_millis(10), receiver.recv())
                .await
                .is_err()
        );
        assert_eq!(controller.cursor(2), (1, 5));
        finish(handed, 10);
        assert_eq!(controller.cursor(1), (1, 5));
        assert_eq!(stats.queued_bytes.load(Ordering::Relaxed), 0);
    }
    #[test]
    fn collector_policy_matches_all_pinned_native_profiles() {
        let oracle: serde_json::Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/collector-memory-native.json"
        ))
        .unwrap();
        let profiles = oracle["profiles"].as_array().unwrap();
        assert_eq!(profiles.len(), 3120);
        for sample in profiles {
            assert_eq!(
                feedback(
                    sample["paused"].as_bool().unwrap(),
                    sample["path_pending"].as_u64().unwrap(),
                    sample["area_pending"].as_u64().unwrap(),
                    sample["budget"].as_u64().unwrap() as u32,
                    sample["path_count"].as_u64().unwrap() as usize,
                ),
                (
                    sample["pause"].as_bool().unwrap(),
                    sample["resume"].as_bool().unwrap()
                ),
                "{sample}"
            );
        }
    }
    #[tokio::test]
    async fn native_batch_handoff_matches_limits_and_retains_all_allocations() {
        use super::super::collector_batch::Limits;
        for (count, limit, sizes, expected) in [
            (3, 0, vec![32; 7], vec![3, 3, 1]),
            (0, 0, vec![32; 4], vec![1, 1, 1, 1]),
            (1, 4096, vec![32; 9], vec![4, 4, 1]),
            (10, 63, vec![32, 80, 32], vec![2, 1]),
            (10, 32, vec![80, 16, 16], vec![1, 2]),
        ] {
            let stats = Arc::default();
            let (controller, mut receive) = Controller::new(&[1], 5, 65536);
            controller.native_batch_limits(Limits::new(count, limit));
            let total: u64 = sizes.iter().sum();
            for (index, bytes) in sizes.into_iter().enumerate() {
                controller
                    .enqueue(
                        1,
                        0,
                        frame(&stats, 1, index as u64 + 10, bytes, false).await,
                    )
                    .await;
            }
            let mut remaining = total;
            for count in expected {
                let batch = receive.recv().await.unwrap().unwrap();
                assert_eq!(batch.message.events.len(), count);
                assert_eq!(batch._batch_charges.len(), count - 1);
                assert_eq!(stats.queued_bytes.load(Ordering::Relaxed), remaining);
                let bytes = batch._charge.bytes
                    + batch
                        ._batch_charges
                        .iter()
                        .map(|charge| charge.bytes)
                        .sum::<u64>();
                assert_eq!(controller.0.state.lock().unwrap().bytes, remaining - bytes);
                finish(batch, 5);
                remaining -= bytes;
                assert_eq!(stats.queued_bytes.load(Ordering::Relaxed), remaining);
            }
            assert_eq!(remaining, 0);
        }
    }
    #[tokio::test]
    async fn native_batch_control_barrier_and_release_fence_cannot_publish_queued_progress() {
        use super::super::collector_batch::Limits;
        let stats = Arc::default();
        let (controller, mut receive) = Controller::new(&[1, 2], 5, 65536);
        controller.native_batch_limits(Limits::new(10, 0));
        for (ts, resolved) in [(10, false), (20, true)] {
            controller
                .enqueue(1, 0, frame(&stats, 1, ts, 32, resolved).await)
                .await;
        }
        let mut control = frame(&stats, 1, 25, 16, false).await;
        control.message.events[0].event = None;
        controller.enqueue(1, 0, control).await;
        controller
            .enqueue(1, 0, frame(&stats, 1, 30, 32, false).await)
            .await;
        controller
            .enqueue(2, 0, frame(&stats, 2, 40, 32, false).await)
            .await;
        let handed = receive.recv().await.unwrap().unwrap();
        assert_eq!(handed.message.events.len(), 2);
        let peer = receive.recv().await.unwrap().unwrap();
        assert_eq!(peer.delivery.as_ref().unwrap().path(), 2);
        finish(peer, 40);
        assert_eq!(checkpoint(&controller, 2), 40);
        finish(handed, 20);
        let control = receive.recv().await.unwrap().unwrap();
        assert_eq!(control.message.events.len(), 1);
        assert!(!control.batch_class().batchable);
        release(&controller, 1);
        assert_eq!(stats.queued_bytes.load(Ordering::Relaxed), 16);
        finish(control, 99);
        assert_eq!(checkpoint(&controller, 1), 20);
        assert_eq!(stats.queued_bytes.load(Ordering::Relaxed), 0);
        controller
            .enqueue(1, 1, frame(&stats, 1, 50, 32, false).await)
            .await;
        finish(receive.recv().await.unwrap().unwrap(), 50);
        assert_eq!(checkpoint(&controller, 1), 50);
    }
    #[tokio::test]
    async fn batched_handoff_retains_every_charge_and_fences_its_old_ack_after_release() {
        let stats = Arc::default();
        let (controller, mut receive) = Controller::new(&[1], 5, 4096);
        controller.batch_limits(3, 96);
        for (ts, resolved) in [(10, false), (20, false), (30, true), (40, false)] {
            controller
                .enqueue(1, 0, frame(&stats, 1, ts, 32, resolved).await)
                .await;
        }
        let batch = receive.recv().await.unwrap().unwrap();
        assert_eq!(batch.message.events.len(), 3);
        assert_eq!(batch._batch_charges.len(), 2);
        assert_eq!(controller.0.state.lock().unwrap().bytes, 32);
        assert_eq!(stats.queued_bytes.load(Ordering::Relaxed), 128);
        release(&controller, 1);
        assert_eq!(stats.queued_bytes.load(Ordering::Relaxed), 96);
        finish(batch, 30);
        assert_eq!(checkpoint(&controller, 1), 5);
        assert_eq!(stats.queued_bytes.load(Ordering::Relaxed), 0);
    }
    #[tokio::test]
    async fn batch_byte_limit_keeps_the_next_frame_queued_and_allows_an_oversized_frame() {
        let stats = Arc::default();
        let (controller, mut receive) = Controller::new(&[1], 5, 4096);
        controller.batch_limits(100, 63);
        for (ts, bytes) in [(10, 32), (20, 80), (30, 32)] {
            controller
                .enqueue(1, 0, frame(&stats, 1, ts, bytes, false).await)
                .await;
        }
        for bytes in [32, 80, 32] {
            let batch = receive.recv().await.unwrap().unwrap();
            assert_eq!(batch.message.events.len(), 1);
            assert_eq!(batch._charge.bytes, bytes);
            finish(batch, 5);
        }
        assert_eq!(stats.queued_bytes.load(Ordering::Relaxed), 0);
    }
    #[tokio::test]
    async fn bounded_batches_do_not_take_frames_from_another_ready_path() {
        let stats = Arc::default();
        let (controller, mut receive) = Controller::new(&[1, 2], 5, 4096);
        controller.batch_limits(2, 4096);
        for id in [1, 1, 1, 2] {
            controller
                .enqueue(id, 0, frame(&stats, id, 10, 32, false).await)
                .await;
        }
        let first = receive.recv().await.unwrap().unwrap();
        assert_eq!(first.message.events.len(), 2);
        let peer = receive.recv().await.unwrap().unwrap();
        assert_eq!(peer.delivery.as_ref().unwrap().path(), 2);
        assert_eq!(peer.message.events.len(), 1);
        finish(peer, 5);
        finish(first, 5);
        finish(receive.recv().await.unwrap().unwrap(), 5);
        assert_eq!(stats.queued_bytes.load(Ordering::Relaxed), 0);
    }
    #[tokio::test]
    async fn release_preserves_handed_frame_and_other_path_but_fences_queued_watermark() {
        let stats = Arc::default();
        let (controller, mut receive) = Controller::new(&[1, 2], 5, 4096);
        controller
            .enqueue(1, 0, frame(&stats, 1, 10, 32, false).await)
            .await;
        let handed = receive.recv().await.unwrap().unwrap();
        controller
            .enqueue(1, 0, frame(&stats, 1, 20, 400, false).await)
            .await;
        controller
            .enqueue(1, 0, frame(&stats, 1, 100, 32, true).await)
            .await;
        controller
            .enqueue(2, 0, frame(&stats, 2, 21, 400, false).await)
            .await;
        assert_eq!(checkpoint(&controller, 1), 5);
        release(&controller, 1);
        assert_eq!(controller.generation(1), 1);
        assert_eq!(controller.reset(1, 0).await, Some(5));
        let peer = receive.recv().await.unwrap().unwrap();
        assert_eq!(peer.delivery.as_ref().unwrap().path(), 2);
        finish(peer, 5);
        // A late completion from the old body must not advance replay progress.
        finish(handed, 10);
        assert_eq!(checkpoint(&controller, 1), 5);
        controller
            .enqueue(1, 0, frame(&stats, 1, 100, 32, true).await)
            .await;
        controller
            .enqueue(1, 1, frame(&stats, 1, 20, 400, false).await)
            .await;
        finish(receive.recv().await.unwrap().unwrap(), 5);
        controller
            .enqueue(1, 1, frame(&stats, 1, 20, 32, true).await)
            .await;
        assert_eq!(checkpoint(&controller, 1), 5);
        finish(receive.recv().await.unwrap().unwrap(), 20);
        assert_eq!(checkpoint(&controller, 1), 20);
        assert_eq!(stats.queued_bytes.load(Ordering::Relaxed), 0);
    }
    #[tokio::test]
    async fn abandoned_handoff_never_acknowledges_queued_progress() {
        let stats = Arc::default();
        let (controller, mut receive) = Controller::new(&[1], 5, 4096);
        controller
            .enqueue(1, 0, frame(&stats, 1, 100, 32, true).await)
            .await;
        drop(receive.recv().await.unwrap().unwrap());
        assert_eq!(checkpoint(&controller, 1), 5);
        assert!(!controller.0.state.lock().unwrap().paths[&1].busy);
        assert_eq!(stats.queued_bytes.load(Ordering::Relaxed), 0);
    }
    #[tokio::test]
    async fn path_pause_blocks_only_its_reader_and_consumption_resumes_it() {
        let stats = Arc::default();
        let (controller, mut receive) = Controller::new(&[1, 2], 5, 1024);
        controller
            .enqueue(1, 0, frame(&stats, 1, 10, 600, false).await)
            .await;
        assert!(
            tokio::time::timeout(Duration::from_millis(10), controller.readable(1, 0))
                .await
                .is_err()
        );
        assert!(controller.readable(2, 0).await);
        finish(receive.recv().await.unwrap().unwrap(), 5);
        assert!(controller.readable(1, 0).await);
        assert_eq!(stats.queued_bytes.load(Ordering::Relaxed), 0);
    }
    #[tokio::test]
    async fn natural_deadlock_releases_newest_handled_paths_to_sixty_percent() {
        let stats = Arc::default();
        let (controller, mut receive) = Controller::new(&[1, 2, 3], 5, 4096);
        let mut handed = Vec::new();
        for (id, ts) in [(1, 10), (2, 20)] {
            controller
                .enqueue(id, 0, frame(&stats, id, ts, 32, false).await)
                .await;
            handed.push(receive.recv().await.unwrap().unwrap());
            controller
                .enqueue(id, 0, frame(&stats, id, ts + 1, 1400, false).await)
                .await;
        }
        let now = Instant::now() + Duration::from_secs(6);
        controller.enqueue_at(
            3,
            0,
            frame(&stats, 3, 30, 1, false).await,
            false,
            false,
            now,
        );
        assert_eq!(controller.generation(1), 1);
        assert_eq!(controller.generation(2), 1);
        assert_eq!(controller.generation(3), 0);
        assert_eq!(controller.0.state.lock().unwrap().bytes, 1);
        finish(receive.recv().await.unwrap().unwrap(), 5);
        drop(handed);
        assert_eq!(stats.queued_bytes.load(Ordering::Relaxed), 0);
    }
    #[tokio::test]
    async fn release_priority_minimum_size_and_cooldown_match_native() {
        let stats = Arc::default();
        let (controller, mut receive) = Controller::new(&[1, 2, 3], 5, 4096);
        let mut handed = Vec::new();
        for (id, ts, bytes) in [(1, 10, 256), (2, 20, 800), (3, 30, 255)] {
            controller
                .enqueue(id, 0, frame(&stats, id, ts, 1, false).await)
                .await;
            handed.push(receive.recv().await.unwrap().unwrap());
            controller
                .enqueue(id, 0, frame(&stats, id, ts + 1, bytes, false).await)
                .await;
        }
        let now = Instant::now();
        {
            let mut state = controller.0.state.lock().unwrap();
            controller.release_memory(&mut state, now);
            assert_eq!(state.paths[&2].progress.borrow().generation, 1);
            assert_eq!(state.paths[&1].progress.borrow().generation, 0);
            assert_eq!(state.paths[&3].progress.borrow().generation, 0);
            controller.release_memory(&mut state, now + Duration::from_millis(999));
            assert_eq!(state.paths[&1].progress.borrow().generation, 0);
            controller.release_memory(&mut state, now + Duration::from_secs(1));
            assert_eq!(state.paths[&1].progress.borrow().generation, 1);
            assert_eq!(state.paths[&3].progress.borrow().generation, 0);
        }
        drop(handed);
        drop(receive);
        assert_eq!(stats.queued_bytes.load(Ordering::Relaxed), 0);
    }
    #[tokio::test]
    async fn resolved_merge_precedes_forced_release_and_keeps_latest_consumed_progress() {
        let stats = Arc::default();
        let (controller, mut receive) = Controller::new(&[1], 5, 4096);
        controller
            .enqueue(1, 0, frame(&stats, 1, 10, 32, true).await)
            .await;
        let now = Instant::now();
        controller.enqueue_at(1, 0, frame(&stats, 1, 20, 32, true).await, true, false, now);
        assert!(controller.0.state.lock().unwrap().last_release.is_none());
        assert_eq!(stats.queued_bytes.load(Ordering::Relaxed), 32);
        finish(receive.recv().await.unwrap().unwrap(), 20);
        assert_eq!(checkpoint(&controller, 1), 20);
    }
    #[tokio::test]
    async fn closing_receiver_clears_pending_charges_and_wakes_paused_readers() {
        let stats = Arc::default();
        let (controller, receive) = Controller::new(&[1], 5, 1024);
        controller
            .enqueue(1, 0, frame(&stats, 1, 10, 900, false).await)
            .await;
        drop(receive);
        assert!(!controller.readable(1, 0).await);
        assert_eq!(controller.reset(1, 0).await, None);
        controller
            .enqueue(1, 0, frame(&stats, 1, 11, 900, false).await)
            .await;
        assert_eq!(stats.queued_bytes.load(Ordering::Relaxed), 0);
    }

    #[tokio::test]
    async fn crossing_an_area_threshold_rechecks_bytes_on_other_paths() {
        let stats = Arc::default();
        let (controller, mut receive) = Controller::new(&[1, 2, 3], 5, 1000);
        controller
            .enqueue(1, 0, frame(&stats, 1, 10, 150, false).await)
            .await;
        assert!(
            !controller.0.state.lock().unwrap().paths[&1]
                .progress
                .borrow()
                .paused
        );
        controller
            .enqueue(2, 0, frame(&stats, 2, 10, 400, false).await)
            .await;
        assert!(
            controller.0.state.lock().unwrap().paths[&1]
                .progress
                .borrow()
                .paused
        );
        controller.release_for_test(2);
        // The path is still above the lower hysteresis bound. Draining its
        // admitted frame resumes it without touching the other paths.
        assert!(
            controller.0.state.lock().unwrap().paths[&1]
                .progress
                .borrow()
                .paused
        );
        finish(receive.recv().await.unwrap().unwrap(), 10);
        assert!(
            !controller.0.state.lock().unwrap().paths[&1]
                .progress
                .borrow()
                .paused
        );
    }
}
