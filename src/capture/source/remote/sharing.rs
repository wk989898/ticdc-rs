//! Capture-local subscription reuse. The retained prefix belongs to the raw
//! producer, while each subscriber owns an independent published checkpoint.
use super::*;
use std::sync::Weak;

const IDLE_TTL: Duration = Duration::from_secs(60);

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct Extent {
    pub source: u64,
    pub keyspace: Option<super::super::keyspace::Identity>,
    pub old_values: bool,
    pub filter_loop: bool,
    pub low_latency: bool,
    pub sorter: crate::sorter::Spec,
    pub ranges: Vec<Span>,
}

impl Extent {
    pub(super) fn new(request: &Subscribe, tables: &[Table]) -> Result<Self> {
        let refs = tables.iter().collect::<Vec<_>>();
        let mut ranges = if let Some(span) = &request.span {
            vec![span.clone()]
        } else {
            tables
                .iter()
                .flat_map(|table| {
                    table
                        .physical
                        .iter()
                        .zip(table.spans())
                        .map(|(id, (start, end))| Span {
                            table_id: *id,
                            start,
                            end,
                        })
                })
                .collect()
        };
        ranges.sort_by(|a, b| (a.table_id, &a.start, &a.end).cmp(&(b.table_id, &b.start, &b.end)));
        ensure!(!ranges.is_empty(), "empty shared source extent");
        Ok(Self {
            source: request.source,
            keyspace: request.keyspace.clone(),
            old_values: request.old_values,
            low_latency: request.low_latency,
            filter_loop: crate::bdr::filter_loop(request.bdr_mode, &refs)?,
            sorter: request.sorter.clone(),
            ranges,
        })
    }

    fn covers(&self, other: &Self) -> bool {
        self.source == other.source
            && self.keyspace == other.keyspace
            && self.old_values == other.old_values
            && self.filter_loop == other.filter_loop
            && self.low_latency == other.low_latency
            && self.sorter == other.sorter
            && other.ranges.iter().all(|wanted| {
                self.ranges.iter().any(|actual| {
                    actual.table_id == wanted.table_id
                        && actual.start <= wanted.start
                        && wanted.end <= actual.end
                })
            })
    }

    pub(super) fn contains(&self, raw_key: &[u8]) -> bool {
        Span::candidates(&self.ranges, raw_key, |span| span.table_id)
            .iter()
            .any(|span| span.contains(raw_key))
    }
}

#[derive(Debug)]
struct Window {
    retained: u64,
    resolved: u64,
    initialized: bool,
    closed: Option<(String, bool)>,
    subscribers: BTreeMap<String, u64>,
    pins: BTreeMap<u64, usize>,
    idle_since: Option<tokio::time::Instant>,
}

impl Window {
    fn new(checkpoint: u64) -> Self {
        Self {
            retained: checkpoint,
            resolved: checkpoint,
            initialized: false,
            closed: None,
            subscribers: BTreeMap::new(),
            pins: BTreeMap::new(),
            idle_since: None,
        }
    }

    fn admits(&self, start: u64, only_reuse: bool, now: tokio::time::Instant) -> bool {
        self.closed.is_none()
            && !self.expired(now)
            && (!only_reuse || self.initialized)
            && self.retained <= start
            && start <= self.resolved
    }

    fn attach(
        &mut self,
        id: String,
        start: u64,
        only_reuse: bool,
        now: tokio::time::Instant,
    ) -> bool {
        if self.subscribers.contains_key(&id) || !self.admits(start, only_reuse, now) {
            return false;
        }
        self.subscribers.insert(id, start);
        self.idle_since = None;
        true
    }

    fn detach(&mut self, id: &str, now: tokio::time::Instant) {
        if self.subscribers.remove(id).is_some() && self.subscribers.is_empty() {
            self.idle_since = Some(now);
        }
    }

    fn expired(&self, now: tokio::time::Instant) -> bool {
        self.idle_since
            .is_some_and(|idle| now.saturating_duration_since(idle) >= IDLE_TTL)
    }

    fn published(&mut self, id: &str, checkpoint: u64) -> Result<()> {
        ensure!(
            checkpoint <= self.resolved,
            "shared source subscriber exceeded resolved frontier"
        );
        let previous = self
            .subscribers
            .get_mut(id)
            .context("shared source subscriber is absent")?;
        ensure!(
            checkpoint >= *previous,
            "shared source subscriber checkpoint regressed"
        );
        *previous = checkpoint;
        Ok(())
    }

    fn advance(&mut self, resolved: u64, initialized: bool) -> Result<Option<u64>> {
        ensure!(
            resolved >= self.resolved,
            "shared source resolved frontier regressed"
        );
        self.resolved = resolved;
        self.initialized |= initialized;
        // Reserve retirement before any I/O. A concurrent join can never see
        // a prefix that the producer has already committed to deleting.
        let Some(minimum) = self.subscribers.values().copied().min() else {
            return Ok(None);
        };
        let minimum = self
            .pins
            .first_key_value()
            .map_or(minimum, |(&after, _)| minimum.min(after));
        if minimum > self.retained {
            self.retained = minimum;
            Ok(Some(minimum))
        } else {
            Ok(None)
        }
    }
}

pub(super) struct Shared {
    pub id: String,
    pub extent: Extent,
    pub root: std::path::PathBuf,
    window: Mutex<Window>,
    changed: watch::Sender<u64>,
    reader: tokio::sync::Mutex<Option<Pipeline>>,
    stats: Arc<crate::sorter::Stats>,
}

impl Shared {
    fn new(extent: Extent, directory: &std::path::Path, checkpoint: u64) -> Arc<Self> {
        let id = uuid::Uuid::new_v4().to_string();
        let root = directory.join(format!("shared-{id}"));
        Arc::new(Self {
            id,
            extent,
            root,
            window: Mutex::new(Window::new(checkpoint)),
            changed: watch::channel(0).0,
            reader: tokio::sync::Mutex::new(None),
            stats: Arc::default(),
        })
    }

    fn notify(&self) {
        self.changed
            .send_modify(|version| *version = version.wrapping_add(1));
    }

    fn attach(self: &Arc<Self>, id: &str, start: u64, only_reuse: bool) -> Option<Lease> {
        if !self.window.lock().unwrap().attach(
            id.into(),
            start,
            only_reuse,
            tokio::time::Instant::now(),
        ) {
            return None;
        }
        self.notify();
        Some(Lease {
            shared: self.clone(),
            id: id.into(),
        })
    }

    pub(super) async fn install_reader(&self, pipeline: &Pipeline, memory: u64) -> Result<()> {
        let reader = pipeline.reader(memory).await?;
        *self.reader.lock().await = Some(reader);
        self.notify();
        Ok(())
    }

    pub(super) async fn open_reader(&self, memory: u64, start: u64) -> Result<Pipeline> {
        let mut changed = self.changed.subscribe();
        loop {
            self.check_open()?;
            {
                let reader = self.reader.lock().await;
                if let Some(reader) = reader.as_ref() {
                    let mut reader = reader.reader(memory).await?;
                    reader.checkpoint = start;
                    return Ok(reader);
                }
            }
            changed
                .changed()
                .await
                .context("shared source producer closed")?;
        }
    }

    fn check_open(&self) -> Result<()> {
        let window = self.window.lock().unwrap();
        Self::check_window(&window)?;
        Ok(())
    }

    fn check_window(window: &Window) -> Result<()> {
        if let Some((error, fatal)) = &window.closed {
            if *fatal {
                return Err(Fatal(error.clone()).into());
            }
            anyhow::bail!("{error}");
        }
        Ok(())
    }

    pub(super) fn advance(&self, resolved: u64, initialized: bool) -> Result<Option<u64>> {
        let target = self.window.lock().unwrap().advance(resolved, initialized)?;
        self.notify();
        Ok(target)
    }

    pub(super) fn idle(&self) -> bool {
        self.window.lock().unwrap().subscribers.is_empty()
    }

    pub(super) fn expired(&self) -> bool {
        self.window
            .lock()
            .unwrap()
            .expired(tokio::time::Instant::now())
    }

    pub(super) fn close(&self, reason: String, fatal: bool) {
        self.window.lock().unwrap().closed = Some((reason, fatal));
        self.notify();
    }
}

impl Drop for Shared {
    fn drop(&mut self) {
        self.reader.get_mut().take();
        let _ = std::fs::remove_dir_all(&self.root);
    }
}

pub(super) struct Lease {
    pub shared: Arc<Shared>,
    id: String,
}

// Publication may finish long before SQL commits. Queued intervals and
// dispatcher readers keep the producer from reclaiming the borrowed prefix.
struct PinGuard {
    shared: Weak<Shared>,
    after: u64,
}

impl Drop for PinGuard {
    fn drop(&mut self) {
        if let Some(shared) = self.shared.upgrade() {
            let mut window = shared.window.lock().unwrap();
            let count = window.pins.get_mut(&self.after).unwrap();
            *count -= 1;
            if *count == 0 {
                window.pins.remove(&self.after);
            }
        }
    }
}

impl Lease {
    fn pin(&self, after: u64) -> Result<PinGuard> {
        let mut window = self.shared.window.lock().unwrap();
        ensure!(
            window.subscribers.get(&self.id) == Some(&after) && after >= window.retained,
            "local reader lost its retained prefix"
        );
        *window.pins.entry(after).or_default() += 1;
        Ok(PinGuard {
            shared: Arc::downgrade(&self.shared),
            after,
        })
    }

    pub(super) fn published(&self, checkpoint: u64) -> Result<()> {
        self.shared
            .window
            .lock()
            .unwrap()
            .published(&self.id, checkpoint)?;
        self.shared.notify();
        Ok(())
    }

    pub(super) async fn resolved_after(&self, checkpoint: u64) -> Result<u64> {
        let mut changed = self.shared.changed.subscribe();
        loop {
            {
                let window = self.shared.window.lock().unwrap();
                Shared::check_window(&window)?;
                ensure!(
                    window.retained <= checkpoint,
                    "shared source subscriber fell behind its retained checkpoint"
                );
                if window.initialized && window.resolved > checkpoint {
                    return Ok(window.resolved);
                }
            }
            // Idle watermarks keep the transport alive even when the source is
            // caught up. A timeout is just another observation of the window.
            if tokio::time::timeout(Duration::from_secs(1), changed.changed())
                .await
                .is_err()
            {
                self.shared.check_open()?;
                return Ok(checkpoint);
            }
        }
    }
}

impl Drop for Lease {
    fn drop(&mut self) {
        self.shared
            .window
            .lock()
            .unwrap()
            .detach(&self.id, tokio::time::Instant::now());
        self.shared.notify();
    }
}

#[derive(Clone, Default)]
pub(super) struct Registry(Arc<Mutex<BTreeMap<i64, Vec<Weak<Shared>>>>>);

impl Registry {
    /// Reuse an exact or smallest containing source range before allocating a
    /// new producer. A reuse-only probe never creates a subscription.
    pub(super) fn acquire(
        &self,
        extent: Extent,
        directory: &std::path::Path,
        id: &str,
        start: u64,
        only_reuse: bool,
    ) -> Option<(Lease, bool)> {
        let mut entries = self.0.lock().unwrap();
        let mut candidates = entries
            .get(&extent.ranges.first()?.table_id)
            .into_iter()
            .flat_map(|bucket| bucket.iter())
            .filter_map(Weak::upgrade)
            .filter(|shared| shared.extent.covers(&extent))
            .collect::<Vec<_>>();
        while !candidates.is_empty() {
            // Containment is a partial order, not a sorting comparator.
            let index = candidates
                .iter()
                .position(|entry| entry.extent == extent)
                .unwrap_or_else(|| {
                    candidates
                        .iter()
                        .enumerate()
                        .fold(0, |best, (index, entry)| {
                            if candidates[best].extent.covers(&entry.extent) {
                                index
                            } else {
                                best
                            }
                        })
                });
            let candidate = candidates.swap_remove(index);
            if let Some(lease) = candidate.attach(id, start, only_reuse) {
                return Some((lease, false));
            }
        }
        if only_reuse {
            return None;
        }
        let shared = Shared::new(extent, directory, start);
        let lease = shared
            .attach(id, start, false)
            .expect("new source window accepts its initial subscriber");
        for table in shared
            .extent
            .ranges
            .iter()
            .map(|span| span.table_id)
            .collect::<BTreeSet<_>>()
        {
            entries
                .entry(table)
                .or_default()
                .push(Arc::downgrade(&shared));
        }
        Some((lease, true))
    }

    pub(super) fn forget(&self, shared: &Shared) {
        let mut entries = self.0.lock().unwrap();
        for table in shared
            .extent
            .ranges
            .iter()
            .map(|span| span.table_id)
            .collect::<BTreeSet<_>>()
        {
            if let Some(bucket) = entries.get_mut(&table) {
                bucket.retain(|entry| entry.upgrade().is_some_and(|entry| entry.id != shared.id));
                if bucket.is_empty() {
                    entries.remove(&table);
                }
            }
        }
    }

    pub(super) fn snapshot(&self) -> Vec<Value> {
        let entries = self.0.lock().unwrap();
        let mut unique = BTreeMap::new();
        for shared in entries.values().flatten().filter_map(Weak::upgrade) {
            if unique.contains_key(&shared.id) {
                continue;
            }
            let window = shared.window.lock().unwrap();
            if window.closed.is_some() {
                continue;
            }
            unique.insert(shared.id.clone(), json!({"id":shared.id,"source":shared.extent.source,
                "keyspace":shared.extent.keyspace,"spans":shared.extent.ranges,"checkpoint":window.retained,
                "resolved":window.resolved,"initialized":window.initialized,"subscribers":window.subscribers,
                "pinned_intervals":window.pins.values().sum::<usize>(),"idle":window.subscribers.is_empty()}));
        }
        unique.into_values().collect()
    }
}

/// Nonuniform recovery floors require their own raw producer: the current
/// common retained frontier cannot prove all per-physical-table start TSOs.
pub(super) fn shareable(request: &Subscribe, extent: &Extent) -> bool {
    extent.ranges.iter().all(|span| {
        request.recovery.position(span.table_id, request.checkpoint) == request.checkpoint
    })
}

/// A producer is scoped to the capture and raw span, rather than the first
/// feed's authority. Each subscriber independently keeps its existing
/// coordinator, layout, cancellation and drain fences in open_stream.
pub(super) fn start_producer(
    service: Service,
    request: Subscribe,
    tables: Vec<Table>,
    mut pd: Pd,
    shared: Arc<Shared>,
) -> Result<()> {
    let permit = match service.drain.enter(request.source) {
        Ok(permit) => permit,
        Err(error) => {
            shared.close(format!("{error:#}"), false);
            service.sharing.forget(&shared);
            return Err(error);
        }
    };
    service.producers.clone().spawn(async move {
        let _permit = permit;
        let (_stop, mut control) = crate::worker::Control::new(service.base.upstream.clone());
        control.source_collector = false;
        control.ordered_transactions = crate::sorter::SORTER_TXN;
        control.bdr_mode = request.bdr_mode;
        control.low_latency = request.low_latency;
        control.recovery = request.recovery.clone();
        control.encryption = service.base.encryption.clone();
        control.node_store = service.base.node_store.clone();
        control.sorter = request.sorter.limited_by(&service.base.sorter);
        control.sorter_dir = shared.root.clone();
        control.stats = shared.stats.clone();
        let mut failed = service.failed.clone();
        let mut stopped = service.stopped.clone();
        let produce = async {
            let mut puller = Puller::connect_selection(
                &mut pd,
                &tables.iter().collect::<Vec<_>>(),
                request.checkpoint,
                request.old_values,
                &format!("shared:{}", shared.id),
                &control,
                request.span.clone(),
            )
            .await?;
            puller
                .pipeline
                .store
                .event_store_compression(crate::sorter::event_store_options::configured());
            shared
                .install_reader(&puller.pipeline, control.sorter.memory_quota_bytes)
                .await?;
            let mut advance = ResolvedAdvance::new(request.low_latency);
            loop {
                let snapshot = service
                    .registration
                    .registered_drain_target(request.source)
                    .await?;
                let observation = service.drain.observe(&snapshot)?;
                if shared.expired()
                    || shared.idle()
                        && observation.liveness != crate::presence::drain::local::Liveness::Running
                {
                    return Ok::<(), anyhow::Error>(());
                }
                let resolved = puller
                    .next(&mut control)
                    .await?
                    .context("shared event-service producer cancelled")?;
                let initialized = puller.pipeline.initialized();
                if !advance.due(resolved, initialized, tokio::time::Instant::now()) {
                    continue;
                }
                if let Some(through) = shared.advance(resolved, initialized)? {
                    puller.pipeline.acknowledge(through).await?;
                }
            }
        };
        let result = tokio::select! { biased;
            _ = crate::presence::fenced(&mut failed) => Ok(()),
            _ = crate::presence::fenced(&mut stopped) => Ok(()),
            result = produce => result,
        };
        match result {
            Ok(()) => shared.close("shared event-service producer retired".into(), false),
            Err(error) => {
                log::warn!("shared event-service producer {}: {error:#}", shared.id);
                shared.close(format!("{error:#}"), error.is::<Fatal>());
            }
        }
        service.sharing.forget(&shared);
    });
    Ok(())
}

async fn publish_shared_interval(
    reader: &mut Pipeline,
    extent: &Extent,
    resolved: u64,
    publisher: &mut Publisher,
    budget: usize,
    mut on_rows: impl FnMut(usize),
) -> Result<()> {
    let limit = budget.saturating_sub(64).max(1);
    let mut rows = Vec::new();
    let mut bytes = 0usize;
    let mut after_ts = reader.checkpoint;
    while let Some(ts) = reader.store.next_stamp(after_ts, resolved).await? {
        let mut after = Vec::new();
        loop {
            let batch = reader.store.batch(ts, &after, None).await?;
            if batch.is_empty() {
                break;
            }
            after = batch.last().unwrap().key.clone();
            for mut row in batch.into_iter().filter(|row| extent.contains(&row.key)) {
                row.r#type = cdcpb::event::LogType::Committed as i32;
                let size = row.encoded_len().saturating_add(16);
                if !rows.is_empty() && bytes.saturating_add(size) > limit {
                    publish_rows(publisher, &mut rows, &mut on_rows).await?;
                    bytes = 0;
                }
                bytes = bytes.saturating_add(size);
                rows.push(row);
            }
        }
        after_ts = ts;
    }
    publish_rows(publisher, &mut rows, &mut on_rows).await?;
    publisher.frame(Event::ResolvedTs(resolved)).await?;
    // This is a read-only cursor; only the shared producer can delete rows.
    reader.checkpoint = resolved;
    Ok(())
}

pub(super) struct Subscription {
    pub extent: Extent,
    pub lease: Lease,
    pub reused: bool,
}

pub(super) async fn serve(
    service: &Service,
    request: &Subscribe,
    subscription: Subscription,
    local: Option<local::Link>,
    publisher: &mut Publisher,
    memory: u64,
) -> Result<()> {
    let Subscription {
        ref extent,
        lease,
        reused,
    } = subscription;
    let id = &lease.id;
    if let Some(session) = service.sessions.lock().unwrap().get_mut(id) {
        session["shared_subscription_id"] = json!(lease.shared.id);
        session["shared_reused"] = json!(reused);
        session["local_reader"] = json!(local.is_some());
    }
    let mut reader = lease.shared.open_reader(memory, request.checkpoint).await?;
    let policy = crate::sorter::event_store_options::configured();
    loop {
        let resolved = lease.resolved_after(reader.checkpoint).await?;
        if let Some(link) = &local {
            if resolved > reader.checkpoint {
                let part = reader.store.resolved_interval(
                    &extent.ranges,
                    reader.checkpoint,
                    resolved,
                    lease.pin(reader.checkpoint)?,
                )?;
                if let Some(part) = part {
                    let rows = part.rows;
                    link.send(publisher, part).await?;
                    if let Some(session) = service.sessions.lock().unwrap().get_mut(id) {
                        session["rows"] = json!(session["rows"].as_u64().unwrap() + rows);
                    }
                }
            }
            publisher.frame(Event::ResolvedTs(resolved)).await?;
            reader.checkpoint = resolved;
        } else {
            publish_shared_interval(
                &mut reader,
                extent,
                resolved,
                publisher,
                (memory / 4).min(16 << 20) as usize,
                |count| {
                    if let Some(session) = service.sessions.lock().unwrap().get_mut(id) {
                        session["rows"] = json!(session["rows"].as_u64().unwrap() + count as u64);
                    }
                },
            )
            .await?;
        }
        lease.published(resolved)?;
        if let Some(session) = service.sessions.lock().unwrap().get_mut(id) {
            session["resolved"] = json!(resolved);
            session["event_store"] = json!({"compression_threshold":policy.compression_threshold,
                "enable_zstd_compression":policy.enable_zstd_compression,
                "compressed_encodes":lease.shared.stats.event_store_compressed_encodes.load(Ordering::Relaxed),
                "plain_encodes":lease.shared.stats.event_store_plain_encodes.load(Ordering::Relaxed)});
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn extent(start: u8, end: u8) -> Extent {
        Extent {
            source: 7,
            keyspace: None,
            old_values: true,
            filter_loop: false,
            low_latency: false,
            sorter: Default::default(),
            ranges: vec![Span {
                table_id: 42,
                start: vec![start],
                end: vec![end],
            }],
        }
    }

    #[test]
    fn throughput_and_low_latency_need_independent_producers() {
        let bulk = extent(1, 8);
        let mut fast = bulk.clone();
        fast.low_latency = true;
        assert!(!bulk.covers(&fast));
        assert!(!fast.covers(&bulk));
        assert!(fast.covers(&fast));
    }

    #[test]
    fn published_intervals_remain_pinned_across_detach_and_out_of_order_release() {
        let root = std::path::Path::new("/tmp/unused-sharing-unit");
        let registry = Registry::default();
        let (a, _) = registry
            .acquire(extent(1, 9), root, "a", 10, false)
            .unwrap();
        let shared = a.shared.clone();
        shared.advance(40, true).unwrap();
        let (b, _) = registry.acquire(extent(1, 9), root, "b", 10, true).unwrap();
        let x = a.pin(10).unwrap();
        let y = b.pin(10).unwrap();
        a.published(20).unwrap();
        let z = a.pin(20).unwrap();
        a.published(40).unwrap();
        b.published(40).unwrap();
        drop((a, x, z));
        assert_eq!(shared.advance(40, true).unwrap(), None);
        assert_eq!(registry.snapshot()[0]["pinned_intervals"], 1);
        drop(y);
        assert_eq!(shared.advance(40, true).unwrap(), Some(40));
        assert!(b.pin(10).is_err());
    }

    #[test]
    fn retained_window_and_initialized_only_reuse_bind_to_actual_prefix() {
        let registry = Registry::default();
        let root = std::path::Path::new("/tmp/unused-sharing-unit");
        let (a, created) = registry
            .acquire(extent(1, 9), root, "a", 10, false)
            .unwrap();
        assert!(
            created
                && registry
                    .acquire(extent(2, 8), root, "probe", 10, true)
                    .is_none()
        );
        a.shared.advance(30, true).unwrap();
        let (b, created) = registry.acquire(extent(2, 8), root, "b", 20, true).unwrap();
        assert!(!created && b.shared.id == a.shared.id);
        a.published(25).unwrap();
        assert_eq!(a.shared.advance(30, true).unwrap(), Some(20));
        assert!(registry
            .acquire(extent(1, 9), root, "stale", 19, true)
            .is_none());
        assert!(registry
            .acquire(extent(1, 9), root, "future", 31, true)
            .is_none());
        drop(b);
        assert_eq!(a.shared.advance(30, true).unwrap(), Some(25));
    }

    #[test]
    fn idle_window_retains_prefix_then_expires_and_scope_never_crosses() {
        let registry = Registry::default();
        let root = std::path::Path::new("/tmp/unused-sharing-unit");
        let (lease, _) = registry
            .acquire(extent(1, 9), root, "a", 10, false)
            .unwrap();
        let shared = lease.shared.clone();
        shared.advance(30, true).unwrap();
        let mut other = extent(1, 9);
        other.old_values = false;
        assert!(registry.acquire(other, root, "other", 10, true).is_none());
        assert!(registry
            .acquire(extent(0, 9), root, "outside", 10, true)
            .is_none());
        drop(lease);
        assert!(shared.idle());
        assert_eq!(shared.advance(40, true).unwrap(), None);
        let (again, created) = registry
            .acquire(extent(2, 8), root, "again", 20, true)
            .unwrap();
        assert!(!created && again.shared.id == shared.id);
        drop(again);
        shared.window.lock().unwrap().idle_since = Some(tokio::time::Instant::now() - IDLE_TTL);
        assert!(registry
            .acquire(extent(2, 8), root, "expired", 20, true)
            .is_none());
    }

    #[tokio::test]
    async fn shared_sorter_prefix_serves_a_containing_range_with_independent_cursors() {
        let root = std::env::temp_dir().join(format!("shared-source-{}", uuid::Uuid::new_v4()));
        let registry = Registry::default();
        let mut whole = extent(0, 1);
        whole.ranges[0].start = crate::codec::comparable(b"a");
        whole.ranges[0].end = crate::codec::comparable(b"z");
        let mut narrow = whole.clone();
        narrow.ranges[0].start = crate::codec::comparable(b"b");
        narrow.ranges[0].end = crate::codec::comparable(b"c");
        let (a, _) = registry
            .acquire(whole.clone(), &root, "wide", 1, false)
            .unwrap();
        let mut pipeline = Pipeline::new(
            [7],
            1,
            "producer",
            &a.shared.root,
            crate::sorter::Spec::default(),
            Arc::default(),
        )
        .await
        .unwrap();
        pipeline.store.begin().await.unwrap();
        pipeline
            .push(
                7,
                cdcpb::event::Row {
                    r#type: cdcpb::event::LogType::Initialized as i32,
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        for (key, ts) in [
            (b"a".as_slice(), 10),
            (b"b".as_slice(), 10),
            (b"a".as_slice(), 20),
            (b"b".as_slice(), 20),
        ] {
            pipeline
                .store
                .committed(&cdcpb::event::Row {
                    key: key.to_vec(),
                    value: vec![1],
                    start_ts: ts - 1,
                    commit_ts: ts,
                    op_type: 1,
                    r#type: cdcpb::event::LogType::Committed as i32,
                    ..Default::default()
                })
                .await
                .unwrap();
        }
        pipeline.resolve(&[7], 30);
        pipeline.store.finish().await.unwrap();
        a.shared.install_reader(&pipeline, 1 << 20).await.unwrap();
        assert_eq!(a.shared.advance(30, true).unwrap(), None);
        let (b, created) = registry
            .acquire(narrow.clone(), &root, "narrow", 10, true)
            .unwrap();
        assert!(!created && a.shared.id == b.shared.id);
        let mut wide_reader = a.shared.open_reader(1 << 20, 1).await.unwrap();
        let (sender, mut receiver) = mpsc::channel(8);
        let mut publisher = Publisher::legacy(sender);
        let mut count = 0;
        publish_shared_interval(
            &mut wide_reader,
            &whole,
            30,
            &mut publisher,
            64 << 10,
            |n| count += n,
        )
        .await
        .unwrap();
        assert_eq!(count, 4);
        drop(publisher);
        while receiver.recv().await.is_some() {}
        a.published(30).unwrap();
        let through = a.shared.advance(30, true).unwrap().unwrap();
        assert_eq!(through, 10);
        pipeline.acknowledge(through).await.unwrap();
        let mut narrow_reader = b.shared.open_reader(1 << 20, 10).await.unwrap();
        let (sender, mut receiver) = mpsc::channel(8);
        let mut publisher = Publisher::legacy(sender);
        publish_shared_interval(
            &mut narrow_reader,
            &narrow,
            30,
            &mut publisher,
            64 << 10,
            |_| {},
        )
        .await
        .unwrap();
        drop(publisher);
        let mut keys = Vec::new();
        let mut resolved = Vec::new();
        while let Some(bytes) = receiver.recv().await {
            let frame = Envelope::decode(&bytes.unwrap()[4..]).unwrap();
            match frame.events.unwrap().events.remove(0).event.unwrap() {
                Event::Entries(entries) => {
                    keys.extend(entries.entries.into_iter().map(|r| (r.commit_ts, r.key)))
                }
                Event::ResolvedTs(ts) => resolved.push(ts),
                _ => unreachable!(),
            }
        }
        assert_eq!(keys, vec![(20, b"b".to_vec())]);
        assert_eq!(resolved, vec![30]);
        b.published(30).unwrap();
        pipeline
            .acknowledge(a.shared.advance(30, true).unwrap().unwrap())
            .await
            .unwrap();
        assert_eq!(pipeline.store.first(30).await.unwrap(), None);
        drop(wide_reader);
        drop(narrow_reader);
        drop(pipeline);
        drop(a);
        drop(b);
        std::fs::remove_dir_all(root).unwrap();
    }
}
