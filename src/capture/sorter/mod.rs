//! Disposable disk event store. The sink checkpoint is authoritative.
//! A live managed maintainer may retain a proven complete raw prefix;
//! other subscriptions discard their cache and scan TiKV from the sink TSO.
use self::storage::Index;
use crate::{cdcpb::event::Row as EventRow, ddl::Fatal};
use anyhow::{ensure, Context, Result};
use prost::Message;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, BTreeSet, HashSet},
    fs::{self, File, OpenOptions},
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc,
    },
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};
pub(crate) mod event_store_options;
mod events;
use events::{Event, Scan};
mod inputs;
mod storage;
pub(crate) use inputs::Interval;
pub(crate) use storage::Node;
pub(crate) mod payloads;
pub(crate) mod receive;
mod row_storage;
pub(crate) mod telemetry;

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(default, deny_unknown_fields)]
pub struct Spec {
    pub memory_quota_bytes: u64,
    pub disk_quota_bytes: u64,
}
impl Default for Spec {
    fn default() -> Self {
        Self {
            memory_quota_bytes: 64 << 20,
            disk_quota_bytes: 10 << 30,
        }
    }
}
static LARGE_TXN_THRESHOLD: std::sync::OnceLock<usize> = std::sync::OnceLock::new();

pub(crate) fn set_large_txn_threshold(bytes: usize) -> Result<()> {
    ensure!(
        *LARGE_TXN_THRESHOLD.get_or_init(|| bytes) == bytes,
        "event-service threshold changed after initialization"
    );
    Ok(())
}
impl Spec {
    // The native changefeed API has a memory quota but no event-store disk
    // quota. Preserve finite budgets on existing manifests and explicit limits.
    pub(crate) fn managed() -> Self {
        Self {
            memory_quota_bytes: 1 << 30,
            disk_quota_bytes: 0,
        }
    }

    pub(crate) fn disk_budget(&self) -> u64 {
        match self.disk_quota_bytes {
            0 => u64::MAX,
            bytes => bytes,
        }
    }

    // Redo replay has its own temporary files. Keep its previous bounded
    // fallback when the source event store has no disk limit.
    pub(crate) fn replay_budget(&self) -> u64 {
        match self.disk_quota_bytes {
            0 => Self::default().disk_quota_bytes,
            bytes => bytes,
        }
    }

    pub(crate) fn limited_by(&self, server: &Self) -> Self {
        Self {
            memory_quota_bytes: self.memory_quota_bytes.min(server.memory_quota_bytes),
            disk_quota_bytes: match (self.disk_quota_bytes, server.disk_quota_bytes) {
                (0, bytes) | (bytes, 0) => bytes,
                (a, b) => a.min(b),
            },
        }
    }

    pub fn validate(&self) -> Result<()> {
        ensure!(
            (1 << 20..=1 << 40).contains(&self.memory_quota_bytes),
            "sorter memory_quota_bytes must be 1 MiB..1 TiB"
        );
        ensure!(
            self.disk_quota_bytes == 0 || (1 << 20..=1 << 40).contains(&self.disk_quota_bytes),
            "sorter disk_quota_bytes must be 0 or 1 MiB..1 TiB"
        );
        Ok(())
    }
    pub fn batch_bytes(&self) -> usize {
        (self.memory_quota_bytes / 4).min(1 << 20) as usize
    }
    pub fn queue_bytes(&self) -> u32 {
        (self.memory_quota_bytes / 2).min(u32::MAX as u64) as u32
    }
}
#[derive(Default)]
pub struct Stats {
    pub queued_bytes: AtomicU64,
    pub peak_queued_bytes: AtomicU64,
    pub pending_rows: AtomicU64,
    pub pending_bytes: AtomicU64,
    pub disk_bytes: AtomicU64,
    pub peak_disk_bytes: AtomicU64,
    pub max_batch_bytes: AtomicU64,
    pub max_batch_rows: AtomicU64,
    pub(crate) collector_batches: AtomicU64,
    pub(crate) collector_max_batch_frames: AtomicU64,
    pub(crate) collector_max_batch_bytes: AtomicU64,
    pub(crate) source_subscriptions: AtomicU64,
    pub(crate) source_tables: AtomicU64,
    pub(crate) retries: AtomicU64,
    pub(crate) telemetry: telemetry::Telemetry,
    pub source_resolved_ts: AtomicU64,
    pub last_synced_ts: AtomicU64,
    pub sink_checkpoint_ts: AtomicU64,
    pub(crate) warning: std::sync::Mutex<Value>,
    pub(crate) retry: std::sync::Mutex<crate::retry::State>,
    pub(crate) retry_progress: tokio::sync::Notify,
    pub(crate) blackhole_inventory: std::sync::Mutex<Option<crate::blackhole::Inventory>>,
    pub(crate) event_store_compressed_encodes: AtomicU64,
    pub(crate) event_store_plain_encodes: AtomicU64,
}
impl Stats {
    pub fn snapshot(&self) -> Value {
        json!({
            "source_resolved_ts": self.source_resolved_ts.load(Ordering::Relaxed),
            "last_synced_ts": self.last_synced_ts.load(Ordering::Relaxed),
            "sink_checkpoint_ts": self.sink_checkpoint_ts.load(Ordering::Relaxed),
            "queued_bytes": self.queued_bytes.load(Ordering::Relaxed),
            "peak_queued_bytes": self.peak_queued_bytes.load(Ordering::Relaxed),
            "pending_rows": self.pending_rows.load(Ordering::Relaxed),
            "pending_bytes": self.pending_bytes.load(Ordering::Relaxed),
            "disk_bytes": self.disk_bytes.load(Ordering::Relaxed),
            "peak_disk_bytes": self.peak_disk_bytes.load(Ordering::Relaxed),
            "max_batch_bytes": self.max_batch_bytes.load(Ordering::Relaxed),
            "max_batch_rows": self.max_batch_rows.load(Ordering::Relaxed),
            "collector_batches": self.collector_batches.load(Ordering::Relaxed),
            "collector_max_batch_frames": self.collector_max_batch_frames.load(Ordering::Relaxed),
            "collector_max_batch_bytes": self.collector_max_batch_bytes.load(Ordering::Relaxed),
            "source_subscriptions": self.source_subscriptions.load(Ordering::Relaxed),
            "source_tables": self.source_tables.load(Ordering::Relaxed),
            "retries": self.retries.load(Ordering::Relaxed),
            "telemetry": self.telemetry.snapshot(),
            "warning": self.warning.lock().unwrap().clone(),
        })
    }
    pub(crate) fn retry_warning(&self, error: &anyhow::Error) {
        if !crate::retry::terminal(error)
            && !error.is::<crate::worker::Stopped>()
            && !error.is::<crate::worker::Finished>()
        {
            self.startup_warning(error);
        }
    }
    pub(crate) fn startup_warning(&self, error: &anyhow::Error) {
        self.set_warning(crate::retry::code(error), error);
    }
    fn set_warning(&self, code: &str, error: &anyhow::Error) {
        *self.warning.lock().unwrap() = json!({
            "time":chrono::DateTime::<chrono::Utc>::from(SystemTime::now()).to_rfc3339_opts(chrono::SecondsFormat::Nanos,true),
            "code":code,"message":format!("{error:#}")
        });
    }
    pub fn batch(&self, rows: usize, bytes: usize) {
        self.max_batch_rows
            .fetch_max(rows as u64, Ordering::Relaxed);
        self.max_batch_bytes
            .fetch_max(bytes as u64, Ordering::Relaxed);
    }
}
pub fn failure(error: impl std::fmt::Display) -> anyhow::Error {
    Fatal(format!("event sorter failed (checkpoint retained; repair storage or increase the quota before resuming): {error}")).into()
}
pub fn stamp(ts: u64) -> Vec<u8> {
    ts.to_be_bytes().to_vec()
}
pub fn timestamp(bytes: &[u8]) -> Result<u64> {
    Ok(u64::from_be_bytes(bytes.try_into()?))
}
#[cfg(test)]
type ReadPause = std::sync::Mutex<Option<(Arc<tokio::sync::Notify>, Arc<tokio::sync::Notify>)>>;
struct Standalone {
    path: PathBuf,
    _lock: File,
}

impl Drop for Standalone {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.path);
    }
}

struct Files {
    standalone: Option<Standalone>,
    stats: Arc<Stats>,
    cache: Option<Arc<payloads::Cache>>,
    encryption: Option<Box<crate::encryption::sorter::Session>>,
    pins: std::sync::Mutex<payloads::Pins>,
    event_store_usage: std::sync::OnceLock<crate::ticdc_metrics::StoreUsage>,
    #[cfg(test)]
    read_pause: ReadPause,
}
impl Drop for Files {
    fn drop(&mut self) {
        self.stats.disk_bytes.store(0, Ordering::Relaxed);
        self.stats.pending_rows.store(0, Ordering::Relaxed);
        self.stats.pending_bytes.store(0, Ordering::Relaxed);
    }
}
struct DeliveryPage {
    // Use the full delivery key so repeated updates in one page stay distinct.
    decisions: BTreeMap<Vec<u8>, Option<u8>>,
}

const CLEANUP_BATCH_ROWS: usize = 256;
const DISK_SAMPLE_INTERVAL: Duration = Duration::from_millis(250);

struct DiskSample {
    measured_at: Instant,
    allocated_bytes: u64,
    written: u64,
}

impl DiskSample {
    fn due(&self, written: u64, pinned: u64, quota: u64) -> bool {
        self.measured_at.elapsed() >= DISK_SAMPLE_INTERVAL
            || (written > self.written
                && self
                    .allocated_bytes
                    .saturating_add(pinned)
                    .saturating_add((written - self.written).saturating_mul(2))
                    >= quota)
    }
}

// A local dispatcher reads the maintainer's immutable resolved interval.
// Its filter decisions belong to the assignment, never to a shared producer.
struct DispatchView {
    plans: Arc<storage::Database>,
    span: Option<crate::source::Span>,
    jobs: Vec<u8>,
}

impl DispatchView {
    fn includes(&self, key: &[u8]) -> bool {
        !key.starts_with(&self.jobs) && self.span.as_ref().is_none_or(|s| s.contains(key))
    }
}

/// Bounded scan over an immutable resolved window. A page may contain
/// several commits, or stop in the middle of a large one.
pub(crate) struct ScanWindow {
    next: Option<u64>,
    through: u64,
    after: Vec<u8>,
}

impl ScanWindow {
    pub(crate) fn new(after: Option<u64>, through: u64) -> Self {
        Self {
            next: after.map_or(Some(0), |ts| ts.checked_add(1)),
            through,
            after: Vec::new(),
        }
    }

    pub(crate) async fn next(
        &mut self,
        store: &mut Store,
        span: Option<&crate::source::Span>,
    ) -> Result<Option<Vec<EventRow>>> {
        let Some(mut from) = self.next.filter(|ts| *ts <= self.through) else {
            return Ok(None);
        };
        if let Some(set) = &store.selection {
            let Some(&first) = set.get(set.partition_point(|&ts| ts < from)) else {
                return Ok(None);
            };
            if first > self.through {
                return Ok(None);
            }
            from = first;
        }
        let (rows, exhausted) = store
            .batch_range(from, self.through, &self.after, None, span)
            .await?;
        self.next = None;
        let Some(last) = rows.last() else {
            return Ok(None);
        };
        if !exhausted {
            self.next = Some(last.commit_ts);
            self.after.clone_from(&last.key);
        }
        Ok(Some(rows))
    }
}

// Only initialized regions use the in-memory fast path. The entry key
// contains region, start TSO and record key, just like the disk matcher.
#[derive(Default)]
struct LivePrewrites {
    // Set before every disk prewrite, including initialization and spills.
    // A rollback can only make this hint more conservative.
    may_have_disk_rows: bool,
    rows: BTreeMap<Vec<u8>, EventRow>,
    bytes: usize,
}

impl LivePrewrites {
    fn cost(key: &[u8], row: &EventRow) -> usize {
        // Includes node overhead, the stored key and the row's owned buffers.
        512 + key.len() + row.key.capacity() + row.value.capacity() + row.old_value.capacity()
    }

    fn take(&mut self, key: &[u8]) -> Option<EventRow> {
        let row = self.rows.remove(key)?;
        self.bytes -= Self::cost(key, &row);
        Some(row)
    }

    fn clear_region(&mut self, region: u64) {
        let start = storage::key(Index::Prewrite, &[&region.to_be_bytes()]);
        while let Some((key, _)) = self.rows.range(start.clone()..).next() {
            if !key.starts_with(&start) {
                break;
            }
            self.take(&key.clone());
        }
    }
}

fn keep_prewrite(old: &EventRow, new: &EventRow) -> bool {
    new.generation < old.generation
        || new.value.is_empty() && (!old.value.is_empty() || new.old_value.is_empty())
}

/// Zero leaves a dimension unbounded. Limits apply between whole source TSOs.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct WindowLimits {
    pub rows: u64,
    pub bytes: u64,
    pub interval_ms: u64,
    pub commits: u64,
    pub row_overhead: u64,
}

pub struct Store {
    inputs: inputs::Inputs,
    input_plans: bool,
    // Writer-only hint. Raw producers never write delivery plans. Once a
    // plan is attempted, conservatively check for it through rollback/replay.
    may_have_plans: bool,
    dispatch: Option<Arc<DispatchView>>,
    // Only the sole writer of a fresh dispatcher namespace can prove
    // that later commits have no saved plans. Readers always consult storage.
    plan_writer_through: Option<u64>,
    tx: Option<storage::Transaction>,
    db: Arc<storage::Database>,
    usage: storage::Usage,
    disk_sample: Option<DiskSample>,
    // Only the most recent commit can use the single-group duplicate fast path.
    latest_group: Option<(u64, Option<(u64, u8)>)>,
    frame_max: Option<u64>,
    // Owned by the active transaction between begin and finish. Discard
    // its hints with the transaction on any failed write or rollback.
    recent: events::RecentKeys,
    live_prewrites: LivePrewrites,
    // The committed range strictly below this TSO has already been cleaned.
    cleaned_before: u64,
    pub spec: Spec,
    pub stats: Arc<Stats>,
    _files: Arc<Files>,
    selection: Option<Arc<Vec<u64>>>,
    cursor: Option<(u64, Vec<u8>, Vec<u8>)>,
    read_only: bool,
    // A transaction key starts with the commit TSO across all physical tables.
    // There is no independent per-span retirement frontier.
    transaction_order: bool,
    reuse_delivery_page: bool,
    delivery_page: Option<DeliveryPage>,
    event_store_compression: Option<event_store_options::Spec>,
    #[cfg(test)]
    cleanup_batches_until_failure: Option<usize>,
    #[cfg(test)]
    transactions: usize,
    #[cfg(test)]
    delivery_lookups: usize,
    #[cfg(test)]
    delivery_updates: usize,
    #[cfg(test)]
    range_presence_steps: usize,
}
/// Shared writers and every reader must agree on the physical event key.
pub(crate) const SORTER_TXN: bool = cfg!(feature = "sorter-txn");
const RECORD_PREFIX_LEN: usize = 11;
pub(crate) const ORDERED_COMMITS: usize = 256;

/// A bounded proof of which range boundaries may run speculative DML.
/// For each commit, the earliest conflicting predecessor suffices: any
/// boundary crossed by a later predecessor is crossed by this one too.
#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct RangeKeys {
    tables: BTreeSet<i64>,
    dependencies: Vec<(u64, u64)>,
}

impl RangeKeys {
    pub(crate) fn disjoint_tables(
        self,
        ends: impl IntoIterator<Item = u64>,
    ) -> Option<BTreeSet<i64>> {
        for end in ends {
            if self
                .dependencies
                .iter()
                .any(|&(previous, current)| previous <= end && end < current)
            {
                return None;
            }
        }
        Some(self.tables)
    }
}

pub(crate) fn order_key(row: &EventRow, key: &mut Vec<u8>) {
    events::order(SORTER_TXN, row, key)
}

impl Store {
    pub(crate) fn use_transaction_order(&mut self) -> Result<()> {
        ensure!(
            self.db.node().is_none()
                && !self.read_only
                && self.tx.is_none()
                && self.usage.written == 0
                && Arc::strong_count(&self._files) == 1,
            "transaction ordering requires a fresh sorter"
        );
        self.transaction_order = true;
        Ok(())
    }

    // Only fresh writers bind span boundaries. A reconnected collector can
    // retain old rows and must continue to use its original mapping.
    pub(crate) fn bind_spans<'a>(
        &mut self,
        codec: crate::keyspace::Codec,
        spans: impl Iterator<Item = &'a crate::source::Span>,
    ) -> Result<()> {
        #[cfg(not(feature = "sorter-btree"))]
        if self.db.node().is_some() {
            ensure!(
                self.usage.written == 0 && self.tx.is_none(),
                "span routing requires a fresh writer"
            );
            Arc::get_mut(&mut self.db)
                .context("sorter already shared")?
                .bind_spans(codec, spans)?;
        }
        #[cfg(feature = "sorter-btree")]
        let _ = (codec, spans);
        Ok(())
    }

    pub(crate) fn track_event_store(&self) {
        self._files.event_store_usage.get_or_init(Default::default);
    }

    pub(crate) async fn enable_encryption(
        &mut self,
        manager: &Arc<crate::encryption::sorter::Manager>,
        pd: &crate::source::Pd,
    ) -> Result<()> {
        let files = Arc::get_mut(&mut self._files).context("sorter already shared")?;
        files.encryption = Box::pin(manager.bind(pd)).await?.map(Box::new);
        Ok(())
    }

    async fn encode_row(&mut self, row: &EventRow) -> Result<row_storage::Encoded> {
        let policy = self.event_store_compression.map(|spec| spec.compress(row));
        let encoded = self.encode_row_with_policy(row, policy).await?;
        if let Some(compressed) = policy {
            let counter = if compressed {
                &self.stats.event_store_compressed_encodes
            } else {
                &self.stats.event_store_plain_encodes
            };
            counter.fetch_add(1, Ordering::Relaxed);
            if compressed && self._files.event_store_usage.get().is_some() {
                crate::ticdc_metrics::CAPTURE.store_compressed_rows.inc();
            }
        }
        Ok(encoded)
    }

    async fn encode_row_with_policy(
        &mut self,
        row: &EventRow,
        policy: Option<bool>,
    ) -> Result<row_storage::Encoded> {
        if self.read_only {
            return Err(failure("attempt to write a read-only source cache"));
        }
        self._files.pins.lock().unwrap().clear_when_idle = false;
        let size = row.encoded_len();
        let encode = |row: &EventRow| match policy {
            Some(compress) => row_storage::encode_event_store(row, compress).map_err(failure),
            None => Ok(row_storage::encode(row)),
        };
        if let Some(session) = &self._files.encryption {
            // Never publish plaintext to the process-wide shared payload cache.
            let encoded = encode(row)?;
            return Ok(row_storage::Encoded {
                bytes: session.seal(encoded.bytes).await?,
                logical_size: Some(size as i64),
            });
        }
        let Some(cache) = self
            ._files
            .cache
            .clone()
            .filter(|_| (payloads::MIN_FILE..=row_storage::MAX_RAW).contains(&size))
        else {
            return encode(row);
        };
        // Metadata (including event type and commit TSO) belongs to each row;
        // only identical immutable new/old values are shared between roles.
        let content = EventRow {
            value: row.value.clone(),
            old_value: row.old_value.clone(),
            ..Default::default()
        };
        let encoded = encode(&content)?;
        if !(payloads::MIN_FILE..=row_storage::MAX_RAW + 32).contains(&encoded.bytes.len()) {
            return encode(row);
        }
        let key: payloads::Key = Sha256::digest(&encoded.bytes).into();
        let mut metadata = row.clone();
        metadata.value = Vec::new();
        metadata.old_value = Vec::new();
        let metadata = metadata.encode_to_vec();
        if payloads::HEADER + metadata.len() >= size {
            return encode(row);
        }
        let (present, count, held) = {
            let pins = self._files.pins.lock().unwrap();
            (
                pins.values.contains_key(&key),
                pins.values.len(),
                pins.bytes,
            )
        };
        if !present {
            // Lease bookkeeping is bounded by the configured memory budget.
            // When full, retain the existing inline representation.
            if count >= ((self.spec.memory_quota_bytes / 256).max(1) as usize) {
                return encode(row);
            }
            let live = self.tx.as_ref().map_or(self.usage.live, |tx| tx.usage.live);
            let estimated = (encoded.bytes.len() as u64).div_ceil(4096) * 4096;
            if held.saturating_add(estimated).saturating_add(live) > self.spec.disk_budget() {
                return Err(failure(
                    "database or disk is full (shared source payload quota)",
                ));
            }
            let blob = storage::blocking(|| cache.put(key, &encoded.bytes)).map_err(failure)?;
            let mut pins = self._files.pins.lock().unwrap();
            pins.bytes += blob.bytes;
            pins.disk_bytes += blob.disk_bytes();
            pins.values.insert(key, blob);
            pins.queue.push_back(key);
        }
        let mut bytes = Vec::with_capacity(payloads::HEADER + metadata.len());
        bytes.extend(b"\xffSRC\x02");
        bytes.extend((size as u32).to_le_bytes());
        bytes.extend(key);
        let mut checksum = Sha256::new();
        checksum.update(&bytes);
        checksum.update(&metadata);
        bytes.extend(checksum.finalize());
        bytes.extend(metadata);
        Ok(row_storage::Encoded {
            bytes,
            logical_size: Some(size as i64),
        })
    }
    fn decode_row(&self, raw: &[u8]) -> Result<EventRow> {
        match &self._files.encryption {
            Some(session) => row_storage::decode(&session.open(raw)?),
            None => payloads::decode(raw, &self._files.pins),
        }
    }
    fn get(&mut self, key: &[u8]) -> Result<Option<storage::Slice>> {
        let view = self.db.view(self.tx.as_mut())?;
        self.db.get(&view, key)
    }

    fn entries(
        &mut self,
        bounds: std::ops::Range<Vec<u8>>,
        limit: usize,
    ) -> Result<Vec<(storage::Slice, storage::Slice)>> {
        let view = self.db.view(self.tx.as_mut())?;
        let entries = self.db.range(&view, bounds)?;
        entries.take(limit).collect()
    }

    async fn mutate(
        &mut self,
        f: impl FnOnce(&storage::Database, &mut storage::Transaction, u64) -> Result<()>,
    ) -> Result<()> {
        ensure!(!self.read_only, "attempt to write a read-only source cache");
        let budget = self
            .spec
            .disk_budget()
            .saturating_sub(self._files.pins.lock().unwrap().bytes);
        if let Some(tx) = &mut self.tx {
            let result = f(&self.db, tx, budget);
            if result.is_err() {
                self.tx = None;
            }
            return result;
        }
        let mut tx = self.db.begin(self.usage)?;
        f(&self.db, &mut tx, budget)?;
        self.usage = self.db.commit(tx).await?;
        #[cfg(test)]
        {
            self.transactions += 1;
        }
        Ok(())
    }

    fn region_key(index: Index, region: u64, row: &EventRow) -> Vec<u8> {
        storage::key(
            index,
            &[&region.to_be_bytes(), &row.start_ts.to_be_bytes(), &row.key],
        )
    }

    fn row_key(index: Index, ts: u64, key: &[u8]) -> Vec<u8> {
        storage::key(index, &[&ts.to_be_bytes(), key])
    }

    fn reference(key: &[u8], raw: &[u8]) -> Option<Vec<u8>> {
        let raw = if key.first() == Some(&(Index::Event as u8)) {
            raw.get(8..)?
        } else {
            raw
        };
        raw.get(9..payloads::REFERENCE_KEY_END)
            .filter(|_| payloads::is_reference(raw))
            .map(|hash| storage::key(Index::Reference, &[hash, key]))
    }

    fn put_raw(
        db: &storage::Database,
        tx: &mut storage::Transaction,
        key: Vec<u8>,
        old: Option<&[u8]>,
        raw: Vec<u8>,
        budget: u64,
    ) -> Result<()> {
        if let Some(reference) = old.and_then(|old| Self::reference(&key, old)) {
            db.remove_known(tx, reference, 0)?;
        }
        if let Some(reference) = Self::reference(&key, &raw) {
            db.put(tx, reference, vec![], budget)?;
        }
        db.put_known(tx, &key, old.map(<[u8]>::len), raw, budget)
    }

    fn remove_raw(
        db: &storage::Database,
        tx: &mut storage::Transaction,
        key: Vec<u8>,
        old: Option<&[u8]>,
    ) -> Result<()> {
        if let Some(reference) = old.and_then(|old| Self::reference(&key, old)) {
            db.remove_known(tx, reference, 0)?;
        }
        match old {
            Some(value) => db.remove_known(tx, key, value.len()),
            None => db.remove(tx, key),
        }
    }

    async fn collect_payloads(&mut self) -> Result<()> {
        if self._files.pins.lock().unwrap().values.is_empty() {
            return Ok(());
        }
        let reference_index = storage::key(Index::Reference, &[]);
        if self
            .entries(reference_index.clone()..storage::end(reference_index), 1)?
            .is_empty()
        {
            let mut pins = self._files.pins.lock().unwrap();
            if pins.readers > 0 {
                pins.clear_when_idle = true;
                return Ok(());
            }
            pins.clear_when_idle = false;
            pins.queue.clear();
            pins.bytes = 0;
            pins.disk_bytes = 0;
            let released = std::mem::take(&mut pins.values);
            drop(pins);
            drop(released);
            return Ok(());
        }
        let count = self._files.pins.lock().unwrap().queue.len().min(32);
        for _ in 0..count {
            let key = { self._files.pins.lock().unwrap().queue.pop_front() };
            let Some(key) = key else { break };
            let prefix = storage::key(Index::Reference, &[&key]);
            let exists = !self
                .entries(prefix.clone()..storage::end(prefix), 1)?
                .is_empty();
            let mut pins = self._files.pins.lock().unwrap();
            if exists || pins.readers > 0 {
                pins.queue.push_back(key);
            } else if let Some(blob) = pins.values.remove(&key) {
                pins.bytes -= blob.bytes;
                pins.disk_bytes -= blob.disk_bytes();
            }
        }
        Ok(())
    }

    fn standalone(root: &Path, hash: &str) -> Result<Standalone> {
        fs::create_dir_all(root).map_err(failure)?;
        let mut options = OpenOptions::new();
        options.create(true).truncate(false).read(true).write(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        let lock = options
            .open(root.join(format!("{hash}.lock")))
            .map_err(failure)?;
        lock.try_lock()
            .map_err(|e| failure(format!("another worker owns the sorter for this feed: {e}")))?;
        let parent = root.join(hash);
        fs::create_dir_all(&parent).map_err(failure)?;
        for file in fs::read_dir(&parent).map_err(failure)? {
            let file = file.map_err(failure)?;
            if file.file_name().to_string_lossy().starts_with("session-") {
                fs::remove_dir_all(file.path()).map_err(failure)?;
            }
        }
        let session = parent.join(format!(
            "session-{}-{}",
            std::process::id(),
            SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos()
        ));
        fs::create_dir(&session).map_err(failure)?;
        let owned = Standalone {
            path: session,
            _lock: lock,
        };
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(&owned.path, fs::Permissions::from_mode(0o700)).map_err(failure)?;
        }
        Ok(owned)
    }

    #[cfg(test)]
    pub async fn open(root: &Path, feed: &str, spec: Spec, stats: Arc<Stats>) -> Result<Self> {
        Self::open_shared(root, feed, spec, stats, None).await
    }

    #[cfg(test)]
    pub(crate) async fn open_shared(
        root: &Path,
        feed: &str,
        spec: Spec,
        stats: Arc<Stats>,
        cache: Option<Arc<payloads::Cache>>,
    ) -> Result<Self> {
        Self::open_on(root, feed, spec, stats, cache, None).await
    }

    pub(crate) async fn open_on(
        root: &Path,
        feed: &str,
        spec: Spec,
        stats: Arc<Stats>,
        cache: Option<Arc<payloads::Cache>>,
        node: Option<Arc<Node>>,
    ) -> Result<Self> {
        spec.validate()?;
        let hash = format!("{:x}", Sha256::digest(feed.as_bytes()));
        // Every namespace (source, maintainer and dispatcher) inherits the
        // physical key layout before its first write, including shared readers.
        let transaction_order = node.as_ref().is_some_and(|node| node.transaction_order);
        let (db, standalone) = if let Some(node) = node {
            // The capture already owns the directory lock. Logical writers
            // need neither a file descriptor nor a private session directory.
            (storage::Database::writer(node, root.join(hash))?, None)
        } else {
            let standalone = Self::standalone(root, &hash)?;
            let db = storage::Database::open(&standalone.path, spec.memory_quota_bytes)?;
            (db, Some(standalone))
        };
        let files = Arc::new(Files {
            standalone,
            stats: stats.clone(),
            cache,
            encryption: None,
            pins: Default::default(),
            event_store_usage: Default::default(),
            #[cfg(test)]
            read_pause: Default::default(),
        });
        Ok(Self {
            tx: None,
            db: Arc::new(db),
            inputs: Default::default(),
            input_plans: false,
            may_have_plans: false,
            dispatch: None,
            plan_writer_through: None,
            usage: Default::default(),
            disk_sample: None,
            latest_group: None,
            frame_max: None,
            recent: Default::default(),
            live_prewrites: LivePrewrites::default(),
            cleaned_before: 0,
            spec,
            stats,
            _files: files,
            selection: None,
            cursor: None,
            read_only: false,
            transaction_order,
            reuse_delivery_page: false,
            delivery_page: None,
            event_store_compression: None,
            #[cfg(test)]
            cleanup_batches_until_failure: None,
            #[cfg(test)]
            transactions: 0,
            #[cfg(test)]
            delivery_lookups: 0,
            #[cfg(test)]
            delivery_updates: 0,
            #[cfg(test)]
            range_presence_steps: 0,
        })
    }

    pub(crate) async fn reader(&self, memory: u64) -> Result<Self> {
        Ok(Self {
            tx: None,
            db: self.db.clone(),
            inputs: self.inputs.clone(),
            input_plans: false,
            may_have_plans: false,
            dispatch: self.dispatch.clone(),
            plan_writer_through: None,
            usage: Default::default(),
            disk_sample: None,
            latest_group: None,
            frame_max: None,
            recent: Default::default(),
            live_prewrites: LivePrewrites::default(),
            cleaned_before: 0,
            spec: Spec {
                memory_quota_bytes: memory,
                ..self.spec.clone()
            },
            stats: self.stats.clone(),
            _files: self._files.clone(),
            selection: self.selection.clone(),
            cursor: None,
            read_only: true,
            transaction_order: self.transaction_order,
            reuse_delivery_page: false,
            delivery_page: None,
            event_store_compression: self.event_store_compression,
            #[cfg(test)]
            cleanup_batches_until_failure: None,
            #[cfg(test)]
            transactions: 0,
            #[cfg(test)]
            delivery_lookups: 0,
            #[cfg(test)]
            delivery_updates: 0,
            #[cfg(test)]
            range_presence_steps: 0,
        })
    }

    pub(crate) fn event_store_compression(&mut self, spec: event_store_options::Spec) {
        self.event_store_compression = Some(spec);
    }

    pub(crate) fn select(&mut self, commits: Vec<u64>) {
        assert!(commits.windows(2).all(|w| w[0] < w[1]));
        self.selection = Some(Arc::new(commits));
        self.delivery_page = None;
    }

    pub(crate) async fn memory_budget(&mut self, memory: u64) -> Result<()> {
        self.delivery_page = None;
        self.spec.memory_quota_bytes = memory;
        Ok(())
    }

    pub(crate) async fn live_prewrite(&mut self, region: u64, row: EventRow) -> Result<()> {
        ensure!(!self.read_only, "attempt to write a read-only source cache");
        let key = Self::region_key(Index::Prewrite, region, &row);
        let previous = self.live_prewrites.rows.get(&key);
        if previous.is_some_and(|old| keep_prewrite(old, &row)) {
            return Ok(());
        }
        let bytes = self.live_prewrites.bytes
            - previous.map_or(0, |old| LivePrewrites::cost(&key, old))
            + LivePrewrites::cost(&key, &row);
        let budget = (self.spec.memory_quota_bytes / 16).min(8 << 20) as usize;
        // A prewrite from initialization or an earlier spill must keep
        // matching on disk, even if memory has since become available.
        if bytes <= budget
            && (previous.is_some()
                || !self.live_prewrites.may_have_disk_rows
                || !self.db.contains(self.tx.as_ref(), &key)?)
        {
            self.live_prewrites.rows.insert(key, row);
            self.live_prewrites.bytes = bytes;
            return Ok(());
        }
        self.prewrite(region, &row).await?;
        self.live_prewrites.take(&key);
        Ok(())
    }

    pub async fn prewrite(&mut self, region: u64, row: &EventRow) -> Result<()> {
        self.live_prewrites.may_have_disk_rows = true;
        ensure!(!self.read_only, "attempt to write a read-only source cache");
        let key = Self::region_key(Index::Prewrite, region, row);
        let old = self.get(&key)?;
        if let Some(old) = &old {
            let prewrite = self.decode_row(old).context("corrupt cached prewrite")?;
            if keep_prewrite(&prewrite, row) {
                return Ok(());
            }
        }
        let raw = self.encode_row(row).await?.bytes;
        self.mutate(|db, tx, budget| Self::put_raw(db, tx, key, old.as_deref(), raw, budget))
            .await
    }

    pub(crate) fn dispatch_view(
        &mut self,
        span: Option<crate::source::Span>,
        jobs: Vec<u8>,
        commits: Vec<u64>,
    ) -> Result<()> {
        ensure!(
            self.read_only && self.dispatch.is_none(),
            "invalid dispatcher reader"
        );
        let node = self
            .db
            .node()
            .context("dispatcher reader requires a capture store")?;
        node.local_dispatch();
        self.dispatch = Some(Arc::new(DispatchView {
            plans: Arc::new(storage::Database::attach(node.clone())?),
            span,
            jobs,
        }));
        self.plan_writer_through = Some(0);
        self.select(commits);
        Ok(())
    }

    pub(crate) fn reuse_delivery_pages(&mut self) {
        self.reuse_delivery_page = true;
    }

    fn can_reuse_delivery_page(&self) -> bool {
        self.reuse_delivery_page && self.tx.is_none() && Arc::strong_count(&self._files) == 1
    }

    pub async fn delivery_plan(&mut self, row: &EventRow) -> Result<Option<u8>> {
        if self
            .plan_writer_through
            .is_some_and(|ts| row.commit_ts > ts)
        {
            return Ok(None);
        }
        let key = Self::row_key(Index::Delivery, row.commit_ts, &row.key);
        if let Some(saved) = self
            .delivery_page
            .as_ref()
            .filter(|_| self.can_reuse_delivery_page())
            .and_then(|page| page.decisions.get(&key))
        {
            return Ok(*saved);
        }
        #[cfg(test)]
        {
            self.delivery_lookups += 1;
        }
        if let Some(local) = &self.dispatch {
            let db = &local.plans;
            return Ok(db
                .get(&db.view(None)?, &key)?
                .and_then(|v| v.first().copied()));
        }
        if self.inputs.owner(row.commit_ts, &row.key).is_some() {
            return Ok(self.get(&key)?.and_then(|v| v.first().copied()));
        }
        if let Some(plan) = self.get(&key)? {
            return Ok(plan.first().copied());
        }
        ensure!(
            self.db
                .contains(self.tx.as_ref(), &events::key(self.transaction_order, row))?,
            "source sorter delivery row is absent"
        );
        Ok(None)
    }

    pub async fn set_delivery_plan(&mut self, row: &EventRow, plan: u8) -> Result<()> {
        if self.dispatch.is_some() || self.inputs.owner(row.commit_ts, &row.key).is_some() {
            return self.set_delivery_plans(&[(row, plan)]).await;
        }
        ensure!(!self.read_only, "attempt to write a read-only source cache");
        if self
            .db
            .contains(self.tx.as_ref(), &events::key(self.transaction_order, row))?
        {
            let key = Self::row_key(Index::Delivery, row.commit_ts, &row.key);
            self.may_have_plans = true;
            self.mutate(|db, tx, budget| db.put(tx, key, vec![plan], budget))
                .await?;
            self.cache_delivery_plan(row, plan);
        }
        Ok(())
    }

    pub(crate) async fn set_delivery_plans(&mut self, plans: &[(&EventRow, u8)]) -> Result<()> {
        if plans.is_empty() {
            return Ok(());
        }
        if let Some(local) = &self.dispatch {
            // Only the receiving dispatcher writes plans. SQL lanes read
            // them after preparation and must never mutate the namespace.
            let through = self
                .plan_writer_through
                .context("dispatcher plans are read-only")?;
            let mut high = through;
            let db = &local.plans;
            let mut tx = db.begin(self.usage)?;
            for &(row, plan) in plans {
                let key = Self::row_key(Index::Delivery, row.commit_ts, &row.key);
                high = high.max(row.commit_ts);
                if row.commit_ts > through {
                    let old = db.pending_value(&tx, &key);
                    db.put_known(
                        &mut tx,
                        &key,
                        old.as_ref().map(|v| v.len()),
                        vec![plan],
                        self.spec.disk_budget(),
                    )?;
                } else {
                    db.put(&mut tx, key, vec![plan], self.spec.disk_budget())?;
                }
            }
            self.plan_writer_through = Some(high);
            self.usage = db.commit(tx).await?;
            return Ok(());
        }
        ensure!(!self.read_only, "attempt to write a read-only source cache");
        let inputs = self.inputs.clone();
        let txn = self.transaction_order;
        self.input_plans |= inputs.rows > 0;
        self.may_have_plans = true;
        let mut written = Vec::with_capacity(plans.len());
        self.mutate(|db, tx, budget| {
            for &(row, plan) in plans {
                let present = inputs.owner(row.commit_ts, &row.key).is_some()
                    || db.contains(Some(tx), &events::key(txn, row))?;
                if present {
                    db.put(
                        tx,
                        Self::row_key(Index::Delivery, row.commit_ts, &row.key),
                        vec![plan],
                        budget,
                    )?;
                    written.push((row, plan));
                }
            }
            Ok(())
        })
        .await?;
        for (row, plan) in written {
            self.cache_delivery_plan(row, plan);
        }
        Ok(())
    }

    fn cache_delivery_plan(&mut self, row: &EventRow, plan: u8) {
        #[cfg(test)]
        {
            self.delivery_updates += 1;
        }
        if let Some(saved) = self.delivery_page.as_mut().and_then(|page| {
            let key = Self::row_key(Index::Delivery, row.commit_ts, &row.key);
            page.decisions.get_mut(&key)
        }) {
            *saved = Some(plan);
        }
    }

    async fn write_pending(&mut self, row: &EventRow, replacing: bool) -> Result<()> {
        // Encode small, plain rows directly after the logical length.
        // Keep compression, shared payloads and encryption on the full path.
        let size = row.encoded_len();
        if size < row_storage::MIN_RAW
            && self._files.encryption.is_none()
            && !self
                .event_store_compression
                .is_some_and(|spec| spec.compress(row))
        {
            ensure!(!self.read_only, "attempt to write a read-only source cache");
            if self.event_store_compression.is_some() {
                self.stats
                    .event_store_plain_encodes
                    .fetch_add(1, Ordering::Relaxed);
            }
            let mut value = Vec::with_capacity(8 + size);
            value.extend_from_slice(&(size as u64).to_be_bytes());
            row.encode(&mut value)?;
            return self.write_event(row, replacing, size as u64, value).await;
        }
        let encoded = self.encode_row(row).await?;
        self.write_encoded_pending(row, replacing, encoded).await
    }

    async fn write_encoded_pending(
        &mut self,
        row: &EventRow,
        replacing: bool,
        encoded: row_storage::Encoded,
    ) -> Result<()> {
        let size = encoded
            .logical_size
            .map_or(encoded.bytes.len() as u64, |n| n as u64);
        let mut value = Vec::with_capacity(8 + encoded.bytes.len());
        value.extend_from_slice(&size.to_be_bytes());
        value.extend_from_slice(&encoded.bytes);
        self.write_event(row, replacing, size, value).await
    }

    async fn write_event(
        &mut self,
        row: &EventRow,
        replacing: bool,
        size: u64,
        value: Vec<u8>,
    ) -> Result<()> {
        self.delivery_page = None;
        let ts = row.commit_ts;
        // A replay can insert an older row after the previous cleanup.
        self.cleaned_before = self.cleaned_before.min(ts);
        self.cursor = None;
        let txn = self.transaction_order;
        let table = if txn { 0 } else { events::table(&row.key) };
        if !txn && !self.db.tables.read().unwrap().contains(&table) {
            self.db.tables.write().unwrap().insert(table);
        }
        let key = events::key(txn, row);
        let group = (row.start_ts, events::operation(row));
        let fresh = self.latest_group.is_none_or(|(max, _)| ts > max);
        let single_group = self.latest_group == Some((ts, Some(group)));
        if fresh {
            self.latest_group = Some((ts, Some(group)));
        } else if !single_group && self.latest_group.is_some_and(|(max, _)| max == ts) {
            self.latest_group = Some((ts, None));
        }
        let prefix = (table, ts);
        let unseen = match &mut self.tx {
            Some(tx) => tx.recent.observe(prefix, &row.key, fresh),
            // Standalone writes must also mark keys so that the next frame
            // cannot mistake a committed row for an unseen key.
            None => self.recent.observe(prefix, &row.key, fresh),
        };
        let old = if fresh || unseen {
            None
        } else if single_group {
            let value = match &self.tx {
                Some(tx) if self.frame_max.is_none_or(|max| ts > max) => {
                    self.db.pending_value(tx, &key)
                }
                _ => self.get(&key)?,
            };
            value.map(|v| (key.clone(), v))
        } else {
            // Only a complete prefix miss can initialize the filter. A miss
            // for one record alone says nothing about other keys at this TSO.
            let empty = self.frame_max.is_none_or(|max| ts > max)
                && self.tx.as_ref().is_some_and(|tx| {
                    !self.db.pending_prefix(tx, &key[..if txn { 9 } else { 17 }])
                });
            let lookup = if empty {
                events::Lookup::EmptyPrefix
            } else {
                events::lookup(
                    &self.db,
                    &mut self.db.view(self.tx.as_mut())?,
                    txn,
                    ts,
                    &row.key,
                )?
            };
            if matches!(lookup, events::Lookup::EmptyPrefix) {
                if let Some(tx) = &mut self.tx {
                    tx.recent.observe(prefix, &row.key, true);
                }
            }
            lookup.row()
        };
        if !replacing && old.is_some() {
            return Err(failure(
                "duplicate (commit TSO, record key) in dispatcher stream",
            ));
        }
        let old = old
            .map(|(k, v)| Event::parse(txn, k.into(), v))
            .transpose()?;
        let mut discard = None;
        if let Some(old) = &old {
            if old.key.as_ref() == key && old.value.as_ref() == value {
                return Ok(());
            }
            if self.may_have_plans {
                let plan = Self::row_key(Index::Delivery, ts, &row.key);
                if let Some(saved) = self.get(&plan)? {
                    if self.decode_row(old.payload())? != *row {
                        discard = Some((plan, saved.len()));
                    }
                }
            }
        }
        self.mutate(|db, tx, budget| {
            if let Some((plan, len)) = discard {
                db.remove_known(tx, plan, len)?;
            }
            let mut previous = None;
            if let Some(old) = old {
                tx.usage.bytes -= old.size;
                if old.key.as_ref() == key {
                    previous = Some(old.value);
                } else {
                    // A replay can change the start TSO or operation rank.
                    Self::remove_raw(db, tx, old.key.into_vec(), Some(&old.value))?;
                }
            } else {
                tx.usage.rows += 1;
            }
            Self::put_raw(db, tx, key, previous.as_deref(), value, budget)?;
            tx.usage.bytes += size;
            Ok(())
        })
        .await
    }

    pub async fn committed(&mut self, row: &EventRow) -> Result<()> {
        self.write_pending(row, true).await?;
        if self._files.event_store_usage.get().is_some() {
            crate::ticdc_metrics::pipeline::store_row(row);
        }
        Ok(())
    }

    pub(crate) async fn received(&mut self, row: &EventRow) -> Result<()> {
        self.write_pending(row, false).await
    }

    pub(super) async fn received_batch(&mut self, rows: &[EventRow]) -> Result<()> {
        let owned = self.tx.is_none();
        if owned {
            self.begin().await?;
        }
        for row in rows {
            if let Err(error) = self.received(row).await {
                self.tx = None;
                return Err(error);
            }
        }
        if owned {
            self.finish().await?;
        }
        Ok(())
    }

    // Scan markers match a later COMMIT without a PREWRITE during Region
    // initialization. For 19-byte record keys, retain the Region, start TSO
    // and first 18 bytes in the key. Store the final byte exactly, promoting
    // a singleton to a 256-bit set only when a second suffix arrives.
    fn scan_marker(region: u64, row: &EventRow) -> (Vec<u8>, Option<u8>) {
        let mut key = Self::region_key(Index::Scanned, region, row);
        let suffix =
            if row.key.len() == 19 && crate::codec::Table::record_table_id(&row.key).is_some() {
                Some(std::mem::take(key.last_mut().unwrap()))
            } else {
                None
            };
        (key, suffix)
    }

    fn was_scanned(&mut self, region: u64, row: &EventRow) -> Result<bool> {
        let (key, suffix) = Self::scan_marker(region, row);
        let Some(value) = self.get(&key)? else {
            return Ok(false);
        };
        match (suffix, value.as_ref()) {
            (None, []) => Ok(true),
            (Some(n), [only]) => Ok(n == *only),
            (Some(n), bits) if bits.len() == 32 => Ok(bits[n as usize / 8] & (1 << (n % 8)) != 0),
            _ => Err(failure("invalid scanned record marker")),
        }
    }

    async fn remember_scanned(&mut self, region: u64, row: &EventRow) -> Result<()> {
        ensure!(!self.read_only, "attempt to write a read-only source cache");
        let (key, suffix) = Self::scan_marker(region, row);
        let Some(n) = suffix else {
            return self
                .mutate(|db, tx, budget| db.put(tx, key, vec![], budget))
                .await;
        };
        let mark = |bits: &mut [u8]| bits[n as usize / 8] |= 1 << (n % 8);
        if let Some(tx) = &mut self.tx {
            if let Some(bits) = self.db.pending_value_mut(tx, &key) {
                if bits.len() == 32 {
                    mark(bits);
                    return Ok(());
                }
            }
        }
        let previous = self.get(&key)?;
        let len = previous.as_ref().map(|v| v.len());
        let value = match previous {
            None => vec![n],
            Some(v) if v.len() == 1 => {
                let first = v[0];
                if first == n {
                    return Ok(());
                }
                let mut bits = vec![0; 32];
                bits[first as usize / 8] |= 1 << (first % 8);
                mark(&mut bits);
                bits
            }
            Some(mut bits) if bits.len() == 32 => {
                mark(&mut bits);
                bits.into_vec()
            }
            _ => return Err(failure("invalid scanned record marker")),
        };
        self.mutate(|db, tx, budget| db.put_known(tx, &key, len, value, budget))
            .await
    }

    pub async fn commit(&mut self, region: u64, mut row: EventRow) -> Result<Option<EventRow>> {
        let key = Self::region_key(Index::Prewrite, region, &row);
        if let Some(prewrite) = self.live_prewrites.take(&key) {
            row.value = prewrite.value;
            row.old_value = prewrite.old_value;
            return Ok(Some(row));
        }
        if let Some(raw) = self.get(&key)? {
            let prewrite = self.decode_row(&raw).context("corrupt cached prewrite")?;
            row.value = prewrite.value;
            row.old_value = prewrite.old_value;
            self.mutate(|db, tx, _| Self::remove_raw(db, tx, key, Some(&raw)))
                .await?;
            return Ok(Some(row));
        }
        ensure!(
            self.was_scanned(region, &row)?,
            "commit without prewrite after initialization"
        );
        Ok(None)
    }

    pub async fn rollback(&mut self, region: u64, row: &EventRow) -> Result<()> {
        let key = Self::region_key(Index::Prewrite, region, row);
        if self.live_prewrites.take(&key).is_some() {
            return Ok(());
        }
        let raw = self.get(&key)?;
        self.mutate(|db, tx, _| Self::remove_raw(db, tx, key, raw.as_deref()))
            .await
    }

    pub async fn remember(&mut self, table: &str, region: u64, row: &EventRow) -> Result<()> {
        let index = match table {
            "commits" => Index::Commit,
            "scanned" => return self.remember_scanned(region, row).await,
            "rollbacks" => Index::Rollback,
            _ => return Err(failure("invalid cache table")),
        };
        let key = Self::region_key(index, region, row);
        if matches!(index, Index::Commit) {
            let old = self.get(&key)?;
            let raw = self.encode_row(row).await?.bytes;
            return self
                .mutate(|db, tx, budget| Self::put_raw(db, tx, key, old.as_deref(), raw, budget))
                .await;
        }
        self.mutate(|db, tx, budget| db.put(tx, key, vec![], budget))
            .await
    }

    pub(crate) async fn initialize_admitted<F, Fut>(
        &mut self,
        region: u64,
        checkpoint: u64,
        admit: &mut F,
    ) -> Result<bool>
    where
        F: FnMut() -> Fut,
        Fut: std::future::Future<Output = bool>,
    {
        let prefix = storage::key(Index::Commit, &[&region.to_be_bytes()]);
        let mut commits = prefix.clone()..storage::end(prefix);
        while let Some((key, raw)) = self.entries(commits.clone(), 1)?.pop() {
            commits.start = key.to_vec();
            commits.start.push(0);
            let row = self.decode_row(&raw)?;
            if let Some(ready) = self.commit(region, row).await? {
                if ready.commit_ts > checkpoint {
                    if !admit().await {
                        return Ok(false);
                    }
                    self.committed(&ready).await?;
                }
            }
            self.mutate(|db, tx, _| Self::remove_raw(db, tx, key.to_vec(), Some(&raw)))
                .await?;
        }
        let prefix = storage::key(Index::Rollback, &[&region.to_be_bytes()]);
        let mut rollbacks = prefix.clone()..storage::end(prefix);
        loop {
            let entries = self.entries(rollbacks.clone(), CLEANUP_BATCH_ROWS)?;
            let Some((last, _)) = entries.last() else {
                break;
            };
            rollbacks.start = last.to_vec();
            rollbacks.start.push(0);
            for (key, value) in entries {
                let prewrite = storage::key(Index::Prewrite, &[&key[1..]]);
                let raw = self.get(&prewrite)?;
                self.mutate(|db, tx, _| {
                    Self::remove_raw(db, tx, prewrite, raw.as_deref())?;
                    db.remove_known(tx, key.into_vec(), value.len())
                })
                .await?;
            }
        }
        self.clear_index(
            storage::key(Index::Scanned, &[&region.to_be_bytes()]),
            false,
        )
        .await?;
        Ok(true)
    }

    async fn clear_index(&mut self, prefix: Vec<u8>, raw: bool) -> Result<()> {
        let mut bounds = prefix.clone()..storage::end(prefix);
        loop {
            // Deletions remain in the frame overlay until finish(). Seeking from
            // the prefix again would walk all earlier tombstones on every page.
            let entries = {
                let view = self.db.view(self.tx.as_mut())?;
                let limit = if raw { payloads::REFERENCE_KEY_END } else { 0 };
                let page = self.db.range_with_len(&view, bounds.clone(), limit)?;
                page.take(CLEANUP_BATCH_ROWS).collect::<Result<Vec<_>>>()?
            };
            let Some((last, _, _)) = entries.last() else {
                return Ok(());
            };
            // A longer record key may extend the last key with a zero byte.
            bounds.start = last.to_vec();
            bounds.start.push(0);
            self.mutate(|db, tx, _| {
                for (key, value, len) in entries {
                    if let Some(reference) = Self::reference(&key, &value) {
                        db.remove_known(tx, reference, 0)?;
                    }
                    db.remove_known(tx, key.into_vec(), len)?;
                }
                Ok(())
            })
            .await?;
        }
    }

    pub async fn restart_region(&mut self, region: u64) -> Result<()> {
        self.live_prewrites.clear_region(region);
        for (index, raw) in [
            (Index::Prewrite, true),
            (Index::Commit, true),
            (Index::Rollback, false),
            (Index::Scanned, false),
        ] {
            self.clear_index(storage::key(index, &[&region.to_be_bytes()]), raw)
                .await?;
        }
        Ok(())
    }

    fn timestamp_bounds(index: Index, lower: u64, upper: u64) -> std::ops::Range<Vec<u8>> {
        Self::row_key(index, lower, &[])..storage::end(Self::row_key(index, upper, &[]))
    }

    pub async fn first(&mut self, resolved: u64) -> Result<Option<u64>> {
        if let Some(selection) = &self.selection {
            return Ok(selection.first().copied().filter(|ts| *ts <= resolved));
        }
        self.first_between(0, resolved)
    }

    fn first_between(&mut self, from: u64, upper: u64) -> Result<Option<u64>> {
        if from > upper {
            return Ok(None);
        }
        let view = self.inputs.view(&self.db, self.tx.as_mut())?;
        let mut entries = self.inputs.range(
            &self.db,
            &view,
            Scan::new(self.transaction_order, from, upper),
        )?;
        Ok(entries.next().transpose()?.map(|(e, _)| e.ts))
    }

    pub(crate) async fn next_stamp(&mut self, after: u64, upper: u64) -> Result<Option<u64>> {
        if let Some(selection) = &self.selection {
            return Ok(selection
                .get(selection.partition_point(|ts| *ts <= after))
                .copied()
                .filter(|ts| *ts <= upper));
        }
        match after.checked_add(1) {
            Some(from) => self.first_between(from, upper),
            None => Ok(None),
        }
    }

    fn matching_stamps(
        &mut self,
        after: Option<u64>,
        upper: u64,
        span: Option<&crate::source::Span>,
        prefix: Option<&[u8]>,
        limit: usize,
    ) -> Result<Vec<u64>> {
        let lower = match after {
            None => 0,
            Some(after) if after < upper => after + 1,
            Some(_) => return Ok(Vec::new()),
        };
        let mut scan = Scan::new(self.transaction_order, lower, upper);
        scan.table = span.map(|s| s.table_id as u64).or_else(|| {
            prefix
                .and_then(crate::codec::Table::record_table_id)
                .map(|id| id as u64)
        });
        storage::blocking(|| {
            let view = self.inputs.view(&self.db, self.tx.as_mut())?;
            let mut stamps = Vec::new();
            for entry in self.inputs.range(&self.db, &view, scan)? {
                let (event, _) = entry?;
                #[cfg(test)]
                {
                    self.range_presence_steps += 1;
                }
                let ts = event.ts;
                if stamps.last() == Some(&ts)
                    || prefix.is_none()
                        && self
                            .selection
                            .as_ref()
                            .is_some_and(|s| s.binary_search(&ts).is_err())
                    || span.is_some_and(|s| !s.contains(event.raw()))
                    || prefix.is_some_and(|p| !event.raw().starts_with(p))
                {
                    continue;
                }
                stamps.push(ts);
                if stamps.len() == limit {
                    break;
                }
            }
            Ok(stamps)
        })
    }

    /// Scan the size headers once, without decoding values or seeking per commit.
    /// A first oversized commit always progresses. A later commit that would
    /// overflow the budget is deferred in full, including rows already counted.
    pub(crate) fn window_end(
        &mut self,
        first: u64,
        upper: u64,
        span: Option<&crate::source::Span>,
        limits: WindowLimits,
    ) -> Result<Option<u64>> {
        let mut scan = Scan::new(self.transaction_order, first, upper);
        scan.table = span
            .map(|s| s.table_id as u64)
            .or_else(|| self.dispatch_table());
        storage::blocking(|| {
            let view = self.inputs.view(&self.db, self.tx.as_mut())?;
            let (mut rows, mut bytes, mut commits) = (0u64, 0u64, 0u64);
            let mut start_ms = 0;
            let mut last = None;
            for entry in self.inputs.range(&self.db, &view, scan)? {
                let (event, _) = entry?;
                let ts = event.ts;
                if span.is_some_and(|s| !s.contains(event.raw()))
                    || self
                        .dispatch
                        .as_ref()
                        .is_some_and(|d| !d.includes(event.raw()))
                    || self
                        .selection
                        .as_ref()
                        .is_some_and(|s| s.binary_search(&ts).is_err())
                {
                    continue;
                }
                if last != Some(ts) {
                    if last.is_none() {
                        start_ms = ts >> 18;
                    } else if (limits.commits > 0 && commits >= limits.commits)
                        || (limits.rows > 0 && rows >= limits.rows)
                        || (limits.bytes > 0 && bytes >= limits.bytes)
                        || (limits.interval_ms > 0 && (ts >> 18) - start_ms >= limits.interval_ms)
                    {
                        return Ok(last);
                    }
                    last = Some(ts);
                    commits += 1;
                }
                rows += 1;
                bytes = bytes
                    .saturating_add(event.size)
                    .saturating_add(limits.row_overhead);
                if commits > 1
                    && ((limits.rows > 0 && rows > limits.rows)
                        || (limits.bytes > 0 && bytes > limits.bytes))
                {
                    return Ok(Some(ts - 1));
                }
            }
            Ok(last.map(|_| upper))
        })
    }

    pub(crate) async fn span_has_rows(
        &mut self,
        after: Option<u64>,
        upper: u64,
        span: &crate::source::Span,
    ) -> Result<bool> {
        Ok(!self
            .matching_stamps(after, upper, Some(span), None, 1)?
            .is_empty())
    }

    pub(crate) async fn span_stamps(
        &mut self,
        after: Option<u64>,
        upper: u64,
        span: &crate::source::Span,
    ) -> Result<Vec<u64>> {
        self.matching_stamps(after, upper, Some(span), None, 128)
    }

    pub(crate) async fn first_span_stamp(
        &mut self,
        after: u64,
        upper: u64,
        span: &crate::source::Span,
    ) -> Result<Option<u64>> {
        Ok(self
            .matching_stamps(Some(after), upper, Some(span), None, 1)?
            .into_iter()
            .next())
    }

    pub(crate) async fn prefix_stamps(
        &mut self,
        after: u64,
        upper: u64,
        prefix: &[u8],
    ) -> Result<Vec<u64>> {
        ensure!(!prefix.is_empty(), "empty record prefix");
        self.matching_stamps(Some(after), upper, None, Some(prefix), 128)
    }

    /// Enumerate complete data commits inside an already validated ordered
    /// window. DDL control records never become dispatcher work.
    /// Only complete, bounded tracking of integer record keys can
    /// authorize overlap. The receiver still validates the target schemas.
    pub(crate) fn transaction_window(
        &mut self,
        checkpoint: u64,
        end: u64,
        jobs: &[u8],
        check_overlap: bool,
    ) -> Result<(Vec<u64>, Option<RangeKeys>)> {
        ensure!(
            self.transaction_order && checkpoint < end,
            "invalid transaction window"
        );
        storage::blocking(|| {
            let view = self.inputs.view(&self.db, self.tx.as_mut())?;
            let bounds = Scan::new(self.transaction_order, checkpoint + 1, end);
            let mut stamps = Vec::new();
            let limit = (self.spec.memory_quota_bytes / 2048).min(65536) as usize;
            let mut keys = std::collections::HashMap::<[u8; 19], u64>::new();
            let mut tracked = check_overlap.then(RangeKeys::default);
            for entry in self.inputs.range(&self.db, &view, bounds)? {
                let (event, _) = entry?;
                let ts = event.ts;
                let raw = event.raw();
                if raw.starts_with(jobs) {
                    continue;
                }
                if let Some(index) = &mut tracked {
                    let id = crate::codec::Table::record_table_id(raw)
                        .context("invalid transaction record key")?;
                    index.tables.insert(id);
                    if let Ok(key) = <[u8; 19]>::try_from(raw) {
                        if let Some(previous) = keys.insert(key, ts) {
                            ensure!(previous != ts, "duplicate ordered record key");
                            match index.dependencies.last_mut() {
                                Some((earliest, current)) if *current == ts => {
                                    *earliest = (*earliest).min(previous);
                                }
                                _ => index.dependencies.push((previous, ts)),
                            }
                        }
                        if keys.len() > limit || index.tables.len() > 8 {
                            tracked = None;
                        }
                    } else {
                        tracked = None;
                    }
                }
                if stamps.last() != Some(&ts) {
                    ensure!(
                        stamps.len() < ORDERED_COMMITS,
                        "oversized transaction window"
                    );
                    stamps.push(ts);
                }
            }
            Ok((stamps, tracked))
        })
    }

    /// Fingerprint logical rows independently of compression and payload storage.
    pub(crate) fn ordered_digest(
        &mut self,
        checkpoint: u64,
        end: u64,
        jobs: &[u8],
    ) -> Result<[u8; 32]> {
        Ok(self.ordered_proof(checkpoint, end, jobs)?.0)
    }

    pub(crate) fn check_local_row(&mut self, row: &EventRow) -> Result<()> {
        let db = self.inputs.database(&self.db, row.commit_ts, &row.key);
        ensure!(
            db.contains(self.tx.as_ref(), &events::key(self.transaction_order, row))?,
            "local dispatcher row differs from source"
        );
        Ok(())
    }

    pub(crate) fn ordered_proof(
        &mut self,
        checkpoint: u64,
        end: u64,
        jobs: &[u8],
    ) -> Result<([u8; 32], usize)> {
        ensure!(
            checkpoint < end && !jobs.is_empty(),
            "invalid ordered range"
        );
        storage::blocking(|| {
            let view = self.inputs.view(&self.db, self.tx.as_mut())?;
            let bounds = Scan::new(self.transaction_order, checkpoint + 1, end);
            let mut digest = Sha256::new();
            let mut rows = 0;
            for item in self.inputs.range(&self.db, &view, bounds)? {
                let (event, _) = item?;
                if event.raw().starts_with(jobs) {
                    continue;
                }
                let order = event.order_suffix();
                digest.update(event.ts.to_be_bytes());
                digest.update((order.len() as u64).to_be_bytes());
                digest.update(order);
                rows += 1;
            }
            Ok((digest.finalize().into(), rows))
        })
    }

    /// Bound one ordered RPC without decoding payloads. A DDL timestamp must
    /// pass through catalog processing, even if it also has ordinary rows.
    /// A single oversized transaction still travels whole in paged frames.
    pub(crate) fn ordered_end(
        &mut self,
        first: u64,
        upper: u64,
        jobs: Option<&[u8]>,
    ) -> Result<u64> {
        let budget = (self.spec.batch_bytes() as u64).min(self.spec.disk_budget() / 8);
        storage::blocking(|| {
            let view = self.inputs.view(&self.db, self.tx.as_mut())?;
            let mut end = first;
            let mut previous = first;
            let mut start = None;
            let mut bytes = 0u64;
            let mut commits = 1;
            for entry in self.inputs.range(
                &self.db,
                &view,
                Scan::new(self.transaction_order, first, upper),
            )? {
                let (event, _) = entry?;
                let ts = event.ts;
                if ts != end {
                    if commits == ORDERED_COMMITS || bytes >= budget {
                        break;
                    }
                    commits += 1;
                    previous = end;
                    end = ts;
                    start = None;
                }
                if end != first && jobs.is_some_and(|prefix| event.raw().starts_with(prefix)) {
                    return Ok(previous);
                }
                let row_start = event.start();
                if *start.get_or_insert(row_start) != row_start {
                    if end != first {
                        return Ok(previous);
                    }
                    return Err(Fatal(format!(
                        "ordered delivery found multiple start TSOs at commit TSO {ts}"
                    ))
                    .into());
                }
                if jobs.is_some_and(|prefix| event.raw().starts_with(prefix)) {
                    // Still validate all rows sharing the first timestamp.
                    bytes = budget;
                }
                bytes = bytes.saturating_add(event.size).saturating_add(16);
                if end != first && bytes > budget {
                    return Ok(previous);
                }
            }
            Ok(end)
        })
    }

    fn dispatch_table(&self) -> Option<u64> {
        self.dispatch
            .as_ref()?
            .span
            .as_ref()
            .map(|s| s.table_id as u64)
    }

    /// Scheduling needs the raw key and logical length, never the payload.
    pub(crate) fn visit_sizes(
        &mut self,
        after: u64,
        through: u64,
        mut visit: impl FnMut(&[u8], u64),
    ) -> Result<()> {
        if after >= through {
            return Ok(());
        }
        storage::blocking(|| {
            let scan = Scan::new(self.transaction_order, after + 1, through);
            let view = self.inputs.view(&self.db, self.tx.as_mut())?;
            for item in self.inputs.range(&self.db, &view, scan)? {
                let (event, _) = item?;
                visit(event.raw(), event.size);
            }
            Ok(())
        })
    }

    pub(crate) async fn transaction_size(&mut self, ts: u64) -> Result<(usize, usize)> {
        let mut scan = Scan::new(self.transaction_order, ts, ts);
        scan.table = self.dispatch_table();
        storage::blocking(|| {
            let view = self.inputs.view(&self.db, self.tx.as_mut())?;
            let mut count = 0;
            let mut bytes = 0;
            for entry in self.inputs.range(&self.db, &view, scan)? {
                let (event, _) = entry?;
                if self
                    .dispatch
                    .as_ref()
                    .is_some_and(|view| !view.includes(event.raw()))
                {
                    continue;
                }
                count += 1;
                bytes += usize::try_from(event.size)?;
            }
            Ok((count, bytes))
        })
    }

    pub(crate) async fn first_outside(
        &mut self,
        from: u64,
        upper: u64,
        prefixes: &[Vec<u8>],
    ) -> Result<Option<u64>> {
        ensure!(!prefixes.is_empty(), "empty dispatcher table spans");
        if from > upper {
            return Ok(None);
        }
        // Small dispatcher assignments can avoid allocating a set.
        let lookup = (prefixes.len() > 4)
            .then(|| prefixes.iter().map(Vec::as_slice).collect::<HashSet<_>>());
        storage::blocking(|| {
            let view = self.inputs.view(&self.db, self.tx.as_mut())?;
            for entry in self.inputs.range(
                &self.db,
                &view,
                Scan::new(self.transaction_order, from, upper),
            )? {
                let (event, _) = entry?;
                let key_prefix = &event.raw()[..event.raw().len().min(RECORD_PREFIX_LEN)];
                let belongs = lookup.as_ref().map_or_else(
                    || prefixes.iter().any(|prefix| prefix == key_prefix),
                    |lookup| lookup.contains(key_prefix),
                );
                if !belongs {
                    return Ok(Some(event.ts));
                }
            }
            Ok(None)
        })
    }

    pub async fn batch(
        &mut self,
        ts: u64,
        after: &[u8],
        prefix: Option<&[u8]>,
    ) -> Result<Vec<EventRow>> {
        Ok(self.batch_range(ts, ts, after, prefix, None).await?.0)
    }

    pub(crate) async fn batch_span(
        &mut self,
        ts: u64,
        after: &[u8],
        span: &crate::source::Span,
    ) -> Result<Vec<EventRow>> {
        Ok(self.batch_range(ts, ts, after, None, Some(span)).await?.0)
    }

    pub(crate) fn check_transaction_reader(&self) -> Result<()> {
        ensure!(
            self.transaction_order && self.selection.is_none(),
            "invalid transaction sorter window"
        );
        Ok(())
    }

    #[cfg(test)]
    /// A frame may cross commit boundaries. The receiver still checks each
    /// (commit TSO, start TSO) and commits each source transaction separately.
    pub(crate) async fn transaction_page(
        &mut self,
        ts: u64,
        upper: u64,
        after: &[u8],
    ) -> Result<Vec<EventRow>> {
        self.check_transaction_reader()?;
        ensure!(ts <= upper, "invalid transaction sorter window");
        Ok(self.batch_range(ts, upper, after, None, None).await?.0)
    }

    async fn batch_range(
        &mut self,
        ts: u64,
        upper: u64,
        after: &[u8],
        prefix: Option<&[u8]>,
        span: Option<&crate::source::Span>,
    ) -> Result<(Vec<EventRow>, bool)> {
        let started = Instant::now();
        let result = self.read_batch(ts, upper, after, prefix, span).await;
        if let Ok((_, bytes, _)) = &result {
            if self._files.event_store_usage.get().is_some() {
                let metrics = &*crate::ticdc_metrics::CAPTURE;
                metrics.store_reads.inc();
                metrics
                    .store_read_bytes
                    .with_label_values(&["scanned"])
                    .inc_by(*bytes as u64);
                metrics
                    .store_read_time
                    .with_label_values(&["batch"])
                    .observe(started.elapsed().as_secs_f64());
            }
        }
        self.stats.telemetry.record(
            "sorter_read",
            started.elapsed(),
            result.is_ok(),
            result.as_ref().map_or(0, |(rows, _, _)| rows.len() as u64),
            result.as_ref().map_or(0, |(_, bytes, _)| *bytes as u64),
        );
        result.map(|(rows, _, exhausted)| (rows, exhausted))
    }

    async fn read_batch(
        &mut self,
        ts: u64,
        upper: u64,
        after: &[u8],
        prefix: Option<&[u8]>,
        span: Option<&crate::source::Span>,
    ) -> Result<(Vec<EventRow>, usize, bool)> {
        self.delivery_page = None;
        let reuse = self.can_reuse_delivery_page();
        let files = self._files.clone();
        let _reading = payloads::Reading::new(&files.pins);
        ensure!(
            self.selection
                .as_ref()
                .is_none_or(|set| set.binary_search(&ts).is_ok()),
            "source commit is outside selected SQL flush"
        );
        if let Some(prefix) = prefix {
            ensure!(
                !prefix.is_empty() && prefix.last() != Some(&255),
                "invalid record prefix"
            );
        }
        let mut scan = Scan::new(self.transaction_order, ts, upper);
        // Page at row boundaries. Even an oversized row must make progress.
        let budget = self
            .spec
            .batch_bytes()
            .min(*LARGE_TXN_THRESHOLD.get().unwrap_or(&usize::MAX));
        scan.payload_budget = Some(budget);
        scan.table = span.map(|s| s.table_id as u64).or_else(|| {
            prefix
                .and_then(crate::codec::Table::record_table_id)
                .map(|id| id as u64)
        });
        scan.table = scan.table.or_else(|| self.dispatch_table());
        let cursor;
        if !after.is_empty() {
            scan.after = Some(
                match self
                    .cursor
                    .as_ref()
                    .filter(|(commit, key, _)| *commit == ts && key == after)
                {
                    Some((_, _, key)) => key.as_slice(),
                    None => {
                        let db = self.inputs.database(&self.db, ts, after);
                        cursor = events::lookup(
                            db,
                            &mut self.inputs.view(&self.db, self.tx.as_mut())?,
                            self.transaction_order,
                            ts,
                            after,
                        )?
                        .row()
                        .context("source cache scan cursor is absent")?
                        .0;
                        &cursor
                    }
                },
            );
        }
        let mut page = reuse.then(|| DeliveryPage {
            decisions: BTreeMap::new(),
        });
        let (selected, exhausted) = storage::blocking(|| -> Result<_> {
            let view = self.inputs.view(&self.db, self.tx.as_mut())?;
            let mut entries = Vec::new();
            let mut bytes = 0usize;
            let mut exhausted = true;
            for pair in self.inputs.range(&self.db, &view, scan)? {
                let (event, owner) = pair?;
                let key = event.raw();
                if ts != upper
                    && self
                        .selection
                        .as_ref()
                        .is_some_and(|set| set.binary_search(&event.ts).is_err())
                {
                    continue;
                }
                if self.dispatch.as_ref().is_some_and(|v| !v.includes(key))
                    || prefix.is_some_and(|p| !key.starts_with(p))
                    || span.is_some_and(|s| !s.contains(key))
                {
                    continue;
                }
                let size = usize::try_from(event.size)?;
                if !entries.is_empty() && bytes.saturating_add(size) > budget {
                    exhausted = false;
                    break;
                }
                bytes += size;
                entries.push((event, owner));
                if entries.len() == 256 || bytes >= budget {
                    exhausted = false;
                    break;
                }
            }
            if bytes > budget {
                page = None;
            }
            if let Some(page) = &mut page {
                for (e, _) in &entries {
                    let key = Self::row_key(Index::Delivery, e.ts, e.raw());
                    let decision = self.db.get(&view, &key)?;
                    page.decisions
                        .insert(key, decision.and_then(|v| v.first().copied()));
                }
            }
            Ok((entries, exhausted))
        })?;
        let mut rows = Vec::with_capacity(selected.len());
        let mut bytes = 0;
        for (event, owner) in selected {
            let raw = event.payload();
            let size = event.size as usize;
            let files = owner.as_ref().unwrap_or(&files);
            #[cfg(test)]
            {
                let pause = { files.read_pause.lock().unwrap().take() };
                if let Some((arrived, resume)) = pause {
                    arrived.notify_one();
                    resume.notified().await;
                }
            }
            let plaintext;
            let raw = if let Some(session) = &files.encryption {
                plaintext = session.open(raw)?;
                plaintext.as_slice()
            } else {
                raw
            };
            let actual = payloads::logical_len(raw)?;
            ensure!(
                actual == size,
                "source cache logical size differs from payload"
            );
            bytes += actual;
            let mut row = payloads::decode(raw, &files.pins)?;
            ensure!(event.matches(&row), "sorter event key differs from payload");
            if self.dispatch.is_some() || owner.is_some() {
                row.r#type = crate::cdcpb::event::LogType::Committed as i32;
            }
            rows.push(row);
        }
        if let Some(row) = rows.last() {
            self.stats.batch(rows.len(), bytes);
            self.cursor = Some((
                row.commit_ts,
                row.key.clone(),
                events::key(self.transaction_order, row),
            ));
            self.delivery_page = page;
        }
        Ok((rows, bytes, exhausted))
    }

    // Read a bounded page from one physical table (or the transaction stream).
    // Keep only deletion keys and sizes. The source value may exceed a page.
    async fn retire_events(
        &mut self,
        span: Option<&crate::source::Span>,
        through: u64,
        mut before_remove: impl FnMut(u64),
    ) -> Result<u64> {
        let mut scan = Scan::new(self.transaction_order, self.cleaned_before, through);
        scan.table = span.map(|s| s.table_id as u64);
        let mut retired = 0;
        for mut bounds in scan.bounds(&self.db) {
            loop {
                let (rows, contiguous) = storage::blocking(|| -> Result<_> {
                    let view = self.db.view(self.tx.as_mut())?;
                    let mut rows = Vec::new();
                    let mut contiguous = true;
                    for pair in self.db.range_with_len(
                        &view,
                        bounds.clone(),
                        8 + payloads::REFERENCE_KEY_END,
                    )? {
                        let (key, value, physical_len) = pair?;
                        let event = Event::parse(scan.txn, key, value)?;
                        if span.is_some_and(|s| !s.contains(event.raw())) {
                            // Span membership can alternate across commits. A
                            // range tombstone must never cover a skipped key.
                            if !rows.is_empty() {
                                contiguous = false;
                            }
                            continue;
                        }
                        let plan = self
                            .may_have_plans
                            .then(|| Self::row_key(Index::Delivery, event.ts, event.raw()));
                        let reference = Self::reference(&event.key, &event.value);
                        rows.push((
                            event.ts,
                            event.key.into_vec(),
                            physical_len,
                            event.size,
                            plan,
                            reference,
                        ));
                        if rows.len() == CLEANUP_BATCH_ROWS {
                            break;
                        }
                    }
                    Ok((rows, contiguous))
                })?;
                let Some(last) = rows.last() else { break };
                before_remove(last.0);
                let count = rows.len();
                bounds.start.clone_from(&last.1);
                bounds.start.push(0);
                #[cfg(test)]
                if let Some(remaining) = &mut self.cleanup_batches_until_failure {
                    ensure!(*remaining > 0, "injected later cleanup failure");
                    *remaining -= 1;
                }
                #[cfg(feature = "sorter-btree")]
                let _ = contiguous;
                #[cfg(not(feature = "sorter-btree"))]
                let retirement = (contiguous && self.tx.is_none() && count > 1)
                    .then(|| rows[0].1.clone()..bounds.start.clone());
                self.mutate(|db, tx, _| {
                    for (_, key, len, size, plan, reference) in rows {
                        if let Some(reference) = reference {
                            db.remove_known(tx, reference, 0)?;
                        }
                        if let Some(plan) = plan {
                            db.remove(tx, plan)?;
                        }
                        tx.usage.bytes -= size;
                        tx.usage.rows -= 1;
                        #[cfg(not(feature = "sorter-btree"))]
                        if retirement.is_some() {
                            tx.usage.remove(&key, len as u64);
                            continue;
                        }
                        db.remove_known(tx, key, len)?;
                    }
                    #[cfg(not(feature = "sorter-btree"))]
                    if let Some(range) = retirement {
                        db.retire_range(tx, range);
                    }
                    Ok(())
                })
                .await?;
                retired += count as u64;
                if count < CLEANUP_BATCH_ROWS {
                    break;
                }
            }
        }
        Ok(retired)
    }

    pub async fn acknowledge(&mut self, ts: u64) -> Result<()> {
        let started = Instant::now();
        ensure!(!self.read_only, "attempt to write a read-only source cache");
        self.delivery_page = None;
        let mut retired = self.retire_inputs(None, ts).await?;
        retired += self.retire_events(None, ts, |_| {}).await?;
        if self.tx.is_none() {
            self.cleaned_before = self.cleaned_before.max(ts.saturating_add(1));
            self.stats
                .telemetry
                .record("sorter_retire", started.elapsed(), true, retired, 0);
        }
        self.refresh().await
    }

    pub(crate) async fn acknowledge_span(
        &mut self,
        span: &crate::source::Span,
        through: u64,
        mut before_remove: impl FnMut(u64),
    ) -> Result<()> {
        let started = Instant::now();
        ensure!(!self.read_only, "attempt to write a read-only source cache");
        self.delivery_page = None;
        ensure!(
            !self.transaction_order,
            "cannot retire a partial transaction by span"
        );
        let mut retired_rows = self.retire_inputs(Some(span), through).await?;
        if retired_rows != 0 {
            before_remove(through);
        }
        retired_rows += self
            .retire_events(Some(span), through, before_remove)
            .await?;
        if self.tx.is_none() {
            self.stats
                .telemetry
                .record("sorter_retire", started.elapsed(), true, retired_rows, 0);
        }
        self.refresh().await
    }

    pub(crate) async fn reset_heads(&mut self) -> Result<()> {
        self.clear_index(storage::key(Index::Head, &[]), false)
            .await?;
        self.clear_index(storage::key(Index::HeadTime, &[]), false)
            .await
    }

    pub(crate) async fn replace_heads(
        &mut self,
        hashes: impl IntoIterator<Item = impl AsRef<[u8]>>,
        ts: u64,
    ) -> Result<Vec<u64>> {
        let mut hashes = hashes.into_iter().peekable();
        let mut previous_heads = Vec::new();
        if hashes.peek().is_none() {
            return Ok(previous_heads);
        }
        self.mutate(|db, tx, budget| {
            storage::blocking(|| {
                for hash in hashes {
                    let hash = hash.as_ref();
                    let head = storage::key(Index::Head, &[hash]);
                    let previous = db
                        .get(&db.view(Some(tx))?, &head)?
                        .as_deref()
                        .map(timestamp)
                        .transpose()?;
                    if let Some(previous) = previous {
                        previous_heads.push(previous);
                        if previous == ts {
                            continue;
                        }
                        db.remove(tx, Self::row_key(Index::HeadTime, previous, hash))?;
                    }
                    db.put(tx, head, stamp(ts), budget)?;
                    db.put(tx, Self::row_key(Index::HeadTime, ts, hash), vec![], budget)?;
                }
                Ok(())
            })
        })
        .await?;
        Ok(previous_heads)
    }

    #[cfg(test)]
    pub(crate) async fn replace_head(&mut self, hash: &[u8], ts: u64) -> Result<Option<u64>> {
        Ok(self.replace_heads([hash], ts).await?.into_iter().next())
    }

    pub(crate) async fn remove_heads(&mut self, ts: u64) -> Result<()> {
        let prefix = Self::row_key(Index::HeadTime, ts, &[]);
        loop {
            let entries = self.entries(prefix.clone()..storage::end(prefix.clone()), 256)?;
            if entries.is_empty() {
                return Ok(());
            }
            self.mutate(|db, tx, _| {
                for (key, _) in entries {
                    db.remove(tx, storage::key(Index::Head, &[&key[9..]]))?;
                    db.remove(tx, key.to_vec())?;
                }
                Ok(())
            })
            .await?;
        }
    }

    pub(crate) fn can_resume(&self) -> bool {
        !self.read_only && self.tx.is_none() && self.selection.is_none()
    }

    pub async fn begin(&mut self) -> Result<()> {
        ensure!(
            !self.read_only && self.tx.is_none(),
            "source cache already writing or read-only"
        );
        self.delivery_page = None;
        self.frame_max = self.latest_group.map(|(ts, _)| ts);
        let mut tx = self.db.begin(self.usage)?;
        tx.recent = std::mem::take(&mut self.recent);
        self.tx = Some(tx);
        Ok(())
    }

    pub async fn finish(&mut self) -> Result<()> {
        let mut tx = self.tx.take().context("no active source sorter batch")?;
        let recent = std::mem::take(&mut tx.recent);
        let started = Instant::now();
        let committed = self.db.commit(tx).await;
        let bytes = committed
            .as_ref()
            .map_or(0, |usage| usage.written.saturating_sub(self.usage.written));
        if committed.is_ok() && self._files.event_store_usage.get().is_some() {
            let metrics = &*crate::ticdc_metrics::CAPTURE;
            metrics.store_writes.inc();
            metrics.store_write_bytes.inc_by(bytes);
            metrics
                .store_write_time
                .observe(started.elapsed().as_secs_f64());
            metrics.store_write_size.observe(bytes as f64);
        }
        self.stats.telemetry.record(
            "sorter_write",
            started.elapsed(),
            committed.is_ok(),
            0,
            bytes,
        );
        self.usage = committed?;
        self.recent = recent;
        #[cfg(feature = "failpoints")]
        if self._files.encryption.is_some()
            && self.usage.bytes >= *LARGE_TXN_THRESHOLD.get().unwrap_or(&usize::MAX) as u64
        {
            const PAUSE: &str = "ticdc-rs/eventservice/PauseAfterLargeTxnSpillAppend";
            if crate::failpoints::configured(PAUSE).await {
                // WAL is disabled, so make the committed records observable on disk.
                #[cfg(not(feature = "sorter-btree"))]
                self.db.flush_for_inspection()?;
                crate::failpoints::value(PAUSE).await;
            }
        }
        #[cfg(test)]
        {
            self.transactions += 1;
        }
        self.refresh().await
    }

    pub async fn refresh(&mut self) -> Result<()> {
        self.collect_payloads().await?;
        let (pinned, spilled) = {
            let pins = self._files.pins.lock().unwrap();
            (pins.bytes, pins.disk_bytes)
        };
        // Logical bytes are checked on each write. Scan physical allocation
        // periodically, or sooner as writes consume the last measured headroom.
        let allocated = if self.db.node().is_some() {
            // The capture engine is shared. Account only this writer's live bytes.
            self.usage.live
        } else {
            if self.disk_sample.as_ref().is_none_or(|sample| {
                sample.due(self.usage.written, pinned, self.spec.disk_budget())
            }) {
                let files = self._files.clone();
                let allocated_bytes = tokio::task::spawn_blocking(move || {
                    storage::allocated(&files.standalone.as_ref().unwrap().path)
                })
                .await??;
                self.disk_sample = Some(DiskSample {
                    measured_at: Instant::now(),
                    allocated_bytes,
                    written: self.usage.written,
                });
            }
            self.disk_sample.as_ref().unwrap().allocated_bytes
        };
        let reserved = allocated
            .max(self.usage.live)
            .saturating_add(pinned)
            .saturating_add(self.inputs.bytes);
        let disk = allocated.saturating_add(spilled);
        if reserved > self.spec.disk_budget() {
            return Err(failure("database or disk is full (source sorter quota)"));
        }
        self.stats
            .pending_rows
            .store(self.usage.rows + self.inputs.rows, Ordering::Relaxed);
        self.stats
            .pending_bytes
            .store(self.usage.bytes + self.inputs.bytes, Ordering::Relaxed);
        self.stats.disk_bytes.store(disk, Ordering::Relaxed);
        if let Some(usage) = self._files.event_store_usage.get() {
            usage.update(disk);
        }
        self.stats
            .peak_disk_bytes
            .fetch_max(disk, Ordering::Relaxed);
        Ok(())
    }
}

#[cfg(test)]
impl Store {
    pub(crate) fn prewrite_count(&mut self) -> Result<usize> {
        let start = storage::key(Index::Prewrite, &[]);
        Ok(self.live_prewrites.rows.len()
            + self
                .entries(start.clone()..storage::end(start), usize::MAX)?
                .len())
    }

    pub(crate) fn fail_cleanup_after(&mut self, batches: usize) {
        self.cleanup_batches_until_failure = Some(batches);
    }

    pub(crate) fn pending_count(&self) -> u64 {
        self.usage.rows
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn parallel_head_page_commits_once_and_preserves_conflict_history() {
        let root = directory();
        let mut store = Store::open(&root, "head-page", Spec::default(), Arc::default())
            .await
            .unwrap();
        let before = store.transactions;
        assert!(store
            .replace_heads([b"a", b"b"], 10)
            .await
            .unwrap()
            .is_empty());
        assert_eq!(store.transactions - before, 1);
        assert_eq!(
            store.replace_heads([b"b", b"c"], 20).await.unwrap(),
            vec![10]
        );
        assert_eq!(store.transactions - before, 2);
        store.remove_heads(10).await.unwrap();
        assert_eq!(
            store.replace_heads([b"a", b"b", b"c"], 30).await.unwrap(),
            vec![20, 20]
        );
        drop(store);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[tokio::test]
    async fn native_event_store_order_survives_read_boundaries_and_prefix_scans() {
        let fixture: serde_json::Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/sql-batch-native.json"
        ))
        .unwrap();
        let fixture = &fixture["event_order"];
        let root = directory();
        let mut store = Store::open(&root, "native-order", Spec::default(), Arc::default())
            .await
            .unwrap();
        let bytes = |value: &serde_json::Value| {
            value
                .as_str()
                .unwrap()
                .as_bytes()
                .chunks_exact(2)
                .map(|pair| u8::from_str_radix(std::str::from_utf8(pair).unwrap(), 16).unwrap())
                .collect::<Vec<u8>>()
        };
        let mut keys = Vec::new();
        for value in fixture["rows"].as_array().unwrap() {
            let key = bytes(&value["key"]);
            keys.push(key.clone());
            store
                .committed(&EventRow {
                    key,
                    op_type: value["op"].as_i64().unwrap() as i32,
                    old_value: bytes(&value["old"]),
                    value: bytes(&value["value"]),
                    start_ts: value["start"].as_u64().unwrap(),
                    commit_ts: 200,
                    ..Default::default()
                })
                .await
                .unwrap();
        }
        let expected = fixture["expected"]
            .as_array()
            .unwrap()
            .iter()
            .map(|index| keys[index.as_u64().unwrap() as usize].clone())
            .collect::<Vec<_>>();
        for prefix in [None, Some(&keys[0][..11])] {
            let mut after = Vec::new();
            let mut actual = Vec::new();
            let mut batches = 0;
            loop {
                let rows = store.batch(200, &after, prefix).await.unwrap();
                if rows.is_empty() {
                    break;
                }
                assert!(rows.len() <= 256);
                batches += 1;
                after = rows.last().unwrap().key.clone();
                actual.extend(rows.into_iter().map(|row| row.key));
            }
            assert!(batches >= 2);
            assert_eq!(
                actual,
                expected
                    .iter()
                    .filter(|key| prefix.is_none_or(|p| key.starts_with(p)))
                    .cloned()
                    .collect::<Vec<_>>()
            );
        }
        drop(store);
        std::fs::remove_dir_all(root).unwrap();
    }
    #[tokio::test]
    async fn span_reads_preserve_native_order_selected_pages_and_retired_cursors() {
        let fixture: serde_json::Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/sql-batch-native.json"
        ))
        .unwrap();
        let fixture = &fixture["event_order"];
        let root = directory();
        let mut store = Store::open(&root, "span-order", Spec::default(), Arc::default())
            .await
            .unwrap();
        let bytes = |value: &serde_json::Value| {
            value
                .as_str()
                .unwrap()
                .as_bytes()
                .chunks_exact(2)
                .map(|pair| u8::from_str_radix(std::str::from_utf8(pair).unwrap(), 16).unwrap())
                .collect::<Vec<_>>()
        };
        let mut keys = Vec::new();
        for value in fixture["rows"].as_array().unwrap() {
            let key = bytes(&value["key"]);
            keys.push(key.clone());
            store
                .committed(&EventRow {
                    key,
                    op_type: value["op"].as_i64().unwrap() as i32,
                    old_value: bytes(&value["old"]),
                    value: bytes(&value["value"]),
                    start_ts: value["start"].as_u64().unwrap(),
                    commit_ts: 200,
                    ..Default::default()
                })
                .await
                .unwrap();
        }
        let prefix = &keys[0][..11];
        let mut end = prefix.to_vec();
        *end.last_mut().unwrap() += 1;
        let span = crate::source::Span {
            table_id: crate::codec::Table::record_table_id(prefix).unwrap(),
            start: crate::codec::comparable(prefix),
            end: crate::codec::comparable(&end),
        };
        let expected = fixture["expected"]
            .as_array()
            .unwrap()
            .iter()
            .map(|index| keys[index.as_u64().unwrap() as usize].clone())
            .filter(|key| span.contains(key))
            .collect::<Vec<_>>();
        let mut reader = store.reader(1 << 20).await.unwrap();
        assert_eq!(
            reader.span_stamps(None, 200, &span).await.unwrap(),
            vec![200]
        );
        let mut actual = Vec::new();
        let mut after = Vec::new();
        let mut batches = 0;
        loop {
            let rows = reader.batch_span(200, &after, &span).await.unwrap();
            if rows.is_empty() {
                break;
            }
            assert!(rows.len() <= 256);
            batches += 1;
            after = rows.last().unwrap().key.clone();
            actual.extend(rows.into_iter().map(|row| row.key));
            if batches == 1 {
                let mut next = after.clone();
                next.push(0);
                let retired = crate::source::Span {
                    table_id: crate::codec::Table::record_table_id(prefix).unwrap(),
                    start: crate::codec::comparable(&after),
                    end: crate::codec::comparable(&next),
                };
                store.acknowledge_span(&retired, 200, |_| {}).await.unwrap();
            }
        }
        assert!(batches >= 2);
        assert_eq!(actual, expected);
        assert_eq!(
            reader
                .entries(vec![0]..vec![255], usize::MAX)
                .unwrap()
                .into_iter()
                .filter(|(key, _)| key.starts_with(
                    &events::key(
                        false,
                        &EventRow {
                            key: prefix.to_vec(),
                            commit_ts: 200,
                            ..Default::default()
                        }
                    )[..17]
                ))
                .count(),
            expected.len() - 1
        );
        drop(reader);
        drop(store);
        let mut store = Store::open(&root, "selected-pages", Spec::default(), Arc::default())
            .await
            .unwrap();
        for ts in 1..=450 {
            store
                .committed(&EventRow {
                    key: b"x".to_vec(),
                    commit_ts: ts,
                    ..Default::default()
                })
                .await
                .unwrap();
        }
        store.select(vec![400]);
        let span = crate::source::Span {
            table_id: 1,
            start: crate::codec::comparable(b"x"),
            end: crate::codec::comparable(b"y"),
        };
        assert_eq!(
            store.span_stamps(None, 450, &span).await.unwrap(),
            vec![400]
        );
        assert!(store
            .span_stamps(Some(400), 450, &span)
            .await
            .unwrap()
            .is_empty());
        assert_eq!(store.batch_span(400, &[], &span).await.unwrap().len(), 1);
        let empty = crate::source::Span {
            table_id: 1,
            start: crate::codec::comparable(b"z"),
            end: crate::codec::comparable(b"zz"),
        };
        assert!(store
            .span_stamps(None, 450, &empty)
            .await
            .unwrap()
            .is_empty());
        drop(store);
        std::fs::remove_dir_all(root).unwrap();
    }

    fn directory() -> PathBuf {
        std::env::temp_dir().join(format!(
            "ticdc-rs-store-{}-{}",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ))
    }
    fn scanned_record(start_ts: u64, handle: u64) -> EventRow {
        let mut key = b"t".to_vec();
        key.extend_from_slice(&(1_u64 << 63 | 7).to_be_bytes());
        key.extend_from_slice(b"_r");
        key.extend_from_slice(&handle.to_be_bytes());
        EventRow {
            key,
            start_ts,
            ..row(100, handle, 1)
        }
    }

    #[tokio::test]
    async fn scanned_suffixes_preserve_exact_membership_and_release_region_quota() -> Result<()> {
        let root = directory();
        let mut store = Store::open(&root, "markers", Spec::default(), Arc::default()).await?;
        let first = scanned_record(42, 255);
        store.remember("scanned", 1, &first).await?;
        let singleton = store.usage.live;
        store.remember("scanned", 1, &first).await?;
        assert_eq!(store.usage.live, singleton);
        assert!(store.was_scanned(1, &first)?);
        assert!(!store.was_scanned(1, &scanned_record(42, 0))?);
        let mut reader = store.reader(4096).await?;
        assert!(reader.remember("scanned", 1, &first).await.is_err());
        drop(reader);

        for offsets in [0..128, 128..256] {
            store.begin().await?;
            for i in offsets.filter(|n| n % 3 != 1) {
                store.remember("scanned", 1, &scanned_record(42, i)).await?;
            }
            assert!(store.was_scanned(1, &first)?);
            store.finish().await?;
            assert_eq!(store.usage.live, singleton + 31);
        }
        for i in 0..256 {
            let entry = scanned_record(42, i);
            assert_eq!(store.was_scanned(1, &entry)?, i % 3 != 1);
        }
        assert!(store.commit(1, first.clone()).await?.is_none());
        assert!(store.commit(1, scanned_record(42, 1)).await.is_err());
        assert!(!store.was_scanned(1, &scanned_record(43, 255))?);
        assert!(!store.was_scanned(1, &scanned_record(42, 256))?);
        assert!(!store.was_scanned(2, &first)?);
        let mut different_table = first.clone();
        different_table.key[8] += 1;
        assert!(!store.was_scanned(1, &different_table)?);

        store.remember("scanned", 2, &first).await?;
        store.restart_region(1).await?;
        assert!(!store.was_scanned(1, &first)?);
        assert!(store.was_scanned(2, &first)?);
        assert_eq!(store.usage.live, singleton);
        store.restart_region(2).await?;
        assert_eq!(store.usage.live, 0);
        drop(store);
        fs::remove_dir_all(root)?;
        Ok(())
    }

    #[tokio::test]
    async fn scan_marker_rollback_and_reinitialization_do_not_hide_missing_prewrites() -> Result<()>
    {
        let root = directory();
        let mut store = Store::open(&root, "scan-retry", Spec::default(), Arc::default()).await?;
        let entry = scanned_record(42, 0);
        let other = scanned_record(42, 2);
        store.remember("scanned", 7, &entry).await?;
        store.begin().await?;
        store.remember("scanned", 7, &other).await?;
        assert!(store.was_scanned(7, &other)?);
        store.tx = None;
        assert!(!store.was_scanned(7, &other)?);
        assert!(store.was_scanned(7, &entry)?);

        store.begin().await?;
        store.remember("commits", 7, &other).await?;
        store.remember("scanned", 7, &other).await?;
        store.remember("scanned", 7, &scanned_record(42, 3)).await?;
        assert!(
            store
                .initialize_admitted(7, 0, &mut || std::future::ready(true))
                .await?
        );
        store.finish().await?;
        assert_eq!(store.pending_count(), 0);
        assert_eq!(store.usage.live, 0);
        assert!(store.commit(7, entry).await.is_err());
        drop(store);
        fs::remove_dir_all(root)?;
        Ok(())
    }

    #[tokio::test]
    async fn region_cleanup_resumes_after_exact_key_across_persisted_and_pending_pages(
    ) -> Result<()> {
        let root = directory();
        let mut store =
            Store::open(&root, "region-cleanup", Spec::default(), Arc::default()).await?;
        let neighbor = row(10, 1, 16);
        store.remember("scanned", 8, &neighbor).await?;
        let baseline = store.usage.live;
        store.begin().await?;
        for i in 0..CLEANUP_BATCH_ROWS * 2 {
            if i == CLEANUP_BATCH_ROWS + 1 {
                store.finish().await?;
                store.begin().await?;
            }
            let mut entry = row(10, i as u64, 16);
            store.remember("scanned", 7, &entry).await?;
            store.prewrite(7, &entry).await?;
            store.remember("rollbacks", 7, &entry).await?;
            if i == CLEANUP_BATCH_ROWS - 1 {
                entry.key.push(0);
                store.remember("scanned", 7, &entry).await?;
                store.prewrite(7, &entry).await?;
                store.remember("rollbacks", 7, &entry).await?;
            }
        }
        assert!(
            store
                .initialize_admitted(7, 0, &mut || std::future::ready(true))
                .await?
        );
        store.finish().await?;
        assert_eq!(store.usage.live, baseline);
        assert!(store
            .get(&Store::region_key(Index::Scanned, 8, &neighbor))?
            .is_some());

        store.begin().await?;
        for i in 0..=CLEANUP_BATCH_ROWS {
            let entry = row(10, i as u64, 512);
            store.prewrite(7, &entry).await?;
            store.remember("commits", 7, &entry).await?;
        }
        store.restart_region(7).await?;
        store.finish().await?;
        assert_eq!(store.usage.live, baseline);
        drop(store);
        fs::remove_dir_all(root)?;
        Ok(())
    }

    #[tokio::test]
    async fn range_acknowledgement_does_not_remove_another_readers_scan_cursor() {
        let root = directory();
        let mut store = Store::open(&root, "shared-cursor", Spec::default(), Arc::default())
            .await
            .unwrap();
        for key in 1_u64..=4 {
            store.committed(&row(20, key, 100)).await.unwrap();
        }
        let mut reader = store.reader(64).await.unwrap();
        let mut after = Vec::new();
        for key in 1_u64..=4 {
            let rows = reader.batch(20, &after, None).await.unwrap();
            assert_eq!(rows.len(), 1);
            assert_eq!(rows[0].key, key.to_be_bytes());
            after = rows[0].key.clone();
            // A different sender has committed this range while our reader
            // still scans the same source transaction for its own range.
            store
                .acknowledge_span(
                    &crate::source::Span {
                        table_id: 1,
                        start: crate::codec::comparable(&key.to_be_bytes()),
                        end: crate::codec::comparable(&(key + 1).to_be_bytes()),
                    },
                    20,
                    |_| {},
                )
                .await
                .unwrap();
        }
        assert!(reader.batch(20, &after, None).await.unwrap().is_empty());
        drop(reader);
        drop(store);
        fs::remove_dir_all(root).unwrap();
    }

    fn row(ts: u64, n: u64, size: usize) -> EventRow {
        EventRow {
            key: n.to_be_bytes().to_vec(),
            commit_ts: ts,
            value: vec![b'x'; size],
            op_type: 1,
            ..Default::default()
        }
    }
    #[tokio::test]
    async fn retirement_stamp_uses_actual_span_rows_and_full_unsigned_timestamps() {
        let root = directory();
        let mut store = Store::open(&root, "retirement-stamp", Spec::default(), Arc::default())
            .await
            .unwrap();
        let span = crate::source::Span {
            table_id: 1,
            start: crate::codec::comparable(&2u64.to_be_bytes()),
            end: crate::codec::comparable(&4u64.to_be_bytes()),
        };
        store
            .acknowledge_span(&span, u64::MAX, |_| panic!("empty span retired"))
            .await
            .unwrap();
        for (ts, key) in [(20, 1), (21, 2), (i64::MAX as u64 + 7, 3), (u64::MAX, 4)] {
            store.committed(&row(ts, key, 1)).await.unwrap();
        }
        store
            .acknowledge_span(&span, 20, |_| panic!("outside span retired"))
            .await
            .unwrap();
        let mut retired = Vec::new();
        store
            .acknowledge_span(&span, 21, |ts| retired.push(ts))
            .await
            .unwrap();
        assert_eq!(retired, vec![21]);
        store
            .acknowledge_span(&span, u64::MAX, |ts| retired.push(ts))
            .await
            .unwrap();
        assert_eq!(retired, vec![21, i64::MAX as u64 + 7]);
        store
            .acknowledge_span(&span, u64::MAX, |_| panic!("already retired"))
            .await
            .unwrap();
        assert_eq!(store.batch(u64::MAX, &[], None).await.unwrap().len(), 1);
        drop(store);
        std::fs::remove_dir_all(root).unwrap();
    }
    #[tokio::test]
    async fn span_retirement_reports_each_batch_even_when_a_later_delete_fails() {
        let root = directory();
        let mut store = Store::open(&root, "span-retirement", Spec::default(), Arc::default())
            .await
            .unwrap();
        let span = crate::source::Span {
            table_id: 1,
            start: crate::codec::comparable(&0u64.to_be_bytes()),
            end: crate::codec::comparable(&300u64.to_be_bytes()),
        };
        store.begin().await.unwrap();
        for key in 0..260 {
            store.committed(&row(key + 10, key, 1)).await.unwrap();
        }
        store.committed(&row(270, 1, 1)).await.unwrap();
        store.finish().await.unwrap();

        store.fail_cleanup_after(1);
        let mut reported = Vec::new();
        assert!(store
            .acknowledge_span(&span, 269, |ts| reported.push(ts))
            .await
            .is_err());
        assert_eq!(reported, vec![265, 269]);
        assert_eq!(store.first(270).await.unwrap(), Some(266));
        store.cleanup_batches_until_failure = None;
        store.acknowledge_span(&span, 269, |_| {}).await.unwrap();
        assert_eq!(store.first(270).await.unwrap(), Some(270));

        drop(store);
        fs::remove_dir_all(root).unwrap();
    }

    #[tokio::test]
    async fn span_retirement_preserves_interleaved_keys_across_cleanup_batches() -> Result<()> {
        let root = directory();
        let mut store = Store::open(&root, "interleaved", Spec::default(), Arc::default()).await?;
        let span = crate::source::Span {
            table_id: 1,
            start: crate::codec::comparable(&2_u64.to_be_bytes()),
            end: crate::codec::comparable(&4_u64.to_be_bytes()),
        };
        let through = CLEANUP_BATCH_ROWS as u64 + 4;
        store.begin().await?;
        for ts in 1..=through {
            store.committed(&row(ts, 2, 7)).await?;
            if ts == through - 2 {
                store.committed(&row(ts, 4, 9)).await?;
            }
        }
        store.finish().await?;
        store.acknowledge_span(&span, through, |_| {}).await?;
        let keep = row(through - 2, 4, 9);
        assert_eq!(
            store.batch(through - 2, &[], None).await?,
            vec![keep.clone()]
        );
        assert_eq!(store.stats.pending_rows.load(Ordering::Relaxed), 1);
        assert_eq!(
            store.stats.pending_bytes.load(Ordering::Relaxed),
            keep.encoded_len() as u64
        );
        store.acknowledge(through).await?;
        assert_eq!(store.stats.pending_rows.load(Ordering::Relaxed), 0);
        drop(store);
        fs::remove_dir_all(root)?;
        Ok(())
    }

    #[tokio::test]
    async fn acknowledged_range_retires_only_its_exact_committed_prefix() {
        let root = directory();
        let mut store = Store::open(&root, "ranges", Spec::default(), Arc::default())
            .await
            .unwrap();
        let span = crate::source::Span {
            table_id: 1,
            start: crate::codec::comparable(&2_u64.to_be_bytes()),
            end: crate::codec::comparable(&4_u64.to_be_bytes()),
        };
        for ts in [20, 30] {
            for key in 1..=4 {
                store.committed(&row(ts, key, 100)).await.unwrap();
            }
        }
        store
            .prewrite(
                7,
                &EventRow {
                    start_ts: 10,
                    ..row(0, 2, 100)
                },
            )
            .await
            .unwrap();
        let mut reader = store.reader(4096).await.unwrap();
        assert!(reader.acknowledge_span(&span, 20, |_| {}).await.is_err());
        store.acknowledge_span(&span, 20, |_| {}).await.unwrap();
        assert_eq!(
            reader
                .batch(20, &[], None)
                .await
                .unwrap()
                .iter()
                .map(|r| r.key.clone())
                .collect::<Vec<_>>(),
            vec![1_u64.to_be_bytes().to_vec(), 4_u64.to_be_bytes().to_vec()]
        );
        assert_eq!(reader.batch(30, &[], None).await.unwrap().len(), 4);
        assert_eq!(store.stats.pending_rows.load(Ordering::Relaxed), 6);
        assert_eq!(store.prewrite_count().unwrap(), 1);
        // PD may return an encoded prefix rather than a complete encoded
        // record key. Range retirement compares those bytes directly.
        let prefix = crate::source::Span {
            start: span.start[..span.start.len() - 1].to_vec(),
            ..span
        };
        store.acknowledge_span(&prefix, 30, |_| {}).await.unwrap();
        assert_eq!(reader.batch(30, &[], None).await.unwrap().len(), 2);
        drop(reader);
        drop(store);
        fs::remove_dir_all(root).unwrap();
    }

    #[tokio::test]
    async fn parallel_readers_share_cached_plans_without_mutating_or_releasing_the_session() {
        let root = directory();
        let spec = Spec::default();
        let mut store = Store::open(&root, "parallel", spec.clone(), Arc::default())
            .await
            .unwrap();
        let first = row(100, 1, 10);
        store.committed(&first).await.unwrap();
        store.set_delivery_plan(&first, 3).await.unwrap();
        let session = store._files.standalone.as_ref().unwrap().path.clone();
        let mut reader = store.reader(4096).await.unwrap();
        assert_eq!(reader.delivery_plan(&first).await.unwrap(), Some(3));
        let second = row(200, 2, 10);
        store.committed(&second).await.unwrap();
        assert_eq!(
            reader.batch(200, &[], None).await.unwrap()[0].key,
            second.key
        );
        assert!(reader.set_delivery_plan(&first, 0).await.is_err());
        assert!(reader.acknowledge(100).await.is_err());
        assert_eq!(store.delivery_plan(&first).await.unwrap(), Some(3));
        let third = row(300, 3, 10);
        store.committed(&third).await.unwrap();
        reader.select(vec![100, 300]);
        assert_eq!(reader.first(u64::MAX).await.unwrap(), Some(100));
        assert_eq!(reader.next_stamp(100, u64::MAX).await.unwrap(), Some(300));
        assert!(reader.batch(200, &[], None).await.is_err());
        assert_eq!(
            reader.batch(300, &[], None).await.unwrap()[0].key,
            third.key
        );
        reader.select(Vec::new());
        assert_eq!(reader.next_stamp(0, u64::MAX).await.unwrap(), None);
        reader.select(vec![100]);
        drop(store);
        assert!(session.exists());
        assert_eq!(reader.batch(100, &[], None).await.unwrap().len(), 1);
        assert!(Store::open(&root, "parallel", spec.clone(), Arc::default())
            .await
            .is_err());
        drop(reader);
        assert!(!session.exists());
        let mut fresh = Store::open(&root, "parallel", spec, Arc::default())
            .await
            .unwrap();
        assert!(fresh.batch(100, &[], None).await.unwrap().is_empty());
        drop(fresh);
        fs::remove_dir_all(root).unwrap();
    }
    #[tokio::test]
    async fn disk_sorting_batches_unsigned_timestamps_and_deduplicates_without_acknowledging() {
        let root = directory();
        let stats = Arc::new(Stats::default());
        let spec = Spec {
            memory_quota_bytes: 1 << 20,
            disk_quota_bytes: 16 << 20,
        };
        let mut store = Store::open(&root, "feed", spec.clone(), stats.clone())
            .await
            .unwrap();
        let ts = (1u64 << 63) + 11;
        store.begin().await.unwrap();
        for n in (0..700).rev() {
            store.committed(&row(ts, n, 4096)).await.unwrap();
        }
        store.committed(&row(ts, 5, 4096)).await.unwrap();
        store.committed(&row(u64::MAX, 1, 1)).await.unwrap();
        store.finish().await.unwrap();
        assert_eq!(stats.pending_rows.load(Ordering::Relaxed), 701);
        assert_eq!(store.first(ts - 1).await.unwrap(), None);
        assert_eq!(store.first(u64::MAX).await.unwrap(), Some(ts));
        let mut after = Vec::new();
        let mut all = Vec::new();
        loop {
            let batch = store.batch(ts, &after, None).await.unwrap();
            if batch.is_empty() {
                break;
            }
            assert!(batch.iter().map(Message::encoded_len).sum::<usize>() <= spec.batch_bytes());
            after = batch.last().unwrap().key.clone();
            all.extend(batch.into_iter().map(|r| timestamp(&r.key).unwrap()));
        }
        assert_eq!(all, (0..700).collect::<Vec<_>>());
        assert_eq!(stats.pending_rows.load(Ordering::Relaxed), 701);
        store.acknowledge(ts).await.unwrap();
        assert_eq!(store.first(u64::MAX).await.unwrap(), Some(u64::MAX));
        assert_eq!(stats.pending_rows.load(Ordering::Relaxed), 1);
        drop(store);
        fs::remove_dir_all(root).unwrap();
    }
    #[tokio::test]
    async fn cleanup_rescans_older_replays_and_discarded_transactions() {
        let root = directory();
        let mut store = Store::open(&root, "feed", Spec::default(), Arc::default())
            .await
            .unwrap();
        store.committed(&row(10, 1, 100)).await.unwrap();
        store.committed(&row(20, 2, 100)).await.unwrap();
        store.acknowledge(10).await.unwrap();
        assert_eq!(store.first(20).await.unwrap(), Some(20));

        store.committed(&row(7, 3, 100)).await.unwrap();
        store.begin().await.unwrap();
        store.acknowledge(20).await.unwrap();
        store.tx = None;
        assert_eq!(store.first(20).await.unwrap(), Some(7));

        store.acknowledge(10).await.unwrap();
        assert_eq!(store.first(20).await.unwrap(), Some(20));
        store.acknowledge(20).await.unwrap();
        assert_eq!(store.first(20).await.unwrap(), None);
        assert_eq!(store.usage.live, 0);
        drop(store);
        fs::remove_dir_all(root).unwrap();
    }

    #[cfg(not(feature = "sorter-btree"))]
    #[tokio::test]
    async fn range_retirement_preserves_the_uncommitted_page_at_the_same_tso() {
        let root = directory();
        let mut store = Store::open(&root, "feed", Spec::default(), Arc::default())
            .await
            .unwrap();
        store.begin().await.unwrap();
        for n in 0..260 {
            store.committed(&row(10, n, 32)).await.unwrap();
        }
        store.committed(&row(11, 0, 32)).await.unwrap();
        store.finish().await.unwrap();

        store.fail_cleanup_after(1);
        assert!(store.acknowledge(10).await.is_err());
        let keys: Vec<_> = store
            .batch(10, &[], None)
            .await
            .unwrap()
            .iter()
            .map(|row| timestamp(&row.key).unwrap())
            .collect();
        assert_eq!(keys, [256, 257, 258, 259]);
        assert_eq!(store.pending_count(), 5);
        store.cleanup_batches_until_failure = None;
        store.acknowledge(10).await.unwrap();
        assert_eq!(store.first(11).await.unwrap(), Some(11));
        assert_eq!(store.pending_count(), 1);
        drop(store);
        fs::remove_dir_all(root).unwrap();
    }
    #[tokio::test]
    async fn quota_failure_keeps_other_feeds_isolated_and_discarded_cache_is_never_a_checkpoint() {
        let root = directory();
        let spec = Spec {
            memory_quota_bytes: 1 << 20,
            disk_quota_bytes: 1 << 20,
        };
        let mut store = Store::open(&root, "feed", spec.clone(), Arc::default())
            .await
            .unwrap();
        assert!(Store::open(&root, "feed", spec.clone(), Arc::default())
            .await
            .is_err());
        let other = Store::open(&root, "other", spec.clone(), Arc::default())
            .await
            .unwrap();
        let mut failure = None;
        // Keep each record below the compression threshold so these bounded
        // writes still exhaust the sorter admission quota.
        for n in 0..100 {
            if let Err(e) = store.committed(&row(100, n, 32 << 10)).await {
                failure = Some(e);
                break;
            }
        }
        let failure = failure.expect("disk quota must reject further writes");
        assert!(failure.is::<Fatal>());
        assert!(format!("{failure}").contains("database or disk is full"));
        drop(store);
        let mut fresh = Store::open(&root, "feed", spec, Arc::default())
            .await
            .unwrap();
        assert_eq!(fresh.first(u64::MAX).await.unwrap(), None);
        fresh.committed(&row(101, 1, 100)).await.unwrap();
        assert_eq!(fresh.first(u64::MAX).await.unwrap(), Some(101));
        drop(fresh);
        drop(other);
        fs::remove_dir_all(root).unwrap();
    }

    #[tokio::test]
    async fn disk_sampling_skips_empty_batches_and_checks_near_quota() {
        let root = directory();
        let spec = Spec {
            memory_quota_bytes: 1 << 20,
            disk_quota_bytes: 4 << 20,
        };
        let mut store = Store::open(&root, "sample", spec.clone(), Arc::default())
            .await
            .unwrap();
        store.begin().await.unwrap();
        store.finish().await.unwrap();
        let sample = Instant::now() + Duration::from_secs(5);
        store.disk_sample.as_mut().unwrap().measured_at = sample;
        store.begin().await.unwrap();
        store.finish().await.unwrap();
        assert_eq!(store.disk_sample.as_ref().unwrap().measured_at, sample);

        // Make the next write consume the remaining measured headroom.
        store.disk_sample.as_mut().unwrap().allocated_bytes = spec.disk_quota_bytes - 128;
        store.begin().await.unwrap();
        store.committed(&row(100, 1, 256)).await.unwrap();
        store.finish().await.unwrap();
        assert_ne!(store.disk_sample.as_ref().unwrap().measured_at, sample);

        // A periodic check sees filesystem growth even with no new logical rows.
        let large = store
            ._files
            .standalone
            .as_ref()
            .unwrap()
            .path
            .join("external-allocation");
        fs::write(large, vec![1; spec.disk_quota_bytes as usize]).unwrap();
        store.disk_sample.as_mut().unwrap().measured_at -= DISK_SAMPLE_INTERVAL;
        assert!(store.refresh().await.unwrap_err().is::<Fatal>());
        drop(store);
        fs::remove_dir_all(root).unwrap();
    }
}

#[cfg(test)]
mod row_storage_test {
    use super::*;

    fn row(id: u64, bytes: usize, alphabet: bool) -> EventRow {
        let mut state = id + 17;
        let letters = b"abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ";
        let value = (0..bytes)
            .map(|_| {
                state = state.wrapping_mul(6364136223846793005).wrapping_add(1);
                let byte = (state >> 32) as u8;
                if alphabet {
                    letters[usize::from(byte) % 52]
                } else {
                    byte
                }
            })
            .collect();
        EventRow {
            key: id.to_be_bytes().to_vec(),
            value,
            start_ts: 10,
            commit_ts: 20,
            op_type: 1,
            ..Default::default()
        }
    }
    fn frame(row: &EventRow) -> Vec<u8> {
        let raw = row.encode_to_vec();
        let mut compressor = zstd::bulk::Compressor::new(1).unwrap();
        compressor.include_checksum(true).unwrap();
        let compressed = compressor.compress(&raw).unwrap();
        let mut bytes = row_storage::PREFIX.to_vec();
        bytes.push(1);
        bytes.extend((raw.len() as u32).to_le_bytes());
        bytes.extend(compressed);
        bytes
    }
    async fn store() -> (PathBuf, Store) {
        let root = std::env::temp_dir().join(format!("source-row-budget-{}", uuid::Uuid::new_v4()));
        let store = Store::open(&root, "feed", Spec::default(), Arc::default())
            .await
            .unwrap();
        (root, store)
    }
    async fn insert(store: &mut Store, row: &EventRow, raw: Vec<u8>, size: Option<i64>) {
        store
            .write_encoded_pending(
                row,
                false,
                row_storage::Encoded {
                    bytes: raw,
                    logical_size: size,
                },
            )
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn large_prewrite_and_initialization_records_are_lossless_and_compact() {
        let expected = row(1, 15_000_000, true);
        let (root, mut store) = store().await;
        store.prewrite(7, &expected).await.unwrap();
        let key = Store::region_key(Index::Prewrite, 7, &expected);
        let bytes = store.get(&key).unwrap().unwrap().len();
        assert!(
            bytes * 5 <= expected.encoded_len() * 4,
            "uncompressed source prewrite: {bytes}"
        );
        let mut commit = expected.clone();
        commit.value.clear();
        assert_eq!(
            store.commit(7, commit.clone()).await.unwrap().unwrap(),
            expected
        );
        store.prewrite(7, &expected).await.unwrap();
        store.remember("commits", 7, &commit).await.unwrap();
        assert!(store
            .initialize_admitted(7, 0, &mut || async { true })
            .await
            .unwrap());
        assert_eq!(store.batch(20, &[], None).await.unwrap(), vec![expected]);
        drop(store);
        fs::remove_dir_all(root).unwrap();
    }

    #[tokio::test]
    async fn compact_pending_storage_keeps_logical_totals_transaction_sizes_and_acknowledgement() {
        let rows: Vec<_> = (1..=3).map(|id| row(id, 512 << 10, true)).collect();
        let logical: usize = rows.iter().map(EventRow::encoded_len).sum();
        let (root, mut store) = store().await;
        for row in &rows {
            store.committed(row).await.unwrap();
        }
        store.refresh().await.unwrap();
        assert_eq!(store.transaction_size(20).await.unwrap(), (3, logical));
        assert_eq!(
            store.stats.pending_bytes.load(Ordering::Relaxed),
            logical as u64
        );
        let prefix = storage::key(Index::Event, &[]);
        let stored: usize = store
            .entries(prefix.clone()..storage::end(prefix), usize::MAX)
            .unwrap()
            .into_iter()
            .map(|(_, raw)| raw.len())
            .sum();
        assert!(
            stored * 5 <= logical * 4,
            "uncompressed pending source records: {stored}"
        );
        store.acknowledge(20).await.unwrap();
        assert_eq!(store.stats.pending_rows.load(Ordering::Relaxed), 0);
        assert_eq!(store.stats.pending_bytes.load(Ordering::Relaxed), 0);
        drop(store);
        fs::remove_dir_all(root).unwrap();
    }

    #[tokio::test]
    async fn compressed_batches_use_original_sizes_and_reject_corrupt_size_metadata() {
        let rows: Vec<_> = (1..=8).map(|id| row(id, 400 << 10, true)).collect();
        let (root, mut store) = store().await;
        for row in &rows {
            insert(&mut store, row, frame(row), Some(row.encoded_len() as i64)).await;
        }
        let mut actual = Vec::new();
        let mut after = Vec::new();
        loop {
            let batch = store.batch(20, &after, None).await.unwrap();
            if batch.is_empty() {
                break;
            }
            assert_eq!(batch.len(), 2);
            assert!(
                batch.iter().map(EventRow::encoded_len).sum::<usize>() <= store.spec.batch_bytes()
            );
            after = batch.last().unwrap().key.clone();
            actual.extend(batch);
        }
        assert_eq!(actual, rows);
        assert_eq!(store.stats.max_batch_rows.load(Ordering::Relaxed), 2);
        assert_eq!(
            store.stats.max_batch_bytes.load(Ordering::Relaxed),
            (rows[0].encoded_len() * 2) as u64
        );
        let first = &rows[0];
        let key = events::key(false, first);
        let mut corrupt = store.get(&key).unwrap().unwrap().into_vec();
        corrupt[..8].copy_from_slice(&1u64.to_be_bytes());
        store
            .mutate(|db, tx, quota| db.put(tx, key, corrupt, quota))
            .await
            .unwrap();
        assert!(store.batch(20, &[], None).await.is_err());
        drop(store);
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn legacy_small_and_incompressible_protobuf_records_remain_compatible() {
        for row in [row(1, 16, true), row(2, row_storage::MIN_RAW * 2, false)] {
            let raw = row.encode_to_vec();
            let encoded = row_storage::encode(&row);
            assert_eq!(encoded.bytes, raw);
            assert_eq!(encoded.logical_size, None);
            assert_eq!(row_storage::logical_len(&raw).unwrap(), raw.len());
            assert_eq!(row_storage::decode(&raw).unwrap(), row);
        }
        let legacy = row(3, 1 << 20, true);
        assert_eq!(
            row_storage::decode(&legacy.encode_to_vec()).unwrap(),
            legacy
        );
    }

    #[tokio::test]
    async fn configured_event_store_writes_use_native_threshold_and_decode_all_versions() {
        let original = row(1, 32, false);
        let (root, mut store) = store().await;
        let mut policy = event_store_options::Spec {
            compression_threshold: (40
                + original.key.len()
                + original.value.len()
                + original.old_value.len()) as i64,
            enable_zstd_compression: true,
            ..Default::default()
        };
        store.event_store_compression(policy);
        let plain = store.encode_row(&original).await.unwrap();
        assert_eq!(plain.bytes, original.encode_to_vec());
        policy.compression_threshold -= 1;
        store.event_store_compression(policy);
        let compressed = store.encode_row(&original).await.unwrap();
        assert_eq!(&compressed.bytes[..5], b"\xffSRC\x03");
        assert_eq!(compressed.logical_size, Some(original.encoded_len() as i64));
        assert_eq!(row_storage::decode(&compressed.bytes).unwrap(), original);
        store.committed(&original).await.unwrap();
        assert_eq!(
            store.batch(20, &[], None).await.unwrap(),
            vec![original.clone()]
        );
        policy.enable_zstd_compression = false;
        store.event_store_compression(policy);
        let large = row(2, row_storage::MIN_RAW * 2, true);
        assert_eq!(
            store.encode_row(&large).await.unwrap().bytes,
            large.encode_to_vec()
        );
        let legacy = row_storage::encode(&large);
        assert_eq!(&legacy.bytes[..5], b"\xffSRC\x01");
        assert_eq!(row_storage::decode(&legacy.bytes).unwrap(), large);
        drop(store);
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn compressed_cache_frames_check_version_length_checksum_and_single_frame_bounds() {
        let row = row(1, row_storage::MIN_RAW, true);
        let good = frame(&row);
        assert_eq!(row_storage::decode(&good).unwrap(), row);
        assert_eq!(row_storage::logical_len(&good).unwrap(), row.encoded_len());
        let mut cases = vec![good[..good.len() - 1].to_vec()];
        let mut bad = good.clone();
        bad[4] = 2;
        cases.push(bad);
        let mut bad = good.clone();
        bad[5..9].copy_from_slice(&((row_storage::MAX_RAW + 1) as u32).to_le_bytes());
        cases.push(bad);
        let mut bad = good.clone();
        bad[5..9].copy_from_slice(&((row.encoded_len() - 1) as u32).to_le_bytes());
        cases.push(bad);
        let mut bad = good.clone();
        let at = bad.len() / 2;
        bad[at] ^= 0x40;
        cases.push(bad);
        let mut bad = good.clone();
        bad.push(0);
        cases.push(bad);
        let mut bad = good.clone();
        bad.extend(&good[9..]);
        cases.push(bad);
        for (index, bad) in cases.iter().enumerate() {
            assert!(row_storage::decode(bad).is_err(), "bad frame {index}");
        }
    }

    #[tokio::test]
    async fn logical_duplicates_keep_delivery_plans_across_encodings_and_real_changes_reset_them() {
        let original = row(1, row_storage::MIN_RAW * 2, true);
        let (root, mut store) = store().await;
        insert(&mut store, &original, original.encode_to_vec(), None).await;
        store.set_delivery_plan(&original, 2).await.unwrap();
        store.committed(&original).await.unwrap();
        assert_eq!(store.delivery_plan(&original).await.unwrap(), Some(2));
        store.committed(&original).await.unwrap();
        assert_eq!(store.delivery_plan(&original).await.unwrap(), Some(2));
        let mut changed = original.clone();
        changed.value.extend(b"different");
        store.committed(&changed).await.unwrap();
        assert_eq!(store.delivery_plan(&changed).await.unwrap(), None);
        assert!(store.received(&changed).await.is_err());
        store.refresh().await.unwrap();
        assert_eq!(
            store.stats.pending_bytes.load(Ordering::Relaxed),
            changed.encoded_len() as u64
        );
        assert_eq!(store.batch(20, &[], None).await.unwrap(), vec![changed]);
        drop(store);
        fs::remove_dir_all(root).unwrap();
    }

    #[tokio::test]
    #[ignore = "requires a frozen native source protobuf row; storage evidence only"]
    async fn native_source_record_storage_profile() {
        let raw = fs::read(std::env::var("TICDC_NATIVE_SOURCE_ROW").unwrap()).unwrap();
        let row = EventRow::decode(raw.as_slice()).unwrap();
        assert!(row.value.len() >= 15_000_000);
        let encoded = row_storage::encode(&row);
        assert_eq!(row_storage::decode(&encoded.bytes).unwrap(), row);
        let (root, mut store) = store().await;
        store.prewrite(7, &row).await.unwrap();
        store.refresh().await.unwrap();
        println!(
            "SOURCE_RECORD_PROFILE {}",
            json!({"raw_protobuf_bytes":raw.len(),"encoded_bytes":encoded.bytes.len(),"physical_cache_bytes":store.stats.disk_bytes.load(Ordering::Relaxed),"wire_values_unchanged":true})
        );
        drop(store);
        fs::remove_dir_all(root).unwrap();
    }
}

#[cfg(test)]
mod payload_budget_test {
    use super::*;

    pub(super) fn row(id: u64) -> EventRow {
        let mut state = id + 73;
        let alphabet = b"abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ";
        EventRow {
            key: id.to_be_bytes().to_vec(),
            start_ts: 10,
            commit_ts: 20,
            r#type: 2,
            op_type: 1,
            value: (0..2 << 20)
                .map(|_| {
                    state = state.wrapping_mul(6364136223846793005).wrapping_add(1);
                    alphabet[((state >> 32) as usize) % 52]
                })
                .collect(),
            ..Default::default()
        }
    }
    pub(super) fn root() -> PathBuf {
        std::env::temp_dir().join(format!("shared-source-payloads-{}", uuid::Uuid::new_v4()))
    }
    pub(super) fn allocated(root: &Path) -> u64 {
        if !root.exists() {
            return 0;
        }
        let mut size = 0;
        for entry in fs::read_dir(root).unwrap() {
            let p = entry.unwrap().path();
            let m = fs::symlink_metadata(&p).unwrap();
            assert!(!m.file_type().is_symlink());
            if m.is_dir() {
                size += allocated(&p)
            } else {
                #[cfg(unix)]
                {
                    use std::os::unix::fs::MetadataExt;
                    size += m.blocks() * 512;
                }
                #[cfg(not(unix))]
                {
                    size += m.len();
                }
            }
        }
        size
    }
    pub(super) async fn open(
        root: &Path,
        name: &str,
        cache: Arc<payloads::Cache>,
        spec: Spec,
    ) -> Store {
        Store::open_shared(&root.join(name), "feed", spec, Arc::default(), Some(cache))
            .await
            .unwrap()
    }
    #[tokio::test]
    async fn handoff_shares_large_values_without_retiring_any_part_of_the_producer_tso() {
        let root = root();
        let cache = payloads::Cache::open(&root.join("payloads")).unwrap();
        let mut producer = open(&root, "producer", cache.clone(), Spec::default()).await;
        let mut receiver = open(&root, "receiver", cache.clone(), Spec::default()).await;
        let rows: Vec<_> = (0..12).map(row).collect();
        for value in &rows {
            producer.committed(value).await.unwrap();
        }
        let one_copy = allocated(&root);
        for value in &rows {
            let mut delivered = value.clone();
            delivered.r#type = 3;
            receiver.received(&delivered).await.unwrap();
        }
        producer.refresh().await.unwrap();
        receiver.refresh().await.unwrap();
        assert_eq!(producer.stats.pending_rows.load(Ordering::Relaxed), 12);
        assert_eq!(receiver.stats.pending_rows.load(Ordering::Relaxed), 12);
        assert_eq!(producer.first(20).await.unwrap(), Some(20));
        assert_eq!(
            producer.transaction_size(20).await.unwrap().1,
            rows.iter().map(Message::encoded_len).sum::<usize>()
        );
        let both = allocated(&root);
        println!(
            "SHARED_PAYLOAD_HANDOFF {}",
            json!({"producer_rows":12,"receiver_rows":12,"one_copy_bytes":one_copy,"both_caches_bytes":both,"partial_tso_not_retired":true})
        );
        assert!(
            both <= one_copy + (1 << 20),
            "duplicated live source payloads: one={one_copy}, both={both}"
        );
        drop(receiver);
        drop(producer);
        drop(cache);
        fs::remove_dir_all(root).unwrap();
    }
    #[tokio::test]
    async fn retiring_one_owner_keeps_other_rows_readable_and_last_ack_releases_payload_files() {
        let root = root();
        let cache = payloads::Cache::open(&root.join("payloads")).unwrap();
        let mut producer = open(&root, "producer", cache.clone(), Spec::default()).await;
        let mut receiver = open(&root, "receiver", cache.clone(), Spec::default()).await;
        let value = row(9);
        let mut delivered = value.clone();
        delivered.r#type = 3;
        producer.committed(&value).await.unwrap();
        receiver.received(&delivered).await.unwrap();
        producer.acknowledge(20).await.unwrap();
        drop(producer);
        assert_eq!(
            receiver.batch(20, &[], None).await.unwrap(),
            vec![delivered]
        );
        receiver.acknowledge(20).await.unwrap();
        receiver.refresh().await.unwrap();
        assert_eq!(receiver.stats.pending_rows.load(Ordering::Relaxed), 0);
        let bytes = allocated(&root);
        println!(
            "SHARED_PAYLOAD_LAST_ACK {}",
            json!({"allocated_bytes":bytes})
        );
        assert!(
            bytes < 1 << 20,
            "retired source payload remains allocated: {bytes}"
        );
        drop(receiver);
        drop(cache);
        fs::remove_dir_all(root).unwrap();
    }
    #[tokio::test]
    async fn per_owner_disk_quota_failure_does_not_remove_another_owners_shared_value() {
        let root = root();
        let cache = payloads::Cache::open(&root.join("payloads")).unwrap();
        let value = row(31);
        let mut good = open(
            &root,
            "good",
            cache.clone(),
            Spec {
                memory_quota_bytes: 1 << 20,
                disk_quota_bytes: 8 << 20,
            },
        )
        .await;
        good.committed(&value).await.unwrap();
        let mut bad = open(
            &root,
            "bad",
            cache.clone(),
            Spec {
                memory_quota_bytes: 1 << 20,
                disk_quota_bytes: 1 << 20,
            },
        )
        .await;
        let error = bad
            .committed(&value)
            .await
            .expect_err("owner quota must include payload bytes");
        assert!(error.is::<Fatal>());
        drop(bad);
        assert_eq!(good.batch(20, &[], None).await.unwrap(), vec![value]);
        drop(good);
        drop(cache);
        fs::remove_dir_all(root).unwrap();
    }
    #[tokio::test]
    async fn live_stream_releases_retired_payloads_while_later_commits_remain_pending() {
        let root = root();
        let cache = payloads::Cache::open(&root.join("payloads")).unwrap();
        let mut store = open(
            &root,
            "stream",
            cache.clone(),
            Spec {
                memory_quota_bytes: 1 << 20,
                disk_quota_bytes: 8 << 20,
            },
        )
        .await;
        for id in 0..24 {
            if id >= 4 {
                store.acknowledge(20 + id - 4).await.unwrap();
            }
            let mut value = row(id);
            value.commit_ts = 20 + id;
            store.committed(&value).await.unwrap();
            store.refresh().await.unwrap();
            assert!(
                allocated(&root) <= 8 << 20,
                "retired payload leases accumulated in a live stream"
            );
        }
        assert_eq!(store.stats.pending_rows.load(Ordering::Relaxed), 4);
        drop(store);
        drop(cache);
        fs::remove_dir_all(root).unwrap();
    }
}

#[cfg(test)]
mod payload_integrity_test {
    use super::*;
    fn value() -> EventRow {
        EventRow {
            key: b"key".to_vec(),
            start_ts: 10,
            commit_ts: 20,
            r#type: 3,
            op_type: 1,
            value: (0..2 << 20)
                .map(|n| ((n * 73 + n / 103) % 251) as u8)
                .collect(),
            ..Default::default()
        }
    }
    fn root() -> PathBuf {
        std::env::temp_dir().join(format!("payload-integrity-{}", uuid::Uuid::new_v4()))
    }
    fn random_value() -> EventRow {
        let mut r = value();
        let mut state = 93_u64;
        for byte in &mut r.value {
            state = state.wrapping_mul(6364136223846793005).wrapping_add(1);
            *byte = (state >> 32) as u8;
        }
        r
    }
    fn file(root: &Path) -> PathBuf {
        for e in fs::read_dir(root).unwrap() {
            let p = e.unwrap().path();
            if p.is_dir() {
                if let Some(found) = find(&p) {
                    return found;
                }
            }
        }
        panic!("missing spilled source payload")
    }
    fn find(root: &Path) -> Option<PathBuf> {
        for e in fs::read_dir(root).unwrap() {
            let p = e.unwrap().path();
            if p.is_dir() {
                if let Some(f) = find(&p) {
                    return Some(f);
                }
            } else if p.extension().is_some_and(|e| e == "value") {
                return Some(p);
            }
        }
        None
    }
    async fn open(root: &Path, cache: Arc<payloads::Cache>) -> Store {
        Store::open_shared(
            &root.join("rows"),
            "feed",
            Spec::default(),
            Arc::default(),
            Some(cache),
        )
        .await
        .unwrap()
    }
    #[tokio::test]
    async fn corrupt_and_oversized_shared_files_fail_before_advancing_the_read_cursor() {
        let root = root();
        let cache = payloads::Cache::open(&root.join("values")).unwrap();
        let mut store = open(&root, cache.clone()).await;
        let row = random_value();
        store.committed(&row).await.unwrap();
        let path = file(&root);
        let original = fs::read(&path).unwrap();
        fs::write(&path, b"corrupt").unwrap();
        assert!(store.batch(20, &[], None).await.is_err());
        assert!(store.cursor.is_none());
        let f = OpenOptions::new().write(true).open(&path).unwrap();
        f.set_len(row_storage::MAX_RAW as u64 + 33).unwrap();
        drop(f);
        assert!(store.batch(20, &[], None).await.is_err());
        assert!(store.cursor.is_none());
        fs::write(&path, original).unwrap();
        assert_eq!(store.batch(20, &[], None).await.unwrap(), vec![row]);
        drop(store);
        drop(cache);
        fs::remove_dir_all(root).unwrap();
    }
    #[tokio::test]
    async fn shared_reference_length_and_metadata_remain_bound_to_original_logical_row() {
        let root = root();
        let cache = payloads::Cache::open(&root.join("values")).unwrap();
        let mut store = open(&root, cache.clone()).await;
        let row = random_value();
        store.committed(&row).await.unwrap();
        let mut raw = store
            .get(&events::key(false, &row))
            .unwrap()
            .unwrap()
            .to_vec();
        assert!(payloads::is_reference(&raw[8..]));
        let original = raw.clone();
        raw[13..17].copy_from_slice(&((row.encoded_len() - 1) as u32).to_le_bytes());
        store
            .mutate(|db, tx, quota| db.put(tx, events::key(false, &row), raw, quota))
            .await
            .unwrap();
        assert!(store.batch(20, &[], None).await.is_err());
        store
            .mutate(|db, tx, quota| db.put(tx, events::key(false, &row), original, quota))
            .await
            .unwrap();
        assert_eq!(store.batch(20, &[], None).await.unwrap(), vec![row]);
        drop(store);
        drop(cache);
        fs::remove_dir_all(root).unwrap();
    }
    #[tokio::test]
    async fn active_store_keeps_process_cache_ownership_after_the_callers_handle_is_dropped() {
        let root = root();
        let path = root.join("values");
        let cache = payloads::Cache::open(&path).unwrap();
        let mut store = open(&root, cache.clone()).await;
        let row = random_value();
        store.committed(&row).await.unwrap();
        drop(cache);
        assert!(payloads::Cache::open(&path).is_err());
        assert_eq!(store.batch(20, &[], None).await.unwrap(), vec![row]);
        drop(store);
        assert!(payloads::Cache::open(&path).is_ok());
        fs::remove_dir_all(root).unwrap();
    }

    #[tokio::test]
    async fn reference_metadata_corruption_is_rejected() {
        let root = root();
        let cache = payloads::Cache::open(&root.join("values")).unwrap();
        let mut store = open(&root, cache.clone()).await;
        let row = random_value();
        store.committed(&row).await.unwrap();
        let raw = store
            .get(&events::key(false, &row))
            .unwrap()
            .unwrap()
            .to_vec();
        assert!(payloads::is_reference(&raw[8..]));
        let mut metadata = EventRow::decode(&raw[8 + payloads::HEADER..]).unwrap();
        metadata.key[0] ^= 1;
        let mut changed = raw[..8 + payloads::HEADER].to_vec();
        changed.extend(metadata.encode_to_vec());
        assert_eq!(changed.len(), raw.len());
        store
            .mutate(|db, tx, quota| db.put(tx, events::key(false, &row), changed, quota))
            .await
            .unwrap();
        assert!(
            store.batch(20, &[], None).await.is_err(),
            "corrupt reference metadata accepted"
        );
        assert!(store.cursor.is_none());
        drop(store);
        drop(cache);
        fs::remove_dir_all(root).unwrap();
    }

    #[tokio::test]
    async fn ignored_large_prewrites_do_not_reserve_additional_payload_quota() {
        let root = root();
        let cache = payloads::Cache::open(&root.join("values")).unwrap();
        let mut store = Store::open_shared(
            &root.join("rows"),
            "feed",
            Spec {
                memory_quota_bytes: 1 << 20,
                disk_quota_bytes: 4 << 20,
            },
            Arc::default(),
            Some(cache.clone()),
        )
        .await
        .unwrap();
        let mut original = random_value();
        original.commit_ts = 0;
        original.generation = 10;
        original.r#type = crate::cdcpb::event::LogType::Prewrite as i32;
        store.prewrite(7, &original).await.unwrap();
        store.refresh().await.unwrap();
        let mut stale = original.clone();
        stale.generation = 9;
        stale.value[0] ^= 1;
        store
            .prewrite(7, &stale)
            .await
            .expect("ignored prewrite consumed payload quota");
        let mut heartbeat = original.clone();
        heartbeat.old_value = std::mem::take(&mut heartbeat.value);
        store
            .prewrite(7, &heartbeat)
            .await
            .expect("ignored heartbeat consumed payload quota");
        let committed = store
            .commit(
                7,
                EventRow {
                    key: original.key.clone(),
                    start_ts: 10,
                    commit_ts: 20,
                    r#type: 2,
                    op_type: 1,
                    ..Default::default()
                },
            )
            .await
            .unwrap()
            .unwrap();
        assert!(
            committed.value == original.value,
            "ignored prewrite changed the assembled value"
        );
        drop(store);
        drop(cache);
        fs::remove_dir_all(root).unwrap();
    }
    #[tokio::test]
    async fn handed_reference_survives_owner_acknowledgement_until_reader_decodes_it() {
        let root = root();
        let cache = payloads::Cache::open(&root.join("values")).unwrap();
        let mut owner = open(&root, cache.clone()).await;
        let row = random_value();
        owner.committed(&row).await.unwrap();
        let mut reader = owner.reader(1 << 20).await.unwrap();
        let arrived = Arc::new(tokio::sync::Notify::new());
        let resume = Arc::new(tokio::sync::Notify::new());
        *reader._files.read_pause.lock().unwrap() = Some((arrived.clone(), resume.clone()));
        let task = tokio::spawn(async move { reader.batch(20, &[], None).await });
        tokio::time::timeout(std::time::Duration::from_secs(5), arrived.notified())
            .await
            .unwrap();
        let ack =
            tokio::time::timeout(std::time::Duration::from_secs(5), owner.acknowledge(20)).await;
        resume.notify_one();
        let result = task.await.unwrap();
        assert!(
            matches!(ack, Ok(Ok(()))),
            "reader test did not reach concurrent retirement"
        );
        let rows = result.expect("in-flight reader lost shared payload");
        assert!(
            rows.len() == 1 && rows[0] == row,
            "row changed across concurrent retirement"
        );
        owner.refresh().await.unwrap();
        drop(owner);
        drop(cache);
        fs::remove_dir_all(root).unwrap();
    }
    #[tokio::test]
    async fn read_only_cache_rejects_writes_before_allocating_value_files() {
        fn count(root: &Path) -> usize {
            fs::read_dir(root)
                .unwrap()
                .map(|e| {
                    let p = e.unwrap().path();
                    if p.is_dir() {
                        count(&p)
                    } else {
                        usize::from(p.extension().is_some_and(|ext| ext == "value"))
                    }
                })
                .sum()
        }
        let root = root();
        let cache = payloads::Cache::open(&root.join("values")).unwrap();
        let mut owner = open(&root, cache.clone()).await;
        let mut row = random_value();
        owner.committed(&row).await.unwrap();
        let before = count(&root);
        assert_eq!(before, 1);
        let mut reader = owner.reader(1 << 20).await.unwrap();
        row.value[0] ^= 1;
        assert!(reader.committed(&row).await.is_err());
        assert_eq!(
            count(&root),
            before,
            "read-only cache operation allocated a payload"
        );
        drop(reader);
        drop(owner);
        drop(cache);
        fs::remove_dir_all(root).unwrap();
    }
}

#[cfg(test)]
mod resident_budget_test {
    use super::payload_budget_test::{allocated, open, root, row};
    use super::*;

    async fn rows(store: &mut Store, until: u64, expected: usize) -> Vec<EventRow> {
        let mut result = Vec::new();
        let mut after = Vec::new();
        for _ in 0..=expected {
            let batch = store.batch(until, &after, None).await.unwrap();
            if batch.is_empty() {
                return result;
            }
            after = batch.last().unwrap().key.clone();
            result.extend(batch);
            assert!(result.len() <= expected, "source pagination repeated rows");
        }
        panic!("source pagination did not finish within the expected row count")
    }

    fn value_files(root: &Path) -> usize {
        fs::read_dir(root)
            .unwrap()
            .map(|e| e.unwrap().path())
            .filter(|p| p.is_dir())
            .flat_map(|p| fs::read_dir(p).unwrap())
            .filter(|p| {
                p.as_ref()
                    .unwrap()
                    .path()
                    .extension()
                    .is_some_and(|s| s == "value")
            })
            .count()
    }
    #[tokio::test]
    async fn shared_resident_values_keep_both_complete_transactions_until_the_last_ack() {
        let root = root();
        let cache = payloads::Cache::with_memory(&root.join("values"), 8 << 20).unwrap();
        let mut producer = open(&root, "producer", cache.clone(), Spec::default()).await;
        let mut receiver = open(&root, "receiver", cache.clone(), Spec::default()).await;
        let values: Vec<_> = (0..4).map(row).collect();
        for row in &values {
            producer.committed(row).await.unwrap();
        }
        producer.refresh().await.unwrap();
        let one = cache.resident_bytes();
        for row in &values {
            receiver.received(row).await.unwrap();
        }
        println!(
            "RESIDENT_PAYLOAD_HANDOFF {}",
            json!({"rows_per_owner":4,"memory_limit":8<<20,"single_owner_resident_bytes":one,"two_owners_resident_bytes":cache.resident_bytes(),"allocated_bytes":allocated(&root),"value_files":value_files(&root.join("values"))})
        );
        assert!(one > 0 && one <= 8 << 20, "resident cache is unused");
        assert_eq!(
            one,
            cache.resident_bytes(),
            "handoff duplicates resident bodies"
        );
        assert_eq!(
            value_files(&root.join("values")),
            0,
            "resident values were also spilled"
        );
        assert!(allocated(&root) < 1 << 20);
        assert_eq!(producer.first(20).await.unwrap(), Some(20));
        assert_eq!(producer.transaction_size(20).await.unwrap().0, 4);
        assert_eq!(receiver.transaction_size(20).await.unwrap().0, 4);
        assert_eq!(
            producer.stats.disk_bytes.load(Ordering::Relaxed),
            allocated(&root.join("producer"))
        );
        producer.acknowledge(20).await.unwrap();
        drop(producer);
        assert_eq!(cache.resident_bytes(), one);
        assert_eq!(rows(&mut receiver, 20, values.len()).await, values);
        receiver.acknowledge(20).await.unwrap();
        println!(
            "RESIDENT_PAYLOAD_LAST_ACK {}",
            json!({"resident_bytes":cache.resident_bytes(),"allocated_bytes":allocated(&root)})
        );
        assert_eq!(cache.resident_bytes(), 0);
        drop(receiver);
        drop(cache);
        fs::remove_dir_all(root).unwrap();
    }
    #[test]
    fn full_memory_budget_spills_new_values_and_reuses_capacity_after_the_last_holder() {
        let root = root();
        let path = root.join("values");
        let cache = payloads::Cache::with_memory(&path, 3 << 20).unwrap();
        let a = vec![31; 2 << 20];
        let b = vec![47; 2 << 20];
        let first = cache.put(Sha256::digest(&a).into(), &a).unwrap();
        let duplicate = cache.put(Sha256::digest(&a).into(), &a).unwrap();
        let spilled = cache.put(Sha256::digest(&b).into(), &b).unwrap();
        assert_eq!(
            cache.resident_bytes(),
            2 << 20,
            "bounded resident admission is unused"
        );
        assert_eq!(value_files(&path), 1);
        drop(first);
        assert_eq!(cache.resident_bytes(), 2 << 20);
        drop(duplicate);
        assert_eq!(cache.resident_bytes(), 0);
        let third = vec![59; 2 << 20];
        let admitted = cache.put(Sha256::digest(&third).into(), &third).unwrap();
        assert_eq!(cache.resident_bytes(), 2 << 20);
        assert_eq!(value_files(&path), 1);
        drop(spilled);
        drop(admitted);
        assert_eq!(cache.resident_bytes(), 0);
        assert_eq!(value_files(&path), 0);
        drop(cache);
        fs::remove_dir_all(root).unwrap();
    }
    #[test]
    fn concurrent_distinct_values_share_one_process_budget() {
        let root = root();
        let path = root.join("values");
        let cache = payloads::Cache::with_memory(&path, 4 << 20).unwrap();
        let barrier = Arc::new(std::sync::Barrier::new(8));
        let tasks: Vec<_> = (0..8)
            .map(|i| {
                let cache = cache.clone();
                let barrier = barrier.clone();
                std::thread::spawn(move || {
                    let bytes = vec![i; 2 << 20];
                    barrier.wait();
                    cache.put(Sha256::digest(&bytes).into(), &bytes).unwrap()
                })
            })
            .collect();
        let blobs: Vec<_> = tasks.into_iter().map(|p| p.join().unwrap()).collect();
        assert_eq!(
            cache.resident_bytes(),
            4 << 20,
            "process budget is unused or overcommitted"
        );
        assert_eq!(value_files(&path), 6);
        drop(blobs);
        assert_eq!(cache.resident_bytes(), 0);
        assert_eq!(value_files(&path), 0);
        drop(cache);
        fs::remove_dir_all(root).unwrap();
    }
    #[tokio::test]
    async fn each_owner_reserves_the_full_value_even_when_the_body_is_resident() {
        let root = root();
        let cache = payloads::Cache::with_memory(&root.join("values"), 8 << 20).unwrap();
        let value = row(31);
        let mut good = open(&root, "good", cache.clone(), Spec::default()).await;
        good.committed(&value).await.unwrap();
        let before = cache.resident_bytes();
        let mut bad = open(
            &root,
            "bad",
            cache.clone(),
            Spec {
                memory_quota_bytes: 1 << 20,
                disk_quota_bytes: 1 << 20,
            },
        )
        .await;
        let error = bad
            .committed(&value)
            .await
            .expect_err("resident data bypassed owner quota");
        assert!(error.is::<Fatal>());
        drop(bad);
        assert_eq!(before, cache.resident_bytes());
        assert_eq!(good.batch(20, &[], None).await.unwrap(), vec![value]);
        drop(good);
        assert_eq!(cache.resident_bytes(), 0);
        drop(cache);
        fs::remove_dir_all(root).unwrap();
    }
    #[tokio::test]
    async fn buffered_reader_keeps_resident_values_after_the_last_owner_ack() {
        let root = root();
        let cache = payloads::Cache::with_memory(&root.join("values"), 8 << 20).unwrap();
        let mut store = open(&root, "owner", cache.clone(), Spec::default()).await;
        let value = row(44);
        store.committed(&value).await.unwrap();
        let held = cache.resident_bytes();
        assert!(held > 0, "resident reader path is unused");
        let mut reader = store.reader(1 << 20).await.unwrap();
        let arrived = Arc::new(tokio::sync::Notify::new());
        let resume = Arc::new(tokio::sync::Notify::new());
        *reader._files.read_pause.lock().unwrap() = Some((arrived.clone(), resume.clone()));
        let task = tokio::spawn(async move { reader.batch(20, &[], None).await });
        tokio::time::timeout(std::time::Duration::from_secs(5), arrived.notified())
            .await
            .unwrap();
        let ack =
            tokio::time::timeout(std::time::Duration::from_secs(5), store.acknowledge(20)).await;
        let still_held = cache.resident_bytes();
        resume.notify_one();
        assert!(
            matches!(ack, Ok(Ok(()))),
            "resident reader did not overlap acknowledgement"
        );
        assert_eq!(still_held, held);
        assert_eq!(task.await.unwrap().unwrap(), vec![value]);
        assert_eq!(cache.resident_bytes(), 0);
        drop(store);
        drop(cache);
        fs::remove_dir_all(root).unwrap();
    }
    #[tokio::test]
    async fn read_only_and_stale_updates_do_not_allocate_resident_values() {
        let root = root();
        let cache = payloads::Cache::with_memory(&root.join("values"), 8 << 20).unwrap();
        let mut store = open(&root, "owner", cache.clone(), Spec::default()).await;
        let mut value = row(51);
        value.commit_ts = 0;
        value.generation = 10;
        store.prewrite(7, &value).await.unwrap();
        let held = cache.resident_bytes();
        assert!(held > 0, "resident update path is unused");
        let mut old = value.clone();
        old.generation = 9;
        old.value[0] ^= 1;
        store.prewrite(7, &old).await.unwrap();
        assert_eq!(cache.resident_bytes(), held);
        let mut reader = store.reader(1 << 20).await.unwrap();
        assert!(reader.committed(&row(52)).await.is_err());
        assert_eq!(cache.resident_bytes(), held);
        drop(reader);
        drop(store);
        assert_eq!(cache.resident_bytes(), 0);
        drop(cache);
        fs::remove_dir_all(root).unwrap();
    }
}

#[cfg(test)]
mod presence_tests {
    use super::*;

    fn directory() -> PathBuf {
        std::env::temp_dir().join(format!(
            "ticdc-rs-range-presence-{}-{}",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ))
    }

    fn span(start: u64, end: u64) -> crate::source::Span {
        crate::source::Span {
            table_id: 1,
            start: crate::codec::comparable(&start.to_be_bytes()),
            end: crate::codec::comparable(&end.to_be_bytes()),
        }
    }

    fn row(key: u64, ts: u64) -> EventRow {
        EventRow {
            key: key.to_be_bytes().to_vec(),
            value: vec![b'x'; 16],
            op_type: 1,
            commit_ts: ts,
            ..Default::default()
        }
    }

    #[tokio::test]
    async fn delivery_windows_keep_whole_tsos_and_filter_before_counting() -> Result<()> {
        let root = directory();
        let mut store = Store::open(&root, "window", Spec::default(), Arc::default()).await?;
        let a = 10 << 18;
        let b = (15 << 18) + 7;
        let c = 20 << 18;
        let range = span(10, 50);
        for (key, ts) in [(1, a - 1), (10, a), (11, a), (20, b), (21, b), (30, c)] {
            store.committed(&row(key, ts)).await?;
        }
        let mut limits = WindowLimits {
            rows: 3,
            ..Default::default()
        };
        // The first row of b fits, but the second would cross the limit.
        assert_eq!(store.window_end(0, c, Some(&range), limits)?, Some(b - 1));
        limits.rows = 1;
        assert_eq!(store.window_end(a, c, Some(&range), limits)?, Some(a));
        assert_eq!(store.window_end(a + 1, c, Some(&range), limits)?, Some(b));
        assert_eq!(
            store.window_end(b + 1, c + 1, Some(&range), limits)?,
            Some(c + 1)
        );
        assert_eq!(store.window_end(c + 1, c + 1, Some(&range), limits)?, None);
        limits = WindowLimits {
            bytes: (row(10, a).encoded_len() * 3) as u64,
            ..Default::default()
        };
        assert_eq!(store.window_end(0, c, Some(&range), limits)?, Some(b - 1));
        limits = WindowLimits {
            interval_ms: 5,
            ..Default::default()
        };
        assert_eq!(store.window_end(0, c, Some(&range), limits)?, Some(a));
        limits.interval_ms = 6;
        assert_eq!(store.window_end(0, c, Some(&range), limits)?, Some(b));
        store.select(vec![b]);
        assert_eq!(store.window_end(0, c, Some(&range), limits)?, Some(c));
        drop(store);
        fs::remove_dir_all(root)?;
        Ok(())
    }

    #[tokio::test]
    async fn recent_keys_survive_commits_but_not_rejected_frames() -> Result<()> {
        let root = directory();
        let mut store = Store::open(&root, "frames", Spec::default(), Arc::default()).await?;
        let first = row(1, 100);
        store.received_batch(std::slice::from_ref(&first)).await?;
        // The committed prefix is still tracked between frames.
        assert!(store.recent.observe((0, 100), &row(2, 100).key, false));
        let mut standalone = row(3, 100);
        standalone.start_ts = 10;
        store.received(&standalone).await?;
        let mut replay = standalone.clone();
        replay.start_ts = 11;
        replay.op_type = 2;
        let rejected = row(4, 100);
        assert!(store
            .received_batch(&[rejected.clone(), replay])
            .await
            .is_err());
        assert!(store.tx.is_none());
        assert!(!store.recent.observe((0, 100), &row(5, 100).key, false));
        store
            .received_batch(std::slice::from_ref(&rejected))
            .await?;
        assert!(store.received_batch(&[first]).await.is_err());
        let batch = store.batch(100, &[], None).await?;
        assert_eq!(batch.len(), 3);
        assert!(batch.contains(&standalone));
        assert!(batch.contains(&rejected));
        drop(store);
        fs::remove_dir_all(root)?;
        Ok(())
    }

    #[tokio::test]
    async fn interleaved_groups_detect_pending_and_persisted_duplicates() -> Result<()> {
        let root = directory();
        let mut store = Store::open(&root, "interleaved", Spec::default(), Arc::default()).await?;
        store.begin().await?;
        for (key, ts) in [(1, 100), (2, 100), (3, 102), (4, 100), (5, 99), (6, 99)] {
            let mut entry = row(key, ts);
            entry.start_ts = key;
            store.write_pending(&entry, false).await?;
        }
        let mut duplicate = row(1, 100);
        duplicate.op_type = 2;
        duplicate.start_ts = 80;
        assert!(store.write_pending(&duplicate, false).await.is_err());
        store.committed(&duplicate).await?;
        store.finish().await?;
        let batch = store.batch(100, &[], None).await?;
        assert_eq!(batch.len(), 3);
        assert!(batch.contains(&duplicate));

        // A miss for one key in an existing prefix must not seed an empty filter.
        store.begin().await?;
        store.write_pending(&row(7, 100), false).await?;
        assert!(store.write_pending(&row(2, 100), false).await.is_err());
        assert!(store.write_pending(&row(5, 99), false).await.is_err());
        store.finish().await?;
        drop(store);
        fs::remove_dir_all(root)?;
        Ok(())
    }

    #[tokio::test]
    async fn pending_duplicate_detection_survives_frame_and_operation_changes() -> Result<()> {
        let root = directory();
        let mut store = Store::open(&root, "duplicate", Spec::default(), Arc::default()).await?;
        let mut entry = row(10, 100);
        store.begin().await?;
        store.committed(&entry).await?;
        assert!(store.write_pending(&entry, false).await.is_err());
        entry.value.push(1);
        store.committed(&entry).await?;
        store.finish().await?;
        store.begin().await?;
        assert!(store.write_pending(&entry, false).await.is_err());
        entry.op_type = 2;
        entry.start_ts = 80;
        assert!(store.write_pending(&entry, false).await.is_err());
        store.committed(&entry).await?;
        store.finish().await?;
        assert_eq!(store.batch(100, &[], None).await?, vec![entry]);
        drop(store);
        fs::remove_dir_all(root)?;
        Ok(())
    }

    #[tokio::test]
    async fn range_presence_matches_stamps_and_respects_selection() {
        let root = directory();
        let mut store = Store::open(&root, "presence", Spec::default(), Arc::default())
            .await
            .unwrap();
        for (key, ts) in [(10, 100), (20, 200), (40, 300), (80, u64::MAX)] {
            store.committed(&row(key, ts)).await.unwrap();
        }
        for selected in [
            None,
            Some(vec![]),
            Some(vec![200]),
            Some(vec![300, u64::MAX]),
        ] {
            store.selection = selected.map(Arc::new);
            for range in [
                span(0, 100),
                span(20, 80),
                span(80, 81),
                span(21, 40),
                span(80, 20),
            ] {
                for after in [
                    None,
                    Some(0),
                    Some(199),
                    Some(200),
                    Some(300),
                    Some(u64::MAX),
                ] {
                    for upper in [0, 100, 199, 200, 300, u64::MAX] {
                        let expected = !store
                            .span_stamps(after, upper, &range)
                            .await
                            .unwrap()
                            .is_empty();
                        assert_eq!(
                            store.span_has_rows(after, upper, &range).await.unwrap(),
                            expected
                        );
                    }
                }
            }
        }
        store.selection = None;
        let range = span(500, 501);
        let mut reader = store.reader(1 << 20).await.unwrap();
        assert!(!reader.span_has_rows(None, u64::MAX, &range).await.unwrap());
        store.committed(&row(500, u64::MAX)).await.unwrap();
        assert!(reader.span_has_rows(None, u64::MAX, &range).await.unwrap());
        assert!(!reader
            .span_has_rows(Some(u64::MAX), u64::MAX, &range)
            .await
            .unwrap());
        drop(reader);
        drop(store);
        fs::remove_dir_all(root).unwrap();
    }

    #[tokio::test]
    async fn stamp_scan_preserves_the_cutover_timestamp_and_batches_in_order() {
        let root = directory();
        let mut store = Store::open(&root, "stamps", Spec::default(), Arc::default())
            .await
            .unwrap();
        store.begin().await.unwrap();
        // The time scan reaches its budget in the middle of commit 512. Its last
        // matching range row must be found by the fallback index.
        for ts in 1..=512 {
            store.committed(&row(1, ts)).await.unwrap();
        }
        for ts in 512..=700 {
            store.committed(&row(100, ts)).await.unwrap();
        }
        store.finish().await.unwrap();
        let range = span(100, 101);
        assert_eq!(
            store.first_span_stamp(0, 700, &range).await.unwrap(),
            Some(512)
        );
        assert_eq!(
            store.span_stamps(Some(0), 700, &range).await.unwrap(),
            (512..640).collect::<Vec<_>>(),
        );
        assert_eq!(
            store.span_stamps(Some(639), 700, &range).await.unwrap(),
            (640..=700).collect::<Vec<_>>(),
        );
        drop(store);
        fs::remove_dir_all(root).unwrap();
    }

    #[tokio::test]
    async fn a_page_of_delivery_plans_commits_once() {
        let root = directory();
        let mut store = Store::open(&root, "plans", Spec::default(), Arc::default())
            .await
            .unwrap();
        let first = row(1, 100);
        let second = row(2, 100);
        store.begin().await.unwrap();
        store.committed(&first).await.unwrap();
        store.committed(&second).await.unwrap();
        store.finish().await.unwrap();

        let before = store.transactions;
        store
            .set_delivery_plans(&[(&first, 1), (&second, 4)])
            .await
            .unwrap();
        assert_eq!(store.transactions - before, 1);
        assert_eq!(store.delivery_plan(&first).await.unwrap(), Some(1));
        assert_eq!(store.delivery_plan(&second).await.unwrap(), Some(4));
        drop(store);
        fs::remove_dir_all(root).unwrap();
    }

    #[tokio::test]
    async fn range_presence_stops_after_one_matching_row() {
        let root = directory();
        let mut store = Store::open(&root, "presence-budget", Spec::default(), Arc::default())
            .await
            .unwrap();
        for key in 1..=512 {
            store.committed(&row(key, key + 100)).await.unwrap();
        }
        let present = store
            .span_has_rows(None, 1000, &span(0, 1000))
            .await
            .unwrap();
        assert_eq!(
            store.range_presence_steps, 1,
            "presence check walked more than one matching record"
        );
        drop(store);
        fs::remove_dir_all(root).unwrap();
        assert!(present);
    }

    #[tokio::test]
    async fn range_presence_uses_the_time_index_for_an_empty_window() {
        let root = directory();
        let mut store = Store::open(&root, "presence-empty", Spec::default(), Arc::default())
            .await
            .unwrap();
        store.begin().await.unwrap();
        for key in 1..=1024 {
            store.committed(&row(key, 100)).await.unwrap();
        }
        store.committed(&row(2048, 200)).await.unwrap();
        store.finish().await.unwrap();
        assert!(!store
            .span_has_rows(Some(100), 200, &span(0, 1025))
            .await
            .unwrap());
        assert!(store.range_presence_steps < 100);
        store.committed(&row(1024, 200)).await.unwrap();
        assert!(store
            .span_has_rows(Some(100), 200, &span(0, 1025))
            .await
            .unwrap());
        drop(store);
        fs::remove_dir_all(root).unwrap();
    }
}

#[cfg(test)]
mod transaction_tests {
    use super::*;

    fn record(table: u64, ts: u64, handle: u64) -> EventRow {
        let mut key = vec![b't'];
        key.extend_from_slice(&(table ^ (1 << 63)).to_be_bytes());
        key.extend_from_slice(b"_r");
        key.extend_from_slice(&handle.to_be_bytes());
        EventRow {
            key,
            op_type: 1,
            start_ts: ts - 1,
            commit_ts: ts,
            value: vec![7; 64],
            ..Default::default()
        }
    }

    async fn open(root: &Path, name: &str) -> Result<Store> {
        Store::open(root, name, Spec::default(), Arc::default()).await
    }

    #[tokio::test]
    async fn live_prewrites_preserve_spills_generations_and_region_boundaries() -> Result<()> {
        let root = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
        let mut store = open(&root, "matching").await?;
        let mut raw = record(1, 20, 1);
        raw.generation = 2;
        store.live_prewrite(1, raw.clone()).await?;
        store.live_prewrite(2, raw.clone()).await?;
        assert_eq!(store.live_prewrites.rows.len(), 2);
        let mut stale = raw.clone();
        stale.generation = 1;
        stale.value = vec![8; 128];
        store.live_prewrite(1, stale.clone()).await?;
        store.restart_region(2).await?;
        assert_eq!(store.live_prewrites.rows.len(), 1);
        let mut commit = raw.clone();
        commit.value.clear();
        assert_eq!(store.commit(1, commit.clone()).await?, Some(raw.clone()));
        assert_eq!(store.live_prewrites.bytes, 0);
        store.memory_budget(16 << 10).await?;
        store.live_prewrite(1, raw.clone()).await?;
        raw.value = vec![9; 2048];
        store.live_prewrite(1, raw.clone()).await?;
        assert_eq!(store.live_prewrites.bytes, 0);
        store.live_prewrite(1, stale).await?;
        assert_eq!(store.commit(1, commit).await?, Some(raw));
        let row = record(2, 30, 1);
        store.live_prewrite(1, row.clone()).await?;
        store.rollback(1, &row).await?;
        assert_eq!(store.prewrite_count()?, 0);
        assert_eq!(store.live_prewrites.bytes, 0);
        drop(store);
        fs::remove_dir_all(root)?;
        Ok(())
    }

    #[tokio::test]
    async fn window_keeps_delivery_plans_separate_for_repeated_keys() -> Result<()> {
        let root = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
        let mut store = open(&root, "plans").await?;
        let first = record(1, 10, 1);
        let second = record(1, 11, 1);
        store.received(&first).await?;
        store.received(&second).await?;
        store.set_delivery_plan(&first, 6).await?;
        store.reuse_delivery_pages();
        let mut window = ScanWindow::new(None, 11);
        let rows = window.next(&mut store, None).await?.unwrap();
        assert_eq!(rows.len(), 2);
        assert_eq!(store.delivery_plan(&rows[0]).await?, Some(6));
        assert_eq!(store.delivery_plan(&rows[1]).await?, None);
        store.set_delivery_plan(&rows[1], 0).await?;
        assert_eq!(store.delivery_plan(&rows[1]).await?, Some(0));
        assert_eq!(store.delivery_plan(&rows[0]).await?, Some(6));
        assert_eq!(store.delivery_lookups, 0);
        drop(store);
        fs::remove_dir_all(root)?;
        Ok(())
    }

    #[tokio::test]
    async fn table_window_resumes_earlier_tables_and_respects_selection() -> Result<()> {
        let root = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
        let mut store = open(&root, "window").await?;
        store.begin().await?;
        let mut expected = Vec::new();
        for ts in [9, 10, 11, 12, u64::MAX] {
            for id in 1..=3 {
                for handle in 0..100 {
                    let row = record(id, ts, handle);
                    store.committed(&row).await?;
                    if matches!(ts, 10 | 12 | u64::MAX) {
                        expected.push(row);
                    }
                }
            }
        }
        store.finish().await?;
        store.select(vec![9, 10, 12, u64::MAX]);
        let mut window = ScanWindow::new(Some(9), u64::MAX);
        let mut actual = Vec::new();
        let mut pages = 0;
        while let Some(rows) = window.next(&mut store, None).await? {
            pages += 1;
            actual.extend(rows);
            store.cursor = None;
        }
        assert_eq!(actual, expected);
        assert_eq!(pages, 4);
        assert_eq!(store.stats.telemetry.snapshot()["sorter_read"].count, 4);
        let mut span_window = ScanWindow::new(Some(9), u64::MAX);
        let mut selected = Vec::new();
        while let Some(rows) = span_window.next(&mut store, Some(&span(2))).await? {
            selected.extend(rows);
        }
        expected.retain(|r| events::table(&r.key) == 2);
        assert_eq!(selected, expected);
        drop(store);
        fs::remove_dir_all(root)?;
        Ok(())
    }

    #[tokio::test]
    async fn node_build_selects_indexes_for_shared_writers_and_readers() -> Result<()> {
        let root = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
        let node = Node::start(&root.join("engine"))?;
        let mut store = Store::open_on(
            &root,
            "source",
            Spec::default(),
            Arc::default(),
            None,
            Some(node),
        )
        .await?;
        let row = record(15, 21, 1);
        store.begin().await?;
        store.committed(&row).await?;
        store.finish().await?;
        let mut reader = store.reader(4096).await?;
        let txn = cfg!(feature = "sorter-txn");
        for db in [&mut store, &mut reader] {
            assert_eq!(db.transaction_order, txn);
            let entries = db.entries(vec![0]..vec![255], 10)?;
            assert_eq!(entries.len(), 1);
            let mut expected = vec![Index::Event as u8];
            if !txn {
                expected.extend_from_slice(&15u64.to_be_bytes());
            }
            expected.extend_from_slice(&21u64.to_be_bytes());
            expected.extend_from_slice(&20u64.to_be_bytes());
            expected.push(2);
            expected.extend_from_slice(&row.key);
            assert_eq!(entries[0].0.as_ref(), expected);
            assert_eq!(db.decode_row(&entries[0].1[8..])?, row);
        }
        drop((store, reader));
        fs::remove_dir_all(root)?;
        Ok(())
    }

    #[tokio::test]
    async fn transaction_pages_cross_commits_and_resume_inside_a_commit() -> Result<()> {
        let root = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
        let mut indexed = open(&root, "indexed").await?;
        let mut ordered = open(&root, "ordered").await?;
        ordered.use_transaction_order()?;
        // Reuse the same record keys at different TSOs, including the page break.
        let expected = (20..=22)
            .flat_map(|ts| {
                (1..=2).flat_map(move |table| (0..75).map(move |id| record(table, ts, id)))
            })
            .collect::<Vec<_>>();
        for store in [&mut indexed, &mut ordered] {
            store.begin().await?;
            for row in expected.iter().rev() {
                store.committed(row).await?;
            }
            store.committed(&expected[0]).await?;
            store.finish().await?;
        }
        assert!(indexed.use_transaction_order().is_err());
        assert!(indexed.transaction_page(20, 22, &[]).await.is_err());
        let (stamps, independent) = ordered.transaction_window(20, 22, b"jobs", true)?;
        assert_eq!(stamps, [21, 22]);
        assert!(independent.unwrap().disjoint_tables([21, 22]).is_none());
        assert_eq!(ordered.usage.rows, expected.len() as u64);
        assert!(ordered.usage.live < indexed.usage.live);
        assert_eq!(
            ordered.ordered_digest(19, 22, b"jobs")?,
            indexed.ordered_digest(19, 22, b"jobs")?
        );
        let mut reader = ordered.reader(1 << 20).await?;
        let first = reader.transaction_page(19, 22, &[]).await?;
        assert_eq!(first, expected[..256]);
        let last = first.last().unwrap();
        assert_eq!(last.commit_ts, 21);
        assert_eq!(
            reader
                .transaction_page(last.commit_ts, 22, &last.key)
                .await?,
            expected[256..]
        );
        // No cached cursor on the writer. The metadata seek must resume identically.
        assert_eq!(
            ordered.transaction_page(21, 21, &last.key).await?,
            expected[256..300]
        );
        ordered.acknowledge(21).await?;
        assert_eq!(reader.transaction_page(20, 22, &[]).await?, expected[300..]);
        ordered.acknowledge(22).await?;
        assert_eq!(ordered.usage.live, 0);
        drop((reader, ordered, indexed));
        fs::remove_dir_all(root)?;
        Ok(())
    }

    #[tokio::test]
    async fn transaction_storage_finds_sparse_ddl_and_rejects_partial_retirement() -> Result<()> {
        let root = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
        let mut store = open(&root, "ordered").await?;
        store.use_transaction_order()?;
        let ddl = record(90, 31, 1);
        let prefix = &ddl.key[..RECORD_PREFIX_LEN];
        let span = crate::source::Span {
            table_id: 90,
            start: crate::codec::comparable(prefix),
            end: crate::codec::comparable(&record(91, 32, 1).key[..RECORD_PREFIX_LEN]),
        };
        store.begin().await?;
        store.committed(&ddl).await?;
        for id in 0..600 {
            store.committed(&record(1, 30, id)).await?;
        }
        store.finish().await?;
        assert_eq!(store.entries(vec![0]..vec![255], 602)?.len(), 601);
        let (stamps, independent) = store.transaction_window(29, 31, prefix, true)?;
        assert_eq!(stamps, [30]);
        assert_eq!(
            store.transaction_window(29, 31, prefix, false)?,
            (vec![30], None)
        );
        assert_eq!(
            independent.unwrap().disjoint_tables([30]),
            Some(BTreeSet::from([1]))
        );
        assert_eq!(store.ordered_end(30, 31, Some(prefix))?, 30);
        assert_eq!(store.prefix_stamps(29, 31, prefix).await?, vec![31]);
        let mut reader = store.reader(1 << 20).await?;
        assert!(reader.span_has_rows(Some(29), 31, &span).await?);
        assert_eq!(reader.first_span_stamp(29, 31, &span).await?, Some(31));
        assert!(store
            .acknowledge_span(&span, 31, |_| panic!())
            .await
            .is_err());
        assert_eq!(reader.batch(31, &[], Some(prefix)).await?, vec![ddl]);
        store.acknowledge(31).await?;
        assert_eq!(store.usage.live, 0);
        drop((reader, store));
        fs::remove_dir_all(root)?;
        Ok(())
    }

    #[tokio::test]
    async fn transaction_page_obeys_byte_budget_and_unsigned_commit_bounds() -> Result<()> {
        let root = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
        let mut store = open(&root, "ordered").await?;
        store.use_transaction_order()?;
        let mut large = record(1, u64::MAX - 1, 1);
        large.value.resize(4096, 7);
        let last = record(1, u64::MAX, 1);
        store.received_batch(&[large.clone(), last.clone()]).await?;
        let mut reader = store.reader(4096).await?;
        assert_eq!(
            reader.transaction_page(1, u64::MAX, &[]).await?,
            vec![large.clone()]
        );
        assert_eq!(
            reader
                .transaction_page(large.commit_ts, u64::MAX, &large.key)
                .await?,
            vec![last.clone()]
        );
        assert!(reader
            .transaction_page(u64::MAX, u64::MAX, &last.key)
            .await?
            .is_empty());
        reader.select(vec![u64::MAX]);
        assert!(reader.transaction_page(1, u64::MAX, &[]).await.is_err());
        drop((reader, store));
        fs::remove_dir_all(root)?;
        Ok(())
    }

    #[tokio::test]
    async fn window_keeps_all_stamps_when_dependency_tracking_exceeds_budget() -> Result<()> {
        let root = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
        let mut store = open(&root, "ordered").await?;
        store.use_transaction_order()?;
        store.begin().await?;
        for i in 1..=9 {
            store.committed(&record(i, 20 + i, 1)).await?;
        }
        store.finish().await?;
        assert_eq!(
            store
                .transaction_window(20, 28, b"jobs", true)?
                .1
                .unwrap()
                .disjoint_tables([22, 24, 26, 28])
                .unwrap()
                .len(),
            8
        );
        assert_eq!(
            store.transaction_window(20, 29, b"jobs", true)?,
            ((21..=29).collect(), None)
        );
        store.spec.memory_quota_bytes = 2 * 2048;
        assert_eq!(
            store.transaction_window(20, 23, b"jobs", true)?,
            (vec![21, 22, 23], None)
        );
        drop(store);
        fs::remove_dir_all(root)?;
        Ok(())
    }

    #[tokio::test]
    async fn capture_namespaces_share_one_backend_and_retire_independently() -> Result<()> {
        let root = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
        let path = root.join("event-store");
        let node = Node::start_with_layout(&path, false)?;
        let open = |name| {
            Store::open_on(
                &root,
                name,
                Spec::default(),
                Arc::default(),
                None,
                Some(node.clone()),
            )
        };
        let mut a = open("a").await?;
        let mut b = open("b").await?;
        assert!(b.use_transaction_order().is_err());
        assert!(!a.transaction_order && !b.transaction_order);
        assert!(Arc::ptr_eq(a.db.node().unwrap(), b.db.node().unwrap()));
        assert_eq!(node.snapshot()["active_namespaces"], 2);
        // No backend writer is held between begin and finish, even on redb.
        a.begin().await?;
        b.begin().await?;
        for ts in 2..310 {
            let mut row = record(1, ts, 1);
            a.committed(&row).await?;
            row.value[0] = 8;
            b.committed(&row).await?;
        }
        b.finish().await?;
        a.finish().await?;
        let mut reader = b.reader(1 << 20).await?;
        a.acknowledge(309).await?;
        assert_eq!(a.first(309).await?, None);
        assert_eq!(b.first(309).await?, Some(2));
        drop(b);
        assert!(open("b").await.is_err());
        assert_eq!(reader.batch(309, &[], None).await?[0].value[0], 8);
        assert_eq!(node.snapshot()["active_namespaces"], 2);
        drop(reader);
        assert_eq!(node.snapshot()["active_namespaces"], 1);
        let mut replacement = open("b").await?;
        assert_eq!(replacement.first(u64::MAX).await?, None);
        drop((a, replacement));
        assert_eq!(node.snapshot()["live_bytes"], 0);
        assert_eq!(node.snapshot()["active_namespaces"], 0);
        assert_eq!(std::fs::read_dir(&path)?.count(), 1);
        drop(node);
        let previous = std::fs::read_dir(&path)?.next().unwrap()?.path();
        let new = Node::start_with_layout(&path, false)?;
        assert!(!previous.exists());
        drop(new);
        fs::remove_dir_all(root)?;
        Ok(())
    }

    #[tokio::test]
    async fn local_dispatch_views_keep_plans_and_span_boundaries_private() -> Result<()> {
        let root = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
        let node = Node::start_with_layout(&root.join("engine"), false)?;
        let mut source = Store::open_on(
            &root,
            "source",
            Spec::default(),
            Arc::default(),
            None,
            Some(node.clone()),
        )
        .await?;
        let row = record(2, 10, 1);
        for tab in 1..=3 {
            source.committed(&record(tab, 10, 1)).await?;
        }
        source.committed(&record(2, 11, 2)).await?;
        source.set_delivery_plan(&row, 2).await?;
        let span = crate::source::Span {
            table_id: 2,
            start: crate::codec::comparable(&row.key),
            end: crate::codec::comparable(&record(3, 10, 1).key),
        };
        let mut a = source.reader(1 << 20).await?;
        let mut b = source.reader(1 << 20).await?;
        a.dispatch_view(Some(span), b"jobs".to_vec(), vec![10])?;
        b.dispatch_view(None, record(1, 10, 1).key, vec![10])?;
        assert_eq!(a.dispatch_table(), Some(2));
        assert_eq!(a.transaction_size(10).await?, (1, row.encoded_len()));
        let page = a.batch(10, &[], None).await?;
        assert_eq!(page.len(), 1);
        assert_eq!(page[0].key, row.key);
        assert_eq!(b.batch(10, &[], None).await?.len(), 2);
        assert_eq!(a.next_stamp(10, 11).await?, None);
        assert!(a.batch(11, &[], None).await.is_err());
        assert_eq!(a.delivery_plan(&row).await?, None);
        a.set_delivery_plans(&[(&row, 2), (&row, 1)]).await?;
        let live = a.usage.live;
        assert_eq!(a.delivery_plan(&row).await?, Some(1));
        a.set_delivery_plan(&row, 1).await?;
        assert_eq!(a.usage.live, live);
        b.set_delivery_plan(&row, 0).await?;
        let mut child = a.reader(4096).await?;
        assert_eq!(child.delivery_plan(&row).await?, Some(1));
        let later = record(2, 11, 2);
        assert_eq!(a.delivery_plan(&later).await?, None);
        a.set_delivery_plan(&later, 4).await?;
        assert_eq!(child.delivery_plan(&later).await?, Some(4));
        assert_eq!(a.delivery_plan(&row).await?, Some(1));
        assert!(child.set_delivery_plan(&row, 4).await.is_err());
        assert_eq!(b.delivery_plan(&row).await?, Some(0));
        assert_eq!(source.delivery_plan(&row).await?, Some(2));
        assert!(a.acknowledge(10).await.is_err());
        assert!(a.check_local_row(&record(2, 10, 2)).is_err());
        drop((a, b, child, source));
        assert_eq!(node.snapshot()["live_bytes"], 0);
        drop(node);
        fs::remove_dir_all(root)?;
        Ok(())
    }

    #[tokio::test]
    async fn capture_counts_shared_spill_once_and_honors_explicit_writer_quota() -> Result<()> {
        let root = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
        let spec = Spec {
            disk_quota_bytes: 2 << 20,
            ..Default::default()
        };
        let node = Node::start_with_layout(&root.join("engine"), false)?;
        assert!(node.snapshot().get("disk_quota_bytes").is_none());
        let mut cache = payloads::Cache::open(&root.join("payloads"))?;
        Arc::get_mut(&mut cache).unwrap().bind_node(node.clone());
        let bytes = vec![3; 1 << 20];
        let hash = Sha256::digest(&bytes).into();
        let x = cache.put(hash, &bytes)?;
        let y = cache.put(hash, &bytes)?;
        assert_eq!(node.snapshot()["spill_bytes"], x.bytes);
        let mut a =
            Store::open_on(&root, "a", spec, Arc::default(), None, Some(node.clone())).await?;
        let mut row = record(1, 10, 1);
        row.value = vec![4; 1100 << 10];
        a.event_store_compression(Default::default());
        let before = node.snapshot()["live_bytes"].as_u64().unwrap();
        // A spill in another namespace cannot consume this feed's disk budget.
        a.committed(&row).await?;
        let live = node.snapshot()["live_bytes"].as_u64().unwrap();
        assert!(live > a.spec.disk_quota_bytes);
        row.commit_ts = 11;
        assert!(a.committed(&row).await.is_err());
        assert_eq!(a.first(11).await?, Some(10));
        assert!(a.batch(11, &[], None).await?.is_empty());
        assert_eq!(node.snapshot()["live_bytes"], live);
        drop(x);
        assert_eq!(node.snapshot()["live_bytes"], live);
        drop(y);
        assert_eq!(node.snapshot()["live_bytes"], live - before);
        a.acknowledge(10).await?;
        assert_eq!(node.snapshot()["live_bytes"], 0);
        drop((a, cache, node));
        fs::remove_dir_all(root)?;
        Ok(())
    }

    fn span(table: u64) -> crate::source::Span {
        crate::source::Span {
            table_id: table as i64,
            start: crate::codec::comparable(&record(table, 2, 0).key),
            end: crate::codec::comparable(&record(table + 1, 2, 0).key),
        }
    }

    #[tokio::test]
    async fn span_replay_counts_intersecting_intervals_and_keeps_tied_commits() -> Result<()> {
        let root = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
        let node = Node::start_with_layout(&root, false)?;
        let open = |name| {
            Store::open_on(
                &root,
                name,
                Spec::default(),
                Arc::default(),
                None,
                Some(node.clone()),
            )
        };
        let mut producer = open("source").await?;
        let mut feed = open("feed").await?;
        let first = record(1, 10, 1);
        let mut tied = record(1, 10, 2);
        tied.start_ts -= 1;
        let next = record(1, 11, 3);
        producer
            .received_batch(&[first.clone(), tied.clone(), next.clone(), record(2, 10, 1)])
            .await?;
        let reader = producer.reader(4096).await?;
        for table in [1, 2] {
            let part = reader
                .resolved_interval(&[span(table)], 9, 12, ())?
                .unwrap();
            feed.attach_interval(part, 9).await?;
        }
        let range = span(1);
        let bytes = (first.encoded_len() + tied.encoded_len() + next.encoded_len()) as u64;
        assert_eq!(feed.span_pending_upper_bound(&range, 9, 12), (3, bytes));
        assert_eq!(feed.span_pending_upper_bound(&range, 12, 13), (0, 0));
        assert_eq!(feed.span_pending_upper_bound(&range, 7, 9), (0, 0));
        let limits = WindowLimits {
            rows: 1,
            ..Default::default()
        };
        assert_eq!(feed.window_end(10, 12, Some(&range), limits)?, Some(10));
        feed.acknowledge_span(&range, 10, |_| {}).await?;
        assert_eq!(
            feed.span_pending_upper_bound(&range, 10, 12),
            (1, next.encoded_len() as u64)
        );
        assert_eq!(feed.window_end(11, 12, Some(&range), limits)?, Some(12));
        assert_eq!(feed.span_pending_upper_bound(&span(2), 9, 12).0, 1);
        let private = record(3, 11, 1);
        feed.committed(&private).await?;
        assert_eq!(
            feed.span_pending_upper_bound(&range, 10, 12),
            (1, next.encoded_len() as u64)
        );
        assert_eq!(
            feed.span_pending_upper_bound(&span(3), 10, 12),
            (1, private.encoded_len() as u64)
        );
        let mut control = record(3, 12, 2);
        control.key = b"control".to_vec();
        feed.committed(&control).await?;
        assert!(feed.span_pending_upper_bound(&range, 10, 12).0 >= 2);
        drop((reader, producer, feed, node));
        fs::remove_dir_all(root)?;
        Ok(())
    }

    #[tokio::test]
    async fn local_subscribers_share_raw_indexes_but_own_retirement_and_delivery() -> Result<()> {
        let root = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
        let node = Node::start_with_layout(&root, false)?;
        let open = |name| {
            Store::open_on(
                &root,
                name,
                Spec::default(),
                Arc::default(),
                None,
                Some(node.clone()),
            )
        };
        let mut producer = open("source").await?;
        assert!(!producer.transaction_order);
        let mut a = open("a").await?;
        let mut b = open("b").await?;
        assert!(b.use_transaction_order().is_err());
        assert!(!a.transaction_order && !b.transaction_order);
        producer.begin().await?;
        for t in [1, 2, 3] {
            for ts in 10..=12 {
                producer.committed(&record(t, ts, 1)).await?;
            }
        }
        producer.finish().await?;
        let reader = producer.reader(4096).await?;
        let before = node.snapshot()["live_bytes"].clone();
        for (feed, after) in [(&mut a, 9), (&mut b, 10)] {
            let interval = reader
                .resolved_interval(&[span(2), span(1)], after, 12, ())?
                .unwrap();
            feed.attach_interval(interval, after).await?;
            assert_eq!(feed.usage.live, 0);
            assert!(feed.entries(vec![0]..vec![255], 1)?.is_empty());
        }
        assert_eq!(node.snapshot()["live_bytes"], before);
        assert_eq!(node.snapshot()["local_source_rows"], 10);
        assert_eq!(a.first(12).await?, Some(10));
        assert_eq!(b.first(12).await?, Some(11));
        assert_eq!(a.span_stamps(None, 12, &span(1)).await?, vec![10, 11, 12]);
        assert!(!a.span_has_rows(None, 12, &span(3)).await?);
        let mut slow = b.reader(4096).await?;
        let row = record(1, 11, 1);
        a.set_delivery_plan(&row, 1).await?;
        b.set_delivery_plan(&row, 2).await?;
        assert_eq!(a.delivery_plan(&row).await?, Some(1));
        assert_eq!(b.delivery_plan(&row).await?, Some(2));
        assert_eq!(producer.delivery_plan(&row).await?, None);
        b.acknowledge(12).await?;
        assert_eq!(b.first(12).await?, None);
        assert_eq!(slow.batch(11, &[], None).await?.len(), 2);
        a.acknowledge_span(&span(1), 11, |_| {}).await?;
        let page = a.batch(11, &[], None).await?;
        assert_eq!(page.len(), 1);
        assert_eq!(page[0].key, record(2, 11, 1).key);
        assert_eq!(a.span_stamps(None, 12, &span(1)).await?, vec![12]);
        assert_eq!(a.stats.pending_rows.load(Ordering::Relaxed), 4);
        assert_eq!(reader.db.node().unwrap().snapshot()["live_bytes"], before);
        drop((producer, reader));
        assert_eq!(slow.batch(12, &[], None).await?.len(), 2);
        a.acknowledge(12).await?;
        drop(slow);
        assert_eq!(node.snapshot()["live_bytes"], 0);
        drop((a, b, node));
        fs::remove_dir_all(root)?;
        Ok(())
    }

    #[tokio::test]
    async fn read_mixed_sources_in_order_and_trim_replayed_intervals() -> Result<()> {
        let root = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
        let node = Node::start_with_layout(&root, true)?;
        let open = |name| {
            Store::open_on(
                &root,
                name,
                Spec::default(),
                Arc::default(),
                None,
                Some(node.clone()),
            )
        };
        let mut feed = open("feed").await?;
        assert!(feed.transaction_order);
        let mut a = open("one").await?;
        let mut b = open("two").await?;
        let mut reference = open("reference").await?;
        for db in [&mut a, &mut b, &mut feed, &mut reference] {
            assert!(db.transaction_order);
            db.begin().await?;
        }
        for ts in 5..10 {
            for handle in 0..60 {
                for (t, db) in [(1, &mut a), (2, &mut feed), (3, &mut b)] {
                    let row = record(t, ts, handle);
                    db.committed(&row).await?;
                    reference.committed(&row).await?;
                }
            }
        }
        for db in [&mut a, &mut b, &mut feed, &mut reference] {
            db.finish().await?;
        }
        let ar = a.reader(4096).await?;
        let br = b.reader(4096).await?;
        for (reader, t) in [(&br, 3), (&ar, 1)] {
            for (start, through, consumed) in [(4, 6, 4), (5, 9, 6)] {
                let part = reader
                    .resolved_interval(&[span(t)], start, through, ())?
                    .unwrap();
                feed.attach_interval(part, consumed).await?;
            }
        }
        assert_eq!(
            feed.ordered_proof(4, 9, b"jobs")?,
            reference.ordered_proof(4, 9, b"jobs")?
        );
        assert_eq!(
            feed.transaction_size(6).await?,
            reference.transaction_size(6).await?
        );
        let mut page = feed.transaction_page(5, 9, &[]).await?;
        let mut rows = 0;
        while let Some(row) = page.last() {
            rows += page.len();
            page = feed.transaction_page(row.commit_ts, 9, &row.key).await?;
        }
        assert_eq!(rows, 900);
        assert!(!feed.retain_through(8)?);
        feed.acknowledge(8).await?;
        assert_eq!(feed.first(9).await?, Some(9));
        assert_eq!(feed.batch(9, &[], None).await?.len(), 180);
        feed.acknowledge(9).await?;
        assert_eq!(feed.first(9).await?, None);
        drop((feed, reference, ar, br, a, b, node));
        fs::remove_dir_all(root)?;
        Ok(())
    }

    #[test]
    fn managed_event_store_has_no_implicit_disk_cap_and_preserves_feed_limits() {
        let managed = Spec::managed();
        managed.validate().unwrap();
        assert_eq!(managed.memory_quota_bytes, 1 << 30);
        assert_eq!(managed.disk_budget(), u64::MAX);
        assert_eq!(managed.replay_budget(), 10 << 30);
        assert_eq!(managed.limited_by(&managed), managed);
        let old = Spec::default();
        assert_eq!(old.disk_budget(), 10 << 30);
        assert_eq!(old.limited_by(&managed), old);
        assert_eq!(managed.limited_by(&old), old);
        assert_eq!(
            serde_json::from_str::<Spec>(&serde_json::to_string(&managed).unwrap()).unwrap(),
            managed
        );
    }

    #[tokio::test]
    async fn physical_layout_preserves_cross_table_identity_and_replay() -> Result<()> {
        let root = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
        for txn in [false, true] {
            let mut store = open(&root, if txn { "tx" } else { "table" }).await?;
            if txn {
                store.use_transaction_order()?;
            }
            let insert = record(1, 20, 5);
            let mut delete = record(2, 20, 5);
            delete.op_type = 2;
            let earlier = record(2, 19, 5);
            for row in [&insert, &delete, &earlier] {
                store.committed(row).await?;
            }
            let rows = store.entries(vec![0]..vec![255], 10)?;
            assert_eq!(rows.len(), 3);
            let expected = if txn {
                [&earlier, &delete, &insert]
            } else {
                [&insert, &earlier, &delete]
            };
            for ((key, value), expected) in rows.iter().zip(expected) {
                assert_eq!(key.as_ref(), events::key(txn, expected));
                assert_eq!(store.decode_row(&value[8..])?, *expected);
            }
            let mut replacement = insert.clone();
            replacement.start_ts -= 1;
            replacement.old_value = vec![1];
            assert!(store.received(&replacement).await.is_err());
            store.committed(&replacement).await?;
            assert_eq!(store.usage.rows, 3);
            assert_eq!(store.batch_span(20, &[], &span(1)).await?, [replacement]);
            assert_eq!(store.batch_span(20, &[], &span(2)).await?, [delete]);
            store.acknowledge(19).await?;
            assert_eq!(store.first(20).await?, Some(20));
            store.acknowledge(20).await?;
            assert_eq!(store.usage.live, 0);
        }
        fs::remove_dir_all(root)?;
        Ok(())
    }

    #[cfg(not(feature = "sorter-btree"))]
    #[tokio::test]
    async fn split_span_pages_and_retirement_merge_all_shards() -> Result<()> {
        let root = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
        for txn in [false, true] {
            let node = Node::start_with_layout(&root, txn)?;
            let mut store = Store::open_on(
                &root,
                "split",
                Spec::default(),
                Arc::default(),
                None,
                Some(node),
            )
            .await?;
            let spans = (0..4)
                .map(|n| crate::source::Span {
                    table_id: 2,
                    start: crate::codec::comparable(&record(2, 42, n).key),
                    end: crate::codec::comparable(&record(2, 42, n + 1).key),
                })
                .collect::<Vec<_>>();
            store.bind_spans(Default::default(), spans.iter())?;
            let rows = (0..4)
                .map(|n| {
                    let mut row = record(2, 42, n);
                    row.value = vec![n as u8; 800];
                    row
                })
                .collect::<Vec<_>>();
            store.begin().await?;
            for row in rows.iter().rev() {
                store.committed(row).await?;
            }
            assert_eq!(store.transaction_size(42).await?.0, 4);
            store.finish().await?;
            let mut after = Vec::new();
            for row in &rows {
                let mut reader = store.reader(4096).await?;
                assert_eq!(
                    reader.batch(42, &after, None).await?,
                    std::slice::from_ref(row)
                );
                after.clone_from(&row.key);
            }
            if !txn {
                store.acknowledge_span(&spans[2], 42, |_| {}).await?;
                assert_eq!(store.transaction_size(42).await?.0, 3);
            }
            store.acknowledge(42).await?;
            assert_eq!(store.usage.live, 0);
            assert!(store.entries(vec![0]..vec![255], 1)?.is_empty());
        }
        fs::remove_dir_all(root)?;
        Ok(())
    }

    #[tokio::test]
    async fn table_merge_pages_wide_rows_at_the_same_commit_without_skips() -> Result<()> {
        let root = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
        let mut store = open(&root, "merge").await?;
        store.memory_budget(4096).await?;
        let rows = (1..=5)
            .map(|table| {
                let mut row = record(table, 42, 1);
                row.value = (0..800).map(|v| (v + table) as u8).collect();
                row
            })
            .collect::<Vec<_>>();
        store.begin().await?;
        for row in rows.iter().rev() {
            store.committed(row).await?;
        }
        assert_eq!(store.transaction_size(42).await?.0, rows.len());
        assert_eq!(store.batch(42, &[], None).await?, rows[..1]);
        store.finish().await?;
        let mut after = Vec::new();
        for expected in &rows {
            // Reopen the cursor to exercise an exact-key seek without a cached position.
            let mut reader = store.reader(4096).await?;
            assert_eq!(
                reader.batch(42, &after, None).await?,
                std::slice::from_ref(expected)
            );
            after.clone_from(&expected.key);
        }
        assert!(store.batch(42, &after, None).await?.is_empty());
        store.acknowledge_span(&span(3), 42, |_| {}).await?;
        assert_eq!(store.transaction_size(42).await?.0, 4);
        store.acknowledge(42).await?;
        assert_eq!(store.usage.live, 0);
        drop(store);
        fs::remove_dir_all(root)?;
        Ok(())
    }

    #[tokio::test]
    async fn replay_accounts_for_replaced_values_and_retires_plans_and_wide_rows() -> Result<()> {
        let root = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
        for txn in [false, true] {
            let mut store = open(&root, if txn { "tx" } else { "table" }).await?;
            if txn {
                store.use_transaction_order()?;
            }
            let mut row = record(1, 10, 1);
            store.committed(&row).await?;
            let original = store.usage.live;
            store.set_delivery_plan(&row, 1).await?;
            store.begin().await?;
            row.value = vec![42; 256 << 10];
            store.committed(&row).await?;
            assert_eq!(store.delivery_plan(&row).await?, None);
            store.committed(&row).await?;
            let pending = store.db.view(store.tx.as_mut())?;
            let (key, prefix, len) = store
                .db
                .range_with_len(&pending, vec![0]..vec![255], 49)?
                .next()
                .unwrap()?;
            assert_eq!(prefix.len(), 49);
            assert!(len > prefix.len());
            drop(pending);
            store.finish().await?;
            assert_eq!(store.usage.rows, 1);
            assert_eq!(store.usage.live, (key.len() + len + 32) as u64);
            row.value = vec![7; 64];
            store.committed(&row).await?;
            assert_eq!(store.usage.live, original);
            store.set_delivery_plan(&row, 2).await?;
            row.old_value = vec![42; 256 << 10];
            store.committed(&row).await?;
            assert_eq!(store.delivery_plan(&row).await?, None);
            assert_eq!(store.batch(10, &[], None).await?, [row]);
            store.acknowledge(10).await?;
            assert_eq!(store.usage.live, 0);
            assert!(store.entries(vec![0]..vec![255], 1)?.is_empty());
        }
        fs::remove_dir_all(root)?;
        Ok(())
    }

    #[test]
    fn span_candidates_keep_all_fragments_and_fall_back_for_control_keys() {
        use crate::source::Span;
        let key = record(4, 11, 7).key;
        let split = crate::codec::comparable(&key);
        let mut left = span(4);
        let mut right = left.clone();
        left.end.clone_from(&split);
        right.start = split;
        let ranges = [span(1), left, right, span(9)];
        let matching = Span::candidates(&ranges, &key, |s| s.table_id);
        assert_eq!(matching, &ranges[1..3]);
        assert!(!matching[0].contains(&key));
        assert!(matching[1].contains(&key));
        for id in [2, 5, 10] {
            assert!(Span::candidates(&ranges, &record(id, 11, 7).key, |s| s.table_id).is_empty());
        }
        assert_eq!(
            Span::candidates(&ranges, b"control", |s| s.table_id),
            &ranges
        );
    }

    #[tokio::test]
    async fn repeated_keys_only_block_overlap_across_the_actual_range_boundary() -> Result<()> {
        let root = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
        let mut store = open(&root, "cuts").await?;
        store.use_transaction_order()?;
        store.begin().await?;
        for (ts, key) in [
            (10, 1),
            (11, 2),
            (12, 1),
            (12, 2),
            (13, 3),
            (14, 4),
            (15, 5),
        ] {
            store.committed(&record(1, ts, key)).await?;
        }
        store.finish().await?;
        for (end, allowed) in [(10, false), (11, false), (12, true), (13, true)] {
            let (stamps, index) = store.transaction_window(9, 15, b"jobs", true)?;
            assert_eq!(stamps, [10, 11, 12, 13, 14, 15]);
            assert_eq!(index.unwrap().disjoint_tables([end, 15]).is_some(), allowed);
        }
        drop(store);
        fs::remove_dir_all(root)?;
        Ok(())
    }
}
