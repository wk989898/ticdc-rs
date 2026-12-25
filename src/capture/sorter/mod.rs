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
include!("inline_tests.rs");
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
    ts: u64,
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
                && self.allocated_bytes.saturating_add(pinned)
                    .saturating_add((written - self.written).saturating_mul(2)) >= quota)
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

pub struct Store {
    inputs: inputs::Inputs,
    input_plans: bool,
    // Writer-only hint. Raw producers never write delivery plans. Once a
    // plan is attempted, conservatively check for it through rollback/replay.
    may_have_plans: bool,
    dispatch: Option<Arc<DispatchView>>,
    plan_writer: bool,
    tx: Option<storage::Transaction>,
    db: Arc<storage::Database>,
    usage: storage::Usage,
    disk_sample: Option<DiskSample>,
    // Only the most recent commit can use the single-group duplicate fast path.
    latest_group: Option<(u64, Option<(u64, u8)>)>,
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

pub(crate) fn order_key(row: &EventRow) -> Vec<u8> {
    events::order(SORTER_TXN, row)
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
        let mut view = self.db.view(self.tx.as_mut())?;
        self.db.get(&mut view, key)
    }

    fn entries(
        &mut self,
        bounds: std::ops::Range<Vec<u8>>,
        limit: usize,
    ) -> Result<Vec<(storage::Slice, storage::Slice)>> {
        let mut view = self.db.view(self.tx.as_mut())?;
        let entries = self.db.range(&mut view, bounds)?;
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
            plan_writer: false,
            usage: Default::default(),
            disk_sample: None,
            latest_group: None,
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
            plan_writer: false,
            usage: Default::default(),
            disk_sample: None,
            latest_group: None,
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

    pub async fn prewrite(&mut self, region: u64, row: &EventRow) -> Result<()> {
        ensure!(!self.read_only, "attempt to write a read-only source cache");
        let key = Self::region_key(Index::Prewrite, region, row);
        let old = self.get(&key)?;
        if let Some(old) = &old {
            let prewrite = self.decode_row(old).context("corrupt cached prewrite")?;
            if row.generation < prewrite.generation
                || row.value.is_empty() && (!prewrite.value.is_empty() || row.old_value.is_empty())
            {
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
        self.plan_writer = true;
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
        if let Some(saved) = self
            .delivery_page
            .as_ref()
            .filter(|page| page.ts == row.commit_ts && self.can_reuse_delivery_page())
            .and_then(|page| page.decisions.get(row.key.as_slice()))
        {
            return Ok(*saved);
        }
        #[cfg(test)]
        {
            self.delivery_lookups += 1;
        }
        let key = Self::row_key(Index::Delivery, row.commit_ts, &row.key);
        if let Some(local) = &self.dispatch {
            let db = &local.plans;
            return Ok(db
                .get(&mut db.view(None)?, &key)?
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
            ensure!(self.plan_writer, "dispatcher plans are read-only");
            let db = &local.plans;
            let mut tx = db.begin(self.usage)?;
            for &(row, plan) in plans {
                let key = Self::row_key(Index::Delivery, row.commit_ts, &row.key);
                db.put(&mut tx, key, vec![plan], self.spec.disk_budget())?;
            }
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
        if let Some(saved) = self
            .delivery_page
            .as_mut()
            .filter(|page| page.ts == row.commit_ts)
            .and_then(|page| page.decisions.get_mut(row.key.as_slice()))
        {
            *saved = Some(plan);
        }
    }

    async fn write_pending(&mut self, row: &EventRow, replacing: bool) -> Result<()> {
        let encoded = self.encode_row(row).await?;
        self.write_encoded_pending(row, replacing, encoded).await
    }

    async fn write_encoded_pending(
        &mut self,
        row: &EventRow,
        replacing: bool,
        encoded: row_storage::Encoded,
    ) -> Result<()> {
        self.delivery_page = None;
        let ts = row.commit_ts;
        // A replay can insert an older row after the previous cleanup.
        self.cleaned_before = self.cleaned_before.min(ts);
        self.cursor = None;
        let txn = self.transaction_order;
        if !txn {
            let id = events::table(&row.key);
            if !self.db.tables.read().unwrap().contains(&id) {
                self.db.tables.write().unwrap().insert(id);
            }
        }
        let key = events::key(txn, row);
        let group = (row.start_ts, events::operation(row));
        let old = match self.latest_group {
            Some((max, sole)) if ts <= max => {
                if ts == max && sole == Some(group) {
                    self.get(&key)?.map(|v| (key.clone(), v))
                } else {
                    if ts == max {
                        self.latest_group = Some((ts, None));
                    }
                    events::lookup(
                        &self.db,
                        &mut self.db.view(self.tx.as_mut())?,
                        txn,
                        ts,
                        &row.key,
                    )?
                }
            }
            _ => {
                self.latest_group = Some((ts, Some(group)));
                None
            }
        };
        if !replacing && old.is_some() {
            return Err(failure(
                "duplicate (commit TSO, record key) in dispatcher stream",
            ));
        }
        let size = encoded
            .logical_size
            .map_or(encoded.bytes.len() as u64, |n| n as u64);
        let mut value = Vec::with_capacity(8 + encoded.bytes.len());
        value.extend_from_slice(&size.to_be_bytes());
        value.extend_from_slice(&encoded.bytes);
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

    pub async fn commit(&mut self, region: u64, mut row: EventRow) -> Result<Option<EventRow>> {
        let key = Self::region_key(Index::Prewrite, region, &row);
        if let Some(raw) = self.get(&key)? {
            let prewrite = self.decode_row(&raw).context("corrupt cached prewrite")?;
            row.value = prewrite.value;
            row.old_value = prewrite.old_value;
            self.mutate(|db, tx, _| Self::remove_raw(db, tx, key, Some(&raw))).await?;
            return Ok(Some(row));
        }
        ensure!(
            self.get(&Self::region_key(Index::Scanned, region, &row))?
                .is_some(),
            "commit without prewrite after initialization"
        );
        Ok(None)
    }

    pub async fn rollback(&mut self, region: u64, row: &EventRow) -> Result<()> {
        let key = Self::region_key(Index::Prewrite, region, row);
        let raw = self.get(&key)?;
        self.mutate(|db, tx, _| Self::remove_raw(db, tx, key, raw.as_deref())).await
    }

    pub async fn remember(&mut self, table: &str, region: u64, row: &EventRow) -> Result<()> {
        let index = match table {
            "commits" => Index::Commit,
            "scanned" => Index::Scanned,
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
        self.mutate(|db, tx, budget| db.put(tx, key, vec![], budget)).await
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
        while let Some((key, raw)) = self
            .entries(prefix.clone()..storage::end(prefix.clone()), 1)?
            .pop()
        {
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
        loop {
            let entries = self.entries(prefix.clone()..storage::end(prefix.clone()), 256)?;
            if entries.is_empty() {
                break;
            }
            for (key, _) in entries {
                let prewrite = storage::key(Index::Prewrite, &[&key[1..]]);
                let raw = self.get(&prewrite)?;
                self.mutate(|db, tx, _| {
                    Self::remove_raw(db, tx, prewrite, raw.as_deref())?;
                    db.remove(tx, key.to_vec())
                })
                    .await?;
            }
        }
        self.clear_index(storage::key(Index::Scanned, &[&region.to_be_bytes()]), false)
            .await?;
        Ok(true)
    }

    async fn clear_index(&mut self, prefix: Vec<u8>, raw: bool) -> Result<()> {
        loop {
            let entries = self.entries(
                prefix.clone()..storage::end(prefix.clone()),
                if raw { 1 } else { 256 },
            )?;
            if entries.is_empty() {
                return Ok(());
            }
            self.mutate(|db, tx, _| {
                for (key, value) in entries {
                    Self::remove_raw(db, tx, key.to_vec(), raw.then_some(value.as_ref()))?;
                }
                Ok(())
            })
                .await?;
        }
    }

    pub async fn restart_region(&mut self, region: u64) -> Result<()> {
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
        let view = self.db.view(self.tx.as_mut())?;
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
            let view = self.db.view(self.tx.as_mut())?;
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
            let view = self.db.view(self.tx.as_mut())?;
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
            let mut view = self.db.view(self.tx.as_mut())?;
            let bounds = Scan::new(self.transaction_order, checkpoint + 1, end);
            let mut digest = Sha256::new();
            let mut rows = 0;
            for item in self.inputs.range(&self.db, &mut view, bounds)? {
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
    /// go through catalog processing, even if it also has ordinary rows.
    /// A single oversized transaction still travels whole in paged frames.
    pub(crate) fn ordered_end(
        &mut self,
        first: u64,
        upper: u64,
        jobs: Option<&[u8]>,
    ) -> Result<u64> {
        let budget = (self.spec.batch_bytes() as u64).min(self.spec.disk_budget() / 8);
        storage::blocking(|| {
            let mut view = self.db.view(self.tx.as_mut())?;
            let mut end = first;
            let mut previous = first;
            let mut start = None;
            let mut bytes = 0u64;
            let mut commits = 1;
            for entry in self.inputs.range(
                &self.db,
                &mut view,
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

    pub(crate) async fn transaction_size(&mut self, ts: u64) -> Result<(usize, usize)> {
        storage::blocking(|| {
            let mut view = self.db.view(self.tx.as_mut())?;
            let mut count = 0;
            let mut bytes = 0;
            for entry in self.inputs.range(
                &self.db,
                &mut view,
                Scan::new(self.transaction_order, ts, ts),
            )? {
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
            let mut view = self.db.view(self.tx.as_mut())?;
            for entry in self.inputs.range(
                &self.db,
                &mut view,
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
        self.batch_range(ts, ts, after, prefix, None).await
    }

    pub(crate) async fn batch_span(
        &mut self,
        ts: u64,
        after: &[u8],
        span: &crate::source::Span,
    ) -> Result<Vec<EventRow>> {
        self.batch_range(ts, ts, after, None, Some(span)).await
    }

    /// A frame may cross commit boundaries. The receiver still checks each
    /// (commit TSO, start TSO) and commits each source transaction separately.
    pub(crate) async fn transaction_page(
        &mut self,
        ts: u64,
        upper: u64,
        after: &[u8],
    ) -> Result<Vec<EventRow>> {
        ensure!(
            self.transaction_order && self.selection.is_none() && ts <= upper,
            "invalid transaction sorter window"
        );
        self.batch_range(ts, upper, after, None, None).await
    }

    async fn batch_range(
        &mut self,
        ts: u64,
        upper: u64,
        after: &[u8],
        prefix: Option<&[u8]>,
        span: Option<&crate::source::Span>,
    ) -> Result<Vec<EventRow>> {
        let started = Instant::now();
        let result = self.read_batch(ts, upper, after, prefix, span).await;
        if let Ok((_, bytes)) = &result {
            if self._files.event_store_usage.get().is_some() {
                let metrics = &*crate::ticdc_metrics::CAPTURE;
                metrics.store_reads.inc();
                metrics.store_read_bytes.with_label_values(&["scanned"]).inc_by(*bytes as u64);
                metrics.store_read_time.with_label_values(&["batch"]).observe(started.elapsed().as_secs_f64());
            }
        }
        self.stats.telemetry.record(
            "sorter_read",
            started.elapsed(),
            result.is_ok(),
            result.as_ref().map_or(0, |(rows, _)| rows.len() as u64),
            result.as_ref().map_or(0, |(_, bytes)| *bytes as u64),
        );
        result.map(|(rows, _)| rows)
    }

    async fn read_batch(
        &mut self,
        ts: u64,
        upper: u64,
        after: &[u8],
        prefix: Option<&[u8]>,
        span: Option<&crate::source::Span>,
    ) -> Result<(Vec<EventRow>, usize)> {
        self.delivery_page = None;
        let reuse = ts == upper && self.can_reuse_delivery_page();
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
                            &mut self.db.view(self.tx.as_mut())?,
                            self.transaction_order,
                            ts,
                            after,
                        )?
                        .context("source cache scan cursor is absent")?
                        .0;
                        &cursor
                    }
                },
            );
        }
        let mut page = reuse.then(|| DeliveryPage {
            ts,
            decisions: BTreeMap::new(),
        });
        let selected = storage::blocking(|| -> Result<_> {
            let view = self.db.view(self.tx.as_mut())?;
            let mut entries = Vec::new();
            let mut bytes = 0usize;
            for pair in self.inputs.range(&self.db, &view, scan)? {
                let (event, owner) = pair?;
                let key = event.raw();
                if self.dispatch.as_ref().is_some_and(|v| !v.includes(key))
                    || prefix.is_some_and(|p| !key.starts_with(p))
                    || span.is_some_and(|s| !s.contains(key))
                {
                    continue;
                }
                let size = usize::try_from(event.size)?;
                if !entries.is_empty() && bytes.saturating_add(size) > budget {
                    break;
                }
                bytes += size;
                entries.push((event, owner));
                if entries.len() == 256 || bytes >= budget {
                    break;
                }
            }
            if bytes > budget {
                page = None;
            }
            if let Some(page) = &mut page {
                let mut view = view;
                for (e, _) in &entries {
                    let decision = self
                        .db
                        .get(&mut view, &Self::row_key(Index::Delivery, e.ts, e.raw()))?;
                    page.decisions
                        .insert(e.raw().to_vec(), decision.and_then(|v| v.first().copied()));
                }
            }
            Ok(entries)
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
                plaintext = session.open(&raw)?;
                plaintext.as_slice()
            } else {
                raw.as_ref()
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
        Ok((rows, bytes))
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
                let rows = storage::blocking(|| -> Result<_> {
                    let view = self.db.view(self.tx.as_mut())?;
                    let mut rows = Vec::new();
                    for pair in self.db.range_with_len(
                        &view,
                        bounds.clone(),
                        8 + payloads::REFERENCE_KEY_END,
                    )? {
                        let (key, value, physical_len) = pair?;
                        let event = Event::parse(scan.txn, key, value)?;
                        if span.is_some_and(|s| !s.contains(event.raw())) {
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
                    Ok(rows)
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
                #[cfg(not(feature = "sorter-btree"))]
                let retirement = (span.is_none() && self.tx.is_none() && count > 1)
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
            self.stats.telemetry.record("sorter_retire", started.elapsed(), true, retired, 0);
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
            self.stats.telemetry.record("sorter_retire", started.elapsed(), true, retired_rows, 0);
        }
        self.refresh().await
    }

    pub(crate) async fn reset_heads(&mut self) -> Result<()> {
        self.clear_index(storage::key(Index::Head, &[]), false).await?;
        self.clear_index(storage::key(Index::HeadTime, &[]), false).await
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
                        .get(&mut db.view(Some(tx))?, &head)?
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
        self.tx = Some(self.db.begin(self.usage)?);
        Ok(())
    }

    pub async fn finish(&mut self) -> Result<()> {
        let tx = self.tx.take().context("no active source sorter batch")?;
        let started = Instant::now();
        let committed = self.db.commit(tx).await;
        let bytes = committed.as_ref().map_or(0, |usage| usage.written.saturating_sub(self.usage.written));
        if committed.is_ok() && self._files.event_store_usage.get().is_some() {
            let metrics = &*crate::ticdc_metrics::CAPTURE;
            metrics.store_writes.inc();
            metrics.store_write_bytes.inc_by(bytes);
            metrics.store_write_time.observe(started.elapsed().as_secs_f64());
            metrics.store_write_size.observe(bytes as f64);
        }
        self.stats.telemetry.record("sorter_write", started.elapsed(), committed.is_ok(), 0, bytes);
        self.usage = committed?;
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
include!("inline_tests_2.rs");


#[cfg(test)]
mod tests;

#[cfg(test)]
mod row_storage_test;

#[cfg(test)]
mod payload_budget_test;

#[cfg(test)]
mod payload_integrity_test;

#[cfg(test)]
mod resident_budget_test;

#[cfg(test)]
mod presence_tests;

#[cfg(test)]
mod transaction_tests;
