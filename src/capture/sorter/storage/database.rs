//! A capture owns a disposable event store. Each live writer owns a distinct
//! key prefix until the last reader releases it. The engine never exposes
//! physical keys to the sorter, including cursors and range tombstones.
use super::{backend, failure, Memory, Routing, Slice, Transaction, Usage};
use anyhow::Result;
use std::{
    cmp::Ordering,
    collections::{BTreeMap, HashSet},
    ops::Range,
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicU64, Ordering::Relaxed},
        Arc, Mutex,
    },
};

pub(crate) struct Node {
    pub(in crate::sorter) transaction_order: bool,
    engine: backend::Engine,
    schema: std::sync::OnceLock<backend::Engine>,
    next: AtomicU64,
    writers: Mutex<HashSet<PathBuf>>,
    live: AtomicU64,
    active: AtomicU64,
    spills: AtomicU64,
    local_reads: AtomicU64,
    borrowed_rows: AtomicU64,
    borrowed_bytes: AtomicU64,
    pub(crate) readers: crate::source::remote::local::Registry,
}

impl Node {
    fn open(path: &Path, memory: Memory, transaction_order: bool) -> Result<Arc<Self>> {
        Ok(Arc::new(Self {
            transaction_order,
            engine: backend::Engine::open(path, memory)?,
            schema: Default::default(),
            next: AtomicU64::new(1),
            writers: Mutex::default(),
            live: AtomicU64::new(0),
            active: AtomicU64::new(0),
            spills: AtomicU64::new(0),
            local_reads: AtomicU64::new(0),
            borrowed_rows: AtomicU64::new(0),
            borrowed_bytes: AtomicU64::new(0),
            readers: Default::default(),
        }))
    }

    /// The capture holds its data-directory lock. A fresh session prevents
    /// a crashed writer's unconfirmed rows from being mistaken for new data.
    pub(crate) fn start(root: &Path) -> Result<Arc<Self>> {
        Self::start_with_layout(root, crate::sorter::SORTER_TXN)
    }

    pub(in crate::sorter) fn start_with_layout(
        root: &Path,
        transaction_order: bool,
    ) -> Result<Arc<Self>> {
        use std::fs;
        fs::create_dir_all(root)?;
        for entry in fs::read_dir(root)? {
            let entry = entry?;
            if entry.file_name().to_string_lossy().starts_with("session-") {
                anyhow::ensure!(entry.file_type()?.is_dir(), "invalid node sorter session");
                fs::remove_dir_all(entry.path())?;
            }
        }
        let path = root.join(format!("session-{}", uuid::Uuid::new_v4()));
        fs::create_dir(&path)?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(&path, fs::Permissions::from_mode(0o700))?;
        }
        Self::open(&path, Memory::Capture, transaction_order)
    }

    // This DB outlives sorter sessions. Its entries are immutable and
    // recoverable by digest from the shared schema history.
    pub(crate) fn open_schema(&self, path: &Path) -> Result<()> {
        std::fs::create_dir_all(path)?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o700))?;
        }
        self.schema
            .set(backend::Engine::open(path, Memory::Standalone(64 << 20))?)
            .map_err(|_| anyhow::anyhow!("schema store already opened"))
    }

    pub(crate) fn schema_get(&self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        let Some(engine) = self.schema.get() else {
            return Ok(None);
        };
        Ok(backend::Engine::get(&engine.view()?, key, &Routing::default())?.map(Vec::from))
    }

    pub(crate) fn schema_write(&self, key: Vec<u8>, data: Option<Vec<u8>>) -> Result<()> {
        let Some(engine) = self.schema.get() else {
            return Ok(());
        };
        let mut batch = WriteTransaction::default();
        batch.changes.insert(key, data.map(Vec::into_boxed_slice));
        engine.write_schema(batch)
    }

    pub(crate) fn snapshot(&self) -> serde_json::Value {
        serde_json::json!({
            "backend": if cfg!(feature="sorter-btree") {"redb"} else {"rocksdb"},
            "sorter_txn": self.transaction_order,
            "db_count": self.engine.shard_count(),
            "active_namespaces": self.active.load(Relaxed),
            "live_bytes": self.live.load(Relaxed),
            "spill_bytes": self.spills.load(Relaxed),
            "local_dispatches": self.local_reads.load(Relaxed),
            "local_source_rows": self.borrowed_rows.load(Relaxed),
            "local_source_bytes": self.borrowed_bytes.load(Relaxed),
        })
    }

    pub(in crate::sorter) fn borrowed(&self, rows: u64, bytes: u64) {
        self.borrowed_rows.fetch_add(rows, Relaxed);
        self.borrowed_bytes.fetch_add(bytes, Relaxed);
    }

    pub(in crate::sorter) fn local_dispatch(&self) {
        self.local_reads.fetch_add(1, Relaxed);
    }

    pub(in crate::sorter) fn charge_spill(&self, bytes: u64) -> Result<()> {
        self.reserve(bytes)?;
        self.spills.fetch_add(bytes, Relaxed);
        Ok(())
    }

    pub(in crate::sorter) fn release_spill(&self, bytes: u64) {
        self.spills.fetch_sub(bytes, Relaxed);
        self.live.fetch_sub(bytes, Relaxed);
    }

    fn reserve(&self, size: u64) -> Result<()> {
        self.live
            .fetch_update(Relaxed, Relaxed, |used| used.checked_add(size))
            .map_err(|_| failure("event store size overflow"))?;
        Ok(())
    }
}

pub(in crate::sorter) struct Database {
    node: Arc<Node>,
    prefix: [u8; 8],
    route: Routing,
    // A failed shard can leave a partial physical batch. Fence this namespace
    // until the last reader drops it and recovery allocates a fresh prefix.
    failed: std::sync::RwLock<bool>,
    pub(in crate::sorter) tables: std::sync::RwLock<std::collections::BTreeSet<u64>>,
    live: AtomicU64,
    shared: bool,
    writer: Option<PathBuf>,
}

impl Drop for Database {
    fn drop(&mut self) {
        if let Some(writer) = &self.writer {
            self.node.writers.lock().unwrap().remove(writer);
        }
        self.node.active.fetch_sub(1, Relaxed);
        if self.shared && (*self.live.get_mut() != 0 || *self.failed.get_mut().unwrap()) {
            // No other writer can use this prefix, even if cleanup fails.
            let mut tx = WriteTransaction::default();
            tx.retirement
                .push(self.prefix.to_vec()..super::end(self.prefix.to_vec()));
            if let Err(error) = self.node.engine.write(tx, &self.route) {
                log::error!("cannot retire node sorter namespace: {error:#}");
                return;
            }
            self.node.live.fetch_sub(*self.live.get_mut(), Relaxed);
        }
    }
}

#[derive(Default)]
pub(super) struct WriteTransaction {
    pub(super) changes: BTreeMap<Vec<u8>, Option<Slice>>,
    pub(super) retirement: Vec<Range<Vec<u8>>>,
}

pub(in crate::sorter) struct View<'a> {
    snapshot: backend::View<'a>,
    pending: Option<&'a WriteTransaction>,
}

impl Database {
    pub(in crate::sorter) fn open(path: &Path, memory: u64) -> Result<Self> {
        let mut db = Self::attach(Node::open(path, Memory::Standalone(memory), false)?)?;
        db.shared = false;
        Ok(db)
    }

    pub(in crate::sorter) fn writer(node: Arc<Node>, name: PathBuf) -> Result<Self> {
        let mut db = Self::attach(node)?;
        if !db.node.writers.lock().unwrap().insert(name.clone()) {
            return Err(failure("another worker owns the sorter for this feed"));
        }
        db.writer = Some(name);
        Ok(db)
    }

    pub(in crate::sorter) fn attach(node: Arc<Node>) -> Result<Self> {
        let id = node
            .next
            .fetch_update(Relaxed, Relaxed, |n| n.checked_add(1))
            .map_err(|_| failure("node sorter namespace exhausted"))?;
        node.active.fetch_add(1, Relaxed);
        Ok(Self {
            #[cfg(not(feature = "sorter-btree"))]
            route: Routing::new(node.transaction_order),
            #[cfg(feature = "sorter-btree")]
            route: Routing,
            failed: Default::default(),
            node,
            prefix: id.to_be_bytes(),
            tables: Default::default(),
            live: AtomicU64::new(0),
            shared: true,
            writer: None,
        })
    }

    pub(in crate::sorter) fn node(&self) -> Option<&Arc<Node>> {
        self.shared.then_some(&self.node)
    }

    #[cfg(not(feature = "sorter-btree"))]
    pub(in crate::sorter) fn bind_spans<'a>(
        &mut self,
        codec: crate::keyspace::Codec,
        spans: impl Iterator<Item = &'a crate::source::Span>,
    ) -> Result<()> {
        self.route.bind(codec, spans)
    }

    fn readable(&self) -> Result<std::sync::RwLockReadGuard<'_, bool>> {
        let guard = self.failed.read().unwrap();
        if *guard {
            return Err(failure(
                "incomplete event store write, rebuild sorter namespace",
            ));
        }
        Ok(guard)
    }

    fn key(&self, key: &[u8]) -> Vec<u8> {
        [self.prefix.as_slice(), key].concat()
    }

    #[cfg(all(feature = "failpoints", not(feature = "sorter-btree")))]
    pub(in crate::sorter) fn flush_for_inspection(&self) -> Result<()> {
        self.node.engine.flush_for_inspection()
    }

    pub(in crate::sorter) fn begin(&self, usage: Usage) -> Result<Transaction> {
        Ok(Transaction {
            recent: Default::default(),
            tx: WriteTransaction::default(),
            usage,
        })
    }

    pub(in crate::sorter) async fn commit(&self, transaction: Transaction) -> Result<Usage> {
        // Each namespace has exactly one writer. Reserve before the physical
        // write, and only release space after the batch is committed.
        let mut failed = self.failed.write().unwrap();
        if *failed {
            return Err(failure("cannot commit to a failed sorter namespace"));
        }
        let old = self.live.load(Relaxed);
        let new = transaction.usage.live;
        let growth = new.saturating_sub(old);
        if growth > 0 {
            self.node.reserve(growth)?;
        }
        if let Err(err) = self.node.engine.write(transaction.tx, &self.route) {
            *failed = true;
            self.node.live.fetch_sub(growth, Relaxed);
            return Err(err);
        }
        self.node.live.fetch_sub(old.saturating_sub(new), Relaxed);
        self.live.store(new, Relaxed);
        Ok(transaction.usage)
    }

    pub(in crate::sorter) fn view<'a>(
        &'a self,
        transaction: Option<&'a mut Transaction>,
    ) -> Result<View<'a>> {
        let _guard = self.readable()?;
        Ok(View {
            snapshot: self.node.engine.view()?,
            pending: transaction.map(|tx| &tx.tx),
        })
    }

    // Local intervals borrow other namespaces on the same capture. Exclude
    // commits only while taking the shared snapshot, never during iteration.
    pub(in crate::sorter) fn view_with_sources<'a>(
        &'a self,
        transaction: Option<&'a mut Transaction>,
        sources: impl Iterator<Item = &'a Database>,
    ) -> Result<View<'a>> {
        let mut owners = sources.collect::<Vec<_>>();
        owners.sort_unstable_by_key(|db| db.prefix);
        owners.dedup_by_key(|db| db.prefix);
        let _guards = owners
            .into_iter()
            .filter(|db| db.prefix != self.prefix)
            .map(Self::readable)
            .collect::<Result<Vec<_>>>()?;
        self.view(transaction)
    }

    pub(in crate::sorter) fn get(&self, view: &View<'_>, key: &[u8]) -> Result<Option<Slice>> {
        let key = self.key(key);
        if let Some(value) = view.pending.and_then(|tx| tx.changes.get(&key)) {
            return Ok(value.clone());
        }
        backend::Engine::get(&view.snapshot, &key, &self.route)
    }

    pub(in crate::sorter) fn range<'a>(
        &'a self,
        view: &'a View<'_>,
        bounds: Range<Vec<u8>>,
    ) -> Result<impl Iterator<Item = Result<(Slice, Slice)>> + 'a> {
        self.projected_range(view, bounds, usize::MAX)
    }

    // Commit scans only need the logical length. Copy at most the requested
    // prefix, including for uncommitted records in the write overlay.
    pub(in crate::sorter) fn projected_range<'a>(
        &'a self,
        view: &'a View<'_>,
        bounds: Range<Vec<u8>>,
        value_limit: usize,
    ) -> Result<impl Iterator<Item = Result<(Slice, Slice)>> + 'a> {
        Ok(self
            .range_with_len(view, bounds, value_limit)?
            .map(|item| item.map(|(key, value, _)| (key, value))))
    }

    // Retirement needs the physical size for quota accounting even when
    // only a payload reference header is copied from the iterator.
    pub(in crate::sorter) fn range_with_len<'a>(
        &'a self,
        view: &'a View<'_>,
        bounds: Range<Vec<u8>>,
        value_limit: usize,
    ) -> Result<impl Iterator<Item = Result<(Slice, Slice, usize)>> + 'a> {
        let (committed, pending) = if bounds.is_empty() {
            (None, None)
        } else {
            let bounds = self.key(&bounds.start)..self.key(&bounds.end);
            let committed = backend::Engine::range(
                &view.snapshot,
                bounds.clone(),
                value_limit,
                self.prefix,
                &self.route,
            )?;
            (
                Some(committed),
                view.pending.map(|tx| tx.changes.range(bounds)),
            )
        };
        let mut committed = committed.into_iter().flatten().peekable();
        let mut pending = pending.into_iter().flatten().peekable();
        Ok(std::iter::from_fn(move || loop {
            // Both bounds have this namespace, so pending keys necessarily
            // have the same prefix. Compare without copying the physical key.
            match (committed.peek(), pending.peek()) {
                (Some(Err(_)), _) | (_, None) => return committed.next(),
                (Some(Ok((stored, _, _))), Some((key, _))) => {
                    match stored.as_ref().cmp(&key[self.prefix.len()..]) {
                        Ordering::Less => return committed.next(),
                        Ordering::Equal => {
                            committed.next();
                        }
                        Ordering::Greater => {}
                    }
                }
                (None, Some(_)) => {}
            }
            if let Some((key, Some(value))) = pending.next() {
                return Some(Ok((
                    key[self.prefix.len()..].into(),
                    value[..value.len().min(value_limit)].into(),
                    value.len(),
                )));
            }
        }))
    }

    pub(in crate::sorter) fn pending_value(&self, tx: &Transaction, key: &[u8]) -> Option<Slice> {
        tx.tx.changes.get(&self.key(key)).and_then(Clone::clone)
    }

    // Only the current frame's owned buffer may be edited in place. A
    // fixed-length slice preserves the quota charged by the original put.
    pub(in crate::sorter) fn pending_value_mut<'a>(
        &self,
        tx: &'a mut Transaction,
        key: &[u8],
    ) -> Option<&'a mut [u8]> {
        tx.tx.changes.get_mut(&self.key(key))?.as_deref_mut()
    }

    pub(in crate::sorter) fn pending_prefix(&self, tx: &Transaction, prefix: &[u8]) -> bool {
        let key = self.key(prefix);
        tx.tx
            .changes
            .range::<[u8], _>((
                std::ops::Bound::Included(key.as_slice()),
                std::ops::Bound::Unbounded,
            ))
            .next()
            .is_some_and(|(k, _)| k.starts_with(&key))
    }

    // A delivery decision needs proof of presence, never a copy of a
    // potentially large encoded row.
    pub(in crate::sorter) fn contains(
        &self,
        transaction: Option<&Transaction>,
        key: &[u8],
    ) -> Result<bool> {
        let physical = self.key(key);
        if let Some(value) = transaction.and_then(|tx| tx.tx.changes.get(&physical)) {
            return Ok(value.is_some());
        }
        let _guard = self.readable()?;
        Ok(self
            .node
            .engine
            .value_len(&physical, &self.route)?
            .is_some())
    }

    pub(in crate::sorter) fn value_len(
        &self,
        transaction: &Transaction,
        key: &[u8],
    ) -> Result<Option<usize>> {
        self.physical_len(transaction, &self.key(key))
    }

    fn physical_len(&self, transaction: &Transaction, key: &[u8]) -> Result<Option<usize>> {
        if let Some(value) = transaction.tx.changes.get(key) {
            return Ok(value.as_ref().map(|value| value.len()));
        }
        let _guard = self.readable()?;
        self.node.engine.value_len(key, &self.route)
    }

    pub(in crate::sorter) fn put(
        &self,
        transaction: &mut Transaction,
        key: Vec<u8>,
        value: Vec<u8>,
        budget: u64,
    ) -> Result<()> {
        let physical = self.key(&key);
        let old_len = self
            .physical_len(transaction, &physical)?
            .map(|len| len as u64);
        transaction
            .usage
            .put(&key, old_len, value.len() as u64, budget)?;
        transaction
            .tx
            .changes
            .insert(physical, Some(value.into_boxed_slice()));
        Ok(())
    }

    // The single writer already resolved this key against its write overlay
    // and the database. None means verified absent, not an unknown length.
    pub(in crate::sorter) fn put_known(
        &self,
        transaction: &mut Transaction,
        key: &[u8],
        old_len: Option<usize>,
        value: Vec<u8>,
        budget: u64,
    ) -> Result<()> {
        transaction
            .usage
            .put(key, old_len.map(|n| n as u64), value.len() as u64, budget)?;
        transaction
            .tx
            .changes
            .insert(self.key(key), Some(value.into_boxed_slice()));
        Ok(())
    }

    pub(in crate::sorter) fn remove(
        &self,
        transaction: &mut Transaction,
        key: Vec<u8>,
    ) -> Result<()> {
        if let Some(len) = self.value_len(transaction, &key)? {
            self.remove_known(transaction, key, len)?;
        }
        Ok(())
    }

    pub(in crate::sorter) fn remove_known(
        &self,
        transaction: &mut Transaction,
        key: Vec<u8>,
        value_len: usize,
    ) -> Result<()> {
        transaction.usage.remove(&key, value_len as u64);
        transaction.tx.changes.insert(self.key(&key), None);
        Ok(())
    }

    // Called as the last operation of a self-contained retirement transaction.
    // Reads in a caller-owned transaction use point deletions in the overlay.
    #[cfg(not(feature = "sorter-btree"))]
    pub(in crate::sorter) fn retire_range(
        &self,
        transaction: &mut Transaction,
        range: Range<Vec<u8>>,
    ) {
        transaction
            .tx
            .retirement
            .push(self.key(&range.start)..self.key(&range.end));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn scan(db: &Database, view: &mut View<'_>) -> Vec<(Slice, Slice)> {
        db.range(view, b"b".to_vec()..b"f".to_vec())
            .unwrap()
            .collect::<Result<_>>()
            .unwrap()
    }

    #[tokio::test]
    async fn transaction_overlay_preserves_order_and_committed_snapshots() {
        let path = std::env::temp_dir().join(format!("sorter-storage-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir(&path).unwrap();
        let db = Database::open(&path, 4 << 20).unwrap();
        let budget = 16 << 20;

        let mut tx = db.begin(Usage::default()).unwrap();
        for key in [b"b", b"d", b"f"] {
            db.put(&mut tx, key.to_vec(), key.to_vec(), budget).unwrap();
        }
        let usage = db.commit(tx).await.unwrap();
        let mut previous = db.view(None).unwrap();
        let mut tx = db.begin(usage).unwrap();
        db.remove(&mut tx, b"b".to_vec()).unwrap();
        for (key, value) in [(b"c", b"c"), (b"d", b"x"), (b"e", b"e")] {
            db.put(&mut tx, key.to_vec(), value.to_vec(), budget)
                .unwrap();
        }
        let old: Vec<(Slice, Slice)> = vec![
            (b"b".as_slice().into(), b"b".as_slice().into()),
            (b"d".as_slice().into(), b"d".as_slice().into()),
        ];
        let new: Vec<(Slice, Slice)> = vec![
            (b"c".as_slice().into(), b"c".as_slice().into()),
            (b"d".as_slice().into(), b"x".as_slice().into()),
            (b"e".as_slice().into(), b"e".as_slice().into()),
        ];
        {
            let mut pending = db.view(Some(&mut tx)).unwrap();
            assert_eq!(db.get(&mut pending, b"b").unwrap(), None);
            assert_eq!(
                db.get(&mut pending, b"d").unwrap().as_deref(),
                Some(b"x".as_slice())
            );
            assert_eq!(scan(&db, &mut pending), new);
            assert_eq!(scan(&db, &mut db.view(None).unwrap()), old);
        }
        let usage = db.commit(tx).await.unwrap();
        assert_eq!(scan(&db, &mut previous), old);
        assert_eq!(scan(&db, &mut db.view(None).unwrap()), new);

        let mut discarded = db.begin(usage).unwrap();
        db.remove(&mut discarded, b"e".to_vec()).unwrap();
        drop(discarded);
        assert_eq!(scan(&db, &mut db.view(None).unwrap()), new);
        drop(previous);
        drop(db);
        std::fs::remove_dir_all(path).unwrap();
    }

    #[cfg(not(feature = "sorter-btree"))]
    #[tokio::test]
    async fn capture_shards_publish_snapshots_and_fence_partial_writes() -> Result<()> {
        use crate::sorter::{events, EventRow};
        let root = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
        for txn in [false, true] {
            let node = Node::start_with_layout(&root, txn)?;
            let db = Database::attach(node.clone())?;
            let peer = Database::attach(node.clone())?;
            assert_eq!(node.snapshot()["db_count"], 4);
            let path = std::fs::read_dir(&root)?
                .next()
                .unwrap()?
                .path()
                .join("rocksdb");
            let mut tx = db.begin(Usage::default())?;
            let mut keys = Vec::new();
            // Expected slots from native HashTableSpan on physical tables 1..4.
            for (id, slot) in (1u64..=4).zip([1, 3, 2, 0]) {
                assert!(path.join(format!("{slot:04}/CURRENT")).is_file());
                let mut raw = vec![b't'];
                raw.extend_from_slice(&(id ^ (1 << 63)).to_be_bytes());
                raw.extend_from_slice(b"_r00000000");
                let key = events::key(
                    txn,
                    &EventRow {
                        key: raw,
                        commit_ts: 3,
                        start_ts: 2,
                        ..Default::default()
                    },
                );
                assert_eq!(db.route.point(&db.key(&key)), slot);
                db.put(&mut tx, key.clone(), vec![id as u8; 80], 4096)?;
                keys.push(key);
            }
            let prior = db.view(None)?;
            let usage = db.commit(tx).await?;
            let snapshot = db.view(None)?;
            let read = |view: &View<'_>| {
                db.range_with_len(view, vec![0]..vec![255], 1)?
                    .collect::<Result<Vec<_>>>()
            };
            assert!(read(&prior)?.is_empty());
            let rows = read(&snapshot)?;
            assert_eq!(rows.len(), 4);
            for (i, (key, value, len)) in rows.iter().enumerate() {
                assert_eq!(key.as_ref(), keys[i]);
                let physical = db.key(key);
                for (slot, shard) in snapshot.snapshot.iter().enumerate() {
                    assert_eq!(shard.get(&physical)?.is_some(), [1, 3, 2, 0][i] == slot);
                }
                assert_eq!(value.as_ref(), [i as u8 + 1]);
                assert_eq!(*len, 80);
            }
            let mut tx = db.begin(usage)?;
            for key in &keys {
                db.put(&mut tx, key.clone(), vec![9; 120], 4096)?;
            }
            node.engine.fail_next(2);
            assert!(db.commit(tx).await.is_err());
            assert_eq!(node.live.load(Relaxed), usage.live);
            assert_eq!(read(&snapshot)?, rows);
            assert!(db.view(None).is_err());
            assert!(peer.view_with_sources(None, std::iter::once(&db)).is_err());
            assert!(peer.view(None).is_ok());
            assert!(db.contains(None, &keys[0]).is_err());
            let prefix = db.prefix;
            drop((prior, snapshot));
            drop(db);
            assert_eq!(node.live.load(Relaxed), 0);
            let after = node.engine.view()?;
            assert!(backend::Engine::range(
                &after,
                prefix.to_vec()..super::super::end(prefix.to_vec()),
                1,
                prefix,
                &Routing::new(txn)
            )?
            .next()
            .is_none());
        }
        std::fs::remove_dir_all(root)?;
        Ok(())
    }
}
