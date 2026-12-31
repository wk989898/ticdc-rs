//! Capture-local RocksDB shards share a block cache and own their write queues.
//! Standalone sorters and the durable schema store each use one unsharded DB.
use super::{
    blocking, failure,
    routing::{Routing, SHARDS},
    Memory, Slice, WriteTransaction,
};
use anyhow::Result;
use rocksdb::{
    BlockBasedOptions, Cache, DBCompressionType, Options, ReadOptions, Snapshot, WriteBatch,
    WriteOptions, DB,
};
use std::{
    ops::Range,
    path::Path,
    sync::{mpsc, Arc, Mutex},
    thread,
};

const WRITERS: usize = 2;
const MIN_BLOB_SIZE: u64 = 4 << 10;
const BLOB_FILE_SIZE: u64 = 64 << 20;

struct Job {
    batch: WriteBatch,
    done: mpsc::Sender<Result<()>>,
}

struct Shard {
    db: Arc<DB>,
    #[cfg(test)]
    fail_next: std::sync::atomic::AtomicBool,
    queue: Option<mpsc::Sender<Job>>,
    workers: Vec<thread::JoinHandle<()>>,
}

impl Shard {
    fn open(db: DB, index: Option<usize>) -> Result<Self> {
        let mut shard = Self {
            #[cfg(test)]
            fail_next: Default::default(),
            db: Arc::new(db),
            queue: None,
            workers: Vec::new(),
        };
        if let Some(index) = index {
            let (sender, receiver) = mpsc::channel::<Job>();
            shard.queue = Some(sender);
            let receiver = Arc::new(Mutex::new(receiver));
            for worker in 0..WRITERS {
                let receiver = receiver.clone();
                let db = shard.db.clone();
                shard.workers.push(
                    thread::Builder::new()
                        .name(format!("event-{index}-{worker}"))
                        .spawn(move || {
                            let mut options = WriteOptions::default();
                            options.disable_wal(true);
                            loop {
                                let job = receiver.lock().unwrap().recv();
                                let Ok(job) = job else { break };
                                let result = db.write_opt(job.batch, &options).map_err(failure);
                                let _ = job.done.send(result);
                            }
                        })
                        .map_err(failure)?,
                );
            }
        }
        Ok(shard)
    }
}

impl Drop for Shard {
    fn drop(&mut self) {
        drop(self.queue.take());
        for worker in self.workers.drain(..) {
            let _ = worker.join();
        }
    }
}

pub(super) struct Engine(Vec<Shard>);
pub(super) type View<'a> = Vec<Snapshot<'a>>;

impl Engine {
    #[cfg(test)]
    pub(super) fn fail_next(&self, index: usize) {
        self.0[index]
            .fail_next
            .store(true, std::sync::atomic::Ordering::Relaxed);
    }

    pub(super) fn shard_count(&self) -> usize {
        self.0.len()
    }

    #[cfg(any(test, feature = "failpoints"))]
    pub(super) fn flush_for_inspection(&self) -> Result<()> {
        blocking(|| {
            self.0
                .iter()
                .try_for_each(|s| s.db.flush().map_err(failure))
        })
    }

    pub(super) fn open(path: &Path, memory: Memory) -> Result<Self> {
        blocking(|| {
            let (buffer_bytes, buffers) = memory.write_buffers();
            let cache = Cache::new_lru_cache(memory.cache_bytes());
            let mut blocks = BlockBasedOptions::default();
            blocks.set_block_size(32 << 10);
            blocks.set_block_cache(&cache);
            let capture = matches!(memory, Memory::Capture);
            let mut options = Options::default();
            if !matches!(memory, Memory::Schema(_)) {
                // Separate complete encoded values at flush/compaction. Size
                // scans can revisit blobs, so share the existing cache budget.
                options.set_enable_blob_files(true);
                options.set_min_blob_size(MIN_BLOB_SIZE);
                options.set_blob_file_size(BLOB_FILE_SIZE);
                options.set_blob_compression_type(DBCompressionType::Snappy);
                options.set_enable_blob_gc(true);
                options.set_blob_cache(&cache);
            }
            if capture {
                options.set_max_open_files(10_000);
                // RocksDB assigns two of eight jobs to flushes and six to compaction.
                options.set_max_background_jobs(8);
                options.set_level_zero_file_num_compaction_trigger(20);
                options.set_level_zero_slowdown_writes_trigger(-1);
                options.set_level_zero_stop_writes_trigger(i32::MAX);
                options.set_target_file_size_base(64 << 20);
            } else {
                options.set_max_background_jobs(2);
            }
            options.create_if_missing(true);
            options.set_block_based_table_factory(&blocks);
            options.set_manifest_preallocation_size(64 << 10);
            options.set_write_buffer_size(buffer_bytes);
            options.set_max_write_buffer_number(buffers);
            options.set_compression_type(DBCompressionType::Snappy);
            let root = path.join("rocksdb");
            if !capture {
                return Ok(Self(vec![Shard::open(
                    DB::open(&options, root).map_err(failure)?,
                    None,
                )?]));
            }
            std::fs::create_dir_all(&root).map_err(failure)?;
            let mut shards = Vec::with_capacity(SHARDS);
            for i in 0..SHARDS {
                let db = DB::open(&options, root.join(format!("{i:04}"))).map_err(failure)?;
                shards.push(Shard::open(db, Some(i))?);
            }
            Ok(Self(shards))
        })
    }

    pub(super) fn write_schema(&self, tx: WriteTransaction) -> Result<()> {
        self.write_batch(tx, &Routing::default(), true)
    }

    pub(super) fn write(&self, tx: WriteTransaction, route: &Routing) -> Result<()> {
        self.write_batch(tx, route, false)
    }

    fn write_batch(&self, tx: WriteTransaction, route: &Routing, durable: bool) -> Result<()> {
        let mut batches: Vec<Option<WriteBatch>> = (0..self.0.len()).map(|_| None).collect();
        for (key, value) in tx.changes {
            let index = if batches.len() == 1 {
                0
            } else {
                route.point(&key)
            };
            let batch = batches[index].get_or_insert_default();
            match value {
                Some(value) => batch.put(key, value),
                None => batch.delete(key),
            }
        }
        for range in tx.retirement {
            // Namespace retirement and transaction-order ranges can span DBs.
            let affected = if batches.len() == 1 {
                &mut batches[..]
            } else if let Some(i) = route.single_shard(&range) {
                &mut batches[i..=i]
            } else {
                &mut batches[..]
            };
            for batch in affected {
                batch
                    .get_or_insert_default()
                    .delete_range(&range.start, &range.end);
            }
        }
        if batches.iter().all(Option::is_none) {
            return Ok(());
        }
        blocking(|| {
            if batches.len() == 1 {
                let mut options = WriteOptions::default();
                options.disable_wal(!durable);
                return self.0[0]
                    .db
                    .write_opt(batches.pop().unwrap().unwrap(), &options)
                    .map_err(failure);
            }
            // One outstanding batch per namespace per DB. Drain all completions
            // even on failure so retirement can never race a late write.
            let (done, results) = mpsc::channel();
            let mut pending = 0;
            let mut outcome = Ok(());
            for (shard, batch) in self.0.iter().zip(batches) {
                if let Some(batch) = batch {
                    #[cfg(test)]
                    if shard
                        .fail_next
                        .swap(false, std::sync::atomic::Ordering::Relaxed)
                    {
                        outcome = Err(failure("injected shard write failure"));
                        continue;
                    }
                    let job = Job {
                        batch,
                        done: done.clone(),
                    };
                    if shard.queue.as_ref().unwrap().send(job).is_err() {
                        outcome = Err(failure("event store write queue closed"));
                        break;
                    }
                    pending += 1;
                }
            }
            drop(done);
            for _ in 0..pending {
                outcome = outcome.and(results.recv().map_err(failure)?);
            }
            outcome
        })
    }

    pub(super) fn view(&self) -> Result<View<'_>> {
        Ok(self.0.iter().map(|s| s.db.snapshot()).collect())
    }

    pub(super) fn get(view: &View<'_>, key: &[u8], route: &Routing) -> Result<Option<Slice>> {
        let i = if view.len() == 1 { 0 } else { route.point(key) };
        Ok(view[i]
            .get(key)
            .map_err(failure)?
            .map(Vec::into_boxed_slice))
    }

    pub(super) fn value_len(&self, key: &[u8], route: &Routing) -> Result<Option<usize>> {
        let i = if self.0.len() == 1 {
            0
        } else {
            route.point(key)
        };
        Ok(self.0[i]
            .db
            .get_pinned(key)
            .map_err(failure)?
            .map(|v| v.len()))
    }

    pub(super) fn range<'a>(
        view: &'a View<'_>,
        bounds: Range<Vec<u8>>,
        value_limit: usize,
        prefix: [u8; 8],
        route: &Routing,
    ) -> Result<impl Iterator<Item = Result<(Slice, Slice, usize)>> + 'a> {
        let views = if view.len() == 1 {
            &view[..]
        } else if let Some(i) = route.single_shard(&bounds) {
            &view[i..=i]
        } else {
            &view[..]
        };
        let mut iters = Vec::with_capacity(views.len());
        for snapshot in views {
            let mut options = ReadOptions::default();
            options.set_iterate_lower_bound(bounds.start.clone());
            options.set_iterate_upper_bound(bounds.end.clone());
            let mut iter = snapshot.raw_iterator_opt(options);
            iter.seek(&bounds.start);
            iter.status().map_err(failure)?;
            iters.push(iter);
        }
        // Compare borrowed heads and copy only the winner. Keep the projection
        // limit even for a transaction containing rows from every shard.
        let mut advance: Option<usize> = None;
        let mut done = false;
        Ok(std::iter::from_fn(move || {
            if done {
                return None;
            }
            if let Some(i) = advance.take() {
                iters[i].next();
                if !iters[i].valid() {
                    if let Err(err) = iters[i].status() {
                        done = true;
                        return Some(Err(failure(err)));
                    }
                }
            }
            let (i, (key, value)) = iters
                .iter()
                .enumerate()
                .filter_map(|(i, iter)| iter.item().map(|item| (i, item)))
                .min_by_key(|(_, (key, _))| *key)?;
            advance = Some(i);
            Some(super::logical_key(key, &prefix).map(|key| {
                (
                    key.into(),
                    value[..value.len().min(value_limit)].into(),
                    value.len(),
                )
            }))
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_sorter_databases_separate_values_at_the_threshold() -> Result<()> {
        let root = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
        for memory in [
            Memory::Capture,
            Memory::Standalone(64 << 20),
            Memory::Schema(64 << 20),
        ] {
            std::fs::create_dir_all(&root)?;
            let engine = Engine::open(&root, memory)?;
            for shard in &engine.0 {
                let db = &shard.db;
                let value = vec![7; MIN_BLOB_SIZE as usize];
                db.put(b"small", &value[1..])?;
                db.flush()?;
                assert_eq!(db.property_int_value("rocksdb.num-blob-files")?, Some(0));
                db.put(b"large", &value)?;
                db.flush()?;
                let enabled = !matches!(memory, Memory::Schema(_));
                assert_eq!(
                    db.property_int_value("rocksdb.num-blob-files")?,
                    Some(u64::from(enabled))
                );
                let view = db.snapshot();
                db.delete(b"large")?;
                db.flush()?;
                db.compact_range::<&[u8], &[u8]>(None, None);
                assert_eq!(view.get(b"large")?, Some(value));
                assert_eq!(db.get(b"large")?, None);
            }
            drop(engine);
            std::fs::remove_dir_all(&root)?;
        }
        Ok(())
    }
}
