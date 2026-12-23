//! RocksDB backend for the disposable source sorter.
use super::{blocking, failure, Transaction, Usage};
use anyhow::Result;
use rocksdb::{
    BlockBasedOptions, Cache, DBCompressionType, Direction, IteratorMode, Options, ReadOptions,
    Snapshot, WriteBatch, WriteOptions, DB,
};
use std::{cmp::Ordering, collections::BTreeMap, ops::Range, path::Path};

pub(in crate::sorter) type Slice = Box<[u8]>;

pub(in crate::sorter) struct Database(DB);

// Store owns the only writer; shared Store handles can only read. A transaction
// layers its uncommitted changes over RocksDB and commits one atomic batch.
#[derive(Default)]
pub(in crate::sorter) struct WriteTransaction {
    changes: BTreeMap<Vec<u8>, Option<Slice>>,
    retirement: Option<[Range<Vec<u8>>; 3]>,
}

pub(in crate::sorter) enum View<'a> {
    Writing(&'a WriteTransaction),
    Committed(Snapshot<'a>),
}

impl Database {
    #[cfg(feature = "failpoints")]
    pub(in crate::sorter) fn flush_for_inspection(&self) -> Result<()> {
        blocking(|| self.0.flush()).map_err(failure)
    }

    pub(in crate::sorter) fn open(path: &Path, memory: u64, _disk: u64) -> Result<Self> {
        blocking(|| {
            let buffer_bytes = (memory / 8).clamp(256 << 10, 8 << 20) as usize;
            let cache = Cache::new_lru_cache(usize::try_from(memory / 4).unwrap_or(usize::MAX));
            let mut blocks = BlockBasedOptions::default();
            blocks.set_block_size(32 << 10);
            blocks.set_block_cache(&cache);

            let mut options = Options::default();
            options.create_if_missing(true);
            options.set_block_based_table_factory(&blocks);
            // RocksDB's default 4 MiB allocation exceeds the smallest feed quotas.
            options.set_manifest_preallocation_size(64 << 10);
            options.set_write_buffer_size(buffer_bytes);
            options.set_max_write_buffer_number(2);
            options.set_max_background_jobs(2);
            options.set_compression_type(DBCompressionType::Snappy);
            DB::open(&options, path.join("rocksdb"))
                .map(Self)
                .map_err(failure)
        })
    }

    pub(in crate::sorter) fn begin(&self, usage: Usage) -> Result<Transaction> {
        Ok(Transaction {
            tx: WriteTransaction::default(),
            usage,
        })
    }

    pub(in crate::sorter) async fn commit(&self, transaction: Transaction) -> Result<Usage> {
        let mut batch = WriteBatch::default();
        for (key, value) in transaction.tx.changes {
            match value {
                Some(value) => batch.put(key, value),
                None => batch.delete(key),
            }
        }
        if let Some(ranges) = transaction.tx.retirement {
            for range in ranges {
                batch.delete_range(range.start, range.end);
            }
        }
        if !batch.is_empty() {
            // A new sorter session rebuilds from the durable changefeed checkpoint.
            let mut options = WriteOptions::default();
            options.disable_wal(true);
            blocking(|| self.0.write_opt(batch, &options)).map_err(failure)?;
        }
        Ok(transaction.usage)
    }

    pub(in crate::sorter) fn view<'a>(
        &'a self,
        transaction: Option<&'a mut Transaction>,
    ) -> Result<View<'a>> {
        Ok(match transaction {
            Some(transaction) => View::Writing(&transaction.tx),
            None => View::Committed(self.0.snapshot()),
        })
    }

    pub(in crate::sorter) fn get(&self, view: &mut View<'_>, key: &[u8]) -> Result<Option<Slice>> {
        let result = match view {
            View::Writing(tx) => {
                if let Some(value) = tx.changes.get(key) {
                    return Ok(value.clone());
                }
                self.0.get(key)
            }
            View::Committed(snapshot) => snapshot.get(key),
        };
        Ok(result.map_err(failure)?.map(Vec::into_boxed_slice))
    }

    pub(in crate::sorter) fn range<'a>(
        &'a self,
        view: &'a View<'_>,
        bounds: Range<Vec<u8>>,
    ) -> Result<impl Iterator<Item = Result<(Slice, Slice)>> + 'a> {
        let (committed, pending) = if bounds.is_empty() {
            (None, None)
        } else {
            let mut options = ReadOptions::default();
            let mode = IteratorMode::From(&bounds.start, Direction::Forward);
            match view {
                View::Writing(tx) => {
                    options.set_iterate_upper_bound(bounds.end.clone());
                    let committed = self.0.iterator_opt(mode, options);
                    (Some(committed), Some(tx.changes.range(bounds)))
                }
                View::Committed(snapshot) => {
                    options.set_iterate_upper_bound(bounds.end);
                    (Some(snapshot.iterator_opt(mode, options)), None)
                }
            }
        };
        let mut committed = committed.into_iter().flatten().peekable();
        let mut pending = pending.into_iter().flatten().peekable();
        Ok(std::iter::from_fn(move || loop {
            match (committed.peek(), pending.peek()) {
                (Some(Err(_)), _) | (_, None) => {
                    return committed.next().map(|item| item.map_err(failure))
                }
                (Some(Ok((stored, _))), Some((key, _))) => {
                    match stored.as_ref().cmp(key.as_slice()) {
                        Ordering::Less => {
                            return committed.next().map(|item| item.map_err(failure))
                        }
                        Ordering::Equal => {
                            committed.next();
                        }
                        Ordering::Greater => {}
                    }
                }
                (None, Some(_)) => {}
            }
            if let Some((key, Some(value))) = pending.next() {
                return Some(Ok((key.as_slice().into(), value.clone())));
            }
        }))
    }

    pub(in crate::sorter) fn value_len(
        &self,
        transaction: &Transaction,
        key: &[u8],
    ) -> Result<Option<usize>> {
        if let Some(value) = transaction.tx.changes.get(key) {
            return Ok(value.as_ref().map(|value| value.len()));
        }
        Ok(self
            .0
            .get_pinned(key)
            .map_err(failure)?
            .map(|value| value.len()))
    }

    pub(in crate::sorter) fn put(
        &self,
        transaction: &mut Transaction,
        key: Vec<u8>,
        value: Vec<u8>,
        budget: u64,
    ) -> Result<()> {
        let old_len = self.value_len(transaction, &key)?.map(|len| len as u64);
        transaction
            .usage
            .put(&key, old_len, value.len() as u64, budget)?;
        transaction
            .tx
            .changes
            .insert(key, Some(value.into_boxed_slice()));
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
        transaction.tx.changes.insert(key, None);
        Ok(())
    }

    // Called as the last operation of a self-contained retirement transaction.
    // Reads in a caller-owned transaction use point deletions in the overlay.
    pub(in crate::sorter) fn retire_ranges(
        &self,
        transaction: &mut Transaction,
        ranges: [Range<Vec<u8>>; 3],
    ) {
        transaction.tx.retirement = Some(ranges);
    }
}

#[cfg(test)]
#[path = "rocksdb/lsm_tests.rs"]
mod tests;
