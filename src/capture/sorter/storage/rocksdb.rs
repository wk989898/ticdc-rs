//! Physical RocksDB instance shared by all namespaces in a capture.
use super::{blocking, failure, Slice, WriteTransaction};
use anyhow::Result;
use rocksdb::{
    BlockBasedOptions, Cache, DBCompressionType, Options, ReadOptions, Snapshot, WriteBatch,
    WriteOptions, DB,
};
use std::{ops::Range, path::Path};

pub(super) struct Engine(DB);
pub(super) type View<'a> = Snapshot<'a>;

impl Engine {
    #[cfg(feature = "failpoints")]
    pub(super) fn flush_for_inspection(&self) -> Result<()> {
        blocking(|| self.0.flush()).map_err(failure)
    }

    pub(super) fn open(path: &Path, memory: super::Memory) -> Result<Self> {
        blocking(|| {
            let (buffer_bytes, buffers) = memory.write_buffers();
            let cache = Cache::new_lru_cache(memory.cache_bytes());
            let mut blocks = BlockBasedOptions::default();
            blocks.set_block_size(32 << 10);
            blocks.set_block_cache(&cache);

            let mut options = Options::default();
            options.create_if_missing(true);
            options.set_block_based_table_factory(&blocks);
            // RocksDB's default 4 MiB allocation exceeds the smallest feed quotas.
            options.set_manifest_preallocation_size(64 << 10);
            options.set_write_buffer_size(buffer_bytes);
            options.set_max_write_buffer_number(buffers);
            options.set_max_background_jobs(2);
            options.set_compression_type(DBCompressionType::Snappy);
            DB::open(&options, path.join("rocksdb"))
                .map(Self)
                .map_err(failure)
        })
    }

    pub(super) fn write(&self, tx: WriteTransaction) -> Result<()> {
        self.write_batch(tx, false)
    }

    pub(super) fn write_schema(&self, tx: WriteTransaction) -> Result<()> {
        self.write_batch(tx, true)
    }

    fn write_batch(&self, tx: WriteTransaction, durable: bool) -> Result<()> {
        let mut batch = WriteBatch::default();
        for (key, value) in tx.changes {
            match value {
                Some(value) => batch.put(key, value),
                None => batch.delete(key),
            }
        }
        for range in tx.retirement {
            batch.delete_range(range.start, range.end);
        }
        if !batch.is_empty() {
            // A new sorter session rebuilds from the durable changefeed checkpoint.
            let mut options = WriteOptions::default();
            options.disable_wal(!durable);
            blocking(|| self.0.write_opt(batch, &options)).map_err(failure)?;
        }
        Ok(())
    }

    pub(super) fn view(&self) -> Result<View<'_>> {
        Ok(self.0.snapshot())
    }

    pub(super) fn get(view: &View<'_>, key: &[u8]) -> Result<Option<Slice>> {
        Ok(view.get(key).map_err(failure)?.map(Vec::into_boxed_slice))
    }

    pub(super) fn value_len(&self, key: &[u8]) -> Result<Option<usize>> {
        Ok(self.0.get_pinned(key).map_err(failure)?.map(|v| v.len()))
    }

    pub(super) fn range<'a>(
        view: &'a View<'_>,
        bounds: Range<Vec<u8>>,
        value_limit: usize,
        prefix: [u8; 8],
    ) -> Result<impl Iterator<Item = Result<(Slice, Slice, usize)>> + 'a> {
        let mut options = ReadOptions::default();
        options.set_iterate_upper_bound(bounds.end);
        let mut iter = view.raw_iterator_opt(options);
        iter.seek(bounds.start);
        let mut done = false;
        Ok(std::iter::from_fn(move || {
            if done {
                return None;
            }
            let Some((key, value)) = iter.item() else {
                done = true;
                return iter.status().err().map(|err| Err(failure(err)));
            };
            let item = super::logical_key(key, &prefix).map(|key| {
                (
                    key.into(),
                    value[..value.len().min(value_limit)].into(),
                    value.len(),
                )
            });
            iter.next();
            Some(item)
        }))
    }
}
