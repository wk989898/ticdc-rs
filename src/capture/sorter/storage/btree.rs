//! Physical redb instance. Never hold its single writer across an await.
//! redb manages oversized leaf pages for complete values in the same tree.
use super::{blocking, failure, Slice, WriteTransaction};
use anyhow::Result;
use redb::{ReadOnlyTable, ReadableDatabase, ReadableTable, TableDefinition};
use std::{ops::Range, path::Path};

const ENTRIES: TableDefinition<&[u8], &[u8]> = TableDefinition::new("events");
pub(super) struct Engine(redb::Database);
pub(super) type View<'a> = ReadOnlyTable<&'static [u8], &'static [u8]>;

impl Engine {
    pub(super) fn shard_count(&self) -> usize {
        1
    }

    pub(super) fn open(path: &Path, memory: super::Memory) -> Result<Self> {
        blocking(|| {
            let engine = redb::Database::builder()
                .set_cache_size(memory.cache_bytes())
                .create(path.join("events.redb"))
                .map_err(failure)?;
            let tx = engine.begin_write().map_err(failure)?;
            tx.open_table(ENTRIES).map_err(failure)?;
            tx.commit().map_err(failure)?;
            Ok(Self(engine))
        })
    }

    pub(super) fn write_schema(&self, batch: WriteTransaction) -> Result<()> {
        self.write(batch, &super::Routing)
    }

    pub(super) fn write(&self, batch: WriteTransaction, _: &super::Routing) -> Result<()> {
        blocking(|| {
            let tx = self.0.begin_write().map_err(failure)?;
            {
                let mut table = tx.open_table(ENTRIES).map_err(failure)?;
                for (key, value) in batch.changes {
                    if let Some(value) = value {
                        table
                            .insert(key.as_slice(), value.as_ref())
                            .map_err(failure)?;
                    } else {
                        table.remove(key.as_slice()).map_err(failure)?;
                    }
                }
                for range in batch.retirement {
                    table
                        .retain_in(range.start.as_slice()..range.end.as_slice(), |_, _| false)
                        .map_err(failure)?;
                }
            }
            tx.commit().map_err(failure)
        })
    }

    pub(super) fn view(&self) -> Result<View<'_>> {
        self.0
            .begin_read()
            .map_err(failure)?
            .open_table(ENTRIES)
            .map_err(failure)
    }

    pub(super) fn get(view: &View<'_>, key: &[u8], _: &super::Routing) -> Result<Option<Slice>> {
        Ok(view.get(key).map_err(failure)?.map(|v| v.value().into()))
    }

    pub(super) fn value_len(&self, key: &[u8], _: &super::Routing) -> Result<Option<usize>> {
        Ok(self
            .view()?
            .get(key)
            .map_err(failure)?
            .map(|v| v.value().len()))
    }

    pub(super) fn range<'a>(
        view: &'a View<'_>,
        bounds: Range<Vec<u8>>,
        value_limit: usize,
        prefix: [u8; 8],
        _: &super::Routing,
    ) -> Result<impl Iterator<Item = Result<(Slice, Slice, usize)>> + 'a> {
        let cursor = view
            .range(bounds.start.as_slice()..bounds.end.as_slice())
            .map_err(failure)?;
        Ok(cursor.map(move |entry| {
            let (key, value) = entry.map_err(failure)?;
            let v = value.value();
            Ok((
                super::logical_key(key.value(), &prefix)?.into(),
                v[..v.len().min(value_limit)].into(),
                v.len(),
            ))
        }))
    }
}
