//! redb B+ tree backend for the source sorter.
use super::{blocking, failure, Transaction, Usage};
use anyhow::Result;
pub(super) use redb::WriteTransaction;
use redb::{ReadOnlyTable, ReadableDatabase, ReadableTable, Table, TableDefinition};
use std::{ops::Range, path::Path};

const ENTRIES: TableDefinition<&[u8], &[u8]> = TableDefinition::new("events");
pub(in crate::sorter) type Slice = Box<[u8]>;

pub(in crate::sorter) struct Database(redb::Database);

pub(in crate::sorter) enum View<'a> {
    Writing(Table<'a, &'static [u8], &'static [u8]>),
    Committed(ReadOnlyTable<&'static [u8], &'static [u8]>),
}

impl Database {
    pub(in crate::sorter) fn open(path: &Path, memory: u64, _disk: u64) -> Result<Self> {
        blocking(|| {
            let engine = redb::Database::builder()
                .set_cache_size(usize::try_from(memory / 4).unwrap_or(usize::MAX))
                .create(path.join("events.redb"))
                .map_err(failure)?;
            let tx = engine.begin_write().map_err(failure)?;
            tx.open_table(ENTRIES).map_err(failure)?;
            tx.commit().map_err(failure)?;
            Ok(Self(engine))
        })
    }

    pub(in crate::sorter) fn begin(&self, usage: Usage) -> Result<Transaction> {
        let tx = blocking(|| self.0.begin_write()).map_err(failure)?;
        Ok(Transaction { tx, usage })
    }

    pub(in crate::sorter) async fn commit(&self, transaction: Transaction) -> Result<Usage> {
        blocking(|| transaction.tx.commit()).map_err(failure)?;
        Ok(transaction.usage)
    }

    pub(in crate::sorter) fn view<'a>(
        &self,
        transaction: Option<&'a mut Transaction>,
    ) -> Result<View<'a>> {
        match transaction {
            Some(transaction) => transaction
                .tx
                .open_table(ENTRIES)
                .map(View::Writing)
                .map_err(failure),
            None => {
                let tx = self.0.begin_read().map_err(failure)?;
                // The opened table holds the read snapshot for its lifetime.
                tx.open_table(ENTRIES).map(View::Committed).map_err(failure)
            }
        }
    }

    pub(in crate::sorter) fn get(&self, view: &mut View<'_>, key: &[u8]) -> Result<Option<Slice>> {
        let value = match view {
            View::Writing(table) => table.get(key),
            View::Committed(table) => table.get(key),
        }
        .map_err(failure)?;
        Ok(value.map(|value| value.value().into()))
    }

    pub(in crate::sorter) fn range<'a>(
        &'a self,
        view: &'a View<'_>,
        bounds: Range<Vec<u8>>,
    ) -> Result<impl Iterator<Item = Result<(Slice, Slice)>> + 'a> {
        let cursor = if bounds.is_empty() {
            None
        } else {
            let bounds = bounds.start.as_slice()..bounds.end.as_slice();
            Some(
                match view {
                    View::Writing(table) => table.range(bounds),
                    View::Committed(table) => table.range(bounds),
                }
                .map_err(failure)?,
            )
        };
        Ok(cursor.into_iter().flatten().map(|entry| {
            let (key, value) = entry.map_err(failure)?;
            Ok((key.value().into(), value.value().into()))
        }))
    }

    pub(in crate::sorter) fn put(
        &self,
        transaction: &mut Transaction,
        key: Vec<u8>,
        value: Vec<u8>,
        budget: u64,
    ) -> Result<()> {
        let mut table = transaction.tx.open_table(ENTRIES).map_err(failure)?;
        let old_len = table
            .get(key.as_slice())
            .map_err(failure)?
            .map(|old| old.value().len() as u64);
        transaction
            .usage
            .put(&key, old_len, value.len() as u64, budget)?;
        table
            .insert(key.as_slice(), value.as_slice())
            .map_err(failure)?;
        Ok(())
    }

    pub(in crate::sorter) fn remove(
        &self,
        transaction: &mut Transaction,
        key: Vec<u8>,
    ) -> Result<()> {
        let mut table = transaction.tx.open_table(ENTRIES).map_err(failure)?;
        if let Some(old) = table.remove(key.as_slice()).map_err(failure)? {
            transaction.usage.remove(&key, old.value().len() as u64);
        }
        Ok(())
    }

    pub(in crate::sorter) fn remove_known(
        &self,
        transaction: &mut Transaction,
        key: Vec<u8>,
        _value_len: usize,
    ) -> Result<()> {
        // redb returns the old value as part of the removal.
        self.remove(transaction, key)
    }
}
