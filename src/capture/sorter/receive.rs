//! Buffer validated dispatcher rows across frames before writing the private sorter.
use super::{EventRow, Store};
use anyhow::Result;
use prost::Message;

const MAX_ROWS: usize = 64;
const MAX_BYTES: usize = 64 << 10;

pub(crate) struct Batch {
    rows: Vec<EventRow>,
    bytes: usize,
    budget: usize,
}

impl Batch {
    pub(crate) fn new(store: &Store) -> Self {
        Self {
            rows: Vec::new(),
            bytes: 0,
            budget: store.spec.batch_bytes().min(MAX_BYTES),
        }
    }

    pub(crate) async fn push(&mut self, store: &mut Store, row: EventRow) -> Result<()> {
        // Budget both the saved row and its LSM write entries, including
        // comparable/order keys and fixed per-row bookkeeping.
        let cost = row
            .encoded_len()
            .saturating_mul(2)
            .saturating_add(row.key.len().saturating_mul(4))
            .saturating_add(256);
        if self.rows.len() == MAX_ROWS || self.bytes.saturating_add(cost) > self.budget {
            self.flush(store).await?;
        }
        if cost > self.budget {
            return store.received(&row).await;
        }
        self.bytes += cost;
        self.rows.push(row);
        Ok(())
    }

    pub(crate) async fn flush(&mut self, store: &mut Store) -> Result<()> {
        if self.rows.is_empty() {
            return Ok(());
        }
        store.received_batch(&self.rows).await?;
        self.rows.clear();
        self.bytes = 0;
        Ok(())
    }
}

#[cfg(test)]
#[path = "receive/tests.rs"]
mod tests;
