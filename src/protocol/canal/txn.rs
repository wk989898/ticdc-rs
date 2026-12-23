//! Canal storage transactions: per-row limits, one owned value and deferred flush.
use super::Config;
use crate::codec::Table;
use anyhow::Result;
use serde_json::Value;
use std::sync::Arc;

pub type Callback = Arc<dyn Fn() + Send + Sync>;
const SHRINK_THRESHOLD: usize = 1024 * 1024;

#[derive(Clone, Copy)]
pub struct Row<'a> {
    pub after: Option<&'a [Value]>,
    pub before: Option<&'a [Value]>,
    pub row_key: Option<&'a [u8]>,
}

#[cfg(test)]
pub struct Event<'a> {
    pub table: &'a Table,
    pub commit_ts: u64,
    pub rows: &'a [Row<'a>],
    pub post_flush: Option<Callback>,
    offset: usize,
}

#[cfg(test)]
impl<'a> Event<'a> {
    pub fn new(table: &'a Table, commit_ts: u64, rows: &'a [Row<'a>]) -> Self {
        Self {
            table,
            commit_ts,
            rows,
            post_flush: None,
            offset: 0,
        }
    }
}

#[cfg_attr(
    not(test),
    expect(dead_code, reason = "batch tests check row counts and callbacks")
)]
pub struct Message {
    pub value: Vec<u8>,
    pub rows: usize,
    callback: Option<Callback>,
}

#[cfg(test)]
impl Message {
    /// Encoding, building, or dropping a message never acknowledges its data.
    /// A consumer calls this only after its durable write succeeds.
    pub fn post_flush(&self) {
        if let Some(callback) = &self.callback {
            callback();
        }
    }
}

pub struct Encoder {
    config: Config,
    terminator: Vec<u8>,
    max_message_bytes: usize,
    value: Vec<u8>,
    rows: usize,
    callback: Option<Callback>,
}

impl Encoder {
    pub fn new(config: &Config, terminator: &str, max_message_bytes: usize) -> Self {
        let mut config = config.clone();
        // Native transaction encoding uses raw JSON, without the broker-only
        // compression, claim-check, or handle-key-only size fallback.
        config.large_message = None;
        Self {
            config,
            terminator: terminator.as_bytes().to_vec(),
            max_message_bytes,
            value: Vec::new(),
            rows: 0,
            callback: None,
        }
    }

    #[cfg(test)]
    pub fn append_row(&mut self, table: &Table, ts: u64, row: Row<'_>) -> Result<()> {
        self.append_selected_row(table, ts, row, None)
    }

    pub(crate) fn append_selected_row(
        &mut self,
        table: &Table,
        ts: u64,
        row: Row<'_>,
        selector: Option<&crate::filter::ColumnFilter>,
    ) -> Result<()> {
        let message = super::row_selected_with_key(
            table,
            ts,
            row.after,
            row.before,
            &self.config,
            self.max_message_bytes,
            selector,
            row.row_key,
        )?;
        // The native limit applies to each JSON row plus record overhead;
        // neither the terminator nor the aggregate transaction is included.
        self.value.extend(message.value);
        self.value.extend_from_slice(&self.terminator);
        self.rows += 1;
        Ok(())
    }

    #[cfg(test)]
    pub fn append(&mut self, event: &mut Event<'_>) -> Result<()> {
        while let Some(row) = event.rows.get(event.offset).copied() {
            event.offset += 1;
            self.append_row(event.table, event.commit_ts, row)?;
        }
        // Failure leaves the consumed position and prior rows intact, just as
        // GetNextRow/AppendTxnEvent do; only a completed event is rewound.
        event.offset = 0;
        self.callback = event.post_flush.clone();
        Ok(())
    }

    pub fn build(&mut self) -> Option<Message> {
        if self.rows == 0 {
            return None;
        }
        let value = if self.value.capacity() > SHRINK_THRESHOLD {
            std::mem::take(&mut self.value)
        } else {
            let value = self.value.clone();
            self.value.clear();
            value
        };
        Some(Message {
            value,
            rows: std::mem::take(&mut self.rows),
            callback: self.callback.take(),
        })
    }
}

#[cfg(test)]
#[path = "txn/tests.rs"]
mod tests;
