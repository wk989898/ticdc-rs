//! Canal row batches contain separate owned records with independent flush hooks.
use super::Config;
use crate::{codec::Table, filter::ColumnFilter};
use anyhow::Result;
use serde_json::Value;
use std::sync::Arc;

pub type Callback = Arc<dyn Fn() + Send + Sync>;

pub struct Event<'a> {
    pub table: &'a Table,
    pub commit_ts: u64,
    pub after: Option<&'a [Value]>,
    pub before: Option<&'a [Value]>,
    pub row_key: Option<&'a [u8]>,
    pub selector: Option<&'a ColumnFilter>,
    pub callback: Option<Callback>,
}

#[cfg_attr(
    not(test),
    expect(dead_code, reason = "batch tests check row counts and callbacks")
)]
pub struct Message {
    pub packet: crate::message::Message,
    pub rows: usize,
    callback: Option<Callback>,
}

#[cfg(test)]
impl Message {
    /// The consumer invokes this after durable delivery. Encoding, building,
    /// failing, or dropping a batch never acknowledges any of its rows.
    pub fn post_flush(&self) {
        if let Some(callback) = &self.callback {
            callback();
        }
    }
}

pub struct Encoder<'a> {
    config: &'a Config,
    max_message_bytes: usize,
    messages: Vec<Message>,
}

impl<'a> Encoder<'a> {
    pub fn new(config: &'a Config, max_message_bytes: usize) -> Self {
        Self {
            config,
            max_message_bytes,
            messages: Vec::new(),
        }
    }

    fn push(&mut self, packet: crate::message::Message, callback: Option<Callback>) {
        self.messages.push(Message {
            packet,
            rows: 1,
            callback,
        });
    }

    pub fn append(&mut self, event: Event<'_>) -> Result<()> {
        let packet = super::row_selected_with_key(
            event.table,
            event.commit_ts,
            event.after,
            event.before,
            self.config,
            self.max_message_bytes,
            event.selector,
            event.row_key,
        )?;
        self.push(packet, event.callback);
        Ok(())
    }

    pub fn append_record(
        &mut self,
        table: &Table,
        row: &crate::cdcpb::event::Row,
        selector: Option<&ColumnFilter>,
        callback: Option<Callback>,
    ) -> Result<()> {
        if let Some(packet) =
            super::event_selected(table, row, self.config, self.max_message_bytes, selector)?
        {
            self.push(packet, callback);
        }
        Ok(())
    }

    pub fn build(&mut self) -> Vec<Message> {
        std::mem::take(&mut self.messages)
    }
}

pub fn events(
    table: &Table,
    rows: &[crate::cdcpb::event::Row],
    config: &Config,
    max_message_bytes: usize,
    selector: Option<&ColumnFilter>,
) -> Result<Vec<crate::message::Message>> {
    let mut encoder = Encoder::new(config, max_message_bytes);
    for row in rows {
        encoder.append_record(table, row, selector, None)?;
    }
    Ok(encoder
        .build()
        .into_iter()
        .map(|message| message.packet)
        .collect())
}

pub fn snapshots(
    table: &Table,
    ts: u64,
    rows: &[crate::mq::SnapshotRow<'_>],
    config: &Config,
    max_message_bytes: usize,
    selector: Option<&ColumnFilter>,
) -> Result<Vec<crate::message::Message>> {
    let mut encoder = Encoder::new(config, max_message_bytes);
    for row in rows {
        encoder.append(Event {
            table,
            commit_ts: ts,
            after: Some(row.values),
            before: None,
            row_key: row.row_key,
            selector,
            callback: None,
        })?;
    }
    Ok(encoder
        .build()
        .into_iter()
        .map(|message| message.packet)
        .collect())
}

#[cfg(test)]
#[path = "row_batch/tests.rs"]
mod tests;
