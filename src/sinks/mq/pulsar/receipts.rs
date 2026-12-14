//! Keep SDK batches in flight without acknowledging an unfinished delivery.
use crate::message::Message;
use anyhow::Result;
use std::{collections::VecDeque, future::Future, pin::Pin};

pub(super) type Receipt = Pin<Box<dyn Future<Output = Result<()>> + Send>>;
const MAX_MESSAGES: usize = 64;
const MAX_BYTES: usize = 1 << 20;

#[derive(Default)]
pub(super) struct Queue {
    pending: VecDeque<(Message, String, Receipt)>,
    bytes: usize,
}

impl Queue {
    pub(super) async fn reserve(&mut self, bytes: usize) -> Result<()> {
        // A single oversized message may use the queue alone, as in the
        // transport's existing message-size policy.
        while !self.pending.is_empty()
            && (self.pending.len() >= MAX_MESSAGES || self.bytes.saturating_add(bytes) > MAX_BYTES)
        {
            self.complete().await?;
        }
        Ok(())
    }

    pub(super) fn push(&mut self, message: Message, topic: &str, receipt: Receipt) {
        debug_assert!(
            self.pending.is_empty()
                || (self.pending.len() < MAX_MESSAGES
                    && self.bytes.saturating_add(message.value.len()) <= MAX_BYTES)
        );
        self.bytes += message.value.len();
        self.pending.push_back((message, topic.into(), receipt));
    }

    async fn complete(&mut self) -> Result<()> {
        let (message, topic, receipt) = self.pending.pop_front().unwrap();
        self.bytes -= message.value.len();
        if let Err(error) = receipt.await {
            message.log_delivery_error("Pulsar", &topic, &error);
            return Err(error);
        }
        message.acknowledge();
        Ok(())
    }

    pub(super) async fn finish(&mut self) -> Result<()> {
        while !self.pending.is_empty() {
            self.complete().await?;
        }
        Ok(())
    }
}

#[cfg(test)]
#[path = "receipts/tests.rs"]
mod tests;
