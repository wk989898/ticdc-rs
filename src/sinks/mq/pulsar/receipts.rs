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
mod tests {
    use super::*;
    use std::sync::{Arc, Mutex};

    fn message(index: usize, bytes: usize, acknowledged: &Arc<Mutex<Vec<usize>>>) -> Message {
        let acknowledged = acknowledged.clone();
        Message {
            value: vec![0; bytes],
            ..Default::default()
        }
        .with_callback(move || acknowledged.lock().unwrap().push(index))
    }

    #[tokio::test]
    async fn pulsar_receipts_wait_for_success_and_preserve_confirmation_order() {
        let acknowledged = Arc::new(Mutex::new(Vec::new()));
        let mut queue = Queue::default();
        let (first, wait_first) = tokio::sync::oneshot::channel();
        let (second, wait_second) = tokio::sync::oneshot::channel();
        for (index, receipt) in [wait_first, wait_second].into_iter().enumerate() {
            queue.reserve(1).await.unwrap();
            queue.push(
                message(index, 1, &acknowledged),
                "topic",
                Box::pin(async move { receipt.await? }),
            );
        }
        second.send(Ok(())).unwrap();
        assert!(acknowledged.lock().unwrap().is_empty());
        let mut finish = Box::pin(queue.finish());
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(20), &mut finish)
                .await
                .is_err()
        );
        assert!(acknowledged.lock().unwrap().is_empty());
        first.send(Ok(())).unwrap();
        finish.await.unwrap();
        assert_eq!(*acknowledged.lock().unwrap(), [0, 1]);
    }

    #[tokio::test]
    async fn pulsar_window_receipts_span_table_and_partition_switches_without_early_ack() {
        let acknowledged = Arc::new(Mutex::new(Vec::new()));
        let mut queue = Queue::default();
        let mut confirmations = Vec::new();
        for (index, topic) in [
            "table-a-partition-0",
            "table-b-partition-1",
            "table-a-partition-0",
        ]
        .into_iter()
        .enumerate()
        {
            let (confirm, receipt) = tokio::sync::oneshot::channel();
            confirmations.push(confirm);
            queue.reserve(8).await.unwrap();
            queue.push(
                message(index, 8, &acknowledged),
                topic,
                Box::pin(async move { receipt.await? }),
            );
        }
        let last = confirmations.pop().unwrap();
        let middle = confirmations.pop().unwrap();
        let first = confirmations.pop().unwrap();
        last.send(Ok(())).unwrap();
        middle
            .send(Err(anyhow::anyhow!("second table rejected")))
            .unwrap();
        assert!(acknowledged.lock().unwrap().is_empty());
        first.send(Ok(())).unwrap();
        assert!(queue
            .finish()
            .await
            .unwrap_err()
            .to_string()
            .contains("second table rejected"));
        assert_eq!(*acknowledged.lock().unwrap(), [0]);
    }

    #[tokio::test]
    async fn pulsar_receipts_failure_does_not_acknowledge_failed_or_unobserved_messages() {
        let acknowledged = Arc::new(Mutex::new(Vec::new()));
        let mut queue = Queue::default();
        for index in 0..3 {
            queue.reserve(1).await.unwrap();
            queue.push(
                message(index, 1, &acknowledged),
                "topic",
                Box::pin(async move {
                    anyhow::ensure!(index != 1, "receipt rejected");
                    Ok(())
                }),
            );
        }
        assert!(queue
            .finish()
            .await
            .unwrap_err()
            .to_string()
            .contains("receipt rejected"));
        drop(queue);
        assert_eq!(*acknowledged.lock().unwrap(), [0]);
    }

    #[tokio::test]
    async fn pulsar_receipts_bound_message_count_and_payload_bytes() {
        let acknowledged = Arc::new(Mutex::new(Vec::new()));
        let mut queue = Queue::default();
        for index in 0..MAX_MESSAGES {
            queue.reserve(0).await.unwrap();
            queue.push(
                message(index, 0, &acknowledged),
                "topic",
                Box::pin(async { Ok(()) }),
            );
        }
        assert!(acknowledged.lock().unwrap().is_empty());
        queue.reserve(0).await.unwrap();
        assert_eq!(*acknowledged.lock().unwrap(), [0]);
        queue.finish().await.unwrap();
        for index in 0..2 {
            queue.reserve(MAX_BYTES).await.unwrap();
            queue.push(
                message(index, MAX_BYTES, &acknowledged),
                "topic",
                Box::pin(async { Ok(()) }),
            );
            assert_eq!(queue.pending.len(), 1);
            assert_eq!(queue.bytes, MAX_BYTES);
        }
        queue.reserve(MAX_BYTES + 1).await.unwrap();
        queue.push(
            message(2, MAX_BYTES + 1, &acknowledged),
            "topic",
            Box::pin(async { Ok(()) }),
        );
        queue.reserve(0).await.unwrap();
        assert!(queue.pending.is_empty());
        assert_eq!(queue.bytes, 0);
    }
}
