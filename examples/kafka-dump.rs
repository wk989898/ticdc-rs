//! Bounded integration-test consumer: read each requested partition through the
//! high watermark observed at startup; preserve raw Open Protocol bytes.
use anyhow::{ensure, Context, Result};
use base64::{engine::general_purpose::STANDARD, Engine};
use bbtree::unsync::BBTreeMap;
use rdkafka::{
    config::ClientConfig,
    consumer::{Consumer, StreamConsumer},
    Message, Offset, TopicPartitionList,
};
use std::time::Duration;
#[tokio::main]
async fn main() -> Result<()> {
    let args: Vec<String> = std::env::args().collect();
    ensure!(
        args.len() == 3,
        "usage: kafka-dump BROKERS TOPIC[,TOPIC...]"
    );
    let consumer: StreamConsumer = ClientConfig::new()
        .set("bootstrap.servers", &args[1])
        .set("group.id", "ticdc-rs-test-dump")
        .set("enable.auto.commit", "false")
        .set("enable.partition.eof", "false")
        .create()?;
    let mut ends = BBTreeMap::new();
    let mut assignment = TopicPartitionList::new();
    for topic in args[2].split(',') {
        let meta = consumer.fetch_metadata(Some(topic), Duration::from_secs(5))?;
        let meta = meta
            .topics()
            .iter()
            .find(|t| t.name() == topic)
            .context("missing topic")?;
        ensure!(meta.error().is_none(), "topic metadata: {:?}", meta.error());
        for part in meta.partitions() {
            let (low, high) =
                consumer.fetch_watermarks(topic, part.id(), Duration::from_secs(5))?;
            if low < high {
                ends.insert((topic.to_string(), part.id()), high);
                assignment.add_partition_offset(topic, part.id(), Offset::Offset(low))?;
            }
        }
    }
    if ends.is_empty() {
        return Ok(());
    }
    consumer.assign(&assignment)?;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    while !ends.is_empty() {
        let message = tokio::time::timeout_at(deadline, consumer.recv()).await??;
        let key = (message.topic().to_string(), message.partition());
        if let Some(end) = ends.get(&key) {
            if message.offset() < *end {
                println!(
                    "{}",
                    serde_json::json!({"topic":message.topic(),"partition":message.partition(),"offset":message.offset(),"key_null":message.key().is_none(),"value_null":message.payload().is_none(),"key":STANDARD.encode(message.key().unwrap_or_default()),"value":STANDARD.encode(message.payload().unwrap_or_default())})
                );
            }
            if message.offset() + 1 >= *end {
                ends.remove(&key);
            }
        }
    }
    Ok(())
}
