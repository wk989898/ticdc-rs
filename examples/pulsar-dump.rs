//! Bounded raw reader through each physical partition's observed high watermark.
use anyhow::{ensure, Context, Result};
use base64::{engine::general_purpose::STANDARD, Engine};
use pulsar::{
    consumer::InitialPosition, reader::Reader, Authentication, ConsumerOptions, Pulsar,
    TokioExecutor,
};
use std::time::Duration;
use tokio_stream::StreamExt;
#[tokio::main]
async fn main() -> Result<()> {
    let args: Vec<_> = std::env::args().collect();
    ensure!(
        args.len() == 3,
        "usage: pulsar-dump BROKER TOPIC[,TOPIC...]"
    );
    let mut builder = Pulsar::builder(&args[1], TokioExecutor);
    if let Ok(token) = std::env::var("PULSAR_TEST_AUTH_TOKEN") {
        builder = builder.with_auth(Authentication {
            name: "token".into(),
            data: token.into_bytes(),
        });
    }
    let client: Pulsar<_> = builder.build().await?;
    for topic in args[2].split(',') {
        for (index, (physical, _)) in client
            .lookup_partitioned_topic(topic)
            .await?
            .into_iter()
            .enumerate()
        {
            let mut reader: Reader<Vec<u8>, _> = client
                .reader()
                .with_topic(&physical)
                .with_options(
                    ConsumerOptions::default().with_initial_position(InitialPosition::Earliest),
                )
                .into_reader()
                .await?;
            let end = reader.get_last_message_id().await?;
            if end.entry_id == u64::MAX {
                continue;
            }
            let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
            loop {
                let message = tokio::time::timeout_at(deadline, reader.next())
                    .await?
                    .context("Pulsar reader closed before high watermark")??;
                let id = message.message_id();
                println!(
                    "{}",
                    serde_json::json!({"topic":topic,"physical_topic":physical,"partition":index,"ledger":id.ledger_id,"entry":id.entry_id,"producer":message.metadata().producer_name,"key":message.key(),"value":STANDARD.encode(&message.payload.data)})
                );
                if (id.ledger_id, id.entry_id) >= (end.ledger_id, end.entry_id) {
                    break;
                }
            }
        }
    }
    Ok(())
}
