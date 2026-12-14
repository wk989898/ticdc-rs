// Included in mq_stream::tests to exercise its actual store and delivery window.
async fn original_open_ack(root: &str, expected_rows: usize, expected_messages: usize) {
    use base64::{engine::general_purpose::STANDARD, Engine};
    use serde_json::{json, Value};
    let observations = include_str!("../../../../tests/fixtures/original-open-contract-go.jsonl")
        .lines()
        .map(|l| serde_json::from_str::<Value>(l).unwrap())
        .filter(|r| r["root"] == root)
        .collect::<Vec<_>>();
    let inputs = observations
        .iter()
        .filter(|r| r["kind"] == "append")
        .map(|r| &r["data"]["input"])
        .collect::<Vec<_>>();
    assert_eq!(inputs.len(), expected_rows);
    let original_id = inputs[0]["table_info"]["id"].as_i64().unwrap();
    let ts = inputs[0]["commit_ts"].as_u64().unwrap();
    assert!(inputs
        .iter()
        .all(|r| r["commit_ts"].as_u64() == Some(ts) && r["before"].is_null()));
    let mut schema = inputs[0]["table_info"].clone();
    schema["id"] = json!(1);
    let table = Table::from_value_mode(
        &schema,
        inputs[0]["source_schema"].as_str().unwrap(),
        inputs[0]["source_table"].as_str().unwrap(),
        true,
    )
    .unwrap();
    let events = inputs
        .iter()
        .map(|source| {
            let mut key = table.prefix.clone();
            key.extend_from_slice(
                &(source["after"]["handle"].as_i64().unwrap() as u64 ^ (1 << 63)).to_be_bytes(),
            );
            (
                Row {
                    key,
                    start_ts: ts - 1,
                    commit_ts: ts,
                    r#type: 3,
                    op_type: 1,
                    value: STANDARD
                        .decode(source["after"]["row_v2"].as_str().unwrap())
                        .unwrap(),
                    ..Default::default()
                },
                Plan::ORIGINAL,
            )
        })
        .collect::<Vec<_>>();
    let built = observations.iter().find(|r| r["kind"] == "build").unwrap()["data"]["messages"]
        .as_array()
        .unwrap();
    assert_eq!(built.len(), expected_messages);
    let cfg = &observations
        .iter()
        .find(|r| r["kind"] == "new_encoder")
        .unwrap()["data"]["config"];
    let max_bytes = cfg["MaxMessageBytes"].as_u64().unwrap() as usize;
    let max_batch = cfg["MaxBatchSize"].as_u64().unwrap() as usize;
    for fail_last in [false, true] {
        let mut fixture = Fixture::new(events.clone()).await;
        fixture.tables[0] = table.clone();
        fixture.pipeline.resolve(&[1], ts);
        assert_eq!(fixture.pipeline.checkpoint, 5);
        let refs = fixture.tables[..1].iter().collect::<Vec<_>>();
        let (sent, mut sent_rx) = tokio::sync::mpsc::unbounded_channel();
        let (confirm, confirm_rx) =
            tokio::sync::mpsc::unbounded_channel::<std::result::Result<(), std::io::Error>>();
        let confirmations = std::sync::Arc::new(tokio::sync::Mutex::new(confirm_rx));
        let delivery_table = table.clone();
        let mut operation = Box::pin(stream_with(
            &refs,
            &fixture.jobs,
            &mut fixture.pipeline,
            5,
            ts,
            &mut fixture.control,
            &mut fixture.pd,
            move |_, rows| {
                let sent = sent.clone();
                let confirmations = confirmations.clone();
                let table = delivery_table.clone();
                async move {
                    // This is the same row encoder and packet batcher used by MQ.
                    let frames = rows
                        .iter()
                        .map(|r| crate::open::row(&table, r, None))
                        .collect::<Result<Vec<_>>>()?
                        .into_iter()
                        .flatten()
                        .collect();
                    let packets = crate::open::packets(frames, max_bytes, max_batch)?;
                    for packet in packets {
                        sent.send((packet.key, packet.value)).unwrap();
                        confirmations
                            .lock()
                            .await
                            .recv()
                            .await
                            .expect("confirmation channel")?;
                    }
                    Ok(())
                }
            },
        ));
        for (number, expected) in built.iter().enumerate() {
            let (key, value) = tokio::select! {
                outcome=&mut operation=>panic!("delivery returned before acknowledgement: {outcome:?}"),
                packet=sent_rx.recv()=>packet.unwrap(),
            };
            assert_eq!(
                key,
                STANDARD.decode(expected["key"].as_str().unwrap()).unwrap()
            );
            assert_eq!(
                value,
                STANDARD
                    .decode(expected["value"].as_str().unwrap())
                    .unwrap()
            );
            // The production stream cannot report applied rows while its send
            // future is awaiting this packet's transport confirmation.
            assert!(
                tokio::time::timeout(std::time::Duration::from_millis(5), &mut operation)
                    .await
                    .is_err()
            );
            confirm
                .send(if fail_last && number + 1 == expected_messages {
                    Err(std::io::ErrorKind::BrokenPipe.into())
                } else {
                    Ok(())
                })
                .unwrap();
        }
        let outcome = tokio::time::timeout(std::time::Duration::from_secs(3), &mut operation)
            .await
            .unwrap();
        drop(operation);
        assert_eq!(fixture.pipeline.checkpoint, 5);
        assert_eq!(fixture.pipeline.store.first(ts).await.unwrap(), Some(ts));
        if fail_last {
            assert!(outcome.unwrap_err().is::<std::io::Error>());
        } else {
            assert_eq!(outcome.unwrap(), expected_rows as u64);
            fixture.pipeline.acknowledge(ts).await.unwrap();
            assert_eq!(fixture.pipeline.checkpoint, ts);
            assert_eq!(fixture.pipeline.store.first(ts).await.unwrap(), None);
        }
        println!(
            "OPEN_ACK_CONTRACT {}",
            json!({"root":root,"rows":expected_rows,"messages":expected_messages,"fail_last":fail_last,"original_source_table_id":original_id,"owned_source_table_id":1,"commit_ts":ts,"exact_original_packets":true,"delivery_waited_for_every_confirmation":true,"unacknowledged_window_preserved":true,"durable_checkpoint_advanced":!fail_last})
        );
        fixture.close().await;
    }
}

#[tokio::test]
async fn original_open_one_message_completion_fences_the_native_source_window() {
    original_open_ack("TestEncoderOneMessage", 1, 1).await;
}
#[tokio::test]
async fn original_open_multiple_message_completion_fences_the_native_source_window() {
    original_open_ack("TestEncoderMultipleMessage", 3, 2).await;
}
