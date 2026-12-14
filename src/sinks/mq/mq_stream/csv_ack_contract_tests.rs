#[tokio::test]
async fn original_csv_callback_waits_for_durable_file_metadata_and_preserves_failed_windows() {
    use crate::storage::csv::decoder::tests as csv;
    use base64::{engine::general_purpose::STANDARD, Engine};
    use serde_json::json;
    let root = "TestCSVAppendRowChangedEventWithCallback";
    let records = csv::observations(root);
    let input = &records.iter().find(|r| r["kind"] == "append_txn").unwrap()["data"]["input"];
    let (_, source_values) = csv::source(input);
    assert_eq!(source_values.len(), 1);
    let expected = &records
        .iter()
        .find(|r| r["kind"] == "build" && !r["data"]["messages"].as_array().unwrap().is_empty())
        .unwrap()["data"]["messages"][0];
    let ts = input["commit_ts"].as_u64().unwrap();
    let original_id = input["physical_table_id"].as_i64().unwrap();
    let mut schema = input["table_info"].clone();
    schema["id"] = json!(1);
    let table = Table::from_value_mode(&schema, "test", "table1", true).unwrap();
    let native = &input["rows"][0]["after"];
    let mut key = table.prefix.clone();
    key.extend_from_slice(&(native["handle"].as_i64().unwrap() as u64 ^ (1 << 63)).to_be_bytes());
    let row = Row {
        key,
        start_ts: ts - 1,
        commit_ts: ts,
        r#type: 3,
        op_type: 1,
        value: csv::bytes(&native["row_v2"]),
        ..Default::default()
    };
    for fail_publication in [false, true] {
        let mut fixture = Fixture::new(vec![(row.clone(), Plan::ORIGINAL)]).await;
        fixture.tables[0] = table.clone();
        fixture.pipeline.resolve(&[1], ts);
        let directory = fixture.root.join("csv-original");
        let sink = csv::file_sink(&directory, &table).await;
        sink.rows(&table, &[]).await.unwrap();
        assert!(csv::csv_files(&directory).is_empty());
        assert_eq!(fixture.pipeline.checkpoint, 5);
        assert_eq!(fixture.pipeline.store.first(ts).await.unwrap(), Some(ts));
        let refs = fixture.tables[..1].iter().collect::<Vec<_>>();
        let output = sink.clone();
        let destination = table.clone();
        let applied = stream_with(
            &refs,
            &fixture.jobs,
            &mut fixture.pipeline,
            5,
            ts,
            &mut fixture.control,
            &mut fixture.pd,
            move |_, rows| {
                let output = output.clone();
                let table = destination.clone();
                async move { output.rows(&table, &rows).await }
            },
        )
        .await
        .unwrap();
        assert_eq!(applied, 1);
        assert!(csv::csv_files(&directory).is_empty());
        assert_eq!(fixture.pipeline.checkpoint, 5);
        if fail_publication {
            csv::invalidate_metadata(&sink).await;
            assert!(sink.resolved(ts).await.is_err());
            assert_eq!(fixture.pipeline.checkpoint, 5);
            assert_eq!(fixture.pipeline.store.first(ts).await.unwrap(), Some(ts));
            let written = csv::csv_files(&directory);
            assert_eq!(written.len(), 1);
            assert_eq!(written[0].1, csv::bytes(&expected["value"]));
            std::fs::remove_file(directory.join("metadata")).unwrap();
            sink.resolved(ts).await.unwrap();
            assert_eq!(csv::csv_files(&directory), written);
        } else {
            sink.resolved(ts).await.unwrap();
        }
        let files = csv::csv_files(&directory);
        assert_eq!(files.len(), 1);
        assert_eq!(files[0].1, csv::bytes(&expected["value"]));
        let published: serde_json::Value =
            serde_json::from_slice(&std::fs::read(directory.join("metadata")).unwrap()).unwrap();
        assert_eq!(published["checkpoint-ts"], ts);
        assert_eq!(fixture.pipeline.checkpoint, 5);
        fixture.pipeline.acknowledge(ts).await.unwrap();
        assert_eq!(fixture.pipeline.checkpoint, ts);
        assert_eq!(fixture.pipeline.store.first(ts).await.unwrap(), None);
        println!(
            "CSV_CALLBACK_CONTRACT {}",
            json!({"root":root,"fail_publication":fail_publication,"original_dynamic_assertions":records.iter().filter(|r|r["kind"]=="assertion").count(),"source_native_fields_checked":source_values.len(),"original_source_table_id":original_id,"owned_source_table_id":1,"commit_ts":ts,"rows":applied,"exact_original_file_bytes":true,"file_value":STANDARD.encode(&files[0].1),"published_metadata":published,"empty_batch_emitted_no_data":true,"buffered_delivery_did_not_acknowledge":true,"durable_metadata_preceded_source_ack":true,"failed_window_retained_and_recovered_without_rewriting":fail_publication})
        );
        drop(sink);
        fixture.close().await;
    }
}
