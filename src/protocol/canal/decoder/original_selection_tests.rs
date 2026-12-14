use super::*;
use crate::{canal::row_batch, codec::Table};
use base64::{engine::general_purpose::STANDARD, Engine};
use std::{
    io::{BufRead, BufReader},
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    },
};

fn records(root: &str) -> Vec<Value> {
    let compressed =
        include_bytes!("../../../../tests/fixtures/canal-original-selection-contracts.jsonl.gz");
    BufReader::new(flate2::read::GzDecoder::new(compressed.as_slice()))
        .lines()
        .map(|line| serde_json::from_str::<Value>(&line.unwrap()).unwrap())
        .filter(|record| record["root"] == root)
        .collect()
}

fn operation<'a>(records: &'a [Value], kind: &str) -> &'a Value {
    let mut matched = records.iter().filter(|r| r["kind"] == kind);
    let record = matched.next().unwrap();
    assert!(matched.next().is_none(), "duplicate {kind}");
    &record["data"]
}

fn document(raw: &[u8]) -> Value {
    let mut document: Value = serde_json::from_slice(raw).unwrap();
    assert!(document["ts"].as_u64().unwrap() > 0);
    document.as_object_mut().unwrap().remove("ts");
    document
}

fn replay(root: &str, selected: bool) {
    let records = records(root);
    let assertions: Vec<_> = records
        .iter()
        .filter(|record| record["kind"] == "assertion")
        .collect();
    assert_eq!(assertions.len(), if selected { 12 } else { 8 });
    assert!(assertions
        .iter()
        .all(|record| record["data"]["original_assertion_passed"] == true));

    let constructor = operation(&records, "new_row_encoder");
    assert_eq!(constructor["returned_non_nil"], true);
    assert!(constructor["error"].is_null());
    let native_config = &constructor["config"];
    assert_eq!(native_config["Protocol"], 5);
    let config = crate::canal::Config {
        content_compatible: native_config["ContentCompatible"].as_bool().unwrap(),
        enable_tidb_extension: native_config["EnableTiDBExtension"].as_bool().unwrap(),
        only_output_updated_columns: native_config["OnlyOutputUpdatedColumns"].as_bool().unwrap(),
        ..Default::default()
    };
    let limit = native_config["MaxMessageBytes"].as_u64().unwrap() as usize;
    let append = operation(&records, "append_row");
    assert!(append["error"].is_null());
    let input = &append["input"];
    let mut table = Table::from_value_mode(
        &input["table_info"],
        input["source_schema"].as_str().unwrap(),
        input["source_table"].as_str().unwrap(),
        true,
    )
    .unwrap();
    table
        .set_target(crate::table_route::Name::new(
            input["target_schema"].as_str().unwrap(),
            input["target_table"].as_str().unwrap(),
        ))
        .unwrap();
    assert!(input["before"].is_null());
    let native_row = &input["after"];
    assert_eq!(native_row["native_reencoded_same_chunk"], true);
    assert_eq!(
        native_row["synthetic_key_is_not_physical_TiKV_capture"],
        true
    );
    // The observer reencodes all chunk columns. Its lookup handle is independent
    // of RowEvent.RowKey, including for this nonclustered composite primary key.
    assert_eq!(input["table_info"]["is_common_handle"], false);
    let mut lookup_key = vec![b't'];
    lookup_key.extend_from_slice(&((table.id as u64) ^ (1 << 63)).to_be_bytes());
    lookup_key.extend_from_slice(b"_r");
    lookup_key.extend_from_slice(
        &((native_row["handle"].as_i64().unwrap() as u64) ^ (1 << 63)).to_be_bytes(),
    );
    let after = table
        .wire_values(
            &lookup_key,
            &STANDARD
                .decode(native_row["row_v2"].as_str().unwrap())
                .unwrap(),
        )
        .unwrap();
    assert_eq!(after.len(), native_row["columns"].as_array().unwrap().len());
    let row_key = STANDARD.decode(input["row_key"].as_str().unwrap()).unwrap();
    let selectors = selected.then(|| {
        // Exact selector from the original TestDMLEventWithColumnSelector.
        crate::column_selector::Spec::from_replica(&serde_json::json!({
            "sink": {"column_selectors": [{"matcher": ["test.*"], "columns": ["a"]}]}
        }))
        .unwrap()
        .unwrap()
        .compile(None)
        .unwrap()
    });
    let selector = selectors
        .as_ref()
        .and_then(|selectors| selectors.get(&table));
    assert_eq!(selector.is_some(), selected);

    let callbacks = Arc::new(AtomicUsize::new(0));
    let mut encoder = row_batch::Encoder::new(&config, limit);
    encoder
        .append(row_batch::Event {
            table: &table,
            commit_ts: input["commit_ts"].as_u64().unwrap(),
            after: Some(&after),
            before: None,
            row_key: Some(&row_key),
            selector,
            callback: Some({
                let callbacks = Arc::clone(&callbacks);
                Arc::new(move || {
                    callbacks.fetch_add(1, Ordering::SeqCst);
                })
            }),
        })
        .unwrap();
    let expected_messages = operation(&records, "build")["messages"].as_array().unwrap();
    let mut messages = encoder.build();
    assert_eq!(messages.len(), expected_messages.len());
    assert_eq!(messages.len(), 1);
    let message = messages.pop().unwrap();
    assert_eq!(message.rows, 1);
    assert_eq!(expected_messages[0]["rows"], 1);
    assert_eq!(expected_messages[0]["callback_non_nil"], true);
    assert_eq!(callbacks.load(Ordering::SeqCst), 0);
    // Supplemental Rust callback-presence check. Original no-op hooks were unused.
    message.post_flush();
    assert_eq!(callbacks.load(Ordering::SeqCst), 1);
    assert!(message.packet.key.is_empty());
    assert_eq!(
        document(&message.packet.value),
        document(
            &STANDARD
                .decode(expected_messages[0]["value"].as_str().unwrap())
                .unwrap()
        )
    );
    assert!(encoder.build().is_empty());

    let constructor = operation(&records, "new_decoder");
    assert_eq!(constructor["returned_non_nil"], true);
    assert!(constructor["error"].is_null());
    let mut decoder = Decoder::new(config.enable_tidb_extension, Compression::None, limit).unwrap();
    let native_input = operation(&records, "decoder_input");
    assert_eq!(
        document(&message.packet.value),
        document(
            &STANDARD
                .decode(native_input["value"].as_str().unwrap())
                .unwrap()
        )
    );
    decoder
        .add_key_value(&message.packet.key, &message.packet.value)
        .unwrap();
    let native_next = operation(&records, "has_next");
    assert_eq!(native_next["exists"], true);
    assert_eq!(native_next["type"], 1);
    assert_eq!(decoder.has_next().unwrap(), Some(MessageType::Row));
    let message = decoder.next_dml_message().unwrap();
    let native_message = operation(&records, "decoded_dml_message");
    assert_eq!(Some(message.table_id), native_message["table_id"].as_i64());
    assert_eq!(
        Some(message.commit_ts),
        native_message["commit_ts"].as_u64()
    );
    assert_eq!(message.schema, native_message["schema"].as_str().unwrap());
    assert_eq!(message.table, native_message["table"].as_str().unwrap());
    assert_eq!(message.kind, RowKind::Insert);
    let event = message.materialize().unwrap();
    let canonical: Vec<Value> = serde_json::from_str(include_str!(
        "../../../../tests/fixtures/canal-DML-stream-native.json"
    ))
    .unwrap();
    let trace = canonical
        .iter()
        .find(|trace| trace["root"] == root)
        .unwrap();
    let native = operation(trace["steps"].as_array().unwrap(), "materialized_dml");
    assert_eq!(event.table_info(), &native["table_info"]);
    assert_eq!(Some(event.table_id), native["table_id"].as_i64());
    assert_eq!(Some(event.commit_ts), native["commit_ts"].as_u64());
    assert_eq!(event.schema, native["schema"].as_str().unwrap());
    assert_eq!(event.table, native["table"].as_str().unwrap());
    assert_eq!(event.kind, RowKind::Insert);
    assert!(event.before.is_none());
    assert!(!event.partial);
    let actual = event.columns.as_ref().unwrap();
    let expected = native["rows"][0]["after"].as_array().unwrap();
    assert_eq!(actual.len(), expected.len());
    for ((column, field), expected) in actual.iter().zip(&event.metadata.fields).zip(expected) {
        assert_eq!(column.name, expected["name"].as_str().unwrap());
        assert_eq!(Some(column.mysql_type), expected["tp"].as_u64());
        assert_eq!(Some(column.flags), expected["flags"].as_u64());
        let scalar = super::stream_tests::scalar(&column.value, field.length);
        assert_eq!(scalar, expected["value"]);
        let origin = native_row["columns"]
            .as_array()
            .unwrap()
            .iter()
            .find(|origin| origin["name"] == column.name)
            .unwrap();
        assert_eq!(Some(column.mysql_type), origin["type"].as_u64());
        assert_eq!(scalar["value"], origin["value"]);
    }
    if selected {
        assert_eq!(actual.len(), 1);
        assert_eq!(actual[0].name, "a");
        assert_eq!(
            super::stream_tests::scalar(&actual[0].value, event.metadata.fields[0].length)["value"],
            after[0]
        );
    } else {
        let comparison = operation(&records, "compare_row");
        assert_eq!(comparison["original_comparator_passed"], true);
        assert_eq!(
            actual.len(),
            comparison["origin_after"]["columns"]
                .as_array()
                .unwrap()
                .len()
        );
        assert_eq!(actual.len(), 3);
        assert_eq!(input["table_info"]["pk_is_handle"], false);
        assert_eq!(native_row["synthetic_handle"], true);
    }
    println!("CANAL_RUST_POST_FLUSH_PRESENCE {root};1 callback;original Go hook was not invoked");
    println!("CANAL_ORIGINAL_SELECTION {root};1 complete packet;1 materialized row;{} exact native fields", actual.len());
}

#[test]
fn original_dml_event_with_column_selector() {
    replay("TestDMLEventWithColumnSelector", true);
}

#[test]
fn original_dml_multiple_primary_keys() {
    replay("TestDMLMultiplePK", false);
}
