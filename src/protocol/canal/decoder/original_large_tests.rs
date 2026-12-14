use super::*;
use crate::{
    canal::{row_batch, Config},
    claim_check::{Publisher, Reader, Spec},
    codec::Table,
};
use base64::{engine::general_purpose::STANDARD, Engine};
use std::{
    io::{BufRead, BufReader},
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    },
};

fn records(root: &str) -> Vec<Value> {
    let bytes =
        include_bytes!("../../../../tests/fixtures/canal-original-large-message-contracts.jsonl.gz");
    let records: Vec<Value> = BufReader::new(flate2::read::GzDecoder::new(bytes.as_slice()))
        .lines()
        .map(|line| serde_json::from_str(&line.unwrap()).unwrap())
        .filter(|record: &Value| record["root"] == root)
        .collect();
    assert_eq!(
        records.len(),
        match root {
            "TestDMLMessageTooLarge" => 6,
            "TestMessageLargeHandleKeyOnly" => 20,
            "TestLargeMessageClaimCheck" => 19,
            _ => panic!("unknown original root"),
        }
    );
    assert!(records
        .iter()
        .filter(|row| row["kind"] == "assertion")
        .all(|row| row["data"]["original_assertion_passed"] == true));
    records
}

fn operation<'a>(records: &'a [Value], kind: &str) -> &'a Value {
    let mut found = records.iter().filter(|row| row["kind"] == kind);
    let result = &found.next().unwrap()["data"];
    assert!(found.next().is_none(), "duplicate {kind}");
    result
}

fn config(native: &Value, claim: Option<Spec>) -> (Config, usize, Compression) {
    assert!(native["error"].is_null());
    assert_eq!(native["returned_non_nil"], true);
    let raw = &native["config"];
    assert_eq!(raw["Protocol"], 5);
    assert_eq!(raw["EnableTiDBExtension"], true);
    let large = &raw["LargeMessageHandle"];
    let compression = match large["large-message-handle-compression"].as_str().unwrap() {
        "none" => Compression::None,
        "snappy" => Compression::Snappy,
        _ => panic!("unexpected native compression"),
    };
    let option = large["large-message-handle-option"].as_str().unwrap();
    assert_eq!(claim.is_some(), option == "claim-check");
    if claim.is_some() {
        assert_eq!(
            large["claim-check-storage-uri"],
            "file:///tmp/canal-json-claim-check"
        );
        assert_eq!(large["claim-check-raw-value"], false);
    }
    let config = Config {
        enable_tidb_extension: raw["EnableTiDBExtension"].as_bool().unwrap(),
        content_compatible: raw["ContentCompatible"].as_bool().unwrap(),
        only_output_updated_columns: raw["OnlyOutputUpdatedColumns"].as_bool().unwrap(),
        large_message: (option != "none").then_some(crate::large_message::Spec {
            compression,
            handle_key_only: option == "handle-key-only",
            claim_check: claim,
        }),
        ..Default::default()
    };
    if let Some(large) = &config.large_message {
        large.validate(config.enable_tidb_extension).unwrap();
    }
    (
        config,
        raw["MaxMessageBytes"].as_u64().unwrap() as usize,
        compression,
    )
}

fn mounted(input: &Value) -> (Table, Vec<Value>, Vec<u8>) {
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
    let native = &input["after"];
    assert_eq!(native["native_reencoded_same_chunk"], true);
    assert_eq!(native["synthetic_key_is_not_physical_TiKV_capture"], true);
    let mut lookup = vec![b't'];
    lookup.extend_from_slice(&((table.id as u64) ^ (1 << 63)).to_be_bytes());
    lookup.extend_from_slice(b"_r");
    lookup.extend_from_slice(
        &((native["handle"].as_i64().unwrap() as u64) ^ (1 << 63)).to_be_bytes(),
    );
    let after = table
        .wire_values(
            &lookup,
            &STANDARD.decode(native["row_v2"].as_str().unwrap()).unwrap(),
        )
        .unwrap();
    assert_eq!(after.len(), native["columns"].as_array().unwrap().len());
    let key = STANDARD.decode(input["row_key"].as_str().unwrap()).unwrap();
    (table, after, key)
}

fn document(bytes: &[u8], compression: Compression, claim: bool) -> Value {
    let bytes = match compression {
        Compression::None => bytes.to_vec(),
        Compression::Snappy => snap::raw::Decoder::new().decompress_vec(bytes).unwrap(),
        Compression::Lz4 => unreachable!(),
    };
    let mut value: Value = serde_json::from_slice(&bytes).unwrap();
    assert!(value["ts"].as_u64().unwrap() > 0);
    value.as_object_mut().unwrap().remove("ts");
    if claim {
        let location = value["_tidb"]["claimCheckLocation"].as_str().unwrap();
        assert!(location.starts_with("file://"));
        let name = location.rsplit('/').next().unwrap();
        assert!(name.ends_with(".json"));
        uuid::Uuid::parse_str(name.strip_suffix(".json").unwrap()).unwrap();
        value["_tidb"]["claimCheckLocation"] = Value::String("$CLAIM".into());
    }
    value
}

#[test]
fn original_dml_message_too_large() {
    let records = records("TestDMLMessageTooLarge");
    let (config, limit, _) = config(operation(&records, "new_row_encoder"), None);
    assert_eq!(limit, 300);
    let append = operation(&records, "append_row");
    assert!(append["error"]["text"]
        .as_str()
        .unwrap()
        .starts_with("[CDC:ErrMessageTooLarge]"));
    let input = &append["input"];
    let (table, after, key) = mounted(input);
    assert_eq!(after.len(), 60);
    let mut encoder = row_batch::Encoder::new(&config, limit);
    let error = encoder
        .append(row_batch::Event {
            table: &table,
            commit_ts: input["commit_ts"].as_u64().unwrap(),
            after: Some(&after),
            before: None,
            row_key: Some(&key),
            selector: None,
            callback: Some(Arc::new(|| panic!("rejected row acknowledged"))),
        })
        .unwrap_err();
    let error = error
        .downcast_ref::<crate::large_message::TooLarge>()
        .unwrap();
    assert!(error.0 > error.1);
    assert_eq!(error.1, limit);
    assert!(encoder.build().is_empty());
    println!("CANAL_ORIGINAL_LARGE TestDMLMessageTooLarge;60 source fields;typed ErrMessageTooLarge;no message");
}

async fn round_trip(root: &str, claim: bool) {
    let records = records(root);
    let directory = claim.then(|| {
        std::env::var_os("TMPDIR")
            .map(std::path::PathBuf::from)
            .unwrap_or_else(std::env::temp_dir)
            .join(format!("canal-original-claim-{}", uuid::Uuid::new_v4()))
    });
    let spec = directory.as_ref().map(|directory| Spec {
        storage_uri: format!("file://{}", directory.display()),
        raw_value: false,
    });
    let publisher = if let Some(spec) = &spec {
        Some(Publisher::open(spec.clone()).await.unwrap())
    } else {
        None
    };
    let (config, limit, compression) = config(operation(&records, "new_row_encoder"), spec.clone());
    assert_eq!(limit, if claim { 1000 } else { 300 });
    let append = operation(&records, "append_row");
    assert!(append["error"].is_null());
    let input = &append["input"];
    let (table, after, key) = mounted(input);
    assert_eq!(after.len(), if claim { 40 } else { 60 });
    let callbacks = Arc::new(AtomicUsize::new(0));
    let mut encoder = row_batch::Encoder::new(&config, limit);
    encoder
        .append(row_batch::Event {
            table: &table,
            commit_ts: input["commit_ts"].as_u64().unwrap(),
            after: Some(&after),
            before: None,
            row_key: Some(&key),
            selector: None,
            callback: Some({
                let callbacks = Arc::clone(&callbacks);
                Arc::new(move || {
                    callbacks.fetch_add(1, Ordering::SeqCst);
                })
            }),
        })
        .unwrap();
    let mut messages = encoder.build();
    let native_messages = operation(&records, "build")["messages"].as_array().unwrap();
    assert_eq!(messages.len(), native_messages.len());
    assert_eq!(messages.len(), 1);
    let message = messages.pop().unwrap();
    assert_eq!(message.rows, 1);
    assert_eq!(native_messages[0]["rows"], 1);
    assert_eq!(native_messages[0]["callback_non_nil"], true);
    assert!(message.packet.key.is_empty());
    assert_eq!(
        document(&message.packet.value, compression, claim),
        document(
            &STANDARD
                .decode(native_messages[0]["value"].as_str().unwrap())
                .unwrap(),
            compression,
            claim
        )
    );
    assert_eq!(
        document(&message.packet.value, compression, claim),
        document(
            &STANDARD
                .decode(
                    operation(&records, "decoder_input")["value"]
                        .as_str()
                        .unwrap()
                )
                .unwrap(),
            compression,
            claim
        )
    );
    crate::canal::check_reference(&message.packet, limit).unwrap();
    if let Some(publisher) = &publisher {
        let pending = message.packet.claim.as_ref().unwrap();
        assert_eq!(
            pending.location,
            spec.as_ref().unwrap().location(&pending.name).unwrap()
        );
        publisher.publish(pending).await.unwrap();
        assert_eq!(
            tokio::fs::read(directory.as_ref().unwrap().join(&pending.name))
                .await
                .unwrap(),
            pending.bytes
        );
        // The Go object itself was not retained. This is a fresh Rust publication.
    } else {
        assert!(message.packet.claim.is_none());
    }
    assert_eq!(callbacks.load(Ordering::SeqCst), 0);
    message.post_flush();
    assert_eq!(callbacks.load(Ordering::SeqCst), 1);
    assert!(encoder.build().is_empty());
    let constructor = operation(&records, "new_decoder");
    assert_eq!(constructor["returned_non_nil"], true);
    assert!(constructor["error"].is_null());
    // Broker record limits do not constrain the expanded external row size.
    let reader = if let Some(spec) = &spec {
        Some(Arc::new(
            Reader::open(spec.clone(), 32 << 20).await.unwrap(),
        ))
    } else {
        None
    };
    let mut decoder =
        Decoder::with_claim_check(true, compression, 32 << 20, SharedTables::default(), reader)
            .unwrap();
    decoder
        .add_key_value(&message.packet.key, &message.packet.value)
        .unwrap();
    let next = operation(&records, "has_next");
    assert_eq!(next["exists"], true);
    assert_eq!(next["type"], 1);
    assert_eq!(decoder.has_next().unwrap(), Some(MessageType::Row));
    let decoded = decoder.next_dml_message().unwrap();
    let native_message = operation(&records, "decoded_dml_message");
    assert_eq!(Some(decoded.table_id), native_message["table_id"].as_i64());
    assert_eq!(
        Some(decoded.commit_ts),
        native_message["commit_ts"].as_u64()
    );
    assert_eq!(decoded.schema, native_message["schema"].as_str().unwrap());
    assert_eq!(decoded.table, native_message["table"].as_str().unwrap());
    assert_eq!(decoded.kind, RowKind::Insert);
    let event = decoded.materialize_async().await.unwrap();
    let canonical: Vec<Value> = serde_json::from_str(include_str!(
        "../../../../tests/fixtures/canal-original-large-message-native.json"
    ))
    .unwrap();
    let native = &canonical
        .iter()
        .find(|entry| entry["root"] == root)
        .unwrap()["data"];
    assert_eq!(event.table_info(), &native["table_info"]);
    assert_eq!(Some(event.table_id), native["table_id"].as_i64());
    assert_eq!(Some(event.commit_ts), native["commit_ts"].as_u64());
    assert_eq!(event.schema, native["schema"].as_str().unwrap());
    assert_eq!(event.table, native["table"].as_str().unwrap());
    assert_eq!(event.kind, RowKind::Insert);
    assert!(event.before.is_none());
    assert_eq!(event.partial, !claim);
    let actual = event.columns.as_ref().unwrap();
    let expected = native["rows"][0]["after"].as_array().unwrap();
    assert_eq!(actual.len(), expected.len());
    for ((column, field), expected) in actual.iter().zip(&event.metadata.fields).zip(expected) {
        assert_eq!(column.name, expected["name"].as_str().unwrap());
        assert_eq!(Some(column.mysql_type), expected["tp"].as_u64());
        assert_eq!(Some(column.flags), expected["flags"].as_u64());
        assert_eq!(
            stream_tests::scalar(&column.value, field.length),
            expected["value"],
            "{root}: {}",
            column.name
        );
    }
    if claim {
        assert_eq!(actual.len(), 40);
        assert_eq!(
            operation(&records, "compare_row")["original_comparator_passed"],
            true
        );
        let origin: Vec<Value> = serde_json::from_str(include_str!(
            "../../../../tests/fixtures/canal-original-large-message-comparison.json"
        ))
        .unwrap();
        assert_eq!(origin.len(), actual.len());
        for (column, field) in actual.iter().zip(&event.metadata.fields) {
            let expected = origin
                .iter()
                .find(|origin| origin["name"] == column.name)
                .unwrap();
            assert_eq!(Some(column.mysql_type), expected["tp"].as_u64());
            let mut actual = stream_tests::scalar(&column.value, field.length);
            let mut expected = expected["value"].clone();
            if column.mysql_type == 16 {
                // Go BinaryLiteral.Compare ignores leading zero bytes.
                actual.as_object_mut().unwrap().remove("native_literal_hex");
                expected
                    .as_object_mut()
                    .unwrap()
                    .remove("native_literal_hex");
            }
            assert_eq!(actual, expected, "original CompareRow: {}", column.name);
        }
    } else {
        assert_eq!(actual.len(), 1);
        assert_eq!(actual[0].name, "a");
        let offset = table
            .columns
            .iter()
            .position(|col| col.name == "a")
            .unwrap();
        assert_eq!(
            stream_tests::scalar(&actual[0].value, event.metadata.fields[0].length)["value"],
            after[offset]
        );
    }
    if let Some(directory) = directory {
        drop(decoder);
        drop(publisher);
        tokio::fs::remove_dir_all(directory).await.unwrap();
    }
    println!("CANAL_RUST_POST_FLUSH_PRESENCE {root};1 callback;original Go hook was not invoked");
    println!("CANAL_ORIGINAL_LARGE {root};1 complete reference packet;1 materialized row;{} exact native fields;fresh_Rust_claim_publication={claim}", actual.len());
}

#[tokio::test]
async fn original_message_large_handle_key_only() {
    round_trip("TestMessageLargeHandleKeyOnly", false).await;
}

#[tokio::test]
async fn original_large_message_claim_check() {
    round_trip("TestLargeMessageClaimCheck", true).await;
}
