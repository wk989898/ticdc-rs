use super::*;
use crate::{
    canal::{self, row_batch, Config},
    claim_check::{Publisher, Reader, Spec},
    codec::Table,
    message::Message,
};
use base64::{engine::general_purpose::STANDARD, Engine};
use std::{
    collections::BTreeMap,
    io::{BufRead, BufReader, Read},
    path::Path,
};

fn records(root: &str) -> Vec<Value> {
    let raw = include_bytes!("../../../../tests/fixtures/canal-original-eight-E2E-contracts.jsonl.gz");
    BufReader::new(flate2::read::GzDecoder::new(raw.as_slice()))
        .lines()
        .map(|line| serde_json::from_str::<Value>(&line.unwrap()).unwrap())
        .filter(|record| record["root"] == root)
        .collect()
}

fn row_kind(kind: RowKind) -> u64 {
    match kind {
        RowKind::Delete => 0,
        RowKind::Insert => 1,
        RowKind::Update => 2,
    }
}

fn configuration(native: &Value, root: Option<&Path>) -> (Config, usize, Compression) {
    assert!(native["error"].is_null());
    assert_eq!(native["returned_non_nil"], true);
    let raw = &native["config"];
    assert_eq!(raw["Protocol"], 5);
    let large = &raw["LargeMessageHandle"];
    let compression = match large["large-message-handle-compression"].as_str().unwrap() {
        "none" => Compression::None,
        "snappy" => Compression::Snappy,
        "lz4" => Compression::Lz4,
        other => panic!("unexpected native compression {other}"),
    };
    let option = large["large-message-handle-option"].as_str().unwrap();
    let claim_check = (option == "claim-check").then(|| {
        assert_eq!(
            large["claim-check-storage-uri"],
            "file:///tmp/canal-json-claim-check"
        );
        Spec {
            storage_uri: format!("file://{}", root.unwrap().display()),
            raw_value: large["claim-check-raw-value"].as_bool().unwrap(),
        }
    });
    let config = Config {
        enable_tidb_extension: raw["EnableTiDBExtension"].as_bool().unwrap(),
        content_compatible: raw["ContentCompatible"].as_bool().unwrap(),
        only_output_updated_columns: raw["OnlyOutputUpdatedColumns"].as_bool().unwrap(),
        large_message: (compression != Compression::None || option != "none").then_some(
            crate::large_message::Spec {
                compression,
                handle_key_only: option == "handle-key-only",
                claim_check,
            },
        ),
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

fn document(bytes: &[u8], compression: Compression, claim: bool) -> Value {
    let bytes = match compression {
        Compression::None => bytes.to_vec(),
        Compression::Snappy => snap::raw::Decoder::new().decompress_vec(bytes).unwrap(),
        Compression::Lz4 => {
            let mut result = Vec::new();
            lz4_flex::frame::FrameDecoder::new(bytes)
                .read_to_end(&mut result)
                .unwrap();
            result
        }
    };
    let mut value: Value = serde_json::from_slice(&bytes).unwrap();
    assert!(value["ts"].as_u64().unwrap() > 0);
    value.as_object_mut().unwrap().remove("ts");
    if claim {
        let location = value["_tidb"]["claimCheckLocation"].as_str().unwrap();
        assert!(location.starts_with("file://"));
        let name = location.rsplit('/').next().unwrap();
        uuid::Uuid::parse_str(name.strip_suffix(".json").unwrap()).unwrap();
        value["_tidb"]["claimCheckLocation"] = Value::String("$CLAIM".into());
    }
    value
}

fn compare_packet(actual: &Message, native: &Value, compression: Compression) {
    assert!(actual.key.is_empty());
    assert!(native["key"].is_null());
    assert_eq!(native["callback_non_nil"], false);
    let claim = actual.claim.is_some();
    assert_eq!(
        document(&actual.value, compression, claim),
        document(
            &STANDARD.decode(native["value"].as_str().unwrap()).unwrap(),
            compression,
            claim
        )
    );
}

fn table(input: &Value) -> Table {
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
    table
}

fn values(table: &Table, native: &Value) -> Option<Vec<Value>> {
    if native.is_null() {
        return None;
    }
    assert_eq!(native["native_reencoded_same_chunk"], true);
    assert_eq!(native["synthetic_key_is_not_physical_TiKV_capture"], true);
    let mut lookup = vec![b't'];
    lookup.extend_from_slice(&((table.id as u64) ^ (1 << 63)).to_be_bytes());
    lookup.extend_from_slice(b"_r");
    lookup.extend_from_slice(
        &((native["handle"].as_i64().unwrap() as u64) ^ (1 << 63)).to_be_bytes(),
    );
    Some(
        table
            .wire_values(
                &lookup,
                &STANDARD.decode(native["row_v2"].as_str().unwrap()).unwrap(),
            )
            .unwrap(),
    )
}

fn materialized(actual: &DmlEvent, native: &Value) -> usize {
    assert_eq!(actual.table_info(), &native["table_info"]);
    assert_eq!(Some(actual.table_id), native["table_id"].as_i64());
    assert_eq!(Some(actual.commit_ts), native["commit_ts"].as_u64());
    assert_eq!(actual.schema, native["schema"].as_str().unwrap());
    assert_eq!(actual.table, native["table"].as_str().unwrap());
    assert!(!actual.partial);
    let row = &native["rows"][0];
    assert_eq!(Some(row_kind(actual.kind)), row["row_type"].as_u64());
    let mut fields = 0;
    for (side, columns) in [("after", &actual.columns), ("before", &actual.before)] {
        if row[side].is_null() {
            assert!(columns.is_none());
            continue;
        }
        let columns = columns.as_ref().unwrap();
        let expected = row[side].as_array().unwrap();
        assert_eq!(columns.len(), expected.len());
        for ((column, expected), metadata) in
            columns.iter().zip(expected).zip(&actual.metadata.fields)
        {
            assert_eq!(column.name, expected["name"].as_str().unwrap());
            assert_eq!(Some(column.mysql_type), expected["tp"].as_u64());
            assert_eq!(Some(column.flags), expected["flags"].as_u64());
            assert_eq!(
                stream_tests::scalar(&column.value, metadata.length),
                expected["value"],
                "{}",
                column.name
            );
            fields += 1;
        }
    }
    fields
}

fn compare_original(actual: &DmlEvent, expected: &Value) {
    for (side, columns) in [("after", &actual.columns), ("before", &actual.before)] {
        if expected[side].is_null() {
            assert!(columns.is_none());
            continue;
        }
        let columns = columns.as_ref().unwrap();
        let original = expected[side].as_array().unwrap();
        assert_eq!(columns.len(), original.len());
        for (column, metadata) in columns.iter().zip(&actual.metadata.fields) {
            let original = original
                .iter()
                .find(|entry| entry["name"] == column.name)
                .unwrap();
            assert_eq!(Some(column.mysql_type), original["tp"].as_u64());
            let mut actual = stream_tests::scalar(&column.value, metadata.length);
            let mut expected = original["value"].clone();
            if column.mysql_type == 16 {
                actual.as_object_mut().unwrap().remove("native_literal_hex");
                expected
                    .as_object_mut()
                    .unwrap()
                    .remove("native_literal_hex");
            } else if column.mysql_type == 254 && original["flags"].as_u64().unwrap() & 128 != 0 {
                // Go compares binary CHAR prefixes up to the shorter length.
                let a = actual["hex"].as_str().unwrap();
                let b = expected["hex"].as_str().unwrap();
                let length = a.len().min(b.len());
                assert_eq!(&a[..length], &b[..length]);
                continue;
            }
            assert_eq!(
                actual, expected,
                "original CompareRow {side}: {}",
                column.name
            );
        }
    }
}

async fn replay(root: &str, expected: (usize, usize, usize, usize, usize, usize)) {
    let records = records(root);
    assert!(records
        .iter()
        .filter(|record| record["kind"] == "assertion")
        .all(|record| record["data"]["original_assertion_passed"] == true));
    let uses_claim = records.iter().any(|record| {
        record["kind"] == "new_row_encoder"
            && record["data"]["config"]["LargeMessageHandle"]["large-message-handle-option"]
                == "claim-check"
    });
    let directory = uses_claim.then(|| {
        std::env::var_os("TMPDIR")
            .map(std::path::PathBuf::from)
            .unwrap_or_else(std::env::temp_dir)
            .join(format!("canal-original-E2E-{}", uuid::Uuid::new_v4()))
    });
    let configurations: BTreeMap<String, (Config, usize, Compression)> = records
        .iter()
        .filter(|record| record["kind"] == "new_row_encoder")
        .map(|record| {
            (
                record["data"]["object_id"].as_str().unwrap().to_owned(),
                configuration(&record["data"], directory.as_deref()),
            )
        })
        .collect();
    let native: Vec<Value> = serde_json::from_str(include_str!(
        "../../../../tests/fixtures/canal-original-eight-E2E-native.json"
    ))
    .unwrap();
    let comparisons: Vec<Value> = serde_json::from_str(include_str!(
        "../../../../tests/fixtures/canal-original-eight-E2E-comparison.json"
    ))
    .unwrap();
    let tables = SharedTables::default();
    let mut encoders = BTreeMap::<String, row_batch::Encoder<'_>>::new();
    let mut publishers = BTreeMap::<String, Publisher>::new();
    let mut decoders = BTreeMap::<String, Decoder>::new();
    let mut messages = BTreeMap::<String, DmlMessage>::new();
    let mut events = Vec::<DmlEvent>::new();
    let mut active = String::new();
    let mut pending = None::<(Message, Compression)>;
    let mut last_document = Value::Null;
    let (mut packets, mut ddls, mut watermarks, mut rows, mut fields, mut claims) =
        (0, 0, 0, 0, 0, 0);
    let mut original_comparisons = 0;
    for record in &records {
        let data = &record["data"];
        match record["kind"].as_str().unwrap() {
            "assertion" => {}
            "new_row_encoder" => {
                let id = data["object_id"].as_str().unwrap();
                let (config, limit, _) = configurations.get(id).unwrap();
                encoders.insert(id.to_owned(), row_batch::Encoder::new(config, *limit));
                if let Some(spec) = config
                    .large_message
                    .as_ref()
                    .and_then(|large| large.claim_check.as_ref())
                {
                    publishers.insert(id.to_owned(), Publisher::open(spec.clone()).await.unwrap());
                }
            }
            "new_decoder" => {
                let (config, _, compression) = configuration(data, directory.as_deref());
                let spec = config
                    .large_message
                    .as_ref()
                    .and_then(|large| large.claim_check.as_ref());
                let reader = if let Some(spec) = spec {
                    Some(Arc::new(
                        Reader::open(spec.clone(), 32 << 20).await.unwrap(),
                    ))
                } else {
                    None
                };
                // The key-only root supplies an inert Go sql.DB and never
                // materializes or queries it. Only HasNext and packet maps follow.
                if root == "TestNewCanalJSONMessageHandleKeyOnly4LargeMessage" {
                    assert_eq!(data["upstream_DB_nil"], false);
                }
                decoders.insert(
                    data["object_id"].as_str().unwrap().to_owned(),
                    Decoder::with_claim_check(
                        config.enable_tidb_extension,
                        compression,
                        32 << 20,
                        Arc::clone(&tables),
                        reader,
                    )
                    .unwrap(),
                );
            }
            "append_row" => {
                assert!(data["error"].is_null());
                let input = &data["input"];
                let table = table(input);
                let after = values(&table, &input["after"]);
                let before = values(&table, &input["before"]);
                let key = input["row_key"]
                    .as_str()
                    .map(|key| STANDARD.decode(key).unwrap());
                encoders
                    .get_mut(data["encoder_id"].as_str().unwrap())
                    .unwrap()
                    .append(row_batch::Event {
                        table: &table,
                        commit_ts: input["commit_ts"].as_u64().unwrap(),
                        after: after.as_deref(),
                        before: before.as_deref(),
                        row_key: key.as_deref(),
                        selector: None,
                        callback: None,
                    })
                    .unwrap();
            }
            "build" => {
                let id = data["encoder_id"].as_str().unwrap();
                let mut built = encoders.get_mut(id).unwrap().build();
                let native = data["messages"].as_array().unwrap();
                assert_eq!(built.len(), native.len());
                assert_eq!(built.len(), 1);
                let message = built.pop().unwrap();
                assert_eq!(message.rows, 1);
                assert_eq!(native[0]["rows"], 1);
                let (config, limit, compression) = configurations.get(id).unwrap();
                compare_packet(&message.packet, &native[0], *compression);
                if let Some(claim) = &message.packet.claim {
                    let spec = config
                        .large_message
                        .as_ref()
                        .unwrap()
                        .claim_check
                        .as_ref()
                        .unwrap();
                    assert_eq!(claim.location, spec.location(&claim.name).unwrap());
                    publishers.get(id).unwrap().publish(claim).await.unwrap();
                    assert_eq!(
                        tokio::fs::read(directory.as_ref().unwrap().join(&claim.name))
                            .await
                            .unwrap(),
                        claim.bytes
                    );
                    claims += 1;
                }
                canal::check_reference(&message.packet, *limit).unwrap();
                assert!(pending.replace((message.packet, *compression)).is_none());
                assert!(encoders.get_mut(id).unwrap().build().is_empty());
                packets += 1;
            }
            "encode_ddl" => {
                assert!(data["error"].is_null());
                let (config, limit, compression) = configurations
                    .get(data["encoder_id"].as_str().unwrap())
                    .unwrap();
                let input = &data["input"];
                let message = canal::ddl(
                    input["target_schema"].as_str().unwrap(),
                    input["target_table"].as_str().unwrap(),
                    input["commit_ts"].as_u64().unwrap(),
                    input["type"].as_u64().unwrap(),
                    input["query"].as_str().unwrap(),
                    config,
                    *limit,
                )
                .unwrap();
                compare_packet(&message, &data["message"], *compression);
                assert!(pending.replace((message, *compression)).is_none());
                ddls += 1;
            }
            "encode_checkpoint" => {
                assert!(data["error"].is_null());
                let (config, limit, compression) = configurations
                    .get(data["encoder_id"].as_str().unwrap())
                    .unwrap();
                let message = canal::resolved(data["commit_ts"].as_u64().unwrap(), config, *limit)
                    .unwrap()
                    .unwrap();
                compare_packet(&message, &data["message"], *compression);
                assert!(pending.replace((message, *compression)).is_none());
                watermarks += 1;
            }
            "decoder_input" => {
                let (message, compression) = pending.take().unwrap();
                let claim = message.claim.is_some();
                last_document = document(&message.value, compression, claim);
                assert_eq!(
                    last_document,
                    document(
                        &STANDARD.decode(data["value"].as_str().unwrap()).unwrap(),
                        compression,
                        claim
                    )
                );
                decoders
                    .get_mut(data["decoder_id"].as_str().unwrap())
                    .unwrap()
                    .add_key_value(&message.key, &message.value)
                    .unwrap();
            }
            "has_next" => {
                active = data["decoder_id"].as_str().unwrap().to_owned();
                let kind = decoders.get_mut(&active).unwrap().has_next().unwrap();
                assert_eq!(kind.is_some(), data["exists"].as_bool().unwrap());
                let kind = match kind.unwrap() {
                    MessageType::Row => 1,
                    MessageType::Ddl => 2,
                    MessageType::Resolved => 3,
                };
                assert_eq!(Some(kind), data["type"].as_u64());
                if root == "TestNewCanalJSONMessageHandleKeyOnly4LargeMessage" {
                    assert_eq!(last_document["_tidb"]["onlyHandleKey"], true);
                    let input = &records
                        .iter()
                        .find(|record| record["kind"] == "append_row")
                        .unwrap()["data"]["input"];
                    let table = table(input);
                    assert_eq!(table.columns.len(), 55);
                    for (offset, column) in table.columns.iter().enumerate() {
                        let handle = table.keys.iter().any(|(key, _)| *key == offset);
                        for map in [
                            &last_document["data"][0],
                            &last_document["sqlType"],
                            &last_document["mysqlType"],
                        ] {
                            assert_eq!(
                                map.as_object().unwrap().contains_key(&column.name),
                                handle,
                                "{}",
                                column.name
                            );
                        }
                    }
                }
            }
            "decoded_dml_message" => {
                let message = decoders.get(&active).unwrap().next_dml_message().unwrap();
                assert_eq!(Some(message.table_id), data["table_id"].as_i64());
                assert_eq!(Some(message.commit_ts), data["commit_ts"].as_u64());
                assert_eq!(message.schema, data["schema"].as_str().unwrap());
                assert_eq!(message.table, data["table"].as_str().unwrap());
                assert_eq!(Some(row_kind(message.kind)), data["row_type"].as_u64());
                messages.insert(data["message_id"].as_str().unwrap().to_owned(), message);
            }
            "materialized_dml" => {
                let event = messages
                    .get(data["message_id"].as_str().unwrap())
                    .unwrap()
                    .materialize_async()
                    .await
                    .unwrap();
                let expected = &native
                    .iter()
                    .find(|entry| entry["root"] == root && entry["sequence"] == record["sequence"])
                    .unwrap()["data"];
                fields += materialized(&event, expected);
                events.push(event);
                rows += 1;
            }
            "decoded_ddl" => {
                let event = decoders.get(&active).unwrap().next_ddl_event().unwrap();
                assert_eq!(Some(event.commit_ts), data["commit_ts"].as_u64());
                assert_eq!(event.schema, data["schema"].as_str().unwrap());
                assert_eq!(event.table, data["table"].as_str().unwrap());
                assert_eq!(event.query, data["query"].as_str().unwrap());
                assert_eq!(Some(event.action), data["type"].as_u64());
            }
            "decoded_checkpoint" => assert_eq!(
                Some(
                    decoders
                        .get(&active)
                        .unwrap()
                        .next_resolved_event()
                        .unwrap()
                ),
                data["commit_ts"].as_u64()
            ),
            "compare_row" => {
                assert_eq!(data["original_comparator_passed"], true);
                let expected = comparisons
                    .iter()
                    .find(|entry| entry["root"] == root && entry["sequence"] == record["sequence"])
                    .unwrap();
                compare_original(events.last().unwrap(), expected);
                original_comparisons += 1;
            }
            kind => panic!("unhandled original E2E operation {kind}"),
        }
    }
    assert!(pending.is_none());
    assert_eq!((packets, ddls, watermarks, rows, fields, claims), expected);
    drop(messages);
    drop(decoders);
    drop(publishers);
    if let Some(directory) = directory {
        tokio::fs::remove_dir_all(directory).await.unwrap();
    }
    println!("CANAL_ORIGINAL_E2E {root};{packets} row packets;{ddls} DDL packets;{watermarks} watermarks;{rows} rows;{fields} exact native fields;{claims} fresh claims;{original_comparisons} original comparisons;historical_Go_claim_bytes_retained=false");
}

#[tokio::test]
async fn original_dml_e2e() {
    replay("TestDMLE2E", (6, 2, 0, 6, 440, 0)).await;
}
#[tokio::test]
async fn original_canal_json_compression_e2e() {
    replay("TestCanalJSONCompressionE2E", (1, 1, 1, 1, 55, 0)).await;
}
#[tokio::test]
async fn original_canal_json_claim_check_e2e() {
    replay("TestCanalJSONClaimCheckE2E", (2, 0, 0, 2, 110, 2)).await;
}
#[tokio::test]
async fn original_message_handle_key_only_for_large_message() {
    replay(
        "TestNewCanalJSONMessageHandleKeyOnly4LargeMessage",
        (1, 0, 0, 0, 0, 0),
    )
    .await;
}
#[tokio::test]
async fn original_canal_json_content_compatible_e2e() {
    replay("TestCanalJSONContentCompatibleE2E", (3, 0, 0, 3, 220, 0)).await;
}
#[tokio::test]
async fn original_e2e_partition_table_by_hash() {
    replay("TestE2EPartitionTableByHash", (1, 1, 0, 1, 1, 0)).await;
}
#[tokio::test]
async fn original_e2e_partition_table_by_range() {
    replay("TestE2EPartitionTableByRange", (1, 1, 0, 1, 2, 0)).await;
}
#[tokio::test]
async fn original_e2e_partition_table() {
    replay("TestE2EPartitionTable", (6, 2, 0, 6, 12, 0)).await;
}
