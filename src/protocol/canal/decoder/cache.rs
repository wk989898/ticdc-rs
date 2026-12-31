//! Schema versions follow the DDL strictly preceding a DML timestamp.
use crate::compat::collections::BTreeMap;
use std::sync::Arc;

type Name = (String, String);

pub(super) struct Cache<T> {
    ddl: BTreeMap<Name, Vec<u64>>,
    schemas: BTreeMap<(Name, u64), Arc<T>>,
}

impl<T> Default for Cache<T> {
    fn default() -> Self {
        Self {
            ddl: BTreeMap::new(),
            schemas: BTreeMap::new(),
        }
    }
}

impl<T> Cache<T> {
    pub(super) fn observe_ddl(&mut self, schema: &str, table: &str, commit_ts: u64) {
        if schema.is_empty() || table.is_empty() || commit_ts == 0 {
            return;
        }
        let versions = self
            .ddl
            .entry((schema.to_owned(), table.to_owned()))
            .or_default();
        let index = versions.partition_point(|&known| known < commit_ts);
        if versions.get(index) != Some(&commit_ts) {
            versions.insert(index, commit_ts);
        }
    }

    pub(super) fn ddl_before(&self, schema: &str, table: &str, commit_ts: u64) -> u64 {
        if commit_ts == 0 {
            return 0;
        }
        let Some(versions) = self.ddl.get(&(schema.to_owned(), table.to_owned())) else {
            return 0;
        };
        // At the same timestamp, the original consumer flushes DML before DDL.
        let index = versions.partition_point(|&known| known < commit_ts);
        index
            .checked_sub(1)
            .map(|index| versions[index])
            .unwrap_or(0)
    }

    pub(super) fn get_or_try_insert_with<E>(
        &mut self,
        schema: &str,
        table: &str,
        commit_ts: u64,
        create: impl FnOnce() -> Result<T, E>,
    ) -> Result<Arc<T>, E> {
        let version = self.ddl_before(schema, table, commit_ts);
        let key = ((schema.to_owned(), table.to_owned()), version);
        if let Some(cached) = self.schemas.get(&key) {
            return Ok(Arc::clone(cached));
        }
        let created = Arc::new(create()?);
        self.schemas.insert(key, Arc::clone(&created));
        Ok(created)
    }
}

#[cfg(test)]
mod tests {
    use super::Cache;
    use crate::compat::collections::BTreeMap;
    use std::sync::Arc;

    enum Step {
        Ddl {
            schema: &'static str,
            table: &'static str,
            timestamp: u64,
        },
        Row {
            schema: &'static str,
            table: &'static str,
            timestamp: u64,
            columns: &'static [&'static str],
            expected: &'static [&'static str],
            identity: &'static str,
        },
    }

    include!("../../../../tests/fixtures/canal-cache-native.rs");

    fn replay(steps: &[Step]) {
        let mut cache = Cache::default();
        let mut observed = BTreeMap::<&str, Arc<Vec<&str>>>::new();
        let mut creations = 0;
        for step in steps {
            match *step {
                Step::Ddl {
                    schema,
                    table,
                    timestamp,
                } => cache.observe_ddl(schema, table, timestamp),
                Step::Row {
                    schema,
                    table,
                    timestamp,
                    columns,
                    expected,
                    identity,
                } => {
                    let schema = cache
                        .get_or_try_insert_with(schema, table, timestamp, || {
                            creations += 1;
                            Ok::<_, ()>(columns.to_vec())
                        })
                        .unwrap();
                    assert_eq!(schema.as_slice(), expected);
                    if let Some(previous) = observed.get(identity) {
                        assert!(Arc::ptr_eq(previous, &schema));
                    } else {
                        for previous in observed.values() {
                            assert!(!Arc::ptr_eq(previous, &schema));
                        }
                        observed.insert(identity, schema);
                    }
                }
            }
        }
        assert_eq!(observed.len(), 2);
        assert_eq!(creations, observed.len());
    }

    #[test]
    fn native_same_commit_ddl_boundary_preserves_schema_identity() {
        replay(SAME_COMMIT_BOUNDARY);
    }

    #[test]
    fn native_column_changes_retain_the_schema_for_late_rows() {
        replay(ACROSS_COLUMNS);
    }
}

#[cfg(test)]
mod original_contract_tests {
    use super::super::{
        schema, stream_tests, Compression, Decoder, DmlEvent, DmlMessage, MessageType, RowKind,
        SharedTables,
    };
    use super::Cache;
    use crate::compat::collections::{BTreeMap, BTreeSet};
    use crate::{
        canal::{self, row_batch, Config},
        codec::Table,
        message::Message,
    };
    use base64::{engine::general_purpose::STANDARD, Engine};
    use serde_json::Value;
    use std::{
        io::{BufRead, BufReader},
        sync::{
            atomic::{AtomicUsize, Ordering},
            Arc,
        },
    };

    fn records(root: &str) -> Vec<Value> {
        let raw = include_bytes!(
            "../../../../tests/fixtures/canal-original-event-cache-contracts.jsonl.gz"
        );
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

    fn document(raw: &[u8]) -> Value {
        let mut value: Value = serde_json::from_slice(raw).unwrap();
        assert!(value["ts"].as_u64().unwrap() > 0);
        value.as_object_mut().unwrap().remove("ts");
        value
    }

    fn compare_packet(actual: &Message, native: &Value) {
        assert!(actual.key.is_empty());
        assert!(native["key"].is_null());
        assert_eq!(
            document(&actual.value),
            document(&STANDARD.decode(native["value"].as_str().unwrap()).unwrap())
        );
    }

    fn configuration(native: &Value) -> (Config, usize) {
        assert!(native["error"].is_null());
        assert_eq!(native["returned_non_nil"], true);
        let config = &native["config"];
        assert_eq!(config["Protocol"], 5);
        (
            Config {
                enable_tidb_extension: config["EnableTiDBExtension"].as_bool().unwrap(),
                content_compatible: config["ContentCompatible"].as_bool().unwrap(),
                only_output_updated_columns: config["OnlyOutputUpdatedColumns"].as_bool().unwrap(),
                ..Default::default()
            },
            config["MaxMessageBytes"].as_u64().unwrap() as usize,
        )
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
                    expected["value"]
                );
                fields += 1;
            }
        }
        fields
    }

    fn compare_original_rows(actual: &DmlEvent, native: &Value) {
        assert_eq!(native["original_comparator_passed"], true);
        for (side, columns) in [("after", &actual.columns), ("before", &actual.before)] {
            let original = &native[format!("origin_{side}")];
            if original.is_null() {
                assert!(columns.is_none());
                continue;
            }
            let columns = columns.as_ref().unwrap();
            let original = original["columns"].as_array().unwrap();
            assert_eq!(columns.len(), original.len());
            for (column, field) in columns.iter().zip(&actual.metadata.fields) {
                let expected = original
                    .iter()
                    .find(|expected| expected["name"] == column.name)
                    .unwrap();
                assert_eq!(Some(column.mysql_type), expected["type"].as_u64());
                assert_eq!(
                    stream_tests::scalar(&column.value, field.length)["value"],
                    expected["value"]
                );
            }
        }
    }

    fn replay(root: &str, expected: (usize, usize, usize, usize, usize)) {
        let records = records(root);
        assert!(records
            .iter()
            .filter(|record| record["kind"] == "assertion")
            .all(|record| record["data"]["original_assertion_passed"] == true));
        let canonical: Vec<Value> = serde_json::from_str(include_str!(
            "../../../../tests/fixtures/canal-full-decoder-native.json"
        ))
        .unwrap();
        let trace = canonical
            .iter()
            .find(|trace| trace["root"] == root)
            .unwrap();
        let steps = trace["steps"].as_array().unwrap();
        let tables = SharedTables::default();
        let configurations: BTreeMap<String, (Config, usize)> = records
            .iter()
            .filter(|record| record["kind"] == "new_row_encoder")
            .map(|record| {
                let data = &record["data"];
                (
                    data["object_id"].as_str().unwrap().to_owned(),
                    configuration(data),
                )
            })
            .collect();
        let mut encoders = BTreeMap::<String, row_batch::Encoder<'_>>::new();
        let mut decoders = BTreeMap::<String, Decoder>::new();
        let mut messages = BTreeMap::<String, DmlMessage>::new();
        let mut pointers = BTreeMap::<String, Arc<schema::Schema>>::new();
        let mut events = Vec::<DmlEvent>::new();
        let mut active = String::new();
        let mut pending = None::<Message>;
        let callbacks = Arc::new(AtomicUsize::new(0));
        let (mut row_packets, mut ddl_packets, mut rows, mut ddls, mut fields) = (0, 0, 0, 0, 0);
        for record in &records {
            let data = &record["data"];
            match record["kind"].as_str().unwrap() {
                "assertion" => {}
                "new_row_encoder" => {
                    let (config, limit) = configurations
                        .get(data["object_id"].as_str().unwrap())
                        .unwrap();
                    let encoder = row_batch::Encoder::new(config, *limit);
                    encoders.insert(data["object_id"].as_str().unwrap().to_owned(), encoder);
                }
                "new_decoder" => {
                    let (config, limit) = configuration(data);
                    decoders.insert(
                        data["object_id"].as_str().unwrap().to_owned(),
                        Decoder::with_tables(
                            config.enable_tidb_extension,
                            Compression::None,
                            limit,
                            Arc::clone(&tables),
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
                    // The original delete copies a RowChange without changing its
                    // RowType tag. Row/PreRow presence defines the actual operation.
                    assert!(after.is_some() || before.is_some());
                    let key = STANDARD.decode(input["row_key"].as_str().unwrap()).unwrap();
                    encoders
                        .get_mut(data["encoder_id"].as_str().unwrap())
                        .unwrap()
                        .append(row_batch::Event {
                            table: &table,
                            commit_ts: input["commit_ts"].as_u64().unwrap(),
                            after: after.as_deref(),
                            before: before.as_deref(),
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
                }
                "build" => {
                    let encoder = encoders
                        .get_mut(data["encoder_id"].as_str().unwrap())
                        .unwrap();
                    let mut built = encoder.build();
                    let native = data["messages"].as_array().unwrap();
                    assert_eq!(built.len(), native.len());
                    assert_eq!(built.len(), 1);
                    let message = built.pop().unwrap();
                    assert_eq!(message.rows, 1);
                    assert_eq!(native[0]["callback_non_nil"], true);
                    let count = callbacks.load(Ordering::SeqCst);
                    assert_eq!(count, row_packets);
                    // Supplemental callback-presence check; original no-op hooks were unused.
                    message.post_flush();
                    assert_eq!(callbacks.load(Ordering::SeqCst), count + 1);
                    compare_packet(&message.packet, &native[0]);
                    assert!(pending.replace(message.packet).is_none());
                    assert!(encoder.build().is_empty());
                    row_packets += 1;
                }
                "encode_ddl" => {
                    assert!(data["error"].is_null());
                    let (config, limit) = configurations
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
                    compare_packet(&message, &data["message"]);
                    assert!(pending.replace(message).is_none());
                    ddl_packets += 1;
                }
                "decoder_input" => {
                    let native = STANDARD.decode(data["value"].as_str().unwrap()).unwrap();
                    let message = pending.take().unwrap_or_else(|| {
                        // This original cache test constructs and marshals messages
                        // directly. Exercise Rust serialization before decoding them.
                        let value: Value = serde_json::from_slice(&native).unwrap();
                        let value = serde_json::to_vec(&value).unwrap();
                        assert_eq!(
                            serde_json::from_slice::<Value>(&value).unwrap(),
                            serde_json::from_slice::<Value>(&native).unwrap()
                        );
                        Message {
                            key: Vec::new(),
                            value,
                            claim: None,
                            tombstone: false,
                            ..Default::default()
                        }
                    });
                    if root != "TestDecoderTableInfoCacheUsesDDLCommitTsAcrossColumnChanges" {
                        assert_eq!(document(&message.value), document(&native));
                    }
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
                    let native_kind = match kind.unwrap() {
                        MessageType::Row => 1,
                        MessageType::Ddl => 2,
                        MessageType::Resolved => 3,
                    };
                    assert_eq!(Some(native_kind), data["type"].as_u64());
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
                        .materialize()
                        .unwrap();
                    let native = &steps
                        .iter()
                        .find(|step| {
                            step["sequence"] == record["sequence"]
                                && step["kind"] == "materialized_dml"
                        })
                        .unwrap()["data"];
                    fields += materialized(&event, native);
                    let identity = native["table_info_pointer"].as_str().unwrap();
                    if let Some(previous) = pointers.get(identity) {
                        assert!(Arc::ptr_eq(previous, &event.metadata));
                    } else {
                        assert!(pointers
                            .values()
                            .all(|previous| !Arc::ptr_eq(previous, &event.metadata)));
                        pointers.insert(identity.to_owned(), Arc::clone(&event.metadata));
                    }
                    events.push(event);
                    rows += 1;
                }
                "decoded_ddl" => {
                    let actual = decoders.get(&active).unwrap().next_ddl_event().unwrap();
                    let native = &steps
                        .iter()
                        .find(|step| {
                            step["sequence"] == record["sequence"] && step["kind"] == "decoded_ddl"
                        })
                        .unwrap()["data"];
                    assert_eq!(Some(actual.commit_ts), native["commit_ts"].as_u64());
                    assert_eq!(actual.schema, native["schema"].as_str().unwrap());
                    assert_eq!(actual.table, native["table"].as_str().unwrap());
                    assert_eq!(actual.query, native["query"].as_str().unwrap());
                    assert_eq!(Some(actual.action), native["type"].as_u64());
                    let influence = match actual.blocked.influence {
                        crate::open::decoder::Influence::All => 0,
                        crate::open::decoder::Influence::Database => 1,
                        crate::open::decoder::Influence::Normal => 2,
                    };
                    let blocked = &native["original_event"]["value"]["blocked_tables"];
                    assert_eq!(Some(influence), blocked["InfluenceType"].as_u64());
                    let ids: Vec<i64> = blocked["TableIDs"]
                        .as_array()
                        .into_iter()
                        .flatten()
                        .map(|id| id.as_i64().unwrap())
                        .collect();
                    assert_eq!(actual.blocked.table_ids, ids);
                    ddls += 1;
                }
                "compare_row" => compare_original_rows(events.last().unwrap(), data),
                kind => panic!("unhandled original event/cache operation {kind}"),
            }
        }
        assert!(pending.is_none());
        assert_eq!((row_packets, ddl_packets, rows, ddls, fields), expected);
        if root == "TestDecoderTableInfoCacheUsesDDLCommitTsAcrossColumnChanges" {
            assert_eq!(events[0].table_id, events[1].table_id);
            assert_eq!(events[0].table_id, events[2].table_id);
            assert!(Arc::ptr_eq(&events[0].metadata, &events[2].metadata));
            assert!(!Arc::ptr_eq(&events[0].metadata, &events[1].metadata));
        }
        println!("CANAL_ORIGINAL_EVENT_CACHE {root};{row_packets} row packets;{ddl_packets} DDL packets;{rows} rows;{ddls} DDLs;{fields} exact native fields");
        println!("CANAL_RUST_POST_FLUSH_PRESENCE {root};{row_packets} callbacks;original hooks were not invoked");
    }

    #[test]
    fn original_dml_type_event() {
        replay("TestDMLTypeEvent", (4, 0, 4, 0, 12));
    }

    #[test]
    fn original_ddl_sequence() {
        replay("TestDDLSequence", (1, 5, 1, 5, 2));
    }

    #[test]
    fn original_cache_across_column_changes() {
        replay(
            "TestDecoderTableInfoCacheUsesDDLCommitTsAcrossColumnChanges",
            (0, 0, 3, 1, 7),
        );
    }

    #[test]
    fn original_cache_ddl_commit_timestamp_boundary() {
        let root = "TestDecoderTableInfoCacheUsesDDLCommitTsBoundary";
        let records = records(root);
        assert_eq!(records.len(), 5);
        assert!(records.iter().all(|record| record["kind"] == "assertion"
            && record["data"]["original_assertion_passed"] == true));
        let before = BTreeMap::from([
            ("data".to_owned(), "varchar(255)".to_owned()),
            ("id".to_owned(), "int".to_owned()),
            ("new_col".to_owned(), "int".to_owned()),
        ]);
        let after = BTreeMap::from([
            ("data".to_owned(), "varchar(255)".to_owned()),
            ("id".to_owned(), "int".to_owned()),
        ]);
        let tables = SharedTables::default();
        let primary = BTreeSet::from(["id".to_owned()]);
        let mut cache = Cache::<schema::Schema>::default();
        cache.observe_ddl("test", "table_5", 200);
        // Rust separates the real schema builder from the reusable versioned cache.
        let query = |cache: &mut Cache<schema::Schema>, ts, types: &BTreeMap<String, String>| {
            cache
                .get_or_try_insert_with("test", "table_5", ts, || {
                    let id = tables.lock().unwrap().track("test", "table_5").unwrap();
                    schema::build(id, "test", "table_5", types, &primary)
                })
                .unwrap()
        };
        let same_ts = query(&mut cache, 200, &before);
        let later = query(&mut cache, 300, &after);
        let late_same_ts = query(&mut cache, 200, &before);
        let names = |schema: &schema::Schema| -> Value {
            Value::Array(
                schema.native["cols"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|column| column["name"]["O"].clone())
                    .collect(),
            )
        };
        assert_eq!(names(&same_ts), records[0]["data"]["arguments"][0]["value"]);
        assert_eq!(names(&later), records[1]["data"]["arguments"][0]["value"]);
        assert_eq!(records[2]["data"]["helper"], "NotSame");
        assert!(!Arc::ptr_eq(&same_ts, &later));
        assert_eq!(records[3]["data"]["helper"], "Same");
        assert!(Arc::ptr_eq(&same_ts, &late_same_ts));
        let ddl = cache
            .ddl
            .get(&("test".to_owned(), "table_5".to_owned()))
            .unwrap();
        assert_eq!(
            serde_json::to_value(ddl).unwrap(),
            records[4]["data"]["arguments"][0]["value"]
        );
        println!("CANAL_ORIGINAL_CACHE_BOUNDARY 5 assertions;2 schemas;strict DDL timestamp boundary;pointer identity and stored DDL list compared");
    }
}
