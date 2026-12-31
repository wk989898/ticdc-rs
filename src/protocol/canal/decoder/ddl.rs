use super::*;
use crate::open::decoder::Blocked;
use serde::Serialize;

#[derive(Debug, Serialize)]
pub struct DdlEvent {
    pub commit_ts: u64,
    pub schema: String,
    pub table: String,
    pub query: String,
    pub action: u64,
    pub blocked: Blocked,
    pub extra_schema: Option<String>,
    pub extra_table: Option<String>,
}

impl Decoder {
    pub fn next_ddl_event(&self) -> Result<DdlEvent> {
        let message = self
            .next
            .as_ref()
            .context("call has_next before consuming Canal DDL")?;
        ensure!(
            message.kind() == MessageType::Ddl,
            "Canal message is not DDL"
        );
        let commit_ts = message.commit_ts()?;
        let (action, barrier_query) = action::parse_query(&message.query)?;
        // This shared implementation registers the header's table ID before
        // selecting the source table's barrier for rename/exchange operations.
        let (blocked, extra) = self
            .state
            .tables
            .lock()
            .map_err(|_| anyhow::anyhow!("Canal table state lock poisoned"))?
            .ddl(&message.schema, &message.table, action, &barrier_query)?;
        self.observe_ddl(&message.schema, &message.table, commit_ts)?;
        let (extra_schema, extra_table) = match extra {
            Some((schema, table)) => {
                self.observe_ddl(&schema, &table, commit_ts)?;
                (Some(schema), Some(table))
            }
            None => (None, None),
        };
        Ok(DdlEvent {
            commit_ts,
            schema: message.schema.clone(),
            table: message.table.clone(),
            query: message.query.clone(),
            action,
            blocked,
            extra_schema,
            extra_table,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::compat::collections::BTreeMap;
    use crate::open::decoder::Influence;
    use serde_json::json;

    fn check(event: &DdlEvent, expected: &Value, label: &str) {
        assert_eq!(
            event.commit_ts,
            expected["finished_ts"].as_u64().unwrap(),
            "{label}"
        );
        assert_eq!(
            event.schema,
            expected["schema_name"].as_str().unwrap(),
            "{label}"
        );
        assert_eq!(
            event.table,
            expected["table_name"].as_str().unwrap(),
            "{label}"
        );
        assert_eq!(event.query, expected["query"].as_str().unwrap(), "{label}");
        assert_eq!(Some(event.action), expected["type"].as_u64(), "{label}");
        let influence = match event.blocked.influence {
            Influence::All => 0,
            Influence::Database => 1,
            Influence::Normal => 2,
        };
        assert_eq!(
            Some(influence),
            expected["blocked_tables"]["InfluenceType"].as_u64(),
            "{label}"
        );
        let identifiers = expected["blocked_tables"]["TableIDs"]
            .as_array()
            .map_or(Vec::new(), |ids| {
                ids.iter().map(|id| id.as_i64().unwrap()).collect()
            });
        assert_eq!(event.blocked.table_ids, identifiers, "{label}");
        assert_eq!(
            event.extra_schema.as_deref().unwrap_or(""),
            expected["extra_schema_name"].as_str().unwrap(),
            "{label}"
        );
        assert_eq!(
            event.extra_table.as_deref().unwrap_or(""),
            expected["extra_table_name"].as_str().unwrap(),
            "{label}"
        );
    }

    fn add(decoder: &mut Decoder, value: &Value) {
        decoder
            .add_key_value(&[], &serde_json::to_vec(value).unwrap())
            .unwrap();
    }

    #[test]
    fn native_ddl_events_preserve_actions_barriers_routes_and_rejections() {
        let matrix: Value = serde_json::from_str(include_str!(
            "../../../../tests/fixtures/canal-DDL-extended-native.json"
        ))
        .unwrap();
        let (mut consumed, mut rejected) = (0, 0);
        for row in matrix["records"].as_array().unwrap() {
            let input = &row["input"];
            let label = input["label"].as_str().unwrap();
            let mut decoder = Decoder::new(true, Compression::None, 32 << 20).unwrap();
            for seed in input["seeds"].as_array().unwrap() {
                add(
                    &mut decoder,
                    &json!({"database":seed["schema"],"table":seed["table"],"type":"INSERT",
                "mysqlType":{"id":"int"},"pkNames":["id"],"data":[{"id":"1"}],"_tidb":{"commitTs":100}}),
                );
                assert_eq!(decoder.has_next().unwrap(), Some(MessageType::Row));
                let _ = decoder.next_dml_message().unwrap();
            }
            add(
                &mut decoder,
                &json!({"database":input["schema"],"table":input["table"],"isDdl":true,"type":"QUERY",
            "sql":input["sql"],"_tidb":{"commitTs":200}}),
            );
            assert_eq!(decoder.has_next().unwrap(), Some(MessageType::Ddl));
            let event = decoder.next_ddl_event();
            if row["event"].is_null() {
                assert!(event.is_err(), "native rejected {label}: {event:?}");
                rejected += 1;
            } else {
                check(
                    &event.unwrap_or_else(|error| panic!("{label}: {error:#}")),
                    &row["event"],
                    label,
                );
                consumed += 1;
            }
        }
        assert_eq!((consumed, rejected), (261, 72));
        println!("CANAL_NATIVE_DDL_EVENTS 333 cases;261 events;72 rejections;duplicate exchange IDs preserved");
    }

    #[test]
    fn complete_native_decoder_traces_preserve_ddl_dml_compression_and_watermarks() {
        let fixtures: Vec<Value> = serde_json::from_str(include_str!(
            "../../../../tests/fixtures/canal-full-decoder-native.json"
        ))
        .unwrap();
        let (mut materialized, mut fields, mut ddls, mut watermarks) = (0, 0, 0, 0);
        for fixture in &fixtures {
            let tables = SharedTables::default();
            let mut decoders = BTreeMap::new();
            let mut messages = BTreeMap::new();
            let mut active = String::new();
            for step in fixture["steps"].as_array().unwrap() {
                let d = &step["data"];
                let label = format!("{} {}", fixture["root"], step["sequence"]);
                match step["kind"].as_str().unwrap() {
                    "new_decoder" => {
                        let compression = match d["config"]["LargeMessageHandle"]
                            ["large-message-handle-compression"]
                            .as_str()
                            .unwrap()
                        {
                            "" | "none" => Compression::None,
                            "snappy" => Compression::Snappy,
                            "lz4" => Compression::Lz4,
                            other => panic!("unhandled native compression {other}"),
                        };
                        decoders.insert(
                            d["object_id"].as_str().unwrap().to_owned(),
                            Decoder::with_tables(
                                d["config"]["EnableTiDBExtension"].as_bool().unwrap(),
                                compression,
                                32 << 20,
                                Arc::clone(&tables),
                            )
                            .unwrap(),
                        );
                    }
                    "decoder_input" => {
                        let bytes: Vec<u8> = serde_json::from_value(d["bytes"].clone()).unwrap();
                        decoders
                            .get_mut(d["decoder_id"].as_str().unwrap())
                            .unwrap()
                            .add_key_value(&[], &bytes)
                            .unwrap();
                    }
                    "has_next" => {
                        active = d["decoder_id"].as_str().unwrap().to_owned();
                        let kind = decoders.get_mut(&active).unwrap().has_next().unwrap();
                        assert_eq!(kind.is_some(), d["exists"].as_bool().unwrap(), "{label}");
                        if let Some(kind) = kind {
                            let number = match kind {
                                MessageType::Row => 1,
                                MessageType::Ddl => 2,
                                MessageType::Resolved => 3,
                            };
                            assert_eq!(Some(number), d["type"].as_u64(), "{label}");
                        }
                    }
                    "decoded_dml_message" => {
                        let message = decoders
                            .get(d["decoder_id"].as_str().unwrap())
                            .unwrap()
                            .next_dml_message()
                            .unwrap();
                        assert_eq!(message.table_id, d["table_id"].as_i64().unwrap(), "{label}");
                        assert_eq!(
                            message.commit_ts,
                            d["commit_ts"].as_u64().unwrap(),
                            "{label}"
                        );
                        assert_eq!(message.schema, d["schema"].as_str().unwrap(), "{label}");
                        assert_eq!(message.table, d["table"].as_str().unwrap(), "{label}");
                        messages.insert(d["message_id"].as_str().unwrap().to_owned(), message);
                    }
                    "materialized_dml" => {
                        let event = messages
                            .get(d["message_id"].as_str().unwrap())
                            .unwrap()
                            .materialize()
                            .unwrap();
                        assert_eq!(event.table_info(), &d["table_info"], "{label}");
                        assert_eq!(event.table_id, d["table_id"].as_i64().unwrap(), "{label}");
                        assert_eq!(event.commit_ts, d["commit_ts"].as_u64().unwrap(), "{label}");
                        assert_eq!(event.schema, d["schema"].as_str().unwrap(), "{label}");
                        assert_eq!(event.table, d["table"].as_str().unwrap(), "{label}");
                        let expected = &d["rows"][0];
                        let kind = match event.kind {
                            RowKind::Delete => 0,
                            RowKind::Insert => 1,
                            RowKind::Update => 2,
                        };
                        assert_eq!(Some(kind), expected["row_type"].as_u64(), "{label}");
                        for (side, actual) in [("after", &event.columns), ("before", &event.before)]
                        {
                            if expected[side].is_null() {
                                assert!(actual.is_none(), "{label}");
                                continue;
                            }
                            let actual = actual.as_ref().unwrap();
                            let expected = expected[side].as_array().unwrap();
                            assert_eq!(actual.len(), expected.len(), "{label}");
                            for ((actual, expected), field) in
                                actual.iter().zip(expected).zip(&event.metadata.fields)
                            {
                                assert_eq!(
                                    actual.name,
                                    expected["name"].as_str().unwrap(),
                                    "{label}"
                                );
                                assert_eq!(
                                    Some(actual.mysql_type),
                                    expected["tp"].as_u64(),
                                    "{label}"
                                );
                                assert_eq!(
                                    Some(actual.flags),
                                    expected["flags"].as_u64(),
                                    "{label}"
                                );
                                assert_eq!(
                                    super::super::stream_tests::scalar(&actual.value, field.length),
                                    expected["value"],
                                    "{label} {}",
                                    actual.name
                                );
                                fields += 1;
                            }
                        }
                        materialized += 1;
                    }
                    "decoded_ddl" => {
                        check(
                            &decoders.get(&active).unwrap().next_ddl_event().unwrap(),
                            &d["original_event"]["value"],
                            &label,
                        );
                        ddls += 1;
                    }
                    "decoded_checkpoint" => {
                        assert_eq!(
                            decoders
                                .get(&active)
                                .unwrap()
                                .next_resolved_event()
                                .unwrap(),
                            d["commit_ts"].as_u64().unwrap(),
                            "{label}"
                        );
                        watermarks += 1;
                    }
                    other => panic!("unhandled native operation {other}"),
                }
            }
        }
        assert_eq!(
            (fixtures.len(), materialized, fields, ddls, watermarks),
            (26, 41, 843, 17, 3)
        );
        println!("CANAL_NATIVE_FULL_DECODER 26 roots;41 DML;843 fields;17 DDL;3 watermarks;original compressed bytes replayed");
    }

    fn row(table: &str, ts: u64, added: bool) -> Value {
        let mut message = json!({"database":"test","table":table,"type":"INSERT","mysqlType":{"id":"int"},
        "pkNames":["id"],"data":[{"id":"1"}],"_tidb":{"commitTs":ts}});
        if added {
            message["mysqlType"]["added"] = json!("int");
            message["data"][0]["added"] = json!("2");
        }
        message
    }

    fn materialize(decoder: &mut Decoder, message: &Value) -> DmlEvent {
        add(decoder, message);
        assert_eq!(decoder.has_next().unwrap(), Some(MessageType::Row));
        decoder.next_dml_message().unwrap().materialize().unwrap()
    }

    #[test]
    fn rename_ddl_updates_both_schema_epochs_and_preserves_late_row_identity() {
        let mut decoder = Decoder::new(true, Compression::None, 8192).unwrap();
        let first = materialize(&mut decoder, &row("src", 100, false));
        add(
            &mut decoder,
            &json!({"database":"test","table":"dst","isDdl":true,"type":"RENAME",
        "sql":"RENAME TABLE src TO dst","_tidb":{"commitTs":200}}),
        );
        assert_eq!(decoder.has_next().unwrap(), Some(MessageType::Ddl));
        let ddl = decoder.next_ddl_event().unwrap();
        assert_eq!(ddl.blocked.table_ids, [first.table_id]);
        let changed = materialize(&mut decoder, &row("src", 300, true));
        let late = materialize(&mut decoder, &row("src", 100, false));
        assert_eq!(changed.columns.as_ref().unwrap().len(), 2);
        assert!(!Arc::ptr_eq(&first.metadata, &changed.metadata));
        assert!(Arc::ptr_eq(&first.metadata, &late.metadata));
        let target = materialize(&mut decoder, &row("dst", 300, true));
        let boundary = materialize(&mut decoder, &row("dst", 200, false));
        assert_eq!(target.columns.as_ref().unwrap().len(), 2);
        assert_eq!(boundary.columns.as_ref().unwrap().len(), 1);
        assert!(!Arc::ptr_eq(&target.metadata, &boundary.metadata));
    }
}
