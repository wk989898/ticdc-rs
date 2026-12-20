use super::*;
use base64::{engine::general_purpose::STANDARD, Engine};
use std::sync::OnceLock;

struct PrivateDirectory(std::path::PathBuf);
impl PrivateDirectory {
    fn new() -> Self {
        let path =
            std::env::temp_dir().join(format!("rust-simple-reader-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir(&path).unwrap();
        Self(path)
    }
    fn path(&self) -> &std::path::Path {
        &self.0
    }
}
impl Drop for PrivateDirectory {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn fixture() -> &'static Value {
    static FIXTURE: OnceLock<Value> = OnceLock::new();
    FIXTURE.get_or_init(|| {
        serde_json::from_str(include_str!(
            "../../../../tests/fixtures/simple-original-native.json"
        ))
        .unwrap()
    })
}
fn records() -> impl Iterator<Item = &'static Value> {
    fixture()["records"].as_array().unwrap().iter()
}
fn compression(config: &Value) -> crate::large_message::Compression {
    match config["LargeMessageHandle"]["large-message-handle-compression"]
        .as_str()
        .unwrap()
    {
        "none" => crate::large_message::Compression::None,
        "snappy" => crate::large_message::Compression::Snappy,
        "lz4" => crate::large_message::Compression::Lz4,
        other => panic!("unknown original compression {other}"),
    }
}
#[test]
fn native_wire_both_formats_and_all_compressions() {
    let mut pending = BTreeMap::new();
    let mut count = 0;
    for record in records() {
        let data = &record["data"];
        let decoder = &data["decoder"];
        let identity = (
            record["root"].as_str().unwrap(),
            decoder["identity"].as_str().unwrap_or_default(),
        );
        if record["kind"] == "add" {
            pending.insert(
                identity,
                STANDARD.decode(data["value"].as_str().unwrap()).unwrap(),
            );
        } else if record["kind"] == "has_next" {
            if data["has_next"] != true {
                assert!(!pending.contains_key(&identity));
                continue;
            }
            let bytes = pending.remove(&identity).unwrap();
            let config = &decoder["config"];
            let bytes = wire::decompress(compression(config), &bytes, 64 << 20).unwrap();
            let message = wire::parse(&bytes, config["EncodingFormat"] == "avro")
                .unwrap_or_else(|e| panic!("{}:{} {e:#}", record["root"], record["site"]));
            let expected = &decoder["message"];
            for name in [
                "type",
                "version",
                "commitTs",
                "buildTs",
                "tableID",
                "database",
                "table",
                "schemaVersion",
                "sql",
                "handleKeyOnly",
                "claimCheckLocation",
            ] {
                let empty = match name {
                    "version" | "commitTs" | "buildTs" | "schemaVersion" | "tableID" => json!(0),
                    "handleKeyOnly" => json!(false),
                    _ => json!(""),
                };
                let actual = message.get(name).unwrap_or(&empty);
                let expected = expected.get(name).unwrap_or(&empty);
                assert_eq!(
                    actual, expected,
                    "{}:{} {name}",
                    record["root"], record["site"]
                );
            }
            let kind = if !message["data"].is_null() || !message["old"].is_null() {
                1
            } else if message["type"] == "WATERMARK" {
                3
            } else {
                2
            };
            assert_eq!(data["kind"], kind);
            count += 1;
        }
    }
    assert_eq!(count, 344);
}
fn compare_schema(actual: &Schema, expected: &Value, site: &Value) {
    assert_eq!(
        actual.schema,
        expected["schema"].as_str().unwrap(),
        "{site}"
    );
    assert_eq!(actual.table, expected["table"].as_str().unwrap(), "{site}");
    assert_eq!(actual.native, expected["table_info"], "{site}");
    for (i, key) in ["pre_insert", "pre_replace", "pre_update"]
        .iter()
        .enumerate()
    {
        assert_eq!(
            actual.pre_sqls()[i],
            expected[*key].as_str().unwrap(),
            "{site}"
        );
    }
}
#[test]
fn native_schema_all_ddl_metadata_and_sql_getters() {
    let mut count = 0;
    let mut pending = BTreeMap::new();
    let mut decoded = BTreeMap::new();
    for record in records() {
        let data = &record["data"];
        let decoder = &data["decoder"];
        let identity = (
            record["root"].as_str().unwrap(),
            decoder["identity"].as_str().unwrap_or_default(),
        );
        if record["kind"] == "add" {
            pending.insert(
                identity,
                STANDARD.decode(data["value"].as_str().unwrap()).unwrap(),
            );
        } else if record["kind"] == "has_next" && data["has_next"] == true {
            let bytes = pending.remove(&identity).unwrap();
            let config = &decoder["config"];
            let bytes = wire::decompress(compression(config), &bytes, 64 << 20).unwrap();
            decoded.insert(
                identity,
                wire::parse(&bytes, config["EncodingFormat"] == "avro").unwrap(),
            );
        } else if record["kind"] == "ddl" {
            let message = decoded.get(&identity).unwrap_or(&data["before"]["message"]);
            let expected = &data["event"];
            compare_schema(
                &Schema::build(&message["tableSchema"]).unwrap(),
                &expected["table_info"],
                &record["site"],
            );
            if !message["preTableSchema"].is_null() {
                compare_schema(
                    &Schema::build(&message["preTableSchema"]).unwrap(),
                    &expected["multiple_table_infos"][1],
                    &record["site"],
                );
            }
            count += 1;
        }
    }
    assert_eq!(count, 245);
}

fn compare_columns(actual: &[Column], expected: &Value, native: &Value) {
    let expected = expected["columns"].as_array().unwrap();
    assert_eq!(actual.len(), expected.len());
    for (i, (actual, expected)) in actual.iter().zip(expected).enumerate() {
        assert_eq!(actual.name, expected["name"].as_str().unwrap());
        assert_eq!(actual.mysql_type, expected["type"].as_u64().unwrap());
        assert_eq!(actual.flags, expected["flags"].as_u64().unwrap());
        match &actual.value {
            Scalar::Null => assert_eq!(expected["go_type"], "<nil>"),
            Scalar::Signed(n) => assert_eq!(Some(*n), expected["value"].as_i64()),
            Scalar::Unsigned(n) => assert_eq!(Some(*n), expected["value"].as_u64()),
            Scalar::Float32(n) => assert_eq!(
                u64::from(n.to_bits()),
                expected["float_bits"].as_u64().unwrap()
            ),
            Scalar::Float64(n) => assert_eq!(n.to_bits(), expected["float_bits"].as_u64().unwrap()),
            Scalar::Bytes(bytes) => {
                let hex = bytes.iter().map(|b| format!("{b:02x}")).collect::<String>();
                assert_eq!(hex, expected["bytes_hex"].as_str().unwrap());
            }
            Scalar::Decimal(value) => assert_eq!(value, expected["source_text"].as_str().unwrap()),
            Scalar::Enum(n) | Scalar::Set(n) => {
                assert_eq!(Some(*n), expected["value"]["Value"].as_u64())
            }
            Scalar::Bit(n) => {
                let bytes = STANDARD
                    .decode(expected["value"].as_str().unwrap())
                    .unwrap();
                assert_eq!(*n, bytes.iter().fold(0u64, |v, b| v << 8 | u64::from(*b)));
            }
            Scalar::Json(bytes) => assert_eq!(
                serde_json::from_str::<Value>(&crate::json::binary_text(bytes).unwrap()).unwrap(),
                expected["value"]
            ),
            Scalar::Vector(bytes) => assert_eq!(
                crate::vector::decode(bytes, None).unwrap(),
                expected["source_text"].as_str().unwrap()
            ),
            Scalar::DurationMicros(value) => assert_eq!(
                *value * 1000,
                expected["value"]["Duration"].as_i64().unwrap()
            ),
            Scalar::DateTime(value) => {
                let precision = native["cols"][i]["type"]["Decimal"].as_i64().unwrap();
                let parsed = crate::storage::csv::decoder::value::parse_datetime(
                    expected["source_text"].as_str().unwrap(),
                    actual.mysql_type as u8,
                    precision,
                )
                .unwrap();
                assert_eq!(
                    [
                        u32::from(value.year),
                        u32::from(value.month),
                        u32::from(value.day),
                        u32::from(value.hour),
                        u32::from(value.minute),
                        u32::from(value.second),
                        value.micro
                    ],
                    parsed
                );
            }
        }
    }
}
fn compare_lazy(actual: &DmlMessage, expected: &Value) {
    assert_eq!(actual.table_id, expected["table_id"].as_i64().unwrap());
    assert_eq!(actual.schema, expected["schema"].as_str().unwrap());
    assert_eq!(actual.table, expected["table"].as_str().unwrap());
    assert_eq!(actual.commit_ts, expected["commit_ts"].as_u64().unwrap());
    let kind = match actual.kind {
        RowKind::Delete => 0,
        RowKind::Insert => 1,
        RowKind::Update => 2,
    };
    assert_eq!(expected["row_type"], kind);
}
#[tokio::test]
async fn native_consumer_state_and_lazy_rows_with_original_claim_files() {
    let mut decoders: BTreeMap<(String, String), Decoder> = BTreeMap::new();
    let mut messages: BTreeMap<(String, String), DmlMessage> = BTreeMap::new();
    let claim_root = PrivateDirectory::new();
    let claim_files: Value = serde_json::from_str(include_str!(
        "../../../../tests/fixtures/simple-original-claim-files.json"
    ))
    .unwrap();
    for entry in claim_files["entries"].as_array().unwrap() {
        let name = entry["location"]
            .as_str()
            .unwrap()
            .rsplit('/')
            .next()
            .unwrap();
        std::fs::write(
            claim_root.path().join(name),
            STANDARD
                .decode(entry["bytes_base64"].as_str().unwrap())
                .unwrap(),
        )
        .unwrap();
    }
    let mut rows = 0;
    let mut ddls = 0;
    for record in records() {
        let root = record["root"].as_str().unwrap();
        // SQL snapshot reconstruction and injected marshaller failures are separate gates.
        if matches!(
            root,
            "TestLargeMessageHandleKeyOnly" | "TestMarshallerError"
        ) {
            continue;
        }
        let data = &record["data"];
        let native_decoder = &data["decoder"];
        let id = native_decoder["identity"].as_str().unwrap_or_default();
        let decoder_key = (root.to_owned(), id.to_owned());
        if record["kind"] == "new_decoder" {
            let cfg = &data["config"];
            if !data["error"].is_null() {
                let policy = &cfg["LargeMessageHandle"];
                let config = Config {
                    large_message: Some(crate::large_message::Spec {
                        compression: compression(cfg),
                        handle_key_only: false,
                        claim_check: Some(crate::claim_check::Spec {
                            storage_uri: policy["claim-check-storage-uri"].as_str().unwrap().into(),
                            raw_value: false,
                        }),
                    }),
                    ..Default::default()
                };
                assert!(Decoder::new(config, 64 << 20).is_err());
                continue;
            }
            let claim = if cfg["LargeMessageHandle"]["large-message-handle-option"] == "claim-check"
            {
                Some(crate::claim_check::Spec {
                    storage_uri: format!("file://{}", claim_root.path().display()),
                    raw_value: cfg["LargeMessageHandle"]["claim-check-raw-value"] == true,
                })
            } else {
                None
            };
            let reader = if let Some(spec) = claim.clone() {
                Some(Arc::new(
                    crate::claim_check::Reader::open(spec, 64 << 20)
                        .await
                        .unwrap(),
                ))
            } else {
                None
            };
            let mut config = Config {
                encoding_format: cfg["EncodingFormat"].as_str().unwrap().into(),
                checksum: cfg["EnableRowChecksum"] == true,
                ..Default::default()
            };
            config.large_message = Some(crate::large_message::Spec {
                compression: compression(cfg),
                handle_key_only: false,
                claim_check: claim,
            });
            decoders.insert(
                decoder_key,
                Decoder::with_resources(config, 64 << 20, SharedTables::default(), reader).unwrap(),
            );
            continue;
        }
        if record["kind"] == "materialize" {
            let message = &data["message"];
            let identity = (
                root.to_owned(),
                message["identity"].as_str().unwrap().to_owned(),
            );
            let actual = messages
                .get(&identity)
                .unwrap()
                .materialize()
                .await
                .unwrap()
                .unwrap();
            let expected = &data["event"];
            assert_eq!(actual.table_id, expected["table_id"].as_i64().unwrap());
            assert_eq!(actual.commit_ts, expected["commit_ts"].as_u64().unwrap());
            assert_eq!(actual.start_ts, expected["start_ts"].as_u64().unwrap());
            compare_schema(&actual.metadata, &expected["table_info"], &record["site"]);
            let expected_rows = expected["rows"].as_array().unwrap();
            match actual.kind {
                RowKind::Insert => compare_columns(
                    actual.columns.as_ref().unwrap(),
                    &expected_rows[0],
                    actual.table_info(),
                ),
                RowKind::Delete => compare_columns(
                    actual.before.as_ref().unwrap(),
                    &expected_rows[0],
                    actual.table_info(),
                ),
                RowKind::Update => {
                    compare_columns(
                        actual.before.as_ref().unwrap(),
                        &expected_rows[0],
                        actual.table_info(),
                    );
                    compare_columns(
                        actual.columns.as_ref().unwrap(),
                        &expected_rows[1],
                        actual.table_info(),
                    );
                }
            }
            rows += 1;
            continue;
        }
        if root == "TestCachedDMLReturnsMessage"
            && (record["kind"] == "dml" || record["kind"] == "ddl")
        {
            let cfg = Config::default();
            let decoder = decoders
                .entry(decoder_key.clone())
                .or_insert_with(|| Decoder::new(cfg, 64 << 20).unwrap());
            decoder.message = Some(Arc::new(data["before"]["message"].clone()));
        }
        let Some(decoder) = decoders.get_mut(&decoder_key) else {
            continue;
        };
        match record["kind"].as_str().unwrap() {
            "add" => decoder
                .add_key_value(
                    &[],
                    &STANDARD.decode(data["value"].as_str().unwrap()).unwrap(),
                )
                .unwrap(),
            "has_next" => {
                assert_eq!(
                    decoder.has_next().unwrap().is_some(),
                    data["has_next"] == true
                );
            }
            "resolved" => assert_eq!(
                decoder.next_resolved_event().unwrap(),
                data["ts"].as_u64().unwrap()
            ),
            "dml" => {
                let message = decoder.next_dml_message().unwrap();
                assert_eq!(message.is_none(), data["message"].is_null());
                assert_eq!(
                    decoder.cached_count(),
                    native_decoder["cached_count"].as_u64().unwrap() as usize
                );
                if let Some(message) = message {
                    compare_lazy(&message, &data["message"]);
                    messages.insert(
                        (
                            root.into(),
                            data["message"]["identity"].as_str().unwrap().into(),
                        ),
                        message,
                    );
                }
            }
            "ddl" => {
                let actual = decoder
                    .next_ddl_event()
                    .unwrap_or_else(|e| panic!("{root}:{} {e:#}", record["site"]));
                let expected = &data["event"];
                assert_eq!(
                    actual.table_info, expected["table_info"]["table_info"],
                    "{root}"
                );
                assert_eq!(
                    actual.action,
                    expected["action"].as_u64().unwrap(),
                    "{root}"
                );
                assert_eq!(actual.query, expected["query"].as_str().unwrap());
                assert_eq!(actual.commit_ts, expected["commit_ts"].as_u64().unwrap());
                assert_eq!(actual.schema, expected["schema"].as_str().unwrap());
                assert_eq!(actual.table, expected["table"].as_str().unwrap());
                if let Some(blocked) = &actual.blocked {
                    use crate::open::decoder::Influence;
                    let influence = match blocked.influence {
                        Influence::All => 0,
                        Influence::Database => 1,
                        Influence::Normal => 2,
                    };
                    assert_eq!(
                        expected["blocked_tables"]["InfluenceType"], influence,
                        "{root}:{}",
                        record["site"]
                    );
                    let mut ids = expected["blocked_tables"]["TableIDs"]
                        .as_array()
                        .into_iter()
                        .flatten()
                        .map(|v| v.as_i64().unwrap())
                        .collect::<Vec<_>>();
                    ids.sort_unstable();
                    let mut actual_ids = blocked.table_ids.clone();
                    actual_ids.sort_unstable();
                    assert_eq!(actual_ids, ids, "{root}:{}", record["site"]);
                } else {
                    assert!(expected["blocked_tables"].is_null());
                }
                assert_eq!(
                    actual.extra_schema,
                    expected["extra_schema"].as_str().unwrap()
                );
                assert_eq!(
                    actual.extra_table,
                    expected["extra_table"].as_str().unwrap()
                );
                ddls += 1;
            }
            "cached" => {
                let released = decoder.get_cached_messages();
                let expected = data["messages"].as_array().unwrap();
                assert_eq!(released.len(), expected.len());
                for (message, expected) in released.into_iter().zip(expected) {
                    compare_lazy(&message, expected);
                    messages.insert(
                        (root.into(), expected["identity"].as_str().unwrap().into()),
                        message,
                    );
                }
                assert!(decoder.get_cached_messages().is_empty());
            }
            _ => {}
        }
    }
    assert_eq!(rows, 70);
    assert_eq!(ddls, 239);
}
#[tokio::test]
async fn cached_message_owns_payload_across_later_watermark() {
    let mut decoder = Decoder::new(Config::default(), 1024).unwrap();
    decoder.add_key_value(&[], br#"{"type":"INSERT","database":"test","table":"t","tableID":1,"schemaVersion":100,"commitTs":90,"data":{"id":"1"}}"#).unwrap();
    assert_eq!(decoder.has_next().unwrap(), Some(MessageType::Row));
    assert!(decoder.next_dml_message().unwrap().is_none());
    assert_eq!(decoder.cached_count(), 1);
    decoder.add_key_value(&[], br#"{"type":"CREATE","tableSchema":{"schema":"test","table":"t","tableID":1,"version":100,"columns":[{"name":"id","dataType":{"mysqlType":"bigint","length":20}}]}}"#).unwrap();
    assert_eq!(decoder.has_next().unwrap(), Some(MessageType::Ddl));
    decoder.next_ddl_event().unwrap();
    let released = decoder.get_cached_messages();
    assert_eq!(released.len(), 1);
    assert_eq!(decoder.cached_count(), 0);
    decoder
        .add_key_value(&[], br#"{"type":"WATERMARK","commitTs":91}"#)
        .unwrap();
    assert_eq!(decoder.has_next().unwrap(), Some(MessageType::Resolved));
    let event = released[0].materialize().await.unwrap().unwrap();
    assert_eq!(event.table_id, 1);
    assert_eq!(event.commit_ts, 90);
    assert_eq!(event.columns.unwrap()[0].value, Scalar::Signed(1));
    assert_eq!(decoder.pending_message().unwrap()["type"], "WATERMARK");
    assert_eq!(decoder.next_resolved_event().unwrap(), 91);
}

#[tokio::test]
async fn original_handle_key_only_uses_actual_sqlx_snapshots() {
    let fixture: Value = serde_json::from_str(include_str!(
        "../../../../tests/fixtures/simple-original-snapshot-values.json"
    ))
    .unwrap();
    let mut pending = VecDeque::new();
    let mut wire_value = None;
    let mut metadata = None;
    let mut count = 0;
    for record in records().filter(|r| r["root"] == "TestLargeMessageHandleKeyOnly") {
        let data = &record["data"];
        if record["kind"] == "add" {
            wire_value = Some(STANDARD.decode(data["value"].as_str().unwrap()).unwrap());
        }
        if record["kind"] == "has_next" && data["kind"] == 2 {
            let cfg = &data["decoder"]["config"];
            let bytes =
                wire::decompress(compression(cfg), &wire_value.take().unwrap(), 64 << 20).unwrap();
            let value = wire::parse(&bytes, cfg["EncodingFormat"] == "avro").unwrap();
            metadata = Some(Arc::new(Schema::build(&value["tableSchema"]).unwrap()));
        }
        if record["kind"] == "dml" {
            pending.push_back(data["before"]["message"].clone());
        }
        if record["kind"] != "materialize" {
            continue;
        }
        let message = pending.pop_front().unwrap();
        let kind = row_kind(&message).unwrap();
        let expected = &data["event"];
        let table = &expected["table_info"];
        let metadata = metadata.as_ref().unwrap().clone();
        compare_schema(&metadata, table, &record["site"]);
        let columns = fixture
            .as_array()
            .unwrap()
            .iter()
            .map(|col| json!({"name":col["name"],"charset":63,"length":1024,"type":253,"flags":0}))
            .collect::<Vec<_>>();
        let row = fixture
            .as_array()
            .unwrap()
            .iter()
            .map(|col| col["bytes_hex"].clone())
            .collect::<Vec<_>>();
        let snapshot = json!({"columns":columns,"rows":[row]});
        let snapshots = if kind == RowKind::Update {
            vec![snapshot.clone(), snapshot]
        } else {
            vec![snapshot]
        };
        let (pool, task, trace) = peer_test::setup(&json!({"snapshots":snapshots})).await;
        let resources = Arc::new(Resources {
            config: Config::default(),
            limit: 64 << 20,
            claims: None,
            upstream: Some(Arc::new(
                SnapshotSource::new(pool.clone(), 64 << 20).unwrap(),
            )),
            tables: SharedTables::default(),
        });
        let lazy = DmlMessage {
            table_id: message["tableID"].as_i64().unwrap(),
            schema: text(&message, "database").into(),
            table: text(&message, "table").into(),
            commit_ts: counter(&message, "commitTs"),
            kind,
            message: Arc::new(message),
            metadata,
            resources,
        };
        let event = lazy.materialize().await.unwrap().unwrap();
        let rows = expected["rows"].as_array().unwrap();
        match kind {
            RowKind::Insert => compare_columns(
                event.columns.as_ref().unwrap(),
                &rows[0],
                event.table_info(),
            ),
            RowKind::Delete => {
                compare_columns(event.before.as_ref().unwrap(), &rows[0], event.table_info())
            }
            RowKind::Update => {
                compare_columns(event.before.as_ref().unwrap(), &rows[0], event.table_info());
                compare_columns(
                    event.columns.as_ref().unwrap(),
                    &rows[1],
                    event.table_info(),
                );
            }
        }
        let mut expected_trace = vec!["SELECT @@global.time_zone".to_owned()];
        if kind != RowKind::Delete {
            expected_trace.extend([
                format!("set @@tidb_snapshot={}", event.commit_ts),
                "select * from test.t where tu1 = 127".into(),
            ]);
        }
        if kind != RowKind::Insert {
            expected_trace.extend([
                format!("set @@tidb_snapshot={}", event.commit_ts.wrapping_sub(1)),
                "select * from test.t where tu1 = 127".into(),
            ]);
        }
        assert_eq!(*trace.lock().unwrap(), expected_trace);
        peer_test::finish(pool, task, true).await;
        count += 1;
    }
    assert_eq!(count, 18);
    assert!(pending.is_empty());
}

#[test]
fn original_new_table_schema_preserves_all_three_native_expectations() {
    let mut count = 0;
    for record in records().filter(|r| r["kind"] == "table_schema") {
        let input = &record["data"]["input"];
        let expected = &record["data"]["output"];
        let mut native = input["table_info"].clone();
        // ToTiDBTableInfo omits UpdateTS. The native schema observation
        // retains that original input version explicitly.
        native["update_timestamp"] = expected["version"].clone();
        let table = crate::codec::Table::from_value_mode(
            &native,
            input["schema"].as_str().unwrap(),
            input["table"].as_str().unwrap(),
            true,
        )
        .unwrap();
        let actual = crate::simple::schema::TableSchema::new(&table).unwrap();
        assert_eq!(
            serde_json::to_value(actual).unwrap(),
            *expected,
            "{}",
            record["site"]
        );
        count += 1;
    }
    assert_eq!(count, 3);
}

#[test]
fn modify_table_comment_blocks_the_simple_physical_table() {
    let mut decoder = Decoder::new(Config::default(), 1024).unwrap();
    decoder.add_key_value(&[], br#"{"type":"ALTER","sql":"ALTER TABLE t COMMENT='test'","tableSchema":{"schema":"test","table":"t","tableID":42,"version":100,"columns":[{"name":"id","dataType":{"mysqlType":"bigint","length":20}}]}}"#).unwrap();
    assert_eq!(decoder.has_next().unwrap(), Some(MessageType::Ddl));
    let event = decoder.next_ddl_event().unwrap();
    assert_eq!(event.action, 17);
    assert_eq!(event.blocked.unwrap().table_ids, [42]);
}
