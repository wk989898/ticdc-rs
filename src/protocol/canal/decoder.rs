//! Canal JSON consumer state and lazy schema versions.
use crate::large_message::Compression;
pub use crate::open::decoder::MessageType;
use crate::open::decoder::{Column, RowKind, SharedTables, Tables};
use anyhow::{ensure, Context, Result};
use serde_json::Value;
use std::sync::{Arc, Mutex};

pub(crate) mod action;
mod cache;
mod command;
mod output;
pub(crate) use command::command;
mod data;
mod ddl;
mod schema;
mod snapshot;
mod value;
mod wire;
pub use ddl::DdlEvent;
pub use snapshot::Source as SnapshotSource;

struct State {
    schemas: Mutex<cache::Cache<schema::Schema>>,
    tables: SharedTables,
    claims: Option<Arc<crate::claim_check::Reader>>,
    upstream: Option<Arc<SnapshotSource>>,
    compression: Compression,
    limit: usize,
}

pub struct Decoder {
    stream: wire::Stream,
    next: Option<Arc<wire::Message>>,
    extension: bool,
    compression: Compression,
    limit: usize,
    state: Arc<State>,
}

#[cfg_attr(
    not(test),
    expect(dead_code, reason = "lazy metadata is checked by decoder tests")
)]
pub struct DmlMessage {
    pub table_id: i64,
    pub commit_ts: u64,
    pub schema: String,
    pub table: String,
    pub kind: RowKind,
    message: Arc<wire::Message>,
    state: Arc<State>,
}

pub struct DmlEvent {
    pub table_id: i64,
    pub commit_ts: u64,
    pub schema: String,
    pub table: String,
    pub kind: RowKind,
    pub partial: bool,
    pub columns: Option<Vec<Column>>,
    pub before: Option<Vec<Column>>,
    metadata: Arc<schema::Schema>,
}

impl DmlEvent {
    pub fn table_info(&self) -> &Value {
        &self.metadata.native
    }

    #[cfg(test)]
    pub fn pre_insert_sql(&self) -> &str {
        &self.metadata.pre_sqls()[0]
    }

    #[cfg(test)]
    pub fn pre_replace_sql(&self) -> &str {
        &self.metadata.pre_sqls()[1]
    }

    #[cfg(test)]
    pub fn pre_update_sql(&self) -> &str {
        &self.metadata.pre_sqls()[2]
    }
}

impl Decoder {
    #[cfg(test)]
    pub fn new(extension: bool, compression: Compression, limit: usize) -> Result<Self> {
        Self::with_tables(extension, compression, limit, SharedTables::default())
    }

    #[cfg(test)]
    pub fn with_tables(
        extension: bool,
        compression: Compression,
        limit: usize,
        tables: SharedTables,
    ) -> Result<Self> {
        Self::with_claim_check(extension, compression, limit, tables, None)
    }

    #[cfg(test)]
    pub fn with_claim_check(
        extension: bool,
        compression: Compression,
        limit: usize,
        tables: SharedTables,
        claims: Option<Arc<crate::claim_check::Reader>>,
    ) -> Result<Self> {
        Self::with_sources(extension, compression, limit, tables, claims, None)
    }

    pub fn with_sources(
        extension: bool,
        compression: Compression,
        limit: usize,
        tables: SharedTables,
        claims: Option<Arc<crate::claim_check::Reader>>,
        upstream: Option<Arc<SnapshotSource>>,
    ) -> Result<Self> {
        ensure!(
            limit > 0 && limit < usize::MAX,
            "invalid Canal message limit"
        );
        *tables
            .lock()
            .map_err(|_| anyhow::anyhow!("Canal table state lock poisoned"))? = Tables::default();
        Ok(Self {
            stream: wire::Stream::default(),
            next: None,
            extension,
            compression,
            limit,
            state: Arc::new(State {
                schemas: Mutex::default(),
                tables,
                claims,
                upstream,
                compression,
                limit,
            }),
        })
    }

    pub fn add_key_value(&mut self, _key: &[u8], value: &[u8]) -> Result<()> {
        let bytes = wire::decompress(self.compression, value, self.limit)?;
        self.stream.add(&bytes, self.limit)
    }

    pub fn has_next(&mut self) -> Result<Option<MessageType>> {
        let Some(message) = self.stream.next(self.extension)? else {
            return Ok(None);
        };
        let kind = message.kind();
        self.next = Some(Arc::new(message));
        Ok(Some(kind))
    }

    pub fn next_dml_message(&self) -> Result<DmlMessage> {
        let message = self
            .next
            .as_ref()
            .context("call has_next before consuming Canal DML")?;
        ensure!(
            message.kind() == MessageType::Row,
            "Canal message is not DML"
        );
        let table_id = self
            .state
            .tables
            .lock()
            .map_err(|_| anyhow::anyhow!("Canal table state lock poisoned"))?
            .track(&message.schema, &message.table)?;
        Ok(DmlMessage {
            table_id,
            commit_ts: message.commit_ts()?,
            schema: message.schema.clone(),
            table: message.table.clone(),
            kind: message.row_kind()?,
            message: Arc::clone(message),
            state: Arc::clone(&self.state),
        })
    }

    pub fn next_resolved_event(&self) -> Result<u64> {
        let message = self
            .next
            .as_ref()
            .context("call has_next before consuming Canal watermark")?;
        ensure!(
            message.kind() == MessageType::Resolved,
            "Canal message is not a watermark"
        );
        Ok(message
            .extension
            .as_ref()
            .context("Canal watermark requires TiDB extension")?
            .watermark_ts)
    }

    pub(super) fn observe_ddl(&self, schema: &str, table: &str, commit_ts: u64) -> Result<()> {
        self.state
            .schemas
            .lock()
            .map_err(|_| anyhow::anyhow!("Canal schema cache lock poisoned"))?
            .observe_ddl(schema, table, commit_ts);
        Ok(())
    }
}

impl DmlMessage {
    #[cfg(test)]
    pub fn materialize(&self) -> Result<DmlEvent> {
        let message = &self.message;
        ensure!(
            self.state.upstream.is_none()
                || !message
                    .extension
                    .as_ref()
                    .is_some_and(|ext| ext.only_handle_key),
            "Canal upstream snapshots require async materialization"
        );
        ensure!(
            message
                .extension
                .as_ref()
                .is_none_or(|ext| ext.claim_check_location.is_empty()),
            "Canal claim-check records require external retrieval"
        );
        self.decode(message)
    }

    pub async fn materialize_async(&self) -> Result<DmlEvent> {
        let mut message = Arc::clone(&self.message);
        for _ in 0..64 {
            if message
                .extension
                .as_ref()
                .is_some_and(|ext| ext.only_handle_key)
            {
                if let Some(upstream) = &self.state.upstream {
                    let resolved = upstream.assemble(&message).await?;
                    return self
                        .decode_rows(&resolved.message, Some((resolved.data, resolved.old)));
                }
            }
            let Some(location) = message
                .extension
                .as_ref()
                .map(|ext| ext.claim_check_location.as_str())
                .filter(|location| !location.is_empty())
            else {
                return self.decode(&message);
            };
            let reader = self
                .state
                .claims
                .as_ref()
                .context("Canal claim-check storage is not configured")?;
            // No schema or table mutex is held while awaiting storage.
            let bytes = reader.read(location).await?;
            let bytes = wire::decompress(self.state.compression, &bytes, self.state.limit)?;
            let decoded = wire::strict(&bytes)?;
            ensure!(
                decoded.extension.is_some(),
                "Canal claim-check message requires TiDB extension"
            );
            message = Arc::new(decoded);
        }
        anyhow::bail!("Canal claim-check nesting limit exceeded")
    }

    fn decode(&self, message: &wire::Message) -> Result<DmlEvent> {
        self.decode_rows(message, None)
    }

    fn decode_rows(
        &self,
        message: &wire::Message,
        rows: Option<(data::Data, data::Data)>,
    ) -> Result<DmlEvent> {
        ensure!(message.base_initialized, "Canal JSON base message is null");
        let mysql_types = message.mysql_types.clone().unwrap_or_default();
        let primary_keys = message
            .primary_keys
            .clone()
            .unwrap_or_default()
            .into_iter()
            .collect();
        let commit_ts = message.commit_ts()?;
        let metadata = self
            .state
            .schemas
            .lock()
            .map_err(|_| anyhow::anyhow!("Canal schema cache lock poisoned"))?
            .get_or_try_insert_with(&message.schema, &message.table, commit_ts, || {
                let table_id = self
                    .state
                    .tables
                    .lock()
                    .map_err(|_| anyhow::anyhow!("Canal table state lock poisoned"))?
                    .track(&message.schema, &message.table)?;
                schema::build(
                    table_id,
                    &message.schema,
                    &message.table,
                    &mysql_types,
                    &primary_keys,
                )
            })?;
        // Native queryTableInfo publishes its allocator/cache effects before
        // the row-kind switch can reject a claim-check inner message.
        let kind = message.row_kind()?;
        let (current, mut previous) = match rows {
            Some(rows) => rows,
            None => (
                data::from_json(wire::first(&message.data)?),
                if kind == RowKind::Update {
                    data::from_json(wire::first(&message.old)?)
                } else {
                    data::Data::new()
                },
            ),
        };
        let (columns, before) = match kind {
            RowKind::Insert => (Some(columns(&metadata, &current)?), None),
            RowKind::Delete => (None, Some(columns(&metadata, &current)?)),
            RowKind::Update => {
                for (name, value) in &current {
                    previous
                        .entry(name.clone())
                        .or_insert_with(|| value.clone());
                }
                (
                    Some(columns(&metadata, &current)?),
                    Some(columns(&metadata, &previous)?),
                )
            }
        };
        Ok(DmlEvent {
            table_id: metadata.id,
            commit_ts: message.commit_ts()?,
            schema: metadata.schema.clone(),
            table: metadata.table.clone(),
            kind,
            partial: message
                .extension
                .as_ref()
                .is_some_and(|ext| ext.only_handle_key),
            columns,
            before,
            metadata,
        })
    }
}

fn columns(metadata: &schema::Schema, values: &data::Data) -> Result<Vec<Column>> {
    metadata
        .fields
        .iter()
        .map(|field| {
            Ok(Column {
                name: field.name.clone(),
                mysql_type: u64::from(field.tp),
                flags: field.flags,
                handle_key: field.flags & 2 != 0,
                value: data::parse(field, values.get(&field.name))?,
            })
        })
        .collect()
}

#[cfg(test)]
mod claim_order_tests {
    use super::*;
    use crate::claim_check::{Reader, Spec};
    use crate::compat::collections::BTreeMap;
    use serde_json::json;

    #[tokio::test]
    async fn native_inner_failures_preserve_allocator_cache_and_snapshot_io_order() {
        let fixture: Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/canal-claim-order-native.json"
        ))
        .unwrap();
        let (mut stages, mut rejected, mut events, mut fields, mut queries) = (0, 0, 0, 0, 0);
        for case in fixture["cases"].as_array().unwrap() {
            let input = &case["input"];
            let label = input["label"].as_str().unwrap();
            let root =
                std::env::temp_dir().join(format!("canal-claim-order-{}", uuid::Uuid::new_v4()));
            tokio::fs::create_dir(&root).await.unwrap();
            for file in input["claim_files"].as_array().unwrap() {
                tokio::fs::write(
                    root.join(file["name"].as_str().unwrap()),
                    wire::tests::bytes(file["hex"].as_str().unwrap()),
                )
                .await
                .unwrap();
            }
            let reader = Arc::new(
                Reader::open(
                    Spec {
                        storage_uri: format!("file://{}", root.display()),
                        raw_value: input["raw_value"].as_bool().unwrap(),
                    },
                    1 << 20,
                )
                .await
                .unwrap(),
            );
            let (mut pool, mut task, mut commands) = (None, None, None);
            let upstream = if input["upstream"] == true {
                let snapshot = json!({"columns":[{"name":"id","type":3,"flags":0,"charset":63,"length":11},{"name":"v","type":15,"flags":0,"charset":45,"length":20}],"rows":[["31","7265736f6c766564"]]});
                let (p, t, c) =
                    snapshot::tests::setup(&json!({"snapshots":vec![snapshot;32]})).await;
                let source = Arc::new(SnapshotSource::new(p.clone(), 1 << 20).unwrap());
                pool = Some(p);
                task = Some(t);
                commands = Some(c);
                Some(source)
            } else {
                None
            };
            let mut decoder = Decoder::with_sources(
                input["extension"].as_bool().unwrap(),
                Compression::None,
                1 << 20,
                SharedTables::default(),
                Some(reader),
                upstream,
            )
            .unwrap();
            let mut captures = BTreeMap::new();
            for (action, expected) in input["actions"]
                .as_array()
                .unwrap()
                .iter()
                .zip(case["native"]["trace"].as_array().unwrap())
            {
                let op = action["op"].as_str().unwrap();
                let handle = action["handle"].as_str().unwrap_or("");
                assert_eq!(op, expected["op"].as_str().unwrap());
                let result: Result<Value> = match op {
                "add" => {let data=wire::tests::bytes(action["hex"].as_str().unwrap());decoder.add_key_value(&[],&data).map(|_|json!({"bytes":data.len()}))},
                "has" => decoder.has_next().map(|kind|json!({"type":match kind {None=>0,Some(MessageType::Row)=>1,Some(MessageType::Ddl)=>2,Some(MessageType::Resolved)=>3},"exists":kind.is_some()})),
                "dml" => decoder.next_dml_message().map(|message|{let result=json!({"table_id":message.table_id,"schema":message.schema,"table":message.table,"commit_ts":message.commit_ts,"row_type":wire::tests::row_type(message.kind)});captures.insert(handle.to_owned(),message);result}),
                "materialize" => captures.get(handle).unwrap().materialize_async().await.map(|event|json_tests::event(&event)),
                other=>panic!("unknown reference operation {other}"),
            };
                assert_eq!(
                    result.is_ok(),
                    expected["ok"].as_bool().unwrap(),
                    "{label} {op} {handle}: {:?}",
                    result.as_ref().err()
                );
                match result {
                    Ok(value) => {
                        assert_eq!(value, expected["data"], "{label} {op} {handle}");
                        if op == "materialize" {
                            events += 1;
                            for side in ["after", "before"] {
                                fields += value["rows"][0][side].as_array().map_or(0, Vec::len);
                            }
                        }
                    }
                    Err(_) => rejected += 1,
                }
                stages += 1;
            }
            if let Some(pool) = pool {
                let observed = commands.unwrap();
                assert_eq!(
                    json!(*observed.lock().unwrap()),
                    case["native"]["commands"],
                    "{label}"
                );
                queries += observed.lock().unwrap().len();
                snapshot::tests::finish(
                    pool,
                    task.unwrap(),
                    !case["native"]["commands"].as_array().unwrap().is_empty(),
                )
                .await;
            }
            for file in input["claim_files"].as_array().unwrap() {
                assert_eq!(
                    tokio::fs::read(root.join(file["name"].as_str().unwrap()))
                        .await
                        .unwrap(),
                    wire::tests::bytes(file["hex"].as_str().unwrap())
                );
            }
            tokio::fs::remove_dir_all(root).await.unwrap();
        }
        assert_eq!(
            (stages, rejected, events, fields, queries),
            (1236, 72, 237, 261, 32)
        );
        println!("CANAL_NATIVE_CLAIM_ORDER 103 cases;1236 stages;72 rejections;237 events;261 fields;32 queries;allocator and cache effects preserved");
    }
}

#[cfg(test)]
mod claim_tests {
    use super::*;
    use crate::{
        claim_check::{Reader, Spec},
        open::decoder::Scalar,
    };
    use serde_json::json;
    use std::path::PathBuf;

    async fn directory() -> PathBuf {
        let root = std::env::var_os("TMPDIR")
            .map(PathBuf::from)
            .unwrap_or_else(std::env::temp_dir)
            .join(format!("rust-canal-reader-{}", uuid::Uuid::new_v4()));
        tokio::fs::create_dir(&root).await.unwrap();
        root
    }
    fn capture(decoder: &mut Decoder, bytes: &[u8]) -> DmlMessage {
        decoder.add_key_value(&[], bytes).unwrap();
        assert_eq!(decoder.has_next().unwrap(), Some(MessageType::Row));
        let message = decoder.next_dml_message().unwrap();
        assert_eq!(decoder.has_next().unwrap(), None);
        message
    }

    #[tokio::test]
    async fn original_compressed_claim_packets_materialize_retained_native_file_bytes() {
        let fixture: Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/canal-claim-consumer-native.json"
        ))
        .unwrap();
        let root = directory().await;
        let (mut events, mut fields) = (0, 0);
        for (input, native) in fixture["inputs"]
            .as_array()
            .unwrap()
            .iter()
            .zip(fixture["records"].as_array().unwrap())
        {
            let name = input["location"]
                .as_str()
                .unwrap()
                .rsplit('/')
                .next()
                .unwrap();
            let bytes: Vec<u8> = serde_json::from_value(input["claim_bytes"].clone()).unwrap();
            tokio::fs::write(root.join(name), bytes).await.unwrap();
            let reader = Arc::new(
                Reader::open(
                    Spec {
                        storage_uri: format!("file://{}", root.display()),
                        raw_value: input["raw_value"].as_bool().unwrap(),
                    },
                    1 << 20,
                )
                .await
                .unwrap(),
            );
            let mut decoder = Decoder::with_claim_check(
                true,
                Compression::Snappy,
                1 << 20,
                SharedTables::default(),
                Some(reader),
            )
            .unwrap();
            let packet: Vec<u8> = serde_json::from_value(input["bytes"].clone()).unwrap();
            let message = capture(&mut decoder, &packet);
            let desc = &native["descriptor"];
            assert_eq!(message.table_id, desc["table_id"].as_i64().unwrap());
            assert_eq!(message.commit_ts, desc["commit_ts"].as_u64().unwrap());
            assert_eq!(message.schema, desc["schema"].as_str().unwrap());
            assert_eq!(message.table, desc["table"].as_str().unwrap());
            assert!(message.materialize().is_err());
            let event = message.materialize_async().await.unwrap();
            let expected = &native["event"];
            assert_eq!(event.table_id, expected["table_id"].as_i64().unwrap());
            assert_eq!(event.commit_ts, expected["commit_ts"].as_u64().unwrap());
            assert_eq!(event.schema, expected["schema"].as_str().unwrap());
            assert_eq!(event.table, expected["table"].as_str().unwrap());
            assert_eq!(event.table_info(), &expected["table_info"]);
            assert_eq!(event.kind, RowKind::Insert);
            assert!(event.before.is_none());
            let actual = event.columns.as_ref().unwrap();
            let expected = expected["rows"][0]["after"].as_array().unwrap();
            assert_eq!(actual.len(), expected.len());
            for ((column, expected), metadata) in
                actual.iter().zip(expected).zip(&event.metadata.fields)
            {
                assert_eq!(column.name, expected["name"].as_str().unwrap());
                assert_eq!(Some(column.mysql_type), expected["tp"].as_u64());
                assert_eq!(Some(column.flags), expected["flags"].as_u64());
                assert_eq!(
                    super::stream_tests::scalar(&column.value, metadata.length),
                    expected["value"],
                    "{}",
                    column.name
                );
                fields += 1;
            }
            let again = message.materialize_async().await.unwrap();
            assert!(Arc::ptr_eq(&event.metadata, &again.metadata));
            events += 1;
        }
        assert_eq!((events, fields), (3, 150));
        tokio::fs::remove_dir_all(root).await.unwrap();
        println!("CANAL_NATIVE_CLAIM_RETRIEVAL 3 original compressed packets;150 native typed fields;raw and wrapped;historical file identity unproven");
    }

    #[tokio::test]
    async fn lazy_claim_resolution_uses_inner_metadata_and_reports_io_and_format_errors() {
        let root = directory().await;
        for compression in [Compression::None, Compression::Snappy, Compression::Lz4] {
            for raw_value in [false, true] {
                let spec = Spec {
                    storage_uri: format!("file://{}", root.display()),
                    raw_value,
                };
                let reader = Arc::new(Reader::open(spec, 4096).await.unwrap());
                let mut decoder = Decoder::with_claim_check(
                    true,
                    compression,
                    4096,
                    SharedTables::default(),
                    Some(reader),
                )
                .unwrap();
                let mut outer = json!({"database":"outer","table":"reference","type":"INSERT",
                "_tidb":{"commitTs":1,"claimCheckLocation":"s3://ignored/payload.bin"}});
                let outer_bytes = compression
                    .encode(serde_json::to_vec(&outer).unwrap())
                    .unwrap();
                let message = capture(&mut decoder, &outer_bytes);
                assert!(message.materialize_async().await.is_err()); // Missing file: read is lazy.
                let inner = json!({"database":"inner","table":"row","type":"DELETE","pkNames":["id"],
                "mysqlType":{"id":"int"},"data":[{"id":"42"}],"_tidb":{"commitTs":200}});
                let encode = |raw: Vec<u8>| {
                    let bytes = compression.encode(raw).unwrap();
                    if raw_value {
                        bytes
                    } else {
                        serde_json::to_vec(&json!({"value":bytes})).unwrap()
                    }
                };
                tokio::fs::write(
                    root.join("payload.bin"),
                    encode(serde_json::to_vec(&inner).unwrap()),
                )
                .await
                .unwrap();
                // Move the decoder to an unrelated ordinary message before resolving the first.
                capture(
                    &mut decoder,
                    &compression
                        .encode(
                            serde_json::to_vec(&json!({
                "database":"later","table":"row","type":"INSERT","_tidb":{"commitTs":300}}))
                            .unwrap(),
                        )
                        .unwrap(),
                );
                let event = message.materialize_async().await.unwrap();
                assert_eq!(
                    (
                        message.schema.as_str(),
                        message.table.as_str(),
                        message.commit_ts,
                        message.kind
                    ),
                    ("outer", "reference", 1, RowKind::Insert)
                );
                assert_eq!(
                    (
                        event.schema.as_str(),
                        event.table.as_str(),
                        event.commit_ts,
                        event.kind
                    ),
                    ("inner", "row", 200, RowKind::Delete)
                );
                assert_eq!(event.before.as_ref().unwrap()[0].value, Scalar::Signed(42));
                // A second claim follows the same backend, despite its different URI prefix.
                outer["_tidb"]["claimCheckLocation"] = json!("file:///elsewhere/payload.bin");
                tokio::fs::write(
                    root.join("nested.bin"),
                    encode(serde_json::to_vec(&outer).unwrap()),
                )
                .await
                .unwrap();
                outer["_tidb"]["claimCheckLocation"] = json!("nested.bin");
                let nested = capture(
                    &mut decoder,
                    &compression
                        .encode(serde_json::to_vec(&outer).unwrap())
                        .unwrap(),
                );
                assert_eq!(nested.materialize_async().await.unwrap().commit_ts, 200);
                for invalid in [b"{}".as_slice(), b"null", b"{} {}", b"[]", b"{"] {
                    tokio::fs::write(root.join("payload.bin"), encode(invalid.to_vec()))
                        .await
                        .unwrap();
                    assert!(message.materialize_async().await.is_err());
                }
                // Bounded recursion and bounded decompression both fail without schema mutation.
                tokio::fs::write(
                    root.join("nested.bin"),
                    encode(serde_json::to_vec(&outer).unwrap()),
                )
                .await
                .unwrap();
                assert!(nested
                    .materialize_async()
                    .await
                    .err()
                    .unwrap()
                    .to_string()
                    .contains("nesting limit"));
                tokio::fs::write(root.join("payload.bin"), encode(vec![b' '; 8192]))
                    .await
                    .unwrap();
                assert!(message.materialize_async().await.is_err());
                tokio::fs::remove_file(root.join("payload.bin"))
                    .await
                    .unwrap();
            }
        }
        tokio::fs::remove_dir_all(root).await.unwrap();
    }
}

#[cfg(test)]
mod json_tests {
    use super::*;
    use crate::compat::collections::BTreeMap;
    use serde_json::json;

    pub(super) fn event(event: &DmlEvent) -> Value {
        let columns = |columns: &Option<Vec<Column>>| {
            columns.as_ref().map(|columns|columns.iter().zip(&event.metadata.fields).map(|(column,field)|json!({"name":column.name,"tp":column.mysql_type,"flags":column.flags,"value":super::stream_tests::scalar(&column.value,field.length)})).collect::<Vec<_>>())
        };
        json!({"table_id":event.table_id,"commit_ts":event.commit_ts,"schema":event.schema,"table":event.table,"table_info":event.table_info(),"rows":[{"row_type":wire::tests::row_type(event.kind),"after":columns(&event.columns),"before":columns(&event.before)}]})
    }

    #[tokio::test]
    async fn actual_consumer_matches_all_native_json_stages_and_captured_events() {
        let fixture = wire::tests::fixture();
        let (mut stages, mut failures, mut materialized, mut fields) = (0, 0, 0, 0);
        for case in fixture["cases"].as_array().unwrap() {
            let label = case["input"]["label"].as_str().unwrap();
            let extension = case["input"]["extension"].as_bool().unwrap();
            let (mut pool, mut peer, mut trace) = (None, None, None);
            let upstream = if case["input"]["upstream"] == true {
                let snapshot = json!({"columns":[{"name":"id","type":3,"flags":0,"charset":63,"length":11},{"name":"v","type":15,"flags":0,"charset":45,"length":20}],"rows":[["31","7265736f6c766564"]]});
                let input = json!({"snapshots":vec![snapshot;32]});
                let (p, task, commands) = snapshot::tests::setup(&input).await;
                let source = Arc::new(SnapshotSource::new(p.clone(), 1 << 20).unwrap());
                pool = Some(p);
                peer = Some(task);
                trace = Some(commands);
                Some(source)
            } else {
                None
            };
            let mut decoder = Decoder::with_sources(
                extension,
                Compression::None,
                1 << 20,
                SharedTables::default(),
                None,
                upstream,
            )
            .unwrap();
            let mut captures = BTreeMap::new();
            let mut inputs = case["input"]["actions"]
                .as_array()
                .unwrap()
                .iter()
                .filter(|a| a["op"] == "add");
            for expected in case["native"]["trace"].as_array().unwrap() {
                let op = expected["op"].as_str().unwrap();
                let handle = expected["handle"].as_str().unwrap();
                let result:Result<Value>=match op {
                "add"=>{let action=inputs.next().unwrap();let bytes=wire::tests::bytes(action["hex"].as_str().unwrap());decoder.add_key_value(&[],&bytes).map(|_|json!({"bytes":bytes.len()}))}
                "has"=>decoder.has_next().map(|kind|json!({"type":match kind{None=>0,Some(MessageType::Row)=>1,Some(MessageType::Ddl)=>2,Some(MessageType::Resolved)=>3},"exists":kind.is_some()})),
                "dml"=>decoder.next_dml_message().map(|message|{
                    let result=json!({"table_id":message.table_id,"schema":message.schema,"table":message.table,"commit_ts":message.commit_ts,"row_type":wire::tests::row_type(message.kind)});captures.insert(handle.to_owned(),message);result
                }),
                "materialize"=>{
                    let message=captures.get(handle).expect("native fixture has a valid captured handle");message.materialize_async().await.map(|e|event(&e))
                }
                "resolved"=>decoder.next_resolved_event().map(|ts|json!({"ts":ts})),
                "ddl"=>decoder.next_ddl_event().and_then(|e|Ok(serde_json::to_value(e)?)),
                _=>panic!("unsupported native action {op}"),
            };
                assert_eq!(
                    result.is_ok(),
                    expected["ok"].as_bool().unwrap(),
                    "{label} {op}: {:?}",
                    result.as_ref().err()
                );
                match result {
                    Ok(value) => {
                        assert_eq!(value, expected["data"], "{label} {op}");
                        if op == "materialize" {
                            materialized += 1;
                            for side in ["after", "before"] {
                                fields += value["rows"][0][side].as_array().map_or(0, Vec::len);
                            }
                        }
                    }
                    Err(_) => failures += 1,
                }
                stages += 1;
            }
            if let Some(pool) = pool {
                assert_eq!(
                    json!(*trace.unwrap().lock().unwrap()),
                    case["native"]["commands"],
                    "{label}"
                );
                snapshot::tests::finish(
                    pool,
                    peer.unwrap(),
                    !case["native"]["commands"].as_array().unwrap().is_empty(),
                )
                .await;
            }
        }
        assert_eq!(
            (stages, failures, materialized, fields),
            (1592, 227, 234, 464)
        );
        println!("CANAL_NATIVE_JSON_CONSUMER 403 cases;1592 stages;227 native rejections;234 events;464 fields");
    }
}

#[cfg(test)]
mod snapshot_tests {
    use super::*;
    use serde_json::json;

    fn compare(event: &DmlEvent, expected: &Value) -> usize {
        assert_eq!(event.table_id, expected["table_id"].as_i64().unwrap());
        assert_eq!(event.commit_ts, expected["commit_ts"].as_u64().unwrap());
        assert_eq!(event.schema, expected["schema"].as_str().unwrap());
        assert_eq!(event.table, expected["table"].as_str().unwrap());
        assert_eq!(event.table_info(), &expected["table_info"]);
        assert!(!event.partial);
        let kind = match event.kind {
            RowKind::Insert => 1,
            RowKind::Delete => 0,
            RowKind::Update => 2,
        };
        assert_eq!(Some(kind), expected["rows"][0]["row_type"].as_u64());
        let mut count = 0;
        for (side, columns) in [("after", &event.columns), ("before", &event.before)] {
            let expected = &expected["rows"][0][side];
            if expected.is_null() {
                assert!(columns.is_none());
                continue;
            }
            let expected = expected.as_array().unwrap();
            let columns = columns.as_ref().unwrap();
            assert_eq!(columns.len(), expected.len());
            for ((actual, expected), field) in
                columns.iter().zip(expected).zip(&event.metadata.fields)
            {
                assert_eq!(actual.name, expected["name"].as_str().unwrap());
                assert_eq!(Some(actual.mysql_type), expected["tp"].as_u64());
                assert_eq!(Some(actual.flags), expected["flags"].as_u64());
                assert_eq!(actual.handle_key, actual.flags & 2 != 0);
                assert_eq!(
                    super::stream_tests::scalar(&actual.value, field.length),
                    expected["value"],
                    "{}",
                    actual.name
                );
                count += 1;
            }
        }
        count
    }

    #[tokio::test]
    async fn complete_snapshot_consumer_replays_native_driver_timelines_and_typed_events() {
        let fixture = snapshot::tests::fixture();
        let (mut accepted, mut rejected, mut fields) = (0, 0, 0);
        for case in fixture["cases"].as_array().unwrap() {
            let (pool, task, trace) = snapshot::tests::setup(&case["input"]).await;
            let upstream = Arc::new(SnapshotSource::new(pool.clone(), 1 << 20).unwrap());
            let mut decoder = Decoder::with_sources(
                true,
                Compression::None,
                1 << 20,
                SharedTables::default(),
                None,
                Some(upstream),
            )
            .unwrap();
            decoder
                .add_key_value(&[], &snapshot::tests::packet(case))
                .unwrap();
            assert_eq!(decoder.has_next().unwrap(), Some(MessageType::Row));
            let message = decoder.next_dml_message().unwrap();
            assert_eq!(
                message.commit_ts,
                case["input"]["commit_ts"].as_u64().unwrap()
            );
            assert_eq!(decoder.has_next().unwrap(), None);
            assert!(trace.lock().unwrap().is_empty());
            if case["input"]["only_handle_key"] == true {
                assert!(message.materialize().is_err());
            }
            let result = message.materialize_async().await;
            assert_eq!(
                result.is_ok(),
                case["native"]["accepted"].as_bool().unwrap(),
                "{}: {:?}",
                case["input"]["label"],
                result.as_ref().err()
            );
            if let Ok(event) = result {
                fields += compare(&event, &case["native"]["event"]);
                accepted += 1
            } else {
                rejected += 1
            }
            assert_eq!(json!(*trace.lock().unwrap()), case["native"]["commands"]);
            snapshot::tests::finish(pool, task, case["input"]["only_handle_key"] == true).await;
        }
        assert_eq!((accepted, rejected, fields), (208, 30, 2044));
        println!("CANAL_NATIVE_SNAPSHOT_CONSUMER 238 cases;208 events;30 rejections;2044 fields;lazy cursor and uint64 timestamps preserved");
    }

    #[tokio::test]
    async fn raw_and_wrapped_claims_reconstruct_inner_handle_keys_before_following_inner_claim() {
        use base64::{engine::general_purpose::STANDARD, Engine};
        let fixture = snapshot::tests::fixture();
        let case = fixture["cases"]
            .as_array()
            .unwrap()
            .iter()
            .find(|case| case["input"]["label"] == "snapshot-before-claim-mysql-vector")
            .unwrap();
        let root = std::env::var_os("TMPDIR")
            .map(std::path::PathBuf::from)
            .unwrap_or_else(std::env::temp_dir)
            .join(format!("snapshot-claim-{}", uuid::Uuid::new_v4()));
        tokio::fs::create_dir(&root).await.unwrap();
        for raw_value in [false, true] {
            let inner = snapshot::tests::packet(case);
            let bytes = if raw_value {
                inner.clone()
            } else {
                serde_json::to_vec(&json!({"key":null,"value":STANDARD.encode(&inner)})).unwrap()
            };
            tokio::fs::write(root.join("payload.bin"), bytes)
                .await
                .unwrap();
            let reader = Arc::new(
                crate::claim_check::Reader::open(
                    crate::claim_check::Spec {
                        storage_uri: format!("file://{}", root.display()),
                        raw_value,
                    },
                    1 << 20,
                )
                .await
                .unwrap(),
            );
            let (pool, task, trace) = snapshot::tests::setup(&case["input"]).await;
            let upstream = Arc::new(SnapshotSource::new(pool.clone(), 1 << 20).unwrap());
            let mut decoder = Decoder::with_sources(
                true,
                Compression::None,
                1 << 20,
                SharedTables::default(),
                Some(reader),
                Some(upstream),
            )
            .unwrap();
            let mut outer: Value = serde_json::from_slice(&inner).unwrap();
            outer["_tidb"]["onlyHandleKey"] = json!(false);
            outer["_tidb"]["claimCheckLocation"] = json!("s3://ignored/payload.bin");
            outer["_tidb"]["commitTs"] = json!(100);
            decoder
                .add_key_value(&[], &serde_json::to_vec(&outer).unwrap())
                .unwrap();
            decoder.has_next().unwrap();
            let message = decoder.next_dml_message().unwrap();
            decoder.has_next().unwrap();
            assert_eq!(message.commit_ts, 100);
            let event = message.materialize_async().await.unwrap();
            assert_eq!(compare(&event, &case["native"]["event"]), 37);
            assert_eq!(json!(*trace.lock().unwrap()), case["native"]["commands"]);
            snapshot::tests::finish(pool, task, true).await;
        }
        tokio::fs::remove_dir_all(root).await.unwrap();
    }
}

#[cfg(test)]
mod stream_tests {
    use super::*;
    use crate::compat::collections::BTreeMap;
    use crate::open::decoder::Scalar;
    use serde_json::json;

    fn native_row_kind(kind: RowKind) -> u64 {
        match kind {
            RowKind::Delete => 0,
            RowKind::Insert => 1,
            RowKind::Update => 2,
        }
    }

    pub(super) fn scalar(value: &Scalar, width: i64) -> Value {
        let hex = |bytes: &[u8]| bytes.iter().map(|b| format!("{b:02x}")).collect::<String>();
        match value {
            Scalar::Null => json!({"kind":"null"}),
            Scalar::Signed(value) => json!({"kind":"signed","value":value}),
            Scalar::Unsigned(value) => json!({"kind":"unsigned","value":value}),
            Scalar::Float32(value) => json!({"kind":"float32","bits":value.to_bits()}),
            Scalar::Float64(value) => json!({"kind":"float64","bits":value.to_bits()}),
            Scalar::Bytes(value) => json!({"kind":"bytes","hex":hex(value)}),
            Scalar::Decimal(value) => json!({"kind":"decimal","value":value}),
            Scalar::DateTime(value) => json!({"kind":"date_time","value":[value.year as u32,
            value.month as u32,value.day as u32,value.hour as u32,value.minute as u32,
            value.second as u32,value.micro]}),
            Scalar::DurationMicros(value) => json!({"kind":"duration_micros","value":value}),
            Scalar::Enum(value) => json!({"kind":"enum","value":value}),
            Scalar::Set(value) => json!({"kind":"set","value":value}),
            Scalar::Bit(value) => json!({"kind":"bit","value":value,
            "native_literal_hex":hex(&value.to_be_bytes()[8-((width+7)>>3) as usize..])}),
            Scalar::Json(value) => json!({"kind":"json","hex":hex(value)}),
            Scalar::Vector(value) => json!({"kind":"vector","hex":hex(value)}),
        }
    }

    #[test]
    fn complete_native_dml_and_watermark_traces_use_actual_decoder_and_lazy_messages() {
        let fixtures: Vec<Value> = serde_json::from_str(include_str!(
            "../../../tests/fixtures/canal-DML-stream-native.json"
        ))
        .unwrap();
        let (mut materialized, mut fields, mut watermarks) = (0, 0, 0);
        for fixture in &fixtures {
            let tables = SharedTables::default();
            let mut decoders = BTreeMap::new();
            let mut messages = BTreeMap::new();
            let mut pointers = BTreeMap::new();
            let mut active = String::new();
            for step in fixture["steps"].as_array().unwrap() {
                let d = &step["data"];
                let label = format!("{} {}", fixture["root"], step["sequence"]);
                match step["kind"].as_str().unwrap() {
                    "new_decoder" => {
                        let decoder = Decoder::with_tables(
                            d["config"]["EnableTiDBExtension"].as_bool().unwrap(),
                            Compression::None,
                            32 << 20,
                            Arc::clone(&tables),
                        )
                        .unwrap();
                        decoders.insert(d["object_id"].as_str().unwrap().to_owned(), decoder);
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
                            let native = match kind {
                                MessageType::Row => 1,
                                MessageType::Ddl => 2,
                                MessageType::Resolved => 3,
                            };
                            assert_eq!(Some(native), d["type"].as_u64(), "{label}");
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
                        assert_eq!(
                            Some(native_row_kind(message.kind)),
                            d["row_type"].as_u64(),
                            "{label}"
                        );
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
                        let pointer = Arc::as_ptr(&event.metadata) as usize;
                        if let Some(previous) = pointers.insert(
                            d["table_info_pointer"].as_str().unwrap().to_owned(),
                            pointer,
                        ) {
                            assert_eq!(
                                pointer, previous,
                                "native schema pointer identity: {label}"
                            );
                        }
                        let expected = &d["rows"][0];
                        assert_eq!(
                            Some(native_row_kind(event.kind)),
                            expected["row_type"].as_u64(),
                            "{label}"
                        );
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
                                    scalar(&actual.value, field.length),
                                    expected["value"],
                                    "{label} {}",
                                    actual.name
                                );
                                fields += 1;
                            }
                        }
                        materialized += 1;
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
                    other => panic!("unhandled native trace operation {other}"),
                }
            }
        }
        assert_eq!(
            (fixtures.len(), materialized, fields, watermarks),
            (16, 22, 324, 2)
        );
        println!("CANAL_NATIVE_DML_STREAM {} roots;{materialized} DML;{fields} fields;{watermarks} watermarks",fixtures.len());
    }

    fn row(ts: u64, value: i64) -> Vec<u8> {
        serde_json::to_vec(&json!({"database":"test","table":"t","type":"INSERT",
        "mysqlType":{"id":"int"},"pkNames":["id"],"data":[{"id":value.to_string()}],"_tidb":{"commitTs":ts}})).unwrap()
    }

    #[test]
    fn queued_messages_keep_owned_envelopes_after_decoder_and_cache_advance() {
        let mut decoder = Decoder::new(true, Compression::None, 4096).unwrap();
        decoder.add_key_value(&[], &row(100, 1)).unwrap();
        assert_eq!(decoder.has_next().unwrap(), Some(MessageType::Row));
        let first = decoder.next_dml_message().unwrap();
        decoder.observe_ddl("test", "t", 200).unwrap();
        // Native HasNext gates on the external bytes.Buffer length. Keep each
        // captured record in its own Add, as in the native consumer trace.
        decoder.add_key_value(&[], &row(300, 2)).unwrap();
        assert_eq!(decoder.has_next().unwrap(), Some(MessageType::Row));
        let second = decoder.next_dml_message().unwrap();
        assert_eq!(decoder.has_next().unwrap(), None);
        let second = second.materialize().unwrap();
        drop(decoder);
        let first = first.materialize().unwrap();
        assert_eq!(first.commit_ts, 100);
        assert_eq!(second.commit_ts, 300);
        assert_eq!(first.columns.as_ref().unwrap()[0].value, Scalar::Signed(1));
        assert_eq!(second.columns.as_ref().unwrap()[0].value, Scalar::Signed(2));
        assert!(!Arc::ptr_eq(&first.metadata, &second.metadata));
    }

    #[test]
    fn compression_limits_and_fragmented_input_preserve_unconsumed_records() {
        let input = row(123, 7);
        for compression in [Compression::None, Compression::Snappy, Compression::Lz4] {
            let mut decoder = Decoder::new(true, compression, 4096).unwrap();
            let cut = input.len() / 2;
            let encoded = compression.encode(input[..cut].to_vec()).unwrap();
            decoder.add_key_value(&[], &encoded).unwrap();
            assert!(decoder.has_next().is_err());
            let encoded = compression.encode(input[cut..].to_vec()).unwrap();
            decoder.add_key_value(&[], &encoded).unwrap();
            // A scanner error remains sticky after a later Add, matching the
            // pinned native partial-object-poisons-reader cases.
            assert!(decoder.has_next().is_err());
            let mut decoder = Decoder::new(true, compression, 4096).unwrap();
            for bytes in [&input[..cut], &input[cut..]] {
                decoder
                    .add_key_value(&[], &compression.encode(bytes.to_vec()).unwrap())
                    .unwrap();
            }
            assert_eq!(decoder.has_next().unwrap(), Some(MessageType::Row));
            assert_eq!(
                decoder
                    .next_dml_message()
                    .unwrap()
                    .materialize()
                    .unwrap()
                    .commit_ts,
                123
            );
            assert_eq!(decoder.has_next().unwrap(), None);
            let mut small = Decoder::new(true, compression, 16).unwrap();
            assert!(small
                .add_key_value(&[], &compression.encode(input.clone()).unwrap())
                .is_err());
        }
    }
}

#[cfg(test)]
mod temporal_tests {
    use super::*;

    #[test]
    fn declared_precision_values_metadata_and_rejections_match_native_consumer() {
        let fixture: Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/canal-temporal-declared-native.json"
        ))
        .unwrap();
        let (mut accepted, mut rejected, mut fields) = (0, 0, 0);
        for case in fixture["cases"].as_array().unwrap() {
            let label = case["input"]["label"].as_str().unwrap();
            let mut decoder = Decoder::new(true, Compression::None, 1 << 20).unwrap();
            let input = wire::tests::bytes(case["input"]["actions"][0]["hex"].as_str().unwrap());
            decoder.add_key_value(&[], &input).unwrap();
            assert_eq!(
                decoder.has_next().unwrap(),
                Some(MessageType::Row),
                "{label}"
            );
            let message = decoder.next_dml_message().unwrap();
            let expected = &case["native"]["trace"][3];
            let event = message.materialize();
            assert_eq!(
                event.is_ok(),
                expected["ok"].as_bool().unwrap(),
                "{label}: {:?}",
                event.as_ref().err()
            );
            if let Ok(event) = event {
                let event = json_tests::event(&event);
                assert_eq!(event, expected["data"], "{label}");
                accepted += 1;
                fields += event["rows"][0]["after"].as_array().unwrap().len();
            } else {
                rejected += 1;
            }
        }
        assert_eq!((accepted, rejected, fields), (700, 609, 700));
        println!("CANAL_NATIVE_DECLARED_TEMPORAL 1309 cases;700 accepted;609 rejected;700 fields;all metadata and values compared");
    }
}

#[cfg(test)]
mod original_scalar_tests {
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
            include_bytes!("../../../tests/fixtures/canal-original-scalar-contracts.jsonl.gz");
        BufReader::new(flate2::read::GzDecoder::new(compressed.as_slice()))
            .lines()
            .map(|line| serde_json::from_str::<Value>(&line.unwrap()).unwrap())
            .filter(|record| record["root"] == root)
            .collect()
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
        // The original mockstore chunk is retained; this lookup key is synthetic.
        let mut key = vec![b't'];
        key.extend_from_slice(&((table.id as u64) ^ (1 << 63)).to_be_bytes());
        key.extend_from_slice(b"_r");
        key.extend_from_slice(
            &((native["handle"].as_i64().unwrap() as u64) ^ (1 << 63)).to_be_bytes(),
        );
        Some(
            table
                .wire_values(
                    &key,
                    &STANDARD.decode(native["row_v2"].as_str().unwrap()).unwrap(),
                )
                .unwrap(),
        )
    }

    fn document(bytes: &[u8]) -> Value {
        let mut value: Value = serde_json::from_slice(bytes).unwrap();
        assert!(value["ts"].as_u64().unwrap() > 0);
        value.as_object_mut().unwrap().remove("ts");
        value
    }

    fn materialized(event: &DmlEvent, native: &Value) -> usize {
        assert_eq!(event.table_info(), &native["table_info"]);
        assert_eq!(Some(event.table_id), native["table_id"].as_i64());
        assert_eq!(Some(event.commit_ts), native["commit_ts"].as_u64());
        assert_eq!(event.schema, native["schema"].as_str().unwrap());
        assert_eq!(event.table, native["table"].as_str().unwrap());
        assert_eq!(event.kind, RowKind::Insert);
        assert!(!event.partial);
        let expected = &native["rows"][0];
        assert_eq!(expected["row_type"], 1);
        let mut fields = 0;
        for (side, actual) in [("after", &event.columns), ("before", &event.before)] {
            if expected[side].is_null() {
                assert!(actual.is_none());
                continue;
            }
            let actual = actual.as_ref().unwrap();
            let expected = expected[side].as_array().unwrap();
            assert_eq!(actual.len(), expected.len());
            for ((actual, expected), field) in
                actual.iter().zip(expected).zip(&event.metadata.fields)
            {
                assert_eq!(actual.name, expected["name"].as_str().unwrap());
                assert_eq!(Some(actual.mysql_type), expected["tp"].as_u64());
                assert_eq!(Some(actual.flags), expected["flags"].as_u64());
                assert_eq!(
                    super::stream_tests::scalar(&actual.value, field.length),
                    expected["value"],
                    "{}",
                    actual.name
                );
                fields += 1;
            }
        }
        fields
    }

    fn integer_sql(event: &DmlEvent, native: &[Value]) {
        let expected: Vec<&str> = native
            .iter()
            .filter(|r| r["kind"] == "assertion" && r["data"]["helper"] == "NotZero")
            .map(|r| r["data"]["arguments"][0]["value"].as_str().unwrap())
            .collect();
        assert_eq!(expected.len(), 3);
        // These are the exact strings captured from the original three getters.
        let actual = [
            event.pre_insert_sql(),
            event.pre_update_sql(),
            event.pre_replace_sql(),
        ];
        assert_eq!(actual.as_slice(), expected.as_slice());
        assert!(actual.iter().all(|sql| !sql.is_empty()));
        // Rendering SQL must not turn synthetic decoder metadata into feed metadata.
        assert!(event.table_info()["cols"]
            .as_array()
            .unwrap()
            .iter()
            .all(|c| c["state"] == 0));
    }

    fn replay(root: &str, expected_sessions: usize) {
        let records = records(root);
        let canonical: Vec<Value> = serde_json::from_str(include_str!(
            "../../../tests/fixtures/canal-DML-stream-native.json"
        ))
        .unwrap();
        let mut traces = canonical.iter().filter(|r| r["root"] == root);
        let trace = traces.next().unwrap();
        assert!(traces.next().is_none());
        let starts: Vec<usize> = records
            .iter()
            .enumerate()
            .filter(|(_, r)| r["kind"] == "new_row_encoder")
            .map(|(i, _)| i)
            .collect();
        assert_eq!(starts.len(), expected_sessions);
        let (mut packets, mut rows, mut fields, mut comparisons) = (0, 0, 0, 0);
        for (session, start) in starts.iter().copied().enumerate() {
            let end = starts.get(session + 1).copied().unwrap_or(records.len());
            let constructor = &records[start]["data"];
            assert_eq!(constructor["returned_non_nil"], true);
            assert_eq!(constructor["error"], Value::Null);
            let native_config = &constructor["config"];
            assert_eq!(native_config["Protocol"], 5);
            assert_eq!(
                native_config["LargeMessageHandle"]["large-message-handle-option"],
                "none"
            );
            assert_eq!(
                native_config["LargeMessageHandle"]["large-message-handle-compression"],
                "none"
            );
            let config = crate::canal::Config {
                enable_tidb_extension: native_config["EnableTiDBExtension"].as_bool().unwrap(),
                only_output_updated_columns: native_config["OnlyOutputUpdatedColumns"]
                    .as_bool()
                    .unwrap(),
                content_compatible: native_config["ContentCompatible"].as_bool().unwrap(),
                ..Default::default()
            };
            let callbacks = Arc::new(AtomicUsize::new(0));
            let mut encoder = row_batch::Encoder::new(
                &config,
                native_config["MaxMessageBytes"].as_u64().unwrap() as usize,
            );
            let (mut packet, mut decoder, mut message, mut event) =
                (None, None, None::<DmlMessage>, None::<DmlEvent>);
            for record in &records[start..end] {
                let d = &record["data"];
                match record["kind"].as_str().unwrap() {
                    "new_row_encoder" => {}
                    "append_row" => {
                        assert_eq!(d["error"], Value::Null);
                        let input = &d["input"];
                        let table = table(input);
                        let after = values(&table, &input["after"]);
                        let before = values(&table, &input["before"]);
                        assert!(after.is_some());
                        let row_key = input["row_key"]
                            .as_str()
                            .map(|v| STANDARD.decode(v).unwrap());
                        encoder
                            .append(row_batch::Event {
                                table: &table,
                                commit_ts: input["commit_ts"].as_u64().unwrap(),
                                after: after.as_deref(),
                                before: before.as_deref(),
                                row_key: row_key.as_deref(),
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
                        let mut actual = encoder.build();
                        let expected = d["messages"].as_array().unwrap();
                        assert_eq!(actual.len(), expected.len());
                        assert_eq!(actual.len(), 1);
                        let actual = actual.pop().unwrap();
                        assert_eq!(actual.rows, 1);
                        assert_eq!(expected[0]["rows"], 1);
                        assert_eq!(expected[0]["callback_non_nil"], true);
                        assert_eq!(callbacks.load(Ordering::SeqCst), 0);
                        // Supplemental Rust API check; the original type tests
                        // left their no-op hooks unused.
                        actual.post_flush();
                        assert_eq!(callbacks.load(Ordering::SeqCst), 1);
                        assert!(actual.packet.key.is_empty());
                        assert_eq!(
                            document(&actual.packet.value),
                            document(
                                &STANDARD
                                    .decode(expected[0]["value"].as_str().unwrap())
                                    .unwrap()
                            )
                        );
                        packet = Some(actual.packet);
                        assert!(encoder.build().is_empty());
                        packets += 1;
                    }
                    "new_decoder" => {
                        assert_eq!(d["returned_non_nil"], true);
                        assert_eq!(d["error"], Value::Null);
                        decoder = Some(
                            Decoder::new(
                                d["config"]["EnableTiDBExtension"].as_bool().unwrap(),
                                Compression::None,
                                d["config"]["MaxMessageBytes"].as_u64().unwrap() as usize,
                            )
                            .unwrap(),
                        );
                    }
                    "decoder_input" => {
                        let packet = packet.as_ref().unwrap();
                        assert_eq!(
                            document(&packet.value),
                            document(&STANDARD.decode(d["value"].as_str().unwrap()).unwrap())
                        );
                        decoder
                            .as_mut()
                            .unwrap()
                            .add_key_value(&packet.key, &packet.value)
                            .unwrap();
                    }
                    "has_next" => {
                        assert_eq!(d["exists"], true);
                        assert_eq!(d["type"], 1);
                        assert_eq!(
                            decoder.as_mut().unwrap().has_next().unwrap(),
                            Some(MessageType::Row)
                        );
                    }
                    "decoded_dml_message" => {
                        let actual = decoder.as_ref().unwrap().next_dml_message().unwrap();
                        assert_eq!(Some(actual.table_id), d["table_id"].as_i64());
                        assert_eq!(Some(actual.commit_ts), d["commit_ts"].as_u64());
                        assert_eq!(actual.schema, d["schema"].as_str().unwrap());
                        assert_eq!(actual.table, d["table"].as_str().unwrap());
                        assert_eq!(actual.kind, RowKind::Insert);
                        message = Some(actual);
                    }
                    "materialized_dml" => {
                        let actual = message.as_ref().unwrap().materialize().unwrap();
                        let native = trace["steps"]
                            .as_array()
                            .unwrap()
                            .iter()
                            .find(|r| {
                                r["sequence"] == record["sequence"]
                                    && r["kind"] == "materialized_dml"
                            })
                            .unwrap();
                        fields += materialized(&actual, &native["data"]);
                        if root == "TestIntegerTypes" {
                            integer_sql(&actual, &records[start..end]);
                        }
                        event = Some(actual);
                        rows += 1;
                    }
                    "compare_row" => {
                        assert_eq!(d["original_comparator_passed"], true);
                        let event = event.as_ref().unwrap();
                        assert_eq!(
                            event.columns.as_ref().unwrap().len(),
                            d["obtained_after"]["columns"].as_array().unwrap().len()
                        );
                        assert_eq!(
                            event.columns.as_ref().unwrap().len(),
                            d["origin_after"]["columns"].as_array().unwrap().len()
                        );
                        comparisons += 1;
                    }
                    "assertion" => assert_eq!(d["original_assertion_passed"], true),
                    kind => panic!("unhandled original scalar operation {kind}"),
                }
            }
            assert!(event.is_some());
        }
        assert_eq!((packets, rows), (expected_sessions, expected_sessions));
        assert_eq!(
            comparisons,
            if root == "TestIntegerContentCompatible" {
                0
            } else {
                expected_sessions
            }
        );
        println!("CANAL_RUST_POST_FLUSH_PRESENCE {root};{packets} callbacks;original type hooks were not invoked");
        println!("CANAL_ORIGINAL_SCALAR {root};{packets} complete packets;{rows} materialized rows;{fields} exact native fields");
    }

    #[test]
    fn original_integer_content_compatible() {
        replay("TestIntegerContentCompatible", 1);
    }
    #[test]
    fn original_integer_types() {
        replay("TestIntegerTypes", 4);
    }
    #[test]
    fn original_float_types() {
        replay("TestFloatTypes", 1);
    }
    #[test]
    fn original_time_types() {
        replay("TestTimeTypes", 1);
    }
    #[test]
    fn original_string_types() {
        replay("TestStringTypes", 1);
    }
    #[test]
    fn original_blob_types() {
        replay("TestBlobTypes", 1);
    }
    #[test]
    fn original_text_types() {
        replay("TestTextTypes", 1);
    }
    #[test]
    fn original_other_types() {
        replay("TestOtherTypes", 1);
    }

    #[test]
    fn pre_sql_templates_quote_names_and_preserve_synthetic_metadata() {
        let input = serde_json::json!({"database":"d`b", "table":"t`x", "type":"INSERT",
        "mysqlType":{"z":"int","a`b":"int"}, "data":[{"z":"2","a`b":"1"}]});
        let mut decoder = Decoder::new(false, Compression::None, 4096).unwrap();
        decoder
            .add_key_value(&[], &serde_json::to_vec(&input).unwrap())
            .unwrap();
        assert_eq!(decoder.has_next().unwrap(), Some(MessageType::Row));
        let event = decoder.next_dml_message().unwrap().materialize().unwrap();
        let native = event.table_info().clone();
        assert_eq!(
            event.pre_insert_sql(),
            "INSERT INTO `d``b`.`t``x` (`a``b`,`z`) VALUES (?,?)"
        );
        assert_eq!(
            event.pre_replace_sql(),
            "REPLACE INTO `d``b`.`t``x` (`a``b`,`z`) VALUES (?,?)"
        );
        assert_eq!(
            event.pre_update_sql(),
            "UPDATE `d``b`.`t``x` SET `a``b` = ?,`z` = ?"
        );
        let first = event.pre_insert_sql().as_ptr();
        assert_eq!(first, event.pre_insert_sql().as_ptr());
        assert_eq!(event.table_info(), &native);
    }

    #[test]
    fn pre_sql_templates_remain_bound_to_each_schema_version_after_ddl() {
        let mut decoder = Decoder::new(true, Compression::None, 4096).unwrap();
        let row = |ts, column: &str| {
            serde_json::to_vec(&serde_json::json!({"database":"test", "table":"t",
        "type":"INSERT", "mysqlType":{(column):"int"}, "data":[{(column):"1"}], "_tidb":{"commitTs":ts}})).unwrap()
        };
        decoder.add_key_value(&[], &row(100, "old_column")).unwrap();
        assert_eq!(decoder.has_next().unwrap(), Some(MessageType::Row));
        let first = decoder.next_dml_message().unwrap().materialize().unwrap();
        let old_sql = first.pre_insert_sql().to_owned();
        decoder.observe_ddl("test", "t", 200).unwrap();
        decoder.add_key_value(&[], &row(300, "new_column")).unwrap();
        assert_eq!(decoder.has_next().unwrap(), Some(MessageType::Row));
        let second = decoder.next_dml_message().unwrap().materialize().unwrap();
        assert_eq!(old_sql, "INSERT INTO `test`.`t` (`old_column`) VALUES (?)");
        assert_eq!(
            second.pre_insert_sql(),
            "INSERT INTO `test`.`t` (`new_column`) VALUES (?)"
        );
        assert!(!Arc::ptr_eq(&first.metadata, &second.metadata));
        drop(decoder);
        assert_eq!(first.pre_insert_sql(), old_sql);
        assert_eq!(
            first.pre_update_sql(),
            "UPDATE `test`.`t` SET `old_column` = ?"
        );
        assert_eq!(
            second.pre_replace_sql(),
            "REPLACE INTO `test`.`t` (`new_column`) VALUES (?)"
        );
    }
}

#[cfg(test)]
mod original_selection_tests {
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
            include_bytes!("../../../tests/fixtures/canal-original-selection-contracts.jsonl.gz");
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
            only_output_updated_columns: native_config["OnlyOutputUpdatedColumns"]
                .as_bool()
                .unwrap(),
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
        let mut decoder =
            Decoder::new(config.enable_tidb_extension, Compression::None, limit).unwrap();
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
            "../../../tests/fixtures/canal-DML-stream-native.json"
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
                super::stream_tests::scalar(&actual[0].value, event.metadata.fields[0].length)
                    ["value"],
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
        println!("CANAL_RUST_POST_FLUSH_PRESENCE {root};1 callback;original hook was not invoked");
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
}

#[cfg(test)]
mod original_large_tests {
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
        let bytes = include_bytes!(
            "../../../tests/fixtures/canal-original-large-message-contracts.jsonl.gz"
        );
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
        let (config, limit, compression) =
            config(operation(&records, "new_row_encoder"), spec.clone());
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
            // The upstream object itself was not retained. This is a fresh Rust publication.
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
            "../../../tests/fixtures/canal-original-large-message-native.json"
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
                "../../../tests/fixtures/canal-original-large-message-comparison.json"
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
                    // Binary literal comparison ignores leading zero bytes.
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
        println!("CANAL_RUST_POST_FLUSH_PRESENCE {root};1 callback;original hook was not invoked");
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
}

#[cfg(test)]
mod original_e2e_tests {
    use super::*;
    use crate::compat::collections::BTreeMap;
    use crate::{
        canal::{self, row_batch, Config},
        claim_check::{Publisher, Reader, Spec},
        codec::Table,
        message::Message,
    };
    use base64::{engine::general_purpose::STANDARD, Engine};
    use std::{
        io::{BufRead, BufReader, Read},
        path::Path,
    };

    fn records(root: &str) -> Vec<Value> {
        let raw =
            include_bytes!("../../../tests/fixtures/canal-original-eight-E2E-contracts.jsonl.gz");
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
                } else if column.mysql_type == 254 && original["flags"].as_u64().unwrap() & 128 != 0
                {
                    // TiCDC compares binary CHAR prefixes up to the shorter length.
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
            "../../../tests/fixtures/canal-original-eight-E2E-native.json"
        ))
        .unwrap();
        let comparisons: Vec<Value> = serde_json::from_str(include_str!(
            "../../../tests/fixtures/canal-original-eight-E2E-comparison.json"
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
                        publishers
                            .insert(id.to_owned(), Publisher::open(spec.clone()).await.unwrap());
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
                    // The key-only case supplies an unused database handle and never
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
                    let message =
                        canal::resolved(data["commit_ts"].as_u64().unwrap(), config, *limit)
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
                        .find(|entry| {
                            entry["root"] == root && entry["sequence"] == record["sequence"]
                        })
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
                        .find(|entry| {
                            entry["root"] == root && entry["sequence"] == record["sequence"]
                        })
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
}
