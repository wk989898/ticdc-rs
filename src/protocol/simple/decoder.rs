//! Simple messages retain their exact schema version and own their lazy DML data.
use super::Config;
pub use crate::open::decoder::{Blocked, Column, MessageType, RowKind, Scalar};
use crate::open::decoder::{SharedTables, Tables};
use anyhow::{bail, ensure, Context, Result};
use serde::Serialize;
use serde_json::{json, Value};
use std::{
    collections::{BTreeMap, VecDeque},
    sync::Arc,
};

mod command;
mod schema;
pub(crate) use command::command;
mod snapshot;
mod value;
pub(crate) use value::checksum_native;
mod wire;
pub use schema::Schema;
pub use snapshot::Source as SnapshotSource;

struct Resources {
    config: Config,
    limit: usize,
    claims: Option<Arc<crate::claim_check::Reader>>,
    upstream: Option<Arc<SnapshotSource>>,
    tables: SharedTables,
}
pub struct Decoder {
    value: Option<Vec<u8>>,
    message: Option<Arc<Value>>,
    memo: BTreeMap<(String, String, u64), Arc<Schema>>,
    cached: VecDeque<Arc<Value>>,
    released: Vec<DmlMessage>,
    resources: Arc<Resources>,
}
#[cfg_attr(
    not(test),
    expect(dead_code, reason = "lazy metadata is checked by decoder tests")
)]
pub struct DmlMessage {
    pub table_id: i64,
    pub schema: String,
    pub table: String,
    pub commit_ts: u64,
    pub kind: RowKind,
    message: Arc<Value>,
    metadata: Arc<Schema>,
    resources: Arc<Resources>,
}
pub struct DmlEvent {
    pub table_id: i64,
    pub start_ts: u64,
    pub commit_ts: u64,
    pub schema: String,
    pub table: String,
    pub kind: RowKind,
    pub columns: Option<Vec<Column>>,
    pub before: Option<Vec<Column>>,
    pub checksum: Option<Value>,
    metadata: Arc<Schema>,
}
#[derive(Debug, Serialize)]
pub struct DdlEvent {
    pub schema: String,
    pub table: String,
    pub commit_ts: u64,
    pub query: String,
    pub action: u64,
    pub blocked: Option<Blocked>,
    pub extra_schema: String,
    pub extra_table: String,
    pub table_info: Value,
    pub pre_table_info: Option<Value>,
}
impl DmlEvent {
    pub fn table_info(&self) -> &Value {
        &self.metadata.native
    }
}
fn text<'a>(value: &'a Value, key: &str) -> &'a str {
    value[key].as_str().unwrap_or_default()
}
fn counter(value: &Value, key: &str) -> u64 {
    value[key]
        .as_u64()
        .or_else(|| value[key].as_i64().map(|n| n as u64))
        .unwrap_or(0)
}
fn key(message: &Value) -> (String, String, u64) {
    (
        text(message, "database").into(),
        text(message, "table").into(),
        counter(message, "schemaVersion"),
    )
}
fn row_kind(message: &Value) -> Result<RowKind> {
    Ok(match text(message, "type") {
        "INSERT" => RowKind::Insert,
        "UPDATE" => RowKind::Update,
        "DELETE" => RowKind::Delete,
        _ => bail!("unknown Simple DML type"),
    })
}
impl Decoder {
    #[cfg(test)]
    pub fn new(config: Config, limit: usize) -> Result<Self> {
        Self::with_resources(config, limit, SharedTables::default(), None)
    }
    #[cfg(test)]
    pub fn with_resources(
        config: Config,
        limit: usize,
        tables: SharedTables,
        claims: Option<Arc<crate::claim_check::Reader>>,
    ) -> Result<Self> {
        Self::with_sources(config, limit, tables, claims, None)
    }
    pub fn with_sources(
        config: Config,
        limit: usize,
        tables: SharedTables,
        claims: Option<Arc<crate::claim_check::Reader>>,
        upstream: Option<Arc<SnapshotSource>>,
    ) -> Result<Self> {
        ensure!(
            limit > 0 && limit < usize::MAX,
            "invalid Simple message limit"
        );
        config.validate()?;
        ensure!(
            upstream.is_some()
                || !config
                    .large_message
                    .as_ref()
                    .is_some_and(|v| v.handle_key_only),
            "handle-key-only is enabled, but upstream TiDB is not provided"
        );
        *tables
            .lock()
            .map_err(|_| anyhow::anyhow!("Simple table state lock poisoned"))? = Tables::default();
        Ok(Self {
            value: None,
            message: None,
            memo: BTreeMap::new(),
            cached: VecDeque::new(),
            released: Vec::new(),
            resources: Arc::new(Resources {
                config,
                limit,
                claims,
                upstream,
                tables,
            }),
        })
    }
    pub fn add_key_value(&mut self, _key: &[u8], bytes: &[u8]) -> Result<()> {
        ensure!(
            self.value.is_none(),
            "previous Simple value has not been read"
        );
        ensure!(
            bytes.len() <= self.resources.limit,
            "Simple message limit exceeded"
        );
        self.value = Some(wire::decompress(
            self.resources.config.compression(),
            bytes,
            self.resources.limit,
        )?);
        Ok(())
    }
    pub fn has_next(&mut self) -> Result<Option<MessageType>> {
        self.has_next_with(wire::parse)
    }
    fn has_next_with(
        &mut self,
        parse: impl FnOnce(&[u8], bool) -> Result<Value>,
    ) -> Result<Option<MessageType>> {
        let Some(bytes) = self.value.as_ref() else {
            return Ok(None);
        };
        let message = parse(bytes, self.resources.config.encoding_format == "avro")?;
        self.value = None;
        let kind = if !message["data"].is_null() || !message["old"].is_null() {
            MessageType::Row
        } else if message["type"] == "WATERMARK" {
            MessageType::Resolved
        } else {
            MessageType::Ddl
        };
        self.message = Some(Arc::new(message));
        Ok(Some(kind))
    }
    pub fn next_resolved_event(&mut self) -> Result<u64> {
        let message = self.message.as_ref().context("Simple message is not set")?;
        ensure!(
            message["type"] == "WATERMARK",
            "Simple message is not watermark"
        );
        let ts = counter(message, "commitTs");
        self.message = None;
        Ok(ts)
    }
    fn lazy(&self, message: Arc<Value>, metadata: Arc<Schema>) -> Result<DmlMessage> {
        Ok(DmlMessage {
            table_id: message["tableID"].as_i64().unwrap_or(0),
            schema: text(&message, "database").into(),
            table: text(&message, "table").into(),
            commit_ts: counter(&message, "commitTs"),
            kind: row_kind(&message)?,
            message,
            metadata,
            resources: self.resources.clone(),
        })
    }
    pub fn next_dml_message(&mut self) -> Result<Option<DmlMessage>> {
        let message = self.message.as_ref().context("Simple message is not set")?;
        ensure!(
            !message["data"].is_null() || !message["old"].is_null(),
            "invalid Simple DML data"
        );
        let message = self.message.take().context("Simple message is not set")?;
        if let Some(metadata) = self.memo.get(&key(&message)) {
            Ok(Some(self.lazy(message, metadata.clone())?))
        } else {
            self.cached.push_back(message);
            Ok(None)
        }
    }
    fn remember(&mut self, schema: Arc<Schema>) {
        if !schema.schema.is_empty() && !schema.table.is_empty() {
            self.memo
                .entry((schema.schema.clone(), schema.table.clone(), schema.version))
                .or_insert(schema);
        }
    }
    pub fn next_ddl_event(&mut self) -> Result<DdlEvent> {
        let message = self.message.as_ref().context("Simple message is not set")?;
        let metadata = Arc::new(Schema::build(&message["tableSchema"])?);
        let previous = if message["preTableSchema"].is_null() {
            None
        } else {
            Some(Arc::new(Schema::build(&message["preTableSchema"])?))
        };
        let query = text(message, "sql").to_owned();
        let mut tables = self
            .resources
            .tables
            .lock()
            .map_err(|_| anyhow::anyhow!("Simple table state lock poisoned"))?;
        tables.register_physical(&metadata.schema, &metadata.table, metadata.id);
        let (action, blocked, renamed) = if query.is_empty() {
            (0, None, None)
        } else {
            let (action, query) = crate::canal::decoder::action::parse_query(&query)?;
            // Simple carries the physical table schema for comment changes.
            // The shared Open decoder rejects this action on its own wire.
            let (blocked, renamed) = if action == 17 {
                let blocked = Blocked {
                    influence: crate::open::decoder::Influence::Normal,
                    table_ids: tables.blocked(&metadata.schema, &metadata.table),
                };
                (blocked, None)
            } else {
                tables.ddl(&metadata.schema, &metadata.table, action, &query)?
            };
            (action, Some(blocked), renamed)
        };
        drop(tables);
        let result = DdlEvent {
            schema: metadata.schema.clone(),
            table: metadata.table.clone(),
            commit_ts: counter(message, "commitTs"),
            query,
            action,
            blocked,
            extra_schema: renamed
                .as_ref()
                .map(|(schema, _)| schema.clone())
                .or_else(|| previous.as_ref().map(|v| v.schema.clone()))
                .unwrap_or_default(),
            extra_table: renamed
                .as_ref()
                .map(|(_, table)| table.clone())
                .or_else(|| previous.as_ref().map(|v| v.table.clone()))
                .unwrap_or_default(),
            table_info: metadata.native.clone(),
            pre_table_info: previous.as_ref().map(|v| v.native.clone()),
        };
        self.message = None;
        self.remember(metadata);
        if let Some(previous) = previous {
            self.remember(previous);
        }
        let mut pending = VecDeque::new();
        while let Some(message) = self.cached.pop_front() {
            if let Some(metadata) = self.memo.get(&key(&message)) {
                self.released.push(self.lazy(message, metadata.clone())?);
            } else {
                pending.push_back(message);
            }
        }
        self.cached = pending;
        Ok(result)
    }
    pub fn get_cached_messages(&mut self) -> Vec<DmlMessage> {
        std::mem::take(&mut self.released)
    }
    #[cfg(test)]
    pub fn cached_count(&self) -> usize {
        self.cached.len()
    }
    #[cfg(test)]
    pub fn pending_message(&self) -> Option<&Value> {
        self.message.as_deref()
    }
}
impl DmlMessage {
    pub async fn materialize(&self) -> Result<Option<DmlEvent>> {
        let mut message = self.message.clone();
        let mut depth = 0;
        while !text(&message, "claimCheckLocation").is_empty() {
            ensure!(depth < 64, "Simple claim-check recursion limit exceeded");
            depth += 1;
            let reader = self
                .resources
                .claims
                .as_ref()
                .context("Simple claim-check storage is not provided")?;
            let bytes = reader.read(text(&message, "claimCheckLocation")).await?;
            let bytes = wire::decompress(
                self.resources.config.compression(),
                &bytes,
                self.resources.limit,
            )?;
            message = Arc::new(wire::parse(
                &bytes,
                self.resources.config.encoding_format == "avro",
            )?);
        }
        if message["handleKeyOnly"] == true {
            let upstream = self
                .resources
                .upstream
                .as_ref()
                .context("Simple upstream snapshot is not provided")?;
            message = Arc::new(upstream.assemble(&message, &self.metadata).await?);
        }
        let kind = row_kind(&message)?;
        let data = message["data"].as_object();
        let mut old = message["old"].as_object().cloned().unwrap_or_default();
        if kind == RowKind::Update {
            if let Some(data) = data {
                for (name, value) in data {
                    old.entry(name.clone()).or_insert_with(|| value.clone());
                }
            }
        }
        let columns = (kind != RowKind::Delete)
            .then(|| value::columns(&self.metadata, data))
            .transpose()?;
        let before = (kind != RowKind::Insert)
            .then(|| value::columns(&self.metadata, Some(&old)))
            .transpose()?;
        let checksum = (self.resources.config.checksum && !message["checksum"].is_null())
            .then(|| message["checksum"].clone());
        if let Some(checksum) = &checksum {
            if checksum["corrupted"] == true {
                return Ok(None);
            }
            for (field, row) in [("current", &columns), ("previous", &before)] {
                let expected = counter(checksum, field) as u32;
                if expected != 0
                    && value::checksum(row.as_deref().unwrap_or_default(), &self.metadata)?
                        != expected
                {
                    return Ok(None);
                }
            }
        }
        self.resources
            .tables
            .lock()
            .map_err(|_| anyhow::anyhow!("Simple table state lock poisoned"))?
            .register_physical(
                &self.metadata.schema,
                &self.metadata.table,
                message["tableID"].as_i64().unwrap_or(0),
            );
        Ok(Some(DmlEvent {
            table_id: message["tableID"].as_i64().unwrap_or(0),
            start_ts: counter(&message, "startTs"),
            commit_ts: counter(&message, "commitTs"),
            schema: self.metadata.schema.clone(),
            table: self.metadata.table.clone(),
            kind,
            columns,
            before,
            checksum,
            metadata: self.metadata.clone(),
        }))
    }
}

#[cfg(test)]
#[path = "decoder/peer_test.rs"]
mod peer_test;
#[cfg(test)]
#[path = "decoder/producer_tests.rs"]
mod producer_tests;
#[cfg(test)]
#[path = "decoder/tests.rs"]
mod tests;
