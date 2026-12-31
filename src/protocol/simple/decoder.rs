//! Simple messages retain their exact schema version and own their lazy DML data.
use super::Config;
use crate::compat::collections::BTreeMap;
pub use crate::open::decoder::{Blocked, Column, MessageType, RowKind, Scalar};
use crate::open::decoder::{SharedTables, Tables};
use anyhow::{bail, ensure, Context, Result};
use serde::Serialize;
use serde_json::{json, Value};
use std::{collections::VecDeque, sync::Arc};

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
mod peer_test {
    use serde_json::{json, Value};
    use sqlx::MySqlPool;
    use std::{
        sync::{Arc, Mutex},
        time::Duration,
    };
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::{TcpListener, TcpStream},
        task::JoinHandle,
    };

    fn unhex(text: &str) -> Vec<u8> {
        (0..text.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(&text[i..i + 2], 16).unwrap())
            .collect()
    }
    async fn write(stream: &mut TcpStream, seq: u8, bytes: &[u8]) {
        assert!(bytes.len() < 65536);
        let n = bytes.len() as u32;
        let mut wire = n.to_le_bytes().to_vec();
        wire[3] = seq;
        wire.extend_from_slice(bytes);
        stream.write_all(&wire).await.unwrap();
    }
    async fn read(stream: &mut TcpStream) -> Option<Vec<u8>> {
        let mut h = [0; 4];
        if stream.read_exact(&mut h).await.is_err() {
            return None;
        }
        let n = usize::from(h[0]) | (usize::from(h[1]) << 8) | (usize::from(h[2]) << 16);
        assert!(n > 0 && n < 1 << 20);
        let mut bytes = vec![0; n];
        stream.read_exact(&mut bytes).await.unwrap();
        Some(bytes)
    }
    fn string(out: &mut Vec<u8>, bytes: &[u8]) {
        assert!(bytes.len() < 251);
        out.push(bytes.len() as u8);
        out.extend_from_slice(bytes)
    }
    pub(crate) async fn setup(
        input: &Value,
    ) -> (MySqlPool, JoinHandle<()>, Arc<Mutex<Vec<String>>>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let trace = Arc::new(Mutex::new(Vec::new()));
        let commands = Arc::clone(&trace);
        let input = input.clone();
        let task = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            tokio::time::timeout(Duration::from_secs(10), async {
            let mut hello = vec![10];
            hello.extend_from_slice(b"8.0.0-snapshot-peer\0");
            hello.extend_from_slice(&7u32.to_le_bytes());
            hello.extend_from_slice(b"12345678\0");
            hello.extend_from_slice(&0x8201u16.to_le_bytes());
            hello.extend_from_slice(&[45, 2, 0, 0, 0, 0]);
            hello.extend_from_slice(&[0; 10]);
            hello.extend_from_slice(b"abcdefghijkl\0");
            write(&mut stream, 0, &hello).await;
            if read(&mut stream).await.is_none() {
                return;
            };
            write(&mut stream, 2, &[0, 0, 0, 2, 0, 0, 0]).await;
            let mut index = 0;
            while let Some(body) = read(&mut stream).await {
                if body[0] == 1 {
                    return;
                }
                if body[0] == 14 {
                    write(&mut stream, 1, &[0, 0, 0, 2, 0, 0, 0]).await;
                    continue;
                }
                assert_eq!(body[0], 3, "snapshot queries must use MySQL text protocol");
                let query = String::from_utf8(body[1..].to_vec()).unwrap();
                let is_timezone=query=="SELECT @@global.time_zone";
                if !is_timezone && !query.starts_with("set @@tidb_snapshot=")
                    && !query.starts_with("select * from ")
                {
                    write(&mut stream, 1, &[0, 0, 0, 2, 0, 0, 0]).await;
                    continue;
                }
                commands.lock().unwrap().push(query.clone());
                let timezone=json!({"columns":[{"name":"@@global.time_zone","type":253,"charset":45,"length":64,"flags":0}],"rows":[["53595354454d"]]});
                let snap = if is_timezone {&timezone} else {&input["snapshots"][index]};
                assert!(!snap.is_null(), "extra query {query}");
                if query.starts_with("set @@tidb_snapshot=") {
                    if snap["set_error"] == true {
                        write(&mut stream, 1, b"\xff\x77\x1f#HY000snapshot peer failure").await;
                    } else {
                        write(&mut stream, 1, &[0, 0, 0, 2, 0, 0, 0]).await;
                    }
                    continue;
                }
                if snap["query_error"] == true {
                    write(&mut stream, 1, b"\xff\x51\x04#HY000snapshot peer failure").await;
                    index += 1;
                    continue;
                }
                let columns = snap["columns"].as_array().unwrap();
                let mut seq = 1;
                write(&mut stream, seq, &[columns.len() as u8]).await;
                seq += 1;
                for column in columns {
                    let mut data = Vec::new();
                    let name = column["name"].as_str().unwrap();
                    for name in ["def", "test", "t", "t", name, name] {
                        string(&mut data, name.as_bytes());
                    }
                    data.push(12);
                    data.extend_from_slice(
                        &(column["charset"].as_u64().unwrap() as u16).to_le_bytes(),
                    );
                    data.extend_from_slice(
                        &(column["length"].as_u64().unwrap() as u32).to_le_bytes(),
                    );
                    data.push(column["type"].as_u64().unwrap() as u8);
                    data.extend_from_slice(
                        &(column["flags"].as_u64().unwrap() as u16).to_le_bytes(),
                    );
                    data.extend_from_slice(&[0, 0, 0]);
                    write(&mut stream, seq, &data).await;
                    seq += 1;
                }
                write(&mut stream, seq, &[254, 0, 0, 2, 0]).await;
                seq += 1;
                for row in snap["rows"].as_array().unwrap() {
                    let mut data = Vec::new();
                    for value in row.as_array().unwrap() {
                        if value.is_null() {
                            data.push(251)
                        } else {
                            string(&mut data, &unhex(value.as_str().unwrap()));
                        }
                    }
                    write(&mut stream, seq, &data).await;
                    seq += 1;
                }
                if snap["row_error"] == true {
                    write(&mut stream, seq, b"\xff\x51\x04#HY000row peer failure").await;
                } else {
                    write(&mut stream, seq, &[254, 0, 0, 2, 0]).await;
                }
                if !is_timezone { index += 1; }
            }
        })
        .await
        .unwrap();
        });
        let options = sqlx::mysql::MySqlConnectOptions::new()
            .host("127.0.0.1")
            .port(port)
            .username("root")
            .ssl_mode(sqlx::mysql::MySqlSslMode::Disabled);
        let pool = sqlx::mysql::MySqlPoolOptions::new()
            .max_connections(1)
            .acquire_timeout(Duration::from_secs(3))
            .connect_lazy_with(options);
        (pool, task, trace)
    }
    pub(crate) async fn finish(pool: MySqlPool, task: JoinHandle<()>, has_queries: bool) {
        pool.close().await;
        if has_queries {
            tokio::time::timeout(Duration::from_secs(2), task)
                .await
                .unwrap()
                .unwrap();
        } else {
            task.abort();
            assert!(task.await.unwrap_err().is_cancelled());
        }
    }
}

#[cfg(test)]
mod producer_tests {
    //! Re-encode the original producer inputs, using the original parser's packets.
    use super::*;
    use crate::{
        codec::Table,
        large_message::{Compression, Spec},
        simple,
    };
    use base64::{engine::general_purpose::STANDARD, Engine};

    fn config(raw: &Value) -> Config {
        let large = &raw["LargeMessageHandle"];
        Config {
            encoding_format: raw["EncodingFormat"].as_str().unwrap().into(),
            checksum: raw["EnableRowChecksum"] == true,
            large_message: Some(Spec {
                compression: match large["large-message-handle-compression"].as_str().unwrap() {
                    "none" => Compression::None,
                    "snappy" => Compression::Snappy,
                    "lz4" => Compression::Lz4,
                    _ => unreachable!(),
                },
                handle_key_only: large["large-message-handle-option"] == "handle-key-only",
                claim_check: (large["large-message-handle-option"] == "claim-check").then(|| {
                    crate::claim_check::Spec {
                        storage_uri: large["claim-check-storage-uri"].as_str().unwrap().into(),
                        raw_value: large["claim-check-raw-value"] == true,
                    }
                }),
            }),
            ..Default::default()
        }
    }
    fn table(raw: &Value, version: &Value, routed: bool) -> Option<Table> {
        if raw.is_null() {
            return None;
        }
        let mut native = raw["table_info"].clone();
        for name in ["cols", "index_info"] {
            if native[name].is_null() {
                native[name] = json!([]);
            }
        }
        native["update_timestamp"] = version.as_u64().map_or(json!(0), |v| json!(v));
        let mut table = Table::from_value_mode(
            &native,
            raw["schema"].as_str().unwrap(),
            raw["table"].as_str().unwrap(),
            true,
        )
        .unwrap();
        if routed {
            // These are the explicit CloneWithRouting arguments in the pinned
            // common.NewRoutedTableInfo4Test helper, independently of its output.
            table
                .set_target(crate::table_route::Name::new("target_db", "target_table"))
                .unwrap();
        }
        Some(table)
    }
    fn image(table: &Table, row: &Value) -> Option<Vec<Value>> {
        if row.is_null() {
            return None;
        }
        let mut key = table.prefix.clone();
        let handle = row["handle"].as_i64().unwrap();
        key.extend_from_slice(&((handle as u64) ^ (1u64 << 63)).to_be_bytes());
        Some(
            table
                .wire_values(
                    &key,
                    &STANDARD.decode(row["row_v2"].as_str().unwrap()).unwrap(),
                )
                .unwrap(),
        )
    }
    fn normalize(value: &mut Value) {
        match value {
            Value::Object(map) => {
                // The original tests compare the decoded timestamp, whose native
                // Simple consumer ignores the location label. The default is
                // Local; the Rust producer carries the explicit server zone name.
                if map.contains_key("location") && map.contains_key("value") {
                    map.remove("location");
                }
                if let Some(Value::String(location)) = map.get_mut("claimCheckLocation") {
                    if !location.is_empty() {
                        let name = location.rsplit('/').next().unwrap();
                        assert!(uuid::Uuid::parse_str(name.strip_suffix(".json").unwrap()).is_ok());
                        *location = "<generated-claim-location>".into();
                    }
                }
                for value in map.values_mut() {
                    normalize(value);
                }
            }
            Value::Array(values) => {
                for value in values {
                    normalize(value);
                }
            }
            _ => {}
        }
    }
    fn difference(actual: &Value, expected: &Value, path: String) -> Option<String> {
        if actual == expected {
            return None;
        }
        match (actual, expected) {
            (Value::Object(a), Value::Object(b)) => {
                for (key, value) in a {
                    if let Some(other) = b.get(key) {
                        if let Some(diff) = difference(value, other, format!("{path}.{key}")) {
                            return Some(diff);
                        }
                    } else {
                        return Some(format!("{path}.{key}: extra encoded field"));
                    }
                }
                for key in b.keys() {
                    if !a.contains_key(key) {
                        return Some(format!("{path}.{key}: missing encoded field"));
                    }
                }
            }
            (Value::Array(a), Value::Array(b)) => {
                if a.len() != b.len() {
                    return Some(format!(
                        "{path}: {} encoded versus {} original elements",
                        a.len(),
                        b.len()
                    ));
                }
                for (index, (a, b)) in a.iter().zip(b).enumerate() {
                    if let Some(diff) = difference(a, b, format!("{path}[{index}]")) {
                        return Some(diff);
                    }
                }
            }
            _ => {
                return Some(format!(
                    "{path}: encoded {} original {}",
                    actual.to_string().chars().take(120).collect::<String>(),
                    expected.to_string().chars().take(120).collect::<String>()
                ))
            }
        }
        unreachable!()
    }
    fn check_case(case: &Value) {
        let root = case["root"].as_str().unwrap();
        let cfg = config(&case["config"]);
        let native = &case["native_decoded_message"];
        let build = native["buildTs"].as_i64().unwrap_or(0);
        let max = case["config"]["MaxMessageBytes"].as_u64().unwrap() as usize;
        let routed = root == "TestEncodeRoutedEventsUsesTargetNames";
        let result = match case["kind"].as_str().unwrap() {
            "encode_checkpoint" => {
                simple::watermark(case["checkpoint"].as_u64().unwrap(), &cfg, build)
            }
            "encode_ddl" => {
                let input = &case["input"];
                let current = table(
                    &input["table_info"],
                    &native["tableSchema"]["version"],
                    routed,
                );
                let previous = table(
                    &input["multiple_table_infos"][1],
                    &native["preTableSchema"]["version"],
                    routed,
                );
                if native["type"] == "BOOTSTRAP" {
                    simple::bootstrap(current.as_ref().unwrap(), &cfg, max, build)
                } else {
                    simple::ddl(
                        input["action"].as_u64().unwrap(),
                        input["query"].as_str().unwrap(),
                        input["commit_ts"].as_u64().unwrap(),
                        current.as_ref(),
                        previous.as_ref(),
                        &cfg,
                        max,
                        build,
                    )
                }
            }
            "append_row" => {
                let input = &case["input"];
                let table = table(&input["table_info"], &native["schemaVersion"], routed).unwrap();
                let after = image(&table, &input["after"]);
                let before = image(&table, &input["before"]);
                let physical = input["physical_table_id"].as_i64().unwrap();
                let result = simple::row_values(
                    &table,
                    physical,
                    input["commit_ts"].as_u64().unwrap(),
                    after.as_deref(),
                    before.as_deref(),
                    None,
                    &cfg,
                    max,
                    None,
                    build,
                );
                // Kafka/Pulsar publish a claim before this shared production
                // guard rejects an oversized reference. No broker is needed
                // for the original test's typed size-error assertion.
                result.and_then(|message| {
                    crate::canal::check_reference(&message, max)?;
                    Ok(message)
                })
            }
            _ => unreachable!(),
        };
        if !case["native_error"].is_null() {
            let error = result.err().unwrap_or_else(|| {
                panic!("{root}:{} expected original size rejection", case["site"])
            });
            assert!(
                error.is::<crate::large_message::TooLarge>(),
                "{root}:{} {error:#}",
                case["site"]
            );
            return;
        }
        let actual = result.unwrap_or_else(|e| panic!("{root}:{} {e:#}", case["site"]));
        let expected_bytes = STANDARD
            .decode(case["native_packet"]["value"].as_str().unwrap())
            .unwrap();
        let mut expected = wire::parse(
            &wire::decompress(cfg.compression(), &expected_bytes, 64 << 20).unwrap(),
            cfg.encoding_format == "avro",
        )
        .unwrap();
        let mut encoded = wire::parse(
            &wire::decompress(cfg.compression(), &actual.value, 64 << 20).unwrap(),
            cfg.encoding_format == "avro",
        )
        .unwrap();
        normalize(&mut expected);
        normalize(&mut encoded);
        assert!(
            encoded == expected,
            "{root}:{} {}",
            case["site"],
            difference(&encoded, &expected, "".into()).unwrap()
        );
    }
    #[test]
    fn original_producer_inputs_match_all_352_bound_native_cases() {
        let fixture: Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/simple-original-producer-cases.json"
        ))
        .unwrap();
        let mut counts = [0; 3];
        let mut failures = Vec::new();
        for case in fixture["cases"].as_array().unwrap() {
            let index = match case["kind"].as_str().unwrap() {
                "encode_checkpoint" => 0,
                "encode_ddl" => 1,
                "append_row" => 2,
                _ => unreachable!(),
            };
            counts[index] += 1;
            if let Err(panic) =
                std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| check_case(case)))
            {
                let message = panic
                    .downcast_ref::<String>()
                    .map(String::as_str)
                    .or_else(|| panic.downcast_ref::<&str>().copied())
                    .unwrap_or("non-string panic");
                failures.push(format!("{}:{} {message}", case["root"], case["sequence"]));
            }
        }
        assert_eq!(counts, [6, 246, 100]);
        assert!(
            failures.is_empty(),
            "{} original producer cases failed: {}",
            failures.len(),
            failures
                .iter()
                .take(12)
                .cloned()
                .collect::<Vec<_>>()
                .join("; ")
        );
    }

    #[derive(Debug)]
    struct InjectedCodecFailure(std::sync::Arc<()>);
    impl std::fmt::Display for InjectedCodecFailure {
        fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            formatter.write_str("injected codec failure")
        }
    }
    impl std::error::Error for InjectedCodecFailure {}
    fn same_failure(error: anyhow::Error, marker: &std::sync::Arc<()>) {
        assert!(std::sync::Arc::ptr_eq(
            &error.downcast_ref::<InjectedCodecFailure>().unwrap().0,
            marker
        ));
    }
    #[test]
    fn original_marshaller_failure_preserves_error_identity_and_pending_input() {
        let config = Config::default();
        assert!(config.validate().is_ok());
        let marker = std::sync::Arc::new(());
        let calls = std::cell::Cell::new(0);
        let fail = |_: &simple::Envelope, _: &Config| -> Result<Vec<u8>> {
            calls.set(calls.get() + 1);
            Err(anyhow::Error::new(InjectedCodecFailure(marker.clone())))
        };
        same_failure(
            simple::watermark_with(123, &config, 0, &fail)
                .err()
                .unwrap(),
            &marker,
        );
        assert_eq!(calls.get(), 1);
        same_failure(
            simple::ddl_with(0, "", 0, None, None, &config, usize::MAX, 0, &fail)
                .err()
                .unwrap(),
            &marker,
        );
        assert_eq!(calls.get(), 2);
        // TiCDC's mock accepts an empty pointer-based RowEvent. Rust's row API
        // requires a borrowed table, so use one native input; the mock accepts
        // arbitrary arguments and the original assertion concerns the error.
        let fixture: Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/simple-original-producer-cases.json"
        ))
        .unwrap();
        let case = fixture["cases"]
            .as_array()
            .unwrap()
            .iter()
            .find(|c| c["kind"] == "append_row" && c["native_error"].is_null())
            .unwrap();
        let input = &case["input"];
        let table = table(
            &input["table_info"],
            &case["native_decoded_message"]["schemaVersion"],
            false,
        )
        .unwrap();
        let after = image(&table, &input["after"]);
        let before = image(&table, &input["before"]);
        same_failure(
            simple::row_values_with(
                &table,
                0,
                input["physical_table_id"].as_i64().unwrap(),
                input["commit_ts"].as_u64().unwrap(),
                after.as_deref(),
                before.as_deref(),
                None,
                &config,
                usize::MAX,
                None,
                0,
                &fail,
                &Default::default(),
            )
            .err()
            .unwrap(),
            &marker,
        );
        assert_eq!(calls.get(), 3);
        let mut decoder = Decoder::new(config, 1024).unwrap();
        decoder.add_key_value(b"key", b"value").unwrap();
        // The Rust boundary returns Result rather than unwinding the caller.
        // Its exact injected failure and the original pending bytes survive.
        let error = decoder
            .has_next_with(|bytes, avro| {
                assert_eq!(bytes, b"value");
                assert!(!avro);
                Err(anyhow::Error::new(InjectedCodecFailure(marker.clone())))
            })
            .err()
            .unwrap();
        same_failure(error, &marker);
        assert_eq!(decoder.value.as_deref(), Some(&b"value"[..]));
        assert!(decoder.pending_message().is_none());
    }
}

#[cfg(test)]
mod tests {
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
                "../../../tests/fixtures/simple-original-native.json"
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
                        "version" | "commitTs" | "buildTs" | "schemaVersion" | "tableID" => {
                            json!(0)
                        }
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
                Scalar::Float64(n) => {
                    assert_eq!(n.to_bits(), expected["float_bits"].as_u64().unwrap())
                }
                Scalar::Bytes(bytes) => {
                    let hex = bytes.iter().map(|b| format!("{b:02x}")).collect::<String>();
                    assert_eq!(hex, expected["bytes_hex"].as_str().unwrap());
                }
                Scalar::Decimal(value) => {
                    assert_eq!(value, expected["source_text"].as_str().unwrap())
                }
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
                    serde_json::from_str::<Value>(&crate::json::binary_text(bytes).unwrap())
                        .unwrap(),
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
            "../../../tests/fixtures/simple-original-claim-files.json"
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
                                storage_uri: policy["claim-check-storage-uri"]
                                    .as_str()
                                    .unwrap()
                                    .into(),
                                raw_value: false,
                            }),
                        }),
                        ..Default::default()
                    };
                    assert!(Decoder::new(config, 64 << 20).is_err());
                    continue;
                }
                let claim =
                    if cfg["LargeMessageHandle"]["large-message-handle-option"] == "claim-check" {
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
                    Decoder::with_resources(config, 64 << 20, SharedTables::default(), reader)
                        .unwrap(),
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
            "../../../tests/fixtures/simple-original-snapshot-values.json"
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
                    wire::decompress(compression(cfg), &wire_value.take().unwrap(), 64 << 20)
                        .unwrap();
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
}
