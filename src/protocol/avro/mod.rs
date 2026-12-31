//! TiCDC Avro records and Confluent or AWS Glue Schema Registry envelopes.
pub(crate) mod connect;
mod datum;
pub mod decoder;
mod glue;
mod registry;
mod schema;
mod wire;

use crate::{codec::Table, message::Message, simple::Checksum};
use anyhow::{ensure, Result};
pub use datum::{Codec, Datum};
pub use registry::{Registry, SchemaId};
use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(default, deny_unknown_fields)]
pub struct Config {
    pub registry: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub glue: Option<glue::Config>,
    pub decimal: String,
    pub unsigned: String,
    pub extension: bool,
    pub watermark: bool,
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub include_before_value: bool,
    pub checksum: bool,
    pub keyspace: String,
}
impl Default for Config {
    fn default() -> Self {
        Self {
            registry: String::new(),
            glue: None,
            decimal: "precise".into(),
            unsigned: "long".into(),
            extension: false,
            watermark: false,
            include_before_value: false,
            checksum: false,
            keyspace: "default".into(),
        }
    }
}
impl Config {
    pub fn validate(&self) -> Result<()> {
        if let Some(glue) = &self.glue {
            ensure!(
                self.registry.is_empty(),
                "schema-registry and glue-schema-registry-config cannot be set together"
            );
            glue.validate()?;
        }
        ensure!(
            matches!(self.decimal.as_str(), "precise" | "string"),
            "invalid Avro decimal handling mode"
        );
        ensure!(
            matches!(self.unsigned.as_str(), "long" | "string"),
            "invalid Avro unsigned bigint handling mode"
        );
        if self.registry.is_empty() {
            return Ok(());
        }
        let url = reqwest::Url::parse(&self.registry)?;
        ensure!(
            matches!(url.scheme(), "http" | "https") && url.host_str().is_some(),
            "invalid Avro schema registry URL"
        );
        Ok(())
    }
    pub fn apply_replica(&mut self, replica: &Value) -> Result<()> {
        self.checksum = replica["integrity"]["integrity_check_level"] == "correctness";
        ensure!(
            !self.checksum || (self.extension && self.decimal == "string" && self.unsigned == "string"),
            "Avro row checksums require enable-tidb-extension=true, avro-decimal-handling-mode=string and avro-bigint-unsigned-handling-mode=string"
        );
        self.apply_registry(replica)
    }
    // Debezium Avro shares the registry settings but has its own envelope.
    pub(crate) fn apply_registry(&mut self, replica: &Value) -> Result<()> {
        if self.registry.is_empty() {
            self.registry = replica["sink"]["schema_registry"]
                .as_str()
                .unwrap_or("")
                .into();
        }
        let glue = &replica["sink"]["kafka_config"]["glue_schema_registry_config"];
        if !glue.is_null() {
            self.glue = Some(serde_json::from_value(glue.clone())?);
        }
        ensure!(
            !self.registry.is_empty() || self.glue.is_some(),
            "Avro requires a schema registry"
        );
        self.validate()
    }
    fn controls(&self) -> bool {
        self.extension && self.watermark
    }
}

pub fn unavailable(error: &anyhow::Error) -> bool {
    error.downcast_ref::<registry::Error>().is_some()
}

fn packet(key: Vec<u8>, value: Vec<u8>, tombstone: bool) -> Message {
    Message {
        key,
        value,
        tombstone,
        claim: None,
        ..Default::default()
    }
}
pub fn watermark(ts: u64, cfg: &Config) -> Option<Message> {
    cfg.controls()
        .then(|| marker(2, ts, Vec::new()).with_checkpoint(ts))
}
fn marker(kind: u8, ts: u64, key: Vec<u8>) -> Message {
    let mut value = vec![kind];
    value.extend(ts.to_be_bytes());
    packet(key, value, false)
}
pub fn ddl(
    db: &str,
    table: &str,
    ts: u64,
    kind: u64,
    query: &str,
    cfg: &Config,
) -> Result<Option<Message>> {
    if !cfg.controls() {
        return Ok(None);
    }
    #[derive(Serialize)]
    #[serde(rename_all = "camelCase")]
    struct Ddl<'a> {
        query: &'a str,
        r#type: u64,
        schema: &'a str,
        table: &'a str,
        commit_ts: u64,
    }
    let json = serde_json::to_string(&Ddl {
        query,
        r#type: kind,
        schema: db,
        table,
        commit_ts: ts,
    })?
    .replace('&', "\\u0026")
    .replace('<', "\\u003c")
    .replace('>', "\\u003e")
    .replace('\u{2028}', "\\u2028")
    .replace('\u{2029}', "\\u2029");
    let mut value = vec![1];
    value.extend(json.bytes());
    Ok(Some(packet(vec![], value, false).with_ddl(query, 0, ts)))
}

#[derive(Default)]
pub(crate) struct Plans {
    key: std::sync::OnceLock<schema::Plan>,
    value: std::sync::OnceLock<schema::Plan>,
}

pub struct Encoder {
    cfg: Config,
    registry: Registry,
}
impl Encoder {
    pub async fn open(cfg: Config) -> Result<Self> {
        cfg.validate()?;
        ensure!(
            !cfg.registry.is_empty() || cfg.glue.is_some(),
            "Avro requires a schema registry"
        );
        let registry = Registry::from_config(&cfg).await?;
        Ok(Self { cfg, registry })
    }
    #[allow(clippy::too_many_arguments)]
    #[cfg(test)]
    pub async fn row_values_with_callback(
        &self,
        topic: &str,
        table: &Table,
        ts: u64,
        after: Option<&[Value]>,
        before: Option<&[Value]>,
        checksum: Option<&Checksum>,
        max: usize,
        selector: Option<&crate::filter::ColumnFilter>,
        callback: impl FnOnce() + Send + 'static,
    ) -> Result<Message> {
        Ok(self
            .row_values(topic, table, ts, after, before, checksum, max, selector)
            .await?
            .with_callback(callback))
    }
    #[cfg(test)]
    #[allow(clippy::too_many_arguments)]
    pub async fn row_values(
        &self,
        topic: &str,
        table: &Table,
        ts: u64,
        after: Option<&[Value]>,
        before: Option<&[Value]>,
        checksum: Option<&Checksum>,
        max: usize,
        selector: Option<&crate::filter::ColumnFilter>,
    ) -> Result<Message> {
        self.cached_row_values(
            topic,
            table,
            ts,
            after,
            before,
            checksum,
            max,
            selector,
            &Default::default(),
        )
        .await
    }
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn cached_row_values<T: crate::codec::WireCell>(
        &self,
        topic: &str,
        table: &Table,
        ts: u64,
        after: Option<&[T]>,
        before: Option<&[T]>,
        checksum: Option<&Checksum>,
        max: usize,
        selector: Option<&crate::filter::ColumnFilter>,
        plans: &crate::mq::plans::Plans,
    ) -> Result<Message> {
        let values = after
            .or(before)
            .ok_or_else(|| anyhow::anyhow!("Avro row has no data"))?;
        let key_plan = crate::mq::plans::prepare(&plans.avro.key, || {
            schema::Plan::new(table, &self.cfg, true, selector)
        })?;
        let key = if key_plan.empty() {
            Vec::new()
        } else {
            self.encode(
                topic,
                table.schema_version,
                key_plan,
                Some(values),
                None,
                ts,
                None,
                true,
            )
            .await?
        };
        let packet = if after.is_none() && !self.cfg.include_before_value {
            if self.cfg.controls() {
                marker(3, ts, key)
            } else {
                packet(key, vec![], true)
            }
        } else {
            let plan = crate::mq::plans::prepare(&plans.avro.value, || {
                schema::Plan::new(table, &self.cfg, false, selector)
            })?;
            let value = self
                .encode(
                    topic,
                    table.schema_version,
                    plan,
                    after,
                    before,
                    ts,
                    checksum,
                    false,
                )
                .await?;
            packet(key, value, false)
        };
        let size = packet.key.len() + packet.value.len() + crate::large_message::RECORD_OVERHEAD;
        if size > max {
            return Err(crate::large_message::TooLarge(size, max).into());
        }
        Ok(packet.with_row(crate::message::RowLogInfo::from_values(
            table, 0, ts, after, before,
        )?))
    }
    #[allow(clippy::too_many_arguments)]
    async fn encode<T: crate::codec::WireCell>(
        &self,
        topic: &str,
        version: u64,
        plan: &schema::Plan,
        after: Option<&[T]>,
        before: Option<&[T]>,
        ts: u64,
        checksum: Option<&Checksum>,
        key: bool,
    ) -> Result<Vec<u8>> {
        let subject = format!(
            "{}-{}",
            topic.replace('.', "_"),
            if key { "key" } else { "value" }
        );
        let id = self
            .registry
            .register(&subject, version, &plan.schema)
            .await?;
        plan.encode_into(id.header(), after, before, ts, checksum)
    }
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn decoded_row(
        &self,
        topic: &str,
        table: &Table,
        row: &crate::cdcpb::event::Row,
        images: crate::codec::WireImages<'_, crate::codec::Datum<'_>>,
        max: usize,
        selector: Option<&crate::filter::ColumnFilter>,
        plans: &crate::mq::plans::Plans,
    ) -> Result<Option<Message>> {
        let crate::codec::WireImages { before, after } = images;
        if after.is_none() && before.is_none() {
            return Ok(None);
        }
        let checksum = if self.cfg.checksum {
            crate::simple::row_checksum(table, row)?
        } else {
            None
        };
        Ok(Some(
            self.cached_row_values(
                topic,
                table,
                row.commit_ts,
                after,
                before,
                checksum.as_ref(),
                max,
                selector,
                plans,
            )
            .await?
            .with_start_ts(row.start_ts),
        ))
    }
}

#[cfg(test)]
mod original_registry_tests {
    use super::*;
    use base64::{engine::general_purpose::STANDARD, Engine};
    use serde_json::json;
    use std::{
        collections::HashMap,
        sync::{Arc, Mutex},
    };

    fn fixture() -> Value {
        serde_json::from_str(include_str!(
            "../../../tests/fixtures/avro-original-native.json"
        ))
        .unwrap()
    }
    fn bytes(value: &Value) -> Vec<u8> {
        STANDARD.decode(value.as_str().unwrap()).unwrap()
    }
    fn unhex(text: &str) -> Vec<u8> {
        (0..text.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(&text[i..i + 2], 16).unwrap())
            .collect()
    }
    fn branch(schema: &Value) -> &Value {
        schema
            .as_array()
            .and_then(|v| v.iter().find(|v| *v != "null"))
            .unwrap_or(schema)
    }
    fn compare(actual: &Datum, expected: &Value, schema: &Value) {
        if let Some(fields) = expected["fields"].as_object() {
            if let Datum::Record(values) = actual {
                assert_eq!(values.len(), fields.len());
                for (name, value) in values {
                    let field = schema["fields"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .find(|f| f["name"] == name.as_str())
                        .unwrap();
                    compare(value, &fields[name], &field["type"]);
                }
            } else {
                assert_eq!(fields.len(), 1);
                compare(actual, fields.values().next().unwrap(), branch(schema));
            }
            return;
        }
        let text = expected["text"].as_str().unwrap();
        match actual {
            Datum::Null => assert_eq!(expected["go_type"], "<nil>"),
            Datum::Boolean(value) => assert_eq!(value.to_string(), text),
            Datum::Int(value) => {
                assert_eq!(expected["go_type"], "int32");
                assert_eq!(*value, text.parse::<i32>().unwrap());
            }
            Datum::Long(value) => {
                assert_eq!(expected["go_type"], "int64");
                assert_eq!(*value, text.parse::<i64>().unwrap());
            }
            Datum::Float(value) => {
                assert_eq!(expected["go_type"], "float32");
                assert_eq!(
                    u64::from(value.to_bits()),
                    expected["float_bits"].as_u64().unwrap()
                );
            }
            Datum::Double(value) => {
                assert_eq!(expected["go_type"], "float64");
                assert_eq!(value.to_bits(), expected["float_bits"].as_u64().unwrap());
            }
            Datum::String(value) => {
                assert_eq!(expected["go_type"], "string");
                assert_eq!(
                    value.as_bytes(),
                    unhex(expected["bytes_hex"].as_str().unwrap())
                );
            }
            Datum::Bytes(value) if expected["go_type"] == "*big.Rat" => {
                let scale = branch(schema)["scale"].as_u64().unwrap() as usize;
                let decimal = datum::decimal(value, scale).unwrap();
                let unscaled = decimal.replace('.', "").parse::<i128>().unwrap();
                let (numerator, denominator) = text.split_once('/').unwrap_or((text, "1"));
                assert_eq!(
                    unscaled * denominator.parse::<i128>().unwrap(),
                    numerator.parse::<i128>().unwrap() * 10i128.pow(scale as u32)
                );
            }
            Datum::Bytes(value) => {
                assert_eq!(value, &unhex(expected["bytes_hex"].as_str().unwrap()))
            }
            other => panic!("unexpected original Avro datum: {other:?}"),
        }
    }

    #[test]
    fn original_native_binary_values_preserve_width_bytes_and_decimal_ratio() {
        let f = fixture();
        let mut count = 0;
        for row in f["records"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|r| r["kind"] == "native_from_binary")
        {
            let data = &row["data"];
            let codec = Codec::parse(data["schema"].as_str().unwrap()).unwrap();
            let input = bytes(&data["input"]);
            let (decoded, consumed) = codec.decode(&input).unwrap();
            assert_eq!(&input[consumed..], bytes(&data["remainder"]));
            compare(&decoded, &data["value"], codec.schema());
            count += 1;
        }
        assert_eq!(count, 6);
    }

    #[test]
    fn original_headers_namespace_and_string_null_options() {
        let f = fixture();
        let (mut headers, mut namespaces, mut options, mut envelopes) = (0, 0, 0, 0);
        for row in f["records"].as_array().unwrap() {
            let data = &row["data"];
            match row["kind"].as_str().unwrap() {
                "envelope" => {
                    let header = bytes(&data["header"]);
                    let (id, _) = SchemaId::from_header(&header, header.len() == 18).unwrap();
                    assert_eq!(id.envelope(&bytes(&data["data"])), bytes(&data["result"]));
                    envelopes += 1;
                }
                "message_header" => {
                    let id = if data["id"].is_number() {
                        SchemaId::Confluent(data["id"].as_i64().unwrap() as i32)
                    } else {
                        SchemaId::Glue(uuid::Uuid::parse_str(data["id"].as_str().unwrap()).unwrap())
                    };
                    let actual = id.header();
                    assert_eq!(actual, bytes(&data["header"]));
                    let (parsed, length) =
                        SchemaId::from_header(&actual, matches!(id, SchemaId::Glue(_))).unwrap();
                    assert_eq!(parsed, id);
                    assert_eq!(length, actual.len());
                    headers += 1;
                }
                "namespace" => {
                    assert_eq!(
                        schema::namespace(
                            data["namespace"].as_str().unwrap(),
                            data["schema"].as_str().unwrap()
                        ),
                        data["result"].as_str().unwrap()
                    );
                    namespaces += 1;
                }
                "codec_options" => {
                    let enabled = data["options"]["EnableStringNull"].as_bool().unwrap();
                    let result = Codec::with_string_null(data["schema"].as_str().unwrap(), enabled);
                    assert_eq!(result.is_ok(), data["error"].is_null());
                    options += 1;
                }
                _ => {}
            }
        }
        assert_eq!((headers, namespaces, options, envelopes), (3, 4, 2, 2));
        assert!(SchemaId::from_header(&[0; 4], false).is_err());
        assert!(SchemaId::from_header(&[0; 17], true).is_err());
    }

    #[derive(Default)]
    struct State {
        next: i32,
        schemas: HashMap<String, (String, i32)>,
        calls: Vec<String>,
    }
    pub(super) struct Peer {
        pub(super) url: String,
        state: Arc<Mutex<State>>,
        task: tokio::task::JoinHandle<()>,
    }
    impl Drop for Peer {
        fn drop(&mut self) {
            self.task.abort();
        }
    }
    impl Peer {
        pub(super) fn schemas(&self, cache: &Value) {
            let mut state = self.state.lock().unwrap();
            state.schemas.clear();
            for (subject, entry) in cache.as_object().unwrap() {
                state.schemas.insert(
                    subject.clone(),
                    (
                        entry["codec"]["schema"].as_str().unwrap().into(),
                        entry["schema_id"]["confluent"].as_i64().unwrap() as i32,
                    ),
                );
            }
        }
        pub(super) async fn new() -> Self {
            use axum::{
                extract::{Path, State as AxumState},
                http::StatusCode,
                routing::{get, post},
                Json, Router,
            };
            type Shared = Arc<Mutex<State>>;
            async fn register(
                Path(subject): Path<String>,
                AxumState(state): AxumState<Shared>,
                Json(body): Json<Value>,
            ) -> (StatusCode, Json<Value>) {
                let mut state = state.lock().unwrap();
                state.calls.push(format!("POST {subject}"));
                if subject == "server-error" {
                    return (StatusCode::INTERNAL_SERVER_ERROR, Json(Value::Null));
                }
                state.next += 1;
                let definition = body["schema"].as_str().unwrap().to_owned();
                let id = state
                    .schemas
                    .get(&subject)
                    .filter(|(saved, _)| saved == &definition)
                    .map(|(_, id)| *id)
                    .unwrap_or(state.next);
                state.schemas.insert(subject, (definition, id));
                (StatusCode::OK, Json(json!({"id":id})))
            }
            async fn lookup(
                Path(id): Path<i32>,
                AxumState(state): AxumState<Shared>,
            ) -> (StatusCode, Json<Value>) {
                let mut state = state.lock().unwrap();
                state.calls.push(format!("GET {id}"));
                if let Some((_, (schema, _))) =
                    state.schemas.iter().find(|(_, (_, saved))| *saved == id)
                {
                    return (StatusCode::OK, Json(json!({"schema":schema})));
                }
                (StatusCode::NOT_FOUND, Json(Value::Null))
            }
            async fn clear(
                Path(subject): Path<String>,
                AxumState(state): AxumState<Shared>,
            ) -> (StatusCode, Json<Value>) {
                let mut state = state.lock().unwrap();
                state.calls.push(format!("DELETE {subject}"));
                let found = state.schemas.remove(&subject).is_some();
                (
                    if found {
                        StatusCode::OK
                    } else {
                        StatusCode::NOT_FOUND
                    },
                    Json(json!([])),
                )
            }
            async fn failed(AxumState(state): AxumState<Shared>) -> StatusCode {
                state.lock().unwrap().calls.push("POST may-fail".into());
                StatusCode::INTERNAL_SERVER_ERROR
            }
            let state = Arc::new(Mutex::new(State::default()));
            let router = Router::new()
                .route("/", get(|| async { "{}" }))
                .route("/subjects/:subject/versions", post(register))
                .route("/subjects/:subject", axum::routing::delete(clear))
                .route("/schemas/ids/:id", get(lookup))
                .route("/may-fail", post(failed))
                .with_state(state.clone());
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let url = format!("http://{}", listener.local_addr().unwrap());
            let task = tokio::spawn(async move {
                axum::serve(listener, router).await.unwrap();
            });
            Self { url, state, task }
        }
    }

    #[tokio::test]
    async fn original_registry_operations_cache_identity_and_concurrent_versions() {
        let f = fixture();
        let mut checked = 0;
        for root in [
            "TestSchemaRegistry",
            "TestSchemaRegistryIdempotent",
            "TestRegisterReturnsServerError",
        ] {
            let peer = Peer::new().await;
            let registry = Registry::open(&peer.url).await.unwrap();
            for row in f["records"]
                .as_array()
                .unwrap()
                .iter()
                .filter(|r| r["root"] == root)
            {
                let d = &row["data"];
                let subject = d["subject"].as_str().unwrap_or("");
                match row["kind"].as_str().unwrap() {
                    "clear_registry" => {
                        registry.clear(subject).await.unwrap();
                        checked += 1;
                    }
                    "register" => {
                        let result = registry
                            .register_schema(subject, d["schema"].as_str().unwrap())
                            .await;
                        if d["error"].is_null() {
                            assert_eq!(
                                result.unwrap(),
                                SchemaId::Confluent(d["id"]["confluent"].as_i64().unwrap() as i32)
                            );
                        } else {
                            assert!(unavailable(&result.unwrap_err()));
                        }
                        checked += 1;
                    }
                    "lookup" => {
                        let result = registry
                            .lookup(
                                subject,
                                &SchemaId::Confluent(d["id"]["confluent"].as_i64().unwrap() as i32),
                            )
                            .await;
                        if d["error"].is_null() {
                            assert_eq!(
                                result.unwrap().text(),
                                d["codec"]["schema"].as_str().unwrap()
                            );
                        } else {
                            assert!(unavailable(&result.unwrap_err()));
                        }
                        checked += 1;
                    }
                    _ => {}
                }
            }
        }
        assert!(checked > 40);
        let peer = Peer::new().await;
        let registry = Arc::new(Registry::open(&peer.url).await.unwrap());
        let witness = f["records"]
            .as_array()
            .unwrap()
            .iter()
            .find(|r| r["root"] == "TestGetCachedOrRegister" && r["kind"] == "cached_register")
            .unwrap();
        let schema = witness["data"]["generated"][0]["schema"]
            .as_str()
            .unwrap()
            .to_owned();
        let generated = std::cell::Cell::new(0);
        let (first, id) = registry
            .cached_or_register("cdctest", 1, || {
                generated.set(generated.get() + 1);
                Ok(schema.clone())
            })
            .await
            .unwrap();
        let (same, same_id) = registry
            .cached_or_register("cdctest", 1, || panic!("cache hit called generator"))
            .await
            .unwrap();
        assert!(Arc::ptr_eq(&first, &same));
        assert_eq!(id, same_id);
        let (next, _) = registry
            .cached_or_register("cdctest", 2, || {
                generated.set(generated.get() + 1);
                Ok(schema.clone())
            })
            .await
            .unwrap();
        assert!(!Arc::ptr_eq(&first, &next));
        assert_eq!(generated.get(), 2);
        let mut tasks = Vec::new();
        for version in 0..20 {
            let registry = registry.clone();
            let schema = schema.clone();
            tasks.push(tokio::spawn(async move {
                for _ in 0..100 {
                    let (codec, id) = registry
                        .cached_or_register("cdctest", version, || Ok(schema.clone()))
                        .await
                        .unwrap();
                    assert_eq!(codec.text(), schema);
                    assert!(matches!(id,SchemaId::Confluent(n) if n>0));
                }
            }));
        }
        for task in tasks {
            task.await.unwrap();
        }
        let client = reqwest::Client::new();
        let request = client
            .post(format!("{}/may-fail", peer.url))
            .body("test")
            .build()
            .unwrap();
        assert_eq!(
            registry::http_request(&client, request)
                .await
                .unwrap()
                .status(),
            500
        );
        assert_eq!(
            peer.state
                .lock()
                .unwrap()
                .calls
                .iter()
                .filter(|s| *s == "POST may-fail")
                .count(),
            1
        );
        let unused = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = unused.local_addr().unwrap();
        drop(unused);
        for scheme in ["http", "https"] {
            let error = Registry::open(&format!("{scheme}://{address}"))
                .await
                .err()
                .unwrap();
            assert!(unavailable(&error));
        }
    }

    #[tokio::test]
    async fn original_glue_schemas_use_actual_sdk_and_preserve_definition_text() {
        use aws_config::BehaviorVersion;
        use aws_sdk_glue::config::{Credentials, Region};
        use axum::{
            extract::State as AxumState,
            http::{HeaderMap, StatusCode},
            routing::post,
            Json, Router,
        };
        #[derive(Default)]
        struct GlueState {
            subjects: HashMap<String, (uuid::Uuid, String)>,
            versions: HashMap<uuid::Uuid, String>,
            definitions: Vec<String>,
        }
        type Shared = Arc<Mutex<GlueState>>;
        async fn respond(
            AxumState(state): AxumState<Shared>,
            headers: HeaderMap,
            input: axum::body::Bytes,
        ) -> (StatusCode, Json<Value>) {
            let input: Value = serde_json::from_slice(&input).unwrap();
            assert!(headers["authorization"]
                .to_str()
                .unwrap()
                .contains("Credential=fixture-access/"));
            let operation = headers["x-amz-target"]
                .to_str()
                .unwrap()
                .strip_prefix("AWSGlue.")
                .unwrap();
            let mut state = state.lock().unwrap();
            let body = match operation {
                "GetRegistry" => json!({"RegistryName":"test_registry"}),
                "GetSchemaVersion" => {
                    let definition = if let Some(id) = input["SchemaVersionId"].as_str() {
                        state.versions.get(&uuid::Uuid::parse_str(id).unwrap())
                    } else {
                        state
                            .subjects
                            .get(input["SchemaId"]["SchemaName"].as_str().unwrap())
                            .map(|(_, schema)| schema)
                    };
                    let Some(definition) = definition else {
                        return (
                            StatusCode::BAD_REQUEST,
                            Json(
                                json!({"__type":"EntityNotFoundException","Message":"schema absent"}),
                            ),
                        );
                    };
                    json!({"SchemaDefinition":definition,"DataFormat":"AVRO","Status":"AVAILABLE"})
                }
                "CreateSchema" | "RegisterSchemaVersion" => {
                    let subject = if operation == "CreateSchema" {
                        input["SchemaName"].as_str().unwrap()
                    } else {
                        input["SchemaId"]["SchemaName"].as_str().unwrap()
                    }
                    .to_owned();
                    let definition = input["SchemaDefinition"].as_str().unwrap().to_owned();
                    state.definitions.push(definition.clone());
                    let id = state
                        .subjects
                        .get(&subject)
                        .filter(|(_, saved)| saved == &definition)
                        .map(|(id, _)| *id)
                        .unwrap_or_else(|| uuid::Uuid::from_u128(state.versions.len() as u128 + 1));
                    state.subjects.insert(subject, (id, definition.clone()));
                    state.versions.insert(id, definition);
                    json!({"SchemaVersionId":id.to_string()})
                }
                other => panic!("unexpected Glue SDK operation {other}"),
            };
            (StatusCode::OK, Json(body))
        }
        let f = fixture();
        let mut operations = 0;
        for root in f["roots"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|r| r.as_str().unwrap().starts_with("TestGlueSchemaManager_"))
        {
            let state = Arc::new(Mutex::new(GlueState::default()));
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let endpoint = format!("http://{}", listener.local_addr().unwrap());
            let router = Router::new()
                .route("/", post(respond))
                .with_state(state.clone());
            let task = tokio::spawn(async move {
                axum::serve(listener, router).await.unwrap();
            });
            let sdk = aws_sdk_glue::Client::from_conf(
                aws_sdk_glue::config::Builder::new()
                    .behavior_version(BehaviorVersion::latest())
                    .region(Region::new("us-west-1"))
                    .credentials_provider(Credentials::new(
                        "fixture-access",
                        "fixture-secret",
                        None,
                        None,
                        "fixture",
                    ))
                    .endpoint_url(endpoint)
                    .retry_config(aws_sdk_glue::config::retry::RetryConfig::disabled())
                    .build(),
            );
            let registry = Registry::Glue(
                super::glue::Registry::with_client("test_registry".into(), sdk)
                    .await
                    .unwrap(),
            );
            let mut ids = HashMap::<String, SchemaId>::new();
            let mut codecs = HashMap::<String, Arc<Codec>>::new();
            for row in f["records"]
                .as_array()
                .unwrap()
                .iter()
                .filter(|r| &r["root"] == root)
            {
                let d = &row["data"];
                let subject = d["subject"].as_str().unwrap_or("");
                match row["kind"].as_str().unwrap() {
                    "register" => {
                        let definition = d["schema"].as_str().unwrap();
                        let id = registry.register_schema(subject, definition).await.unwrap();
                        if let Some(previous) =
                            ids.insert(d["id"]["glue"].as_str().unwrap().into(), id.clone())
                        {
                            assert_eq!(previous, id);
                        }
                        assert_eq!(
                            state.lock().unwrap().definitions.last().unwrap(),
                            definition
                        );
                        operations += 1;
                    }
                    "lookup" => {
                        let id = &ids[d["id"]["glue"].as_str().unwrap()];
                        let codec = registry.lookup(subject, id).await.unwrap();
                        assert_eq!(codec.text(), d["codec"]["schema"].as_str().unwrap());
                        operations += 1;
                    }
                    "cached_register" => {
                        let generated = &d["generated"];
                        let calls = std::cell::Cell::new(0usize);
                        let (codec, id) = registry
                            .cached_or_register(subject, d["version"].as_u64().unwrap(), || {
                                calls.set(calls.get() + 1);
                                Ok(generated[0]["schema"].as_str().unwrap().into())
                            })
                            .await
                            .unwrap();
                        assert_eq!(calls.get(), generated.as_array().unwrap().len());
                        assert_eq!(codec.text(), d["codec"]["schema"].as_str().unwrap());
                        if let Some(prior) = codecs.insert(
                            d["codec"]["identity"].as_str().unwrap().into(),
                            codec.clone(),
                        ) {
                            assert!(Arc::ptr_eq(&prior, &codec));
                        }
                        assert!(matches!(id,SchemaId::Glue(id) if !id.is_nil()));
                        operations += 1;
                    }
                    "registry_type" => {
                        assert_eq!(registry.registry_type(), d["result"].as_str().unwrap());
                        operations += 1;
                    }
                    _ => {}
                }
            }
            assert_eq!(
                ids.values()
                    .map(SchemaId::header)
                    .collect::<crate::compat::collections::BTreeSet<_>>()
                    .len(),
                ids.len()
            );
            task.abort();
        }
        assert_eq!(operations, 9);
    }

    fn source_table(input: &Value, cache: &Value) -> crate::codec::Table {
        let original = &input["table_info"];
        let mut native = original["table_info"].clone();
        let version = cache.as_object().unwrap().values().next().unwrap()["version"].clone();
        native["update_timestamp"] = version;
        crate::codec::Table::from_value_mode(
            &native,
            original["schema"].as_str().unwrap(),
            original["table"].as_str().unwrap(),
            true,
        )
        .unwrap()
    }
    fn source_image(table: &crate::codec::Table, row: &Value) -> Option<Vec<Value>> {
        if row.is_null() {
            return None;
        }
        let mut key = table.prefix.clone();
        key.extend(((row["handle"].as_i64().unwrap() as u64) ^ (1u64 << 63)).to_be_bytes());
        Some(table.wire_values(&key, &bytes(&row["row_v2"])).unwrap())
    }

    #[tokio::test]
    async fn original_row_callbacks_are_retained_and_acknowledged_once() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        let f = fixture();
        let root = "TestArvoAppendDMLEventWithCallback";
        let config = f["records"]
            .as_array()
            .unwrap()
            .iter()
            .find(|r| r["root"] == root && r["kind"] == "new_encoder")
            .unwrap()["data"]["config"]
            .clone();
        let cases = f["records"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|r| r["root"] == root && r["kind"] == "append_row")
            .collect::<Vec<_>>();
        let expected = f["records"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|r| {
                r["root"] == root && r["kind"] == "assertion" && r["data"]["helper"] == "Equal"
            })
            .map(|r| r["data"]["arguments"][0]["value"].as_u64().unwrap() as usize)
            .collect::<Vec<_>>();
        assert_eq!(cases.len(), 5);
        assert_eq!(expected, vec![0, 1, 3, 6, 10]);
        let observed = Arc::new(AtomicUsize::new(0));
        for (ordinal, row) in cases.into_iter().enumerate() {
            let data = &row["data"];
            let input = &data["input"];
            let peer = Peer::new().await;
            let encoder = Encoder::open(Config {
                registry: peer.url.clone(),
                extension: config["EnableTiDBExtension"] == true,
                decimal: config["AvroDecimalHandlingMode"].as_str().unwrap().into(),
                unsigned: config["AvroBigintUnsignedHandlingMode"]
                    .as_str()
                    .unwrap()
                    .into(),
                ..Default::default()
            })
            .await
            .unwrap();
            let table = source_table(input, &data["schema_cache"]);
            let after = source_image(&table, &input["after"]);
            let before = source_image(&table, &input["before"]);
            let count = observed.clone();
            let message = encoder
                .row_values_with_callback(
                    data["topic"].as_str().unwrap(),
                    &table,
                    input["commit_ts"].as_u64().unwrap(),
                    after.as_deref(),
                    before.as_deref(),
                    None,
                    usize::MAX,
                    None,
                    move || {
                        count.fetch_add(ordinal, Ordering::SeqCst);
                    },
                )
                .await
                .unwrap();
            assert_eq!(message.rows_count, 1);
            assert!(message.callback.is_some());
            assert_eq!(
                observed.load(Ordering::SeqCst),
                if ordinal == 0 {
                    0
                } else {
                    expected[ordinal - 1]
                }
            );
            message.acknowledge();
            message.acknowledge();
            assert_eq!(observed.load(Ordering::SeqCst), expected[ordinal]);
        }
    }

    fn native_config(raw: &Value) -> Config {
        Config {
            extension: raw["EnableTiDBExtension"] == true,
            watermark: raw["AvroEnableWatermark"] == true,
            checksum: raw["EnableRowChecksum"] == true,
            decimal: raw["AvroDecimalHandlingMode"].as_str().unwrap().into(),
            unsigned: raw["AvroBigintUnsignedHandlingMode"]
                .as_str()
                .unwrap()
                .into(),
            ..Default::default()
        }
    }
    fn compare_registered_packet(peer: &Peer, cache: &Value, actual: &[u8], expected: &Value) {
        if expected.is_null() {
            assert!(actual.is_empty());
            return;
        }
        let expected = bytes(expected);
        if expected.first() != Some(&0) {
            assert_eq!(actual, expected);
            return;
        }
        assert_eq!(actual[0], 0);
        let reference_id = i32::from_be_bytes(expected[1..5].try_into().unwrap());
        let actual_id = i32::from_be_bytes(actual[1..5].try_into().unwrap());
        let expected_schema = cache
            .as_object()
            .unwrap()
            .values()
            .find(|entry| entry["schema_id"]["confluent"].as_i64() == Some(i64::from(reference_id)))
            .unwrap()["codec"]["schema"]
            .as_str()
            .unwrap();
        let state = peer.state.lock().unwrap();
        let actual_schema = &state
            .schemas
            .values()
            .find(|(_, id)| *id == actual_id)
            .unwrap()
            .0;
        assert_eq!(
            serde_json::from_str::<Value>(actual_schema).unwrap(),
            serde_json::from_str::<Value>(expected_schema).unwrap()
        );
        assert_eq!(&actual[5..], &expected[5..]);
    }
    async fn row_packet(
        root: &str,
        data: &Value,
        config: &Value,
    ) -> (crate::message::Message, Peer) {
        let peer = Peer::new().await;
        let mut config = native_config(config);
        config.registry = peer.url.clone();
        let encoder = Encoder::open(config).await.unwrap();
        let input = &data["input"];
        let cache = data.get("schema_cache").unwrap_or(&data["cache"]);
        let mut table = source_table(input, cache);
        if root == "TestEncodeRoutedDMLEventUsesTargetNames" {
            // Exact CloneWithRouting arguments in the pinned common helper.
            table
                .set_target(crate::table_route::Name::new("target_db", "target_table"))
                .unwrap();
        }
        let after = source_image(&table, &input["after"]);
        let before = source_image(&table, &input["before"]);
        let checksum = if input["checksum"].is_null() {
            None
        } else {
            Some(Checksum {
                version: input["checksum"]["Version"].as_u64().unwrap() as u8,
                corrupted: input["checksum"]["Corrupted"] == true,
                current: input["checksum"]["Current"].as_u64().unwrap() as u32,
                previous: input["checksum"]["Previous"].as_u64().unwrap() as u32,
            })
        };
        let packet = encoder
            .row_values(
                data["topic"].as_str().unwrap(),
                &table,
                input["commit_ts"].as_u64().unwrap(),
                after.as_deref(),
                before.as_deref(),
                checksum.as_ref(),
                usize::MAX,
                None,
            )
            .await
            .unwrap();
        (packet, peer)
    }

    #[tokio::test]
    async fn original_producer_inputs_match_registered_schemas_and_exact_payloads() {
        use crate::compat::collections::BTreeMap;
        let f = fixture();
        let mut configs = BTreeMap::<(String, String), Value>::new();
        let controls = f["records"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|r| r["kind"] == "new_decoder")
            .map(|r| {
                (
                    r["root"].as_str().unwrap().to_owned(),
                    r["data"]["config"].clone(),
                )
            })
            .collect::<BTreeMap<_, _>>();
        let mut pending = BTreeMap::<(String, String), Vec<(&Value, Value)>>::new();
        let mut counts = [0usize; 4];
        for record in f["records"].as_array().unwrap() {
            let root = record["root"].as_str().unwrap();
            let data = &record["data"];
            let encoder = data["encoder"].as_str().unwrap_or_default();
            let key = (root.to_owned(), encoder.to_owned());
            match record["kind"].as_str().unwrap() {
                "new_encoder" => {
                    configs.insert(
                        (root.into(), data["identity"].as_str().unwrap().into()),
                        data["config"].clone(),
                    );
                }
                "append_row" => {
                    pending
                        .entry(key.clone())
                        .or_default()
                        .push((data, configs[&key].clone()));
                }
                "build" => {
                    let inputs = pending.remove(&key).unwrap_or_default();
                    let messages = data["messages"].as_array().unwrap();
                    assert_eq!(inputs.len(), messages.len());
                    for ((input, config), expected) in inputs.into_iter().zip(messages) {
                        let (actual, peer) = row_packet(root, input, &config).await;
                        compare_registered_packet(
                            &peer,
                            &input["schema_cache"],
                            &actual.key,
                            &expected["key"],
                        );
                        compare_registered_packet(
                            &peer,
                            &input["schema_cache"],
                            &actual.value,
                            &expected["value"],
                        );
                        assert_eq!(actual.rows_count, expected["rows_count"].as_i64().unwrap());
                        counts[0] += 1;
                    }
                }
                "encode_key" | "encode_value" => {
                    let (actual, peer) = row_packet(root, data, &data["config"]).await;
                    let packet = if record["kind"] == "encode_key" {
                        &actual.key
                    } else {
                        &actual.value
                    };
                    compare_registered_packet(&peer, &data["cache"], packet, &data["result"]);
                    counts[1] += 1;
                }
                "encode_ddl" => {
                    let raw = configs.get(&key).or_else(|| controls.get(root)).unwrap();
                    let config = native_config(raw);
                    let event = &data["input"];
                    let (database, table) = if root == "TestEncodeRoutedDDLEventUsesTargetNames" {
                        ("target_db", "target_table")
                    } else {
                        (
                            event["schema"].as_str().unwrap(),
                            event["table"].as_str().unwrap(),
                        )
                    };
                    let actual = ddl(
                        database,
                        table,
                        event["commit_ts"].as_u64().unwrap(),
                        event["action"].as_u64().unwrap(),
                        event["query"].as_str().unwrap(),
                        &config,
                    )
                    .unwrap()
                    .unwrap();
                    assert_eq!(actual.value, bytes(&data["message"]["value"]));
                    counts[2] += 1;
                }
                "encode_checkpoint" => {
                    let raw = configs.get(&key).or_else(|| controls.get(root)).unwrap();
                    let actual =
                        watermark(data["ts"].as_u64().unwrap(), &native_config(raw)).unwrap();
                    assert_eq!(actual.value, bytes(&data["message"]["value"]));
                    counts[3] += 1;
                }
                _ => {}
            }
        }
        assert!(pending.is_empty());
        assert_eq!(counts, [12, 3, 2, 1]);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use base64::{engine::general_purpose::STANDARD, Engine};
    use serde_json::json;
    use std::sync::{Arc, Mutex};

    #[tokio::test]
    async fn shared_topic_distinguishes_tables_with_the_same_schema_version() {
        use crate::mq::routing_tests::{fixture, values, TS};

        let peer = original_registry_tests::Peer::new().await;
        let encoder = Encoder::open(Config {
            registry: peer.url.clone(),
            ..Default::default()
        })
        .await
        .unwrap();
        let mut info = fixture()["table_info"].take();
        info["update_timestamp"] = Value::Null;
        let first = Table::from_value(&info, "db", "items").unwrap();
        info["id"] = json!(43);
        info["cols"].as_array_mut().unwrap().pop();
        let second = Table::from_value(&info, "db", "orders").unwrap();
        let row = values("INSERT").0.unwrap();
        let encode = |table, values| {
            encoder.row_values("shared", table, TS, Some(values), None, None, 4096, None)
        };
        let a = encode(&first, &row).await.unwrap();
        let b = encode(&second, &row[..2]).await.unwrap();
        let (id, offset) = SchemaId::from_header(&b.value, false).unwrap();
        assert_ne!(SchemaId::from_header(&a.value, false).unwrap().0, id);
        assert_ne!(
            SchemaId::from_header(&a.key, false).unwrap().0,
            SchemaId::from_header(&b.key, false).unwrap().0
        );
        let reader = Registry::open(&peer.url).await.unwrap();
        let codec = reader.lookup("shared-value", &id).await.unwrap();
        assert_eq!(codec.schema()["name"], "orders");
        let (_, consumed) = codec.decode(&b.value[offset..]).unwrap();
        assert_eq!(consumed, b.value.len() - offset);
    }

    #[tokio::test]
    async fn before_images_round_trip_routed_inserts_updates_and_deletes() {
        use crate::mq::routing_tests::{fixture, table, values, TS};
        use decoder::{RowKind, Scalar};

        let table = table(&fixture());
        for extension in [false, true] {
            let peer = original_registry_tests::Peer::new().await;
            let cfg = Config {
                registry: peer.url.clone(),
                include_before_value: true,
                extension,
                watermark: true,
                ..Default::default()
            };
            let plan = schema::Plan::new(&table, &cfg, false, None).unwrap();
            let fields = &plan.schema["fields"];
            let nested = &fields[3]["type"][1];
            assert_eq!(fields[3]["name"], "_ticdc_before");
            assert_eq!(fields[3]["type"][0], "null");
            assert_eq!(nested["name"], "items_mirror_before");
            assert_eq!(nested["namespace"], "default.SourceDB_dst");
            assert_eq!(nested["fields"], json!(&fields.as_array().unwrap()[..3]));
            assert_eq!(fields[4]["name"], "_tidb_op");
            let encoder = Encoder::open(cfg.clone()).await.unwrap();
            let registry = Arc::new(Registry::open(&cfg.registry).await.unwrap());
            let mut decoder =
                decoder::Decoder::new(cfg, 0, Some(registry), "rows".into(), 1 << 20).unwrap();
            for (op, kind) in [
                ("INSERT", RowKind::Insert),
                ("UPDATE", RowKind::Update),
                ("DELETE", RowKind::Delete),
            ] {
                let (after, before) = values(op);
                let msg = encoder
                    .row_values(
                        "rows",
                        &table,
                        TS,
                        after.as_deref(),
                        before.as_deref(),
                        None,
                        1 << 20,
                        None,
                    )
                    .await
                    .unwrap();
                assert_eq!(msg.value[0], 0);
                decoder
                    .add_key_value(Some(&msg.key), Some(&msg.value))
                    .unwrap();
                let event = decoder
                    .next_dml()
                    .await
                    .unwrap()
                    .materialize()
                    .unwrap()
                    .unwrap();
                assert_eq!(event.kind, kind);
                assert_eq!(event.commit_ts, if extension { TS } else { 0 });
                for (image, expected) in [(event.columns, after), (event.before, before)] {
                    assert_eq!(image.is_some(), expected.is_some());
                    if let (Some(columns), Some(values)) = (image, expected) {
                        assert_eq!(columns.len(), 3);
                        for (column, value) in columns.iter().zip(values) {
                            assert_eq!(column.value, Scalar::Signed(value.as_i64().unwrap()));
                        }
                    }
                }
            }
        }
    }

    #[tokio::test]
    async fn before_value_toml_reaches_the_native_codec_and_uri_overrides_it() {
        let replica = crate::native_toml::replica(
            r#"
            [integrity]
            integrity-check-level = "correctness"
            [sink]
            protocol = "avro"
            schema-registry = "http://127.0.0.1:8088"
            [sink.kafka-config.codec-config]
            enable-tidb-extension = true
            avro-enable-watermark = true
            avro-include-before-value = true
            avro-bigint-unsigned-handling-mode = "string"
            avro-decimal-handling-mode = "string"
        "#,
        )
        .unwrap();
        for (query, before) in [("", true), ("&avro-include-before-value=false", false)] {
            let uri = format!("kafka://broker/topic?protocol=avro{query}");
            let request = json!({"sink_uri":uri,"replica_config":replica});
            let bound =
                crate::config_binding::bind(&serde_json::to_vec(&request).unwrap()).unwrap();
            let prepared = crate::replica_validation::prepare(&bound, |_| async { Ok(()) })
                .await
                .unwrap();
            crate::native_create::runtime_guard(&prepared.replica, &uri)
                .await
                .unwrap();
            let crate::mq::Spec::Kafka(spec) =
                crate::mq::Spec::native(&uri, &prepared.replica).unwrap()
            else {
                panic!()
            };
            let cfg = spec.avro.unwrap();
            assert!(cfg.extension && cfg.watermark && cfg.checksum);
            assert_eq!(cfg.include_before_value, before);
        }
        assert!(crate::mq::Spec::native(
            "kafka://broker/topic?protocol=avro&avro-include-before-value=bad",
            &replica
        )
        .is_err());
        assert!(crate::kafka::Spec::parse(
            "kafka://broker/topic?protocol=debezium-avro&avro-include-before-value=true",
            vec![]
        )
        .is_err());
    }

    #[test]
    fn native_target_route_avro_preserves_source_subject_and_encodes_target_schema() {
        use crate::mq::routing_tests::{fixture, table, values, TS};
        let fixture = fixture();
        let table = table(&fixture);
        let cfg = Config {
            extension: true,
            watermark: true,
            decimal: "string".into(),
            unsigned: "string".into(),
            ..Default::default()
        };
        let key = schema::Plan::new(&table, &cfg, true, None).unwrap();
        let value = schema::Plan::new(&table, &cfg, false, None).unwrap();
        assert_eq!(key.schema, fixture["schemas"][0]["schema"]);
        assert_eq!(value.schema, fixture["schemas"][1]["schema"]);
        assert_eq!(
            fixture["schemas"][0]["path"],
            "/subjects/route_SourceDB_items-key/versions"
        );
        assert_eq!(
            fixture["schemas"][1]["path"],
            "/subjects/route_SourceDB_items-value/versions"
        );
        let framed = |plan: &schema::Plan, id: i32, values: &[Value], update: bool| {
            let mut bytes = vec![0];
            bytes.extend(id.to_be_bytes());
            bytes.extend(
                plan.encode(Some(values), update.then_some(values), TS, None)
                    .unwrap(),
            );
            bytes
        };
        let mut checked = 0;
        for case in fixture["cases"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|c| c["protocol"] == "avro")
        {
            let kind = case["kind"].as_str().unwrap();
            let (after, before) = values(kind);
            let current = after.as_deref().or(before.as_deref()).unwrap();
            let actual = if kind == "DELETE" {
                marker(3, TS, framed(&key, 1, current, false))
            } else {
                packet(
                    framed(&key, 1, current, false),
                    framed(&value, 2, current, kind == "UPDATE"),
                    false,
                )
            };
            assert_eq!(
                actual.key,
                STANDARD.decode(case["key"].as_str().unwrap()).unwrap()
            );
            assert_eq!(
                actual.value,
                STANDARD.decode(case["value"].as_str().unwrap()).unwrap(),
                "{kind}"
            );
            checked += 1;
        }
        assert_eq!(checked, 3);
    }

    #[test]
    fn schemas_and_exact_binary_records() {
        check_native_fixture(
            include_str!("../../../tests/fixtures/avro-registry-native.json"),
            672,
        );
    }
    #[test]
    fn defaults_and_nullable_union_order() {
        check_native_fixture(
            include_str!("../../../tests/fixtures/avro-registry-defaults-native.json"),
            208,
        );
    }
    fn check_native_fixture(text: &str, count: usize) {
        let fixture: Value = serde_json::from_str(text).unwrap();
        let cases = fixture["cases"].as_array().unwrap();
        assert_eq!(cases.len(), count);
        let ts = 470232271403876354;
        let checksum = Checksum {
            version: 1,
            corrupted: false,
            current: 123,
            previous: 456,
        };
        let mut checked = 0;
        for case in cases {
            let cfg = Config {
                decimal: case["decimal"].as_str().unwrap().into(),
                unsigned: case["unsigned"].as_str().unwrap().into(),
                extension: case["extension"].as_bool().unwrap(),
                checksum: case["checksum"].as_bool().unwrap(),
                watermark: true,
                ..Default::default()
            };
            let table = Table::from_value(&case["table_info"], "avro.db", "items").unwrap();
            let text = case["raw"].as_str().unwrap();
            let raw = (0..text.len())
                .step_by(2)
                .map(|i| u8::from_str_radix(&text[i..i + 2], 16).unwrap())
                .collect::<Vec<_>>();
            let mut key = table.prefix.clone();
            key.extend((1u64 ^ (1 << 63)).to_be_bytes());
            let values = table.wire_values(&key, &raw).unwrap();
            let key_plan = schema::Plan::new(&table, &cfg, true, None).unwrap();
            let value_plan = schema::Plan::new(&table, &cfg, false, None).unwrap();
            assert_eq!(
                key_plan.schema, case["schemas"][0]["schema"],
                "key schema {}",
                case["name"]
            );
            assert_eq!(
                value_plan.schema, case["schemas"][1]["schema"],
                "value schema {}",
                case["name"]
            );
            let framed = |plan: &schema::Plan, id: i32, update: bool| {
                let mut bytes = vec![0];
                bytes.extend(id.to_be_bytes());
                bytes.extend(
                    plan.encode(
                        Some(&values),
                        update.then_some(&values),
                        ts,
                        Some(&checksum),
                    )
                    .unwrap(),
                );
                bytes
            };
            for expected in case["messages"].as_array().unwrap() {
                let kind = expected["kind"].as_str().unwrap();
                let actual = match kind {
                    "watermark" => watermark(ts, &cfg),
                    "ddl" => ddl(
                        "avro.db",
                        "items",
                        ts,
                        5,
                        "ALTER TABLE `avro.db`.`items` ADD x INT",
                        &cfg,
                    )
                    .unwrap(),
                    "DELETE" => Some(if cfg.controls() {
                        marker(3, ts, framed(&key_plan, 1, false))
                    } else {
                        packet(framed(&key_plan, 1, false), vec![], true)
                    }),
                    "INSERT" | "UPDATE" => Some(packet(
                        framed(&key_plan, 1, false),
                        framed(&value_plan, 2, kind == "UPDATE"),
                        false,
                    )),
                    _ => panic!("unknown fixture kind {kind}"),
                };
                if expected["omitted"] == true {
                    assert!(actual.is_none());
                    continue;
                }
                let actual = actual.unwrap();
                let key = if actual.key.is_empty() {
                    Value::Null
                } else {
                    json!(STANDARD.encode(actual.key))
                };
                let value = if actual.tombstone {
                    Value::Null
                } else {
                    json!(STANDARD.encode(actual.value))
                };
                assert_eq!(key, expected["key"], "key {} {kind}", case["name"]);
                assert_eq!(
                    value, expected["value"],
                    "value {} {kind} {} {} checksum={}",
                    case["name"], cfg.decimal, cfg.unsigned, cfg.checksum
                );
                checked += 1;
            }
        }
        assert_eq!(checked, count * 4);
    }

    #[test]
    fn temporal_checksum_roundtrip_preserves_encoder_bytes() {
        let fixture: Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/avro-registry-roundtrip-native.json"
        ))
        .unwrap();
        let cfg = Config {
            decimal: "string".into(),
            extension: true,
            checksum: true,
            ..Default::default()
        };
        let cases = fixture["cases"].as_array().unwrap();
        assert_eq!(cases.len(), 8);
        let mut native_rejected = Vec::new();
        for case in cases {
            let table = Table::from_value(&case["table_info"], "roundtrip", "items").unwrap();
            let text = case["raw"].as_str().unwrap();
            let raw = (0..text.len())
                .step_by(2)
                .map(|i| u8::from_str_radix(&text[i..i + 2], 16).unwrap())
                .collect::<Vec<_>>();
            let mut key = table.prefix.clone();
            key.extend((1u64 ^ (1 << 63)).to_be_bytes());
            let values = table.wire_values(&key, &raw).unwrap();
            let checksum = Checksum {
                version: 2,
                corrupted: false,
                current: case["checksum"].as_u64().unwrap() as u32,
                previous: 0,
            };
            for (key, id, name) in [(true, 1i32, "key"), (false, 2, "value")] {
                let plan = schema::Plan::new(&table, &cfg, key, None).unwrap();
                let schema: Value =
                    serde_json::from_str(case["schemas"][id.to_string()].as_str().unwrap())
                        .unwrap();
                assert_eq!(plan.schema, schema, "schema {} {name}", case["name"]);
                let mut bytes = vec![0];
                bytes.extend(id.to_be_bytes());
                bytes.extend(
                    plan.encode(Some(&values), None, 470232271403876354, Some(&checksum))
                        .unwrap(),
                );
                assert_eq!(
                    STANDARD.encode(bytes),
                    case[name],
                    "native temporal {} {name}",
                    case["name"]
                );
            }
            if case["accepted"] == false {
                native_rejected.push(case["name"].as_str().unwrap());
            }
        }
        // The historical decoder lost the fractional precision of these
        // values. Keep its original wire samples in the round-trip test.
        assert_eq!(
            native_rejected,
            [
                "datetime-fsp0",
                "timestamp-fsp0",
                "duration_23:59:59.999999"
            ]
        );
    }

    #[tokio::test]
    async fn registry_probe_requires_http_ok_and_an_empty_object() {
        use axum::{http::StatusCode, routing::get, Router};

        let app = Router::new()
            .route("/ok", get(|| async { "{}" }))
            .route(
                "/denied",
                get(|| async { (StatusCode::UNAUTHORIZED, "{}") }),
            )
            .route("/created", get(|| async { (StatusCode::CREATED, "{}") }))
            .route("/invalid", get(|| async { "unexpected-registry-reply" }));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        Registry::open(&format!("http://{addr}/ok")).await.unwrap();
        for (path, reason) in [
            ("denied", "HTTP 401"),
            ("created", "HTTP 201"),
            ("invalid", "invalid response"),
        ] {
            let err = Registry::open(&format!("http://{addr}/{path}"))
                .await
                .err()
                .expect("invalid registry probe must fail");
            let message = err.to_string();
            assert!(message.contains(reason), "{message}");
            assert!(!message.contains("unexpected-registry-reply"));
        }
        server.abort();
    }

    #[tokio::test]
    async fn registry_http_headers_cache_versions_failure_and_retry() {
        use axum::{
            extract::{Path, State},
            http::{HeaderMap, StatusCode},
            routing::{get, post},
            Json, Router,
        };
        #[derive(Default)]
        struct Observed {
            requests: Vec<Value>,
            fail: bool,
        }
        async fn register(
            State(observed): State<Arc<Mutex<Observed>>>,
            Path(subject): Path<String>,
            headers: HeaderMap,
            Json(body): Json<Value>,
        ) -> (StatusCode, Json<Value>) {
            let mut observed = observed.lock().unwrap();
            observed.requests.push(json!({"subject":subject,"content_type":headers["content-type"].to_str().unwrap(),"accept":headers["accept"].to_str().unwrap(),"body":body}));
            if observed.fail {
                (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    Json(json!({"error_code":500})),
                )
            } else {
                (StatusCode::OK, Json(json!({"id":observed.requests.len()})))
            }
        }
        let observed = Arc::new(Mutex::new(Observed::default()));
        let app = Router::new()
            .route("/", get(|| async { "{}" }))
            .route("/subjects/:subject/versions", post(register))
            .with_state(observed.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let task = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let registry = Registry::open(&url).await.unwrap();
        let schema = json!({"type":"record","name":"items","fields":[]});
        assert_eq!(
            registry
                .register("avro_events-key", 1, &schema)
                .await
                .unwrap(),
            SchemaId::Confluent(1)
        );
        assert_eq!(
            registry
                .register("avro_events-key", 1, &schema)
                .await
                .unwrap(),
            SchemaId::Confluent(1)
        );
        assert_eq!(observed.lock().unwrap().requests.len(), 1);
        let request = observed.lock().unwrap().requests[0].clone();
        assert_eq!(request["subject"], "avro_events-key");
        assert_eq!(
            request["content_type"],
            "application/vnd.schemaregistry.v1+json"
        );
        assert_eq!(request["accept"],"application/vnd.schemaregistry.v1+json, application/vnd.schemaregistry+json, application/json");
        assert_eq!(request["body"], json!({"schema":schema.to_string()}));
        observed.lock().unwrap().fail = true;
        let error = registry
            .register("avro_events-key", 2, &schema)
            .await
            .unwrap_err();
        assert!(unavailable(&error));
        let (_stop, control) = crate::worker::Control::new(String::new());
        control.publish_checkpoint(42);
        control.stats.retry_warning(&error);
        assert!(control.stats.snapshot()["warning"]["message"]
            .as_str()
            .unwrap()
            .contains("register schema failed with status 500"));
        control.publish_checkpoint(42);
        assert!(!control.stats.snapshot()["warning"].is_null());
        control.publish_checkpoint(43);
        assert!(control.stats.snapshot()["warning"].is_null());
        assert_eq!(
            error.to_string(),
            "[CDC:ErrAvroSchemaAPIError]register schema failed with status 500"
        );
        assert_eq!(
            registry
                .register("avro_events-key", 1, &schema)
                .await
                .unwrap(),
            SchemaId::Confluent(1)
        );
        observed.lock().unwrap().fail = false;
        assert_eq!(
            registry
                .register("avro_events-key", 2, &schema)
                .await
                .unwrap(),
            SchemaId::Confluent(3)
        );
        assert_eq!(
            registry
                .register("avro_events-key", 2, &schema)
                .await
                .unwrap(),
            SchemaId::Confluent(3)
        );
        assert_eq!(
            registry
                .register("avro_events-key", 1, &schema)
                .await
                .unwrap(),
            SchemaId::Confluent(4)
        );
        task.abort();
    }

    #[tokio::test]
    async fn native_cli_registry_flag_overrides_toml_and_preserves_update_config() {
        use axum::{
            extract::State,
            routing::{get, post},
            Json, Router,
        };
        let requests = Arc::new(Mutex::new(Vec::<Value>::new()));
        let current = json!({"sink":{"schema_registry":"http://previous:8081","column_selectors":[{"matcher":["test.*"],"columns":["*","!hidden"]}]},"filter":{"rules":["test.*"]},"memory_quota":8388608});
        async fn save(
            State(requests): State<Arc<Mutex<Vec<Value>>>>,
            Json(body): Json<Value>,
        ) -> Json<Value> {
            requests.lock().unwrap().push(body);
            Json(json!({"id":"avro-cli"}))
        }
        let query = current.clone();
        let app = Router::new()
            .route(
                "/api/v2/tso",
                post(|| async { Json(json!({"timestamp":1710000000000i64,"logic_time":0})) }),
            )
            .route(
                "/api/v2/verify_table",
                post(|| async {
                    Json(json!({"ineligible_tables":[],"eligible_tables":[],"all_tables":[]}))
                }),
            )
            .route(
                "/api/v2/get_all_tables",
                post(|| async {
                    Json(json!({"ineligible_tables":[],"eligible_tables":[],"all_tables":[]}))
                }),
            )
            .route("/api/v2/changefeeds", post(save))
            .route(
                "/api/v2/changefeeds/avro-cli",
                get(move || {
                    let config = query.clone();
                    async move { Json(json!({"config":config})) }
                })
                .put(save),
            )
            .with_state(requests.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let task = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let config = std::env::temp_dir().join(format!("avro-cli-{}.toml", uuid::Uuid::new_v4()));
        std::fs::write(&config, "[sink]\nschema-registry = 'http://toml:8081'\n").unwrap();
        let args = vec![
            "cli".into(),
            "changefeed".into(),
            "create".into(),
            "--server".into(),
            url.clone(),
            "--changefeed-id".into(),
            "avro-cli".into(),
            "--sink-uri".into(),
            "kafka://broker:9092/events?protocol=avro".into(),
            "--config".into(),
            config.to_string_lossy().into_owned(),
            "--schema-registry=http://registry:8081".into(),
        ];
        crate::server::command(&args).await.unwrap();
        let created = requests.lock().unwrap()[0].clone();
        assert_eq!(
            created["replica_config"]["sink"]["schema_registry"],
            "http://registry:8081"
        );
        assert!(created["table"].is_null());
        let args = vec![
            "cli".into(),
            "changefeed".into(),
            "update".into(),
            "--server".into(),
            url,
            "-c".into(),
            "avro-cli".into(),
            "--schema-registry".into(),
            "http://replacement:8081".into(),
            "--no-confirm".into(),
        ];
        crate::server::command(&args).await.unwrap();
        let mut updated = requests.lock().unwrap()[1]["replica_config"].clone();
        assert_eq!(
            updated["sink"]["schema_registry"],
            "http://replacement:8081"
        );
        updated["sink"]["schema_registry"] = current["sink"]["schema_registry"].clone();
        // The upstream CLI sets this flag after successful table verification and the
        // typed API sink includes these two nullable, non-omitempty fields.
        assert_eq!(updated["ignore_ineligible_table"], true);
        updated
            .as_object_mut()
            .unwrap()
            .remove("ignore_ineligible_table");
        for key in [
            "delete_only_output_handle_key_columns",
            "content_compatible",
        ] {
            assert_eq!(updated["sink"][key], Value::Null);
            updated["sink"].as_object_mut().unwrap().remove(key);
        }
        assert_eq!(updated, current);
        std::fs::remove_file(config).unwrap();
        task.abort();
    }

    #[tokio::test]
    async fn registry_subjects_match_native_encoder_topics_and_cached_rows() {
        use axum::{
            extract::State,
            http::Uri,
            routing::{get, post},
            Json, Router,
        };
        async fn register(
            State(observed): State<Arc<Mutex<Vec<String>>>>,
            uri: Uri,
            Json(_): Json<Value>,
        ) -> Json<Value> {
            let mut observed = observed.lock().unwrap();
            observed.push(uri.path().to_owned());
            Json(json!({"id": observed.len()}))
        }
        let observed = Arc::new(Mutex::new(Vec::<String>::new()));
        let app = Router::new()
            .route("/", get(|| async { "{}" }))
            .route("/subjects/:subject/versions", post(register))
            .with_state(observed.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let task = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let native: Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/avro-subject-native.json"
        ))
        .unwrap();
        assert_eq!(native["cases"].as_array().unwrap().len(), 6);
        let baseline: Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/avro-registry-native.json"
        ))
        .unwrap();
        let sample = &baseline["cases"][0];
        let table = Table::from_value(&sample["table_info"], "avro.db", "items").unwrap();
        let text = sample["raw"].as_str().unwrap();
        let raw = (0..text.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(&text[i..i + 2], 16).unwrap())
            .collect::<Vec<_>>();
        let mut key = table.prefix.clone();
        key.extend((1u64 ^ (1 << 63)).to_be_bytes());
        let values = table.wire_values(&key, &raw).unwrap();
        for case in native["cases"].as_array().unwrap() {
            let topic = case["topic"].as_str().unwrap();
            let encoder = Encoder::open(Config {
                registry: url.clone(),
                ..Default::default()
            })
            .await
            .unwrap();
            let start = observed.lock().unwrap().len();
            for _ in 0..2 {
                encoder
                    .row_values(
                        topic,
                        &table,
                        470232271403876354,
                        Some(&values),
                        None,
                        None,
                        1024 * 1024,
                        None,
                    )
                    .await
                    .unwrap();
            }
            let requests = observed.lock().unwrap()[start..].to_vec();
            let expected = case["paths"]
                .as_array()
                .unwrap()
                .iter()
                .map(|path| path.as_str().unwrap().to_owned())
                .collect::<Vec<_>>();
            assert_eq!(requests, expected, "native registry paths for {topic}");
        }
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
    }

    #[tokio::test]
    async fn native_api_codec_integrity_projection_matches_complete_chain() {
        let fixture: Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/native-codec-config.json"
        ))
        .unwrap();
        assert_eq!(fixture["cases"].as_array().unwrap().len(), 14);
        // The fixture predates TiCDC #6343. ToChangefeedConfig now projects
        // the top-level integrity setting into the internal sink config.
        let internal = fixture["direct_internal_sink_cases"].as_array().unwrap();
        assert_eq!(internal.len(), 4);
        for case in fixture["cases"].as_array().unwrap() {
            let request = json!({"sink_uri":case["uri"],"replica_config":case["replica_config"]});
            let bound =
                crate::config_binding::bind(&serde_json::to_vec(&request).unwrap()).unwrap();
            let prepared = crate::replica_validation::prepare(&bound, |_| async { Ok(()) })
                .await
                .unwrap();
            assert_eq!(
                prepared.replica["integrity"]["integrity_check_level"],
                case["legacy_integrity_level"],
                "retained legacy metadata {} {}",
                case["protocol"],
                case["name"]
            );
            crate::native_create::runtime_guard(&prepared.replica, case["uri"].as_str().unwrap())
                .await
                .unwrap();
            let crate::mq::Spec::Kafka(spec) =
                crate::mq::Spec::native(case["uri"].as_str().unwrap(), &prepared.replica).unwrap()
            else {
                panic!("native Kafka config expected")
            };
            let checksum = if case["protocol"] == "avro" {
                spec.avro.as_ref().unwrap().checksum
            } else {
                spec.simple.as_ref().unwrap().checksum
            };
            let projected = internal
                .iter()
                .find(|sink| {
                    sink["protocol"] == case["protocol"]
                        && sink["sink_integrity_level"] == case["legacy_integrity_level"]
                })
                .unwrap();
            assert_eq!(
                checksum,
                projected["enable_row_checksum"].as_bool().unwrap(),
                "native effective codec checksum {} {}",
                case["protocol"],
                case["name"]
            );
            if case["protocol"] == "avro" && checksum {
                for (key, invalid) in [
                    ("enable-tidb-extension=true", "enable-tidb-extension=false"),
                    (
                        "decimal-handling-mode=string",
                        "decimal-handling-mode=precise",
                    ),
                    (
                        "unsigned-handling-mode=string",
                        "unsigned-handling-mode=long",
                    ),
                ] {
                    let uri = case["uri"].as_str().unwrap().replace(key, invalid);
                    let error = crate::mq::Spec::native(&uri, &prepared.replica).unwrap_err();
                    assert!(error.to_string().contains("Avro row checksums"), "{error}");
                }
            }
        }
    }
}

#[cfg(test)]
#[test]
#[ignore = "CPU microbenchmark, use --release --nocapture --test-threads=1"]
fn codec_avro_updates() -> Result<()> {
    use crate::codec::bench::{binary_fixture, fixture, measure};
    for width in [8, 64, 256] {
        for (name, (table, row)) in [
            ("avro_integer", fixture(width, false)?),
            ("avro_binary", binary_fixture(width)?),
        ] {
            let cfg = Config {
                include_before_value: true,
                ..Default::default()
            };
            let plan = schema::Plan::new(&table, &cfg, false, None)?;
            let mut buffers = crate::codec::TypedBuffers::default();
            measure(name, width, 6500 / width, || {
                let images = buffers.decode(&table, std::hint::black_box(&row)).unwrap();
                plan.encode(images.after, images.before, 42, None).unwrap()
            });
        }
    }
    Ok(())
}

#[cfg(test)]
#[test]
fn typed_avro_images_match_snapshot_and_registry_header() -> Result<()> {
    for (table, row) in [
        crate::codec::bench::fixture(8, true)?,
        crate::codec::bench::binary_fixture(8)?,
    ] {
        let cfg = Config {
            include_before_value: true,
            ..Default::default()
        };
        let mut buffers = crate::codec::TypedBuffers::default();
        let images = buffers.decode(&table, &row)?;
        let new = table.wire_values(&row.key, &row.value)?;
        let old = table.wire_values(&row.key, &row.old_value)?;
        for key in [false, true] {
            let plan = schema::Plan::new(&table, &cfg, key, None)?;
            let expected = plan.encode(Some(&new), Some(&old), 42, None)?;
            for id in [SchemaId::Confluent(23), SchemaId::Glue(uuid::Uuid::nil())] {
                assert_eq!(
                    plan.encode_into(id.header(), images.after, images.before, 42, None)?,
                    id.envelope(&expected)
                );
            }
        }
    }
    Ok(())
}
