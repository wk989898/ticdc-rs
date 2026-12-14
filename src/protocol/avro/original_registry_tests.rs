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
        Datum::Bytes(value) => assert_eq!(value, &unhex(expected["bytes_hex"].as_str().unwrap())),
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
                        Json(json!({"__type":"EntityNotFoundException","Message":"schema absent"})),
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
                .collect::<std::collections::BTreeSet<_>>()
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
        .filter(|r| r["root"] == root && r["kind"] == "assertion" && r["data"]["helper"] == "Equal")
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
    let go_id = i32::from_be_bytes(expected[1..5].try_into().unwrap());
    let actual_id = i32::from_be_bytes(actual[1..5].try_into().unwrap());
    let expected_schema = cache
        .as_object()
        .unwrap()
        .values()
        .find(|entry| entry["schema_id"]["confluent"].as_i64() == Some(i64::from(go_id)))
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
async fn row_packet(root: &str, data: &Value, config: &Value) -> (crate::message::Message, Peer) {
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
    use std::collections::BTreeMap;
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
                let actual = watermark(data["ts"].as_u64().unwrap(), &native_config(raw)).unwrap();
                assert_eq!(actual.value, bytes(&data["message"]["value"]));
                counts[3] += 1;
            }
            _ => {}
        }
    }
    assert!(pending.is_empty());
    assert_eq!(counts, [12, 3, 2, 1]);
}
