use super::*;
use base64::{engine::general_purpose::STANDARD, Engine};
use serde_json::json;
use std::sync::{Arc, Mutex};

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
    let framed = |plan: &schema::Plan, id: i32, values: &[Value], update| {
        let mut bytes = vec![0];
        bytes.extend(id.to_be_bytes());
        bytes.extend(plan.encode(values, TS, update, None).unwrap());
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
fn pinned_go_schemas_and_exact_binary_records() {
    check_native_fixture(
        include_str!("../../../tests/fixtures/avro-registry-native.json"),
        672,
    );
}
#[test]
fn pinned_go_defaults_and_nullable_union_order() {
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
        let framed = |plan: &schema::Plan, id: i32, update| {
            let mut bytes = vec![0];
            bytes.extend(id.to_be_bytes());
            bytes.extend(plan.encode(&values, ts, update, Some(&checksum)).unwrap());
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
fn pinned_go_temporal_checksum_roundtrip_preserves_encoder_bytes() {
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
                serde_json::from_str(case["schemas"][id.to_string()].as_str().unwrap()).unwrap();
            assert_eq!(plan.schema, schema, "schema {} {name}", case["name"]);
            let mut bytes = vec![0];
            bytes.extend(id.to_be_bytes());
            bytes.extend(
                plan.encode(&values, 470232271403876354, false, Some(&checksum))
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
    // These failures are reproduced entirely by the pinned Go encoder/decoder.
    // Their source checksum must remain intact in the Rust encoder as well.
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
    // The Go CLI sets this flag after successful table verification and the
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
async fn native_api_codec_integrity_projection_matches_complete_go_chain() {
    let fixture: Value = serde_json::from_str(include_str!(
        "../../../tests/fixtures/native-codec-config.json"
    ))
    .unwrap();
    assert_eq!(fixture["cases"].as_array().unwrap().len(), 14);
    for case in fixture["cases"].as_array().unwrap() {
        let request = json!({"sink_uri":case["uri"],"replica_config":case["replica_config"]});
        let bound = crate::config_binding::bind(&serde_json::to_vec(&request).unwrap()).unwrap();
        let prepared = crate::replica_validation::prepare(&bound, |_| async { Ok(()) })
            .await
            .unwrap();
        assert_eq!(
            prepared.replica["integrity"]["integrity_check_level"], case["legacy_integrity_level"],
            "retained legacy metadata {} {}",
            case["protocol"], case["name"]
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
        assert_eq!(
            checksum,
            case["enable_row_checksum"].as_bool().unwrap(),
            "native effective codec checksum {} {}",
            case["protocol"],
            case["name"]
        );
    }
}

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
