//! Expectations are captured from routing.NewRouter and the actual Go encoders.
use crate::codec::Table;
use serde_json::{json, Value};

pub(crate) const TS: u64 = 470232271403876354;
pub(crate) fn fixture() -> Value {
    serde_json::from_str(include_str!(
        "../../../../tests/fixtures/mq-target-route-native.json"
    ))
    .unwrap()
}
pub(crate) fn table(fixture: &Value) -> Table {
    let mut table = Table::from_value(&fixture["table_info"], "SourceDB", "items").unwrap();
    crate::table_route::Spec::from_replica(&replica(fixture))
        .unwrap()
        .compile()
        .unwrap()
        .project_table(&mut table)
        .unwrap();
    table
}
pub(crate) fn replica(fixture: &Value) -> Value {
    json!({"case_sensitive":true,"sink":{"dispatchers":fixture["rules"]}})
}
pub(crate) fn values(kind: &str) -> (Option<Vec<Value>>, Option<Vec<Value>>) {
    let after = (kind != "DELETE").then(|| vec![json!(1), json!(20), json!(200)]);
    let before = (kind != "INSERT").then(|| vec![json!(1), json!(10), json!(100)]);
    (after, before)
}

#[test]
fn native_mq_target_names_match_go_without_changing_source_topics_or_physical_identity() {
    let fixture = fixture();
    let table = table(&fixture);
    assert_eq!(
        (&table.db, &table.name),
        (&"SourceDB".into(), &"items".into())
    );
    assert_eq!(table.id, 42);
    assert_eq!(table.physical, [42]);
    assert_eq!(table.target_db(), fixture["target_schema"]);
    assert_eq!(table.target_name(), fixture["target_table"]);
    let source = table.source_table().unwrap();
    assert_eq!(source.id, table.id);
    assert_eq!(source.prefix, table.prefix);
    assert_eq!(crate::simple::version(&table).unwrap(), 470232271400000001);
    let spec = crate::mq_route::Spec::from_replica(&replica(&fixture))
        .unwrap()
        .unwrap();
    for pulsar in [false, true] {
        let router = spec.compile(pulsar).unwrap();
        assert_eq!(
            router.topic(&table.db, &table.name, "fallback").unwrap(),
            fixture["topic"]
        );
        // Routing projections must never change Source-based partition hashes.
        for kind in ["INSERT", "UPDATE", "DELETE"] {
            let (after, before) = values(kind);
            let row = after.as_ref().or(before.as_ref()).unwrap();
            assert_eq!(
                router.partition(&table, row, TS).unwrap(),
                router.partition(&source, row, TS).unwrap()
            );
        }
        for case in fixture["ddls"].as_array().unwrap() {
            let old = (case["kind"] == "rename").then_some(("SourceDB", "previous"));
            let name = if case["kind"] == "drop-database" {
                ""
            } else {
                "items"
            };
            assert_eq!(
                router
                    .ddl_event_topic("SourceDB", name, old, "fallback")
                    .unwrap(),
                case["topic"]
            );
        }
    }
    let canal = crate::canal::Config {
        enable_tidb_extension: true,
        ..Default::default()
    };
    let dbz = crate::debezium::Config {
        extension: true,
        cluster_id: "cluster.alpha".into(),
        ..Default::default()
    };
    let mut checked = 0;
    for case in fixture["cases"].as_array().unwrap() {
        let kind = case["kind"].as_str().unwrap();
        let (after, before) = values(kind);
        let actual = match case["protocol"].as_str().unwrap() {
            "canal-json" => {
                let msg = crate::canal::row(
                    &table,
                    TS,
                    after.as_deref(),
                    before.as_deref(),
                    &canal,
                    1_000_000,
                )
                .unwrap();
                let mut value: Value = serde_json::from_slice(&msg.value).unwrap();
                value["ts"] = json!(0);
                value
            }
            "open-protocol" => {
                let frame = crate::open::Frame::row(
                    &table,
                    TS,
                    None,
                    after.as_deref(),
                    before.as_deref(),
                    None,
                )
                .unwrap();
                assert_eq!(
                    serde_json::from_slice::<Value>(&frame.key).unwrap(),
                    case["expected_key"]
                );
                serde_json::from_slice(&frame.value).unwrap()
            }
            "simple-json" => {
                let build = case["expected"]["buildTs"].as_i64().unwrap();
                let msg = crate::simple::row_values(
                    &table,
                    42,
                    TS,
                    after.as_deref(),
                    before.as_deref(),
                    None,
                    &Default::default(),
                    1_000_000,
                    None,
                    build,
                )
                .unwrap();
                serde_json::from_slice(&msg.value).unwrap()
            }
            "debezium" => {
                let msg = crate::debezium::row_values(
                    &table,
                    TS,
                    after.as_deref(),
                    before.as_deref(),
                    &dbz,
                    None,
                    0,
                )
                .unwrap();
                assert_eq!(
                    serde_json::from_slice::<Value>(&msg.key).unwrap(),
                    case["expected_key"]
                );
                serde_json::from_slice(&msg.value).unwrap()
            }
            _ => continue, // Binary codecs and CSV are checked inside their modules.
        };
        assert_eq!(actual, case["expected"], "{} {kind}", case["protocol"]);
        checked += 1;
    }
    assert_eq!(checked, 12);
}

// Go AST restore changes spacing, whereas the routing layer preserves source
// literals and comments. Compare SQL tokens, keeping every other field exact.
fn sql_tokens(query: &str) -> String {
    use sqlparser::{
        dialect::MySqlDialect,
        tokenizer::{Token, Tokenizer},
    };
    let tokens = Tokenizer::new(&MySqlDialect {}, query)
        .tokenize()
        .unwrap()
        .into_iter()
        .filter(|t| !matches!(t, Token::Whitespace(_) | Token::SemiColon))
        .collect::<Vec<_>>();
    format!("{tokens:?}")
}
fn sql_fields(mut value: Value) -> Value {
    match &mut value {
        Value::Object(object) => {
            for (key, field) in object {
                if matches!(key.as_str(), "sql" | "q" | "ddl") && field.is_string() {
                    *field = json!(sql_tokens(field.as_str().unwrap()));
                } else {
                    *field = sql_fields(field.take());
                }
            }
        }
        Value::Array(array) => {
            for field in array {
                *field = sql_fields(field.take());
            }
        }
        _ => {}
    }
    value
}
#[test]
fn native_mq_routed_ddl_headers_queries_and_bootstrap_match_go() {
    let fixture = fixture();
    let table = table(&fixture);
    let canal = crate::canal::Config {
        enable_tidb_extension: true,
        ..Default::default()
    };
    let dbz = crate::debezium::Config {
        extension: true,
        cluster_id: "cluster.alpha".into(),
        ..Default::default()
    };
    let router = crate::table_route::Spec::from_replica(&replica(&fixture))
        .unwrap()
        .compile()
        .unwrap();
    let mut checked = 0;
    for case in fixture["ddls"].as_array().unwrap() {
        let kind = case["ddl_type"].as_u64().unwrap();
        let query = router
            .rewrite_ddl(case["original_query"].as_str().unwrap(), "SourceDB", kind)
            .unwrap();
        assert_eq!(
            sql_tokens(&query),
            sql_tokens(case["query"].as_str().unwrap())
        );
        let db = case["target_schema"].as_str().unwrap();
        let name = case["target_table"].as_str().unwrap();
        let source: (String, String) = (
            "SourceDB".into(),
            if kind == 2 { "".into() } else { "items".into() },
        );
        let explicit = (db.to_owned(), name.to_owned());
        assert_eq!(
            super::ddl_target((&source.0, &source.1), &[&table], Some(&explicit)),
            (db, name)
        );
        let actual = match case["protocol"].as_str().unwrap() {
            "canal-json" => {
                let msg = crate::canal::ddl(db, name, TS, kind, &query, &canal, 1_000_000).unwrap();
                let mut v: Value = serde_json::from_slice(&msg.value).unwrap();
                v["ts"] = json!(0);
                v
            }
            "open-protocol" => {
                let frame = crate::open::Frame::ddl(db, name, TS, kind, &query).unwrap();
                assert_eq!(
                    serde_json::from_slice::<Value>(&frame.key).unwrap(),
                    case["expected_key"]
                );
                serde_json::from_slice(&frame.value).unwrap()
            }
            "simple-json" => {
                let build = case["expected"]["buildTs"].as_i64().unwrap();
                let msg = if case["kind"] == "bootstrap" {
                    crate::simple::bootstrap(&table, &Default::default(), 1_000_000, build).unwrap()
                } else {
                    crate::simple::ddl(
                        kind,
                        &query,
                        TS,
                        (kind != 2).then_some(&table),
                        None,
                        &Default::default(),
                        1_000_000,
                        build,
                    )
                    .unwrap()
                };
                serde_json::from_slice(&msg.value).unwrap()
            }
            "debezium" => {
                let previous = (kind == 14).then_some(("SourceDB_dst", "previous_mirror"));
                let msg = crate::debezium::ddl(
                    db,
                    name,
                    TS,
                    kind,
                    &query,
                    (kind != 2).then_some(&fixture["table_info"]),
                    previous,
                    &dbz,
                    0,
                )
                .unwrap()
                .unwrap();
                assert_eq!(
                    serde_json::from_slice::<Value>(&msg.key).unwrap(),
                    case["expected_key"]
                );
                serde_json::from_slice(&msg.value).unwrap()
            }
            _ => continue,
        };
        assert_eq!(
            sql_fields(actual),
            sql_fields(case["expected"].clone()),
            "{} {}",
            case["protocol"],
            case["kind"]
        );
        checked += 1;
    }
    assert_eq!(checked, 13);
    for invalid in [
        "ALTER TABLE SourceDB.items COMMENT = nonliteral",
        "ALTER TABLE SourceDB.items COMMENT = 'ok', ADD COLUMN",
    ] {
        assert!(
            router.rewrite_ddl(invalid, "SourceDB", 17).is_err(),
            "{invalid}"
        );
    }
}
