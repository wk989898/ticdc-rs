//! Pinned v8.5.8 original operations and assertions, observed without changing
//! their Go bodies. Decoded TestKit chunks are not represented as TiKV rows.
use super::*;
use serde_json::json;

pub(crate) fn fixture() -> Value {
    serde_json::from_str(include_str!(
        "../../../../tests/fixtures/mq-router-selector-original-native.json"
    ))
    .unwrap()
}

pub(crate) fn items<'a>(record: &'a Value, field: &str) -> &'a [Value] {
    record["data"][field]["items"].as_array().unwrap()
}

fn plain(typed: &Value) -> Value {
    if let Some(items) = typed["items"].as_array() {
        Value::Array(items.iter().map(plain).collect())
    } else {
        typed["value"].clone()
    }
}

pub(crate) fn witness(record: &Value, phase: &str, actual: &Value) {
    eprintln!(
        "MQ_ORIGINAL_WITNESS {}",
        json!({"root":record["root"],"test":record["test"],
            "sequence":record["sequence"],"site":record["qualified_site"],
            "phase":phase,"actual":actual})
    );
}

pub(crate) fn check_assertion(record: &Value, actual: Value) {
    let arguments = items(record, "arguments");
    let helper = record["data"]["helper"].as_str().unwrap();
    match helper {
        "Equal" => assert_eq!(actual, plain(&arguments[0]), "{record}"),
        "IsType" => assert_eq!(actual, arguments[0]["go_type"], "{record}"),
        "NoError" => assert!(actual.is_null(), "{record}: {actual}"),
        "NotNil" => assert!(!actual.is_null(), "{record}"),
        "True" => assert_eq!(actual, true, "{record}"),
        "False" => assert_eq!(actual, false, "{record}"),
        "Len" => assert_eq!(actual, plain(&arguments[1]), "{record}"),
        _ => panic!("unhandled original assertion {helper}"),
    }
    witness(record, "assertion", &actual);
}

pub(crate) fn new_router(record: &Value) -> (Router, String) {
    let arguments = items(record, "arguments");
    let spec = Spec::from_replica(&json!({"sink":arguments[0]["value"]}))
        .unwrap()
        .unwrap();
    let router = spec
        .compile_for_codec(
            arguments[2]["value"].as_bool().unwrap(),
            arguments[3]["value"].as_bool().unwrap(),
        )
        .unwrap();
    (router, arguments[1]["value"].as_str().unwrap().into())
}

fn partition_type(kind: PartitionKind) -> &'static str {
    match kind {
        PartitionKind::Table => "*partition.TablePartitionGenerator",
        PartitionKind::Ts => "*partition.TsPartitionGenerator",
        PartitionKind::IndexValue => "*partition.IndexValuePartitionGenerator",
        PartitionKind::Columns => "*partition.ColumnsPartitionGenerator",
        PartitionKind::Key => "*partition.KeyPartitionGenerator",
    }
}

fn topic_type(kind: TopicKind) -> &'static str {
    match kind {
        TopicKind::Static => "*topic.StaticTopicGenerator",
        TopicKind::Dynamic => "*topic.DynamicTopicGenerator",
    }
}

pub(super) fn chunk_values(record: &Value) -> Vec<Value> {
    let arguments = items(record, "arguments");
    let row = &arguments[1]["value"]["row"];
    if row["empty"] == true {
        return Vec::new();
    }
    assert_eq!(row["schema_order_not_visible_column_order"], true);
    row["cells"]
        .as_array()
        .unwrap()
        .iter()
        .enumerate()
        .map(|(index, cell)| {
            assert_eq!(cell["column_index"], index);
            if cell["is_null"] == true {
                Value::Null
            } else {
                // This original root has two TiDB INT columns. Chunk stores
                // both as signed little-endian int64, unlike TiKV rowcodec.
                assert_eq!(arguments[3]["value"]["columns"][index]["type"]["Tp"], 3);
                let text = cell["raw_hex"].as_str().unwrap();
                assert_eq!(text.len(), 16);
                let raw: Vec<u8> = (0..text.len())
                    .step_by(2)
                    .map(|index| u8::from_str_radix(&text[index..index + 2], 16).unwrap())
                    .collect();
                json!(i64::from_le_bytes(raw.try_into().unwrap()))
            }
        })
        .collect()
}

fn replay(root: &str) {
    let fixture = fixture();
    let records: Vec<_> = fixture["records"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|record| record["root"] == root)
        .collect();
    assert!(!records.is_empty());
    let mut router = None;
    let mut default = String::new();
    let mut last = Value::Null;
    let mut partition_kind = None;
    let mut topic_kind = None;
    let mut assertions = 0;
    for record in &records {
        let kind = record["kind"].as_str().unwrap();
        if kind == "assertion" {
            let helper = record["data"]["helper"].as_str().unwrap();
            let actual = match helper {
                "NoError" => Value::Null, // preceding fallible Rust operation unwrapped
                "IsType" => {
                    let expected = items(record, "arguments")[0]["go_type"].as_str().unwrap();
                    if expected.starts_with("*partition.") {
                        json!(partition_type(partition_kind.unwrap()))
                    } else {
                        json!(topic_type(topic_kind.unwrap()))
                    }
                }
                "NotNil" => {
                    // Original TestKit scaffold: consume its actual successful
                    // DDL job schema through the Rust Table constructor.
                    let job = &items(record, "arguments")[0]["value"];
                    let table = Table::from_value(
                        &job["binlog"]["TableInfo"],
                        job["schema_name"].as_str().unwrap(),
                        job["table_name"].as_str().unwrap(),
                    )
                    .unwrap();
                    json!({"table_id":table.id,"columns":table.columns.len()})
                }
                "True" => {
                    let native = records
                        .iter()
                        .find(|record| {
                            record["kind"] == "operation_Generator.GeneratePartitionIndexAndKey"
                                && items(record, "arguments")[3]["value"]["column_schema_present"]
                                    == true
                        })
                        .unwrap();
                    let rows = vec![chunk_values(native)];
                    let mut rows = rows.into_iter();
                    let next = rows.next().filter(|row| !row.is_empty());
                    assert!(rows.next().is_none());
                    json!(next.is_some())
                }
                "Equal" => last.clone(),
                _ => panic!("unhandled router assertion {helper}"),
            };
            check_assertion(record, actual);
            assertions += 1;
            continue;
        }
        let arguments = items(record, "arguments");
        if kind == "operation_NewEventRouter" {
            let (compiled, topic) = new_router(record);
            router = Some(compiled);
            default = topic;
            witness(record, kind, &json!({"default_topic":default}));
            continue;
        }
        let router = router.as_ref().unwrap();
        match kind {
            "operation_EventRouter.GetDefaultTopic" => {
                // Rust owns the default topic in the real sink Spec.
                last = json!(
                    crate::kafka::Spec::parse(
                        &format!("kafka://127.0.0.1:9092/{default}"),
                        Vec::new()
                    )
                    .unwrap()
                    .topic
                );
            }
            "operation_EventRouter.GetPartitionGenerator" => {
                let (_, kind) = router.partition_rule(
                    arguments[1]["value"].as_str().unwrap(),
                    arguments[2]["value"].as_str().unwrap(),
                );
                partition_kind = Some(kind);
                last = json!(partition_type(kind));
            }
            "operation_EventRouter.matchTopicGenerator" => {
                let kind = router
                    .rule(
                        arguments[1]["value"].as_str().unwrap(),
                        arguments[2]["value"].as_str().unwrap(),
                    )
                    .map_or(TopicKind::Static, Rule::topic_kind);
                topic_kind = Some(kind);
                last = json!(topic_type(kind));
            }
            "operation_Generator.Substitute" | "operation_EventRouter.GetTopicForRowChange" => {
                last = json!(router
                    .topic(
                        arguments[1]["value"].as_str().unwrap(),
                        arguments[2]["value"].as_str().unwrap(),
                        &default
                    )
                    .unwrap());
            }
            "operation_EventRouter.GetActiveTopics" => {
                let names = arguments[1]["items"].as_array().unwrap();
                last = json!(router
                    .active_topics(
                        names.iter().map(|name| (
                            name["value"]["SchemaName"].as_str().unwrap(),
                            name["value"]["TableName"].as_str().unwrap(),
                        )),
                        &default
                    )
                    .unwrap());
            }
            "operation_Generator.GeneratePartitionIndexAndKey" => {
                let info = &arguments[3]["value"];
                let db = info["schema"].as_str().unwrap();
                let name = info["table"].as_str().unwrap();
                let table = if info["column_schema_present"] == true {
                    Table::from_value(&info["table_info"], db, name).unwrap()
                } else {
                    assert!(info["table_info"].is_null());
                    Table::absent(db, name)
                };
                assert_eq!(Some(router.partition_rule(db, name).1), partition_kind);
                let partition = router
                    .partition(
                        &table,
                        &chunk_values(record),
                        arguments[4]["value"].as_u64().unwrap(),
                    )
                    .unwrap();
                assert_eq!(
                    partition.key,
                    items(record, "returns")[1]["value"].as_str().unwrap()
                );
                last =
                    json!(partition.index(arguments[2]["value"].as_u64().unwrap() as usize, false));
            }
            "operation_EventRouter.GetTopicForDDL" => {
                let event = &arguments[1]["value"]["event"];
                let text = |name: &str| event[name].as_str().unwrap();
                last = json!(router
                    .ddl_event_topic(
                        text("schema_name"),
                        text("table_name"),
                        Some((text("extra_schema_name"), text("extra_table_name"))),
                        &default
                    )
                    .unwrap());
            }
            _ => panic!("unhandled original operation {kind}"),
        }
        witness(record, kind, &last);
    }
    assert_eq!(
        assertions,
        records.iter().filter(|r| r["kind"] == "assertion").count()
    );
}

#[test]
fn original_event_router() {
    replay("TestEventRouter");
}
#[test]
fn original_get_active_topics() {
    replay("TestGetActiveTopics");
}
#[test]
fn original_get_topic_for_row_change() {
    replay("TestGetTopicForRowChange");
}
#[test]
fn original_get_partition_for_row_change() {
    replay("TestGetPartitionForRowChange");
}
#[test]
fn original_get_topic_for_ddl() {
    replay("TestGetTopicForDDL");
}
#[test]
fn original_table_routing_does_not_affect_ddl_topic_matching() {
    replay("TestTableRoutingDoesNotAffectDDLTopicMatching");
}

#[test]
fn active_topics_keeps_first_occurrence_and_always_includes_default() {
    let router = Spec {
        case_sensitive: true,
        rules: vec![Rule {
            matcher: vec!["db.*".into()],
            topic: "{table}".into(),
            partition: "table".into(),
            index: String::new(),
            columns: Vec::new(),
        }],
    }
    .compile(false)
    .unwrap();
    assert_eq!(router.active_topics([], "default").unwrap(), ["default"]);
    assert_eq!(
        router
            .active_topics([("db", "z"), ("db", "a"), ("db", "z")], "default")
            .unwrap(),
        ["z", "a", "default"]
    );
    assert_eq!(
        router
            .active_topics(
                [("db", "default"), ("db", "a"), ("db", "default")],
                "default"
            )
            .unwrap(),
        ["default", "a"]
    );
}
