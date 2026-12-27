//! Native DDLs choose one source topic independently of their delivery barriers.
use super::*;

pub(super) fn partition_count(spec: &Spec, count: i32) -> i32 {
    match spec.ddl_dispatch_rule {
        Some(DdlDispatchRule::PartitionAll) => count,
        Some(DdlDispatchRule::PartitionZero) => 1,
        None if spec.native_router.is_some() && spec.canal.is_some() => 1,
        None => count,
    }
}

#[test]
fn ddl_dispatch_honors_uri_over_config_and_rejects_invalid_rules() {
    let config =
        serde_json::json!({"sink":{"protocol":"canal-json","ddl_dispatch_rule":"partition-zero"}});
    let uri = "kafka://host/topic";
    let parsed = |suffix: &str| Spec::parse_native(&format!("{uri}{suffix}"), &config);
    assert_eq!(partition_count(&parsed("").unwrap(), 4), 1);
    let spec = parsed("?ddl-dispatch-rule=partition-all").unwrap();
    assert_eq!(partition_count(&spec, 4), 4);
    assert!(parsed("?ddl-dispatch-rule=").is_err());
    assert!(parsed("?ddl-dispatch-rule=unknown").is_err());
    assert!(parsed("?protocol=open-protocol").is_err());
    assert!(DdlDispatchRule::parse("partition-all", "pulsar", "canal-json").is_err());
}

fn native_topic(
    router: &crate::mq_route::Router,
    default: &str,
    source: &(String, String),
    kind: u64,
    query: &str,
    metadata: Option<crate::mq::DdlMetadata<'_>>,
) -> Result<String> {
    let (db, table) = metadata.and_then(|m| m.header).unwrap_or(source);
    let mut previous = metadata.and_then(|m| m.previous).cloned();
    if previous.is_none() && kind == 14 {
        use sqlparser::{ast::Statement, dialect::MySqlDialect, parser::Parser};
        if let Some(Statement::RenameTable(pairs)) =
            Parser::parse_sql(&MySqlDialect {}, query)?.first()
        {
            if let Some(pair) = pairs.first() {
                if let [db, table] = pair.old_name.0.as_slice() {
                    previous = Some((
                        db.as_ident()
                            .context("DDL route old database")?
                            .value
                            .clone(),
                        table
                            .as_ident()
                            .context("DDL route old table")?
                            .value
                            .clone(),
                    ));
                }
            }
        }
    }
    router.ddl_event_topic(
        db,
        table,
        previous
            .as_ref()
            .map(|(db, name)| (db.as_str(), name.as_str())),
        default,
    )
}

impl Kafka {
    pub(super) fn ddl_topics(
        &self,
        names: &[(String, String)],
        header: Option<&(String, String)>,
        kind: u64,
        query: &str,
        metadata: Option<crate::mq::DdlMetadata<'_>>,
    ) -> Result<BTreeSet<String>> {
        if let Some(router) = &self.native_router {
            return Ok(BTreeSet::from([native_topic(
                router,
                &self.spec.topic,
                header.unwrap_or(&names[0]),
                kind,
                query,
                metadata,
            )?]));
        }
        names
            .iter()
            .map(|(db, table)| self.route(db, table))
            .collect()
    }
}

#[cfg(test)]
mod pinned_original_router_tests {
    use super::*;
    use crate::mq_route::pinned_original_router_tests::{fixture, items, new_router};

    #[test]
    fn original_ddl_headers_use_actual_kafka_routing_with_target_metadata() {
        let fixture = fixture();
        let mut router = None;
        let mut default = String::new();
        let mut count = 0;
        for record in fixture["records"].as_array().unwrap().iter().filter(|r| {
            r["root"] == "TestGetTopicForDDL"
                || r["root"] == "TestTableRoutingDoesNotAffectDDLTopicMatching"
        }) {
            if record["kind"] == "operation_NewEventRouter" {
                let (compiled, topic) = new_router(record);
                router = Some(compiled);
                default = topic;
            } else if record["kind"] == "operation_EventRouter.GetTopicForDDL" {
                let ddl = &items(record, "arguments")[1]["value"];
                let event = &ddl["event"];
                let source = (
                    event["schema_name"].as_str().unwrap().into(),
                    event["table_name"].as_str().unwrap().into(),
                );
                let previous = (
                    event["extra_schema_name"].as_str().unwrap().into(),
                    event["extra_table_name"].as_str().unwrap().into(),
                );
                let target = (
                    ddl["target_schema"].as_str().unwrap().into(),
                    ddl["target_table"].as_str().unwrap().into(),
                );
                let target_previous = (
                    ddl["target_extra_schema"].as_str().unwrap().into(),
                    ddl["target_extra_table"].as_str().unwrap().into(),
                );
                let metadata = crate::mq::DdlMetadata {
                    info: &ddl["table_info"],
                    previous_info: None,
                    header: Some(&source),
                    previous: Some(&previous),
                    target_header: Some(&target),
                    target_previous: Some(&target_previous),
                };
                assert_eq!(event["type"], 0); // preserve original omission, including routed rename
                let actual = native_topic(
                    router.as_ref().unwrap(),
                    &default,
                    &target,
                    event["type"].as_u64().unwrap(),
                    event["query"].as_str().unwrap(),
                    Some(metadata),
                )
                .unwrap();
                assert_eq!(
                    actual,
                    items(record, "returns")[0]["value"].as_str().unwrap()
                );
                count += 1;
            }
        }
        assert_eq!(count, 7);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ddl_dispatch_preserves_topic_and_partition_for_each_kafka_codec() {
        let fixture: Value = serde_json::from_str(include_str!(
            "../../../../tests/fixtures/mq-identity-native.json"
        ))
        .unwrap();
        let replica = serde_json::json!({"sink":{"dispatchers":[
            {"matcher":["OldDB.*"],"topic":"old_{schema}_{table}"},
            {"matcher":["NewDB.*"],"topic":"new_{schema}_{table}"},
            {"matcher":["PartDB.*"],"topic":"part_{schema}_{table}"}
        ]}});
        let router = crate::mq_route::Spec::from_replica(&replica)
            .unwrap()
            .unwrap()
            .compile(false)
            .unwrap();
        let cases = fixture["routes"].as_array().unwrap();
        assert_eq!(cases.len(), 40);
        for case in cases {
            let source = (
                case["db"].as_str().unwrap().into(),
                case["table"].as_str().unwrap().into(),
            );
            let previous = (
                case["extra_db"].as_str().unwrap().into(),
                case["extra_table"].as_str().unwrap().into(),
            );
            let metadata = crate::mq::DdlMetadata {
                info: &Value::Null,
                previous_info: None,
                header: None,
                previous: Some(&previous),
                target_header: None,
                target_previous: None,
            };
            assert_eq!(
                native_topic(
                    &router,
                    "fallback",
                    &source,
                    case["kind"].as_u64().unwrap(),
                    "",
                    Some(metadata)
                )
                .unwrap(),
                case["topic"].as_str().unwrap(),
                "{case}"
            );
            let protocol = case["protocol"].as_str().unwrap();
            let registry = if protocol == "avro" {
                "&schema-registry=http%3A%2F%2Fregistry.invalid"
            } else {
                ""
            };
            let mut spec = Spec::parse(
                &format!("kafka://host/fallback?protocol={protocol}{registry}"),
                vec![],
            )
            .unwrap();
            spec.native_router = crate::mq_route::Spec::from_replica(&replica).unwrap();
            assert_eq!(
                partition_count(&spec, 3),
                if case["all_partitions"] == true { 3 } else { 1 }
            );
        }
        let source = ("NewDB".into(), "new".into());
        assert_eq!(
            native_topic(
                &router,
                "fallback",
                &source,
                14,
                "RENAME TABLE OldDB.old TO NewDB.new",
                None
            )
            .unwrap(),
            "old_OldDB_old"
        );
    }
}

#[cfg(test)]
#[tokio::test]
async fn canal_ddl_rule_survives_native_binding_with_uri_precedence() {
    use serde_json::json;
    let config = crate::native_toml::replica(
        "[sink]\nprotocol='canal-json'\nddl-dispatch-rule='partition-zero'",
    )
    .unwrap();
    assert_eq!(config["sink"]["ddl_dispatch_rule"], "partition-zero");
    for (query, count) in [("", 1), ("?ddl-dispatch-rule=partition-all", 3)] {
        let uri = format!("kafka://host/events{query}");
        let prepared = crate::replica_validation::prepare(
            &json!({"sink_uri":uri,"replica_config":config}),
            |_| async { Ok(()) },
        )
        .await
        .unwrap();
        crate::native_create::runtime_guard(&prepared.replica, &uri)
            .await
            .unwrap();
        assert_eq!(
            prepared.replica["sink"]["ddl_dispatch_rule"],
            if count == 1 {
                "partition-zero"
            } else {
                "partition-all"
            }
        );
        let spec = Spec::parse_native(&uri, &prepared.replica).unwrap();
        let restored = serde_json::from_value(serde_json::to_value(spec).unwrap()).unwrap();
        assert_eq!(partition_count(&restored, 3), count);
    }
    for uri in [
        "kafka://host/events?protocol=open-protocol",
        "pulsar://host/events?protocol=canal-json",
        "kafka://host/events?ddl-dispatch-rule=unknown",
        "kafka://host/events?ddl-dispatch-rule=",
    ] {
        assert!(
            crate::replica_validation::prepare(
                &json!({"sink_uri":uri,"replica_config":config}),
                |_| async { Ok(()) }
            )
            .await
            .is_err(),
            "{uri}"
        );
    }
}
