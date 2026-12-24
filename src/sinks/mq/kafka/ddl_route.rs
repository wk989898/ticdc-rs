//! Native DDLs choose one source topic independently of their delivery barriers.
#[cfg(test)]
#[path = "ddl_route/pinned_original_router_tests.rs"]
mod pinned_original_router_tests;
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
#[path = "ddl_route/tests.rs"]
mod tests;
