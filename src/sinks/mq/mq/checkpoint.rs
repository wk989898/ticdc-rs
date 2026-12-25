//! Source names at the delivery frontier. DDL retires a topic only after its
//! last marker; target routing and historical topic registrations are separate.
use crate::codec::Table;
use anyhow::Result;
use std::collections::BTreeSet;

pub(crate) fn names<'a>(tables: &[&'a Table]) -> Vec<(&'a str, &'a str)> {
    tables
        .iter()
        .filter(|table| table.present())
        .map(|table| (table.db.as_str(), table.name.as_str()))
        .collect()
}

pub(crate) fn after_ddl<'a>(
    before: &[&'a Table],
    after: &[&'a Table],
    dropped_schema: Option<&'a str>,
) -> Vec<(&'a str, &'a str)> {
    let current = names(after);
    let mut retired = if let Some(schema) = dropped_schema {
        // Native TableNameStore uses one schema/empty-table entry for DROP
        // DATABASE, rather than the individual removed table names.
        vec![(schema, "")]
    } else {
        let current_set: BTreeSet<_> = current.iter().copied().collect();
        names(before)
            .into_iter()
            .filter(|name| !current_set.contains(name))
            .collect()
    };
    retired.extend(current);
    retired
}

pub(crate) fn topics(
    names: &[(&str, &str)],
    default: &str,
    mut route: impl FnMut(&str, &str) -> Result<String>,
) -> Result<Vec<String>> {
    let mut seen = BTreeSet::new();
    let mut topics = Vec::new();
    for &(schema, table) in names {
        let topic = route(schema, table)?;
        if seen.insert(topic.clone()) {
            topics.push(topic);
        }
    }
    if seen.insert(default.to_owned()) {
        topics.push(default.to_owned());
    }
    Ok(topics)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{json, Value};

    fn table(schema: &str, name: &str, id: i64) -> Table {
        Table::from_value(
            &json!({"id":id,"pk_is_handle":true,"cols":[{
                "id":1,"name":{"O":"id","L":"id"},"state":5,
                "type":{"Tp":3,"Flag":4099,"Charset":"binary"}
            }]}),
            schema,
            name,
        )
        .unwrap()
    }

    #[test]
    fn checkpoint_catalogs_and_retirement_match_native_go_in_both_broker_modes() {
        let fixture: Value = serde_json::from_str(include_str!(
            "../../../../tests/fixtures/mq-checkpoint-native-active-names.json"
        ))
        .unwrap();
        let old = table("src", "old", 11);
        let new = table("src", "new", 11);
        let a = table("fresh", "a", 21);
        let b = table("fresh", "b", 22);
        let mut count = 0;
        for pulsar in [false, true] {
            let backend = if pulsar { "pulsar" } else { "kafka" };
            let router = crate::mq_route::Spec {
                case_sensitive: false,
                rules: vec![crate::mq_route::Rule {
                    matcher: vec!["*.*".into()],
                    topic: "{schema}_{table}".into(),
                    partition: "table".into(),
                    index: String::new(),
                    columns: Vec::new(),
                }],
            }
            .compile(pulsar)
            .unwrap();
            for row in fixture["rows"]
                .as_array()
                .unwrap()
                .iter()
                .filter(|row| row["kind"] == "checkpoint" && row["backend"] == backend)
            {
                let names = match row["label"].as_str().unwrap() {
                    "empty" | "after_drop" | "after_drop_schema" => names(&[]),
                    "initial" | "before_rename" => names(&[&old]),
                    "rename" => after_ddl(&[&old], &[&new], None),
                    "after_rename" | "before_drop" => names(&[&new]),
                    "drop" => after_ddl(&[&new], &[], None),
                    "create_pair" => after_ddl(&[], &[&a, &b], None),
                    "before_drop_schema" => names(&[&a, &b]),
                    "drop_schema" => after_ddl(&[&a, &b], &[], Some("fresh")),
                    label => panic!("unknown native checkpoint {label}"),
                };
                let expected_names: BTreeSet<_> = row["source_names"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|name| {
                        (
                            name["SchemaName"].as_str().unwrap(),
                            name["TableName"].as_str().unwrap(),
                        )
                    })
                    .collect();
                assert_eq!(
                    names.iter().copied().collect::<BTreeSet<_>>(),
                    expected_names
                );
                let actual = router
                    .active_topics(names.iter().copied(), "fallback")
                    .unwrap();
                let expected: Vec<_> = row["topics"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|topic| topic.as_str().unwrap().to_owned())
                    .collect();
                assert_eq!(
                    actual.iter().collect::<BTreeSet<_>>(),
                    expected.iter().collect::<BTreeSet<_>>()
                );
                assert_eq!(actual.len(), expected.len());
                assert_eq!(actual.last().unwrap(), "fallback");
                if row["label"] == "rename" {
                    assert_eq!(actual, expected);
                }
                eprintln!(
                    "MQ_CHECKPOINT_NATIVE_NAMES {}",
                    json!({"backend":backend,"label":row["label"],"ts":row["ts"],"source_names":names,"topics":actual})
                );
                count += 1;
            }
        }
        assert_eq!(count, 24);
    }

    #[test]
    fn routed_targets_and_absent_members_do_not_replace_live_source_names() {
        let mut source = table("src", "old", 11);
        source
            .set_target(crate::table_route::Name::new("target", "old_routed"))
            .unwrap();
        let tombstone = Table::absent("retired", "stale");
        assert_eq!(names(&[&source, &tombstone]), [("src", "old")]);
        let recreated = table("src", "old", 12);
        assert_eq!(after_ddl(&[&source], &[&recreated], None), [("src", "old")]);
        assert_eq!(after_ddl(&[&source], &[&tombstone], None), [("src", "old")]);
        assert!(names(&[&tombstone]).is_empty());
    }

    #[test]
    fn legacy_routes_deduplicate_in_source_order_include_default_and_propagate_errors() {
        let actual = topics(
            &[("src", "z"), ("src", "a"), ("src", "z")],
            "fallback",
            |_, name| Ok(name.into()),
        )
        .unwrap();
        assert_eq!(actual, ["z", "a", "fallback"]);
        assert_eq!(
            topics(&[], "fallback", |_, _| unreachable!()).unwrap(),
            ["fallback"]
        );
        assert_eq!(
            topics(
                &[("src", "fallback")],
                "fallback",
                |_, name| Ok(name.into())
            )
            .unwrap(),
            ["fallback"]
        );
        let error = topics(&[("src", "bad")], "fallback", |_, _| {
            anyhow::bail!("invalid route")
        })
        .unwrap_err();
        assert_eq!(error.to_string(), "invalid route");
    }
}
