//! Native MQ column selection. Table routing and partitioning retain the full row.
use crate::{
    codec::Table,
    filter::{ColumnFilter, Filter, Spec as FilterSpec},
};
use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Spec {
    pub case_sensitive: bool,
    pub rules: Vec<Rule>,
}
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Rule {
    pub matcher: Vec<String>,
    pub columns: Vec<String>,
}
pub struct Selectors {
    rules: Vec<(Filter, ColumnFilter)>,
    validation: crate::table_verifier::Config,
}
impl Spec {
    pub fn from_replica(replica: &Value) -> Result<Option<Self>> {
        let rules = &replica["sink"]["column_selectors"];
        if rules.is_null() || rules.as_array().is_some_and(Vec::is_empty) {
            return Ok(None);
        }
        let rules = rules
            .as_array()
            .context("invalid column selectors")?
            .iter()
            .map(|rule| {
                let strings = |key: &str| {
                    rule[key]
                        .as_array()
                        .into_iter()
                        .flatten()
                        .map(|v| {
                            v.as_str()
                                .map(str::to_owned)
                                .context("invalid column selector string")
                        })
                        .collect::<Result<Vec<_>>>()
                };
                Ok(Rule {
                    matcher: strings("matcher")?,
                    columns: strings("columns")?,
                })
            })
            .collect::<Result<_>>()?;
        Ok(Some(Self {
            // v2 ToInternalReplicaConfig does not copy replica.case_sensitive
            // into SinkConfig.CaseSensitive, which ColumnSelectors.New uses.
            case_sensitive: replica["sink"]["case_sensitive"].as_bool().unwrap_or(false),
            rules,
        }))
    }
    pub fn compile(&self, router: Option<&crate::mq_route::Spec>) -> Result<Selectors> {
        let rules = self
            .rules
            .iter()
            .map(|rule| {
                Ok((
                    FilterSpec {
                        rules: rule.matcher.clone(),
                        case_sensitive: self.case_sensitive,
                    }
                    .compile_catalog()?,
                    ColumnFilter::compile(&rule.columns)?,
                ))
            })
            .collect::<Result<_>>()?;
        let dispatchers = router.map(|s| json!(s.rules)).unwrap_or_else(|| json!([]));
        let validation = serde_json::from_value(json!({"sink":{
            "case_sensitive":self.case_sensitive,"column_selectors":self.rules,"dispatchers":dispatchers
        }}))?;
        Ok(Selectors { rules, validation })
    }
}
impl Selectors {
    pub fn get(&self, table: &Table) -> Option<&ColumnFilter> {
        self.rules
            .iter()
            .find(|(matcher, _)| matcher.matches_rule(&table.db, &table.name))
            .map(|(_, columns)| columns)
    }
    pub fn verify(&self, table: &Table, topic: &str, protocol: &str) -> Result<()> {
        self.verify_broker(table, "kafka", topic, protocol)
    }
    pub(crate) fn verify_broker(
        &self,
        table: &Table,
        scheme: &str,
        topic: &str,
        protocol: &str,
    ) -> Result<()> {
        let schema: Value =
            serde_json::from_str(&table.fingerprint).context("invalid source table schema")?;
        crate::table_verifier::verify(
            &self.validation,
            scheme,
            topic,
            protocol,
            &[crate::table_verifier::Table {
                schema: &table.db,
                info: &schema,
                eligible: true,
            }],
        )
        .map_err(|e| crate::ddl::Fatal(e.to_string()).into())
    }
}

#[cfg(test)]
mod pinned_original_selector_tests {
    use super::*;
    use crate::mq_route::pinned_original_router_tests::{check_assertion, fixture, items, witness};

    fn replay(root: &str) {
        let fixture = fixture();
        let mut selectors: Option<Selectors> = None;
        let mut table = Table::absent("", "");
        let mut last = Value::Null;
        let mut assertions = 0;
        for record in fixture["records"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|r| r["root"] == root)
        {
            let kind = record["kind"].as_str().unwrap();
            if kind == "assertion" {
                let actual = match record["data"]["helper"].as_str().unwrap() {
                    "NoError" => Value::Null, // actual compile immediately above unwrapped
                    "NotNil" => selectors
                        .as_ref()
                        .map(|s| json!({"rules":s.rules.len()}))
                        .unwrap_or(Value::Null),
                    "Len" => json!(selectors.as_ref().unwrap().rules.len()),
                    "True" | "False" => last.clone(),
                    helper => panic!("unhandled selector assertion {helper}"),
                };
                check_assertion(record, actual);
                assertions += 1;
                continue;
            }
            let arguments = items(record, "arguments");
            match kind {
                "operation_New" => {
                    let sink = &arguments[0]["value"];
                    let rules = sink["column-selectors"]
                        .as_array()
                        .into_iter()
                        .flatten()
                        .map(|rule| Rule {
                            matcher: serde_json::from_value(rule["matcher"].clone()).unwrap(),
                            columns: serde_json::from_value(rule["columns"].clone()).unwrap(),
                        })
                        .collect();
                    selectors = Some(
                        Spec {
                            case_sensitive: sink["case-sensitive"].as_bool().unwrap_or(false),
                            rules,
                        }
                        .compile(None)
                        .unwrap(),
                    );
                    last = json!({"rules":selectors.as_ref().unwrap().rules.len()});
                }
                "operation_ColumnSelectors.Get" => {
                    table = Table::absent(
                        arguments[1]["value"].as_str().unwrap(),
                        arguments[2]["value"].as_str().unwrap(),
                    );
                    last = json!({"default_all":selectors.as_ref().unwrap().get(&table).is_none()});
                    assert_eq!(
                        last["default_all"],
                        items(record, "returns")[0]["value"]["default_all"]
                    );
                }
                "operation_ColumnSelector.Select" => {
                    let selected = selectors.as_ref().unwrap().get(&table);
                    let column = arguments[1]["value"]["name"]["O"].as_str().unwrap();
                    last = json!(selected.is_none_or(|filter| filter.matches(column)));
                }
                _ => panic!("unhandled selector operation {kind}"),
            }
            witness(record, kind, &last);
        }
        assert_eq!(
            assertions,
            if root == "TestNewColumnSelector" {
                5
            } else {
                16
            }
        );
    }

    #[test]
    fn original_new_column_selector() {
        replay("TestNewColumnSelector");
    }
    #[test]
    fn original_column_selector_get_selector() {
        replay("TestColumnSelectorGetSelector");
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::large_message::{Compression, Spec as Large};

    #[test]
    fn pinned_go_selection_validation_and_both_codecs() {
        let fixture: Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/column-selector-native.json"
        ))
        .unwrap();
        assert_eq!(fixture["cases"].as_array().unwrap().len(), 576);
        for (serial, case) in fixture["cases"].as_array().unwrap().iter().enumerate() {
            let table = Table::from_value_mode(
                &fixture["tables"][case["mode"].as_str().unwrap()],
                "MiX",
                "Items",
                true,
            )
            .unwrap();
            let replica = json!({"case_sensitive":case["sensitive"],"sink":{"case_sensitive":case["sensitive"],"column_selectors":case["selectors"],"dispatchers":case["dispatchers"]}});
            // Native update verification receives catalog fingerprints rather
            // than raw TableInfo. Exact matcher rules must survive that boundary.
            let stored: Value = serde_json::from_str(&table.fingerprint).unwrap();
            let mut validation_replica = replica.clone();
            for name in ["column_selectors", "dispatchers"] {
                if validation_replica["sink"][name].is_null() {
                    validation_replica["sink"][name] = json!([]);
                }
            }
            let validated = crate::table_verifier::verify(
                &serde_json::from_value(validation_replica).unwrap(),
                "kafka",
                "events",
                case["protocol"].as_str().unwrap(),
                &[crate::table_verifier::Table {
                    schema: &table.db,
                    info: &stored,
                    eligible: true,
                }],
            );
            assert_eq!(
                validated.is_err(),
                case["verify_error"] == true,
                "catalog verification {serial}: {validated:?}"
            );
            let spec = Spec::from_replica(&replica).unwrap();
            let router = crate::mq_route::Spec::from_replica(&replica).unwrap();
            let compiled = spec.as_ref().map(|s| s.compile(router.as_ref()).unwrap());
            let selected = compiled.as_ref().and_then(|s| s.get(&table));
            let columns = table
                .columns
                .iter()
                .filter(|c| selected.is_none_or(|s| s.matches(&c.name)))
                .map(|c| c.name.clone())
                .collect::<Vec<_>>();
            assert_eq!(json!(columns), case["selected"], "selected {serial}");
            let verified = compiled
                .as_ref()
                .map(|s| s.verify(&table, "events", case["protocol"].as_str().unwrap()))
                .unwrap_or(Ok(()));
            assert_eq!(
                verified.is_err(),
                case["verify_error"] == true,
                "verify {serial}: {verified:?}"
            );
            let after = case["after"].as_array().map(Vec::as_slice);
            let before = case["before"].as_array().map(Vec::as_slice);
            let actual = if case["protocol"] == "canal-json" {
                crate::canal::row_selected(
                    &table,
                    470232271403876354,
                    after,
                    before,
                    &crate::canal::Config {
                        enable_tidb_extension: true,
                        ..Default::default()
                    },
                    100000,
                    selected,
                )
                .map(|m| {
                    let mut v: Value = serde_json::from_slice(&m.value).unwrap();
                    v["ts"] = json!(0);
                    v
                })
            } else {
                crate::open::Frame::row(&table, 470232271403876354, None, after, before, selected)
                    .map(|m| {
                        assert_eq!(
                            serde_json::from_slice::<Value>(&m.key).unwrap(),
                            case["key"],
                            "key {serial}"
                        );
                        serde_json::from_slice::<Value>(&m.value).unwrap()
                    })
            };
            assert_eq!(
                actual.is_err(),
                case["encode_error"] == true,
                "encode {serial}: {actual:?}"
            );
            if let Ok(value) = actual {
                assert_eq!(value, case["expected"], "message {serial}")
            }
        }
    }

    #[tokio::test]
    async fn native_config_binding_and_default_selector_case_are_preserved() {
        let uri = "kafka://localhost/events?protocol=canal-json&enable-tidb-extension=true";
        let prepared=crate::replica_validation::prepare(&json!({"sink_uri":uri,"replica_config":{"case_sensitive":true,"sink":{"column_selectors":[{"matcher":["test.*"],"columns":["id"]}]}}}),|_|async{Ok(())}).await.unwrap();
        crate::native_create::runtime_guard(&prepared.replica, uri)
            .await
            .unwrap();
        let crate::mq::Spec::Kafka(spec) = crate::mq::Spec::native(uri, &prepared.replica).unwrap()
        else {
            panic!("wrong sink")
        };
        assert!(!spec.column_selectors.as_ref().unwrap().case_sensitive);
        assert_eq!(
            spec.column_selectors.as_ref().unwrap().rules[0].columns,
            ["id"]
        );
        let persisted = serde_json::to_value(&spec).unwrap();
        assert_eq!(
            serde_json::from_value::<crate::kafka::Spec>(persisted).unwrap(),
            spec
        );
        let legacy = crate::kafka::Spec::parse("kafka://localhost/events", vec![]).unwrap();
        assert!(serde_json::to_value(&legacy)
            .unwrap()
            .get("column_selectors")
            .is_none());
    }

    #[test]
    fn unselected_large_values_do_not_trigger_external_claim_publication() {
        let fixture: Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/column-selector-native.json"
        ))
        .unwrap();
        let table = Table::from_value_mode(&fixture["tables"]["pk"], "MiX", "Items", true).unwrap();
        let selector = ColumnFilter::compile(&["id".into()]).unwrap();
        let config = crate::canal::Config {
            enable_tidb_extension: true,
            large_message: Some(Large {
                compression: Compression::None,
                handle_key_only: false,
                claim_check: Some(crate::claim_check::Spec {
                    storage_uri: "noop:///".into(),
                    raw_value: false,
                }),
            }),
            ..Default::default()
        };
        let value = crate::canal::row_selected(
            &table,
            100,
            Some(&[json!(1), json!("x".repeat(10000)), json!(7)]),
            None,
            &config,
            1000,
            Some(&selector),
        )
        .unwrap();
        assert!(value.claim.is_none());
        let decoded: Value = serde_json::from_slice(&value.value).unwrap();
        assert_eq!(decoded["data"], json!([{"ID":"1"}]));
        assert_eq!(decoded["mysqlType"].as_object().unwrap().len(), 1);
    }
}
