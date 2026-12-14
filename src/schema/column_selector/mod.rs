//! Native MQ column selection. Table routing and partitioning retain the full row.
#[cfg(test)]
mod pinned_original_selector_tests;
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
mod tests;
