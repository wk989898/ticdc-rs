//! Logical table-name routing. Source names and physical TiKV IDs remain owned
//! by the catalog; target names are used only by sink statements and redo.
use crate::filter::{Filter, Spec as FilterSpec};
use anyhow::Context as _;
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};

mod ddl;

#[derive(Clone, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Name {
    pub schema: String,
    pub table: String,
}
impl Name {
    pub fn new(schema: &str, table: &str) -> Self {
        Self {
            schema: schema.into(),
            table: table.into(),
        }
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub(crate) struct RuleSpec {
    pub matcher: Vec<String>,
    #[serde(rename = "target-schema")]
    pub target_schema: String,
    #[serde(rename = "target-table")]
    pub target_table: String,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub(crate) struct Spec {
    pub case_sensitive: bool,
    pub rules: Vec<RuleSpec>,
}
impl Spec {
    pub fn from_replica(replica: &serde_json::Value) -> anyhow::Result<Self> {
        let mut rules: Vec<RuleSpec> = replica["sink"]["dispatchers"]
            .as_array()
            .map(|rules| serde_json::from_value(serde_json::Value::Array(rules.clone())))
            .transpose()?
            .unwrap_or_default();
        rules.retain(|r| !r.target_schema.is_empty() || !r.target_table.is_empty());
        let spec = Self {
            case_sensitive: !rules.is_empty()
                && replica["case_sensitive"].as_bool().unwrap_or(false),
            rules,
        };
        spec.compile()?;
        Ok(spec)
    }
    pub fn is_empty(&self) -> bool {
        self.rules.is_empty()
    }
    pub fn compile(&self) -> Result<Router> {
        Router::compile(&self.rules, self.case_sensitive)
    }
}

#[derive(Debug)]
pub(crate) struct Error {
    pub code: &'static str,
    pub message: String,
}
impl Error {
    pub fn native_code(&self) -> &'static str {
        match self.code {
            "ErrInvalidTableRoutingRule" => "CDC:ErrInvalidTableRoutingRule",
            "ErrTableRoutingFailed" => "CDC:ErrTableRoutingFailed",
            "ErrTableRouteConflict" => "CDC:ErrTableRouteConflict",
            _ => "CDC:ErrRustWorkerFailed",
        }
    }
}
impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "[CDC:{}]{}", self.code, self.message)
    }
}
impl std::error::Error for Error {}
type Result<T> = std::result::Result<T, Error>;

struct Rule {
    matcher: Filter,
    spec: RuleSpec,
}
pub(crate) struct Router(Vec<Rule>);
impl Router {
    pub fn rewrite_view_select(&self, query: &str, schema: &str) -> Result<String> {
        ddl::rewrite_select(self, query, schema)
    }
    pub fn rewrite_ddl(&self, query: &str, schema: &str, kind: u64) -> Result<String> {
        if !self.0.is_empty() && matches!(kind, 230 | 231) {
            return Err(Error {
                code: "ErrTableRoutingFailed",
                message: format!("table routing does not support ddl type {kind}, query: {query}"),
            });
        }
        ddl::rewrite(self, query, schema)
    }
    pub fn project_table(&self, table: &mut crate::codec::Table) -> anyhow::Result<()> {
        if self.0.is_empty() {
            return Ok(());
        }
        let target = self.route(&table.db, &table.name)?;
        let schema: serde_json::Value = serde_json::from_str(&table.fingerprint)?;
        let mut keys = schema["fk_info"].clone();
        if let Some(keys) = keys.as_array_mut() {
            for key in keys {
                let db = key["ref_schema"]["O"]
                    .as_str()
                    .context("missing FK reference schema")?;
                let db = if db.is_empty() { &table.db } else { db };
                let name = key["ref_table"]["O"]
                    .as_str()
                    .context("missing FK reference table")?;
                let target = self.route(db, name)?;
                if target.schema != db || target.table != name {
                    key["ref_schema"] = serde_json::json!({"O":target.schema,"L":crate::filter::go_lowercase(&target.schema)});
                    key["ref_table"] = serde_json::json!({"O":target.table,"L":crate::filter::go_lowercase(&target.table)});
                }
            }
        }
        table.set_target(target)?;
        table.set_target_fks((keys != schema["fk_info"]).then_some(keys))
    }
    pub fn compile(rules: &[RuleSpec], case_sensitive: bool) -> Result<Self> {
        rules
            .iter()
            // Topic/partition-only rules do not participate in table routing,
            // even if their matchers would be invalid for table routing.
            .filter(|r| !r.target_schema.is_empty() || !r.target_table.is_empty())
            .map(|spec| {
                let matcher = FilterSpec {
                    rules: spec.matcher.clone(),
                    case_sensitive,
                }
                .compile_catalog()
                .map_err(|e| Error {
                    code: "ErrInvalidTableRoutingRule",
                    message: e.to_string(),
                })?;
                Ok(Rule {
                    matcher,
                    spec: spec.clone(),
                })
            })
            .collect::<Result<Vec<_>>>()
            .map(Self)
    }

    pub fn route(&self, schema: &str, table: &str) -> Result<Name> {
        if schema.is_empty() {
            return Ok(Name::new(schema, table));
        }
        let mut matched: Option<(&Rule, String)> = None;
        for rule in &self.0 {
            if table.is_empty() {
                if !rule.matcher.matches_schema_rule(schema) {
                    continue;
                }
                let target = substitute(&rule.spec.target_schema, schema, "", schema);
                if let Some((_, previous)) = &matched {
                    if previous != &target {
                        return Err(Error { code: "ErrTableRoutingFailed", message: format!(
                            "ambiguous schema routing for schema {schema}: target schema {target} conflicts with {previous}") });
                    }
                } else {
                    matched = Some((rule, target));
                }
            } else if rule.matcher.matches_rule(schema, table) {
                return Ok(Name {
                    schema: substitute(&rule.spec.target_schema, schema, table, schema),
                    table: substitute(&rule.spec.target_table, schema, table, table),
                });
            }
        }
        Ok(Name {
            schema: matched.map_or_else(|| schema.into(), |(_, target)| target),
            table: table.into(),
        })
    }
}

fn substitute(expression: &str, schema: &str, table: &str, default: &str) -> String {
    if expression.is_empty() {
        default.into()
    } else {
        expression
            .replace("{schema}", schema)
            .replace("{table}", table)
    }
}

/// Validate the complete ordered transition before mutating either index.
/// Logical source names, rather than partition IDs, own target names.
#[derive(Default)]
pub(crate) struct Registry {
    target_to_source: HashMap<Name, Name>,
    source_to_target: HashMap<Name, Name>,
}
impl Registry {
    pub fn transition(
        &mut self,
        removes: &[Name],
        adds: &[(Name, Name)],
        mutate: bool,
    ) -> Result<()> {
        let remove_set: HashSet<_> = removes.iter().collect();
        let mut added = HashMap::new();
        for (source, target) in adds {
            let existing = self
                .target_to_source
                .get(target)
                .filter(|previous| *previous != source && !remove_set.contains(previous))
                .or_else(|| {
                    added
                        .get(target)
                        .copied()
                        .filter(|previous| *previous != source)
                });
            if let Some(previous) = existing {
                return Err(Error { code: "ErrTableRouteConflict", message: format!(
                    "table route conflict: target `{}`.`{}` is mapped by both source `{}`.`{}` and source `{}`.`{}`",
                    target.schema, target.table, previous.schema, previous.table, source.schema, source.table) });
            }
            added.insert(target, source);
        }
        if mutate {
            for source in removes {
                if let Some(target) = self.source_to_target.remove(source) {
                    self.target_to_source.remove(&target);
                }
            }
            for (source, target) in adds {
                self.target_to_source.insert(target.clone(), source.clone());
                self.source_to_target.insert(source.clone(), target.clone());
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod original_router_tests;
