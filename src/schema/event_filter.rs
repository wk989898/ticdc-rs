//! Delivery filters. Source subscriptions and schema evolution always continue.
use crate::{
    cdcpb::event::Row,
    codec::{quote, Table},
    filter, integrity, sorter,
};
use anyhow::{ensure, Context, Result};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sqlx::{Column, MySqlConnection, Row as _, Type, TypeInfo};
use std::collections::HashMap;
#[path = "event_filter/local.rs"]
mod local;

fn null_default<'de, D: serde::Deserializer<'de>, T: Deserialize<'de> + Default>(
    d: D,
) -> std::result::Result<T, D::Error> {
    Ok(Option::<T>::deserialize(d)?.unwrap_or_default())
}
#[derive(Clone, Default, Debug, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Spec {
    pub case_sensitive: bool,
    #[serde(deserialize_with = "null_default")]
    pub ignore_txn_start_ts: Vec<u64>,
    #[serde(deserialize_with = "null_default")]
    pub event_filters: Vec<Rule>,
}
#[derive(Clone, Default, Debug, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Rule {
    #[serde(deserialize_with = "null_default")]
    pub matcher: Vec<String>,
    #[serde(deserialize_with = "null_default")]
    pub ignore_event: Vec<String>,
    #[serde(deserialize_with = "null_default")]
    pub ignore_sql: Vec<String>,
    #[serde(
        deserialize_with = "null_default",
        skip_serializing_if = "Vec::is_empty"
    )]
    pub ignore_update_only_columns: Vec<String>,
    pub ignore_insert_value_expr: String,
    pub ignore_update_old_value_expr: String,
    pub ignore_update_new_value_expr: String,
    pub ignore_delete_value_expr: String,
}
impl Spec {
    pub fn from_replica(replica: &Value) -> Result<Self> {
        Ok(Self {
            case_sensitive: replica["case_sensitive"].as_bool().unwrap_or(false),
            ignore_txn_start_ts: serde_json::from_value(
                replica["filter"]["ignore_txn_start_ts"]
                    .as_array()
                    .cloned()
                    .unwrap_or_default()
                    .into(),
            )?,
            event_filters: serde_json::from_value(
                replica["filter"]["event_filters"]
                    .as_array()
                    .cloned()
                    .unwrap_or_default()
                    .into(),
            )?,
        })
    }
    // Preserve the full persisted config. Only Kafka dispatchers enable this
    // rule, including when a feed is restored or its sink changes.
    pub(crate) fn for_sink(replica: &Value, uri: &str) -> Result<Self> {
        let mut spec = Self::from_replica(replica)?;
        if !crate::kafka::is_kafka(uri) {
            for rule in &mut spec.event_filters {
                rule.ignore_update_only_columns.clear();
            }
        }
        Ok(spec)
    }

    pub fn is_default(&self) -> bool {
        self.ignore_txn_start_ts.is_empty() && self.event_filters.is_empty()
    }
    pub fn compile(&self) -> Result<Engine> {
        let mut rules = Vec::new();
        for rule in &self.event_filters {
            let names = |case_sensitive| {
                filter::Spec {
                    rules: rule.matcher.clone(),
                    case_sensitive,
                }
                .compile_catalog()
            };
            for event in &rule.ignore_event {
                ensure!(
                    crate::preflight::EVENTS.contains(&event.as_str())
                        && !matches!(
                            event.as_str(),
                            "add foreign key"
                                | "drop foreign key"
                                | "add fulltext index"
                                | "create hybrid index"
                        ),
                    "invalid ignore event type: {event}"
                );
            }
            rules.push(Compiled {
                names: names(self.case_sensitive)?,
                // Reference newExprFilterRule does not wrap CaseInsensitive.
                expressions: names(true)?,
                query: if rule.ignore_sql.is_empty() {
                    None
                } else {
                    Some(regex::Regex::new(&format!(
                        "(?i){}",
                        rule.ignore_sql.join("|")
                    ))?)
                },
                rule: rule.clone(),
            });
        }
        Ok(Engine {
            tls: Default::default(),
            binding: Default::default(),
            spec: self.clone(),
            rules,
            source: None,
            validated_expressions: HashMap::new(),
        })
    }
}
struct Compiled {
    names: filter::Filter,
    expressions: filter::Filter,
    query: Option<regex::Regex>,
    rule: Rule,
}
pub struct Engine {
    pub(crate) tls: crate::tls::Transport,
    binding: crate::source_endpoints::Binding,
    pub spec: Spec,
    rules: Vec<Compiled>,
    source: Option<(MySqlConnection, Option<u64>)>,
    validated_expressions: HashMap<String, sqlparser::ast::Expr>,
}
impl Default for Engine {
    fn default() -> Self {
        Spec::default().compile().expect("empty event filter")
    }
}
// Match TiCDC v8.5.8 DDL filtering. Keep unknown ActionTypes unfiltered.
fn ddl_type(kind: u64) -> Option<(&'static str, bool)> {
    let name = match kind {
        1 => "create database",
        2 => "drop database",
        26 => "modify schema charset and collate",
        3 | 60 => "create table",
        4 => "drop table",
        11 => "truncate table",
        14 | 47 => "rename table",
        25 => "recover table",
        63 => "recover database",
        17 => "modify table comment",
        22 => "modify table charset and collate",
        21 => "create view",
        24 => "drop view",
        19 => "add table partition",
        20 => "drop table partition",
        23 => "truncate table partition",
        42 => "exchange table partition",
        64 => "reorganize table partition",
        71 => "alter table partitioning",
        72 => "remove table partitioning",
        5 | 37 => "add column",
        6 | 38 => "drop column",
        12 => "modify column",
        15 => "set default value",
        13 => "rebase auto id",
        32 => "add primary key",
        33 => "drop primary key",
        7 => "create index",
        8 => "drop index",
        18 => "rename index",
        41 => "alter index visibility",
        65 => "alter ttl info",
        67 => "alter ttl remove",
        61 => "multi schema change",
        9 => "add foreign key",
        10 => "drop foreign key",
        230 => "add fulltext index",
        231 => "create hybrid index",
        _ => return None,
    };
    Some((
        name,
        !matches!(kind, 1..=4 | 9..=11 | 21 | 24..=26 | 60 | 63 | 230 | 231),
    ))
}
fn event_matches(events: &[String], event: &str, ddl: bool, alter: bool) -> bool {
    events.iter().any(|e| {
        e == event
            || e == if ddl { "all ddl" } else { "all dml" }
            || ddl && alter && e == "alter table"
            || e == "create schema" && event == "create database"
            || e == "drop schema" && event == "drop database"
    })
}
fn name_matches(names: &filter::Filter, db: &str, table: &str) -> bool {
    if table.is_empty() {
        names.matches_schema(db)
    } else {
        names.matches(db, table)
    }
}
impl Engine {
    pub(crate) fn bind_source(&mut self, binding: crate::source_endpoints::Binding) {
        if self.binding != binding {
            self.source = None;
        }
        self.binding = binding;
    }
    pub fn ddl(&self, db: &str, table: &str, job: &Value) -> Result<bool> {
        // DROP jobs can carry one statement listing several objects. Match
        // each object separately, before applying any downstream routes.
        let query = match job["type"].as_u64() {
            Some(4) => format!("DROP TABLE {}.{}", quote(db), quote(table)),
            Some(24) => format!("DROP VIEW {}.{}", quote(db), quote(table)),
            _ => return self.ddl_query(db, table, job, job["query"].as_str().unwrap_or("")),
        };
        self.ddl_query(db, table, job, &query)
    }

    pub(crate) fn ddl_query(
        &self,
        db: &str,
        table: &str,
        job: &Value,
        query: &str,
    ) -> Result<bool> {
        if self
            .spec
            .ignore_txn_start_ts
            .contains(&job["start_ts"].as_u64().unwrap_or(0))
        {
            return Ok(true);
        }
        let Some((event, alter)) = job["type"].as_u64().and_then(ddl_type) else {
            return Ok(false);
        };
        let matching = self
            .rules
            .iter()
            .filter(|r| name_matches(&r.names, db, table))
            .collect::<Vec<_>>();
        ensure!(
            matching.is_empty() || !matches!(job["type"].as_u64(), Some(9 | 10 | 230 | 231)),
            "event type {event} not valid"
        );
        Ok(matching.iter().any(|r| {
            name_matches(&r.names, db, table)
                && (event_matches(&r.rule.ignore_event, event, true, alter)
                    || !query.is_empty() && r.query.as_ref().is_some_and(|q| q.is_match(query)))
        }))
    }
    /// Users may apply an ignored DDL on the target before its source job is
    /// observed. A startup comparison cannot reject this intentional interval.
    pub fn can_ignore_ddl(&self, table: &Table) -> bool {
        !self.spec.ignore_txn_start_ts.is_empty()
            || self.rules.iter().any(|r| {
                r.names.matches(&table.db, &table.name)
                    && (r.query.is_some()
                        || r.rule.ignore_event.iter().any(|event| {
                            !matches!(event.as_str(), "insert" | "update" | "delete" | "all dml")
                        }))
            })
    }
    /// Intentional row divergence disables full-source equality proofs at DDL.
    pub fn divergent(&self, table: &Table) -> bool {
        !self.spec.ignore_txn_start_ts.is_empty()
            || self.rules.iter().any(|r| {
                r.names.matches(&table.db, &table.name)
                    && (!r.rule.ignore_update_only_columns.is_empty()
                        || r.rule.ignore_event.iter().any(|e| {
                            matches!(e.as_str(), "insert" | "update" | "delete" | "all dml")
                        }))
                    || r.expressions.matches(&table.db, &table.name)
                        && [
                            &r.rule.ignore_insert_value_expr,
                            &r.rule.ignore_update_old_value_expr,
                            &r.rule.ignore_update_new_value_expr,
                            &r.rule.ignore_delete_value_expr,
                        ]
                        .iter()
                        .any(|e| !e.is_empty())
            })
    }
    fn type_ignored(&self, table: &Table, event: &str) -> bool {
        self.rules.iter().any(|r| {
            r.names.matches(&table.db, &table.name)
                && event_matches(&r.rule.ignore_event, event, false, false)
        })
    }
    fn expressions(&self, table: &Table, event: &str, old: bool) -> Vec<&str> {
        self.rules
            .iter()
            .filter(|r| r.expressions.matches(&table.db, &table.name))
            .map(|r| match (event, old) {
                ("insert", _) => &r.rule.ignore_insert_value_expr,
                ("delete", _) => &r.rule.ignore_delete_value_expr,
                ("update", true) => &r.rule.ignore_update_old_value_expr,
                _ => &r.rule.ignore_update_new_value_expr,
            })
            .filter(|e| !e.is_empty())
            .map(String::as_str)
            .collect()
    }
    pub async fn plan(
        &mut self,
        table: &Table,
        row: &Row,
        store: &mut sorter::Store,
        integrity: &integrity::Spec,
        upstream: &str,
        raw_changes: bool,
    ) -> Result<crate::delivery::Plan> {
        use crate::delivery::Plan;
        if let Some(plan) = store.delivery_plan(row).await? {
            return Plan::from_bits(plan);
        }
        let plan = self
            .calculate_plan(table, row, integrity, upstream, raw_changes)
            .await?;
        store.set_delivery_plan(row, plan.bits()).await?;
        Self::log_plan(table, row, plan);
        Ok(plan)
    }

    pub(crate) async fn plan_page(
        &mut self,
        rows: &[(&Table, &Row)],
        store: &mut sorter::Store,
        integrity: &integrity::Spec,
        upstream: &str,
        raw_changes: bool,
    ) -> Result<Vec<crate::delivery::Plan>> {
        use crate::delivery::Plan;
        let mut plans = Vec::with_capacity(rows.len());
        let mut uncached = Vec::new();
        for &(table, row) in rows {
            let plan = match store.delivery_plan(row).await? {
                Some(bits) => Plan::from_bits(bits)?,
                None => {
                    let plan = self
                        .calculate_plan(table, row, integrity, upstream, raw_changes)
                        .await?;
                    uncached.push((table, row, plan));
                    plan
                }
            };
            plans.push(plan);
        }
        if !uncached.is_empty() {
            let updates = uncached
                .iter()
                .map(|&(_, row, plan)| (row, plan.bits()))
                .collect::<Vec<_>>();
            store.set_delivery_plans(&updates).await?;
            for (table, row, plan) in uncached {
                Self::log_plan(table, row, plan);
            }
        }
        Ok(plans)
    }

    async fn calculate_plan(
        &mut self,
        table: &Table,
        row: &Row,
        integrity: &integrity::Spec,
        upstream: &str,
        raw_changes: bool,
    ) -> Result<crate::delivery::Plan> {
        use crate::delivery::Plan;
        let ignored = self.spec.ignore_txn_start_ts.contains(&row.start_ts)
            || self.type_ignored(
                table,
                if row.op_type == 2 {
                    "delete"
                } else if row.old_value.is_empty() {
                    "insert"
                } else {
                    "update"
                },
            );
        let plan = if ignored || row.old_value.is_empty() && row.value.is_empty() {
            Plan::SKIP
        } else if !raw_changes && table.unique_changed(row)? {
            log::debug!(
                "split update event startTs={} commitTs={} table={}",
                row.start_ts,
                row.commit_ts,
                table.qualified
            );
            let delete = Plan::part(row, false);
            let insert = Plan::part(row, true);
            Plan::split(
                !self.ignore(table, &delete, integrity, upstream).await?,
                !self.ignore(table, &insert, integrity, upstream).await?,
            )
        } else if self.ignore(table, row, integrity, upstream).await? {
            Plan::SKIP
        } else {
            Plan::ORIGINAL
        };
        Ok(plan)
    }

    fn log_plan(table: &Table, row: &Row, plan: crate::delivery::Plan) {
        if crate::logging::scenario_diagnostics() {
            log::debug!(
                "row delivery plan cached commit_ts={} table={} mask={}",
                row.commit_ts,
                table.qualified,
                plan.bits()
            );
        }
    }
    async fn ignore(
        &mut self,
        table: &Table,
        row: &Row,
        integrity: &integrity::Spec,
        upstream: &str,
    ) -> Result<bool> {
        let event = if row.op_type == 2 {
            "delete"
        } else if row.old_value.is_empty() {
            "insert"
        } else {
            "update"
        };
        let mut ignored = self.spec.ignore_txn_start_ts.contains(&row.start_ts)
            || self.type_ignored(table, event);
        if !ignored {
            integrity.check(table, row)?;
            if event == "update" {
                for rule in &self.rules {
                    let columns = &rule.rule.ignore_update_only_columns;
                    if columns.is_empty() || !rule.names.matches(&table.db, &table.name) {
                        continue;
                    }
                    let ignored_column = |col: &crate::codec::Column| {
                        !col.virtual_generated()
                            && columns.iter().any(|name| {
                                if self.spec.case_sensitive {
                                    name == &col.name
                                } else {
                                    name.eq_ignore_ascii_case(&col.name)
                                }
                            })
                    };
                    if table.columns.iter().any(ignored_column)
                        && !table.changed_outside_filter(row, ignored_column)?
                    {
                        return Ok(true);
                    }
                }
            }
            let mut images = [None, None];
            for rule in self
                .rules
                .iter()
                .filter(|rule| rule.expressions.matches(&table.db, &table.name))
            {
                let rule = &rule.rule;
                let expressions: &[(bool, &str)] = match event {
                    "insert" => &[(false, &rule.ignore_insert_value_expr)],
                    "delete" => &[(true, &rule.ignore_delete_value_expr)],
                    _ => &[
                        (true, &rule.ignore_update_old_value_expr),
                        (false, &rule.ignore_update_new_value_expr),
                    ],
                };
                // TiCDC evaluates both sides of an UPDATE before ORing the result,
                // then stops at the first matching rule.
                for &(_, expression) in expressions.iter().filter(|(_, e)| !e.is_empty()) {
                    if !self.validated_expressions.contains_key(expression) {
                        self.validated_expressions
                            .insert(expression.to_owned(), validate_expression(expression)?);
                    }
                }
                let mut matched = false;
                for &(old, expression) in expressions.iter().filter(|(_, e)| !e.is_empty()) {
                    let image = images[usize::from(old)].get_or_insert_with(|| {
                        let raw = if old { &row.old_value } else { &row.value };
                        table.wire_values(&row.key, raw).ok()
                    });
                    if let Some(decision) = image.as_deref().and_then(|v| {
                        local::matches(table, v, &self.validated_expressions[expression])
                    }) {
                        matched |= decision;
                        continue;
                    }
                    if self.source.is_none() {
                        let mut source = self.binding.connect(&self.tls, upstream).await?;
                        crate::configure_session(&mut source).await?;
                        self.source = Some((source, None));
                    }
                    let ts = row
                        .commit_ts
                        .checked_sub(u64::from(old))
                        .context("invalid row TSO")?;
                    let predicate = record_predicate(table, row, old)?;
                    let result = async {
                        let (source, snapshot) = self.source.as_mut().unwrap();
                        if *snapshot != Some(ts) {
                            sqlx::query("SET SESSION tidb_snapshot=?")
                                .bind(ts.to_string())
                                .execute(&mut *source)
                                .await?;
                            *snapshot = Some(ts);
                        }
                        evaluate(
                            source,
                            expression,
                            &format!("{}{predicate}", table.qualified),
                        )
                        .await
                    }
                    .await;
                    match result {
                        Ok(decision) => matched |= decision,
                        Err(error) => {
                            self.source = None;
                            return Err(error);
                        }
                    }
                }
                if matched {
                    ignored = true;
                    break;
                }
            }
        }
        Ok(ignored)
    }
    /// The caller owns a connection already pinned to the baseline TSO.
    pub async fn snapshot(
        &self,
        source: &mut MySqlConnection,
        table: &Table,
        from: &str,
    ) -> Result<bool> {
        if self.type_ignored(table, "insert") {
            return Ok(true);
        }
        for expression in self.expressions(table, "insert", false) {
            validate_expression(expression)?;
            if evaluate(source, expression, from).await? {
                return Ok(true);
            }
        }
        Ok(false)
    }
}
pub(crate) fn record_predicate(table: &Table, row: &Row, old: bool) -> Result<String> {
    ensure!(
        table.matches_key(&row.key),
        "event filter row is outside source table"
    );
    let predicate = if !table.integer && !table.common {
        ensure!(row.key.len() == 19, "invalid hidden row handle");
        let handle = (u64::from_be_bytes(row.key[11..].try_into()?) ^ (1 << 63)) as i64;
        format!("_tidb_rowid={handle}")
    } else {
        table.predicate(
            &table.key_values(&row.key, if old { &row.old_value } else { &row.value })?,
        )?
    };
    let partition = if table.partition.is_some() {
        let physical = (u64::from_be_bytes(row.key[1..9].try_into()?) ^ (1 << 63)) as i64;
        let schema: Value = serde_json::from_str(&table.fingerprint)?;
        let name = schema["partition"]["definitions"]
            .as_array()
            .context("missing partitions")?
            .iter()
            .find(|p| p["id"].as_i64() == Some(physical))
            .context("missing filtered partition")?["name"]["O"]
            .as_str()
            .context("missing partition name")?;
        format!(" PARTITION({})", quote(name))
    } else {
        String::new()
    };
    Ok(format!("{partition} WHERE {predicate}"))
}
fn validate_expression(expression: &str) -> Result<sqlparser::ast::Expr> {
    let parsed = crate::expression::parse(expression).map_err(|error| {
        crate::ddl::Fatal(format!(
            "[CDC:ErrInvalidFilterExpression]invalid event filter expression {expression}: {error}"
        ))
    })?;
    Ok(parsed)
}
async fn evaluate(source: &mut MySqlConnection, expression: &str, from: &str) -> Result<bool> {
    let row = sqlx::query(&format!("SELECT ({expression}) FROM {from}"))
        .fetch_optional(&mut *source).await.map_err(|error| {
            if let Some(db) = error.as_database_error().and_then(|e| e.try_downcast_ref::<sqlx::mysql::MySqlDatabaseError>()) {
                let code = match db.number() { 1054 => Some("CDC:ErrExpressionColumnNotFound"), 1064 | 1305 => Some("CDC:ErrInvalidFilterExpression"), _ => None };
                if let Some(code) = code { return crate::ddl::Fatal(format!("[{code}]{error}; expression={expression}")).into(); }
            }
            anyhow::Error::from(error).context(format!("[CDC:ErrFailedToFilterDML]evaluate event filter at protected source snapshot: {from}"))
        })?.context("event filter snapshot did not contain its event row")?;
    let info = row.column(0).type_info();
    // Native skipDMLByExpression tests Datum.GetInt64()==1; it does not
    // coerce strings, DECIMAL, NULL or temporal values to a SQL boolean.
    if info.name() == "BIT" {
        return Ok(false);
    }
    if <i64 as Type<sqlx::MySql>>::compatible(info) {
        return Ok(row.try_get::<Option<i64>, _>(0)? == Some(1));
    }
    if <u64 as Type<sqlx::MySql>>::compatible(info) {
        return Ok(row.try_get::<Option<u64>, _>(0)? == Some(1));
    }
    match info.name() {
        "FLOAT" | "DOUBLE" => Ok(row
            .try_get::<Option<f64>, _>(0)?
            .is_some_and(|v| v.to_bits() == 1)),
        "JSON" => {
            let text = row.try_get_unchecked::<Option<String>, _>(0)?;
            Ok(text
                .map(|text| serde_json::from_str::<Value>(&text))
                .transpose()?
                .is_some_and(|v| v.is_object()))
        }
        "ENUM" | "SET" => {
            let value: Option<u64> = sqlx::query_scalar(&format!(
                "SELECT CAST(({expression}) AS UNSIGNED) FROM {from}"
            ))
            .fetch_one(source)
            .await?;
            Ok(value == Some(1))
        }
        _ => Ok(false),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    #[test]
    fn all_native_action_bytes_and_config_errors() {
        let fixture: Value = serde_json::from_str(include_str!(
            "../../tests/fixtures/event-filter-native.json"
        ))
        .unwrap();
        assert_eq!(fixture["checks"].as_array().unwrap().len(), 10500);
        for check in fixture["checks"].as_array().unwrap() {
            let spec = Spec {
                event_filters: vec![Rule {
                    matcher: vec!["d.t".into()],
                    ignore_event: vec![check["event"].as_str().unwrap().into()],
                    ..Default::default()
                }],
                ..Default::default()
            };
            let result = spec.compile();
            if check.get("config_error").is_some() {
                assert!(result.is_err(), "{check}");
                continue;
            }
            let engine = result.unwrap();
            let ignored = engine.ddl(
                "d",
                "t",
                &json!({"type":check["kind"],"start_ts":101,"query":"ALTER TABLE t COMMENT='x'"}),
            );
            if check.get("error").is_some() {
                assert!(ignored.is_err(), "{check}");
            } else {
                // The pinned fixture predates ActionRecoverSchema in TiCDC's
                // DDL allowlist. Its generic DDL rule now includes this action.
                let expected = check["ignored"].as_bool().unwrap()
                    || (check["kind"] == 63 && check["event"] == "all ddl");
                assert_eq!(ignored.unwrap(), expected, "{check}");
            }
        }
    }

    #[test]
    fn flashback_database_is_a_schema_event() {
        for (event, ignored) in [
            ("all ddl", true),
            ("recover database", true),
            ("recover table", false),
            ("alter table", false),
        ] {
            let engine = Spec {
                event_filters: vec![Rule {
                    matcher: vec!["d.*".into()],
                    ignore_event: vec![event.into()],
                    ..Default::default()
                }],
                ..Default::default()
            }
            .compile()
            .unwrap();
            let job = json!({"type":63,"query":"FLASHBACK DATABASE d"});
            assert_eq!(engine.ddl("d", "", &job).unwrap(), ignored, "{event}");
            assert!(!engine.ddl("other", "", &job).unwrap());
        }
    }
    #[test]
    fn rule_scope_query_txn_and_expression_case() {
        let spec = Spec {
            ignore_txn_start_ts: vec![7],
            event_filters: vec![Rule {
                matcher: vec!["D.T*".into(), "!D.T2".into()],
                ignore_event: vec!["update".into()],
                ignore_sql: vec!["^alter.*comment".into()],
                ignore_insert_value_expr: "id=2".into(),
                ..Default::default()
            }],
            ..Default::default()
        };
        let engine = spec.compile().unwrap();
        let mut table = Table::absent("d", "t1");
        assert!(engine.type_ignored(&table, "update"));
        assert!(!engine.type_ignored(&table, "insert"));
        assert!(engine.expressions(&table, "insert", false).is_empty());
        table.db = "D".into();
        table.name = "T1".into();
        assert_eq!(engine.expressions(&table, "insert", false), vec!["id=2"]);
        assert!(engine
            .ddl(
                "d",
                "t1",
                &json!({"type":17,"query":"ALTER TABLE t COMMENT='z'"})
            )
            .unwrap());
        assert!(!engine
            .ddl(
                "d",
                "t2",
                &json!({"type":17,"query":"ALTER TABLE t COMMENT='z'"})
            )
            .unwrap());
        assert!(engine
            .ddl("other", "table", &json!({"type":3,"start_ts":7}))
            .unwrap());
        assert!(!engine
            .ddl(
                "d",
                "t1",
                &json!({"type":255,"query":"ALTER TABLE t COMMENT='z'"})
            )
            .unwrap());
    }
}

#[cfg(test)]
mod sorter_tests {
    use super::*;
    #[tokio::test]
    async fn native_raw_type_gate_and_partial_split_masks_share_one_cached_plan() {
        let cases: Vec<Value> = serde_json::from_str(include_str!(
            "../../tests/fixtures/delivery-filter-native.json"
        ))
        .unwrap();
        assert_eq!(cases.len(), 640);
        let root = std::env::temp_dir().join(format!("ticdc-row-plan-{}", uuid::Uuid::new_v4()));
        let mut store = sorter::Store::open(&root, "plans", Default::default(), Default::default())
            .await
            .unwrap();
        let bytes = |s: &str| {
            (0..s.len())
                .step_by(2)
                .map(|i| u8::from_str_radix(&s[i..i + 2], 16).unwrap())
                .collect::<Vec<_>>()
        };
        let mut checked = 0;
        for (index, case) in cases.iter().enumerate() {
            let spec: Spec = serde_json::from_value(case["spec"].clone()).unwrap();
            let table = Table::from_value(&case["table_info"], "test", "items").unwrap();
            let mut engine = spec.compile().unwrap();
            let early = case["txn_ignored"] == true || engine.type_ignored(&table, "update");
            // Exercise every successful native plan with no reachable SQL
            // source, including old/new UPDATE images and split DELETE/INSERT.
            if case.get("error").is_some() {
                assert!(!early);
                continue;
            }
            let mut row = Row {
                op_type: 1,
                start_ts: 10,
                commit_ts: index as u64 + 100,
                key: bytes(case["key"].as_str().unwrap()),
                old_value: bytes(case["old"].as_str().unwrap()),
                value: bytes(case["new"].as_str().unwrap()),
                ..Default::default()
            };
            if early {
                row.value = vec![255];
            } // A raw type gate must precede decoding.
            store.committed(&row).await.unwrap();
            let raw = case["raw_changes"].as_bool().unwrap();
            let plan = engine
                .plan(
                    &table,
                    &row,
                    &mut store,
                    &Default::default(),
                    "mysql://root@127.0.0.1:1",
                    raw,
                )
                .await
                .unwrap();
            assert_eq!(
                u64::from(plan.bits()),
                case["plan"].as_u64().unwrap(),
                "{case}"
            );
            assert_eq!(
                engine
                    .plan(
                        &table,
                        &row,
                        &mut store,
                        &Default::default(),
                        "mysql://root@127.0.0.1:1",
                        raw
                    )
                    .await
                    .unwrap(),
                plan
            );
            checked += 1;
        }
        assert_eq!(checked, 619);
        drop(store);
        std::fs::remove_dir_all(root).unwrap();
    }
    #[tokio::test]
    async fn decisions_share_both_sql_phases_and_are_removed_with_rows() {
        let root =
            std::env::temp_dir().join(format!("ticdc-event-filter-{}", uuid::Uuid::new_v4()));
        let mut store =
            sorter::Store::open(&root, "filter", Default::default(), Default::default())
                .await
                .unwrap();
        let row = Row {
            commit_ts: 10,
            start_ts: 2,
            key: vec![1],
            value: vec![2],
            ..Default::default()
        };
        store.committed(&row).await.unwrap();
        assert_eq!(store.delivery_plan(&row).await.unwrap(), None);
        store.set_delivery_plan(&row, 6).await.unwrap();
        assert_eq!(store.delivery_plan(&row).await.unwrap(), Some(6));
        store.committed(&row).await.unwrap();
        assert_eq!(store.delivery_plan(&row).await.unwrap(), Some(6));
        store.set_delivery_plan(&row, 0).await.unwrap();
        assert_eq!(store.delivery_plan(&row).await.unwrap(), Some(0));
        let mut changed = row.clone();
        changed.old_value = vec![3];
        store.committed(&changed).await.unwrap();
        assert_eq!(store.delivery_plan(&changed).await.unwrap(), None);
        drop(store);
        std::fs::remove_dir_all(root).unwrap();
    }
}

#[cfg(test)]
mod rfc_tests {
    use super::*;
    #[test]
    fn filter_expression_serialized_rfc() {
        let error = validate_expression("a >").unwrap_err();
        assert!(error
            .to_string()
            .starts_with("[CDC:ErrInvalidFilterExpression]"));
        assert!(error.is::<crate::ddl::Fatal>());
        assert!(crate::retry::terminal(&error));
    }
}

#[cfg(test)]
#[tokio::test]
async fn only_kafka_skips_updates_and_unique_inputs_always_survive() {
    use serde_json::json;
    let cases: Vec<Value> = serde_json::from_str(include_str!(
        "../../tests/fixtures/delivery-filter-native.json"
    ))
    .unwrap();
    let base = cases[0]["table_info"].clone();
    let bytes = |s: &str| hex::decode(s).unwrap();
    let row = Row {
        op_type: 1,
        start_ts: 10,
        commit_ts: 20,
        key: bytes(cases[0]["key"].as_str().unwrap()),
        old_value: bytes("80000100000002010001"),
        value: bytes("80000100000002010000"),
        ..Default::default()
    };
    for kind in ["direct", "ordinary", "virtual", "partial"] {
        let mut meta = base.clone();
        let mut col = meta["cols"][1].clone();
        col["id"] = json!(3);
        col["name"] = json!({"O":"v","L":"v"});
        col["offset"] = json!(2);
        col["type"]["Flag"] = json!(4);
        if kind == "virtual" {
            col["generated_expr_string"] = json!("u + 1");
            col["dependences"] = json!({"u":{}});
        }
        if kind != "direct" {
            meta["cols"].as_array_mut().unwrap().push(col);
            meta["index_info"][0]["idx_cols"][0] =
                json!({"name":{"O":"v","L":"v"},"length":-1,"offset":2});
        }
        if kind == "partial" {
            meta["index_info"][0]["partial_condition_expr_string"] = json!("u = 1");
            meta["index_info"][0]["affect_column"] =
                json!([{"name":{"O":"u","L":"u"},"length":-1,"offset":1}]);
        }
        let table = Table::from_value(&meta, "test", "items").unwrap();
        let replica = json!({"filter":{"event_filters":[{"matcher":["test.items"],"ignore_update_only_columns":["u"]}]}});
        for uri in [
            "kafka://host/topic",
            "mysql://host/",
            "pulsar://host/topic",
            "file:///tmp/data",
        ] {
            let mut engine = Spec::for_sink(&replica, uri).unwrap().compile().unwrap();
            for raw in [true, false] {
                let plan = engine
                    .calculate_plan(&table, &row, &Default::default(), "", raw)
                    .await
                    .unwrap();
                let expected = match (kind, raw) {
                    ("direct", false) => crate::delivery::Plan::split(true, true),
                    ("ordinary", _) if crate::kafka::is_kafka(uri) => crate::delivery::Plan::SKIP,
                    _ => crate::delivery::Plan::ORIGINAL,
                };
                assert_eq!(plan, expected, "{kind} {uri} raw={raw}");
            }
        }
    }
}
