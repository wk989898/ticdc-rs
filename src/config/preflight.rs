//! v8.5.8 table catalog / eligibility contract. This is metadata classification,
//! not row-decoder capability validation or a connection test for a sink.
use crate::{filter, metadata::Snapshot, source::Pd};
use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(Default, Deserialize)]
pub(crate) struct Request {
    start_ts: Option<u64>,
    replica_config: Option<Replica>,
    #[serde(rename = "sink_uri")]
    _sink_uri: Option<String>,
    #[serde(rename = "changefeed_id")]
    _changefeed_id: Option<String>,
    #[serde(rename = "target_ts")]
    _target_ts: Option<u64>,
    #[serde(rename = "keyspace")]
    _keyspace: Option<String>,
    #[serde(rename = "pd_addrs")]
    _pd_addrs: Option<Vec<String>>,
    #[serde(rename = "ca_path")]
    _ca_path: Option<String>,
    #[serde(rename = "cert_path")]
    _cert_path: Option<String>,
    #[serde(rename = "key_path")]
    _key_path: Option<String>,
}
#[derive(Default, Deserialize)]
struct Replica {
    case_sensitive: Option<bool>,
    filter: Option<TableFilter>,
    // VerifyTables deliberately calls IsEligible(false), even with this flag.
    #[serde(rename = "force_replicate")]
    _force_replicate: Option<bool>,
}
#[derive(Default, Deserialize)]
struct TableFilter {
    rules: Option<Vec<String>>,
    #[serde(rename = "ignore_txn_start_ts")]
    _ignore_txn_start_ts: Option<Vec<u64>>,
    event_filters: Option<Vec<EventFilter>>,
}

#[derive(Default, Deserialize)]
struct EventFilter {
    matcher: Option<Vec<String>>,
    ignore_event: Option<Vec<String>>,
    ignore_sql: Option<Vec<String>>,
    #[serde(rename = "ignore_insert_value_expr")]
    _insert: Option<String>,
    #[serde(rename = "ignore_update_new_value_expr")]
    _update_new: Option<String>,
    #[serde(rename = "ignore_update_old_value_expr")]
    _update_old: Option<String>,
    #[serde(rename = "ignore_delete_value_expr")]
    _delete: Option<String>,
}
// pkg/filter.SupportedEventTypes + ddlWhiteListMap at the pinned v8.5.8.
pub(crate) const EVENTS: &[&str] = &[
    "add column",
    "add foreign key",
    "add fulltext index",
    "add primary key",
    "add table partition",
    "all ddl",
    "all dml",
    "alter index visibility",
    "alter table",
    "alter table partitioning",
    "alter ttl info",
    "alter ttl remove",
    "create database",
    "create hybrid index",
    "create index",
    "create schema",
    "create table",
    "create view",
    "delete",
    "drop column",
    "drop database",
    "drop foreign key",
    "drop index",
    "drop primary key",
    "drop schema",
    "drop table",
    "drop table partition",
    "drop view",
    "exchange table partition",
    "insert",
    "modify column",
    "modify schema charset and collate",
    "modify table charset and collate",
    "modify table comment",
    "multi schema change",
    "rebase auto id",
    "recover database",
    "recover table",
    "remove table partitioning",
    "rename index",
    "rename table",
    "reorganize table partition",
    "set default value",
    "truncate table",
    "truncate table partition",
    "update",
];

impl Request {
    pub fn filter(&self) -> std::result::Result<filter::Filter, FilterError> {
        let replica = self.replica_config.as_ref();
        let filter = replica.and_then(|r| r.filter.as_ref());
        let case_sensitive = replica.and_then(|r| r.case_sensitive).unwrap_or(false);
        let rules = filter
            .and_then(|f| f.rules.as_ref())
            .filter(|r| !r.is_empty())
            .cloned()
            .unwrap_or_else(|| vec!["*.*".into()]);
        let compiled = filter::Spec {
            rules,
            case_sensitive,
        }
        .compile_catalog()
        .map_err(FilterError::rule)?;
        let events = filter
            .and_then(|f| f.event_filters.as_ref())
            .into_iter()
            .flatten();
        // Native NewFilter builds all expression matchers before SQL event
        // filters, so a later malformed matcher precedes an earlier bad event.
        for event in events.clone() {
            if let Some(matcher) = event.matcher.as_ref().filter(|m| !m.is_empty()) {
                filter::Spec {
                    rules: matcher.clone(),
                    case_sensitive,
                }
                .compile_catalog()
                .map_err(FilterError::rule)?;
            }
        }
        for event in events {
            for kind in event.ignore_event.iter().flatten() {
                if !EVENTS.contains(&kind.as_str()) {
                    return Err(FilterError {
                        code: "CDC:ErrInvalidIgnoreEventType",
                        message: format!("invalid ignore event type: '{kind}'"),
                    });
                }
            }
            if let Some(patterns) = &event.ignore_sql {
                regex::Regex::new(&format!("(?i){}", patterns.join("|")))
                    .map_err(FilterError::rule)?;
            }
            // Native newExprFilter stores expressions lazily; this catalog API
            // does not validate or evaluate row expressions either.
        }
        Ok(compiled)
    }
}

#[derive(Debug)]
pub(crate) struct FilterError {
    pub code: &'static str,
    message: String,
}
impl FilterError {
    fn rule(error: impl std::fmt::Display) -> Self {
        Self {
            code: "CDC:ErrFilterRuleInvalid",
            message: error.to_string(),
        }
    }
}
impl std::fmt::Display for FilterError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "[{}]{}", self.code, self.message)
    }
}
impl std::error::Error for FilterError {}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize)]
pub(crate) struct TableName {
    database_name: String,
    table_name: String,
    table_id: i64,
    is_partition: bool,
}
#[derive(Default, Serialize)]
pub(crate) struct Tables {
    #[serde(skip_serializing_if = "Vec::is_empty")]
    ineligible_tables: Vec<TableName>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    eligible_tables: Vec<TableName>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    all_tables: Vec<TableName>,
}

pub(crate) fn eligible(table: &Value) -> bool {
    if !table["view"].is_null() {
        return true;
    }
    let columns = table["cols"]
        .as_array()
        .map(Vec::as_slice)
        .unwrap_or_default();
    if table["pk_is_handle"] == true {
        return columns
            .iter()
            .any(|c| c["type"]["Flag"].as_u64().unwrap_or(0) & 2 != 0);
    }
    table["index_info"]
        .as_array()
        .into_iter()
        .flatten()
        .any(|index| {
            if index["is_primary"] == true {
                return true;
            }
            index["is_unique"] == true
                && index["idx_cols"].as_array().is_some_and(|keys| {
                    !keys.is_empty()
                        && keys.iter().all(|key| {
                            key["offset"]
                                .as_u64()
                                .and_then(|i| columns.get(i as usize))
                                .is_some_and(|col| {
                                    col["hidden"] != true
                                        && col["type"]["Flag"].as_u64().unwrap_or(0) & 1 != 0
                                })
                        })
                })
        })
}

fn append_batch(
    result: &mut Tables,
    db: &str,
    tables: &[Value],
    filter: &filter::Filter,
) -> Result<()> {
    let mut all = Vec::with_capacity(tables.len());
    let mut selected = false;
    for table in tables {
        let name = table["name"]["O"]
            .as_str()
            .context("missing metadata table name")?;
        let item = TableName {
            database_name: db.into(),
            table_name: name.into(),
            table_id: table["id"].as_i64().context("missing metadata table ID")?,
            is_partition: table["partition"]["enable"] == true,
        };
        all.push(item.clone());
        if !filter.matches_rule(db, name) || !table["sequence"].is_null() {
            continue;
        }
        selected = true;
        if eligible(table) {
            result.eligible_tables.push(item);
        } else {
            result.ineligible_tables.push(item);
        }
    }
    // Preserve v8.5.8 tableVerifier.appendResults' 1024-table batch behavior:
    // all_tables is appended only if the batch selected a non-sequence table.
    if selected {
        result.all_tables.extend(all);
    }
    Ok(())
}

pub(crate) struct Catalog {
    pub tables: Tables,
    pub selected: Vec<(String, Value)>,
    pub databases: Vec<Value>,
}
/// Load the physical DDL trigger from the same TiKV keyspace as the source.
/// System tables are deliberately excluded by the user table filter.
pub(crate) async fn ddl_job_table(mut pd: Pd) -> Result<crate::codec::Table> {
    let (physical, logical) = pd.tso().await?;
    let mut snapshot = Snapshot::open(pd, ((physical as u64) << 18) | logical as u64).await?;
    for (_, bytes) in snapshot.hash(b"DBs").await? {
        let database: Value = serde_json::from_slice(&bytes)?;
        if database["db_name"]["L"] != "mysql" {
            continue;
        }
        let id = database["id"]
            .as_i64()
            .context("mysql database has no ID")?;
        for (field, bytes) in snapshot.hash(format!("DB:{id}").as_bytes()).await? {
            if !field.starts_with(b"Table") {
                continue;
            }
            let table: Value = serde_json::from_slice(&bytes)?;
            if table["name"]["L"] == "tidb_ddl_job" {
                return crate::codec::Table::from_value(&table, "mysql", "tidb_ddl_job");
            }
        }
        break;
    }
    anyhow::bail!("mysql.tidb_ddl_job is missing from TiKV source metadata")
}

pub(crate) async fn tables(pd: Pd, request: Request, filter: filter::Filter) -> Result<Catalog> {
    at(pd, request.start_ts.unwrap_or(0), filter).await
}

pub(crate) async fn at(pd: Pd, ts: u64, filter: filter::Filter) -> Result<Catalog> {
    let _timer = crate::ticdc_metrics::operations::schema_query("historical_catalog");
    let mut snapshot = Snapshot::open(pd, ts).await?;
    let mut result = Tables::default();
    let mut selected = Vec::new();
    let mut databases = Vec::new();
    for (_, bytes) in snapshot.hash(b"DBs").await? {
        let database: Value =
            serde_json::from_slice(&bytes).context("decode TiDB database metadata")?;
        let name = database["db_name"]["O"]
            .as_str()
            .context("missing metadata database name")?;
        if !filter.matches_schema(name) {
            continue;
        }
        let id = database["id"]
            .as_i64()
            .context("missing metadata database ID")?;
        databases.push(database.clone());
        let mut batch = Vec::with_capacity(1024);
        for (field, bytes) in snapshot.hash(format!("DB:{id}").as_bytes()).await? {
            if !field.starts_with(b"Table") {
                continue;
            }
            let table: Value =
                serde_json::from_slice(&bytes).context("decode TiDB table metadata")?;
            let table_name = table["name"]["O"]
                .as_str()
                .context("missing metadata table name")?;
            if filter.matches_rule(name, table_name) && table["sequence"].is_null() {
                selected.push((name.to_owned(), table.clone()));
            }
            batch.push(table);
            if batch.len() == 1024 {
                append_batch(&mut result, name, &batch, &filter)?;
                batch.clear();
            }
        }
        append_batch(&mut result, name, &batch, &filter)?;
    }
    result.ineligible_tables.sort();
    result.eligible_tables.sort();
    result.all_tables.sort();
    Ok(Catalog {
        tables: result,
        selected,
        databases,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn actual_v858_catalog_and_native_filter_responses_match() {
        let fixture: Value =
            serde_json::from_str(include_str!("../../tests/fixtures/preflight-catalog.json"))
                .unwrap();
        let db = fixture["schema"].as_str().unwrap();
        let raw = fixture["tables"].as_array().unwrap();
        assert_eq!(raw.len(), 18);
        for case in fixture["cases"].as_array().unwrap() {
            let request: Request = serde_json::from_value(case["request"].clone()).unwrap();
            let filter = request.filter().unwrap();
            let mut result = Tables::default();
            if filter.matches_schema(db) {
                append_batch(&mut result, db, raw, &filter).unwrap();
            }
            result.all_tables.sort();
            result.eligible_tables.sort();
            result.ineligible_tables.sort();
            assert_eq!(
                serde_json::to_value(result).unwrap(),
                case["response"],
                "{}",
                case["request"]
            );
        }
    }
    #[test]
    fn empty_effective_catalog_filters_do_not_relax_worker_validation() {
        let request: Request = serde_json::from_value(
            serde_json::json!({"replica_config":{"filter":{"rules":["# empty"]}}}),
        )
        .unwrap();
        assert!(!request.filter().unwrap().matches_schema("anything"));
        assert!(filter::Spec {
            rules: vec!["# empty".into()],
            case_sensitive: true
        }
        .compile()
        .is_err());
    }
}
