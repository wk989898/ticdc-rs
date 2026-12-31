//! Shared external delivery entry point. The untagged Kafka representation keeps
//! existing durable sink bindings byte-for-byte compatible.
pub(crate) mod checkpoint;
pub(crate) mod plans;
use crate::{
    codec::Table,
    sink_plugin::{self, Binding, Connect, Ddl, EventSink, Extension},
};
use anyhow::{ensure, Context, Result};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sqlx::MySqlConnection;
use std::{any::Any, borrow::Cow, sync::Arc};
pub(crate) mod topic_group;

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Route {
    pub matcher: Vec<String>,
    pub topic: String,
}
/// Only wire state is reusable. Each RPC still owns a newly fenced registry.
pub(crate) type Transport = Arc<dyn Any + Send + Sync>;

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(untagged)]
pub enum Spec {
    Kafka(Box<crate::kafka::Spec>),
    Pulsar(Box<crate::pulsar::Spec>),
    Storage(Box<crate::storage::Spec>),
    Blackhole(crate::blackhole::Spec),
    Plugin(Extension),
}
impl Spec {
    pub(crate) fn preserve_inactive_router_case(&mut self, previous: &Self) {
        let routers = match (self, previous) {
            (Self::Kafka(after), Self::Kafka(before)) => {
                (after.native_router.as_mut(), before.native_router.as_ref())
            }
            (Self::Pulsar(after), Self::Pulsar(before)) => {
                (after.native_router.as_mut(), before.native_router.as_ref())
            }
            _ => return,
        };
        if let (Some(after), Some(before)) = routers {
            if after.rules.is_empty() && before.rules.is_empty() {
                // An empty router never matches identifiers. Retain its stored
                // flag so a real Source selection change does not also change
                // the durable sink binding or shared topic format fingerprint.
                after.case_sensitive = before.case_sensitive;
            }
        }
    }

    pub fn native(uri: &str, replica: &Value) -> Result<Self> {
        Self::from_binding(sink_plugin::bind(uri, Vec::new(), Some(replica))?)
    }
    pub(crate) fn plugin_name(&self) -> &str {
        match self {
            Self::Kafka(_) => "kafka",
            Self::Pulsar(_) => "pulsar",
            Self::Storage(_) => "storage",
            Self::Blackhole(_) => "blackhole",
            Self::Plugin(spec) => &spec.sink_plugin,
        }
    }
    pub(crate) fn for_capture(
        &self,
        address: &str,
        identity: Option<&crate::kafka::client_id::Identity>,
    ) -> Result<Self> {
        Ok(match self {
            Self::Kafka(spec) => Self::Kafka(Box::new(spec.for_capture(address, identity)?)),
            _ => self.clone(),
        })
    }
    pub(crate) fn with_cluster_id(mut self, cluster_id: &str) -> Self {
        if let Self::Kafka(spec) = &mut self {
            if let Some(config) = &mut spec.debezium {
                config.cluster_id = cluster_id.into();
            }
        }
        self
    }
    pub fn parse(uri: &str, routes: Vec<Route>) -> Result<Self> {
        Self::from_binding(sink_plugin::bind(uri, routes, None)?)
    }
    fn from_binding(binding: Binding) -> Result<Self> {
        let Binding::External(spec) = binding else {
            anyhow::bail!("sink URI requires SQL delivery");
        };
        Ok(spec)
    }
    pub fn validate(&self) -> Result<()> {
        match self {
            Self::Kafka(s) => s.validate(),
            Self::Pulsar(s) => s.validate(),
            Self::Storage(s) => s.validate(),
            Self::Blackhole(s) => s.validate(),
            Self::Plugin(spec) => sink_plugin::validate(spec),
        }
    }
}
struct Rename {
    name: (String, String),
    query: String,
}
fn rename_messages(kind: u64, query: &str) -> Result<Vec<Rename>> {
    if !matches!(kind, 14 | 47) {
        return Ok(Vec::new());
    }
    use sqlparser::{ast::Statement, dialect::MySqlDialect, parser::Parser};
    let mut statements = Parser::parse_sql(&MySqlDialect {}, query)?;
    ensure!(statements.len() == 1, "MQ rename must be one statement");
    let Statement::RenameTable(pairs) = statements.remove(0) else {
        anyhow::bail!("MQ rename is not RENAME TABLE");
    };
    pairs
        .into_iter()
        .map(|pair| {
            let [db, table] = pair.new_name.0.as_slice() else {
                anyhow::bail!("MQ rename destination must be qualified");
            };
            let name = (
                db.as_ident()
                    .context("invalid MQ rename database")?
                    .value
                    .clone(),
                table
                    .as_ident()
                    .context("invalid MQ rename table")?
                    .value
                    .clone(),
            );
            Ok(Rename {
                name,
                query: format!("RENAME TABLE {pair}"),
            })
        })
        .collect()
}

pub type Sink = dyn EventSink;

pub(crate) struct SnapshotRecord {
    pub values: Vec<Value>,
    pub row_key: Vec<u8>,
}

#[derive(Clone, Copy)]
pub(crate) struct SnapshotRow<'a> {
    pub values: &'a [Value],
    pub row_key: Option<&'a [u8]>,
}
/// Schema-only objects and multi-table DDL can describe a table other than
/// the row range or routing name that owns their delivery barrier.
#[derive(Clone, Copy)]
pub(crate) struct DdlMetadata<'a> {
    pub info: &'a Value,
    /// Prior view metadata retained for codecs that need drop reconstruction.
    pub previous_info: Option<&'a Value>,
    // Source names select topics and identify cached Source schemas.
    pub header: Option<&'a (String, String)>,
    pub previous: Option<&'a (String, String)>,
    pub target_header: Option<&'a (String, String)>,
    pub target_previous: Option<&'a (String, String)>,
}
pub(crate) fn ddl_target<'a>(
    source: (&'a str, &'a str),
    tables: &[&'a Table],
    explicit: Option<&'a (String, String)>,
) -> (&'a str, &'a str) {
    if let Some((db, table)) = explicit {
        return (db, table);
    }
    tables
        .iter()
        .find(|t| t.db == source.0 && t.name == source.1)
        .map_or(source, |t| (t.target_db(), t.target_name()))
}
impl Sink {
    pub(crate) async fn snapshot_records(
        &self,
        table: &Table,
        ts: u64,
        partition: Option<i64>,
        rows: &[SnapshotRecord],
    ) -> Result<()> {
        let rows = rows
            .iter()
            .map(|row| SnapshotRow {
                values: &row.values,
                row_key: Some(&row.row_key),
            })
            .collect::<Vec<_>>();
        self.snapshot_batch(table, ts, partition, &rows).await
    }

    pub async fn snapshot_rows(
        &self,
        table: &Table,
        ts: u64,
        partition: Option<i64>,
        rows: &[Vec<Value>],
    ) -> Result<()> {
        let rows = rows
            .iter()
            .map(|values| SnapshotRow {
                values,
                row_key: None,
            })
            .collect::<Vec<_>>();
        self.snapshot_batch(table, ts, partition, &rows).await
    }

    pub async fn connect(
        spec: Spec,
        downstream: &str,
        feed: &str,
        authority: Option<&crate::presence::Authority>,
    ) -> Result<Arc<Self>> {
        Self::connect_scoped(spec, downstream, feed, authority, None).await
    }

    pub(crate) async fn connect_scoped(
        spec: Spec,
        downstream: &str,
        feed: &str,
        authority: Option<&crate::presence::Authority>,
        scope: Option<crate::storage::ShareScope>,
    ) -> Result<Arc<Self>> {
        spec.validate()?;
        let plugin = sink_plugin::require(spec.plugin_name())?;
        ensure!(
            !matches!(spec, Spec::Blackhole(_)),
            "blackhole uses its managed Source engine, without a SQL registry"
        );
        let registry = crate::sql_session::registry_pool(downstream, feed, authority).await?;
        plugin
            .connect(
                spec,
                Connect {
                    feed,
                    registry,
                    scope,
                    transport: None,
                },
            )
            .await
    }

    /// Share logical sink ownership while fencing the caller's actual registry
    /// connection independently (maintainer versus remote dispatcher).
    pub(crate) async fn with_registry_using_transport(
        spec: Spec,
        feed: &str,
        registry: sqlx::MySqlPool,
        transport: Option<Transport>,
    ) -> Result<Arc<Self>> {
        spec.validate()?;
        sink_plugin::require(spec.plugin_name())?
            .connect(
                spec,
                Connect {
                    feed,
                    registry,
                    scope: None,
                    transport,
                },
            )
            .await
    }

    pub async fn ddl(
        &self,
        names: &[(String, String)],
        start_ts: u64,
        ts: u64,
        kind: u64,
        query: &str,
        tables: &[&Table],
    ) -> Result<()> {
        self.ddl_with_metadata(names, start_ts, ts, kind, query, tables, None)
            .await
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn ddl_with_metadata(
        &self,
        names: &[(String, String)],
        start_ts: u64,
        ts: u64,
        kind: u64,
        query: &str,
        tables: &[&Table],
        metadata: Option<DdlMetadata<'_>>,
    ) -> Result<()> {
        // The decoder infers the action from SQL, so an action14 source job
        // expanded through temporary names must also use single-pair messages.
        // Preserve every old-table barrier and destination header in order.
        let renames = if self.split_renames() {
            rename_messages(kind, query)?
        } else {
            Vec::new()
        };
        if !renames.is_empty() {
            let preserve_query = self.preserve_rename_query() && renames.len() == 1;
            for rename in renames {
                self.write_ddl(Ddl {
                    names,
                    rename: Some(&rename.name),
                    start_ts,
                    ts,
                    kind: 14,
                    query: if preserve_query { query } else { &rename.query },
                    tables,
                    metadata,
                })
                .await?;
            }
            return Ok(());
        }
        // DDLEvent.GetEvents in TiCDC v8.5.8 splits CREATE TABLES into
        // individual CREATE TABLE messages. The catalog has already split
        // the query and TableInfo; the wire action must match that query too.
        self.write_ddl(Ddl {
            names,
            rename: None,
            start_ts,
            ts,
            kind: if kind == 60 { 3 } else { kind },
            query,
            tables,
            metadata,
        })
        .await
    }
}

fn binding_spec(spec: &Spec) -> Cow<'_, Spec> {
    if let Spec::Pulsar(pulsar) = spec {
        if let Cow::Owned(binding) = pulsar.without_inline_auth() {
            return Cow::Owned(Spec::Pulsar(Box::new(binding)));
        }
    }
    Cow::Borrowed(spec)
}

pub async fn bind(down: &mut MySqlConnection, feed: &str, spec: Option<&Spec>) -> Result<()> {
    let expected = serde_json::to_string(&spec.map(binding_spec))?;
    let saved: Option<String> =
        sqlx::query_scalar("SELECT config_json FROM tidb_cdc.sink_bindings WHERE feed=?")
            .bind(feed)
            .fetch_optional(&mut *down)
            .await?;
    let saved = if let Some(saved) = saved {
        saved
    } else {
        #[cfg(test)]
        binding_test::after_missing(feed).await;
        let exists: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM tidb_cdc.checkpoints WHERE feed=?")
                .bind(feed)
                .fetch_one(&mut *down)
                .await?;
        ensure!(
            exists == 0 || spec.is_none(),
            "existing SQL feed cannot switch to MQ without a new baseline"
        );
        let inserted = sqlx::query("INSERT INTO tidb_cdc.sink_bindings VALUES (?,?)")
            .bind(feed)
            .bind(&expected)
            .execute(&mut *down)
            .await;
        if let Err(error) = inserted {
            let duplicate = error
                .as_database_error()
                .and_then(|error| error.try_downcast_ref::<sqlx::mysql::MySqlDatabaseError>())
                .is_some_and(|error| error.number() == 1062);
            if !duplicate {
                return Err(error.into());
            }
        }
        // Concurrent first deliveries can both observe absence. The stored
        // identity decides whether the losing INSERT is an idempotent bind.
        sqlx::query_scalar("SELECT config_json FROM tidb_cdc.sink_bindings WHERE feed=?")
            .bind(feed)
            .fetch_one(&mut *down)
            .await?
    };
    ensure!(
        serde_json::from_str::<Value>(&saved)? == serde_json::from_str::<Value>(&expected)?,
        "sink configuration differs from the feed's durable binding"
    );
    Ok(())
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct BindingUpdate {
    pub before: Spec,
    pub after: Spec,
}

/// The controller persists this transition in its owned manifest first. SQL
/// completion is idempotent; a binding from another transition is never changed.
pub async fn replace_binding(
    down: &mut MySqlConnection,
    feed: &str,
    update: &BindingUpdate,
) -> Result<()> {
    use sqlx::Connection;
    ensure!(
        matches!(
            (&update.before, &update.after),
            (Spec::Kafka(_), Spec::Kafka(_)) | (Spec::Pulsar(_), Spec::Pulsar(_))
        ),
        "MQ binding update cannot change sink type"
    );
    let before = serde_json::to_value(binding_spec(&update.before))?;
    let after = serde_json::to_value(binding_spec(&update.after))?;
    let mut tx = down.begin().await?;
    let saved: Option<String> = sqlx::query_scalar(
        "SELECT config_json FROM tidb_cdc.sink_bindings WHERE feed=? FOR UPDATE",
    )
    .bind(feed)
    .fetch_optional(&mut *tx)
    .await?;
    if let Some(saved) = saved {
        let current: Value = serde_json::from_str(&saved)?;
        ensure!(
            current == before || current == after,
            "MQ binding update was superseded or durable configuration changed"
        );
        if current != after {
            sqlx::query("UPDATE tidb_cdc.sink_bindings SET config_json=? WHERE feed=?")
                .bind(after.to_string())
                .bind(feed)
                .execute(&mut *tx)
                .await?;
        }
    } else {
        let count: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM tidb_cdc.checkpoints WHERE feed=?")
                .bind(feed)
                .fetch_one(&mut *tx)
                .await?;
        ensure!(count == 0, "MQ binding missing for an existing checkpoint");
        sqlx::query("INSERT INTO tidb_cdc.sink_bindings VALUES (?,?)")
            .bind(feed)
            .bind(after.to_string())
            .execute(&mut *tx)
            .await?;
    }
    tx.commit().await?;
    Ok(())
}

#[cfg(test)]
pub(crate) mod routing_tests {
    //! Expectations are captured from routing.NewRouter and the reference encoders.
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
    fn routing_preserves_source_topics_and_physical_identity() {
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
        assert_eq!(table.schema_version, 470232271400000001);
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

    // TiCDC AST restore changes spacing, whereas the routing layer preserves source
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
    fn native_mq_routed_ddl_headers_queries_and_bootstrap_match_reference() {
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
                    let msg =
                        crate::canal::ddl(db, name, TS, kind, &query, &canal, 1_000_000).unwrap();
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
                        crate::simple::bootstrap(&table, &Default::default(), 1_000_000, build)
                            .unwrap()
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
}

#[cfg(test)]
mod binding_test {
    use super::*;
    use crate::compat::collections::BTreeMap;
    use std::sync::{LazyLock, Mutex};
    use tokio::sync::Barrier;

    static MISSING: LazyLock<Mutex<BTreeMap<String, Arc<Barrier>>>> = LazyLock::new(Mutex::default);

    pub(super) async fn after_missing(feed: &str) {
        let barrier = MISSING.lock().unwrap().get(feed).cloned();
        if let Some(barrier) = barrier {
            barrier.wait().await;
        }
    }

    #[tokio::test]
    #[ignore = "requires disposable real DML_PREP_TEST_TARGET"]
    async fn concurrent_cold_sink_bindings_converge_without_accepting_different_configs(
    ) -> Result<()> {
        use sqlx::Connection;
        let target = std::env::var("DML_PREP_TEST_TARGET")?;
        let mut observer = crate::sql_sink::connect(&target).await?;
        crate::worker::metadata(&mut observer).await?;
        let token = uuid::Uuid::new_v4().simple().to_string();
        let mq = Spec::Blackhole(crate::blackhole::Spec { blackhole: true });
        let mut cases = Vec::new();
        for (label, legacy) in [
            ("same-sql", false),
            ("same-mq", false),
            ("conflict", false),
            ("legacy-sql", true),
        ] {
            let feed = format!("binding-{token}-{label}");
            if legacy {
                sqlx::query(
                    "INSERT INTO tidb_cdc.checkpoints(feed,ts,schema_json) VALUES(?,100,'{}')",
                )
                .bind(&feed)
                .execute(&mut observer)
                .await?;
            }
            let expected = (0..8)
                .map(|n| {
                    if label == "same-mq" || label == "conflict" && n % 2 == 0 {
                        Some(mq.clone())
                    } else {
                        None
                    }
                })
                .collect::<Vec<_>>();
            assert!(MISSING
                .lock()
                .unwrap()
                .insert(feed.clone(), Arc::new(Barrier::new(8)))
                .is_none());
            let mut tasks = tokio::task::JoinSet::new();
            for (index, spec) in expected.iter().cloned().enumerate() {
                let target = target.clone();
                let feed = feed.clone();
                tasks.spawn(async move {
                    let mut down = crate::sql_sink::connect(&target).await?;
                    let result = bind(&mut down, &feed, spec.as_ref()).await;
                    down.close().await?;
                    Ok::<_, anyhow::Error>((index, result.map_err(|e| format!("{e:#}"))))
                });
            }
            let mut results = Vec::new();
            while let Some(result) = tasks.join_next().await {
                results.push(result??);
            }
            MISSING.lock().unwrap().remove(&feed);
            let stored: String =
                sqlx::query_scalar("SELECT config_json FROM tidb_cdc.sink_bindings WHERE feed=?")
                    .bind(&feed)
                    .fetch_one(&mut observer)
                    .await?;
            let winner: Value = serde_json::from_str(&stored)?;
            let mut successes = 0;
            for (index, result) in &results {
                let matches = serde_json::to_value(&expected[*index])? == winner;
                ensure!(
                    result.is_ok() == matches,
                    "{label}: durable identity match={matches}, result={result:?}"
                );
                if matches {
                    successes += 1;
                } else {
                    ensure!(
                        result
                            .as_ref()
                            .unwrap_err()
                            .contains("sink configuration differs"),
                        "conflicting binding lost semantic error"
                    );
                }
            }
            ensure!(
                successes == if label == "conflict" { 4 } else { 8 },
                "wrong binding winner count"
            );
            let other = if winner.is_null() { Some(&mq) } else { None };
            ensure!(
                bind(&mut observer, &feed, other).await.is_err(),
                "changed durable identity admitted"
            );
            let unchanged: String =
                sqlx::query_scalar("SELECT config_json FROM tidb_cdc.sink_bindings WHERE feed=?")
                    .bind(&feed)
                    .fetch_one(&mut observer)
                    .await?;
            ensure!(unchanged == stored, "conflict changed durable binding");
            cases.push(serde_json::json!({"case":label,"attempts":8,"successes":successes,"binding_unchanged_after_conflict":true}));
        }
        let feed = format!("binding-{token}-legacy-reject");
        sqlx::query("INSERT INTO tidb_cdc.checkpoints(feed,ts,schema_json) VALUES(?,100,'{}')")
            .bind(&feed)
            .execute(&mut observer)
            .await?;
        let error = bind(&mut observer, &feed, Some(&mq)).await.unwrap_err();
        ensure!(
            error
                .to_string()
                .contains("existing SQL feed cannot switch to MQ"),
            "legacy restriction changed"
        );
        let count: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM tidb_cdc.sink_bindings WHERE feed=?")
                .bind(&feed)
                .fetch_one(&mut observer)
                .await?;
        ensure!(count == 0, "rejected legacy switch persisted a binding");
        let malformed = format!("binding-{token}-malformed");
        sqlx::query("INSERT INTO tidb_cdc.sink_bindings VALUES(?,'invalid-json')")
            .bind(&malformed)
            .execute(&mut observer)
            .await?;
        ensure!(
            bind(&mut observer, &malformed, None).await.is_err(),
            "malformed identity admitted"
        );
        let saved: String =
            sqlx::query_scalar("SELECT config_json FROM tidb_cdc.sink_bindings WHERE feed=?")
                .bind(&malformed)
                .fetch_one(&mut observer)
                .await?;
        ensure!(saved == "invalid-json", "malformed identity overwritten");
        observer.close().await?;
        println!(
            "SINK_BINDING_CONCURRENCY {}",
            serde_json::json!({"completed":true,"cases":cases,
        "actual_bind_entry":true,"synchronized_after_absence_read":true,
        "different_configs_rejected":true,"legacy_sql_to_mq_rejected":true,"malformed_identity_rejected":true})
        );
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[tokio::test]
    async fn native_case_selection_update_preserves_only_inactive_dispatcher_flags() {
        for uri in [
            "kafka://localhost/events?protocol=open-protocol",
            "kafka://localhost/events?protocol=canal-json&enable-tidb-extension=true",
            "pulsar://localhost/events?protocol=canal-json&enable-tidb-extension=true",
        ] {
            for sensitive in [false, true] {
                let prepared = |case, across| {
                    json!({"sink_uri":uri,"replica_config":{
                    "case_sensitive":case,"scheduler":{"enable_table_across_nodes":across}}})
                };
                let before =
                    crate::replica_validation::prepare(&prepared(sensitive, false), |_| async {
                        Ok(())
                    })
                    .await
                    .unwrap();
                let after =
                    crate::replica_validation::prepare(&prepared(!sensitive, true), |_| async {
                        Ok(())
                    })
                    .await
                    .unwrap();
                let previous = Spec::native(uri, &before.replica).unwrap();
                let mut changed = Spec::native(uri, &after.replica).unwrap();
                assert_ne!(previous, changed);
                changed.preserve_inactive_router_case(&previous);
                assert_eq!(changed, previous);
                assert_eq!(
                    topic_group::shared_topic_format(&changed).unwrap(),
                    topic_group::shared_topic_format(&previous).unwrap()
                );
                assert_eq!(after.replica["case_sensitive"], !sensitive);
                assert_eq!(
                    after.replica["scheduler"]["enable_table_across_nodes"],
                    true
                );
                assert_ne!(
                    crate::native_create::filter(&before.replica).unwrap(),
                    crate::native_create::filter(&after.replica).unwrap()
                );
                let reopened: Spec =
                    serde_json::from_value(serde_json::to_value(&changed).unwrap()).unwrap();
                assert_eq!(reopened, previous);

                let mut active_replica = after.replica.clone();
                active_replica["sink"]["dispatchers"] = json!([{
                    "matcher":["Mixed.*"],"topic":"alternate","partition":"ts"}]);
                let mut active = Spec::native(uri, &active_replica).unwrap();
                let expected = active.clone();
                active.preserve_inactive_router_case(&previous);
                assert_eq!(active, expected);
                assert_ne!(active, previous);
                assert!(topic_group::shared_topic_format(&active).unwrap().is_none());

                let mut reverse = previous.clone();
                reverse.preserve_inactive_router_case(&active);
                assert_eq!(reverse, previous);
                let mut different = changed.clone();
                match &mut different {
                    Spec::Kafka(spec) => spec.topic = "other".into(),
                    Spec::Pulsar(spec) => spec.topic = "other".into(),
                    _ => unreachable!(),
                }
                different.preserve_inactive_router_case(&previous);
                assert_ne!(different, previous);
            }
        }
    }

    #[test]
    fn native_pulsar_binding_omits_inline_credentials() -> Result<()> {
        let uri = "pulsar://localhost/events?protocol=canal-json&enable-tidb-extension=true";
        let plain = Spec::native(uri, &serde_json::json!({}))?;
        let configured = Spec::native(
            uri,
            &serde_json::json!({"sink":{"pulsar_config":{
                "authentication-token":"fixture-token", "send-timeout":7, "compression-type":"lz4"
            }}}),
        )?;
        assert!(serde_json::to_string(&configured)?.contains("fixture-token"));
        // Preserve the exact pre-runtime-options binding. Both default and customized
        // transports use this logical identity; credentials and timers belong to the feed config.
        let legacy = r#"{"broker":"pulsar://localhost:6650","topic":"persistent://public/default/events","partitions":null,"auto_create":true,"max_message_bytes":5242880,"delivery_timeout_ms":10000,"canal":{"enable_tidb_extension":true,"only_output_updated_columns":false,"content_compatible":false},"routes":[],"token_env":null,"native_router":{"case_sensitive":false,"rules":[]}}"#;
        assert_eq!(serde_json::to_string(&binding_spec(&plain))?, legacy);
        assert_eq!(serde_json::to_string(&binding_spec(&configured))?, legacy);
        assert_eq!(
            topic_group::shared_topic_format(&configured)?,
            topic_group::shared_topic_format(&plain)?,
        );
        Ok(())
    }
    #[test]
    fn native_kafka_protocol_precedence_matches_validated_config() {
        let fixture: Value = serde_json::from_str(include_str!(
            "../../../../tests/fixtures/mq-identity-native.json"
        ))
        .unwrap();
        let cases = fixture["protocols"].as_array().unwrap();
        assert_eq!(cases.len(), 96);
        for case in cases {
            let replica = serde_json::json!({"sink":{"protocol":case["configured"],"schema_registry":"http://registry.invalid"}});
            let actual = Spec::native(case["uri"].as_str().unwrap(), &replica);
            if case["error"].is_string() {
                assert!(actual.is_err(), "{case}");
                continue;
            }
            let Spec::Kafka(spec) = actual.unwrap_or_else(|error| panic!("{case}: {error:#}"))
            else {
                panic!("Kafka")
            };
            let protocol = if spec.debezium.is_some() {
                "debezium"
            } else if spec.simple.is_some() {
                "simple"
            } else if spec.avro.is_some() {
                "avro"
            } else if spec.canal.is_some() {
                "canal-json"
            } else {
                "open-protocol"
            };
            assert_eq!(protocol, case["protocol"].as_str().unwrap(), "{case}");
        }
    }

    #[test]
    fn cyclic_mq_renames_keep_each_old_table_barrier_and_destination_header() {
        let steps = rename_messages(
            47,
            "RENAME TABLE db.a TO db.tmp_a,db.b TO db.tmp_b,db.tmp_a TO db.b,db.tmp_b TO db.a",
        )
        .unwrap();
        assert_eq!(
            steps.iter().map(|s| s.name.1.as_str()).collect::<Vec<_>>(),
            ["tmp_a", "tmp_b", "b", "a"]
        );
        assert_eq!(
            steps.iter().map(|s| s.query.as_str()).collect::<Vec<_>>(),
            [
                "RENAME TABLE db.a TO db.tmp_a",
                "RENAME TABLE db.b TO db.tmp_b",
                "RENAME TABLE db.tmp_a TO db.b",
                "RENAME TABLE db.tmp_b TO db.a"
            ]
        );
        assert!(rename_messages(47, "RENAME TABLE db.a TO db.b;DROP TABLE db.b").is_err());
    }

    #[test]
    fn single_table_source_rename_splits_its_temporary_sql_steps_for_native_decoders() {
        let steps = rename_messages(
            14,
            "RENAME TABLE `test`.`test_ddl1` TO `test`._ticdc_rs_rename_123_11,`test`._ticdc_rs_rename_123_11 TO `test`.`test_ddl`",
        )
        .unwrap();
        assert_eq!(steps.len(), 2);
        assert_eq!(
            steps[0].name,
            ("test".into(), "_ticdc_rs_rename_123_11".into())
        );
        assert_eq!(steps[1].name, ("test".into(), "test_ddl".into()));
        for step in &steps {
            let statements = sqlparser::parser::Parser::parse_sql(
                &sqlparser::dialect::MySqlDialect {},
                &step.query,
            )
            .unwrap();
            let sqlparser::ast::Statement::RenameTable(pairs) = &statements[0] else {
                panic!("rename message lost its native SQL action");
            };
            assert_eq!(pairs.len(), 1);
        }
        assert!(
            rename_messages(3, "CREATE TABLE test.t(id INT PRIMARY KEY)")
                .unwrap()
                .is_empty()
        );
    }

    #[test]
    fn native_default_dispatchers_allow_shared_broker_topics() {
        for uri in [
            "kafka://host/events?protocol=open-protocol",
            "kafka://host/events?protocol=canal-json&enable-tidb-extension=true",
            "pulsar://host/events?protocol=canal-json&enable-tidb-extension=true",
        ] {
            let config = serde_json::json!({"sink": {"dispatchers": []}});
            let spec = Spec::native(uri, &config).unwrap();
            let router = match &spec {
                Spec::Kafka(kafka) => &kafka.native_router,
                Spec::Pulsar(pulsar) => &pulsar.native_router,
                _ => unreachable!(),
            };
            assert!(router.as_ref().unwrap().rules.is_empty());
            assert!(topic_group::shared_topic_format(&spec).unwrap().is_some());

            let config = serde_json::json!({
                "sink": {"dispatchers": [{"matcher": ["*.*"], "topic": "alternate"}]}
            });
            let spec = Spec::native(uri, &config).unwrap();
            assert!(topic_group::shared_topic_format(&spec).unwrap().is_none());
        }
    }

    #[test]
    fn kafka_bindings_serialize_exactly_as_before_and_roundtrip_external_sinks() {
        let kafka = crate::kafka::Spec::parse(
            "kafka://host/events?protocol=canal-json&enable-tidb-extension=true",
            vec![],
        )
        .unwrap();
        let old = serde_json::to_value(Some(&kafka)).unwrap();
        let common = Spec::Kafka(Box::new(kafka));
        assert_eq!(serde_json::to_value(Some(&common)).unwrap(), old);
        assert_eq!(
            serde_json::from_value::<Option<Spec>>(old).unwrap(),
            Some(common)
        );
        for uri in [
            "pulsar://host/events",
            "s3://bucket/data",
            "blackhole://",
            "blackhole://?aa=bb",
            "blackhole://create=test",
        ] {
            let spec = Spec::parse(uri, vec![]).unwrap();
            assert_eq!(
                serde_json::from_str::<Spec>(&serde_json::to_string(&spec).unwrap()).unwrap(),
                spec
            );
        }
        assert!(Spec::parse("pulsar+ssl://host/events", vec![]).is_ok());
    }

    #[tokio::test]
    async fn native_pulsar_tls_configuration_roundtrips_only_paths() {
        let uri = "pulsar+ssl://localhost/events?protocol=canal-json&enable-tidb-extension=true";
        let config = crate::native_toml::replica(
            "[sink.pulsar-config]\n\
             tls-trust-certs-file-path='/fixtures/pulsar-ca.pem'\n\
             auth-tls-certificate-path='/fixtures/pulsar-client.pem'\n\
             auth-tls-private-key-path='/fixtures/pulsar-client-key.pem'\n",
        )
        .unwrap();
        let mut replica = crate::replica_validation::prepare(
            &serde_json::json!({"sink_uri":uri,"replica_config":config}),
            |_| async { Ok(()) },
        )
        .await
        .unwrap()
        .replica;
        crate::native_create::runtime_guard(&replica, uri)
            .await
            .unwrap();
        let spec = Spec::native(uri, &replica).unwrap();
        let serialized = serde_json::to_value(&spec).unwrap();
        assert_eq!(serialized["broker"], "pulsar+ssl://localhost:6651");
        assert_eq!(serialized["tls"]["ca"], "/fixtures/pulsar-ca.pem");
        assert_eq!(
            serialized["tls"]["certificate"],
            "/fixtures/pulsar-client.pem"
        );
        assert_eq!(serialized["tls"]["key"], "/fixtures/pulsar-client-key.pem");
        assert_eq!(serialized["tls"]["authenticate"], true);
        assert_eq!(serde_json::from_value::<Spec>(serialized).unwrap(), spec);
        assert!(Spec::native("pulsar://localhost/events", &replica).is_err());
        let pulsar = replica["sink"]["pulsar_config"].as_object_mut().unwrap();
        pulsar.remove("auth-tls-private-key-path");
        pulsar.remove("auth_tls_private_key_path");
        assert!(Spec::native(uri, &replica).is_err());
        let old = Spec::parse("pulsar://localhost/events", vec![]).unwrap();
        assert!(serde_json::to_value(old).unwrap().get("tls").is_none());
    }
}
