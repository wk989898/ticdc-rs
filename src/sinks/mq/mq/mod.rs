//! Shared external delivery entry point. The untagged Kafka representation keeps
//! existing durable sink bindings byte-for-byte compatible.
pub(crate) mod checkpoint;
#[cfg(test)]
#[path = "routing_tests.rs"]
pub(crate) mod routing_tests;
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
    Kafka(crate::kafka::Spec),
    Pulsar(crate::pulsar::Spec),
    Storage(crate::storage::Spec),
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
            Self::Kafka(spec) => Self::Kafka(spec.for_capture(address, identity)?),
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

#[cfg(test)]
#[path = "sink_binding_test.rs"]
mod binding_test;

fn binding_spec(spec: &Spec) -> Cow<'_, Spec> {
    if let Spec::Pulsar(pulsar) = spec {
        if let Cow::Owned(binding) = pulsar.without_inline_auth() {
            return Cow::Owned(Spec::Pulsar(binding));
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
mod tests;
