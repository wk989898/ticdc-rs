//! Shared external delivery entry point. The untagged Kafka representation keeps
//! existing durable sink bindings byte-for-byte compatible.
pub(crate) mod checkpoint;
#[cfg(test)]
#[path = "routing_tests.rs"]
pub(crate) mod routing_tests;
use crate::codec::Table;
use anyhow::{ensure, Context, Result};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sqlx::MySqlConnection;
use std::{borrow::Cow, sync::Arc};
pub(crate) mod topic_group;

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Route {
    pub matcher: Vec<String>,
    pub topic: String,
}
/// Only wire state is reusable. Each RPC still owns a newly fenced registry.
#[derive(Clone)]
pub(crate) enum Transport {
    Kafka(crate::kafka::Transport),
    Pulsar(crate::pulsar::Transport),
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(untagged)]
pub enum Spec {
    Kafka(crate::kafka::Spec),
    Pulsar(crate::pulsar::Spec),
    Storage(crate::storage::Spec),
    Blackhole(crate::blackhole::Spec),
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
        let mut spec = if crate::kafka::is_kafka(uri) {
            Self::Kafka(crate::kafka::Spec::parse_native(uri, replica)?)
        } else if crate::storage::is_storage(uri) {
            Self::Storage(crate::storage::Spec::native(uri, replica)?)
        } else if crate::pulsar::is_pulsar(uri) {
            Self::Pulsar(crate::pulsar::Spec::parse_native(uri, replica)?)
        } else {
            Self::parse(uri, vec![])?
        };
        match &mut spec {
            Self::Kafka(s) => {
                s.native_router = crate::mq_route::Spec::from_replica(replica)?;
                s.column_selectors = crate::column_selector::Spec::from_replica(replica)?;
                let large = if let Some(config) = &mut s.debezium {
                    config.apply_replica(replica, uri)?;
                    None
                } else {
                    crate::large_message::Spec::from_replica(replica)?
                };
                if let Some(config) = &mut s.simple {
                    config.apply_replica(replica)?;
                } else if let Some(config) = &mut s.avro {
                    ensure!(
                        large.is_none(),
                        "Avro large-message handling is not implemented"
                    );
                    config.apply_replica(replica)?;
                } else if let Some(config) = &mut s.canal {
                    config.apply_replica(replica)?;
                    config.large_message = large;
                } else {
                    s.open_large_message = large;
                    s.open = crate::open::Config::configured(uri, Some(replica))?;
                }
            }
            Self::Pulsar(s) => {
                s.native_router = crate::mq_route::Spec::from_replica(replica)?;
                s.canal.apply_replica(replica)?;
                s.apply_replica(replica)?;
            }
            _ => {}
        }
        spec.validate()?;
        Ok(spec)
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
        if uri.starts_with("blackhole://") {
            ensure!(routes.is_empty(), "blackhole has no broker routes");
            Ok(Self::Blackhole(crate::blackhole::Spec { blackhole: true }))
        } else if crate::kafka::is_kafka(uri) {
            Ok(Self::Kafka(crate::kafka::Spec::parse(uri, routes)?))
        } else if crate::pulsar::is_pulsar(uri) {
            Ok(Self::Pulsar(crate::pulsar::Spec::parse(uri, routes)?))
        } else if crate::storage::is_storage(uri) {
            ensure!(
                routes.is_empty(),
                "storage layout uses schema/table paths, not MQ routes"
            );
            Ok(Self::Storage(crate::storage::Spec::parse(uri)?))
        } else {
            anyhow::bail!(
                "sink-uri must use kafka://, pulsar://, s3://, file://, local:// or blackhole://"
            )
        }
    }
    pub fn validate(&self) -> Result<()> {
        match self {
            Self::Kafka(s) => s.validate(),
            Self::Pulsar(s) => s.validate(),
            Self::Storage(s) => s.validate(),
            Self::Blackhole(s) => s.validate(),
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

pub enum Sink {
    Kafka(Arc<crate::kafka::Kafka>),
    Pulsar(Arc<crate::pulsar::Pulsar>),
    Storage(Arc<crate::storage::Storage>),
}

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
    /// Make buffered rows durable without publishing a resolved timestamp.
    pub(crate) async fn flush_rows(&self) -> Result<()> {
        match self {
            Self::Storage(s) => s.flush_rows().await.map_err(crate::storage::classify),
            _ => Ok(()),
        }
    }
    pub(crate) fn snapshot_row_keys(&self) -> bool {
        match self {
            Self::Kafka(s) => s.snapshot_row_keys(),
            Self::Pulsar(s) => s.snapshot_row_keys(),
            Self::Storage(s) => s.snapshot_row_keys(),
        }
    }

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
        match self {
            Self::Kafka(s) => s.snapshot_batch(table, ts, partition, &rows).await,
            Self::Pulsar(s) => s.snapshot_batch(table, ts, &rows).await,
            Self::Storage(s) => s
                .snapshot_batch(table, ts, partition, &rows)
                .await
                .map_err(crate::storage::classify),
        }
    }
    pub(crate) fn storage_window(&self) -> Option<crate::storage::Window> {
        match self {
            Self::Storage(sink) => Some(sink.window()),
            _ => None,
        }
    }
    pub(crate) fn logical_renames(&self) -> bool {
        match self {
            Self::Kafka(s) => s.logical_renames(),
            Self::Pulsar(s) => s.logical_renames(),
            Self::Storage(_) => false,
        }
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
        ensure!(
            !matches!(spec, Spec::Blackhole(_)),
            "blackhole uses its managed Source engine, without a SQL registry"
        );
        let registry = crate::sql_session::registry_pool(downstream, feed, authority).await?;
        if let Some(scope) = scope {
            return Ok(Arc::new(match spec {
                Spec::Storage(storage) => Self::Storage(
                    crate::storage::Storage::connect_scoped(
                        storage,
                        feed,
                        registry,
                        true,
                        Some(scope),
                    )
                    .await
                    .map_err(crate::storage::classify)?,
                ),
                Spec::Kafka(kafka) => Self::Kafka(
                    crate::kafka::Kafka::connect_scoped(kafka, feed, registry, Some(scope)).await?,
                ),
                Spec::Pulsar(pulsar) => Self::Pulsar(
                    crate::pulsar::Pulsar::connect_scoped(
                        pulsar,
                        feed,
                        registry,
                        None,
                        Some(scope),
                    )
                    .await?,
                ),
                Spec::Blackhole(_) => unreachable!(),
            }));
        }
        Self::with_registry(spec, feed, registry).await
    }
    /// Share logical sink ownership while fencing the caller's actual registry
    /// connection independently (maintainer versus remote dispatcher).
    pub(crate) async fn with_registry(
        spec: Spec,
        feed: &str,
        registry: sqlx::MySqlPool,
    ) -> Result<Arc<Self>> {
        Self::with_registry_using_transport(spec, feed, registry, None).await
    }
    pub(crate) fn transport(&self) -> Option<Transport> {
        match self {
            Self::Kafka(sink) => Some(Transport::Kafka(sink.transport())),
            Self::Pulsar(sink) => Some(Transport::Pulsar(sink.transport())),
            _ => None,
        }
    }
    pub(crate) async fn with_registry_using_transport(
        spec: Spec,
        feed: &str,
        registry: sqlx::MySqlPool,
        transport: Option<Transport>,
    ) -> Result<Arc<Self>> {
        Ok(Arc::new(match spec {
            Spec::Blackhole(_) => anyhow::bail!("blackhole uses its managed Source engine"),
            Spec::Kafka(spec) => Self::Kafka(match transport {
                Some(Transport::Kafka(state)) => {
                    crate::kafka::Kafka::connect_using(spec, feed, registry, None, Some(state)).await?
                }
                _ => crate::kafka::Kafka::connect(spec, feed, registry).await?,
            }),
            Spec::Pulsar(spec) => Self::Pulsar(match transport {
                Some(Transport::Pulsar(state)) => {
                    crate::pulsar::Pulsar::connect_using(spec, feed, registry, Some(state)).await?
                }
                _ => crate::pulsar::Pulsar::connect(spec, feed, registry).await?,
            }),
            Spec::Storage(spec) => Self::Storage(
                crate::storage::Storage::connect(spec, feed, registry, true)
                    .await
                    .map_err(crate::storage::classify)?,
            ),
        }))
    }
    pub async fn register(&self, table: &Table) -> Result<()> {
        match self {
            Self::Kafka(s) => s.register(table).await,
            Self::Pulsar(s) => s.register(table).await,
            Self::Storage(s) => s.register(table).await.map_err(crate::storage::classify),
        }
    }
    pub async fn rows(&self, table: &Table, rows: &[crate::cdcpb::event::Row]) -> Result<()> {
        match self {
            Self::Kafka(s) => s.rows(table, rows).await,
            Self::Pulsar(s) => s.rows(table, rows).await,
            Self::Storage(s) => s.rows(table, rows).await.map_err(crate::storage::classify),
        }
    }
    pub async fn snapshot_rows(
        &self,
        table: &Table,
        ts: u64,
        partition: Option<i64>,
        rows: &[Vec<Value>],
    ) -> Result<()> {
        match self {
            Self::Kafka(s) => s.snapshot_rows(table, ts, partition, rows).await,
            Self::Pulsar(s) => s.snapshot_rows(table, ts, rows).await,
            Self::Storage(s) => s
                .snapshot_rows(table, ts, partition, rows)
                .await
                .map_err(crate::storage::classify),
        }
    }
    pub(crate) async fn observe_schema(&self, table: &Table, ts: u64) -> Result<()> {
        match self {
            Self::Storage(s) => s
                .observe_schema(table, ts)
                .await
                .map_err(crate::storage::classify),
            _ => Ok(()),
        }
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
        let renames = if matches!(self, Self::Storage(_)) {
            Vec::new()
        } else {
            rename_messages(kind, query)?
        };
        if !renames.is_empty() {
            let preserve_query = self.logical_renames() && renames.len() == 1;
            for rename in renames {
                match self {
                    Self::Kafka(s) => {
                        s.ddl(
                            names,
                            Some(&rename.name),
                            start_ts,
                            ts,
                            14,
                            if preserve_query { query } else { &rename.query },
                            tables,
                            metadata,
                        )
                        .await?
                    }
                    Self::Pulsar(s) => {
                        s.ddl(
                            names,
                            Some(&rename.name),
                            start_ts,
                            ts,
                            14,
                            &rename.query,
                            tables,
                            metadata,
                        )
                        .await?
                    }
                    Self::Storage(_) => unreachable!(),
                }
            }
            return Ok(());
        }
        // DDLEvent.GetEvents in TiCDC v8.5.8 splits CREATE TABLES into
        // individual CREATE TABLE messages. The catalog has already split
        // the query and TableInfo; the wire action must match that query too.
        let kind = if kind == 60 { 3 } else { kind };
        match self {
            Self::Kafka(s) => {
                s.ddl(names, None, start_ts, ts, kind, query, tables, metadata)
                    .await
            }
            Self::Pulsar(s) => {
                s.ddl(names, None, start_ts, ts, kind, query, tables, metadata)
                    .await
            }
            Self::Storage(s) => {
                let projected = metadata.and_then(|m| m.target_header).map(|n| [n.clone()]);
                s.ddl(
                    projected.as_ref().map_or(names, |n| n.as_slice()),
                    tables,
                    ts,
                    kind,
                    query,
                )
                .await
                .map_err(crate::storage::classify)
            }
        }
    }
    pub async fn resolved(&self, ts: u64, names: &[(&str, &str)]) -> Result<()> {
        match self {
            Self::Kafka(s) => s.resolved(ts, names).await,
            Self::Pulsar(s) => s.resolved(ts, names).await,
            Self::Storage(s) => s.resolved(ts).await.map_err(crate::storage::classify),
        }
    }
}
pub fn unavailable(error: &anyhow::Error) -> bool {
    (crate::kafka::unavailable(error) || crate::avro::unavailable(error))
        || crate::pulsar::unavailable(error)
        || crate::storage::unavailable(error)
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
