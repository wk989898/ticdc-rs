//! A persisted checkpoint override and its atomic downstream metadata reset.
//! The manifest intent precedes SQL; a unique SQL marker makes recovery safe
//! after SQL commits but before the manifest can acknowledge the operation.
use crate::{catalog::Catalog, codec::Table, worker};
use anyhow::{ensure, Context, Result};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sqlx::{Connection, MySqlConnection};

#[derive(Debug)]
pub(crate) struct SameCluster;
impl SameCluster {
    pub(crate) fn during(operation: &str) -> String {
        format!("TiCDC does not support {operation} a changefeed with the same TiDB cluster as both the source and the target for the changefeed.")
    }
}
impl std::fmt::Display for SameCluster {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("upstream and downstream are the same TiDB cluster")
    }
}
impl std::error::Error for SameCluster {}

pub(crate) async fn check_target(down: &mut MySqlConnection, source: u64) -> Result<()> {
    let target: std::result::Result<Option<String>, _> = sqlx::query_scalar(
        "SELECT VARIABLE_VALUE FROM mysql.tidb WHERE VARIABLE_NAME='cluster_id'",
    )
    .fetch_optional(down)
    .await;
    if let Ok(target) = target {
        check_target_id(target.as_deref(), source)?;
    }
    Ok(())
}

pub(crate) fn check_target_id(target: Option<&str>, source: u64) -> Result<()> {
    if let Some(target) = target {
        if target
            .parse::<u64>()
            .context("invalid downstream cluster ID")?
            == source
        {
            return Err(SameCluster.into());
        }
    }
    Ok(())
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Plan {
    pub token: String,
    pub ts: u64,
    // Previous releases put the full JSON schema here.
    #[serde(default, skip_serializing_if = "Value::is_null")]
    schema: Value,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub schema_ref: Option<crate::presence::SchemaRecord>,
}
impl Plan {
    pub async fn applied(&self, down: &mut MySqlConnection, feed: &str) -> Result<bool> {
        let token: Option<String> = sqlx::query_scalar(
            "SELECT CAST(token AS CHAR) FROM tidb_cdc.resume_markers WHERE feed=?",
        )
        .bind(feed)
        .fetch_optional(down)
        .await?;
        Ok(token.as_deref() == Some(self.token.as_str()))
    }
    pub fn new(
        token: String,
        ts: u64,
        tables: Vec<Value>,
        views: Vec<Value>,
        filter: Option<crate::filter::Spec>,
        config: &worker::Config,
    ) -> Result<Self> {
        let schema = if let Some(filter) = filter {
            serde_json::to_value(Catalog::baseline(config, &filter, tables, views)?)?
        } else {
            ensure!(tables.len() <= 1, "historical table name is ambiguous");
            match tables.into_iter().next() {
                Some(schema) => schema,
                None => {
                    let (db, name) = config
                        .table
                        .split_once('.')
                        .context("TABLE must be db.table")?;
                    serde_json::from_str(
                        &Table::absent_mode(db, name, config.force_replicate).fingerprint,
                    )?
                }
            }
        };
        Ok(Self {
            token,
            ts,
            schema,
            schema_ref: None,
        })
    }

    pub(crate) fn encode_snapshot(&self) -> Result<Vec<u8>> {
        ensure!(
            self.schema_ref.is_none() && !self.schema.is_null(),
            "missing inline resume schema"
        );
        crate::catalog::native::encode_snapshot(&(&self.token, self.ts, &self.schema))
    }

    pub(crate) fn publish(&mut self, record: crate::presence::SchemaRecord) {
        self.schema = Value::Null;
        self.schema_ref = Some(record);
    }

    pub(crate) async fn load_schema<T: serde::de::DeserializeOwned>(
        &self,
        shared: Option<&crate::presence::ManifestStore>,
    ) -> Result<T> {
        let Some(data) = &self.schema_ref else {
            ensure!(!self.schema.is_null(), "missing resume schema");
            return Ok(serde_json::from_value(self.schema.clone())?);
        };
        ensure!(self.schema.is_null(), "ambiguous resume schema");
        let bytes = shared
            .context("missing shared resume store")?
            .resume_snapshot(data)
            .await?;
        let (token, ts, schema): (String, u64, T) =
            serde_json::from_reader(zstd::stream::Decoder::new(bytes.as_slice())?)?;
        ensure!(
            token == self.token && ts == self.ts,
            "resume snapshot identity mismatch"
        );
        Ok(schema)
    }

    pub async fn apply(
        &self,
        down: &mut MySqlConnection,
        feed: &str,
        sql_target: bool,
        schema: Value,
    ) -> Result<()> {
        worker::metadata(down).await?;
        let mut tx = down.begin().await?;
        let saved: Option<String> = sqlx::query_scalar(
            "SELECT CAST(token AS CHAR) FROM tidb_cdc.resume_markers WHERE feed=? FOR UPDATE",
        )
        .bind(feed)
        .fetch_optional(&mut *tx)
        .await?;
        if saved.as_deref() == Some(self.token.as_str()) {
            tx.commit().await?;
            return Ok(());
        }
        let prefix = format!("{feed}/table/");
        // An explicit rewind asks the sink to redeliver these DDL events.
        // finish_resume has drained target jobs before removing their identity.
        sqlx::query("DELETE FROM tidb_cdc.ddl_jobs WHERE feed=? AND ts>?")
            .bind(feed)
            .bind(self.ts)
            .execute(&mut *tx)
            .await?;
        // These tables are the disposable decoding/progress state of this
        // feed. User tables and reservations of older names remain intact.
        for table in [
            "dml_commits",
            "pending_syncpoints",
            "span_checkpoints",
            "pending_ddl",
            "exchange_intents",
            "schema_history",
            "snapshots",
            "checkpoints",
        ] {
            sqlx::query(&format!(
                "DELETE FROM tidb_cdc.{table} WHERE feed=? OR LEFT(feed,?)=?"
            ))
            .bind(feed)
            .bind(prefix.len() as u64)
            .bind(&prefix)
            .execute(&mut *tx)
            .await?;
        }
        let mut members = vec![(feed.to_owned(), schema.clone())];
        if crate::catalog::is_catalog(&schema) {
            let catalog: Catalog = serde_json::from_value(schema)?;
            if sql_target {
                for view in &catalog.views {
                    let (db, name) = crate::view_ddl::name(view)?;
                    worker::track_table(&mut tx, feed, db, name).await?;
                }
            }
            for member in catalog.tables {
                members.push((format!("{feed}/table/{}", member.key), member.schema));
            }
        }
        for (key, schema) in members {
            if sql_target && !crate::catalog::is_catalog(&schema) {
                let table = Table::from_value(&schema, "", "")?;
                worker::track_table(&mut tx, feed, &table.db, &table.name).await?;
            }
            let schema = serde_json::to_string(&schema)?;
            sqlx::query("INSERT INTO tidb_cdc.checkpoints VALUES(?,?,?)")
                .bind(&key)
                .bind(self.ts)
                .bind(&schema)
                .execute(&mut *tx)
                .await?;
            sqlx::query("INSERT INTO tidb_cdc.schema_history VALUES(?,?,?)")
                .bind(&key)
                .bind(self.ts)
                .bind(&schema)
                .execute(&mut *tx)
                .await?;
            sqlx::query("INSERT INTO tidb_cdc.snapshots(feed,ts,done) VALUES(?,?,1)")
                .bind(&key)
                .bind(self.ts)
                .execute(&mut *tx)
                .await?;
        }
        sqlx::query("REPLACE INTO tidb_cdc.resume_markers VALUES(?,?)")
            .bind(feed)
            .bind(&self.token)
            .execute(&mut *tx)
            .await?;
        tx.commit().await?;
        Ok(())
    }
}
