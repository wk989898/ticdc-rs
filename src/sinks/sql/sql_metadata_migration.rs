//! An explicit offline cutover of the legacy Rust control database.
//! Captures using the old binary must be stopped before this command runs.
use crate::compat::collections::BTreeSet;
use anyhow::{ensure, Context, Result};
use serde::Serialize;
use sqlx::{Executor, MySqlConnection};

const LOCK: &str = "ticdc-rs:sql-metadata-schema-migration";
const TABLES: &[&str] = &[
    "checkpoints",
    "pending_syncpoints",
    "span_checkpoints",
    "redo_range_progress",
    "redo_range_roots",
    "sink_bindings",
    "kafka_feeds",
    "kafka_topics",
    "pulsar_topics",
    "mq_topic_groups",
    "storage_feeds",
    "storage_schemas",
    "ddl_witnesses",
    "table_owners",
    "table_members",
    "metadata_versions",
    "span_blocks",
    "pending_ddl",
    "dml_commits",
    "ddl_jobs",
    "ddl_adoptions",
    "exchange_intents",
    "resume_markers",
    "schema_history",
    "snapshots",
    "synced_status",
    "worker_sessions",
    "worker_connections",
    "redo_checkpoints",
    "redo_pending",
    "redo_syncpoints",
    "redo_syncpoint_resets",
];

#[derive(Debug, Serialize)]
pub(crate) struct Migrated {
    moved_tables: Vec<String>,
}

async fn present(down: &mut MySqlConnection, schema: &str) -> Result<BTreeSet<String>> {
    Ok(sqlx::query_scalar::<_, String>(
        "SELECT CAST(TABLE_NAME AS CHAR) FROM information_schema.tables WHERE TABLE_SCHEMA=? AND TABLE_TYPE='BASE TABLE'",
    ).bind(schema).fetch_all(down).await?.into_iter().collect())
}

pub(crate) async fn require_current(down: &mut MySqlConnection) -> Result<()> {
    let old = present(down, "_ticdc_rs").await?;
    ensure!(TABLES.iter().all(|name| !old.contains(*name)),
        "legacy Rust SQL metadata exists; stop all older captures and run ticdc-rs migrate-sql-metadata --downstream MYSQL_URI before upgrading");
    Ok(())
}

async fn columns(down: &mut MySqlConnection, table: &str) -> Result<Vec<String>> {
    Ok(sqlx::query_scalar(
        "SELECT CAST(COLUMN_NAME AS CHAR) FROM information_schema.columns WHERE TABLE_SCHEMA='_ticdc_rs' AND TABLE_NAME=? ORDER BY ORDINAL_POSITION",
    ).bind(table).fetch_all(down).await?)
}

async fn offline(down: &mut MySqlConnection, old: &BTreeSet<String>) -> Result<()> {
    let mut roles = BTreeSet::new();
    for table in ["worker_sessions", "worker_connections"] {
        if old.contains(table) {
            let rows: Vec<String> = sqlx::query_scalar(&format!(
                "SELECT DISTINCT CAST(feed AS CHAR) FROM _ticdc_rs.{table}",
            ))
            .fetch_all(&mut *down)
            .await?;
            roles.extend(rows);
        }
    }
    for role in roles {
        let owner: Option<u64> = sqlx::query_scalar("SELECT CAST(IS_USED_LOCK(?) AS UNSIGNED)")
            .bind(crate::sql_session::name(&role))
            .fetch_one(&mut *down)
            .await?;
        ensure!(
            owner.is_none(),
            "legacy SQL sessions are active; stop all older captures before migrating"
        );
    }
    // These records can contain prepared SQL referring to the old namespace.
    // Drain them with the old binary instead of rewriting accepted DDL or hashes.
    for (table, predicate) in [
        ("pending_ddl", "TRUE"),
        ("ddl_witnesses", "TRUE"),
        ("exchange_intents", "TRUE"),
        ("span_blocks", "TRUE"),
        ("ddl_jobs", "NOT done"),
        ("ddl_adoptions", "NOT done"),
        ("pending_syncpoints", "NOT finished"),
        ("redo_pending", "NOT done"),
    ] {
        if old.contains(table) {
            let pending: u64 = sqlx::query_scalar(&format!(
                "SELECT CAST(COUNT(*) AS UNSIGNED) FROM _ticdc_rs.{table} WHERE {predicate}",
            ))
            .fetch_one(&mut *down)
            .await?;
            ensure!(pending == 0, "legacy {table} has unfinished control state; drain it with the old binary before migrating");
        }
    }
    Ok(())
}

async fn migrate_locked(down: &mut MySqlConnection) -> Result<Migrated> {
    let old = present(down, "_ticdc_rs").await?;
    let selected: Vec<String> = TABLES
        .iter()
        .filter(|name| old.contains(**name))
        .map(|name| (*name).to_owned())
        .collect();
    if selected.is_empty() {
        return Ok(Migrated {
            moved_tables: vec![],
        });
    }
    ensure!(
        old.contains("metadata_versions") && old.contains("checkpoints"),
        "legacy control schema is incomplete or unidentified; refusing to move user tables"
    );
    ensure!(
        columns(down, "metadata_versions").await? == ["name", "version"],
        "legacy metadata_versions has an unexpected shape"
    );
    ensure!(
        columns(down, "checkpoints").await? == ["feed", "ts", "schema_json"],
        "legacy checkpoints has an unexpected shape"
    );
    let version: Option<u32> = sqlx::query_scalar(
        "SELECT version FROM _ticdc_rs.metadata_versions WHERE name='table_members'",
    )
    .fetch_optional(&mut *down)
    .await?;
    ensure!(
        matches!(version, Some(0 | 1)),
        "unidentified legacy SQL metadata version"
    );
    let current = present(down, "tidb_cdc").await?;
    ensure!(
        selected.iter().all(|name| !current.contains(name)),
        "both legacy and current SQL control tables exist; refusing to merge recovery state"
    );
    offline(down, &old).await?;
    down.execute("CREATE DATABASE IF NOT EXISTS tidb_cdc")
        .await?;
    // One cross-schema RENAME moves all selected tables and their rows together. It
    // cannot silently copy a checkpoint without its receipts and session fences.
    let renames = selected
        .iter()
        .map(|name| format!("`_ticdc_rs`.`{name}` TO `tidb_cdc`.`{name}`",))
        .collect::<Vec<_>>()
        .join(",");
    offline(down, &old).await?;
    down.execute(format!("RENAME TABLE {renames}").as_str())
        .await?;
    Ok(Migrated {
        moved_tables: selected,
    })
}

pub(crate) async fn migrate(down: &mut MySqlConnection) -> Result<Migrated> {
    let held: Option<i64> = sqlx::query_scalar("SELECT GET_LOCK(?,0)")
        .bind(LOCK)
        .fetch_one(&mut *down)
        .await?;
    ensure!(held == Some(1), "another SQL metadata migration is active");
    let result = migrate_locked(down).await;
    let released: Option<i64> = sqlx::query_scalar("SELECT RELEASE_LOCK(?)")
        .bind(LOCK)
        .fetch_one(&mut *down)
        .await?;
    ensure!(released == Some(1), "SQL metadata migration lock was lost");
    result
}

fn target(args: &[String]) -> Result<&str> {
    ensure!(
        args.len() == 2 && args[0] == "--downstream",
        "usage: ticdc-rs migrate-sql-metadata --downstream MYSQL_URI"
    );
    ensure!(
        crate::sql_sink::is_sql(&args[1]),
        "SQL metadata migration requires a MySQL-compatible downstream URI"
    );
    Ok(&args[1])
}

pub(crate) async fn command(args: &[String]) -> Result<()> {
    if args == ["--help"] || args == ["-h"] {
        println!("Usage: ticdc-rs migrate-sql-metadata --downstream MYSQL_URI\nStop all older Rust captures first. Unfinished DDL must be drained with the old binary.");
        return Ok(());
    }
    let mut down = crate::sql_sink::connect(target(args)?)
        .await
        .context("connect SQL metadata migration target")?;
    let migrated = migrate(&mut down).await?;
    println!("{}", serde_json::to_string(&migrated)?);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn offline_migration_command_rejects_ambiguous_or_non_sql_targets() {
        for args in [
            vec![],
            vec!["--downstream"],
            vec!["--downstream", "postgres://localhost/db"],
            vec![
                "--downstream",
                "mysql://localhost",
                "--downstream",
                "mysql://other",
            ],
        ] {
            assert!(target(&args.into_iter().map(String::from).collect::<Vec<_>>()).is_err());
        }
        let args = ["--downstream".into(), "mysql://root@127.0.0.1:3306/".into()];
        assert_eq!(target(&args).unwrap(), args[1]);
    }
}
