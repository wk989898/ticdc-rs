//! Existing metadata objects must remain usable while other sessions hold row
//! locks. MySQL can request exclusive metadata locks even for no-op CREATEs.
use anyhow::{ensure, Result};
use sqlx::{Executor, MySqlConnection};
use std::collections::HashSet;

pub(crate) async fn ensure(down: &mut MySqlConnection, tables: &[(&str, &str)]) -> Result<()> {
    let exists: u64 = sqlx::query_scalar(
        "SELECT CAST(COUNT(*) AS UNSIGNED) FROM information_schema.schemata WHERE SCHEMA_NAME='tidb_cdc'",
    )
    .fetch_one(&mut *down)
    .await?;
    if exists == 0 {
        down.execute("CREATE DATABASE IF NOT EXISTS tidb_cdc")
            .await?;
    }
    // TiDB can batch concurrent CREATE TABLE IF NOT EXISTS statements.
    // A duplicate name cancels the whole batch, including an unrelated
    // table whose creator still receives success. Re-read the inventory
    // before using it and retry only absent names. A hot reopen still
    // performs a single read and never takes an exclusive metadata lock.
    let mut attempts = 0;
    loop {
        let present: HashSet<String> = sqlx::query_scalar(
            "SELECT CAST(TABLE_NAME AS CHAR) FROM information_schema.tables WHERE TABLE_SCHEMA='tidb_cdc'",
        )
        .fetch_all(&mut *down)
        .await?
        .into_iter()
        .collect();
        let mut created = false;
        for (name, ddl) in tables {
            if !present.contains(*name) {
                ensure!(
                    attempts < 3,
                    "SQL metadata table tidb_cdc.{name} still missing after {attempts} CREATE attempts"
                );
                down.execute(*ddl).await?;
                created = true;
            }
        }
        if !created {
            return Ok(());
        }
        attempts += 1;
    }
}
