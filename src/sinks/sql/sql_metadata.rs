//! Existing metadata objects must remain usable while other sessions hold row
//! locks. MySQL can request exclusive metadata locks even for no-op CREATEs.
use anyhow::Result;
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
    let present: HashSet<String> = sqlx::query_scalar(
        "SELECT CAST(TABLE_NAME AS CHAR) FROM information_schema.tables WHERE TABLE_SCHEMA='tidb_cdc'",
    )
    .fetch_all(&mut *down)
    .await?
    .into_iter()
    .collect();
    for (name, ddl) in tables {
        if !present.contains(*name) {
            down.execute(*ddl).await?;
        }
    }
    Ok(())
}
