//! Preserve partition index scope through reconstruction and target validation.
use super::Table;
use anyhow::{ensure, Context, Result};
use serde_json::Value;
use sqlx::MySqlConnection;
use std::collections::{BTreeMap, HashSet};

pub(super) fn suffix(global: bool) -> &'static str {
    if global {
        " /*T![global_index] GLOBAL */"
    } else {
        ""
    }
}

fn expected(table: &Table, ignored: &HashSet<String>) -> Result<BTreeMap<String, bool>> {
    let schema: Value = serde_json::from_str(&table.fingerprint)?;
    let mut expected = BTreeMap::new();
    if table.integer {
        expected.insert("primary".into(), false);
    }
    for index in schema["index_info"].as_array().into_iter().flatten() {
        let name = index["idx_name"]["O"]
            .as_str()
            .context("missing source index name")?
            .to_ascii_lowercase();
        if !ignored.contains(&name) {
            expected.insert(name, index["is_global"] == true);
        }
    }
    expected.retain(|name, _| !ignored.contains(name));
    Ok(expected)
}

fn check(table: &Table, ignored: &HashSet<String>, rows: Vec<(String, u64)>) -> Result<()> {
    let expected = expected(table, ignored)?;
    let mut actual = BTreeMap::new();
    for (name, global) in rows {
        let name = name.to_ascii_lowercase();
        if ignored.contains(&name) {
            continue;
        }
        ensure!(global <= 1, "invalid global index flag");
        if let Some(previous) = actual.insert(name, global == 1) {
            ensure!(previous == (global == 1), "inconsistent global index flags");
        }
    }
    ensure!(
        actual == expected,
        "global index scope mismatch: expected {expected:?}, actual {actual:?}"
    );
    Ok(())
}

// Older TiDB targets cannot expose index scope. Only a proved local schema
// can omit this one capability check; unrelated SQL errors remain errors.
fn legacy_local_scope(
    table: &Table,
    ignored: &HashSet<String>,
    number: u16,
    message: &str,
) -> Result<bool> {
    if number != 1054
        || !message
            .to_ascii_lowercase()
            .starts_with("unknown column 'is_global' in ")
    {
        return Ok(false);
    }
    Ok(expected(table, ignored)?.values().all(|global| !global))
}

pub(crate) async fn validate(
    down: &mut MySqlConnection,
    table: &Table,
    ignored: &HashSet<String>,
    version: &str,
) -> Result<()> {
    if table.partition.is_none() || !version.contains("TiDB") {
        return Ok(());
    }
    // IS_GLOBAL describes logical scope; physical index IDs differ downstream.
    let rows=sqlx::query_as::<_,(String,u64)>("SELECT DISTINCT KEY_NAME,CAST(IS_GLOBAL AS UNSIGNED) FROM information_schema.tidb_indexes WHERE TABLE_SCHEMA=? AND TABLE_NAME=?")
        .bind(table.target_db()).bind(table.target_name()).persistent(false).fetch_all(down).await;
    if let Err(sqlx::Error::Database(error)) = &rows {
        if let Some(error) = error.try_downcast_ref::<sqlx::mysql::MySqlDatabaseError>() {
            if legacy_local_scope(table, ignored, error.number(), error.message())? {
                return Ok(());
            }
        }
    }
    check(table, ignored, rows?)
}

#[cfg(test)]
#[path = "global_index/tests.rs"]
mod tests;
