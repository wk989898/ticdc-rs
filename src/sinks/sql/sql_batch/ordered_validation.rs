//! Reuse a verified target shape only inside one ordered delivery window.
use crate::{codec::Table, worker::Control};
use anyhow::Result;
use sha2::{Digest, Sha256};
use sqlx::{MySqlConnection, Row};
use std::collections::HashMap;

#[derive(Default)]
pub(crate) struct Window {
    // The table slice and target routing are immutable throughout this window.
    definitions: HashMap<usize, [u8; 32]>,
}

// A successful SELECT takes a transactional metadata lock before we inspect
// the definition. Even a cache hit must hold that lock until COMMIT. Never
// infer target schema stability from the upstream catalog or an elapsed TTL.
async fn definition(down: &mut MySqlConnection, table: &Table) -> Result<Option<[u8; 32]>> {
    let name = table.target_qualified();
    let probe = format!("SELECT 1 FROM {name} LIMIT 0");
    if let Err(error) = sqlx::Executor::execute(&mut *down, probe.as_str()).await {
        // An account with only write privileges can still use full validation.
        // Let that path also diagnose a missing target as a schema mismatch.
        let error = anyhow::Error::from(error);
        if matches!(crate::sql_writer::number(&error), Some(1142 | 1143 | 1146)) {
            return Ok(None);
        }
        return Err(error);
    }
    let show = format!("SHOW CREATE TABLE {name}");
    let row = sqlx::Executor::fetch_one(&mut *down, show.as_str()).await?;
    if row.columns().len() != 2 {
        return Ok(None);
    }
    let ddl: String = row.try_get(1)?;
    Ok(Some(Sha256::digest(ddl.as_bytes()).into()))
}

pub(super) async fn validate(
    down: &mut MySqlConnection,
    feed: &str,
    index: usize,
    table: &Table,
    control: &mut Control,
    check_jobs: &mut bool,
) -> Result<()> {
    // A pending DDL or adoption needs the original per-table state machine.
    // Check once per transaction, in the same snapshot as target validation.
    if *check_jobs && control.sql_writer.ordered_schemas.is_some() {
        *check_jobs = false;
        if crate::ddl_job::has_pending(down, feed).await? {
            control.sql_writer.ordered_schemas = None;
        }
    }
    if let Some(window) = &mut control.sql_writer.ordered_schemas {
        if let Some(current) = definition(down, table).await? {
            if window.definitions.get(&index) != Some(&current) {
                crate::ddl::validate(down, table).await?;
                window.definitions.insert(index, current);
            }
            return Ok(());
        }
        control.sql_writer.ordered_schemas = None;
    }
    crate::bdr::validate_target(down, feed, table, control).await
}
