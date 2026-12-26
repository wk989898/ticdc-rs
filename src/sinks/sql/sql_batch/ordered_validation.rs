//! Reuse a verified target shape only inside one ordered delivery window.
use crate::{codec::Table, worker::Control};
use anyhow::Result;
use futures_util::TryStreamExt;
use sha2::{Digest, Sha256};
use sqlx::{Executor, MySqlConnection, Row};
use std::collections::{HashMap, HashSet};

#[derive(Default)]
pub(crate) struct Window {
    // The table slice and target routing are immutable throughout this window.
    definitions: HashMap<usize, [u8; 32]>,
    // Set after checking pending jobs for a fenced, DDL-free window.
    pub(crate) ddl_checked: bool,
}

impl Window {
    /// Validate under the same metadata lock used to take the fingerprint.
    /// Each concurrent transaction must pin the identical definition again.
    pub(crate) async fn register(
        &mut self,
        down: &mut MySqlConnection,
        index: usize,
        table: &Table,
    ) -> Result<bool> {
        let Some(digest) = definition(down, table).await? else {
            return Ok(false);
        };
        crate::ddl::validate(down, table).await?;
        self.definitions.insert(index, digest);
        Ok(true)
    }

    /// Reacquire metadata locks and compare the definitions already verified
    /// in this window. Limit both the statement size and the number of tables.
    /// A miss falls through to the original per-table validation path.
    pub(crate) async fn cached_tables(
        &self,
        down: &mut MySqlConnection,
        tables: &[&Table],
        physical: &HashMap<i64, usize>,
        touched: impl ExactSizeIterator<Item = i64>,
        max_packet: u64,
    ) -> Result<HashSet<usize>> {
        if !self.ddl_checked || touched.len() > 8 {
            return Ok(HashSet::new());
        }
        let mut ids: Vec<_> = touched.map(|id| physical[&id]).collect();
        ids.sort_unstable();
        ids.dedup();
        if ids.is_empty() || !ids.iter().all(|id| self.definitions.contains_key(id)) {
            return Ok(HashSet::new());
        }
        let probe = Probe::new(tables, ids, false);
        Ok(if self.matches(down, &probe, max_packet).await? {
            probe.ids.into_iter().collect()
        } else {
            HashSet::new()
        })
    }

    pub(crate) async fn matches(
        &self,
        down: &mut MySqlConnection,
        probe: &Probe,
        max_packet: u64,
    ) -> Result<bool> {
        if !self.ddl_checked
            || probe.ids.is_empty()
            || probe.ids.len() > 8
            || !probe.ids.iter().all(|id| self.definitions.contains_key(id))
            || probe.sql.len() as u64 + 1 >= max_packet
        {
            return Ok(false);
        }
        // LIMIT 0 contributes no rows. Consume every SHOW result, including
        // any error at the end of the packet, before authorizing a cache hit.
        let mut rows = down.fetch(probe.sql.as_str());
        let mut expected = probe.ids.iter();
        let mut need_count = probe.check_triggers;
        let mut matched = true;
        loop {
            match rows.try_next().await {
                Ok(Some(row)) => {
                    if let Some(id) = expected.next() {
                        if row.columns().len() != 2 {
                            matched = false;
                            continue;
                        }
                        let ddl: String = row.try_get(1)?;
                        let digest: [u8; 32] = Sha256::digest(ddl.as_bytes()).into();
                        matched &= self.definitions[id] == digest;
                    } else if need_count && row.columns().len() == 1 {
                        need_count = false;
                        matched &= row.try_get::<i64, _>(0)? == 0;
                    } else {
                        matched = false;
                    }
                }
                Ok(None) => {
                    return Ok(matched && !need_count && expected.next().is_none());
                }
                Err(error) => {
                    let error = anyhow::Error::from(error);
                    if matches!(crate::sql_writer::number(&error), Some(1142 | 1143 | 1146)) {
                        return Ok(false);
                    }
                    return Err(error);
                }
            }
        }
    }
}

// Cache the statement text only. Each transaction executes the complete
// probe in its own session, taking metadata locks before reading triggers.
pub(crate) struct Probe {
    ids: Vec<usize>,
    check_triggers: bool,
    sql: String,
}

impl Probe {
    fn new(tables: &[&Table], ids: Vec<usize>, check_triggers: bool) -> Self {
        use std::fmt::Write;
        let mut sql = String::new();
        for &id in &ids {
            let name = tables[id].target_qualified();
            write!(
                sql,
                "SELECT 1 FROM {name} LIMIT 0;SHOW CREATE TABLE {name};"
            )
            .unwrap();
        }
        if check_triggers {
            sql.push_str("SELECT COUNT(*) FROM information_schema.triggers WHERE (event_object_schema,event_object_table) IN (");
            for (i, &id) in ids.iter().enumerate() {
                if i != 0 {
                    sql.push(',');
                }
                // Hex literals avoid any dependence on SQL mode or escaping
                // of quotes/backslashes in database and table names.
                write!(
                    sql,
                    "(_utf8mb4 X'{}',_utf8mb4 X'{}')",
                    hex::encode(tables[id].target_db()),
                    hex::encode(tables[id].target_name())
                )
                .unwrap();
            }
            sql.push(')');
        }
        Self {
            ids,
            check_triggers,
            sql,
        }
    }

    pub(crate) fn for_parallel(tables: &[&Table], ids: &std::collections::BTreeSet<usize>) -> Self {
        Self::new(tables, ids.iter().copied().collect(), true)
    }

    pub(crate) fn covers(&self, ids: &std::collections::BTreeSet<usize>) -> bool {
        self.check_triggers && self.ids.iter().eq(ids.iter())
    }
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
        let checked = control
            .sql_writer
            .ordered_schemas
            .as_ref()
            .is_some_and(|w| w.ddl_checked);
        if !checked && !control.native_sql() && crate::ddl_job::has_pending(down, feed).await? {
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

#[cfg(test)]
mod tests {
    use super::*;
    use sqlx::Connection;

    #[test]
    fn parallel_probe_encodes_names_and_requires_the_same_tables() {
        let table = Table::absent("a'b", r"t\中");
        let ids = std::collections::BTreeSet::from([0]);
        let probe = Probe::for_parallel(&[&table], &ids);
        assert!(probe.covers(&ids));
        assert!(!probe.covers(&std::collections::BTreeSet::from([1])));
        assert!(probe
            .sql
            .ends_with("((_utf8mb4 X'612762',_utf8mb4 X'745ce4b8ad'))"));
        assert!(
            probe.sql.find("SHOW CREATE TABLE").unwrap()
                < probe.sql.find("information_schema.triggers").unwrap()
        );
    }

    #[tokio::test]
    #[ignore = "requires a disposable MySQL 8 target via HISTORY_TEST_DOWNSTREAM"]
    async fn ordered_cached_tables_require_every_definition_under_lock() -> Result<()> {
        let mut down = MySqlConnection::connect(&std::env::var("HISTORY_TEST_DOWNSTREAM")?).await?;
        crate::worker::metadata(&mut down).await?;
        let mut a = Table::absent("tidb_cdc", "ordered_cache_a");
        let mut b = Table::absent("tidb_cdc", "ordered_cache_b");
        a.physical = vec![10, 11];
        b.physical = vec![12];
        let tables = [&a, &b];
        let physical = Table::record_table_index(tables);
        let mut window = Window::default();
        for (i, table) in tables.iter().enumerate() {
            down.execute(
                format!(
                    "CREATE TEMPORARY TABLE {} (id INT PRIMARY KEY)",
                    table.target_qualified()
                )
                .as_str(),
            )
            .await?;
            window
                .definitions
                .insert(i, definition(&mut down, table).await?.unwrap());
        }
        let mut tx = down.begin().await?;
        let ids = || [12, 11, 10].into_iter();
        assert!(window
            .cached_tables(&mut tx, &tables, &physical, ids(), 4096)
            .await?
            .is_empty());
        window.ddl_checked = true;
        let probe = Probe::for_parallel(&tables, &std::collections::BTreeSet::from([0, 1]));
        assert!(!window.matches(&mut tx, &probe, 1).await?);
        assert!(window.matches(&mut tx, &probe, 4096).await?);
        assert!(window
            .cached_tables(&mut tx, &tables, &physical, ids(), 1)
            .await?
            .is_empty());
        assert_eq!(
            window
                .cached_tables(&mut tx, &tables, &physical, ids(), 4096)
                .await?,
            HashSet::from([0, 1])
        );
        tx.commit().await?;
        down.execute("ALTER TABLE tidb_cdc.ordered_cache_b ADD COLUMN n INT")
            .await?;
        let mut tx = down.begin().await?;
        assert!(window
            .cached_tables(&mut tx, &tables, &physical, ids(), 4096)
            .await?
            .is_empty());
        assert!(!window.matches(&mut tx, &probe, 4096).await?);
        tx.rollback().await?;
        Ok(())
    }
}
