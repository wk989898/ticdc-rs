//! Desired selection is persisted first; this registry transaction consumes it once.
use super::*;

impl Catalog {
    pub(super) fn reselected(
        &self,
        spec: &Spec,
        selected: Snapshot,
        config: &Config,
    ) -> Result<Self> {
        let mut after = self.clone();
        after.filter = spec.clone();
        after.table_route = config.table_route.clone();
        // Reprojection always starts with source identity. This also removes
        // saved targets when the new configuration removes the last rule.
        for member in &mut after.tables {
            let table = member.table()?;
            if let std::borrow::Cow::Owned(source) = table.source_table()? {
                member.set(&source)?;
            }
        }
        let tables = selected
            .tables
            .iter()
            .map(|v| Table::from_value(v, "", ""))
            .collect::<Result<Vec<_>>>()?;
        after
            .tables
            .retain(|member| tables.iter().any(|table| member.schema["id"] == table.id));
        for table in tables {
            if let Some(member) = after.tables.iter().find(|m| m.schema["id"] == table.id) {
                let saved = member.table()?;
                ensure!(
                    saved.db == table.db
                        && saved.name == table.name
                        && saved.physical == table.physical,
                    "historical selection differs from the retained physical table"
                );
                continue;
            }
            let key = after.add(&table)?;
            after
                .tables
                .iter_mut()
                .find(|m| m.key == key)
                .unwrap()
                .filtered_data = config.event_filter.compile()?.divergent(&table);
        }
        after.views = selected.views;
        for view in &mut after.views {
            let name = crate::view_ddl::name(view)?;
            if let Some(saved) = self
                .views
                .iter()
                .find(|v| crate::view_ddl::name(v).ok() == Some(name))
            {
                *view = saved.clone();
            }
        }
        after.route_tables()?;
        Ok(after)
    }
}

pub(super) async fn apply(
    down: &mut MySqlConnection,
    feed: &str,
    ts: u64,
    before: &Catalog,
    after: &Catalog,
    sql_target: bool,
) -> Result<()> {
    let mut tx = crate::sql_sink::begin_metadata(down).await?;
    lock(&mut tx, feed, ts).await?;
    let saved: String =
        sqlx::query_scalar("SELECT schema_json FROM tidb_cdc.checkpoints WHERE feed=?")
            .bind(feed)
            .fetch_one(&mut *tx)
            .await?;
    let saved: Value = serde_json::from_str(&saved)?;
    let next = serde_json::to_value(after)?;
    if saved == next {
        tx.commit().await?;
        return Ok(());
    }
    ensure!(
        saved == serde_json::to_value(before)?,
        "selection catalog changed concurrently"
    );
    let pending: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM tidb_cdc.pending_ddl WHERE feed=?")
        .bind(feed)
        .fetch_one(&mut *tx)
        .await?;
    ensure!(
        pending == 0,
        "selection update has an unfinished DDL intent"
    );
    let ahead: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM (SELECT ts FROM tidb_cdc.dml_commits WHERE feed=? AND ts>? \
         UNION ALL SELECT ts FROM tidb_cdc.span_checkpoints WHERE feed=? AND ts>?) acknowledged",
    )
    .bind(feed)
    .bind(ts)
    .bind(feed)
    .bind(ts)
    .fetch_one(&mut *tx)
    .await?;
    ensure!(
        ahead == 0,
        "selection update must first drain acknowledged SQL progress"
    );
    for member in &before.tables {
        if after.tables.iter().any(|m| m.key == member.key) {
            continue;
        }
        let key = child(feed, member.key);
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
            sqlx::query(&format!("DELETE FROM tidb_cdc.{table} WHERE feed=?"))
                .bind(&key)
                .execute(&mut *tx)
                .await?;
        }
        sqlx::query("DELETE FROM tidb_cdc.span_checkpoints WHERE feed=? AND table_id=?")
            .bind(feed)
            .bind(member.table()?.id)
            .execute(&mut *tx)
            .await?;
    }
    for member in &after.tables {
        if let Some(previous) = before.tables.iter().find(|m| m.key == member.key) {
            if previous.schema != member.schema {
                let key = child(feed, member.key);
                let actual: u64 = sqlx::query_scalar(
                    "SELECT ts FROM tidb_cdc.checkpoints WHERE feed=? FOR UPDATE",
                )
                .bind(&key)
                .fetch_one(&mut *tx)
                .await?;
                ensure!(actual <= ts, "route update has uncommitted child progress");
                sqlx::query("UPDATE tidb_cdc.checkpoints SET schema_json=? WHERE feed=?")
                    .bind(member.schema.to_string())
                    .bind(&key)
                    .execute(&mut *tx)
                    .await?;
                sqlx::query("INSERT INTO tidb_cdc.schema_history VALUES(?,?,?) ON DUPLICATE KEY UPDATE schema_json=VALUES(schema_json)")
                    .bind(&key).bind(ts).bind(member.schema.to_string()).execute(&mut *tx).await?;
                if sql_target {
                    let table = member.table()?;
                    worker::track_table(&mut tx, feed, table.target_db(), table.target_name())
                        .await?;
                }
            }
            continue;
        }
        let table = member.table()?;
        if sql_target {
            worker::track_table(&mut tx, feed, table.target_db(), table.target_name()).await?;
        }
        insert_member(&mut tx, feed, member, ts, true).await?;
    }
    if sql_target {
        for view in &after.views {
            let (db, name) = crate::view_ddl::name(view)?;
            let target = after.table_route.compile()?.route(db, name)?;
            worker::track_table(&mut tx, feed, &target.schema, &target.table).await?;
        }
    }
    let schema = serde_json::to_string(after)?;
    sqlx::query("UPDATE tidb_cdc.checkpoints SET schema_json=? WHERE feed=?")
        .bind(&schema)
        .bind(feed)
        .execute(&mut *tx)
        .await?;
    sqlx::query("INSERT INTO tidb_cdc.schema_history VALUES(?,?,?) ON DUPLICATE KEY UPDATE schema_json=VALUES(schema_json)")
        .bind(feed).bind(ts).bind(&schema).execute(&mut *tx).await?;
    tx.commit().await?;
    log::info!(
        "selection catalog committed feed={feed} checkpoint={ts} tables={}",
        after.tables.len()
    );
    Ok(())
}

#[cfg(test)]
#[path = "reselect/tests.rs"]
mod tests;
