//! Native BDR excludes replicated DML while still observing every schema job.
use crate::codec::Table;
use anyhow::{ensure, Result};
use serde_json::Value;

pub(crate) fn skip_ddl(enabled: bool, job: &Value) -> bool {
    enabled && job["bdr_role"].as_str() != Some("primary")
}

pub(crate) fn filter_loop(enabled: bool, tables: &[&Table]) -> Result<bool> {
    if !enabled {
        return Ok(false);
    }
    let jobs = tables
        .iter()
        .filter(|table| table.db == "mysql" && table.name == "tidb_ddl_job")
        .count();
    // Managed log-service subscriptions have one table per path. Mixing a
    // filtered data range with the unfiltered job range would lose schema jobs.
    ensure!(
        jobs == 0 || jobs == tables.len(),
        "BDR data and DDL jobs require separate source subscriptions"
    );
    Ok(jobs == 0)
}

// A checkpoint catalog may lag DDL that the primary has already executed.
// This is a retry signal, never evidence that target validation succeeded.
#[derive(Debug)]
pub(crate) struct Catchup(String);
impl std::fmt::Display for Catchup {
    fn fmt(&self, out: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        out.write_str(&self.0)
    }
}
impl std::error::Error for Catchup {}

fn same_table(before: &Table, mut current: Table) -> Result<Table> {
    ensure!(
        before.present()
            && current.id == before.id
            && current.db == before.db
            && current.name == before.name,
        "BDR source table identity changed during schema catchup"
    );
    current.set_target(crate::table_route::Name::new(
        before.target_db(),
        before.target_name(),
    ))?;
    Ok(current)
}

pub(crate) async fn validate_target(
    down: &mut sqlx::MySqlConnection,
    feed: &str,
    table: &Table,
    control: &crate::worker::Control,
) -> Result<()> {
    match crate::ddl_job::validate(down, feed, table).await {
        Ok(()) => Ok(()),
        Err(error) if control.bdr_mode => {
            validate_later_target(down, feed, table, control, error).await
        }
        Err(error) => Err(error),
    }
}

pub(crate) async fn validate_later_target(
    down: &mut sqlx::MySqlConnection,
    feed: &str,
    before: &Table,
    control: &crate::worker::Control,
    original: anyhow::Error,
) -> Result<()> {
    let result: Result<()> = async {
        let mut url = reqwest::Url::parse(&control.source_status)?;
        url.path_segments_mut()
            .map_err(|_| anyhow::anyhow!("invalid BDR Source status URL"))?
            .clear()
            .extend(["schema", &before.db, &before.name]);
        let http = control
            .tls
            .http()
            .timeout(std::time::Duration::from_secs(5))
            .build()?;
        let current = Table::load_mode(
            &http,
            url.as_str(),
            &before.db,
            &before.name,
            before.force_replicate,
        )
        .await?;
        let current = same_table(before, current)?;
        crate::ddl_job::validate(down, feed, &current).await?;
        log::info!(
            "BDR target matches current Source schema beyond checkpoint catalog table={}",
            before.qualified
        );
        Ok(())
    }
    .await;
    result.map_err(|error|Catchup(format!("BDR schema propagation pending for {}: checkpoint schema: {original:#}; current Source schema: {error:#}",before.qualified)).into())
}

#[cfg(test)]
#[path = "bdr/tests.rs"]
mod tests;
