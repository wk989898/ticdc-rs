//! Upgrade compatibility for committed, nonadjacent pre-Coordinator ranges.
//! New dispatchers report completion in memory and never insert SQL receipts.
use anyhow::{ensure, Result};
use sqlx::{MySql, MySqlConnection, QueryBuilder};
use std::collections::BTreeMap;

pub(super) async fn pending(
    down: &mut MySqlConnection,
    feed: &str,
    root: u64,
    hash: [u8; 32],
    commits: &[u64],
) -> Result<Vec<u64>> {
    let mut pending = Vec::new();
    for chunk in commits.chunks(128) {
        let chunk = chunk
            .iter()
            .copied()
            .filter(|ts| *ts > root)
            .collect::<Vec<_>>();
        if chunk.is_empty() {
            continue;
        }
        let mut q = QueryBuilder::<MySql>::new(
            "SELECT ts,done,schema_hash FROM tidb_cdc.dml_commits WHERE feed=",
        );
        q.push_bind(feed).push(" AND ts IN (");
        {
            let mut list = q.separated(",");
            for ts in &chunk {
                list.push_bind(*ts);
            }
        }
        q.push(")");
        let rows: Vec<(u64, bool, Vec<u8>)> = q.build_query_as().fetch_all(&mut *down).await?;
        let rows = rows
            .into_iter()
            .map(|(ts, done, saved)| (ts, (done, saved)))
            .collect::<BTreeMap<_, _>>();
        for ts in chunk {
            if let Some((done, saved)) = rows.get(&ts) {
                ensure!(
                    saved == &hash,
                    "parallel source catalog changed before acknowledgement"
                );
                if *done {
                    continue;
                }
            }
            pending.push(ts);
        }
    }
    Ok(pending)
}
#[cfg(test)]
#[path = "receipts/receipt_isolation_test.rs"]
mod isolation_tests;
