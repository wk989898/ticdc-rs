//! A flush can contain nonadjacent commits. Every replay reconciles the exact
//! members, so a changed queue boundary never repeats acknowledged weak rows.
use anyhow::{ensure, Result};
use sqlx::{MySql, MySqlConnection, QueryBuilder};
use std::collections::BTreeMap;

pub(super) async fn pending(
    down: &mut MySqlConnection,
    feed: &str,
    root: u64,
    hash: [u8; 32],
    commits: &[u64],
    lock: bool,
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
        if lock {
            let mut q = QueryBuilder::<MySql>::new(
                "INSERT IGNORE INTO tidb_cdc.dml_commits(feed,ts,schema_hash,done) ",
            );
            q.push_values(&chunk, |mut row, ts| {
                row.push_bind(feed)
                    .push_bind(*ts)
                    .push_bind(hash.as_slice())
                    .push("0");
            });
            q.build().execute(&mut *down).await?;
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
        if lock {
            q.push(" FOR UPDATE");
        }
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
            } else {
                ensure!(!lock, "parallel receipt disappeared while locked");
            }
            pending.push(ts);
        }
    }
    Ok(pending)
}
pub(super) async fn finish(down: &mut MySqlConnection, feed: &str, commits: &[u64]) -> Result<()> {
    for chunk in commits.chunks(128) {
        let mut q =
            QueryBuilder::<MySql>::new("UPDATE tidb_cdc.dml_commits SET done=1 WHERE feed=");
        q.push_bind(feed).push(" AND ts IN (");
        {
            let mut list = q.separated(",");
            for ts in chunk {
                list.push_bind(*ts);
            }
        }
        q.push(")");
        ensure!(
            q.build().execute(&mut *down).await?.rows_affected() == chunk.len() as u64,
            "parallel receipt acknowledgement lost a member"
        );
    }
    Ok(())
}

#[cfg(test)]
#[path = "receipts/receipt_isolation_test.rs"]
mod isolation_tests;
