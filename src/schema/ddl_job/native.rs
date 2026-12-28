//! A TiDB ALTER can outlive a read timeout. The native catalog persists
//! the source job before submission, without a private downstream job table.
use super::{job_synced, table_replay, Control, Ddl, Fatal, Pending};
use anyhow::Result;
use sqlx::MySqlConnection;
use std::time::Duration;

// Keep the original feed prefix for stale-session fencing. Repeated ALTERs
// with identical SQL (notably unnamed indexes) have different source times.
pub(crate) fn statement(feed: &str, ts: u64, query: &str) -> String {
    crate::worker::ddl_sql(feed, &format!("/*source-ts:{ts}*/ {query}"))
}

type Job = (u64, u64, String);

fn observed(rows: &[Job], previous: Option<u64>) -> Result<Option<&Job>> {
    match rows {
        [] if previous.is_none() => Ok(None),
        [] => Err(Pending("observed native DDL job disappeared".into()).into()),
        [job] if previous.is_none_or(|id| id == job.0) => Ok(Some(job)),
        _ => Err(Fatal("ambiguous native DDL job identity".into()).into()),
    }
}

/// Only replay reaches this point. Read on the reconnected delivery session,
/// never on the socket with the outstanding DDL response. A cancelled job
/// can be retried once rollback finishes. For a multi-schema change only the
/// parent job can prove completion.
pub(crate) async fn reconcile(
    down: &mut MySqlConnection,
    feed: &str,
    ddl: &Ddl,
    statement: &str,
    control: &mut Control,
    pd: &mut crate::source::Pd,
) -> Result<bool> {
    let db = ddl.table.target_db();
    let table = ddl.table.target_name();
    let mut previous = None;
    loop {
        if control.stopped() {
            return Err(crate::worker::Stopped.into());
        }
        if let Some(owner) = &control.authority {
            owner.check().await?;
        }
        let rows: Vec<Job> = sqlx::query_as(
            "SELECT CAST(JOB_ID AS UNSIGNED),CAST(TABLE_ID AS UNSIGNED),CAST(STATE AS CHAR) \
             FROM information_schema.ddl_jobs WHERE DB_NAME=? AND TABLE_NAME=? \
             AND CAST(QUERY AS BINARY)=CAST(? AS BINARY) AND JOB_TYPE NOT LIKE '% /* subjob */' \
             AND STATE NOT IN ('cancelled','rollback done') LIMIT 2",
        )
        .bind(db)
        .bind(table)
        .bind(statement)
        .fetch_all(&mut *down)
        .await?;
        let Some(&(id, target, ref status)) = observed(&rows, previous)? else {
            return Ok(false);
        };
        if job_synced(id, status, &ddl.query, true)? {
            if target == 0 || table_replay::target(down, db, table).await? != Some(target) {
                return Err(Fatal(format!("native DDL job {id} target table changed")).into());
            }
            ddl.validate_result(down)
                .await
                .map_err(|e| crate::ddl::validation_error("completed native DDL job", e))?;
            log::info!(
                "DDL replicate success feed={feed} job={id} source_ts={}",
                ddl.ts
            );
            return Ok(true);
        }
        previous = Some(id);
        control.maintain(pd, feed, ddl.ts - 1).await?;
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn native_ddl_identity_retains_owner_and_separates_repeated_sql() {
        let feed = "7:managed:one";
        let sql = "ALTER TABLE t ADD INDEX (col)";
        let first = statement(feed, 11, sql);
        assert!(first.starts_with("/*ticdc-rs:7:managed:one*/ "));
        assert_eq!(first, statement("7:managed:one/table/42", 11, sql));
        assert_ne!(first, statement(feed, 12, sql));
        assert_ne!(first, statement("7:managed:two", 11, sql));
    }

    #[test]
    fn native_ddl_replay_keeps_the_observed_job_pinned() {
        let rows = [(7, 3, "running".into()), (8, 3, "synced".into())];
        assert_eq!(observed(&[], None).unwrap(), None);
        assert_eq!(observed(&rows[..1], None).unwrap(), Some(&rows[0]));
        assert_eq!(observed(&rows[..1], Some(7)).unwrap(), Some(&rows[0]));
        assert!(observed(&[], Some(7)).unwrap_err().is::<Pending>());
        assert!(observed(&rows[1..], Some(7)).unwrap_err().is::<Fatal>());
        assert!(observed(&rows, None).unwrap_err().is::<Fatal>());
    }
}
