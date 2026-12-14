use super::{state, Ddl, Job, MissingJob};
use crate::{codec::Table, sql_control::Session};
use anyhow::{ensure, Result};
use sqlx::MySqlConnection;

pub(super) fn plain(ddl: &Ddl) -> bool {
    ddl.job["type"] == 11
        && ddl.table.id > 0
        && ddl.query == format!("TRUNCATE TABLE {}", ddl.table.qualified)
}

pub(super) fn same_intent(ddl: &Ddl, job: &Job) -> bool {
    job.submitted
        && !job.done
        && job.id.is_none()
        && job.adoption.is_none()
        && job.session_id != 0
        && job.target_table_id.is_some_and(|id| id > 0)
        && job.ts == ddl.ts
        && job.query == ddl.query
        && job.db == ddl.table.target_db()
        && job.table == ddl.table.target_name()
}

pub(super) async fn target(
    down: &mut MySqlConnection,
    db: &str,
    name: &str,
) -> Result<Option<u64>> {
    Ok(sqlx::query_scalar(
        "SELECT CAST(TIDB_TABLE_ID AS UNSIGNED) FROM information_schema.tables WHERE table_schema=? AND table_name=? AND table_type='BASE TABLE'",
    )
    .bind(db)
    .bind(name)
    .fetch_optional(down)
    .await?
    .flatten())
}

pub(super) async fn reconcile(
    connection: &mut Session,
    feed: &str,
    job: &mut Job,
    schema: &Table,
) -> Result<String> {
    #[cfg(test)]
    super::replay_tests::after_missing(feed).await;
    connection.check_managed_admission().await?;
    let (checkpoint, session): (u64, u64) =
        sqlx::query_as("SELECT ts,CONNECTION_ID() FROM tidb_cdc.checkpoints WHERE feed=?")
            .bind(feed)
            .fetch_one(&mut **connection)
            .await?;
    ensure!(
        checkpoint < job.ts,
        "cannot replay TRUNCATE after its checkpoint"
    );
    ensure!(
        session != job.session_id,
        "TRUNCATE submission session is still held"
    );

    // Claiming the DDL role fences the old registered session. Confirm the
    // registration and the TiDB process are gone, then read job history again.
    let old_processes: u64 = sqlx::query_scalar(
        "SELECT CAST(COUNT(*) AS UNSIGNED) FROM information_schema.cluster_processlist WHERE ID=?",
    )
    .bind(job.session_id)
    .fetch_one(&mut **connection)
    .await?;
    ensure!(
        sqlx::query("SHOW WARNINGS")
            .fetch_all(&mut **connection)
            .await?
            .is_empty(),
        "could not confirm the prior TiDB TRUNCATE session exited"
    );
    let old_registrations: u64 = sqlx::query_scalar(
        "SELECT CAST(COUNT(*) AS UNSIGNED) FROM tidb_cdc.worker_connections WHERE session_id=?",
    )
    .bind(job.session_id)
    .fetch_one(&mut **connection)
    .await?;
    ensure!(
        old_processes == 0 && old_registrations == 0,
        "prior TiDB TRUNCATE session has not drained"
    );

    match state(connection, feed, job, true, Some(schema), None).await {
        Ok(status) => return Ok(status),
        Err(error) if error.is::<MissingJob>() => (),
        Err(error) => return Err(error),
    }
    ensure!(
        target(connection, &job.db, &job.table).await? == job.target_table_id,
        "downstream table incarnation changed during unresolved TRUNCATE"
    );
    connection.check_managed_admission().await?;
    let changed = sqlx::query("UPDATE tidb_cdc.ddl_jobs j JOIN tidb_cdc.checkpoints c ON c.feed=j.feed SET j.submitted=FALSE WHERE j.feed=? AND j.ts=? AND j.query_hash=? AND j.query_text=? AND j.db_name=? AND j.table_name=? AND j.job_floor=? AND j.job_id IS NULL AND j.session_id=? AND j.target_table_id=? AND j.submitted=TRUE AND j.done=FALSE AND c.ts<j.ts")
        .bind(feed).bind(job.ts).bind(&job.hash).bind(&job.query).bind(&job.db).bind(&job.table)
        .bind(job.floor).bind(job.session_id).bind(job.target_table_id)
        .execute(&mut **connection).await?.rows_affected();
    ensure!(
        changed == 1,
        "TRUNCATE replay intent changed during admission"
    );
    job.submitted = false;
    log::info!(
        "retry fenced TRUNCATE feed={feed} source_ts={} table={}.{}",
        job.ts,
        job.db,
        job.table
    );
    Ok(String::new())
}

pub(crate) async fn ensure_metadata(down: &mut MySqlConnection) -> Result<()> {
    if sqlx::query("SHOW COLUMNS FROM tidb_cdc.ddl_jobs WHERE Field='target_table_id'")
        .fetch_optional(&mut *down)
        .await?
        .is_some()
    {
        return Ok(());
    }
    let result = sqlx::query(
        "ALTER TABLE tidb_cdc.ddl_jobs ADD COLUMN target_table_id BIGINT UNSIGNED NULL",
    )
    .execute(&mut *down)
    .await;
    if let Err(error) = result {
        let code = error
            .as_database_error()
            .and_then(|error| error.try_downcast_ref::<sqlx::mysql::MySqlDatabaseError>())
            .map(|error| error.number());
        if code != Some(1060) {
            return Err(error.into());
        }
    }
    Ok(())
}
