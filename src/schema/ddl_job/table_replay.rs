use super::{recover, state, Ddl, Job, MissingJob};
use crate::sql_control::Session;
use anyhow::{ensure, Result};
use sha2::{Digest, Sha256};
use sqlx::MySqlConnection;

pub(super) fn plain_truncate(ddl: &Ddl) -> bool {
    ddl.job["type"] == 11
        && ddl.table.id > 0
        && ddl.query == format!("TRUNCATE TABLE {}", ddl.table.qualified)
}

pub(super) fn plain_drop(ddl: &Ddl) -> bool {
    ddl.job["type"] == 4
        && ddl.job["table_id"].as_i64().is_some_and(|id| id > 0)
        && !ddl.table.present()
        && ddl.query == format!("DROP TABLE {}", ddl.table.qualified)
}

pub(super) fn needs_table_id(ddl: &Ddl) -> bool {
    plain_truncate(ddl) || plain_drop(ddl)
}

pub(super) fn same_intent(ddl: &Ddl, job: &Job) -> bool {
    job.submitted && matches_intent(ddl, job)
}

fn matches_intent(ddl: &Ddl, job: &Job) -> bool {
    !job.done
        && job.id.is_none()
        && job.adoption.is_none()
        && job.session_id != 0
        && ((needs_table_id(ddl) && job.target_table_id.is_some_and(|id| id > 0))
            || (recover::plain(ddl)
                && job.floor > 0
                && job.target_table_id.is_none_or(|id| id > 0)))
        && job.ts == ddl.ts
        && job.query == ddl.query
        && job.hash == Sha256::digest(ddl.query.as_bytes()).as_slice()
        && job.db == ddl.table.target_db()
        && job.table == ddl.table.target_name()
}

pub(super) async fn prepare(
    connection: &mut Session,
    feed: &str,
    job: &Job,
    ddl: &Ddl,
    replay: bool,
) -> Result<Option<u64>> {
    let Some(expected) = job.target_table_id else {
        return if needs_table_id(ddl) {
            target(connection, &job.db, &job.table).await
        } else {
            Ok(None)
        };
    };
    // A second crash can leave the intent rearmed but not yet sent. The
    // next owner must repeat the checks, including the pinned DROP lookup.
    ensure!(matches_intent(ddl, job), "table DDL replay intent changed");
    if feed.contains(":managed:") {
        ensure!(replay, "table DDL retry requires replay");
        connection.check_managed_admission().await?;
        let checkpoint: u64 =
            sqlx::query_scalar("SELECT ts FROM tidb_cdc.checkpoints WHERE feed=?")
                .bind(feed)
                .fetch_one(&mut **connection)
                .await?;
        ensure!(
            checkpoint < job.ts,
            "cannot retry table DDL after its checkpoint"
        );
    }
    let actual = if recover::plain(ddl) {
        Some(recover::dropped_table(connection, feed, job).await?)
    } else {
        target(connection, &job.db, &job.table).await?
    };
    ensure!(
        actual == Some(expected),
        "downstream table changed before DDL submission"
    );
    Ok(actual)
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
    ddl: &Ddl,
) -> Result<String> {
    let restoring = recover::plain(ddl);
    let kind = if restoring {
        "RECOVER"
    } else if plain_drop(ddl) {
        "DROP TABLE"
    } else {
        "TRUNCATE"
    };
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
        "cannot replay {kind} after its checkpoint"
    );
    ensure!(
        session != job.session_id,
        "{kind} submission session is still held"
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
        "could not confirm the prior TiDB {kind} session exited"
    );
    let old_registrations: u64 = sqlx::query_scalar(
        "SELECT CAST(COUNT(*) AS UNSIGNED) FROM tidb_cdc.worker_connections WHERE session_id=?",
    )
    .bind(job.session_id)
    .fetch_one(&mut **connection)
    .await?;
    ensure!(
        old_processes == 0 && old_registrations == 0,
        "prior TiDB {kind} session has not drained"
    );

    match state(connection, feed, job, true, Some(&ddl.table), None).await {
        Ok(status) => return Ok(status),
        Err(error) if error.is::<MissingJob>() => (),
        Err(error) => return Err(error),
    }
    let target_id = if restoring {
        Some(recover::dropped_table(connection, feed, job).await?)
    } else {
        ensure!(
            target(connection, &job.db, &job.table).await? == job.target_table_id,
            "downstream table incarnation changed during unresolved {kind}"
        );
        job.target_table_id
    };
    connection.check_managed_admission().await?;
    let changed = sqlx::query("UPDATE tidb_cdc.ddl_jobs j JOIN tidb_cdc.checkpoints c ON c.feed=j.feed SET j.submitted=FALSE,j.target_table_id=? WHERE j.feed=? AND j.ts=? AND j.query_hash=? AND j.query_text=? AND j.db_name=? AND j.table_name=? AND j.job_floor=? AND j.job_id IS NULL AND j.session_id=? AND j.target_table_id <=> ? AND j.submitted=TRUE AND j.done=FALSE AND c.ts<j.ts")
        .bind(target_id).bind(feed).bind(job.ts).bind(&job.hash).bind(&job.query).bind(&job.db).bind(&job.table)
        .bind(job.floor).bind(job.session_id).bind(job.target_table_id)
        .execute(&mut **connection).await?.rows_affected();
    ensure!(
        changed == 1,
        "{kind} replay intent changed during admission"
    );
    job.submitted = false;
    job.target_table_id = target_id;
    log::info!(
        "retry fenced {kind} feed={feed} source_ts={} table={}.{}",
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
