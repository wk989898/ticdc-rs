//! TiDB DDL survives the client connection. Persist its identity before sending
//! SQL, and distinguish accepting a running add-index from completing its job.
use crate::{
    ddl::{Ddl, Fatal},
    worker::Control,
};
use anyhow::{bail, ensure, Context, Result};
use serde_json::Value;
use sha2::{Digest, Sha256};
use sqlx::{Executor, MySqlConnection, Row};
use std::collections::HashSet;
use std::time::Duration;

mod adoption;
mod observed_index;
mod truncate;
pub(crate) use truncate::ensure_metadata as ensure_truncate_metadata;
#[cfg(test)]
mod pinned_mysql_writer_tests;
#[cfg(test)]
#[path = "replay_tests.rs"]
pub(crate) mod replay_tests;

/// An untracked job can outlive its submitting client. Retry from the durable
/// frontier until it is identifiable or terminal, without submitting its SQL.
#[derive(Debug)]
pub(crate) struct Pending(pub(crate) String);
impl std::fmt::Display for Pending {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}
impl std::error::Error for Pending {}

#[derive(Debug)]
struct MissingJob {
    feed: String,
    ts: u64,
}
impl std::fmt::Display for MissingJob {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "downstream DDL job is not visible for {} at {}; refusing an uncertain resubmission",
            self.feed, self.ts
        )
    }
}
impl std::error::Error for MissingJob {}

fn normalized(query: &str) -> Result<String> {
    use sqlparser::{
        dialect::MySqlDialect,
        tokenizer::{Token, Tokenizer},
    };
    Ok(Tokenizer::new(&MySqlDialect {}, query)
        .tokenize()?
        .into_iter()
        .filter(|t| !matches!(t, Token::Whitespace(_)))
        .map(|t| t.to_string())
        .collect::<Vec<_>>()
        .join(" "))
}

struct Job {
    ts: u64,
    hash: Vec<u8>,
    query: String,
    db: String,
    table: String,
    floor: u64,
    id: Option<u64>,
    session_id: u64,
    target_table_id: Option<u64>,
    indexes: Vec<String>,
    submitted: bool,
    done: bool,
    adoption: Option<adoption::Proof>,
}

fn replayable_create(ddl: &Ddl, job: &Job, replay: bool) -> bool {
    use sqlparser::{
        ast::{ObjectNamePart, Statement},
        dialect::MySqlDialect,
        parser::Parser,
    };
    if !replay
        || ddl.job["type"] != 3
        || !job.submitted
        || job.done
        || job.id.is_some()
        || job.adoption.is_some()
        || job.ts != ddl.ts
        || job.query != ddl.query
        || job.hash != Sha256::digest(ddl.query.as_bytes()).as_slice()
        || job.db != ddl.table.target_db()
        || job.table != ddl.table.target_name()
    {
        return false;
    }
    let Ok(statements) = Parser::parse_sql(&MySqlDialect {}, &job.query) else {
        return false;
    };
    let [Statement::CreateTable(create)] = statements.as_slice() else {
        return false;
    };
    let [ObjectNamePart::Identifier(db), ObjectNamePart::Identifier(table)] =
        create.name.0.as_slice()
    else {
        return false;
    };
    db.value == job.db
        && table.value == job.table
        && !create.or_replace
        && !create.temporary
        && !create.external
        && !create.unlogged
        && !create.dynamic
        && create.global.is_none()
        && !create.transient
        && !create.volatile
        && !create.iceberg
        && !create.snapshot
        && create.query.is_none()
        && create.like.is_none()
        && create.clone.is_none()
        && create.version.is_none()
        && create.partition_of.is_none()
        && create.location.is_none()
        && create.file_format.is_none()
}

// Only a single named ordinary nonunique index can converge through the
// existing duplicate-name error and full schema proof, without changing rows.
fn replayable_index(ddl: &Ddl, job: &Job, replay: bool) -> bool {
    use sqlparser::{
        ast::{AlterTableOperation, Expr, IndexType, ObjectNamePart, Statement, TableConstraint},
        dialect::MySqlDialect,
        parser::Parser,
    };
    if !replay
        || ddl.job["type"] != 7
        || !job.submitted
        || job.done
        || job.id.is_some()
        || job.adoption.is_some()
        || job.ts != ddl.ts
        || job.query != ddl.query
        || job.hash != Sha256::digest(ddl.query.as_bytes()).as_slice()
        || job.db != ddl.table.target_db()
        || job.table != ddl.table.target_name()
        || job.indexes.len() != 1
    {
        return false;
    }
    let Ok(statements) = Parser::parse_sql(&MySqlDialect {}, &job.query) else {
        return false;
    };
    let [Statement::AlterTable(alter)] = statements.as_slice() else {
        return false;
    };
    let [ObjectNamePart::Identifier(db), ObjectNamePart::Identifier(table)] =
        alter.name.0.as_slice()
    else {
        return false;
    };
    let [AlterTableOperation::AddConstraint {
        constraint: TableConstraint::Index(index),
        not_valid: false,
    }] = alter.operations.as_slice()
    else {
        return false;
    };
    let Some(name) = &index.name else {
        return false;
    };
    if db.value != job.db
        || table.value != job.table
        || alter.if_exists
        || alter.only
        || alter.location.is_some()
        || alter.on_cluster.is_some()
        || alter.table_type.is_some()
        || name.value.is_empty()
        || index.columns.is_empty()
        || !matches!(index.index_type, None | Some(IndexType::BTree))
        || !index.index_options.is_empty()
        || index.columns.iter().any(|c| {
            !matches!(c.column.expr, Expr::Identifier(_))
                || c.column.options != Default::default()
                || c.column.with_fill.is_some()
                || c.operator_class.is_some()
        })
    {
        return false;
    }
    adoption::matching(
        &ddl.table,
        &job.query,
        &job.indexes.iter().cloned().collect(),
    )
    .is_ok_and(|names| names == [name.value.to_ascii_lowercase()])
}

fn replayable_rename(ddl: &Ddl, job: &Job, replay: bool) -> bool {
    replay
        && ddl.single_rename()
        && job.submitted
        && !job.done
        && job.id.is_none()
        && job.adoption.is_none()
        && job.ts == ddl.ts
        && job.query == ddl.query
        && job.hash == Sha256::digest(ddl.query.as_bytes()).as_slice()
        && job.db == ddl.table.target_db()
        && job.table == ddl.table.target_name()
}

// A single-column DROP converges even when the first submission commits
// after the missing-job lookup: the second invocation either removes that
// column or reports it is absent. Do not admit DROP TABLE, TRUNCATE, cascade,
// multi-column/multi-operation statements, or a different physical intent.
fn replayable_drop_column(ddl: &Ddl, job: &Job, replay: bool) -> bool {
    use sqlparser::{
        ast::{AlterTableOperation, ObjectNamePart, Statement},
        dialect::MySqlDialect,
        parser::Parser,
    };
    if !replay
        || ddl.job["type"] != 6
        || !job.submitted
        || job.done
        || job.id.is_some()
        || job.adoption.is_some()
        || job.ts != ddl.ts
        || job.query != ddl.query
        || job.hash != Sha256::digest(ddl.query.as_bytes()).as_slice()
        || job.db != ddl.table.target_db()
        || job.table != ddl.table.target_name()
        || ddl.table.id <= 0
    {
        return false;
    }
    let Ok(statements) = Parser::parse_sql(&MySqlDialect {}, &job.query) else {
        return false;
    };
    let [Statement::AlterTable(alter)] = statements.as_slice() else {
        return false;
    };
    let [ObjectNamePart::Identifier(db), ObjectNamePart::Identifier(table)] =
        alter.name.0.as_slice()
    else {
        return false;
    };
    let [AlterTableOperation::DropColumn {
        column_names,
        drop_behavior: None,
        ..
    }] = alter.operations.as_slice()
    else {
        return false;
    };
    let [column] = column_names.as_slice() else {
        return false;
    };
    db.value == job.db
        && table.value == job.table
        && !alter.if_exists
        && !alter.only
        && alter.location.is_none()
        && alter.on_cluster.is_none()
        && alter.table_type.is_none()
        && !column.value.is_empty()
        && !ddl
            .table
            .columns
            .iter()
            .any(|c| c.name.eq_ignore_ascii_case(&column.value))
}

// A named secondary-index DROP is convergent for the same durable table
// and intent. A late original submission can only remove the same index;
// never convert a primary-key DROP, multi-operation or foreign-key DDL into
// this retry. The complete downstream schema is validated before marking done.
fn replayable_drop_index(ddl: &Ddl, job: &Job, replay: bool) -> bool {
    use sqlparser::{
        ast::{AlterTableOperation, ObjectNamePart, ObjectType, Statement},
        dialect::MySqlDialect,
        parser::Parser,
    };
    if !replay
        || ddl.job["type"] != 8
        || !job.submitted
        || job.done
        || job.id.is_some()
        || job.adoption.is_some()
        || job.ts != ddl.ts
        || job.query != ddl.query
        || job.hash != Sha256::digest(ddl.query.as_bytes()).as_slice()
        || job.db != ddl.table.target_db()
        || job.table != ddl.table.target_name()
        || ddl.table.id <= 0
    {
        return false;
    }
    let Ok(statements) = Parser::parse_sql(&MySqlDialect {}, &job.query) else {
        return false;
    };
    let (target, name) = match statements.as_slice() {
        [Statement::Drop {
            object_type: ObjectType::Index,
            if_exists: false,
            names,
            cascade: false,
            restrict: false,
            purge: false,
            temporary: false,
            table: Some(table),
        }] => {
            let [name] = names.as_slice() else {
                return false;
            };
            let [ObjectNamePart::Identifier(name)] = name.0.as_slice() else {
                return false;
            };
            (table, name)
        }
        [Statement::AlterTable(alter)]
            if !alter.if_exists
                && !alter.only
                && alter.location.is_none()
                && alter.on_cluster.is_none()
                && alter.table_type.is_none() =>
        {
            let [AlterTableOperation::DropIndex { name }] = alter.operations.as_slice() else {
                return false;
            };
            (&alter.name, name)
        }
        _ => return false,
    };
    let [ObjectNamePart::Identifier(db), ObjectNamePart::Identifier(table)] = target.0.as_slice()
    else {
        return false;
    };
    if db.value != job.db
        || table.value != job.table
        || name.value.is_empty()
        || name.value.eq_ignore_ascii_case("PRIMARY")
    {
        return false;
    }
    let Ok(schema) = serde_json::from_str::<Value>(&ddl.table.fingerprint) else {
        return false;
    };
    match &schema["index_info"] {
        Value::Null => true,
        Value::Array(indexes) => indexes.iter().all(|index| {
            index["idx_name"]["O"]
                .as_str()
                .is_some_and(|n| !n.eq_ignore_ascii_case(&name.value))
        }),
        _ => false,
    }
}

async fn reset_missing_convergent(
    connection: &mut crate::sql_control::Session,
    feed: &str,
    job: &mut Job,
    kind: &str,
) -> Result<()> {
    #[cfg(test)]
    replay_tests::after_missing(feed).await;
    connection.check_admission().await?;
    let checkpoint: u64 = sqlx::query_scalar("SELECT ts FROM tidb_cdc.checkpoints WHERE feed=?")
        .bind(feed)
        .fetch_one(&mut **connection)
        .await?;
    ensure!(
        checkpoint < job.ts,
        "cannot replay {kind} after its checkpoint"
    );
    let session: u64 = sqlx::query_scalar("SELECT CONNECTION_ID()")
        .fetch_one(&mut **connection)
        .await?;
    connection.check_admission().await?;
    let changed = sqlx::query("UPDATE tidb_cdc.ddl_jobs SET session_id=?,submitted=FALSE WHERE feed=? AND ts=? AND query_hash=? AND query_text=? AND db_name=? AND table_name=? AND job_floor=? AND job_id IS NULL AND submitted=TRUE AND done=FALSE")
        .bind(session).bind(feed).bind(job.ts).bind(&job.hash).bind(&job.query).bind(&job.db).bind(&job.table).bind(job.floor)
        .execute(&mut **connection).await?.rows_affected();
    ensure!(
        changed == 1,
        "{kind} replay intent changed during admission"
    );
    // Absence cannot prove the original command was never sent. Ordinary
    // CREATE, a single named ordinary ADD INDEX, a single-column DROP,
    // a single named secondary-index DROP, and an exact single-table RENAME converge if they commit late.
    // The full result schema remains
    // mandatory; RENAME additionally proves the old name is absent.
    // Preserve the original job floor so a late job stays discoverable.
    job.submitted = false;
    log::info!(
        "replay convergent {kind} feed={feed} source_ts={} table={}.{}",
        job.ts,
        job.db,
        job.table
    );
    Ok(())
}

pub(crate) async fn has_pending(down: &mut MySqlConnection, feed: &str) -> Result<bool> {
    let pending: i64 = sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM tidb_cdc.ddl_jobs WHERE feed=? AND done=FALSE) \
         OR EXISTS(SELECT 1 FROM tidb_cdc.ddl_adoptions WHERE feed=? AND done=FALSE)",
    )
    .bind(feed)
    .bind(feed)
    .fetch_one(down)
    .await?;
    Ok(pending != 0)
}

async fn load(down: &mut MySqlConnection, feed: &str) -> Result<Vec<Job>> {
    sqlx::query("SELECT ts,query_hash,query_text,db_name,table_name,job_floor,job_id,session_id,target_table_id,index_names,submitted,done,NULL AS proof_json FROM tidb_cdc.ddl_jobs WHERE feed=? AND done=FALSE UNION ALL SELECT ts,query_hash,query_text,db_name,table_name,job_id-1 AS job_floor,job_id,CAST(0 AS UNSIGNED) AS session_id,NULL AS target_table_id,index_names,TRUE AS submitted,done,proof_json FROM tidb_cdc.ddl_adoptions WHERE feed=? AND done=FALSE ORDER BY ts")
        .bind(feed)
        .bind(feed)
        .fetch_all(down)
        .await?
        .into_iter()
        .map(|r| {
            Ok(Job {
                ts: r.try_get("ts")?,
                hash: r.try_get("query_hash")?,
                query: r.try_get("query_text")?,
                db: r.try_get("db_name")?,
                table: r.try_get("table_name")?,
                floor: r.try_get("job_floor")?,
                id: r.try_get("job_id")?,
                session_id: r.try_get("session_id")?,
                target_table_id: r.try_get("target_table_id")?,
                indexes: serde_json::from_str(&r.try_get::<String, _>("index_names")?)?,
                submitted: r.try_get("submitted")?,
                done: r.try_get("done")?,
                adoption: r.try_get::<Option<String>, _>("proof_json")?.map(|s| serde_json::from_str(&s)).transpose()?,
            })
        })
        .collect()
}

fn matching_job(
    query: &str,
    rows: Vec<(u64, String, String, String)>,
    submitted_tag: Option<&str>,
) -> Result<Option<(u64, String)>> {
    let wanted = normalized(query)?;
    let mut matches = Vec::new();
    for (id, kind, status, actual) in rows {
        // TiDB expands a multi-schema job into a parent and subjob rows with
        // the same ID and query. Only the parent proves the entire DDL done.
        if !kind.ends_with(" /* subjob */")
            && submitted_tag.is_none_or(|tag| actual.starts_with(tag))
            && normalized(&actual)? == wanted
        {
            matches.push((id, status));
        }
    }
    ensure!(matches.len() <= 1, "ambiguous downstream DDL job");
    Ok(matches.into_iter().next())
}

fn job_synced(id: u64, status: &str, query: &str, allow_cancelled: bool) -> Result<bool> {
    match status {
        "synced" => Ok(true),
        // TiDB publishes "done" before all servers have loaded the new schema.
        // Keep the dependency pending until a fresh metadata read can verify it.
        "running" | "queueing" | "done" => Ok(false),
        "cancelled" | "rollback done" | "rollingback" | "cancelling" if allow_cancelled => {
            Ok(false)
        }
        _ => Err(Fatal(format!("downstream DDL job {id} is {status}: {query}")).into()),
    }
}

async fn state(
    down: &mut MySqlConnection,
    feed: &str,
    job: &mut Job,
    allow_cancelled: bool,
    schema: Option<&crate::codec::Table>,
    submitted_tag: Option<&str>,
) -> Result<String> {
    let rows = if let Some(proof) = &job.adoption {
        sqlx::query("SELECT CAST(JOB_ID AS UNSIGNED) AS id,CAST(JOB_TYPE AS CHAR) AS kind,CAST(STATE AS CHAR) AS state,CAST(QUERY AS CHAR) AS query FROM information_schema.ddl_jobs WHERE JOB_ID=? AND TABLE_ID=? AND DB_NAME=? AND TABLE_NAME=?")
            .bind(job.id.context("adopted job has no identity")?).bind(proof.table_id).bind(&job.db).bind(&job.table).fetch_all(&mut *down).await?
    } else if let Some(id) = job.id {
        sqlx::query("SELECT CAST(JOB_ID AS UNSIGNED) AS id,CAST(JOB_TYPE AS CHAR) AS kind,CAST(STATE AS CHAR) AS state,CAST(QUERY AS CHAR) AS query FROM information_schema.ddl_jobs WHERE JOB_ID=?")
            .bind(id).fetch_all(&mut *down).await?
    } else {
        sqlx::query("SELECT CAST(JOB_ID AS UNSIGNED) AS id,CAST(JOB_TYPE AS CHAR) AS kind,CAST(STATE AS CHAR) AS state,CAST(QUERY AS CHAR) AS query FROM information_schema.ddl_jobs WHERE JOB_ID>? AND DB_NAME=?")
            .bind(job.floor).bind(&job.db).fetch_all(&mut *down).await?
    };
    let mut rows: Vec<(u64, String, String, String)> = rows
        .into_iter()
        .map(|row| {
            Ok((
                row.try_get("id")?,
                row.try_get("kind")?,
                row.try_get("state")?,
                row.try_get("query")?,
            ))
        })
        .collect::<Result<_>>()?;
    if rows.is_empty() && job.adoption.is_some() {
        rows = adoption::legacy_state(down, job).await?;
    }
    let truncate_tag = job.target_table_id.map(|_| crate::worker::ddl_sql(feed, ""));
    let tag = submitted_tag.or(truncate_tag.as_deref().filter(|tag| !tag.is_empty()));
    let Some((id, status)) = matching_job(&job.query, rows, tag)
        .with_context(|| format!("{feed} at {}", job.ts))?
    else {
        return Err(MissingJob {
            feed: feed.into(),
            ts: job.ts,
        }
        .into());
    };
    job.id = Some(id);
    job.done = job_synced(id, &status, &job.query, allow_cancelled)?;
    if job.done {
        let adopted = job
            .adoption
            .as_ref()
            .map(|p| crate::codec::Table::from_value(&p.schema, "", ""))
            .transpose()?;
        if let Some(table) = adopted.as_ref().or(schema) {
            crate::ddl::validate(down, table).await.map_err(|e| {
                crate::ddl::validation_error(
                    &format!("completed downstream DDL job {id} schema mismatch"),
                    e,
                )
            })?;
        }
    }
    // Other delivery connections may have observed a later state by now.
    // A stale running observation must leave a completed record closed.
    if job.adoption.is_some() {
        sqlx::query(
            "UPDATE tidb_cdc.ddl_adoptions SET done=? WHERE feed=? AND job_id=? AND query_hash=? AND done=FALSE",
        )
        .bind(job.done)
        .bind(feed)
        .bind(id)
        .bind(&job.hash)
        .execute(&mut *down)
        .await?;
    } else {
        sqlx::query(
            "UPDATE tidb_cdc.ddl_jobs SET job_id=?,done=? WHERE feed=? AND ts=? AND query_hash=? AND done=FALSE",
        )
        .bind(id)
        .bind(job.done)
        .bind(feed)
        .bind(job.ts)
        .bind(&job.hash)
        .execute(&mut *down)
        .await?;
    }
    if job.done {
        log::info!(
            "DDL replicate success feed={feed} job={id} source_ts={}",
            job.ts
        );
    }
    Ok(status)
}

/// Refresh all jobs before delivery, and wait only for a DDL's dependencies.
pub(crate) async fn refresh(
    down: &mut MySqlConnection,
    feed: &str,
    before: u64,
    blocked: Option<&[(String, String)]>,
    tables: &[&crate::codec::Table],
    control: &Control,
) -> Result<()> {
    loop {
        let mut running = false;
        for mut job in load(down, feed).await? {
            if job.adoption.is_none() && job.ts >= before {
                continue;
            }
            if job.submitted {
                let table = tables
                    .iter()
                    .find(|table| {
                        table.target_db().eq_ignore_ascii_case(&job.db)
                            && table.target_name().eq_ignore_ascii_case(&job.table)
                    })
                    .context("accepted downstream DDL has no source schema")?;
                state(down, feed, &mut job, false, Some(table), None).await?;
                if job.done {
                    control
                        .stats
                        .last_synced_ts
                        .fetch_max(job.ts, std::sync::atomic::Ordering::Relaxed);
                }
                running |= !job.done
                    && blocked.is_some_and(|tables| {
                        tables.iter().any(|(db, name)| {
                            db.to_lowercase() == job.db.to_lowercase()
                                && name.to_lowercase() == job.table.to_lowercase()
                        })
                    });
            }
        }
        // A CREATE TABLE LIKE dependency can have an index submitted by
        // another client, so an empty local registry does not prove it is idle.
        if let Some(blocked) = blocked {
            let version = down.server_version_text().to_owned();
            if version.contains("TiDB") {
                for (db, table) in blocked {
                    match adoption::has_active(down, db, table, &version).await {
                        Ok(active) => running |= active,
                        Err(error) if crate::sql_writer::number(&error) == Some(1317) => {
                            // An interrupted metadata query does not prove the
                            // dependency is idle. Keep its barrier and probe
                            // again under the same cancellation/owner checks.
                            running = true;
                            log::debug!("retry interrupted index dependency probe db={db} table={table}: {error:#}");
                        }
                        Err(error) => return Err(error),
                    }
                }
            }
        }
        if !running {
            return Ok(());
        }
        if control.stopped() {
            return Err(crate::worker::Stopped.into());
        }
        if let Some(authority) = &control.authority {
            authority.check().await?;
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}

/// Only the indexes belonging to a verified running job may be temporarily
/// absent. Column, partition, existing-index and constraint checks still run.
pub(crate) async fn validate(
    down: &mut MySqlConnection,
    feed: &str,
    table: &crate::codec::Table,
) -> Result<()> {
    let mut ignored = HashSet::new();
    let mut tracked = Vec::new();
    for mut job in load(down, feed).await? {
        if job.db == table.target_db() && job.table == table.target_name() {
            if job.submitted {
                state(down, feed, &mut job, false, Some(table), None).await?;
                if !job.done {
                    ignored.extend(job.indexes.iter().cloned());
                }
            }
            tracked.push((job.id, normalized(&job.query)?));
        }
    }
    let candidates = adoption::candidates(table, &ignored);
    // The handshake only selects the query shape. The same statement reads
    // the actual schema and job state, and discover still checks VERSION().
    let with_jobs = matches!(&candidates, Ok(Some(_)))
        && adoption::can_bundle_index_jobs(down.server_version_text());
    let (observation, result) =
        crate::ddl::validate_indexes_with_jobs(down, table, &ignored, with_jobs).await;
    // Some TiDB versions expose non-public indexes in statistics. Successful
    // shape validation alone cannot prove a background job finished.
    if result
        .as_ref()
        .is_err_and(|e| e.downcast_ref::<sqlx::Error>().is_some())
    {
        return result;
    }
    let Some(candidates) = candidates? else {
        return result;
    };
    if adoption::discover(
        down,
        feed,
        table,
        &ignored,
        &tracked,
        candidates,
        observation,
    )
    .await?
    {
        let mut all = ignored;
        for job in load(down, feed).await? {
            if job.db == table.target_db()
                && job.table == table.target_name()
                && job.adoption.is_some()
            {
                all.extend(job.indexes);
            }
        }
        return crate::ddl::validate_indexes(down, table, &all).await;
    }
    result
}

pub(crate) async fn execute(
    ddl: &Ddl,
    connection: &mut crate::sql_control::Session,
    feed: &str,
    replay: bool,
    control: &mut Control,
    pd: &mut crate::source::Pd,
    database: Option<&str>,
) -> Result<()> {
    let hash = Sha256::digest(ddl.query.as_bytes()).to_vec();
    let existing: Option<bool> = sqlx::query_scalar(
        "SELECT done FROM tidb_cdc.ddl_jobs WHERE feed=? AND ts=? AND query_hash=?",
    )
    .bind(feed)
    .bind(ddl.ts)
    .bind(&hash)
    .fetch_optional(&mut **connection)
    .await?;
    if existing == Some(true) {
        return Ok(());
    }
    crate::configure_session(connection).await?;
    if let Some(database) = database {
        connection.execute(database).await?;
    }
    if !crate::schema_ddl::is_object(&ddl.job) {
        connection
            .execute(format!("USE {}", crate::codec::quote(ddl.table.target_db())).as_str())
            .await?;
    }
    sqlx::query("SET SESSION sql_mode=?")
        .bind(crate::ddl::sql_mode(
            (ddl.sql_mode & !(3 << 23)) | (1 << 25),
        ))
        .execute(&mut **connection)
        .await?;
    if existing.is_none() {
        let session: u64 = sqlx::query_scalar("SELECT CONNECTION_ID()")
            .fetch_one(&mut **connection)
            .await?;
        let floor: u64 = sqlx::query_scalar(
            "SELECT CAST(COALESCE(MAX(JOB_ID),0) AS UNSIGNED) FROM information_schema.ddl_jobs",
        )
        .fetch_one(&mut **connection)
        .await?;
        let actual: Vec<String> = sqlx::query_scalar("SELECT DISTINCT CAST(INDEX_NAME AS CHAR) FROM information_schema.statistics WHERE table_schema=? AND table_name=?")
            .bind(ddl.table.target_db()).bind(ddl.table.target_name()).fetch_all(&mut **connection).await?;
        let schema: serde_json::Value = serde_json::from_str(&ddl.table.fingerprint)?;
        let indexes = schema["index_info"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|i| i["idx_name"]["O"].as_str())
            .filter(|n| !actual.iter().any(|a| a.eq_ignore_ascii_case(n)))
            .map(|n| n.to_ascii_lowercase())
            .collect::<Vec<_>>();
        sqlx::query("INSERT INTO tidb_cdc.ddl_jobs (feed,ts,query_hash,query_text,db_name,table_name,job_floor,session_id,index_names) VALUES(?,?,?,?,?,?,?,?,?)")
            .bind(feed).bind(ddl.ts).bind(&hash).bind(&ddl.query).bind(ddl.table.target_db()).bind(ddl.table.target_name())
            .bind(floor).bind(session).bind(serde_json::to_string(&indexes)?).execute(&mut **connection).await?;
    }
    let mut job = load(connection, feed)
        .await?
        .into_iter()
        .find(|j| j.ts == ddl.ts && j.hash == hash)
        .context("missing persisted downstream DDL identity")?;
    let plain_truncate = truncate::plain(ddl);
    let mut replayed_drop = None;
    if job.submitted {
        let status = match state(connection, feed, &mut job, true, Some(&ddl.table), None).await {
            Ok(status) => status,
            Err(error)
                if error.is::<MissingJob>()
                    && plain_truncate
                    && replay
                    && feed.contains(":managed:")
                    && truncate::same_intent(ddl, &job) =>
            {
                truncate::reconcile(connection, feed, &mut job, &ddl.table).await?
            }
            Err(error)
                if error.is::<MissingJob>()
                    && (replayable_create(ddl, &job, replay)
                        || replayable_index(ddl, &job, replay)
                        || replayable_rename(ddl, &job, replay)
                        || replayable_drop_column(ddl, &job, replay)
                        || replayable_drop_index(ddl, &job, replay)) =>
            {
                let kind = if ddl.job["type"] == 7 {
                    "ADD INDEX"
                } else if ddl.single_rename() {
                    "RENAME"
                } else if replayable_drop_column(ddl, &job, replay) {
                    replayed_drop = Some("DROP COLUMN");
                    "DROP COLUMN"
                } else if replayable_drop_index(ddl, &job, replay) {
                    replayed_drop = Some("DROP INDEX");
                    "DROP INDEX"
                } else {
                    "CREATE"
                };
                reset_missing_convergent(connection, feed, &mut job, kind).await?;
                String::new()
            }
            Err(error) => return Err(error),
        };
        if matches!(status.as_str(), "cancelled" | "rollback done") {
            let checkpoint: u64 =
                sqlx::query_scalar("SELECT ts FROM tidb_cdc.checkpoints WHERE feed=?")
                    .bind(feed)
                    .fetch_one(&mut **connection)
                    .await?;
            ensure!(
                checkpoint < ddl.ts,
                "cannot resubmit a cancelled DDL after its checkpoint"
            );
            // A takeover can cancel a job whose DDL intent was not yet
            // acknowledged. Only terminal rollback proves a retry is safe.
            let floor: u64 = sqlx::query_scalar(
                "SELECT CAST(COALESCE(MAX(JOB_ID),0) AS UNSIGNED) FROM information_schema.ddl_jobs",
            )
            .fetch_one(&mut **connection)
            .await?;
            let session: u64 = sqlx::query_scalar("SELECT CONNECTION_ID()")
                .fetch_one(&mut **connection)
                .await?;
            sqlx::query("UPDATE tidb_cdc.ddl_jobs SET job_floor=?,job_id=NULL,session_id=?,submitted=FALSE WHERE feed=? AND ts=? AND query_hash=?")
                .bind(floor).bind(session).bind(feed).bind(ddl.ts).bind(&hash).execute(&mut **connection).await?;
            job.submitted = false;
            job.id = None;
            job.floor = floor;
        } else if job.done {
            return Ok(());
        }
    }
    if !job.submitted {
        let target_table_id = if plain_truncate {
            truncate::target(connection, &job.db, &job.table).await?
        } else {
            None
        };
        if let Some(expected) = job.target_table_id {
            ensure!(
                target_table_id == Some(expected),
                "downstream table changed before TRUNCATE submission"
            );
        }
        let session = crate::sql_timestamp::Session::begin(connection, ddl).await?;
        let changed = sqlx::query(
            "UPDATE tidb_cdc.ddl_jobs SET submitted=TRUE,session_id=CONNECTION_ID(),target_table_id=? WHERE feed=? AND ts=? AND query_hash=? AND submitted=FALSE AND done=FALSE",
        )
        .bind(target_table_id)
        .bind(feed)
        .bind(ddl.ts)
        .bind(&hash)
        .execute(&mut **connection)
        .await?
        .rows_affected();
        ensure!(changed == 1, "downstream DDL submission intent changed");
        job.target_table_id = target_table_id;
        job.submitted = true;
        connection.release_gate().await?;
        let result = Box::pin(observed_index::execute(
            ddl,
            connection,
            feed,
            &mut job,
            control.authority.as_ref(),
        ))
        .await?;
        let Some(result) = result else {
            // The submitting socket still had an unread reply. Its session
            // settings went away with it, and the replacement only reads state.
            return Ok(());
        };
        {
            let reset = session.finish(connection).await;
            if result.is_ok() {
                reset?;
            } else if let Err(error) = reset {
                log::warn!("cannot reset failed DDL session: {error:#}");
            }
        }
        let ignored = if let Err(error) = &result {
            crate::ddl::ignorable(error, replay)
        } else {
            None
        };
        if ignored.is_some() {
            // These errors prove this attempt did not start a target job.
            // Leave it retryable if the resulting schema proof fails, rather
            // than waiting forever for a job that never existed.
            sqlx::query("UPDATE tidb_cdc.ddl_jobs SET submitted=FALSE WHERE feed=? AND ts=? AND query_hash=?")
                .bind(feed).bind(ddl.ts).bind(&hash).execute(&mut **connection).await?;
            ddl.validate_result(connection).await.map_err(|e| {
                crate::ddl::validation_error("ignored DDL result does not match source schema", e)
            })?;
        }
        if result.is_ok() || ignored.is_some() {
            if let Some(kind) = replayed_drop.filter(|_| ignored.is_none()) {
                ddl.validate_result(connection).await.map_err(|e| {
                    crate::ddl::validation_error(
                        &format!("replayed {kind} result does not match source schema"),
                        e,
                    )
                })?;
            }
            if ddl.single_rename() {
                // A duplicate target alone is insufficient: two live names
                // must never mark a rename intent complete.
                ddl.validate_result(connection).await?;
                let (db, name) = ddl.renamed_from.as_ref().unwrap();
                ensure!(
                    crate::ddl::table_engine(connection, db, name)
                        .await?
                        .is_none(),
                    "old table still exists after RENAME"
                );
            }
            sqlx::query(
                "UPDATE tidb_cdc.ddl_jobs SET done=TRUE WHERE feed=? AND ts=? AND query_hash=?",
            )
            .bind(feed)
            .bind(ddl.ts)
            .bind(&hash)
            .execute(&mut **connection)
            .await?;
            ddl.executed(ignored);
            log::info!("DDL replicate success feed={feed} source_ts={}", ddl.ts);
            return Ok(());
        }
        if let Err(error) = result {
            let code = error
                .as_database_error()
                .and_then(|e| e.try_downcast_ref::<sqlx::mysql::MySqlDatabaseError>())
                .map(|e| e.number());
            if code.is_some_and(|c| !matches!(c, 1205 | 1213 | 1317)) {
                return Err(Fatal(format!("DDL failed: {error}; query={}", ddl.query)).into());
            }
        }
    } else {
        connection.release_gate().await?;
    }
    // A timed-out SQLx connection still contains an unread reply. Never reuse
    // it for metadata or send COM_QUIT behind the running DDL command.
    connection.reconnect_status().await?;
    loop {
        let status = state(connection, feed, &mut job, true, Some(&ddl.table), None).await?;
        if matches!(status.as_str(), "cancelled" | "rollback done") {
            bail!("unacknowledged downstream DDL rolled back; retry its durable intent");
        }
        if job.done {
            control
                .stats
                .last_synced_ts
                .fetch_max(job.ts, std::sync::atomic::Ordering::Relaxed);
        }
        if job.done || ddl.job["type"] == 7 && matches!(status.as_str(), "running" | "queueing") {
            return Ok(());
        }
        if control.stopped() {
            return Err(crate::worker::Stopped.into());
        }
        if let Some(authority) = &control.authority {
            authority.check().await?;
        }
        control.maintain(pd, feed, ddl.ts - 1).await?;
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}

/// Removal may discard failed-job records after rollback, while row delivery
/// must fail on those same states. Never release tables during active rollback.
pub(crate) async fn drain(down: &mut MySqlConnection, feed: &str) -> Result<()> {
    loop {
        let mut running = false;
        for mut job in load(down, feed).await? {
            if !job.submitted {
                continue;
            }
            let status = state(down, feed, &mut job, true, None, None).await?;
            running |= !job.done && !matches!(status.as_str(), "cancelled" | "rollback done");
        }
        if !running {
            return Ok(());
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}

#[cfg(test)]
mod tests;
