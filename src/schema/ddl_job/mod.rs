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
pub(crate) mod native;
mod observed_index;
mod recover;
mod table_replay;
pub(crate) use table_replay::ensure_metadata as ensure_table_replay_metadata;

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

// For a single column, a late first attempt either wins or observes the
// same result. Admit only names and operations supported by the source
// metadata, and still verify the complete resulting schema.
fn replayable_column(ddl: &Ddl, job: &Job, replay: bool) -> bool {
    use sqlparser::{
        ast::{AlterTableOperation, DataType, ObjectNamePart, Statement},
        dialect::MySqlDialect,
        parser::Parser,
    };
    if !replay
        || !matches!(ddl.job["type"].as_u64(), Some(5 | 6))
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
    if db.value != job.db
        || table.value != job.table
        || alter.if_exists
        || alter.only
        || alter.location.is_some()
        || alter.on_cluster.is_some()
        || alter.table_type.is_some()
    {
        return false;
    }
    match alter.operations.as_slice() {
        [AlterTableOperation::DropColumn {
            column_names,
            drop_behavior: None,
            ..
        }] if ddl.job["type"] == 6 => {
            let [column] = column_names.as_slice() else {
                return false;
            };
            !column.value.is_empty()
                && !ddl
                    .table
                    .columns
                    .iter()
                    .any(|c| c.name.eq_ignore_ascii_case(&column.value))
        }
        [AlterTableOperation::AddColumn {
            column_def,
            if_not_exists: false,
            column_position: None,
            ..
        }] if ddl.job["type"] == 5 => {
            // A plain nullable integer append has no expression, constraint
            // or default to re-evaluate if the original command arrives late.
            let tp = match column_def.data_type {
                DataType::TinyInt(None) => 1,
                DataType::SmallInt(None) => 2,
                DataType::Int(None) | DataType::Integer(None) => 3,
                DataType::BigInt(None) => 8,
                DataType::MediumInt(None) => 9,
                _ => return false,
            };
            ddl.job["table_id"] == ddl.table.id
                && column_def.options.is_empty()
                && !column_def.name.value.is_empty()
                && !job.query.contains("/*")
                && ddl.table.columns.last().is_some_and(|c| {
                    c.name == column_def.name.value
                        && c.tp == tp
                        && c.flag == 0
                        && !c.generated()
                        && c.metadata()["default"].is_null()
                        && c.metadata()["origin_default"].is_null()
                })
        }
        _ => false,
    }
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
    let changed = sqlx::query("UPDATE tidb_cdc.ddl_jobs j JOIN tidb_cdc.checkpoints c ON c.feed=j.feed SET j.session_id=?,j.submitted=FALSE WHERE j.feed=? AND j.ts=? AND j.query_hash=? AND j.query_text=? AND j.db_name=? AND j.table_name=? AND j.job_floor=? AND j.session_id=? AND j.job_id IS NULL AND j.submitted=TRUE AND j.done=FALSE AND c.ts<j.ts")
        .bind(session).bind(feed).bind(job.ts).bind(&job.hash).bind(&job.query).bind(&job.db).bind(&job.table).bind(job.floor).bind(job.session_id)
        .execute(&mut **connection).await?.rows_affected();
    ensure!(
        changed == 1,
        "{kind} replay intent changed during admission"
    );
    // Absence cannot prove the original command was never sent. Ordinary
    // CREATE, simple column and index changes and an exact single-table
    // RENAME converge if they commit late. The full result schema remains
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
    let pinned = recover::pinned_query(job);
    let tag = (job.target_table_id.is_some() || recover::is_named(job))
        .then(|| crate::worker::ddl_sql(feed, ""));
    let tag = submitted_tag.or(tag.as_deref().filter(|tag| !tag.is_empty()));
    let Some((id, status)) = matching_job(pinned.as_deref().unwrap_or(&job.query), rows, tag)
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
        recover::validate_target(down, job).await?;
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
    let mut verify_replay = None;
    if job.submitted {
        let status = match state(connection, feed, &mut job, true, Some(&ddl.table), None).await {
            Ok(status) => status,
            Err(error)
                if error.is::<MissingJob>()
                    && replay
                    && feed.contains(":managed:")
                    && table_replay::same_intent(ddl, &job) =>
            {
                table_replay::reconcile(connection, feed, &mut job, ddl).await?
            }
            Err(error)
                if error.is::<MissingJob>()
                    && (replayable_create(ddl, &job, replay)
                        || replayable_index(ddl, &job, replay)
                        || replayable_rename(ddl, &job, replay)
                        || replayable_column(ddl, &job, replay)
                        || replayable_drop_index(ddl, &job, replay)) =>
            {
                let kind = if ddl.job["type"] == 7 {
                    "ADD INDEX"
                } else if ddl.single_rename() {
                    "RENAME"
                } else if replayable_column(ddl, &job, replay) {
                    let kind = if ddl.job["type"] == 5 {
                        "ADD COLUMN"
                    } else {
                        "DROP COLUMN"
                    };
                    verify_replay = Some(kind);
                    kind
                } else if replayable_drop_index(ddl, &job, replay) {
                    verify_replay = Some("DROP INDEX");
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
            // For RECOVER, moving the job floor could select an entirely
            // different DROP of a table reusing the same name.
            ensure!(
                !recover::is_named(&job),
                "cannot retarget a cancelled RECOVER"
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
        let target_table_id = table_replay::prepare(connection, feed, &job, ddl, replay).await?;
        let session = crate::sql_timestamp::Session::begin(connection, ddl).await?;
        let changed = sqlx::query(
            "UPDATE tidb_cdc.ddl_jobs SET submitted=TRUE,session_id=CONNECTION_ID(),target_table_id=? WHERE feed=? AND ts=? AND query_hash=? AND job_floor=? AND target_table_id <=> ? AND submitted=FALSE AND done=FALSE",
        )
        .bind(target_table_id)
        .bind(feed)
        .bind(ddl.ts)
        .bind(&hash)
        .bind(job.floor)
        .bind(job.target_table_id)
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
            if recover::pinned_query(&job).is_some() {
                recover::validate_target(connection, &job).await?;
                ddl.validate_result(connection).await?;
            } else if table_replay::plain_drop(ddl) && replay && ignored.is_none() {
                ddl.validate_result(connection).await?;
            }
            if let Some(kind) = verify_replay.filter(|_| ignored.is_none()) {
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
mod pinned_mysql_writer_tests {
    //! Query external index jobs even when this feed has no registered DDL.
    use super::*;
    use serde_json::{json, Value};
    use std::{path::Path, time::Instant};

    fn fixture() -> Value {
        serde_json::from_str(include_str!(
            "../../../tests/fixtures/mysql-writer-original-native.json"
        ))
        .unwrap()
    }
    fn arm(path: &Path, replies: &[Value]) -> Result<()> {
        std::fs::write(
            path,
            json!({"mode":"mysql_writer_reference","responses":replies}).to_string(),
        )?;
        Ok(())
    }
    fn consumed(path: &Path) -> Result<()> {
        let value: Value = serde_json::from_slice(&std::fs::read(path)?)?;
        assert_eq!(value["responses"], json!([]));
        std::fs::remove_file(path)?;
        Ok(())
    }
    fn wire(path: &Path) -> Result<Vec<Value>> {
        std::fs::read(path)?
            .split(|byte| *byte == b'\n')
            .filter(|line| !line.is_empty())
            .map(|line| Ok(serde_json::from_slice(line)?))
            .collect()
    }

    #[tokio::test]
    #[ignore = "requires owned MYSQL_WRITER_DEPENDENCY_TARGET, CONTROL and WIRE"]
    async fn create_like_queries_external_add_index_without_local_jobs_and_waits_for_completion(
    ) -> Result<()> {
        let uri = std::env::var("MYSQL_WRITER_DEPENDENCY_TARGET")?;
        let control_file =
            std::path::PathBuf::from(std::env::var("MYSQL_WRITER_DEPENDENCY_CONTROL")?);
        let trace = std::path::PathBuf::from(std::env::var("MYSQL_WRITER_DEPENDENCY_WIRE")?);
        let mut down = crate::sql_sink::connect(&uri).await?;
        crate::worker::metadata(&mut down).await?;
        let native = fixture();
        let records = native["records"].as_array().unwrap();
        let root = "TestWaitAsyncDDLDone_CreateTableLikeShouldQueryDownstreamAddIndexJob";
        let call = records
            .iter()
            .find(|row| row["root"] == root && row["kind"] == "operation_Writer.waitAsyncDDLDone")
            .unwrap();
        let event = &call["data"]["arguments"]["items"][1]["value"]["event"];
        let blocked = event["blocked_table_names"]
            .as_array()
            .unwrap()
            .iter()
            .map(|name| {
                (
                    name["SchemaName"].as_str().unwrap().to_owned(),
                    name["TableName"].as_str().unwrap().to_owned(),
                )
            })
            .collect::<Vec<_>>();
        assert_eq!(blocked, vec![("test".to_owned(), "a".to_owned())]);
        let original = records
            .iter()
            .find(|row| {
                row["root"] == root
                    && row["kind"] == "sqlmock_driver_end"
                    && row["data"]["operation"] == "QueryContext"
            })
            .unwrap();
        let original_set = &original["data"]["returns"]["items"][0]["value"]["sets"][0];
        assert_eq!(original_set["rows"], json!([]));
        let version = down.server_version_text().to_owned();
        assert!(version.contains("TiDB"));
        let mut sql = adoption::active_query(&version).to_owned();
        for value in [&blocked[0].0, &blocked[0].1] {
            sql = sql.replacen(
                "?",
                &format!(
                    "CONVERT({} USING utf8mb4)",
                    crate::codec::hex_literal(value.as_bytes())
                ),
                1,
            );
        }
        let empty =
            json!({"match":sql,"columns":original_set["columns"],"rows":original_set["rows"]});
        let mut running = empty.clone();
        running["rows"] = json!([[
            "123",
            "add index",
            "write reorganization",
            "running",
            "alter table a add index idx(id)"
        ]]);
        let mut queueing = running.clone();
        queueing["rows"][0][3] = "queueing".into();
        let feed = format!("native-dependency-{}", uuid::Uuid::new_v4().simple());
        let (stop, control) = Control::new(String::new());
        assert!(load(&mut down, &feed).await?.is_empty());
        let mut observations = Vec::new();
        for (label, replies, wait) in [
            ("original_empty", vec![empty.clone()], false),
            (
                "running_then_finished",
                vec![running.clone(), empty.clone()],
                true,
            ),
            (
                "queueing_then_finished",
                vec![queueing, empty.clone()],
                true,
            ),
        ] {
            let first = wire(&trace)?.len();
            arm(&control_file, &replies)?;
            let started = Instant::now();
            tokio::time::timeout(
                Duration::from_secs(5),
                refresh(&mut down, &feed, 1, Some(&blocked), &[], &control),
            )
            .await??;
            let elapsed = started.elapsed();
            consumed(&control_file)?;
            if wait {
                assert!(elapsed >= Duration::from_millis(450));
            }
            let actual = wire(&trace)?
                .into_iter()
                .skip(first)
                .filter(|row| row["kind"] == "native_variable_response")
                .collect::<Vec<_>>();
            assert_eq!(actual.len(), replies.len());
            assert_eq!(
                actual
                    .iter()
                    .map(|row| row["reply"].clone())
                    .collect::<Vec<_>>(),
                replies
            );
            assert!(load(&mut down, &feed).await?.is_empty());
            observations.push(json!({"case":label,"root":call["root"],"site":call["site"],"sequence":call["sequence"],"blocked":blocked,"local_jobs":0,"queries":actual.len(),"responses":replies,"elapsed_ms":elapsed.as_millis()}));
        }
        // DML has no DDL dependencies and must not wait for an unrelated job.
        arm(&control_file, &[running.clone()])?;
        refresh(&mut down, &feed, 1, None, &[], &control).await?;
        let unconsumed: Value = serde_json::from_slice(&std::fs::read(&control_file)?)?;
        assert_eq!(unconsumed["responses"], json!([running.clone()]));
        std::fs::remove_file(&control_file)?;
        observations.push(json!({"case":"no_dependencies","queries":0,"local_jobs":0}));
        // A metadata-query failure cannot release a blocked table for DDL.
        let error = json!({"match":sql,"error":{"code":9997,"message":"owned external job metadata unavailable"}});
        arm(&control_file, &[error])?;
        let result = refresh(&mut down, &feed, 1, Some(&blocked), &[], &control).await;
        assert!(result
            .unwrap_err()
            .to_string()
            .contains("external job metadata unavailable"));
        consumed(&control_file)?;
        observations.push(json!({"case":"query_error","returned_error":true}));
        // Cancellation while a job is active exits before another poll.
        stop.send(true)?;
        arm(&control_file, &[running])?;
        let result = refresh(&mut down, &feed, 1, Some(&blocked), &[], &control).await;
        assert!(result
            .unwrap_err()
            .downcast_ref::<crate::worker::Stopped>()
            .is_some());
        consumed(&control_file)?;
        observations.push(json!({"case":"cancelled","returned_stopped":true}));
        assert!(load(&mut down, &feed).await?.is_empty());
        println!(
            "MYSQL_WRITER_NATIVE_DEPENDENCY {}",
            json!({"completed":true,"observations":observations,"original_columns":original_set["columns"],"original_rows":original_set["rows"],"query":sql,"native_root":root,"controlled_replies_on_real_sqlx_not_real_background_job":true})
        );
        Ok(())
    }
}

#[cfg(test)]
pub(crate) mod replay_tests {
    use super::*;
    use crate::{codec::Table, presence::Authority, sql_control, sql_pool::Pool};
    use serde_json::{json, Value};
    use std::{
        collections::BTreeMap,
        sync::{Arc, LazyLock, Mutex},
    };
    use tokio::sync::oneshot;

    pub(crate) use table_replay_tests::{real_table_cases, TableChange};

    #[derive(Clone, Copy)]
    pub(crate) struct ReplayFixture<'a> {
        pub(crate) pool: &'a Arc<Pool>,
        pub(crate) parent: &'a Authority,
        pub(crate) feed: &'a str,
        pub(crate) scope: &'a str,
        pub(crate) target: &'a str,
        pub(crate) pd_endpoint: &'a str,
    }

    struct Hook {
        entered: oneshot::Sender<()>,
        resume: oneshot::Receiver<()>,
    }
    static HOOKS: LazyLock<Mutex<BTreeMap<String, Hook>>> = LazyLock::new(Mutex::default);

    // Test-build-only scheduling point. It changes no production binary behavior
    // and is keyed by the private test feed, so concurrent tests cannot consume it.
    pub(super) async fn after_missing(feed: &str) {
        let hook = HOOKS.lock().unwrap().remove(feed);
        if let Some(hook) = hook {
            let _ = hook.entered.send(());
            let _ = hook.resume.await;
        }
    }

    pub(crate) fn pause_missing(feed: &str) -> (oneshot::Receiver<()>, oneshot::Sender<()>) {
        let (entered, waiting) = oneshot::channel();
        let (resume, continued) = oneshot::channel();
        assert!(HOOKS
            .lock()
            .unwrap()
            .insert(
                feed.into(),
                Hook {
                    entered,
                    resume: continued
                }
            )
            .is_none());
        (waiting, resume)
    }

    fn ddl(scope: &str, name: &str, ts: u64) -> Ddl {
        let mut job: Value =
            serde_json::from_str(include_str!("../../../tests/fixtures/add-column-job.json"))
                .unwrap();
        job["type"] = json!(3);
        job["state"] = json!(4);
        job["schema_name"] = json!(scope);
        job["query"] = json!(format!(
            "CREATE TABLE {}.{} (id BIGINT PRIMARY KEY,v LONGTEXT,added INT NOT NULL DEFAULT 3)",
            crate::codec::quote(scope),
            crate::codec::quote(name)
        ));
        job["binlog"]["TableInfo"]["name"] = json!({"O":name,"L":name.to_lowercase()});
        let table = Table::absent(scope, name);
        Ddl::from_job(job, ts, &table).unwrap()
    }
    fn job(ddl: &Ddl) -> Job {
        Job {
            ts: ddl.ts,
            hash: Sha256::digest(ddl.query.as_bytes()).to_vec(),
            query: ddl.query.clone(),
            db: ddl.table.target_db().into(),
            table: ddl.table.target_name().into(),
            floor: 1,
            id: None,
            session_id: 0,
            target_table_id: None,
            indexes: vec![],
            submitted: true,
            done: false,
            adoption: None,
        }
    }

    #[test]
    fn only_one_schema_only_create_of_the_exact_target_can_be_replayed() {
        let normal = ddl("replay", "t", 100);
        assert!(replayable_create(&normal, &job(&normal), true));
        for query in [
            "CREATE OR REPLACE TABLE replay.t (id INT)",
            "CREATE TEMPORARY TABLE replay.t (id INT)",
            "CREATE EXTERNAL TABLE replay.t (id INT)",
            "CREATE TABLE replay.t AS SELECT 1 AS id",
            "CREATE TABLE replay.t LIKE replay.source",
            "CREATE TABLE replay.t CLONE replay.source",
            "CREATE TABLE replay.t(id INT); DROP TABLE replay.other",
            "CREATE TABLE other.t(id INT)",
            "CREATE TABLE replay.other(id INT)",
            "CREATE TABLE t(id INT)",
            "TRUNCATE TABLE replay.t",
            "RENAME TABLE replay.t TO replay.other",
            "ALTER TABLE replay.t ADD COLUMN n INT",
            "not valid SQL",
        ] {
            let mut candidate = normal.clone();
            candidate.query = query.into();
            assert!(
                !replayable_create(&candidate, &job(&candidate), true),
                "{query}"
            );
        }
        let mut quoted = ddl("含`号", "t`表", 100);
        quoted.query = "CREATE TABLE `含``号`.`t``表` (id INT PRIMARY KEY)".into();
        assert!(replayable_create(&quoted, &job(&quoted), true));
    }

    #[test]
    fn create_replay_requires_durable_identity_replay_and_no_known_or_adopted_job() {
        for mutation in 0..12 {
            let mut ddl = ddl("replay", "t", 100);
            let mut job = job(&ddl);
            let mut replay = true;
            match mutation {
                0 => replay = false,
                1 => ddl.job["type"] = json!(5),
                2 => job.submitted = false,
                3 => job.done = true,
                4 => job.id = Some(17),
                5 => {
                    job.adoption = Some(adoption::Proof {
                        table_id: 1,
                        schema: json!({}),
                    })
                }
                6 => job.ts += 1,
                7 => job.hash[0] ^= 1,
                8 => job.query.push(' '),
                9 => job.db.push('x'),
                10 => job.table.push('x'),
                _ => ddl.ts += 1,
            }
            assert!(
                !replayable_create(&ddl, &job, replay),
                "mutation {mutation}"
            );
        }
    }

    #[test]
    fn only_missing_job_errors_select_create_recovery() {
        let missing = anyhow::Error::new(MissingJob {
            feed: "feed".into(),
            ts: 100,
        })
        .context("outer operation");
        assert!(missing.is::<MissingJob>());
        let query = "CREATE TABLE replay.t(id INT)";
        let duplicate = vec![
            (10, "create table".into(), "done".into(), query.into()),
            (11, "create table".into(), "running".into(), query.into()),
        ];
        let ambiguous = matching_job(query, duplicate, None).unwrap_err();
        assert!(!ambiguous.is::<MissingJob>());
        assert!(!anyhow::Error::new(std::io::Error::other("transport")).is::<MissingJob>());
    }

    /// Called by the existing owned real SQL control test (TiDB only). No default
    /// ignore is added; all SQL and metadata stay inside its disposable scope.
    pub(crate) async fn real_cases(
        fixture: ReplayFixture<'_>,
        observer: &mut MySqlConnection,
    ) -> Value {
        let ReplayFixture {
            pool,
            parent,
            feed,
            scope,
            target,
            pd_endpoint,
        } = fixture;
        let version: String = sqlx::query_scalar("SELECT VERSION()")
            .fetch_one(&mut *observer)
            .await
            .unwrap();
        if !version.contains("TiDB") {
            return json!({"applicable":false});
        }
        let mut results = Vec::new();
        for action in [
            "absent",
            "late-create",
            "mismatched-schema",
            "checkpoint",
            "stale-owner",
        ] {
            let name = format!("create_{}", action.replace('-', "_"));
            let case_feed = format!("{feed}/create-replay/{action}");
            let case_role = format!("{case_feed}/owner");
            let authority = parent
                .assign(
                    &case_role,
                    b"create-replay".to_vec(),
                    &parent.local_capture_id,
                )
                .await
                .unwrap();
            let mut pd = crate::source::Pd::connect(pd_endpoint).await.unwrap();
            let (physical, logical) = pd.tso().await.unwrap();
            let ts = (physical as u64) << 18 | logical as u64;
            let ddl = ddl(scope, &name, ts);
            let hash = Sha256::digest(ddl.query.as_bytes()).to_vec();
            let floor: u64 = sqlx::query_scalar(
                "SELECT CAST(COALESCE(MAX(JOB_ID),0) AS UNSIGNED) FROM information_schema.ddl_jobs",
            )
            .fetch_one(&mut *observer)
            .await
            .unwrap();
            sqlx::query("INSERT INTO tidb_cdc.checkpoints(feed,ts,schema_json) VALUES(?,?,?)")
                .bind(&case_feed)
                .bind(ts - 1)
                .bind("{}")
                .execute(&mut *observer)
                .await
                .unwrap();
            sqlx::query("INSERT INTO tidb_cdc.ddl_jobs(feed,ts,query_hash,query_text,db_name,table_name,job_floor,session_id,index_names,submitted,done) VALUES(?,?,?,?,?,?,?,0,'[]',TRUE,FALSE)")
            .bind(&case_feed).bind(ts).bind(&hash).bind(&ddl.query).bind(scope).bind(&name).bind(floor).execute(&mut *observer).await.unwrap();
            let (entered, waiting) = oneshot::channel();
            let (resume, continue_after) = oneshot::channel();
            assert!(HOOKS
                .lock()
                .unwrap()
                .insert(
                    case_feed.clone(),
                    Hook {
                        entered,
                        resume: continue_after
                    }
                )
                .is_none());
            let mut session = sql_control::Session::open(
                pool.clone(),
                Some(&authority),
                &case_feed,
                format!("{case_feed}/ddl"),
            )
            .await
            .unwrap();
            let (_stop, mut control) = Control::new(String::new());
            control.authority = Some(authority.clone());
            control.downstream = target.into();
            let task = tokio::spawn({
                let feed = case_feed.clone();
                let ddl = ddl.clone();
                async move {
                    let result =
                        execute(&ddl, &mut session, &feed, true, &mut control, &mut pd, None).await;
                    (result, session)
                }
            });
            tokio::time::timeout(Duration::from_secs(5), waiting)
                .await
                .unwrap()
                .unwrap();
            match action {
                "late-create" => {
                    observer.execute(ddl.query.as_str()).await.unwrap();
                    observer
                        .execute(
                            format!(
                            "INSERT INTO `{scope}`.`{name}`(id,v,added) VALUES(7,'preserved',3)"
                        )
                            .as_str(),
                        )
                        .await
                        .unwrap();
                }
                "mismatched-schema" => {
                    observer
                        .execute(
                            format!("CREATE TABLE `{scope}`.`{name}`(id BIGINT PRIMARY KEY)")
                                .as_str(),
                        )
                        .await
                        .unwrap();
                    observer
                        .execute(format!("INSERT INTO `{scope}`.`{name}` VALUES(7)").as_str())
                        .await
                        .unwrap();
                }
                "checkpoint" => {
                    sqlx::query("UPDATE tidb_cdc.checkpoints SET ts=? WHERE feed=?")
                        .bind(ts)
                        .bind(&case_feed)
                        .execute(&mut *observer)
                        .await
                        .unwrap();
                }
                "stale-owner" => {
                    parent
                        .assign(&case_role, b"moved".to_vec(), &parent.local_capture_id)
                        .await
                        .unwrap();
                }
                _ => (),
            }
            resume.send(()).unwrap();
            let (result, session) = tokio::time::timeout(Duration::from_secs(15), task)
                .await
                .unwrap()
                .unwrap();
            let error = result.as_ref().err().map(|e| format!("{e:#}"));
            let done: bool = sqlx::query_scalar(
                "SELECT done FROM tidb_cdc.ddl_jobs WHERE feed=? AND ts=? AND query_hash=?",
            )
            .bind(&case_feed)
            .bind(ts)
            .bind(&hash)
            .fetch_one(&mut *observer)
            .await
            .unwrap();
            if matches!(action, "absent" | "late-create") {
                result.unwrap();
                assert!(done);
                let mut session = session;
                ddl.validate_result(&mut session).await.unwrap();
                session.finish().await.unwrap();
                let rows: i64 =
                    sqlx::query_scalar(&format!("SELECT COUNT(*) FROM `{scope}`.`{name}`"))
                        .fetch_one(&mut *observer)
                        .await
                        .unwrap();
                assert_eq!(rows, i64::from(action == "late-create"));
            } else {
                assert!(result.is_err() && !done, "{action}: {error:?}");
                drop(session);
                if action == "checkpoint" {
                    assert!(error.as_ref().unwrap().contains("after its checkpoint"));
                }
                if action == "mismatched-schema" {
                    let rows: i64 =
                        sqlx::query_scalar(&format!("SELECT COUNT(*) FROM `{scope}`.`{name}`"))
                            .fetch_one(&mut *observer)
                            .await
                            .unwrap();
                    assert_eq!(rows, 1);
                }
            }
            parent.check().await.unwrap();
            results.push(json!({"case":action,"done":done,"error":error,"source_ts":ts}));
        }
        json!({"applicable":true,"cases":results,"submitted_before_sql_recovered":true,"late_create_rows_preserved":true,"mismatched_schema_rejected":true,"checkpoint_and_stale_owner_rejected":true})
    }

    // Actual TiDB replay cases share the disposable scope and parent authority.
    fn index_ddl(scope: &str, name: &str, ts: u64) -> Ddl {
        let mut job = ddl(scope, name, ts).job;
        job["type"] = json!(7);
        job["query"] = json!(format!(
            "ALTER TABLE {}.{} ADD INDEX `idx_added` (`added`)",
            crate::codec::quote(scope),
            crate::codec::quote(name)
        ));
        job["binlog"]["TableInfo"]["index_info"] = json!([{"id":1,"idx_name":{"O":"idx_added","L":"idx_added"},"tbl_name":{"O":name,"L":name.to_lowercase()},"idx_cols":[{"name":{"O":"added","L":"added"},"offset":2,"length":-1}],"state":5,"index_type":1,"is_unique":false,"is_primary":false,"is_invisible":false}]);
        job["binlog"]["TableInfo"]["max_idx_id"] = json!(1);
        let before = ddl(scope, name, ts).table;
        Ddl::from_job(job, ts, &before).unwrap()
    }

    pub(crate) async fn real_index_cases(
        fixture: ReplayFixture<'_>,
        observer: &mut MySqlConnection,
    ) -> Value {
        let ReplayFixture {
            pool,
            parent,
            feed,
            scope,
            target,
            pd_endpoint,
        } = fixture;
        let version: String = sqlx::query_scalar("SELECT VERSION()")
            .fetch_one(&mut *observer)
            .await
            .unwrap();
        if !version.contains("TiDB") {
            return json!({"applicable":false});
        }
        let mut results = Vec::new();
        for action in [
            "absent",
            "late-index",
            "mismatched-index",
            "checkpoint",
            "stale-owner",
        ] {
            let name = format!("index_{}", action.replace('-', "_"));
            let case_feed = format!("{feed}/index-replay/{action}");
            let case_role = format!("{case_feed}/owner");
            let authority = parent
                .assign(
                    &case_role,
                    b"index-replay".to_vec(),
                    &parent.local_capture_id,
                )
                .await
                .unwrap();
            let mut pd = crate::source::Pd::connect(pd_endpoint).await.unwrap();
            let (physical, logical) = pd.tso().await.unwrap();
            let ts = (physical as u64) << 18 | logical as u64;
            let create = ddl(scope, &name, ts);
            observer.execute(create.query.as_str()).await.unwrap();
            observer
                .execute(format!("INSERT INTO `{scope}`.`{name}` VALUES(7,'preserved',3)").as_str())
                .await
                .unwrap();
            let ddl = index_ddl(scope, &name, ts);
            let hash = Sha256::digest(ddl.query.as_bytes()).to_vec();
            let floor: u64 = sqlx::query_scalar(
                "SELECT CAST(COALESCE(MAX(JOB_ID),0) AS UNSIGNED) FROM information_schema.ddl_jobs",
            )
            .fetch_one(&mut *observer)
            .await
            .unwrap();
            sqlx::query("INSERT INTO tidb_cdc.checkpoints(feed,ts,schema_json) VALUES(?,?,?)")
                .bind(&case_feed)
                .bind(ts - 1)
                .bind("{}")
                .execute(&mut *observer)
                .await
                .unwrap();
            sqlx::query("INSERT INTO tidb_cdc.ddl_jobs(feed,ts,query_hash,query_text,db_name,table_name,job_floor,session_id,index_names,submitted,done) VALUES(?,?,?,?,?,?,?,0,'[\"idx_added\"]',TRUE,FALSE)").bind(&case_feed).bind(ts).bind(&hash).bind(&ddl.query).bind(scope).bind(&name).bind(floor).execute(&mut *observer).await.unwrap();
            let mut session = sql_control::Session::open(
                pool.clone(),
                Some(&authority),
                &case_feed,
                format!("{case_feed}/ddl"),
            )
            .await
            .unwrap();
            let (_stop, mut control) = Control::new(String::new());
            control.authority = Some(authority.clone());
            control.downstream = target.into();
            // The first case returns the old MissingJob error directly, so the
            // unchanged production counterfactual fails for the actual reason.
            let result = if action == "absent" {
                execute(
                    &ddl,
                    &mut session,
                    &case_feed,
                    true,
                    &mut control,
                    &mut pd,
                    None,
                )
                .await
            } else {
                let (entered, waiting) = oneshot::channel();
                let (resume, continue_after) = oneshot::channel();
                assert!(HOOKS
                    .lock()
                    .unwrap()
                    .insert(
                        case_feed.clone(),
                        Hook {
                            entered,
                            resume: continue_after
                        }
                    )
                    .is_none());
                let task = tokio::spawn({
                    let feed = case_feed.clone();
                    let ddl = ddl.clone();
                    async move {
                        let result =
                            execute(&ddl, &mut session, &feed, true, &mut control, &mut pd, None)
                                .await;
                        (result, session)
                    }
                });
                tokio::time::timeout(Duration::from_secs(5), waiting)
                    .await
                    .unwrap()
                    .unwrap();
                match action {
                    "late-index" => {
                        observer.execute(ddl.query.as_str()).await.unwrap();
                    }
                    "mismatched-index" => {
                        observer
                            .execute(
                                format!("ALTER TABLE `{scope}`.`{name}` ADD INDEX idx_added(v(8))")
                                    .as_str(),
                            )
                            .await
                            .unwrap();
                    }
                    "checkpoint" => {
                        sqlx::query("UPDATE tidb_cdc.checkpoints SET ts=? WHERE feed=?")
                            .bind(ts)
                            .bind(&case_feed)
                            .execute(&mut *observer)
                            .await
                            .unwrap();
                    }
                    "stale-owner" => {
                        parent
                            .assign(&case_role, b"moved".to_vec(), &parent.local_capture_id)
                            .await
                            .unwrap();
                    }
                    _ => unreachable!(),
                }
                resume.send(()).unwrap();
                let (outcome, returned) = tokio::time::timeout(Duration::from_secs(15), task)
                    .await
                    .unwrap()
                    .unwrap();
                session = returned;
                outcome
            };
            let error = result.as_ref().err().map(|e| format!("{e:#}"));
            let tracked_status = || {
                sqlx::query_as::<_, (Option<u64>, bool)>(
                "SELECT job_id,done FROM tidb_cdc.ddl_jobs WHERE feed=? AND ts=? AND query_hash=?",
            )
            .bind(&case_feed)
            .bind(ts)
            .bind(&hash)
            };
            let (native_job, mut done) = tracked_status().fetch_one(&mut *observer).await.unwrap();
            let accepted_running = result.is_ok() && !done;
            if matches!(action, "absent" | "late-index") {
                assert!(
                    result.is_ok(),
                    "missing submitted named index must converge: {action}: {error:?}"
                );
                if !done {
                    assert_eq!(action, "absent");
                    assert!(
                        native_job.is_some(),
                        "accepted index has no native job identity"
                    );
                    validate(&mut session, &case_feed, &ddl.table)
                        .await
                        .unwrap();
                    let blocked = [(scope.to_owned(), name.clone())];
                    let (_stop, mut refresh_control) = Control::new(String::new());
                    refresh_control.authority = Some(authority.clone());
                    tokio::time::timeout(
                        Duration::from_secs(15),
                        refresh(
                            &mut session,
                            &case_feed,
                            ts + 1,
                            Some(&blocked),
                            &[&ddl.table],
                            &refresh_control,
                        ),
                    )
                    .await
                    .unwrap()
                    .unwrap();
                    let converged = tracked_status().fetch_one(&mut *observer).await.unwrap();
                    assert_eq!(converged, (native_job, true));
                    done = converged.1;
                }
                assert!(done, "{action}: native index job did not converge");
                ddl.validate_result(&mut session).await.unwrap();
                session.finish().await.unwrap();
            } else {
                assert!(result.is_err() && !done, "{action}: {error:?}");
                drop(session);
                if action == "checkpoint" {
                    assert!(error.as_ref().unwrap().contains("after its checkpoint"));
                }
            }
            let rows: Vec<(i64, String, i32)> =
                sqlx::query_as(&format!("SELECT id,v,added FROM `{scope}`.`{name}`"))
                    .fetch_all(&mut *observer)
                    .await
                    .unwrap();
            assert_eq!(rows, vec![(7, "preserved".into(), 3)]);
            let checkpoint: u64 =
                sqlx::query_scalar("SELECT ts FROM tidb_cdc.checkpoints WHERE feed=?")
                    .bind(&case_feed)
                    .fetch_one(&mut *observer)
                    .await
                    .unwrap();
            assert_eq!(checkpoint, if action == "checkpoint" { ts } else { ts - 1 });
            parent.check().await.unwrap();
            results.push(json!({"case":action,"done":done,"error":error,"source_ts":ts,"rows_preserved":true,"checkpoint_unchanged":true,"accepted_running":accepted_running,"native_job":native_job}));
        }
        json!({"applicable":true,"cases":results,"missing_submission_recovered":true,"late_index_converges":true,"mismatched_index_rejected":true,"checkpoint_and_stale_owner_rejected":true,"rows_preserved":true})
    }

    fn index_job(ddl: &Ddl) -> Job {
        let mut job = job(ddl);
        job.indexes = vec!["idx_added".into()];
        job
    }
    #[test]
    fn only_one_named_nonunique_index_matching_the_exact_source_can_be_replayed() {
        let normal = index_ddl("replay", "t", 100);
        assert!(replayable_index(&normal, &index_job(&normal), true));
        for query in [
            "ALTER TABLE replay.t ADD KEY idx_added(added)",
            "ALTER TABLE `replay`.`t` ADD INDEX `idx_added` USING BTREE (`added`)",
        ] {
            let mut ddl = normal.clone();
            ddl.query = query.into();
            assert!(replayable_index(&ddl, &index_job(&ddl), true), "{query}");
        }
        for query in [
            "ALTER TABLE replay.t ADD INDEX(added)",
            "ALTER TABLE replay.t ADD UNIQUE INDEX idx_added(added)",
            "ALTER TABLE replay.t ADD INDEX other(added)",
            "ALTER TABLE replay.t ADD INDEX idx_added(id)",
            "ALTER TABLE replay.t ADD INDEX idx_added(added DESC)",
            "ALTER TABLE replay.t ADD INDEX idx_added(added) COMMENT 'extra'",
            "ALTER TABLE replay.t ADD INDEX idx_added(added),ADD COLUMN other INT",
            "ALTER TABLE replay.t ADD INDEX idx_added(added),ADD INDEX n(v)",
            "ALTER TABLE replay.t ADD INDEX idx_added(added);DROP TABLE replay.other",
            "ALTER TABLE replay.t ADD INDEX idx_added((added+1))",
            "ALTER TABLE replay.t ADD INDEX idx_added(v(8))",
            "ALTER TABLE replay.t ADD INDEX idx_added(added) INVISIBLE",
            "ALTER TABLE replay.t ADD INDEX idx_added(added) WHERE added>0",
            "ALTER TABLE other.t ADD INDEX idx_added(added)",
            "ALTER TABLE replay.other ADD INDEX idx_added(added)",
            "ALTER TABLE t ADD INDEX idx_added(added)",
            "CREATE INDEX idx_added ON replay.t(added)",
            "ALTER TABLE replay.t DROP INDEX idx_added",
            "TRUNCATE TABLE replay.t",
            "invalid SQL",
        ] {
            let mut ddl = normal.clone();
            ddl.query = query.into();
            assert!(!replayable_index(&ddl, &index_job(&ddl), true), "{query}");
        }
    }
    #[test]
    fn index_replay_retains_durable_identity_and_rejects_known_or_adopted_jobs() {
        for mutation in 0..14 {
            let mut ddl = index_ddl("replay", "t", 100);
            let mut job = index_job(&ddl);
            let mut replay = true;
            match mutation {
                0 => replay = false,
                1 => ddl.job["type"] = json!(8),
                2 => job.submitted = false,
                3 => job.done = true,
                4 => job.id = Some(17),
                5 => {
                    job.adoption = Some(adoption::Proof {
                        table_id: 1,
                        schema: json!({}),
                    })
                }
                6 => job.ts += 1,
                7 => job.hash[0] ^= 1,
                8 => job.query.push(' '),
                9 => job.db.push('x'),
                10 => job.table.push('x'),
                11 => ddl.ts += 1,
                12 => job.indexes.clear(),
                _ => job.indexes.push("other".into()),
            }
            assert!(!replayable_index(&ddl, &job, replay), "mutation {mutation}");
        }
    }

    fn rename_ddl(scope: &str, old: &str, new: &str) -> Ddl {
        let before = ddl(scope, old, 100).table;
        let mut source: Value =
            serde_json::from_str(include_str!("../../../tests/fixtures/add-column-job.json"))
                .unwrap();
        source["type"] = json!(14);
        source["schema_name"] = json!(scope);
        source["table_name"] = json!(old);
        source["table_id"] = json!(before.id);
        source["query"] = json!(format!(
            "RENAME TABLE {} TO {}.{}",
            before.qualified,
            crate::codec::quote(scope),
            crate::codec::quote(new)
        ));
        source["binlog"]["TableInfo"]["name"] = json!({"O":new,"L":new.to_lowercase()});
        Ddl::from_job(source, 100, &before).unwrap()
    }
    #[test]
    fn native_single_rename_excludes_swaps_cross_schema_noops_and_other_statements() {
        let normal = rename_ddl("db", "old", "new");
        assert!(normal.single_rename());
        assert!(rename_ddl("库`名", "旧`表", "新`表").single_rename());
        assert!(!rename_ddl("db", "same", "SAME").single_rename());
        for query in [
            "RENAME TABLE db.old TO other.new",
            "RENAME TABLE db.old TO db.new,db.b TO db.a",
            "RENAME TABLE db.old TO db.new;DROP TABLE db.x",
            "ALTER TABLE db.old RENAME TO db.new",
        ] {
            let mut candidate = normal.clone();
            candidate.query = query.into();
            assert!(!candidate.single_rename(), "{query}");
        }
        let mut candidate = normal.clone();
        candidate.renamed_from = None;
        assert!(!candidate.single_rename());
        candidate = normal.clone();
        candidate.job["type"] = json!(4);
        assert!(!candidate.single_rename());
    }
    #[test]
    fn native_rename_replay_requires_exact_unfinished_intent_without_a_known_job() {
        let ddl = rename_ddl("db", "old", "new");
        let mut original = job(&ddl);
        original.floor = 42;
        assert!(replayable_rename(&ddl, &original, true));
        assert_eq!(original.floor, 42);
        assert!(!replayable_rename(&ddl, &original, false));
        let mut changed = job(&ddl);
        changed.id = Some(43);
        assert!(!replayable_rename(&ddl, &changed, true));
        changed = job(&ddl);
        changed.done = true;
        assert!(!replayable_rename(&ddl, &changed, true));
        changed = job(&ddl);
        changed.query.push(' ');
        assert!(!replayable_rename(&ddl, &changed, true));
        changed = job(&ddl);
        changed.hash[0] ^= 1;
        assert!(!replayable_rename(&ddl, &changed, true));
        changed = job(&ddl);
        changed.table = "other".into();
        assert!(!replayable_rename(&ddl, &changed, true));
    }

    fn add_column_ddl(scope: &str, name: &str, ts: u64) -> Ddl {
        let before = drop_column_ddl(scope, name, ts);
        let mut source = ddl(scope, name, ts).job;
        source["type"] = json!(5);
        source["query"] = json!(format!(
            "ALTER TABLE {} ADD COLUMN added INT",
            before.table.qualified
        ));
        let column = &mut source["binlog"]["TableInfo"]["cols"][2];
        column["type"]["Flag"] = json!(0);
        column["default"] = Value::Null;
        column["origin_default"] = Value::Null;
        Ddl::from_job(source, ts, &before.table).unwrap()
    }

    #[test]
    fn replay_add_column_requires_a_plain_matching_append() {
        let ddl = add_column_ddl("db", "t", 100);
        assert!(replayable_column(&ddl, &job(&ddl), true));
        assert!(!replayable_column(&ddl, &job(&ddl), false));
        for query in [
            "ALTER TABLE db.t ADD COLUMN added BIGINT",
            "ALTER TABLE db.t ADD COLUMN added INT DEFAULT 3",
            "ALTER TABLE db.t ADD COLUMN added INT NOT NULL",
            "ALTER TABLE db.t ADD COLUMN added INT AS (id+1)",
            "ALTER TABLE db.t ADD COLUMN added INT FIRST",
            "ALTER TABLE db.t ADD COLUMN IF NOT EXISTS added INT",
            "ALTER TABLE db.t ADD COLUMN added INT /*! NOT NULL */",
            "ALTER TABLE db.t ADD COLUMN other INT",
            "ALTER TABLE db.t ADD COLUMN added INT, DROP COLUMN v",
            "ALTER TABLE db.t ADD COLUMN added INT; DROP TABLE db.t",
            "ALTER TABLE db.t DROP COLUMN absent",
            "ALTER TABLE wrong.t ADD COLUMN added INT",
            "ALTER TABLE t ADD COLUMN added INT",
        ] {
            let mut changed = ddl.clone();
            changed.query = query.into();
            assert!(
                !replayable_column(&changed, &job(&changed), true),
                "{query}"
            );
        }
        let mut altered = ddl.clone();
        altered.table.columns.last_mut().unwrap().flag = 1;
        assert!(!replayable_column(&altered, &job(&altered), true));
        let mut pending = job(&ddl);
        pending.hash[0] ^= 1;
        assert!(!replayable_column(&ddl, &pending, true));
    }

    fn drop_column_ddl(scope: &str, name: &str, ts: u64) -> Ddl {
        let before = ddl(scope, name, ts);
        let mut source = before.job;
        source["type"] = json!(6);
        source["query"] = json!(format!(
            "ALTER TABLE {}.{} DROP COLUMN added",
            crate::codec::quote(scope),
            crate::codec::quote(name)
        ));
        source["binlog"]["TableInfo"]["cols"]
            .as_array_mut()
            .unwrap()
            .retain(|column| column["name"]["O"] != "added");
        Ddl::from_job(source, ts, &before.table).unwrap()
    }

    #[test]
    fn missing_drop_column_replay_requires_exact_single_column_and_expected_absence() {
        let ddl = drop_column_ddl("db", "t", 100);
        assert!(!ddl.table.columns.iter().any(|c| c.name == "added"));
        assert!(replayable_column(&ddl, &job(&ddl), true));
        assert!(!replayable_column(&ddl, &job(&ddl), false));
        for query in [
            "ALTER TABLE db.t DROP COLUMN id",
            "ALTER TABLE other.t DROP COLUMN added",
            "ALTER TABLE db.other DROP COLUMN added",
            "ALTER TABLE db.t DROP COLUMN added CASCADE",
            "ALTER TABLE db.t DROP COLUMN added, DROP COLUMN v",
            "ALTER TABLE db.t DROP COLUMN added; DROP TABLE db.t",
            "TRUNCATE TABLE db.t",
            "DROP TABLE db.t",
        ] {
            let mut changed = ddl.clone();
            changed.query = query.into();
            assert!(
                !replayable_column(&changed, &job(&changed), true),
                "{query}"
            );
        }
        for mutation in 0..9 {
            let mut changed = job(&ddl);
            match mutation {
                0 => changed.ts += 1,
                1 => changed.hash[0] ^= 1,
                2 => changed.query.push(' '),
                3 => changed.db.push('x'),
                4 => changed.table.push('x'),
                5 => changed.id = Some(17),
                6 => changed.done = true,
                7 => changed.submitted = false,
                _ => {
                    changed.adoption = Some(adoption::Proof {
                        table_id: 1,
                        schema: json!({}),
                    })
                }
            }
            assert!(
                !replayable_column(&ddl, &changed, true),
                "mutation {mutation}"
            );
        }
    }

    fn drop_index_ddl(scope: &str, name: &str, ts: u64) -> Ddl {
        let before = index_ddl(scope, name, ts);
        let mut source = before.job.clone();
        source["type"] = json!(8);
        source["query"] = json!(format!(
            "DROP INDEX `idx_added` ON {}.{}",
            crate::codec::quote(scope),
            crate::codec::quote(name)
        ));
        source["binlog"]["TableInfo"]["index_info"] = json!([]);
        Ddl::from_job(source, ts, &before.table).unwrap()
    }

    #[test]
    fn missing_drop_index_replay_requires_exact_named_secondary_index_and_expected_absence() {
        let ddl = drop_index_ddl("db", "t", 100);
        assert!(replayable_drop_index(&ddl, &job(&ddl), true));
        assert!(!replayable_drop_index(&ddl, &job(&ddl), false));
        for query in [
            "ALTER TABLE db.t DROP INDEX idx_added",
            "DROP INDEX idx_added ON db.t",
        ] {
            let mut candidate = ddl.clone();
            candidate.query = query.into();
            assert!(
                replayable_drop_index(&candidate, &job(&candidate), true),
                "{query}"
            );
        }
        for query in [
            "DROP INDEX idx_added ON other.t",
            "DROP INDEX idx_added ON db.other",
            "DROP INDEX idx_added ON t",
            "DROP INDEX PRIMARY ON db.t",
            "ALTER TABLE db.t DROP PRIMARY KEY",
            "ALTER TABLE db.t DROP FOREIGN KEY idx_added",
            "ALTER TABLE db.t DROP INDEX idx_added, DROP COLUMN added",
            "DROP INDEX idx_added ON db.t; DROP TABLE db.t",
            "DROP TABLE db.t",
            "TRUNCATE TABLE db.t",
        ] {
            let mut candidate = ddl.clone();
            candidate.query = query.into();
            assert!(
                !replayable_drop_index(&candidate, &job(&candidate), true),
                "{query}"
            );
        }
        let mut still_present = ddl.clone();
        still_present.table = index_ddl("db", "t", 100).table;
        assert!(!replayable_drop_index(
            &still_present,
            &job(&still_present),
            true
        ));
        for mutation in 0..10 {
            let mut changed = job(&ddl);
            let mut candidate = ddl.clone();
            match mutation {
                0 => changed.ts += 1,
                1 => changed.hash[0] ^= 1,
                2 => changed.query.push(' '),
                3 => changed.db.push('x'),
                4 => changed.table.push('x'),
                5 => changed.id = Some(17),
                6 => changed.done = true,
                7 => changed.submitted = false,
                8 => {
                    changed.adoption = Some(adoption::Proof {
                        table_id: 1,
                        schema: json!({}),
                    })
                }
                _ => candidate.job["type"] = json!(6),
            }
            assert!(
                !replayable_drop_index(&candidate, &changed, true),
                "mutation {mutation}"
            );
        }
    }

    pub(crate) enum Change {
        DropColumn,
        DropIndex,
        AddColumn,
    }

    pub(crate) async fn real_change_cases(
        fixture: ReplayFixture<'_>,
        observer: &mut MySqlConnection,
        change: Change,
    ) -> Value {
        let ReplayFixture {
            pool,
            parent,
            feed,
            scope,
            target,
            pd_endpoint,
        } = fixture;
        let version: String = sqlx::query_scalar("SELECT VERSION()")
            .fetch_one(&mut *observer)
            .await
            .unwrap();
        if !version.contains("TiDB") {
            return json!({"applicable":false});
        }
        let index = matches!(change, Change::DropIndex);
        let add = matches!(change, Change::AddColumn);
        let kind = match change {
            Change::DropIndex => "drop_index",
            Change::DropColumn => "drop_column",
            Change::AddColumn => "add_column",
        };
        let late = if add { "late-add" } else { "late-drop" };
        let mut results = Vec::new();
        for action in [
            "absent",
            late,
            "mismatched-schema",
            "checkpoint",
            "stale-owner",
        ] {
            let name = format!("{kind}_{}", action.replace('-', "_"));
            let case_feed = format!("{feed}/{kind}-replay/{action}");
            let role = format!("{case_feed}/owner");
            let authority = parent
                .assign(&role, kind.as_bytes().to_vec(), &parent.local_capture_id)
                .await
                .unwrap();
            let mut pd = crate::source::Pd::connect(pd_endpoint).await.unwrap();
            let (physical, logical) = pd.tso().await.unwrap();
            let ts = (physical as u64) << 18 | logical as u64;
            let create = ddl(scope, &name, ts);
            observer.execute(create.query.as_str()).await.unwrap();
            observer
                .execute(format!("INSERT INTO `{scope}`.`{name}` VALUES(7,'preserved',3)").as_str())
                .await
                .unwrap();
            if index {
                observer
                    .execute(index_ddl(scope, &name, ts).query.as_str())
                    .await
                    .unwrap();
            }
            let ddl = match change {
                Change::DropIndex => drop_index_ddl(scope, &name, ts),
                Change::DropColumn => drop_column_ddl(scope, &name, ts),
                Change::AddColumn => {
                    observer
                        .execute(drop_column_ddl(scope, &name, ts).query.as_str())
                        .await
                        .unwrap();
                    add_column_ddl(scope, &name, ts)
                }
            };
            let hash = Sha256::digest(ddl.query.as_bytes()).to_vec();
            let floor: u64 = sqlx::query_scalar(
                "SELECT CAST(COALESCE(MAX(JOB_ID),0) AS UNSIGNED) FROM information_schema.ddl_jobs",
            )
            .fetch_one(&mut *observer)
            .await
            .unwrap();
            sqlx::query("INSERT INTO tidb_cdc.checkpoints(feed,ts,schema_json) VALUES(?,?,?)")
                .bind(&case_feed)
                .bind(ts - 1)
                .bind("{}")
                .execute(&mut *observer)
                .await
                .unwrap();
            sqlx::query("INSERT INTO tidb_cdc.ddl_jobs(feed,ts,query_hash,query_text,db_name,table_name,job_floor,session_id,index_names,submitted,done) VALUES(?,?,?,?,?,?,?,0,'[]',TRUE,FALSE)")
            .bind(&case_feed).bind(ts).bind(&hash).bind(&ddl.query).bind(scope).bind(&name).bind(floor).execute(&mut *observer).await.unwrap();
            let mut session = sql_control::Session::open(
                pool.clone(),
                Some(&authority),
                &case_feed,
                format!("{case_feed}/ddl"),
            )
            .await
            .unwrap();
            let (_stop, mut control) = Control::new(String::new());
            control.authority = Some(authority.clone());
            control.downstream = target.into();
            let result = if action == "absent" {
                execute(
                    &ddl,
                    &mut session,
                    &case_feed,
                    true,
                    &mut control,
                    &mut pd,
                    None,
                )
                .await
            } else {
                let (waiting, resume) = pause_missing(&case_feed);
                let task = tokio::spawn({
                    let feed = case_feed.clone();
                    let ddl = ddl.clone();
                    async move {
                        let result =
                            execute(&ddl, &mut session, &feed, true, &mut control, &mut pd, None)
                                .await;
                        (result, session)
                    }
                });
                tokio::time::timeout(Duration::from_secs(5), waiting)
                    .await
                    .unwrap()
                    .unwrap();
                match action {
                    "late-drop" | "late-add" => {
                        observer.execute(ddl.query.as_str()).await.unwrap();
                    }
                    "mismatched-schema" => {
                        observer.execute(ddl.query.as_str()).await.unwrap();
                        observer
                            .execute(
                                format!("ALTER TABLE `{scope}`.`{name}` ADD COLUMN unrelated INT")
                                    .as_str(),
                            )
                            .await
                            .unwrap();
                    }
                    "checkpoint" => {
                        sqlx::query("UPDATE tidb_cdc.checkpoints SET ts=? WHERE feed=?")
                            .bind(ts)
                            .bind(&case_feed)
                            .execute(&mut *observer)
                            .await
                            .unwrap();
                    }
                    "stale-owner" => {
                        parent
                            .assign(&role, b"moved".to_vec(), &parent.local_capture_id)
                            .await
                            .unwrap();
                    }
                    _ => unreachable!(),
                }
                resume.send(()).unwrap();
                let (outcome, returned) = tokio::time::timeout(Duration::from_secs(15), task)
                    .await
                    .unwrap()
                    .unwrap();
                session = returned;
                outcome
            };
            let error = result.as_ref().err().map(|e| format!("{e:#}"));
            let done: bool = sqlx::query_scalar(
                "SELECT done FROM tidb_cdc.ddl_jobs WHERE feed=? AND ts=? AND query_hash=?",
            )
            .bind(&case_feed)
            .bind(ts)
            .bind(&hash)
            .fetch_one(&mut *observer)
            .await
            .unwrap();
            if action == "absent" || action == late {
                assert!(result.is_ok() && done, "{action}: {error:?}");
                ddl.validate_result(&mut session).await.unwrap();
                session.finish().await.unwrap();
            } else {
                assert!(result.is_err() && !done, "{action}: {error:?}");
                drop(session);
                if action == "checkpoint" {
                    assert!(error.as_ref().unwrap().contains("after its checkpoint"));
                }
            }
            let rows: Vec<(i64, String)> =
                sqlx::query_as(&format!("SELECT id,v FROM `{scope}`.`{name}`"))
                    .fetch_all(&mut *observer)
                    .await
                    .unwrap();
            assert_eq!(rows, vec![(7, "preserved".into())]);
            let count_query = if index {
                "SELECT COUNT(*) FROM information_schema.statistics WHERE table_schema=? AND table_name=? AND index_name='idx_added'"
            } else {
                "SELECT COUNT(*) FROM information_schema.columns WHERE table_schema=? AND table_name=? AND column_name='added'"
            };
            let column_count: i64 = sqlx::query_scalar(count_query)
                .bind(scope)
                .bind(&name)
                .fetch_one(&mut *observer)
                .await
                .unwrap();
            assert_eq!(
                column_count,
                i64::from(add != matches!(action, "checkpoint" | "stale-owner"))
            );
            let checkpoint: u64 =
                sqlx::query_scalar("SELECT ts FROM tidb_cdc.checkpoints WHERE feed=?")
                    .bind(&case_feed)
                    .fetch_one(&mut *observer)
                    .await
                    .unwrap();
            assert_eq!(checkpoint, if action == "checkpoint" { ts } else { ts - 1 });
            parent.check().await.unwrap();
            let mut result = json!({"case":action,"done":done,"error":error,"source_ts":ts,"rows_preserved":true,"checkpoint_unchanged":true});
            result[if index {
                "index_present"
            } else {
                "column_present"
            }] = json!(column_count > 0);
            results.push(result);
        }
        let mut report = json!({"applicable":true,"cases":results,"missing_submission_recovered":true,"mismatched_schema_rejected":true,"checkpoint_and_stale_owner_rejected":true,"rows_preserved":true});
        report[if add {
            "late_add_converges"
        } else {
            "late_drop_converges"
        }] = json!(true);
        report
    }

    mod observed_index_tests {
        use super::*;
        use sqlx::Connection;

        fn change(scope: &str, name: &str, ts: u64) -> (Ddl, Ddl) {
            let create = ddl(scope, name, ts - 1);
            let mut job = create.job.clone();
            job["type"] = json!(7);
            job["query"] = json!(format!(
                "ALTER TABLE `{scope}`.`{name}` ADD INDEX idx_v(v(32))"
            ));
            job["binlog"]["TableInfo"]["index_info"] = json!([{
                "id":1,"idx_name":{"O":"idx_v","L":"idx_v"},
                "tbl_name":{"O":name,"L":name.to_lowercase()},
                "idx_cols":[{"name":{"O":"v","L":"v"},"offset":1,"length":32}],
                "state":5,"index_type":1,"is_unique":false,"is_primary":false,
                "is_invisible":false,"is_global":false,"comment":""
            }]);
            job["binlog"]["TableInfo"]["max_idx_id"] = json!(1);
            let change = Ddl::from_job(job, ts, &create.table).unwrap();
            (create, change)
        }

        #[tokio::test]
        #[ignore = "requires disposable real TiDB/TiKV, PD and bounded ingest scratch"]
        async fn real_observed_index() {
            let target = std::env::var("SQL_CONTROL_TEST_TARGET").unwrap();
            let pd_url = std::env::var("SQL_CONTROL_TEST_PD").unwrap();
            let expected_async = std::env::var("OBSERVED_INDEX_EXPECT_ASYNC").unwrap() == "1";
            let unique = uuid::Uuid::new_v4().simple().to_string();
            let (failed, _) = tokio::sync::watch::channel(false);
            let mut presence = crate::presence::Presence::register(
                &pd_url,
                &format!("observed-index-{unique}"),
                "127.0.0.1:1",
                failed,
            )
            .await
            .unwrap();
            assert!(presence.try_lead().await.unwrap());
            let root = presence.authority().unwrap();
            let mut pd = crate::source::Pd::connect(&pd_url).await.unwrap();
            let source = pd.cluster_id;
            let mut observer = crate::sql_sink::connect(&target).await.unwrap();
            crate::worker::metadata(&mut observer).await.unwrap();
            let version: String = sqlx::query_scalar("SELECT VERSION()")
                .fetch_one(&mut observer)
                .await
                .unwrap();
            assert!(version.contains("TiDB"));
            observer
                .execute("SET GLOBAL tidb_ddl_reorg_max_write_speed=131072")
                .await
                .unwrap();
            let scope = format!("index_{unique}");
            observer
                .execute(format!("CREATE DATABASE `{scope}`").as_str())
                .await
                .unwrap();
            let mut proofs = Vec::new();
            for (name, capacity, mismatch) in [
                ("observed", 4u64, false),
                ("single", 1, false),
                ("mismatch", 4, true),
            ] {
                let feed = format!("{source}:managed:{unique}:{name}");
                let parent = root
                    .assign(&feed, b"index".to_vec(), &root.capture_id)
                    .await
                    .unwrap();
                let (physical, logical) = pd.tso().await.unwrap();
                let ts = (physical as u64) << 18 | logical as u64;
                let (create, mut ddl) = change(&scope, name, ts);
                observer.execute(create.query.as_str()).await.unwrap();
                for batch in 0..4 {
                    let values = (0..250)
                        .map(|i| format!("({},REPEAT('x',128),3)", batch * 250 + i))
                        .collect::<Vec<_>>()
                        .join(",");
                    observer
                        .execute(
                            format!("INSERT INTO `{scope}`.`{name}`(id,v,added) VALUES {values}")
                                .as_str(),
                        )
                        .await
                        .unwrap();
                }
                sqlx::query(
                    "INSERT INTO tidb_cdc.checkpoints(feed,ts,schema_json) VALUES(?,?,'{}')",
                )
                .bind(&feed)
                .bind(ts - 1)
                .execute(&mut observer)
                .await
                .unwrap();
                if mismatch {
                    ddl.table.columns[2].name = "different_added".into();
                }
                let pool = Pool::new(&target, capacity, 1).unwrap();
                let role = format!("{feed}/ddl/execute");
                let mut session =
                    sql_control::Session::open(pool.clone(), Some(&parent), &feed, role.clone())
                        .await
                        .unwrap();
                let old_id: u64 = sqlx::query_scalar("SELECT CONNECTION_ID()")
                    .fetch_one(&mut *session)
                    .await
                    .unwrap();
                let (_stop, mut control) = Control::new(String::new());
                control.authority = Some(parent.clone());
                control.downstream = target.clone();
                let started = std::time::Instant::now();
                execute(
                    &ddl,
                    &mut session,
                    &feed,
                    false,
                    &mut control,
                    &mut pd,
                    None,
                )
                .await
                .unwrap();
                let returned_ms = started.elapsed().as_millis();
                let current_id: u64 = sqlx::query_scalar("SELECT CONNECTION_ID()")
                    .fetch_one(&mut *session)
                    .await
                    .unwrap();
                let (id, done): (Option<u64>, bool) = sqlx::query_as(
                    "SELECT job_id,done FROM tidb_cdc.ddl_jobs WHERE feed=? AND ts=?",
                )
                .bind(&feed)
                .bind(ts)
                .fetch_one(&mut observer)
                .await
                .unwrap();
                let asynchronous = expected_async && capacity > 1;
                assert_eq!(!done, asynchronous, "case={name} returned_ms={returned_ms}");
                assert_eq!(current_id != old_id, asynchronous);
                let proof_state = if asynchronous {
                    let id = id.unwrap();
                    let state: String = sqlx::query_scalar(
                "SELECT CAST(STATE AS CHAR) FROM information_schema.ddl_jobs WHERE JOB_ID=?",
            )
            .bind(id)
            .fetch_one(&mut observer)
            .await
            .unwrap();
                    assert_eq!(state, "running");
                    let token: Vec<u8> = sqlx::query_scalar(
                "SELECT token FROM tidb_cdc.worker_connections WHERE feed=? AND session_id=?",
            )
            .bind(role.as_bytes())
            .bind(old_id)
            .fetch_one(&mut observer)
            .await
            .unwrap();
                    let witness = format!(
                        "ticdc-rs-session:{}",
                        &format!("{:x}", Sha256::digest(&token))[..40]
                    );
                    let live: Option<u64> =
                        sqlx::query_scalar("SELECT CAST(IS_USED_LOCK(?) AS UNSIGNED)")
                            .bind(witness)
                            .fetch_one(&mut observer)
                            .await
                            .unwrap();
                    assert!(
                        live.is_some_and(|v| v > 0),
                        "running native command lost its execution witness"
                    );
                    state
                } else {
                    "completed".into()
                };
                let validation = validate(&mut session, &feed, &ddl.table).await;
                assert_eq!(validation.is_ok(), !mismatch);
                let saved: u64 =
                    sqlx::query_scalar("SELECT ts FROM tidb_cdc.checkpoints WHERE feed=?")
                        .bind(&feed)
                        .fetch_one(&mut observer)
                        .await
                        .unwrap();
                assert_eq!(
                    saved,
                    ts - 1,
                    "no work may advance a checkpoint before schema validation"
                );
                let mut dml_during_index = false;
                if !mismatch {
                    observer
                        .execute(
                            format!("INSERT INTO `{scope}`.`{name}` VALUES(1001,'during-index',3)")
                                .as_str(),
                        )
                        .await
                        .unwrap();
                    if asynchronous {
                        let state: String = sqlx::query_scalar(
                    "SELECT CAST(STATE AS CHAR) FROM information_schema.ddl_jobs WHERE JOB_ID=?",
                )
                .bind(id.unwrap())
                .fetch_one(&mut observer)
                .await
                .unwrap();
                        assert_eq!(state, "running", "DML must complete during index backfill");
                        dml_during_index = true;
                    }
                    let blocked = [(scope.clone(), name.to_string())];
                    refresh(
                        &mut session,
                        &feed,
                        ts + 1,
                        Some(&blocked),
                        &[&ddl.table],
                        &control,
                    )
                    .await
                    .unwrap();
                    assert!(sqlx::query_scalar::<_, bool>(
                        "SELECT done FROM tidb_cdc.ddl_jobs WHERE feed=? AND ts=?"
                    )
                    .bind(&feed)
                    .bind(ts)
                    .fetch_one(&mut observer)
                    .await
                    .unwrap());
                } else {
                    for _ in 0..200 {
                        let state: String=sqlx::query_scalar("SELECT CAST(STATE AS CHAR) FROM information_schema.ddl_jobs WHERE DB_NAME=? AND TABLE_NAME=? AND JOB_TYPE='add index' ORDER BY JOB_ID DESC LIMIT 1").bind(&scope).bind(name).fetch_one(&mut observer).await.unwrap();
                        if matches!(state.as_str(), "done" | "synced") {
                            break;
                        }
                        tokio::time::sleep(Duration::from_millis(50)).await;
                    }
                }
                session.finish().await.unwrap();
                let count: i64 =
                    sqlx::query_scalar(&format!("SELECT COUNT(*) FROM `{scope}`.`{name}`"))
                        .fetch_one(&mut observer)
                        .await
                        .unwrap();
                assert_eq!(count, if mismatch { 1000 } else { 1001 });
                let public: i64=sqlx::query_scalar("SELECT COUNT(*) FROM information_schema.statistics WHERE TABLE_SCHEMA=? AND TABLE_NAME=? AND INDEX_NAME='idx_v'").bind(&scope).bind(name).fetch_one(&mut observer).await.unwrap();
                assert_eq!(public, 1);
                parent.check().await.unwrap();
                pool.close().await.unwrap();
                proofs.push(json!({"case":name,"capacity":capacity,"returned_ms":returned_ms,"accepted_running":asynchronous,"native_state_at_return":proof_state,"physical_socket_replaced":current_id!=old_id,"schema_validation_ok":validation.is_ok(),"checkpoint_preserved":true,"index_public":true,"preserved_rows":count,"dml_during_index":dml_during_index,"dependent_refresh_completed":!mismatch}));
            }
            if expected_async {
                for action in ["stale-before-accept", "cancel-before-accept"] {
                    proofs.push(
                        race_case(action, &root, &scope, &target, &pd_url, &mut observer).await,
                    );
                }
            }
            if expected_async {
                proofs.push(
                    progress_snapshot_case(&root, &scope, &target, &pd_url, &mut observer).await,
                );
            }
            observer.close().await.unwrap();
            presence.close().await;
            println!(
                "OBSERVED_INDEX_RECEIPT {}",
                json!({"version":version,"expected_async":expected_async,"cases":proofs})
            );
        }

        async fn race_case(
            action: &str,
            root: &Authority,
            scope: &str,
            target: &str,
            pd_url: &str,
            observer: &mut MySqlConnection,
        ) -> Value {
            let mut pd = crate::source::Pd::connect(pd_url).await.unwrap();
            let feed = format!("{}:managed:{scope}:{action}", pd.cluster_id);
            let parent = root
                .assign(&feed, b"index-race".to_vec(), &root.capture_id)
                .await
                .unwrap();
            let (physical, logical) = pd.tso().await.unwrap();
            let ts = (physical as u64) << 18 | logical as u64;
            let name = action.replace('-', "_");
            let (create, ddl) = change(scope, &name, ts);
            observer.execute(create.query.as_str()).await.unwrap();
            for batch in 0..4 {
                let values = (0..250)
                    .map(|i| format!("({},REPEAT('x',128),3)", batch * 250 + i))
                    .collect::<Vec<_>>()
                    .join(",");
                observer
                    .execute(
                        format!("INSERT INTO `{scope}`.`{name}`(id,v,added) VALUES {values}")
                            .as_str(),
                    )
                    .await
                    .unwrap();
            }
            sqlx::query("INSERT INTO tidb_cdc.checkpoints(feed,ts,schema_json) VALUES(?,?,'{}')")
                .bind(&feed)
                .bind(ts - 1)
                .execute(&mut *observer)
                .await
                .unwrap();
            let pool = Pool::new(target, 4, 1).unwrap();
            let role = format!("{feed}/ddl/execute");
            let mut session =
                sql_control::Session::open(pool.clone(), Some(&parent), &feed, role.clone())
                    .await
                    .unwrap();
            let original_id: u64 = sqlx::query_scalar("SELECT CONNECTION_ID()")
                .fetch_one(&mut *session)
                .await
                .unwrap();
            let (_stop, mut control) = Control::new(String::new());
            control.authority = Some(parent.clone());
            control.downstream = target.into();
            let (entered, waiting) = oneshot::channel();
            let (resume, receive) = oneshot::channel();
            assert!(HOOKS
                .lock()
                .unwrap()
                .insert(
                    feed.clone(),
                    Hook {
                        entered,
                        resume: receive
                    }
                )
                .is_none());
            let task = tokio::spawn({
                let feed = feed.clone();
                let ddl = ddl.clone();
                async move {
                    let result = execute(
                        &ddl,
                        &mut session,
                        &feed,
                        false,
                        &mut control,
                        &mut pd,
                        None,
                    )
                    .await;
                    (result, session)
                }
            });
            tokio::time::timeout(Duration::from_secs(10), waiting)
                .await
                .unwrap()
                .unwrap();
            assert!(!task.is_finished());
            let (id, done): (Option<u64>, bool) =
                sqlx::query_as("SELECT job_id,done FROM tidb_cdc.ddl_jobs WHERE feed=? AND ts=?")
                    .bind(&feed)
                    .bind(ts)
                    .fetch_one(&mut *observer)
                    .await
                    .unwrap();
            let id = id.unwrap();
            assert!(!done);
            let no_early_acceptance = if action == "stale-before-accept" {
                root.assign(&feed, b"replaced".to_vec(), &root.capture_id)
                    .await
                    .unwrap();
                resume.send(()).unwrap();
                let (result, mut returned) = tokio::time::timeout(Duration::from_secs(15), task)
                    .await
                    .unwrap()
                    .unwrap();
                result.unwrap();
                let current: u64 = sqlx::query_scalar("SELECT CONNECTION_ID()")
                    .fetch_one(&mut *returned)
                    .await
                    .unwrap();
                assert_eq!(current, original_id);
                assert!(parent.check().await.is_err());
                returned.finish().await.unwrap();
                true
            } else {
                task.abort();
                assert!(matches!(task.await, Err(error) if error.is_cancelled()));
                drop(resume);
                for _ in 0..300 {
                    let state: String = sqlx::query_scalar(
                "SELECT CAST(STATE AS CHAR) FROM information_schema.ddl_jobs WHERE JOB_ID=?",
            )
            .bind(id)
            .fetch_one(&mut *observer)
            .await
            .unwrap();
                    assert!(!matches!(
                        state.as_str(),
                        "cancelled" | "rollback done" | "rollingback"
                    ));
                    if matches!(state.as_str(), "done" | "synced") {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
                parent.check().await.unwrap();
                let mut recovered =
                    sql_control::Session::open(pool.clone(), Some(&parent), &feed, role)
                        .await
                        .unwrap();
                let mut pd = crate::source::Pd::connect(pd_url).await.unwrap();
                let (_stop, mut control) = Control::new(String::new());
                control.authority = Some(parent.clone());
                control.downstream = target.into();
                execute(
                    &ddl,
                    &mut recovered,
                    &feed,
                    true,
                    &mut control,
                    &mut pd,
                    None,
                )
                .await
                .unwrap();
                validate(&mut recovered, &feed, &ddl.table).await.unwrap();
                recovered.finish().await.unwrap();
                true
            };
            let saved: u64 = sqlx::query_scalar("SELECT ts FROM tidb_cdc.checkpoints WHERE feed=?")
                .bind(&feed)
                .fetch_one(&mut *observer)
                .await
                .unwrap();
            assert_eq!(saved, ts - 1);
            let jobs:i64=sqlx::query_scalar("SELECT COUNT(*) FROM information_schema.ddl_jobs WHERE DB_NAME=? AND TABLE_NAME=? AND JOB_TYPE='add index'").bind(scope).bind(&name).fetch_one(&mut *observer).await.unwrap();
            assert_eq!(jobs, 1, "must not resubmit a proven native index");
            let count: i64 =
                sqlx::query_scalar(&format!("SELECT COUNT(*) FROM `{scope}`.`{name}`"))
                    .fetch_one(&mut *observer)
                    .await
                    .unwrap();
            assert_eq!(count, 1000);
            pool.close().await.unwrap();
            json!({"case":action,"no_early_acceptance":no_early_acceptance,"known_native_job":id,"native_jobs":jobs,"checkpoint_preserved":true,"preserved_rows":count,"recovery_without_resubmission":action=="cancel-before-accept"})
        }

        struct SchemaPinnedProgress<'a> {
            inner: crate::sql_parallel::Progress<'a>,
            entered: Option<oneshot::Sender<()>>,
            resume: Option<oneshot::Receiver<()>>,
            prepared: Arc<std::sync::atomic::AtomicBool>,
            scope: String,
            name: String,
            job: u64,
        }
        #[async_trait::async_trait]
        impl crate::sql_writer::Batch for SchemaPinnedProgress<'_> {
            async fn prepare(
                &mut self,
                down: &mut MySqlConnection,
                control: &Control,
            ) -> Result<()> {
                assert!(!down.is_in_transaction());
                self.prepared
                    .store(true, std::sync::atomic::Ordering::SeqCst);
                crate::sql_writer::Batch::prepare(&mut self.inner, down, control).await
            }
            async fn has_dml(
                &mut self,
                _: &mut MySqlConnection,
                _: &mut Control,
                _: &mut crate::source::Pd,
            ) -> Result<bool> {
                Ok(false)
            }
            async fn execute(
                &mut self,
                down: &mut MySqlConnection,
                control: &mut Control,
                pd: &mut crate::source::Pd,
            ) -> Result<u64> {
                assert!(down.is_in_transaction());
                let before:i64=sqlx::query_scalar("SELECT COUNT(*) FROM information_schema.statistics WHERE TABLE_SCHEMA=? AND TABLE_NAME=? AND INDEX_NAME='idx_v'").bind(&self.scope).bind(&self.name).fetch_one(&mut *down).await?;
                assert_eq!(before, 0, "transaction must start before index publication");
                self.entered.take().unwrap().send(()).unwrap();
                self.resume.take().unwrap().await.unwrap();
                let status: String = sqlx::query_scalar(
                    "SELECT CAST(STATE AS CHAR) FROM information_schema.ddl_jobs WHERE JOB_ID=?",
                )
                .bind(self.job)
                .fetch_one(&mut *down)
                .await?;
                assert!(matches!(status.as_str(), "done" | "synced"));
                let pinned:i64=sqlx::query_scalar("SELECT COUNT(*) FROM information_schema.statistics WHERE TABLE_SCHEMA=? AND TABLE_NAME=? AND INDEX_NAME='idx_v'").bind(&self.scope).bind(&self.name).fetch_one(&mut *down).await?;
                assert_eq!(
                    pinned, 0,
                    "the old transaction schema must remain pinned for this regression"
                );
                crate::sql_writer::Batch::execute(&mut self.inner, down, control, pd).await
            }
        }

        async fn progress_snapshot_case(
            root: &Authority,
            scope: &str,
            target: &str,
            pd_url: &str,
            observer: &mut MySqlConnection,
        ) -> Value {
            let expected_fixed = std::env::var("INDEX_SNAPSHOT_EXPECT_FIXED").unwrap() == "1";
            let mut pd = crate::source::Pd::connect(pd_url).await.unwrap();
            let feed = format!("{}:managed:{scope}:progress-snapshot", pd.cluster_id);
            let parent = root
                .assign(&feed, b"snapshot".to_vec(), &root.capture_id)
                .await
                .unwrap();
            let (p, l) = pd.tso().await.unwrap();
            let ts = (p as u64) << 18 | l as u64;
            let name = "progress_snapshot";
            let (create, ddl) = change(scope, name, ts);
            observer.execute(create.query.as_str()).await.unwrap();
            for batch in 0..4 {
                let values = (0..250)
                    .map(|i| format!("({},REPEAT('x',128),3)", batch * 250 + i))
                    .collect::<Vec<_>>()
                    .join(",");
                observer
                    .execute(
                        format!("INSERT INTO `{scope}`.`{name}`(id,v,added) VALUES {values}")
                            .as_str(),
                    )
                    .await
                    .unwrap();
            }
            sqlx::query("INSERT INTO tidb_cdc.checkpoints(feed,ts,schema_json) VALUES(?,?,'{}')")
                .bind(&feed)
                .bind(ts - 1)
                .execute(&mut *observer)
                .await
                .unwrap();
            let pool = Pool::new(target, 4, 1).unwrap();
            let mut session = sql_control::Session::open(
                pool.clone(),
                Some(&parent),
                &feed,
                format!("{feed}/ddl/execute"),
            )
            .await
            .unwrap();
            let (_stop, mut control) = Control::new(String::new());
            control.authority = Some(parent.clone());
            control.downstream = target.into();
            execute(
                &ddl,
                &mut session,
                &feed,
                false,
                &mut control,
                &mut pd,
                None,
            )
            .await
            .unwrap();
            let (id, done): (Option<u64>, bool) =
                sqlx::query_as("SELECT job_id,done FROM tidb_cdc.ddl_jobs WHERE feed=? AND ts=?")
                    .bind(&feed)
                    .bind(ts)
                    .fetch_one(&mut *observer)
                    .await
                    .unwrap();
            let id = id.unwrap();
            assert!(!done);
            validate(&mut session, &feed, &ddl.table).await.unwrap();
            let mut catalog = crate::catalog::Catalog {
                catalog_version: 1,
                filter: crate::filter::Spec {
                    rules: vec![format!("{scope}.*")],
                    case_sensitive: false,
                },
                table_route: Default::default(),
                force_replicate: false,
                next_key: 1,
                tables: vec![],
                views: vec![],
            };
            let key = catalog.add(&ddl.table).unwrap();
            sqlx::query("UPDATE tidb_cdc.checkpoints SET ts=?,schema_json=? WHERE feed=?")
                .bind(ts)
                .bind(serde_json::to_string(&catalog).unwrap())
                .bind(&feed)
                .execute(&mut *observer)
                .await
                .unwrap();
            sqlx::query("INSERT INTO tidb_cdc.checkpoints(feed,ts,schema_json) VALUES(?,?,?)")
                .bind(format!("{feed}/table/{key}"))
                .bind(ts)
                .bind(&ddl.table.fingerprint)
                .execute(&mut *observer)
                .await
                .unwrap();
            let (entered, waiting) = oneshot::channel();
            let (resume, receive) = oneshot::channel();
            let prepared = Arc::new(std::sync::atomic::AtomicBool::new(false));
            let task = tokio::spawn({
                let feed = feed.clone();
                let prepared = prepared.clone();
                let scope = scope.to_string();
                async move {
                    let mut batch = SchemaPinnedProgress {
                        inner: crate::sql_parallel::Progress {
                            feed: &feed,
                            catalog: &catalog,
                            end: ts + 1,
                            active_spans: None,
                        },
                        entered: Some(entered),
                        resume: Some(receive),
                        prepared,
                        scope,
                        name: name.into(),
                        job: id,
                    };
                    let result = crate::sql_writer::transact(
                        &mut session,
                        &mut batch,
                        crate::sql_writer::Session {
                            child_hash: None,
                            feed: &feed,
                            checkpoint: ts,
                            end: Some(ts + 1),
                        },
                        &mut control,
                        &mut pd,
                    )
                    .await;
                    (result, session)
                }
            });
            tokio::time::timeout(Duration::from_secs(10), waiting)
                .await
                .unwrap()
                .unwrap();
            for _ in 0..300 {
                let state: String = sqlx::query_scalar(
                    "SELECT CAST(STATE AS CHAR) FROM information_schema.ddl_jobs WHERE JOB_ID=?",
                )
                .bind(id)
                .fetch_one(&mut *observer)
                .await
                .unwrap();
                if matches!(state.as_str(), "done" | "synced") {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            resume.send(()).unwrap();
            let (result, mut session) = tokio::time::timeout(Duration::from_secs(15), task)
                .await
                .unwrap()
                .unwrap();
            let error = result.as_ref().err().map(|e| format!("{e:#}"));
            assert_eq!(result.is_ok(), expected_fixed, "{error:?}");
            assert_eq!(
                prepared.load(std::sync::atomic::Ordering::SeqCst),
                expected_fixed
            );
            if !expected_fixed {
                assert!(error
                    .as_ref()
                    .unwrap()
                    .contains("index definition mismatch"));
            }
            let cp: u64 = sqlx::query_scalar("SELECT ts FROM tidb_cdc.checkpoints WHERE feed=?")
                .bind(&feed)
                .fetch_one(&mut *observer)
                .await
                .unwrap();
            assert_eq!(cp, ts + u64::from(expected_fixed));
            let (_stop, mut control) = Control::new(String::new());
            control.authority = Some(parent.clone());
            refresh(&mut session, &feed, ts + 2, None, &[&ddl.table], &control)
                .await
                .unwrap();
            validate(&mut session, &feed, &ddl.table).await.unwrap();
            session.finish().await.unwrap();
            parent.check().await.unwrap();
            pool.close().await.unwrap();
            let rows: i64 = sqlx::query_scalar(&format!("SELECT COUNT(*) FROM `{scope}`.`{name}`"))
                .fetch_one(&mut *observer)
                .await
                .unwrap();
            assert_eq!(rows, 1000);
            json!({"case":"progress-schema-snapshot","expected_fixed":expected_fixed,"prepare_before_transaction":prepared.load(std::sync::atomic::Ordering::SeqCst),"native_job":id,"native_done_with_pinned_schema":true,"progress_ok":result.is_ok(),"error":error,"checkpoint_advanced":expected_fixed,"fresh_schema_validation_after_commit":true,"preserved_rows":rows})
        }
    }

    mod table_replay_tests {
        use super::*;
        use sqlx::Connection;

        fn truncate_ddl(scope: &str, name: &str, ts: u64) -> Ddl {
            let mut ddl = ddl(scope, name, ts);
            ddl.job["type"] = json!(11);
            ddl.query = format!("TRUNCATE TABLE {}", ddl.table.qualified);
            ddl
        }

        #[test]
        fn missing_truncate_requires_an_exact_physical_intent() {
            let mut ddl = truncate_ddl("test", "t", 100);
            assert!(table_replay::plain_truncate(&ddl));
            let mut pending = job(&ddl);
            assert!(!table_replay::same_intent(&ddl, &pending));
            pending.target_table_id = Some(45);
            pending.session_id = 31;
            assert!(table_replay::same_intent(&ddl, &pending));
            pending.table = "other".into();
            assert!(!table_replay::same_intent(&ddl, &pending));
            ddl.query.push_str(" PARTITION p0");
            assert!(!table_replay::plain_truncate(&ddl));
        }

        pub(crate) enum TableChange {
            Truncate,
            Drop,
            Recover,
        }

        fn recover_ddl(scope: &str, name: &str, ts: u64) -> Ddl {
            let mut source = ddl(scope, name, ts).job;
            source["type"] = json!(25);
            source["query"] = json!(format!("RECOVER TABLE {scope}.{name}"));
            Ddl::from_job(source, ts, &Table::absent(scope, name)).unwrap()
        }

        fn drop_ddl(scope: &str, name: &str, ts: u64) -> Ddl {
            let create = ddl(scope, name, ts);
            let mut source = create.job;
            source["type"] = json!(4);
            source["query"] = json!(format!("DROP TABLE IF EXISTS {scope}.{name}"));
            Ddl::from_job(source, ts, &create.table).unwrap()
        }

        #[test]
        fn retry_drop_requires_the_original_table_identity() {
            let mut ddl = drop_ddl("test", "t", 100);
            let mut pending = job(&ddl);
            pending.session_id = 31;
            assert!(!table_replay::same_intent(&ddl, &pending));
            pending.target_table_id = Some(142);
            assert!(table_replay::same_intent(&ddl, &pending));
            pending.hash[0] ^= 1;
            assert!(!table_replay::same_intent(&ddl, &pending));
            ddl.query.push_str(", other");
            assert!(!table_replay::plain_drop(&ddl));
        }

        #[test]
        fn only_retarget_an_exact_named_recover_to_a_proven_downstream_drop() {
            let mut ddl = recover_ddl("test", "t", 100);
            let mut pending = job(&ddl);
            assert!(!table_replay::same_intent(&ddl, &pending));
            pending.session_id = 31;
            pending.floor = 201;
            assert!(table_replay::same_intent(&ddl, &pending));
            assert_eq!(recover::pinned_query(&pending), None);
            pending.target_table_id = Some(192);
            assert_eq!(
                recover::pinned_query(&pending).as_deref(),
                Some("RECOVER TABLE BY JOB 201")
            );
            pending.floor = 0;
            assert!(!table_replay::same_intent(&ddl, &pending));
            ddl.query = "  ReCoVeR TABLE `test`.`t`;".into();
            assert!(recover::plain(&ddl) && recover::is_named(&job(&ddl)));
            for query in [
                "RECOVER TABLE BY JOB 42",
                "RECOVER TABLE wrong.t",
                "RECOVER TABLE test.other",
                "RECOVER TABLE t",
                "RECOVER TABLE test.t; DROP TABLE test.t",
                "RECOVER TABLE test.t /* ambiguous */",
                "FLASHBACK TABLE test.t",
            ] {
                ddl.query = query.into();
                assert!(!recover::plain(&ddl), "{query}");
            }
            ddl.query = "RECOVER TABLE test.t".into();
            ddl.job["table_id"] = json!(0);
            assert!(!recover::plain(&ddl));
        }

        pub(crate) async fn real_table_cases(
            fixture: ReplayFixture<'_>,
            observer: &mut MySqlConnection,
            change: TableChange,
        ) -> Value {
            let ReplayFixture {
                pool,
                parent,
                feed,
                scope,
                target,
                pd_endpoint,
            } = fixture;
            let version: String = sqlx::query_scalar("SELECT VERSION()")
                .fetch_one(&mut *observer)
                .await
                .unwrap();
            if !version.contains("TiDB") {
                return json!({"applicable": false});
            }
            let (kind, job_type) = match change {
                TableChange::Truncate => ("truncate", "truncate table"),
                TableChange::Drop => ("drop", "drop table"),
                TableChange::Recover => ("recover", "recover table"),
            };
            let restoring = matches!(change, TableChange::Recover);
            let mut scenarios = vec![
                ("unsent", None),
                ("late_job", None),
                ("live_session", Some("session has not drained")),
                ("checkpoint", Some("after its checkpoint")),
            ];
            if restoring {
                scenarios.extend([
                    ("replaced_table", Some("unique downstream DROP")),
                    ("foreign_drop", Some("DROP does not match")),
                    ("redropped", Some("unique downstream DROP")),
                    ("rearmed", None),
                    ("rearmed_checkpoint", Some("after its checkpoint")),
                    ("rearmed_identity", Some("DROP identity changed")),
                ]);
            } else {
                scenarios.push(("replaced_table", Some("table incarnation changed")));
            }
            if matches!(change, TableChange::Drop) {
                scenarios.push(("first_submit", None));
            }
            let mut cases = Vec::new();
            for (case, error) in scenarios {
                let rearmed = case.starts_with("rearmed");
                let name = format!("{kind}_{case}");
                let case_feed = format!("{feed}/{kind}/{case}");
                let authority = parent
                    .assign(
                        &format!("{case_feed}/owner"),
                        format!("{kind}-replay").into_bytes(),
                        &parent.local_capture_id,
                    )
                    .await
                    .unwrap();
                let mut pd = crate::source::Pd::connect(pd_endpoint).await.unwrap();
                let (physical, logical) = pd.tso().await.unwrap();
                let ts = (physical as u64) << 18 | logical as u64;
                let create = ddl(scope, &name, ts);
                observer.execute(create.query.as_str()).await.unwrap();
                let ddl = match change {
                    TableChange::Truncate => truncate_ddl(scope, &name, ts),
                    TableChange::Drop => drop_ddl(scope, &name, ts),
                    TableChange::Recover => recover_ddl(scope, &name, ts),
                };
                let populate = format!(
                    "INSERT INTO {} (id,v) VALUES(7,'kept')",
                    ddl.table.qualified
                );
                observer.execute(populate.as_str()).await.unwrap();
                let before = table_replay::target(observer, scope, &name)
                    .await
                    .unwrap()
                    .unwrap();
                let drop_sql = format!("DROP TABLE {}", ddl.table.qualified);
                if restoring {
                    let source = if case == "foreign_drop" {
                        "other:managed:feed"
                    } else {
                        &case_feed
                    };
                    let marked = crate::worker::ddl_sql(source, &drop_sql);
                    observer.execute(marked.as_str()).await.unwrap();
                }
                let floor: u64 = sqlx::query_scalar(
            "SELECT CAST(COALESCE(MAX(JOB_ID),0) AS UNSIGNED) FROM information_schema.ddl_jobs",
        )
        .fetch_one(&mut *observer)
        .await
        .unwrap();
                let old = crate::sql_sink::connect(target).await.unwrap();
                let mut old = Some(old);
                let previous: u64 = sqlx::query_scalar("SELECT CONNECTION_ID()")
                    .fetch_one(old.as_mut().unwrap())
                    .await
                    .unwrap();
                if case != "live_session" {
                    old.take().unwrap().close().await.unwrap();
                }
                let hash = Sha256::digest(ddl.query.as_bytes()).to_vec();
                sqlx::query(
                    "INSERT INTO tidb_cdc.checkpoints(feed,ts,schema_json) VALUES(?,?,'{}')",
                )
                .bind(&case_feed)
                .bind(if case == "rearmed_checkpoint" {
                    ts
                } else {
                    ts - 1
                })
                .execute(&mut *observer)
                .await
                .unwrap();
                let first = case == "first_submit";
                if !first {
                    let id = if case == "rearmed_identity" {
                        Some(before + 1)
                    } else {
                        (!restoring || rearmed).then_some(before)
                    };
                    sqlx::query("INSERT INTO tidb_cdc.ddl_jobs(feed,ts,query_hash,query_text,db_name,table_name,job_floor,session_id,target_table_id,index_names,submitted,done) VALUES(?,?,?,?,?,?,?,?,?,'[]',?,FALSE)")
                        .bind(&case_feed).bind(ts).bind(&hash).bind(&ddl.query).bind(scope).bind(&name)
                        .bind(floor).bind(previous).bind(id).bind(!rearmed).execute(&mut *observer).await.unwrap();
                }
                let hook = (!rearmed && !first).then(|| pause_missing(&case_feed));
                let (_stop, mut control) = Control::new(String::new());
                control.authority = Some(authority.clone());
                let mut session = sql_control::Session::open(
                    pool.clone(),
                    Some(&authority),
                    &case_feed,
                    format!("{case_feed}/ddl"),
                )
                .await
                .unwrap();
                let task = tokio::spawn({
                    let case_feed = case_feed.clone();
                    let ddl = ddl.clone();
                    async move {
                        let result = execute(
                            &ddl,
                            &mut session,
                            &case_feed,
                            !first,
                            &mut control,
                            &mut pd,
                            None,
                        )
                        .await;
                        session.finish().await.unwrap();
                        result
                    }
                });
                if let Some((waiting, resume)) = hook {
                    tokio::time::timeout(Duration::from_secs(8), waiting)
                        .await
                        .unwrap()
                        .unwrap();
                    match case {
                        "late_job" => {
                            let sql = crate::worker::ddl_sql(&case_feed, &ddl.query);
                            observer.execute(sql.as_str()).await.unwrap();
                            if matches!(change, TableChange::Truncate) {
                                observer.execute(populate.as_str()).await.unwrap();
                            }
                        }
                        "replaced_table" | "redropped" => {
                            if matches!(change, TableChange::Truncate) {
                                observer.execute(ddl.query.as_str()).await.unwrap();
                            } else {
                                if !restoring {
                                    observer.execute(drop_sql.as_str()).await.unwrap();
                                }
                                observer.execute(create.query.as_str()).await.unwrap();
                            }
                            observer.execute(populate.as_str()).await.unwrap();
                            if case == "redropped" {
                                observer.execute(drop_sql.as_str()).await.unwrap();
                            }
                        }
                        "checkpoint" => {
                            sqlx::query("UPDATE tidb_cdc.checkpoints SET ts=? WHERE feed=?")
                                .bind(ts)
                                .bind(&case_feed)
                                .execute(&mut *observer)
                                .await
                                .unwrap();
                        }
                        _ => (),
                    }
                    resume.send(()).unwrap();
                }
                let result = tokio::time::timeout(Duration::from_secs(20), task)
                    .await
                    .unwrap()
                    .unwrap();
                match error {
                    Some(expected) => {
                        let error = result.unwrap_err();
                        assert!(format!("{error:#}").contains(expected), "{case}: {error:#}");
                    }
                    None => result.unwrap(),
                }
                let done: bool = sqlx::query_scalar(
                    "SELECT done FROM tidb_cdc.ddl_jobs WHERE feed=? AND ts=? AND query_hash=?",
                )
                .bind(&case_feed)
                .bind(ts)
                .bind(&hash)
                .fetch_one(&mut *observer)
                .await
                .unwrap();
                assert_eq!(done, error.is_none());
                let after = table_replay::target(observer, scope, &name).await.unwrap();
                let absent = match change {
                    TableChange::Drop => done,
                    TableChange::Recover => !done && case != "replaced_table",
                    TableChange::Truncate => false,
                };
                assert_eq!(after.is_none(), absent, "{kind} {case}");
                let mut rows = 0;
                if let Some(id) = after {
                    assert_eq!(
                        id == before,
                        matches!(case, "live_session" | "checkpoint") || (restoring && done)
                    );
                    rows = sqlx::query_scalar::<_, i64>(&format!(
                        "SELECT COUNT(*) FROM {} WHERE id=7 AND v='kept'",
                        ddl.table.qualified
                    ))
                    .fetch_one(&mut *observer)
                    .await
                    .unwrap();
                    assert_eq!(rows, i64::from(kind != "truncate" || case != "unsent"));
                }
                let jobs: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM information_schema.ddl_jobs WHERE JOB_ID>? AND DB_NAME=? AND TABLE_NAME=? AND JOB_TYPE=?")
                    .bind(floor).bind(scope).bind(&name).bind(job_type).fetch_one(&mut *observer).await.unwrap();
                assert_eq!(
                    jobs,
                    i64::from(done || (!restoring && case == "replaced_table"))
                );
                if first {
                    let recorded: u64 = sqlx::query_scalar(
                        "SELECT target_table_id FROM tidb_cdc.ddl_jobs WHERE feed=?",
                    )
                    .bind(&case_feed)
                    .fetch_one(&mut *observer)
                    .await
                    .unwrap();
                    assert_eq!(recorded, before);
                }
                if restoring && case == "unsent" {
                    // A crash after TiDB completed BY JOB must rediscover the
                    // pinned job, while retaining the original source SQL hash.
                    sqlx::query("UPDATE tidb_cdc.ddl_jobs SET done=FALSE WHERE feed=?")
                        .bind(&case_feed)
                        .execute(&mut *observer)
                        .await
                        .unwrap();
                    let mut pending = load(observer, &case_feed).await.unwrap().pop().unwrap();
                    assert_eq!(pending.target_table_id, Some(before));
                    assert_eq!(pending.hash, hash);
                    assert_eq!(pending.query, ddl.query);
                    let status = state(
                        observer,
                        &case_feed,
                        &mut pending,
                        false,
                        Some(&ddl.table),
                        None,
                    )
                    .await
                    .unwrap();
                    assert_eq!(status, "synced");
                    assert!(pending.done);
                }
                if let Some(connection) = old {
                    connection.close().await.unwrap();
                }
                cases.push(json!({"case": case, "done": done, "rows": rows, "native_jobs": jobs}));
            }
            json!({"applicable": true, "cases": cases})
        }
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn multi_schema_subjobs_cannot_complete_or_duplicate_the_parent_job() {
        let fixture: serde_json::Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/ddl-multi-schema-jobs.json"
        ))
        .unwrap();
        let rows = fixture["rows"]
            .as_array()
            .unwrap()
            .iter()
            .map(|r| {
                (
                    r["id"].as_u64().unwrap(),
                    r["kind"].as_str().unwrap().to_owned(),
                    r["state"].as_str().unwrap().to_owned(),
                    r["query"].as_str().unwrap().to_owned(),
                )
            })
            .collect::<Vec<_>>();
        let query = rows[0].3.clone();
        assert_eq!(
            super::matching_job(&query, rows.clone(), None).unwrap(),
            Some((161, "synced".into()))
        );
        let mut running = rows.clone();
        running[0].2 = "running".into();
        assert_eq!(
            super::matching_job(&query, running, None).unwrap(),
            Some((161, "running".into()))
        );
        let mut ambiguous = rows;
        let mut different = ambiguous[0].clone();
        different.0 += 1;
        ambiguous.push(different);
        assert!(super::matching_job(&query, ambiguous, None).is_err());
    }

    #[test]
    fn downstream_index_waits_for_schema_sync_before_validation() {
        let query = "ALTER TABLE t ADD INDEX idx (v)";
        for allow_cancelled in [false, true] {
            for status in ["queueing", "running", "done"] {
                assert!(!super::job_synced(1, status, query, allow_cancelled).unwrap());
            }
            assert!(super::job_synced(1, "synced", query, allow_cancelled).unwrap());
            assert!(super::job_synced(1, "unknown", query, allow_cancelled).is_err());
        }
        assert!(super::job_synced(1, "rollback done", query, false).is_err());
        assert!(!super::job_synced(1, "rollback done", query, true).unwrap());
    }

    #[test]
    fn early_index_observation_requires_the_submitting_feed() {
        let query = "ALTER TABLE `t` ADD INDEX `idx` (`x`)";
        let tag = "/*ticdc-rs:owner*/ ";
        let rows = [
            (30, format!("/*ticdc-rs:other*/ {query}")),
            (31, query.into()),
            (32, format!("{tag}{query}")),
        ]
        .map(|(id, sql)| (id, "add index".to_owned(), "running".to_owned(), sql));
        assert_eq!(
            super::matching_job(query, rows[..2].to_vec(), Some(tag)).unwrap(),
            None,
        );
        assert_eq!(
            super::matching_job(query, rows.to_vec(), Some(tag)).unwrap(),
            Some((32, "running".to_owned())),
        );
    }

    #[test]
    fn job_query_identity_ignores_removed_comments_without_rewriting_literals() {
        let normalized = super::normalized;
        assert_eq!(
            normalized("/*ticdc-rs:feed*/ ALTER TABLE `x` ADD INDEX `n` (`n`)").unwrap(),
            normalized(" ALTER TABLE `x` ADD INDEX `n` (`n`)").unwrap()
        );
        assert_ne!(
            normalized("ALTER TABLE x SET COMMENT='a b'").unwrap(),
            normalized("ALTER TABLE x SET COMMENT='ab'").unwrap()
        );
    }
}
