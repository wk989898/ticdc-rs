//! Schema DDL uses the same durable intent and target job tracking as tables.
use crate::{
    codec::{quote, Table},
    ddl::Ddl,
};
use anyhow::{ensure, Context, Result};
use serde_json::Value;
use sqlx::{Executor, MySqlConnection};
use std::collections::HashSet;

pub(crate) fn is_schema_kind(kind: u64) -> bool {
    matches!(kind, 1 | 2 | 26 | 63)
}

pub(crate) fn is_schema(job: &Value) -> bool {
    job["type"].as_u64().is_some_and(is_schema_kind)
}

pub(crate) fn is_object(job: &Value) -> bool {
    is_schema(job) || crate::view_ddl::is_view(job)
}

/// MQ schema-change messages preserve the source statement. SQL bootstrap
/// rendering still uses the database metadata, including its default charset.
pub(crate) fn mq_query(ddl: &Ddl) -> &str {
    if is_schema(&ddl.job) && ddl.target_job.is_none() {
        ddl.job["query"]
            .as_str()
            .filter(|query| !query.is_empty())
            .unwrap_or(&ddl.query)
    } else {
        &ddl.query
    }
}

pub(crate) fn prepare(job: &Value, ts: u64) -> Result<Ddl> {
    if crate::view_ddl::is_view(job) {
        return crate::view_ddl::prepare(job, ts);
    }
    let kind = job["type"].as_u64().context("missing schema DDL type")?;
    ensure!(is_schema(job), "not a schema DDL");
    let info = &job["binlog"]["DBInfo"];
    let db = info["db_name"]["O"]
        .as_str()
        .or_else(|| job["schema_name"].as_str())
        .context("missing database name")?;
    let mut query = format!(
        "{} DATABASE {}",
        match kind {
            1 => "CREATE",
            2 => "DROP",
            63 => "FLASHBACK",
            _ => "ALTER",
        },
        quote(db)
    );
    if kind == 63 {
        let args = &job["raw_args"];
        let recover = args.get("recover_info").unwrap_or(&args[0]);
        if let Some(old) = recover["OldSchemaName"]["O"]
            .as_str()
            .filter(|name| !name.is_empty())
        {
            if !old.eq_ignore_ascii_case(db) {
                query = format!("FLASHBACK DATABASE {} TO {}", quote(old), quote(db));
            }
        }
    } else if kind != 2 {
        let charset = info["charset"]
            .as_str()
            .filter(|s| !s.is_empty())
            .context("missing source database charset")?;
        let collate = info["collate"]
            .as_str()
            .filter(|s| !s.is_empty())
            .context("missing source database collation")?;
        query += &format!(
            " CHARACTER SET {} COLLATE {}",
            quote(charset),
            quote(collate)
        );
    }
    Ok(Ddl {
        ts,
        job: job.clone(),
        target_job: None,
        table: Table::absent(db, ""),
        query,
        sql_mode: job["sql_mode"].as_u64().unwrap_or(0),
        renamed_from: None,
    })
}

/// Build sink object SQL and validation metadata without changing the source
/// job kept by the catalog and durable DDL intent. Rebuild from that job and
/// the immutable rule spec on every recovery; never route projected names.
pub(crate) fn prepare_routed(
    job: &Value,
    ts: u64,
    rules: &crate::table_route::Spec,
) -> Result<Ddl> {
    let mut ddl = prepare(job, ts)?;
    if rules.is_empty() {
        return Ok(ddl);
    }
    let router = rules.compile()?;
    router.project_table(&mut ddl.table)?;
    let mut target = job.clone();
    target["schema_name"] = ddl.table.target_db().into();
    if crate::view_ddl::is_view(job) {
        target["table_name"] = ddl.table.target_name().into();
        if job["type"] == 21 {
            let view = &mut target["binlog"]["TableInfo"];
            view["name"] = serde_json::json!({"O":ddl.table.target_name(),"L":crate::filter::go_lowercase(ddl.table.target_name())});
            // The stored SELECT has resolved source bindings. Use the dedicated
            // SELECT entry point; ordinary DDL still rejects routed DML.
            let select = view["view"]["view_select"]
                .as_str()
                .context("missing stored view SELECT")?;
            // Resolve unaliased table.column against Source bindings before
            // renaming FROM tables. Afterwards the old qualifier no longer
            // identifies its relation; explicit aliases must remain untouched.
            let select = crate::view_ddl::qualify_select(select)?;
            view["view"]["view_select"] =
                router.rewrite_view_select(&select, &ddl.table.db)?.into();
        }
    } else if !target["binlog"]["DBInfo"].is_null() {
        target["binlog"]["DBInfo"]["db_name"] = serde_json::json!({"O":ddl.table.target_db(),"L":crate::filter::go_lowercase(ddl.table.target_db())});
    }
    if job["type"] == 63 {
        // Route both sides of FLASHBACK DATABASE old TO new. TiDB v1 stores
        // positional arguments and v2 uses a named recovery object.
        let args = &mut target["raw_args"];
        let recover = if args.is_array() {
            args.get_mut(0)
        } else {
            args.get_mut("recover_info")
        };
        if let Some(recover) = recover {
            if let Some(old) = recover["OldSchemaName"]["O"]
                .as_str()
                .filter(|s| !s.is_empty())
            {
                let name = router.route(old, "")?.schema;
                recover["OldSchemaName"] =
                    serde_json::json!({"O":name,"L":crate::filter::go_lowercase(&name)});
            }
        }
    }
    // Rendering from the private metadata also handles TiDB's ALGORITHM and
    // DEFINER view headers without asking the generic DDL parser to parse them.
    ddl.query = prepare(&target, ts)?.query;
    ddl.target_job = Some(target);
    Ok(ddl)
}

/// Prepare a missing database from the same historical source version as its
/// first table. Existing databases retain their defaults and unrelated data.
pub(crate) async fn bootstrap_names_query(
    down: &mut MySqlConnection,
    pd: crate::source::Pd,
    ts: u64,
    source_db: &str,
    target_db: &str,
) -> Result<Option<String>> {
    let exists: u64 = sqlx::query_scalar(
        "SELECT CAST(COUNT(*) AS UNSIGNED) FROM information_schema.schemata WHERE BINARY SCHEMA_NAME=?",
    )
    .bind(target_db)
    .fetch_one(down)
    .await?;
    if exists > 0 {
        return Ok(None);
    }
    tokio::time::timeout(std::time::Duration::from_secs(30), async {
        let mut snapshot = crate::metadata::Snapshot::open(pd, ts).await?;
        for (_, bytes) in snapshot.hash(b"DBs").await? {
            let mut info: Value = serde_json::from_slice(&bytes)?;
            if info["db_name"]["O"] == source_db {
                info["db_name"] =
                    serde_json::json!({"O":target_db,"L":crate::filter::go_lowercase(target_db)});
                let ddl = prepare(&serde_json::json!({"type":1,"binlog":{"DBInfo":info}}), ts)?;
                return Ok(Some(ddl.query.replacen(
                    "CREATE DATABASE ",
                    "CREATE DATABASE IF NOT EXISTS ",
                    1,
                )));
            }
        }
        anyhow::bail!("source database {source_db} is absent at bootstrap timestamp {ts}")
    })
    .await
    .context("database bootstrap metadata read timed out")?
}

pub(crate) async fn bootstrap_table(
    down: &mut MySqlConnection,
    pd: crate::source::Pd,
    ts: u64,
    table: &Table,
    authority: Option<&crate::presence::Authority>,
) -> Result<()> {
    if let Some(query) = bootstrap_names_query(down, pd, ts, &table.db, table.target_db()).await? {
        if let Some(authority) = authority {
            authority.check().await?;
        }
        down.execute(query.as_str()).await?;
    }
    Ok(())
}

pub(crate) async fn validate(down: &mut MySqlConnection, job: &Value) -> Result<()> {
    if crate::view_ddl::is_view(job) {
        return crate::view_ddl::validate(down, job).await;
    }
    let ddl = prepare(job, 1)?;
    let actual:Vec<(String,String)>=sqlx::query_as("SELECT CAST(DEFAULT_CHARACTER_SET_NAME AS CHAR),CAST(DEFAULT_COLLATION_NAME AS CHAR) FROM information_schema.schemata WHERE LOWER(SCHEMA_NAME)=LOWER(?)")
        .bind(&ddl.table.db).fetch_all(down).await?;
    if job["type"] == 2 {
        ensure!(
            actual.is_empty(),
            "dropped database still exists downstream"
        );
    } else {
        ensure!(actual.len() == 1, "target database is missing or ambiguous");
        // MySQL 8 reports utf8 as utf8mb3, whereas TiDB metadata retains utf8.
        let normalize = |s: &str| s.to_ascii_lowercase().replace("utf8mb3", "utf8");
        let expected = &job["binlog"]["DBInfo"];
        ensure!(
            normalize(&actual[0].0) == normalize(expected["charset"].as_str().unwrap())
                && normalize(&actual[0].1) == normalize(expected["collate"].as_str().unwrap()),
            "target database charset/collation differs from source metadata"
        );
    }
    Ok(())
}

/// Whole-schema DROP is allowed only when every present target object belongs
/// to this event's selected source tables. Otherwise delivery drops those
/// tables individually and retains the target's other objects.
pub(crate) async fn has_unselected(
    down: &mut MySqlConnection,
    db: &str,
    selected: &HashSet<&str>,
) -> Result<bool> {
    let tables:Vec<String>=sqlx::query_scalar("SELECT CAST(TABLE_NAME AS CHAR) FROM information_schema.tables WHERE BINARY TABLE_SCHEMA=?")
        .bind(db).fetch_all(&mut *down).await?;
    Ok(tables.iter().any(|name| !selected.contains(name.as_str())))
}

#[cfg(test)]
#[path = "schema_ddl/routing_test.rs"]
mod routing_test;
