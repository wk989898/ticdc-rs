//! Acknowledge replay after COMMIT. Only DDL and exact syncpoints need a
//! SQL barrier. Managed capture persists the prefix in the archive manifest.
mod cursor;
use super::{
    archive::{self, Meta, Reader},
    codec::{Extension, Record},
    msgpack::Value as M,
    remote::Location,
};
use crate::{
    codec::{quote, Table},
    ddl::{self, Ddl},
    worker::{self, Stopped},
};
use anyhow::{ensure, Context, Result};
use serde_json::Value;
use sqlx::{Connection, Executor, MySqlConnection};
use std::{
    collections::{HashMap, HashSet},
    time::{Duration, Instant},
};
use tokio::sync::watch;
mod batch;
#[cfg(test)]
#[path = "apply/pinned_mysql_writer_tests.rs"]
mod pinned_mysql_writer_tests;
#[cfg(test)]
include!("apply/apply_inline_tests.rs");
pub(super) use batch::Rows;
/// A short, bounded proof cache. A root change or a one-second age forces
/// target revalidation; source schema fingerprints keep DDL versions separate.
pub(super) struct ValidationCache {
    root: String,
    since: Instant,
    schemas: HashSet<String>,
}
impl Default for ValidationCache {
    fn default() -> Self {
        Self {
            root: String::new(),
            since: Instant::now(),
            schemas: HashSet::new(),
        }
    }
}
impl ValidationCache {
    pub fn begin(&mut self, root: &str) -> (HashSet<String>, Instant) {
        if self.root != root || self.since.elapsed() >= Duration::from_secs(1) {
            self.root = root.into();
            self.since = Instant::now();
            self.schemas.clear();
        }
        (self.schemas.clone(), self.since)
    }
    pub fn finish(&mut self, root: &str, mut schemas: HashSet<String>, since: Instant) {
        // Legacy Go records carry no schema fingerprint. Keep validating those
        // at each transaction, as before, and bound memory for extended schemas.
        schemas.retain(|key| !key.starts_with("native:"));
        if schemas.len() > 128 || schemas.iter().map(String::len).sum::<usize>() > 1 << 20 {
            schemas.clear();
        }
        self.root = root.into();
        self.since = since;
        self.schemas = schemas;
    }
    pub fn expire(&mut self) {
        if self.since.elapsed() >= Duration::from_secs(1) {
            self.schemas.clear();
        }
    }
}

fn stopped(stop: &watch::Receiver<bool>) -> bool {
    *stop.borrow() || stop.has_changed().is_err()
}
pub(super) fn feed(id: &str) -> String {
    format!("redo:managed:{id}")
}
#[derive(Clone, Copy)]
pub struct Options {
    pub bytes: usize,
    pub start: Option<u64>,
    pub disk_bytes: u64,
}
pub(super) fn source_cluster(meta: &Meta) -> Result<u64> {
    meta.capture["cluster_id"]
        .as_u64()
        .filter(|id| *id > 0)
        .context("managed redo has no source cluster identity")
}
pub(super) fn session_feed(meta: &Meta) -> Result<&str> {
    meta.capture["owner"]
        .as_str()
        .filter(|owner| owner.contains(":managed:"))
        .context("managed redo has no controller feed identity")
}
#[cfg(test)]
async fn connect(
    url: &str,
    meta: &Meta,
    start: Option<u64>,
    authority: Option<&crate::presence::Authority>,
) -> Result<(MySqlConnection, u64)> {
    let (down, checkpoint, _) = connect_replay(url, meta, start, authority, None, None).await?;
    Ok((down, checkpoint))
}

async fn connect_replay(
    url: &str,
    meta: &Meta,
    start: Option<u64>,
    authority: Option<&crate::presence::Authority>,
    offline: Option<&Location>,
    online: Option<u64>,
) -> Result<(MySqlConnection, u64, Option<cursor::Cursor>)> {
    let mut down = crate::sql_sink::connect(url).await?;
    crate::configure_session(&mut down).await?;
    if let Some(authority) = authority {
        crate::sql_session::claim(
            &mut down,
            Some(authority),
            session_feed(meta)?,
            Some(source_cluster(meta)?),
        )
        .await?;
    }
    worker::metadata(&mut down).await?;
    let owner = meta.capture["owner"].as_str();
    // Offline replay can start while TiDB is still finishing DDL for a
    // stopped capture. Wait for its session to release the archive lock.
    let wait_seconds = if authority.is_none() && owner.is_some() {
        10
    } else {
        0
    };
    let locked: Option<i64> = sqlx::query_scalar("SELECT GET_LOCK(?,?)")
        .bind(format!("ticdc-redo-{}", meta.id))
        .bind(wait_seconds)
        .fetch_one(&mut down)
        .await?;
    ensure!(
        locked == Some(1),
        "another redo applier owns this archive on the target SQL server"
    );
    // Inspect range ownership after acquiring the root lock: the previous
    // root may have enabled ranges immediately before its SQL session died.
    if let Some(owner) = owner {
        super::ranges::admission::start(&mut down, &meta.id).await?;
        if authority.is_none() {
            super::ranges::admission::offline(&mut down, &meta.id, owner).await?;
        }
    }
    for statement in ["CREATE TABLE IF NOT EXISTS tidb_cdc.redo_checkpoints(id VARBINARY(128) PRIMARY KEY,ts BIGINT UNSIGNED NOT NULL) ENGINE=InnoDB","CREATE TABLE IF NOT EXISTS tidb_cdc.redo_pending(id VARBINARY(128) PRIMARY KEY,ts BIGINT UNSIGNED NOT NULL,seq BIGINT NOT NULL,done BOOLEAN NOT NULL) ENGINE=InnoDB"] {sqlx::query(statement).execute(&mut down).await?;}
    let saved: Option<u64> =
        sqlx::query_scalar("SELECT ts FROM tidb_cdc.redo_checkpoints WHERE id=?")
            .bind(&meta.id)
            .fetch_optional(&mut down)
            .await?;
    // The archive checkpoint describes one online destination. An offline
    // restore on another SQL server must not inherit it, even if both servers
    // previously opened the same archive or have identical connection URLs.
    let target = worker::sink_identity(&mut down).await?;
    sqlx::query("CREATE TABLE IF NOT EXISTS tidb_cdc.redo_targets (id VARBINARY(128) PRIMARY KEY,token VARCHAR(36) NOT NULL) ENGINE=InnoDB")
        .execute(&mut down).await?;
    let binding: Option<String> =
        sqlx::query_scalar("SELECT token FROM tidb_cdc.redo_targets WHERE id=?")
            .bind(&meta.id)
            .fetch_optional(&mut down)
            .await?;
    let bound = binding.as_deref().map(uuid::Uuid::parse_str).transpose()? == Some(target);
    let cursor = match offline {
        Some(location) => Some(cursor::Cursor::open(location, meta, target).await?),
        None => None,
    };
    let mut confirmed = cursor.as_ref().map_or(0, |cursor| cursor.saved);
    if bound {
        confirmed = confirmed.max(meta.checkpoint).max(online.unwrap_or(0));
    }
    let checkpoint = saved.map_or(start.unwrap_or(meta.base), |sql| sql.max(confirmed));
    if online.is_some() && !bound {
        // On upgrade, the previous implementation stored every COMMIT in
        // SQL. Require that proof before adopting an existing manifest.
        ensure!(
            binding.is_none() && checkpoint >= meta.checkpoint,
            "online redo target does not cover the archive checkpoint"
        );
    }
    ensure!(
        checkpoint >= meta.floor() && checkpoint <= meta.resolved,
        "target checkpoint is outside the retained redo range"
    );
    if let Some(start) = start {
        ensure!(
            start <= checkpoint,
            "--start-ts cannot skip an existing target checkpoint"
        );
        if saved.is_none() {
            ensure!(
                start >= meta.capture["baseline"].as_u64().unwrap_or(meta.base),
                "preloaded --start-ts must not precede the capture snapshot baseline"
            );
        }
    }
    if saved.is_none() {
        sqlx::query("INSERT INTO tidb_cdc.redo_checkpoints VALUES(?,?)")
            .bind(&meta.id)
            .bind(checkpoint)
            .execute(&mut down)
            .await?;
    }
    if online.is_some() && !bound {
        sqlx::query("INSERT INTO tidb_cdc.redo_targets VALUES(?,?)")
            .bind(&meta.id)
            .bind(target.to_string())
            .execute(&mut down)
            .await?;
    }
    // A process may die after the checkpoint commits but before witness
    // cleanup. No pending intent means all this archive's witnesses are old.
    let pending: Option<u64> =
        sqlx::query_scalar("SELECT ts FROM tidb_cdc.redo_pending WHERE id=?")
            .bind(&meta.id)
            .fetch_optional(&mut down)
            .await?;
    if pending.is_none() {
        let compact = meta.id.replace('-', "");
        let prefix = format!("redo_{}_", &compact[..16]);
        let names: Vec<String> = sqlx::query_scalar("SELECT table_name FROM information_schema.tables WHERE table_schema='tidb_cdc' AND LEFT(table_name,?)=?")
            .bind(prefix.len() as u64).bind(&prefix).fetch_all(&mut down).await?;
        for name in names {
            down.execute(format!("DROP TABLE IF EXISTS tidb_cdc.{}", quote(&name)).as_str())
                .await?;
        }
    }
    Ok((down, checkpoint, cursor))
}
const DECODED_SCHEMA_BUDGET: usize = 4 << 20;
#[derive(Default)]
struct DecodedSchemas {
    entries: std::collections::VecDeque<(Value, std::sync::Arc<Table>, usize)>,
    bytes: usize,
}
impl DecodedSchemas {
    fn get(&mut self, schema: &Value) -> Result<std::sync::Arc<Table>> {
        if let Some((_, table, _)) = self.entries.iter().find(|(saved, _, _)| saved == schema) {
            return Ok(table.clone());
        }
        let table = std::sync::Arc::new(Table::from_value(schema, "", "")?);
        // Cache only immutable decoding, never SQL validation or ownership.
        // Conservative headroom covers both JSON trees and decoded columns.
        let bytes = schema
            .to_string()
            .len()
            .saturating_mul(32)
            .saturating_add(std::mem::size_of::<Table>());
        if bytes <= DECODED_SCHEMA_BUDGET {
            while self.entries.len() >= 32
                || self.bytes.saturating_add(bytes) > DECODED_SCHEMA_BUDGET
            {
                let (_, _, removed) = self.entries.pop_front().unwrap();
                self.bytes -= removed;
            }
            self.entries
                .push_back((schema.clone(), table.clone(), bytes));
            self.bytes += bytes;
        }
        Ok(table)
    }
}
fn table_from(ext: &Extension) -> Result<Option<std::sync::Arc<Table>>> {
    static SCHEMAS: std::sync::OnceLock<std::sync::Mutex<DecodedSchemas>> =
        std::sync::OnceLock::new();
    ext.schema
        .as_ref()
        .map(|schema| {
            SCHEMAS
                .get_or_init(Default::default)
                .lock()
                .unwrap()
                .get(schema)
        })
        .transpose()
}
fn native_sql(value: &M, tp: u64, flag: u64, charset: &str, zone: chrono_tz::Tz) -> Result<String> {
    if value.is_nil() {
        return Ok("NULL".into());
    }
    Ok(match tp {
        1 | 2 | 3 | 8 | 9 if flag & 128 == 0 => value.int()?.to_string(),
        1 | 2 | 3 | 8 | 9 | 13 | 16 | 247 | 248 => value.uint()?.to_string(),
        4 => match value {
            M::F32(n) => format!("{:e}", f64::from(*n)),
            _ => anyhow::bail!("redo FLOAT is not float32"),
        },
        5 => match value {
            M::F64(n) => format!("{n:e}"),
            _ => anyhow::bail!("redo DOUBLE is not float64"),
        },
        246 => crate::codec::decimal_literal(value.text()?)?,
        7 => crate::sql_timestamp::native_timestamp_literal(value.text()?, zone)?,
        10..=12 => crate::codec::temporal_literal(value.text()?)?,
        245 => crate::json::sql(value.text()?)?,
        225 => crate::vector::sql(value.text()?, None)?,
        _ => match value {
            M::Binary(bytes) => {
                crate::codec::charset_literal(&crate::codec::hex_literal(bytes), charset)
            }
            M::Nil => "NULL".into(),
            _ => anyhow::bail!("redo string is not binary"),
        },
    })
}
pub(super) async fn row(
    down: &mut MySqlConnection,
    record: &Record,
    delete: bool,
    validated: &mut HashSet<String>,
    owner: &str,
) -> Result<()> {
    if let Some(ext) = record.extension()? {
        ext.row_key(record)?;
        if let Some(table) = table_from(&ext)? {
            if validated.insert(table.fingerprint.clone()) {
                worker::track_table(down, owner, table.target_db(), table.target_name()).await?;
                ddl::validate(down, &table).await?;
            }
            if delete {
                if let Some(keys) = ext.old_keys {
                    let deleted = sqlx::query(&table.delete_sql(&keys)?).execute(down).await?;
                    if table.keyless()
                        && deleted.rows_affected() != 1
                        && !(table.filtered_data && deleted.rows_affected() == 0)
                    {
                        return Err(ddl::Fatal(
                            "redo keyless preimage did not identify exactly one target row".into(),
                        )
                        .into());
                    }
                    if table.virtual_key()
                        && !table.integer
                        && !table.common
                        && deleted.rows_affected() != 1
                        && !(table.filtered_data && deleted.rows_affected() == 0)
                    {
                        return Err(ddl::Fatal(
                            "redo virtual preimage did not identify exactly one row".into(),
                        )
                        .into());
                    }
                }
            } else if let Some(values) = ext.values {
                let written = sqlx::query(&format!(
                    "{} ({})",
                    table.replace_prefix(),
                    table.values_sql(&values)
                ))
                .execute(&mut *down)
                .await?;
                if table.virtual_key()
                    && !table.integer
                    && !table.common
                    && written.rows_affected() != 1
                {
                    return Err(ddl::Fatal("redo generated key collided".into()).into());
                }
                crate::audit::verify(down, &table, &values, ext.char_values.as_ref()).await?;
            }
            return Ok(());
        }
    }
    // Native records without the optional Rust schema extension use their
    // visible column descriptors/handle flags and a preloaded target schema.
    let body = record.value.get("row");
    let info = body.get("row");
    let table = info.get("table");
    let db = table.get("db-name").text()?;
    let table_name = table.get("tbl-name").text()?;
    if validated.insert(format!("native:{db}.{table_name}")) {
        worker::track_table(down, owner, db, table_name).await?;
    }
    let name = format!(
        "{}.{}",
        quote(table.get("db-name").text()?),
        quote(table.get("tbl-name").text()?)
    );
    let descriptors = info
        .get(if delete { "pre-columns" } else { "columns" })
        .array()?;
    let values = body
        .get(if delete { "pre-columns" } else { "columns" })
        .array()?;
    ensure!(
        descriptors.len() == values.len(),
        "redo column/value count mismatch"
    );
    if values.is_empty() {
        return Ok(());
    }
    let mut columns = Vec::new();
    let mut literals = Vec::new();
    let mut keys = Vec::new();
    let zone = if descriptors
        .iter()
        .any(|column| column.get("type").uint().ok() == Some(7))
    {
        crate::sql_timestamp::connection_zone(down).await?
    } else {
        chrono_tz::UTC
    };
    for (column, value) in descriptors.iter().zip(values) {
        // Original Go preserves nil slots for invisible/omitted columns.
        if column.is_nil() {
            continue;
        }
        let flag = value.get("flag").uint()?;
        let tp = column.get("type").uint()?;
        let name = quote(column.get("name").text()?);
        let empty = M::Binary(Vec::new());
        let literal = native_sql(
            if matches!(value.get("value-is-empty-bytes"), M::Bool(true)) {
                &empty
            } else {
                value.get("column")
            },
            tp,
            flag,
            column.get("charset").text().unwrap_or("binary"),
            zone,
        )?;
        if flag & 2 != 0 {
            ensure!(literal != "NULL", "NULL redo handle key");
            keys.push(format!("{name}={literal}"));
        }
        if flag & 4 == 0 {
            columns.push(name);
            literals.push(literal);
        }
    }
    if delete {
        ensure!(
            !keys.is_empty(),
            "native redo row lacks a usable handle key"
        );
        sqlx::query(&format!("DELETE FROM {name} WHERE {}", keys.join(" AND ")))
            .execute(down)
            .await?;
    } else {
        ensure!(!columns.is_empty(), "redo row contains no writable columns");
        sqlx::query(&format!(
            "REPLACE INTO {name} ({}) VALUES ({})",
            columns.join(","),
            literals.join(",")
        ))
        .execute(down)
        .await?;
    }
    Ok(())
}
fn witness(id: &str, seq: i64) -> (String, String) {
    let compact = id.replace('-', "");
    (
        format!("redo_{}_{}_old", &compact[..16], seq),
        format!("redo_{}_{}_new", &compact[..16], seq),
    )
}
async fn execute_ddl(
    down: &mut MySqlConnection,
    id: &str,
    seq: i64,
    record: &Record,
    replay: bool,
) -> Result<()> {
    let native = record.value.get("ddl");
    let table_name = native.get("table-name");
    let body = native.get("ddl");
    let kind = native.get("type").uint()?;
    let ext = record.extension()?.unwrap_or_default();
    let query = ext
        .canonical_query
        .as_deref()
        .unwrap_or(body.get("query").text()?);
    let columns = if let Ok(columns) = body.get("columns").array() {
        columns
            .iter()
            .map(|col| {
                Ok(crate::sql_timestamp::OriginDefault {
                    name: col.get("name").text()?.into(),
                    tp: col.get("type").uint()?,
                    version: col.get("version").uint().unwrap_or(0),
                    value: col.get("origin_default").text().ok().map(str::to_owned),
                })
            })
            .collect::<Result<Vec<_>>>()?
    } else {
        Vec::new()
    };
    let tag = feed(id);
    if matches!(kind, 1 | 2 | 26) {
        let db = table_name.get("db-name").text()?;
        if kind == 2 && ext.job.is_some() {
            // Rust archives reserve selected table names, not unrelated target
            // objects. Preserve the existing scoped-DROP contract when a target
            // schema also contains excluded tables or views.
            let targets = ext
                .before
                .iter()
                .map(|schema| Ok((ext.target_name(schema)?, !schema["view"].is_null())))
                .collect::<Result<Vec<_>>>()?;
            let selected = targets
                .iter()
                .filter(|(n, _)| n.schema == db)
                .map(|(n, _)| n.table.as_str())
                .collect::<HashSet<_>>();
            if targets.iter().any(|(n, _)| n.schema != db)
                || crate::schema_ddl::has_unselected(down, db, &selected).await?
            {
                for (name, view) in targets {
                    let object = if view { "VIEW" } else { "TABLE" };
                    down.execute(
                        worker::ddl_sql(
                            &tag,
                            &format!(
                                "DROP {object} IF EXISTS {}.{}",
                                quote(&name.schema),
                                quote(&name.table)
                            ),
                        )
                        .as_str(),
                    )
                    .await?;
                }
                return Ok(());
            }
        }
        // ALTER DATABASE may omit its name and use the source session's USE.
        // CREATE/DROP must also work when the schema is absent during recovery.
        if kind == 26 {
            down.execute(format!("USE {}", quote(db)).as_str()).await?;
        }
        let previous_mode: String = sqlx::query_scalar("SELECT @@SESSION.sql_mode")
            .fetch_one(&mut *down)
            .await?;
        sqlx::query("SET SESSION sql_mode=?")
            .bind(ddl::sql_mode((ext.sql_mode & !(3 << 23)) | (1 << 25)))
            .execute(&mut *down)
            .await?;
        let result =
            crate::sql_timestamp::execute_native(down, query, record.ts()?, &columns, &tag).await?;
        sqlx::query("SET SESSION sql_mode=?")
            .bind(previous_mode)
            .execute(&mut *down)
            .await?;
        if let Err(error) = result {
            let number = error
                .as_database_error()
                .and_then(|e| e.try_downcast_ref::<sqlx::mysql::MySqlDatabaseError>())
                .map(|e| e.number());
            // The native MySQL sink tolerates an existing database and an
            // already-dropped database, including an unfinished DDL intent.
            ensure!(
                kind == 1 && number == Some(1007) || kind == 2 && number == Some(1008),
                "native redo database DDL failed: {error}"
            );
        }
        if let Some(job) = &ext.job {
            crate::schema_ddl::prepare_routed(job, record.ts()?, &ext.table_route)?
                .validate_result(down)
                .await?;
        }
        return Ok(());
    }
    if matches!(kind, 21 | 24) {
        if let Some(job) = ext.job.as_ref() {
            let ddl = crate::schema_ddl::prepare_routed(job, record.ts()?, &ext.table_route)?;
            if kind == 21 {
                down.execute(
                    format!(
                        "CREATE DATABASE IF NOT EXISTS {}",
                        quote(ddl.table.target_db())
                    )
                    .as_str(),
                )
                .await?;
            }
            return ddl.execute(down, &tag, replay).await;
        }
    }
    for schema in &ext.after {
        let name = ext.target_name(schema)?;
        down.execute(format!("CREATE DATABASE IF NOT EXISTS {}", quote(&name.schema)).as_str())
            .await?;
    }
    if kind == 42 {
        let job = ext
            .job
            .as_ref()
            .context("EXCHANGE redo requires source job metadata")?;
        let before = ext
            .before
            .iter()
            .map(|s| Table::from_value(s, "", ""))
            .collect::<Result<Vec<_>>>()?;
        let after = ext
            .after
            .iter()
            .map(|s| Table::from_value(s, "", ""))
            .collect::<Result<Vec<_>>>()?;
        return crate::exchange::execute(down, &tag, record.ts()?, job, &before, &after).await;
    }
    if matches!(kind, 14 | 47) {
        let (old, new) = witness(id, seq);
        let applied = ddl::table_engine(down, "tidb_cdc", &new).await?.is_some();
        if !applied {
            down.execute(
                worker::ddl_sql(
                    &tag,
                    &format!(
                        "CREATE TABLE IF NOT EXISTS tidb_cdc.{} (id INT PRIMARY KEY) ENGINE=InnoDB",
                        quote(&old)
                    ),
                )
                .as_str(),
            )
            .await?;
            ensure!(
                query
                    .trim_start()
                    .to_uppercase()
                    .starts_with("RENAME TABLE "),
                "unsupported native RENAME query"
            );
            let query = format!(
                "{},tidb_cdc.{} TO tidb_cdc.{}",
                query.trim_end_matches(';').trim_end(),
                quote(&old),
                quote(&new)
            );
            down.execute(worker::ddl_sql(&tag, &query).as_str()).await?;
        }
        for schema in &ext.after {
            ddl::validate(down, &Table::from_value(schema, "", "")?).await?;
        }
        return Ok(());
    }
    if let Some(schema) = ext.after.first() {
        let table = Table::from_value(schema, "", "")?;
        if kind == 3
            && ext.job.is_none()
            && ddl::table_engine(down, table.target_db(), table.target_name())
                .await?
                .is_some()
        {
            ddl::validate(down, &table).await?;
            let exists = sqlx::query(&format!(
                "SELECT 1 FROM {} LIMIT 1",
                table.target_qualified()
            ))
            .fetch_optional(&mut *down)
            .await?;
            ensure!(
                exists.is_none(),
                "redo full snapshot requires an empty target or its existing delivery checkpoint"
            );
            return Ok(());
        }
        let mut job = ext
            .job
            .clone()
            .unwrap_or_else(|| serde_json::json!({"type":kind,"binlog":{"TableInfo":schema}}));
        // Older Rust extensions without native_timezone contain canonical UTC
        // queries. Retain their recorded format independently of a replay
        // connection's newly inherited session zone.
        job["_ticdc_rs_ddl_timezone"] =
            serde_json::json!(ext.native_timezone.as_deref().unwrap_or("UTC"));
        let ddl = Ddl {
            ts: record.ts()?,
            query: query.into(),
            table,
            job,
            target_job: None,
            sql_mode: ext.sql_mode,
            renamed_from: None,
        };
        return ddl.execute(down, &tag, replay).await;
    }
    let db = table_name.get("db-name").text()?;
    if !db.is_empty() {
        down.execute(format!("USE {}", quote(db)).as_str()).await?;
    }
    let result =
        crate::sql_timestamp::execute_native(down, query, record.ts()?, &columns, &tag).await?;
    if let Err(error) = result {
        let number = error
            .as_database_error()
            .and_then(|e| e.try_downcast_ref::<sqlx::mysql::MySqlDatabaseError>())
            .map(|e| e.number());
        ensure!(
            replay && matches!(number, Some(1050 | 1051 | 1146 | 1060 | 1061 | 1091 | 1054)),
            "native redo DDL failed: {error}"
        );
    }
    Ok(())
}
fn at_native_checkpoint(meta: &Meta, ts: u64) -> bool {
    meta.capture["native"] == true && ts == meta.checkpoint
}
async fn ddl_record(
    down: &mut MySqlConnection,
    meta: &Meta,
    old: u64,
    ts: u64,
    seq: i64,
    record: &Record,
) -> Result<()> {
    let id = &meta.id;
    let owner = feed(id);
    let ext = record.extension()?.unwrap_or_default();
    let mut names = ext.target_names()?;
    names.retain(|(_, name)| !name.is_empty());
    let native = record.value.get("ddl").get("table-name");
    if let Some((db, name)) = native
        .get("db-name")
        .text()
        .ok()
        .zip(native.get("tbl-name").text().ok())
    {
        if !name.is_empty() {
            names.insert((db.to_string(), name.to_string()));
        }
    }
    for (db, name) in names {
        worker::track_table(down, &owner, &db, &name).await?;
    }
    let mut tx = down.begin().await?;
    let actual: u64 =
        sqlx::query_scalar("SELECT ts FROM tidb_cdc.redo_checkpoints WHERE id=? FOR UPDATE")
            .bind(id)
            .fetch_one(&mut *tx)
            .await?;
    ensure!(actual == old, "redo target checkpoint changed");
    let pending: Option<(u64, i64, i64)> =
        sqlx::query_as("SELECT ts,seq,CAST(done AS SIGNED) FROM tidb_cdc.redo_pending WHERE id=?")
            .bind(id)
            .fetch_optional(&mut *tx)
            .await?;
    // Native readers include the DDL at the preloaded target checkpoint.
    let mut replay = at_native_checkpoint(meta, ts);
    if let Some((saved, saved_seq, done)) = pending {
        ensure!(saved == ts, "another redo DDL transaction is pending");
        if saved_seq > seq || saved_seq == seq && done != 0 {
            tx.commit().await?;
            return Ok(());
        }
        if saved_seq == seq {
            replay = true;
        } else {
            ensure!(done != 0, "a prior redo DDL intent is unfinished");
        }
    }
    sqlx::query("REPLACE INTO tidb_cdc.redo_pending VALUES(?,?,?,0)")
        .bind(id)
        .bind(ts)
        .bind(seq)
        .execute(&mut *tx)
        .await?;
    tx.commit().await?;
    execute_ddl(down, id, seq, record, replay).await?;
    sqlx::query("UPDATE tidb_cdc.redo_pending SET done=1 WHERE id=? AND ts=? AND seq=?")
        .bind(id)
        .bind(ts)
        .bind(seq)
        .execute(down)
        .await?;
    Ok(())
}
// A DDL intent can already exist on recovery. Never clear it when
// materializing the preceding prefix.
async fn align_barrier(
    down: &mut MySqlConnection,
    reader: &Reader,
    id: &str,
    ts: u64,
) -> Result<()> {
    let mut tx = down.begin().await?;
    let actual: u64 =
        sqlx::query_scalar("SELECT ts FROM tidb_cdc.redo_checkpoints WHERE id=? FOR UPDATE")
            .bind(id)
            .fetch_one(&mut *tx)
            .await?;
    ensure!(actual <= ts, "redo target barrier changed");
    if actual < ts {
        sqlx::query("UPDATE tidb_cdc.redo_checkpoints SET ts=? WHERE id=?")
            .bind(ts)
            .bind(id)
            .execute(&mut *tx)
            .await?;
    }
    reader.check()?;
    tx.commit().await?;
    Ok(())
}
struct DdlCheck {
    table: Table,
    total: u64,
    seen: u64,
    done: bool,
}
fn declare_ddl(record: &Record, checks: &mut HashMap<String, DdlCheck>) -> Result<()> {
    let ext = record.extension()?.unwrap_or_default();
    let exchange = record.value.get("ddl").get("type").uint()? == 42;
    ensure!(
        !exchange || ext.job.is_some() && ext.before.len() == 2 && ext.after.len() == 2,
        "EXCHANGE redo requires both source schemas and job metadata"
    );
    if ext.job.is_none() {
        return Ok(());
    }
    for (i, schema) in ext.after.iter().enumerate() {
        let table = Table::from_value(schema, "", "")?;
        let before = ext.before.get(i).context("missing pre-DDL schema")?;
        let before = Table::from_value(before, "", "")?;
        if exchange || crate::ddl_audit::required(&before, &table)? {
            let total=ext.ddl_totals.as_ref().and_then(|v|v.get(i)).copied().flatten().ok_or_else(||ddl::Fatal("archive lacks DDL derived-value evidence; recapture or use a verified preloaded baseline".into()))?;
            let key = table.fingerprint.clone();
            ensure!(
                checks
                    .insert(
                        key,
                        DdlCheck {
                            table: crate::ddl_audit::proof_table(&table)?,
                            total,
                            seen: 0,
                            done: false
                        }
                    )
                    .is_none(),
                "duplicate DDL proof declaration"
            );
        }
    }
    Ok(())
}
fn proof_schema(record: &Record, ext: &Extension) -> Result<Table> {
    ensure!(
        record.value.get("ddl").get("type").uint()? == 0
            && ext.job.is_none()
            && ext.before.is_empty()
            && ext.after.is_empty()
            && ext.ddl_totals.is_none(),
        "invalid DDL proof record"
    );
    Table::from_value(
        ext.schema.as_ref().context("missing DDL proof schema")?,
        "",
        "",
    )
}
#[allow(clippy::too_many_arguments)]
async fn apply_rows(
    reader: &mut Reader,
    down: &mut MySqlConnection,
    downstream: &str,
    id: &str,
    ts: u64,
    bytes: usize,
    stop: &watch::Receiver<bool>,
    end: Option<i64>,
    validated: &mut HashSet<String>,
) -> Result<()> {
    for delete in [true, false] {
        let mut batch = Rows::new(downstream, bytes / 32, delete)?;
        let mut after = 0;
        'scan: loop {
            if stopped(stop) {
                return Err(Stopped.into());
            }
            let rows = reader.batch(ts, after, bytes).await?;
            if rows.is_empty() {
                break;
            }
            after = rows.last().unwrap().0;
            for (seq, record) in rows {
                if end.is_some_and(|end| seq > end) {
                    break 'scan;
                }
                ensure!(record.kind()? == 1, "redo row prefix contains DDL");
                batch.write(down, &record, validated, &feed(id)).await?;
            }
        }
        batch.flush(down).await?;
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn stage_mixed_rows(
    reader: &mut Reader,
    down: &mut MySqlConnection,
    downstream: &str,
    id: &str,
    old: u64,
    ts: u64,
    bytes: usize,
    stop: &watch::Receiver<bool>,
    end: i64,
    prepared: bool,
    validated: &mut HashSet<String>,
) -> Result<()> {
    let mut tx = down.begin().await?;
    let actual: u64 =
        sqlx::query_scalar("SELECT ts FROM tidb_cdc.redo_checkpoints WHERE id=? FOR UPDATE")
            .bind(id)
            .fetch_one(&mut *tx)
            .await?;
    ensure!(actual == old, "redo target checkpoint changed");
    let pending: Option<(u64, i64, i64)> =
        sqlx::query_as("SELECT ts,seq,CAST(done AS SIGNED) FROM tidb_cdc.redo_pending WHERE id=?")
            .bind(id)
            .fetch_optional(&mut *tx)
            .await?;
    if let Some((saved, seq, done)) = pending {
        ensure!(
            saved == ts && seq >= end && (seq > end || done == 1),
            "invalid redo mixed-row progress"
        );
    } else {
        if !prepared {
            apply_rows(
                reader,
                &mut tx,
                downstream,
                id,
                ts,
                bytes,
                stop,
                Some(end),
                validated,
            )
            .await?;
        }
        // The completed row prefix and its marker commit together, while the
        // archive checkpoint stays old until all DDL/proofs at T are done.
        sqlx::query("INSERT INTO tidb_cdc.redo_pending VALUES(?,?,?,1)")
            .bind(id)
            .bind(ts)
            .bind(end)
            .execute(&mut *tx)
            .await?;
    }
    reader.check()?;
    tx.commit().await?;
    Ok(())
}

struct Replay<'a> {
    meta: &'a Meta,
    downstream: &'a str,
    options: Options,
    authority: Option<&'a crate::presence::Authority>,
}
async fn transaction(
    reader: &mut Reader,
    down: &mut MySqlConnection,
    replay: Replay<'_>,
    old: u64,
    ts: u64,
    stop: &watch::Receiver<bool>,
    validated: &mut HashSet<String>,
) -> Result<()> {
    let id = &replay.meta.id;
    let bytes = replay.options.bytes;
    let first = reader.batch(ts, 0, bytes).await?;
    let kind = first
        .first()
        .context("empty indexed redo transaction")?
        .1
        .kind()?;
    let boundary = reader.mixed_boundary(ts).await?;
    if kind == 1 || boundary.is_some() {
        crate::failpoints::mysql_delay(
            "ticdc-rs/sql/MySQLSinkHangLongTime",
            stop,
        )
        .await?;
    }
    let prepared = if kind == 1 || boundary.is_some() {
        super::ranges::rows(
            reader,
            down,
            replay.meta,
            old,
            ts,
            boundary,
            replay.options,
            stop,
            replay.authority,
            replay.downstream,
            validated,
        )
        .await?
    } else {
        false
    };
    if kind == 2 || boundary.is_some() {
        align_barrier(down, reader, id, old).await?;
        if let Some(end) = boundary {
            stage_mixed_rows(
                reader,
                down,
                replay.downstream,
                id,
                old,
                ts,
                bytes,
                stop,
                end,
                prepared,
                validated,
            )
            .await?;
        }
        validated.clear();
        let mut after = 0;
        let mut renames = Vec::new();
        let mut checks = HashMap::new();
        loop {
            if stopped(stop) {
                return Err(Stopped.into());
            }
            let rows = reader.batch(ts, after, bytes).await?;
            if rows.is_empty() {
                break;
            }
            after = rows.last().unwrap().0;
            for (seq, record) in rows {
                if record.kind()? == 1 {
                    ensure!(
                        boundary.is_some_and(|end| seq <= end),
                        "redo DML follows DDL"
                    );
                    continue;
                }
                ensure!(record.kind()? == 2, "unknown redo record kind");
                // The Go applier skips non-idempotent EXCHANGE at this boundary.
                if at_native_checkpoint(replay.meta, ts)
                    && record.value.get("ddl").get("type").uint()? == 42
                {
                    continue;
                }
                let ext = record.extension()?.unwrap_or_default();
                if ext.ddl_rows.is_some() {
                    let table = proof_schema(&record, &ext)?;
                    ensure!(
                        checks.contains_key(&table.fingerprint),
                        "undeclared DDL row proof"
                    );
                    continue;
                }
                declare_ddl(&record, &mut checks)?;
                if matches!(record.value.get("ddl").get("type").uint()?, 14 | 47) {
                    renames.push(seq);
                }
                reader.check()?;
                crate::failpoints::mysql_delay(
                    "ticdc-rs/sql/MySQLSinkExecDDLDelay",
                    stop,
                )
                .await?;
                ddl_record(down, replay.meta, old, ts, seq, &record).await?;
            }
        }
        reader.check()?;
        let mut tx = down.begin().await?;
        let actual: u64 =
            sqlx::query_scalar("SELECT ts FROM tidb_cdc.redo_checkpoints WHERE id=? FOR UPDATE")
                .bind(id)
                .fetch_one(&mut *tx)
                .await?;
        ensure!(actual == old, "redo target checkpoint changed");
        if !checks.is_empty() {
            let mut after = 0;
            loop {
                if stopped(stop) {
                    return Err(Stopped.into());
                }
                let rows = reader.batch(ts, after, bytes).await?;
                if rows.is_empty() {
                    break;
                }
                after = rows.last().unwrap().0;
                for (_, record) in rows {
                    let ext = record.extension()?.unwrap_or_default();
                    if let Some(chunk) = &ext.ddl_rows {
                        let table = proof_schema(&record, &ext)?;
                        let check = checks
                            .get_mut(&table.fingerprint)
                            .context("undeclared DDL row proof")?;
                        ensure!(!check.done, "DDL proof follows its completion marker");
                        crate::ddl_audit::verify(&mut tx, &check.table, chunk, &mut check.seen)
                            .await?;
                        if let Some(total) = chunk.total {
                            ensure!(
                                total == check.total,
                                "DDL proof total differs from declaration"
                            );
                            check.done = true;
                        }
                    }
                }
                reader.check()?;
            }
            ensure!(
                checks.values().all(|c| c.done),
                "incomplete DDL derived-value evidence"
            );
        }
        sqlx::query("UPDATE tidb_cdc.redo_checkpoints SET ts=? WHERE id=?")
            .bind(ts)
            .bind(id)
            .execute(&mut *tx)
            .await?;
        sqlx::query("DELETE FROM tidb_cdc.redo_pending WHERE id=?")
            .bind(id)
            .execute(&mut *tx)
            .await?;
        crate::exchange::finish(&mut tx, &feed(id), ts).await?;
        crate::synced_status::record_ddl(&mut tx, &feed(id), ts).await?;
        reader.check()?;
        tx.commit().await?;
        for seq in renames {
            let (old, new) = witness(id, seq);
            for name in [old, new] {
                down.execute(
                    worker::ddl_sql(
                        &feed(id),
                        &format!("DROP TABLE IF EXISTS tidb_cdc.{}", quote(&name)),
                    )
                    .as_str(),
                )
                .await?;
            }
        }
    } else {
        ensure!(kind == 1, "unknown redo record kind");
        if prepared {
            return Ok(());
        }
        let mut tx = down.begin().await?;
        apply_rows(
            reader,
            &mut tx,
            replay.downstream,
            id,
            ts,
            bytes,
            stop,
            None,
            validated,
        )
        .await?;
        reader.check()?;
        tx.commit().await?;
    }
    Ok(())
}
pub async fn once(
    location: &Location,
    url: &str,
    options: Options,
    until: Option<u64>,
    stop: watch::Receiver<bool>,
    progress: Option<&watch::Sender<u64>>,
    authority: Option<&crate::presence::Authority>,
) -> Result<u64> {
    once_scheduled(
        location,
        url,
        options,
        until,
        stop,
        progress,
        authority,
        &mut Default::default(),
        None,
    )
    .await
}
#[allow(clippy::too_many_arguments)]
async fn once_scheduled(
    location: &Location,
    url: &str,
    options: Options,
    until: Option<u64>,
    stop: watch::Receiver<bool>,
    progress: Option<&watch::Sender<u64>>,
    authority: Option<&crate::presence::Authority>,
    adaptive: &mut crate::source::adaptive::Scheduler,
    observer: Option<&super::managed::Delivery>,
) -> Result<u64> {
    let pin = if location.s3 || !location.root.join("archive.sqlite").is_file() {
        None
    } else {
        Some(archive::replay_lock(&location.root)?)
    };
    if let Some(pin) = &pin {
        loop {
            match pin.try_lock_shared() {
                Ok(()) => break,
                Err(std::fs::TryLockError::WouldBlock) => {
                    if stopped(&stop) {
                        return Err(Stopped.into());
                    }
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
                Err(error) => return Err(error.into()),
            }
        }
    }
    let mut reader = Reader::open_location(location).await?;
    let outcome:Result<u64>=async {
    let meta = reader.meta().await?;
    ensure!(
        meta.capture["snapshot"] != true || meta.capture["snapshot_done"] == true,
        "redo initial snapshot is incomplete; wait for capture to finish its baseline or use --follow"
    );
    let online = progress.map(|p| meta.checkpoint.max(*p.borrow()));
    let offline = online.is_none().then_some(location);
    let (mut down, mut checkpoint, mut cursor) = connect_replay(url, &meta, options.start, authority, offline, online).await?;
    if let Some(observer) = observer {
        observer.acknowledged(checkpoint,crate::synced_status::last(&mut down,&feed(&meta.id)).await?);
    }
    if let Some(authority)=authority { super::scheduler::replay(&meta,authority,url).await?; }
    let mut syncpoint=super::syncpoint::Replay::open(&meta,&mut down,url,authority,checkpoint).await?;
    let mut validation_cache = ValidationCache::default();
    let end = until.unwrap_or(meta.resolved);
    ensure!(
        end <= meta.resolved && end >= checkpoint,
        "requested redo boundary is outside durable resolved/target checkpoint"
    );
    loop {
        if let Some(authority)=authority {
            super::scheduler::adaptive_replay(&meta,authority,&mut down,url,checkpoint,adaptive).await?;
        }
        if let Some(point)=syncpoint.as_mut().filter(|p|p.next<=checkpoint && p.next<=end) {
            align_barrier(&mut down,&reader,&meta.id,checkpoint).await?;
            point.write(&mut down,&meta.id,checkpoint,stop.clone()).await?;
            reader.acknowledge(checkpoint).await?;
            if let Some(progress)=progress { let _=progress.send(checkpoint); }
        }
        if checkpoint>=end { break; }
        let limit=syncpoint.as_ref().map_or(end,|p|end.min(p.next));
        let event = reader.first(checkpoint, limit).await?;
        if let Some(ts) = event {
            let (mut validated, validated_at) = validation_cache.begin("");
            if let Some(last) = super::ranges::window::run(
                &mut reader,&mut down,&meta,checkpoint,ts,limit,options,&stop,authority,url,&mut validated,
            ).await? {
                checkpoint=last;
            } else {
            transaction(
            &mut reader,
            &mut down,
            Replay {meta:&meta,downstream:url,options,authority},
            checkpoint,
            ts,
            &stop,
            &mut validated,
        )
        .await?;
            checkpoint = ts;
            }
            validation_cache.finish("", validated, validated_at);
        } else {
            reader.check()?;
            checkpoint=limit;
        }
        // Publish only after all row COMMITs and any exact mapping.
        if let Some(point)=syncpoint.as_mut().filter(|p|p.next==checkpoint) {
            align_barrier(&mut down,&reader,&meta.id,checkpoint).await?;
            point.write(&mut down,&meta.id,checkpoint,stop.clone()).await?;
        }
        if let Some(cursor) = &mut cursor {
            cursor.persist(checkpoint, checkpoint == end).await?;
        }
        if let Some(observer) = observer {
            observer.acknowledged(checkpoint, event.map_or(0, |_| checkpoint));
        }
        reader.acknowledge(checkpoint).await?;
        if let Some(progress)=progress { let _=progress.send(checkpoint); }
    }
    if let Some(progress) = progress {
        let _ = progress.send(checkpoint);
    }
    if let Some(observer) = observer {
        observer.acknowledged(checkpoint,crate::synced_status::last(&mut down,&feed(&meta.id)).await?);
    }
    // Explicit close releases the session advisory lock before a follow retry.
    down.close().await?;
    Ok(checkpoint)
    }.await;
    let closed = reader.close().await;
    drop(pin);
    match outcome {
        Ok(checkpoint) => {
            closed?;
            Ok(checkpoint)
        }
        Err(error) => {
            if let Err(cleanup) = closed {
                log::warn!("redo reader cleanup: {cleanup:#}");
            }
            Err(error)
        }
    }
}
pub async fn follow(
    location: &Location,
    url: &str,
    options: Options,
    stop: watch::Receiver<bool>,
    progress: Option<watch::Sender<u64>>,
) -> Result<()> {
    follow_monitored(location, url, options, stop, progress, None, false, 0, None).await
}
#[allow(clippy::too_many_arguments)]
pub async fn follow_monitored(
    location: &Location,
    url: &str,
    options: Options,
    mut stop: watch::Receiver<bool>,
    progress: Option<watch::Sender<u64>>,
    observer: Option<std::sync::Arc<super::managed::Delivery>>,
    managed: bool,
    target_ts: u64,
    authority: Option<crate::presence::Authority>,
) -> Result<()> {
    let mut reclaim = managed;
    let _default_balance = authority.as_ref().filter(|_| managed).map(|authority| {
        crate::source::default_balance::Task::start(
            authority.clone(),
            stop.clone(),
            format!("redo-replay:{}", authority.epoch),
        )
    });
    let mut adaptive = crate::source::adaptive::Scheduler::with_default_balance(
        _default_balance.as_ref().map(|task| task.gate.clone()),
    );
    loop {
        if stopped(&stop) {
            return Ok(());
        }
        let result = async {
            if reclaim {
                let meta = archive::read_meta(location).await?;
                ensure!(
                    !meta.capture["owner"].is_null(),
                    "managed redo has no owner"
                );
                super::managed::reclaim(&meta, url, false, authority.as_ref()).await?;
            }
            once_scheduled(
                location,
                url,
                options,
                None,
                stop.clone(),
                progress.as_ref(),
                authority.as_ref(),
                &mut adaptive,
                observer.as_deref(),
            )
            .await
        }
        .await;
        reclaim = managed && result.is_err();
        if let Some(observer) = &observer {
            observer.result(&result);
        }
        match result {
            Ok(ts) if target_ts != 0 && ts >= target_ts => return Ok(()),
            Ok(_) => {}
            Err(e) if e.is::<Stopped>() => return Ok(()),
            Err(e) => log::warn!("redo delivery retry (capture remains independent): {e:#}"),
        }
        tokio::select! {_ = tokio::time::sleep(Duration::from_secs(1))=>{},_ = stop.changed()=>{}}
    }
}

#[cfg(test)]
#[path = "apply/route_test.rs"]
mod route_test;

#[cfg(test)]
#[path = "apply/tests.rs"]
mod tests;

#[cfg(test)]
#[path = "apply/native_baseline_test.rs"]
mod native_baseline_test;
