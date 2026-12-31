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
pub(super) use batch::Rows;
#[cfg(test)]
pub(crate) use pinned_mysql_writer_tests::execute_mysql_writer_native_event;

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
        // Legacy TiCDC records carry no schema fingerprint. Keep validating those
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
    pub preserve_transactions: bool,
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
        // Original preserves nil slots for invisible/omitted columns.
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
    if crate::schema_ddl::is_schema_kind(kind) {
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
        crate::failpoints::mysql_delay("ticdc-rs/sql/MySQLSinkHangLongTime", stop).await?;
    }
    // Range replay commits deletes and inserts independently. Ordered tables
    // need both passes inside the root transaction, even for a single range.
    let prepared = if !replay.options.preserve_transactions && (kind == 1 || boundary.is_some()) {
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
                // The upstream applier skips non-idempotent EXCHANGE at this boundary.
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
                crate::failpoints::mysql_delay("ticdc-rs/sql/MySQLSinkExecDDLDelay", stop).await?;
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
        if replay.options.preserve_transactions {
            // A lost acknowledgement must not cause a second commit for the
            // same source timestamp. Idle resolved timestamps can leave the
            // SQL barrier behind the reader's checkpoint.
            let changed =
                sqlx::query("UPDATE tidb_cdc.redo_checkpoints SET ts=? WHERE id=? AND ts<=?")
                    .bind(ts)
                    .bind(id)
                    .bind(old)
                    .execute(&mut *tx)
                    .await?;
            ensure!(
                changed.rows_affected() == 1,
                "redo target checkpoint changed"
            );
            if let Some(authority) = replay.authority {
                authority.check().await?;
            }
        }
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
    reader.filter_native_recovery(&meta, &mut down).await?;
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
mod pinned_mysql_writer_tests {
    //! Original sink inputs through the native redo DDL executor and real routing.
    use super::*;
    use serde_json::json;
    use sqlx::Row;

    fn fixture() -> Value {
        serde_json::from_str(include_str!(
            "../../../tests/fixtures/mysql-writer-original-native.json"
        ))
        .unwrap()
    }
    fn rules() -> crate::table_route::Spec {
        crate::table_route::Spec::from_replica(&json!({"case_sensitive":true,"sink":{"dispatchers":[{"matcher":["source_db.*"],"target-schema":"target_db","target-table":"{table}_routed"}]}})).unwrap()
    }
    fn calls(native: &Value) -> Vec<&Value> {
        native["records"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|row| {
                row["root"] == "TestMysqlWriterExecDDLUsesRoutedSchemaName"
                    && row["kind"] == "operation_Writer.execDDL"
            })
            .collect()
    }
    fn event(call: &Value) -> &Value {
        &call["data"]["arguments"]["items"][1]["value"]
    }

    #[test]
    fn original_routed_schema_and_table_queries_keep_native_targets() {
        let native = fixture();
        let calls = calls(&native);
        assert_eq!(calls.len(), 2);
        let router = rules().compile().unwrap();
        // These are the two source SQL literals in the pinned original test.
        for (call, source) in calls.iter().zip([
            "CREATE DATABASE `source_db`",
            "CREATE TABLE `source_db`.`source_table` (`id` INT PRIMARY KEY)",
        ]) {
            let value = event(call);
            let input = &value["event"];
            let target = router
                .route(
                    input["schema_name"].as_str().unwrap(),
                    input["table_name"].as_str().unwrap(),
                )
                .unwrap();
            assert_eq!(target.schema, value["target_schema"].as_str().unwrap());
            assert_eq!(target.table, value["target_table"].as_str().unwrap());
            assert_eq!(
                router
                    .rewrite_ddl(
                        source,
                        input["schema_name"].as_str().unwrap(),
                        input["type"].as_u64().unwrap()
                    )
                    .unwrap(),
                input["query"].as_str().unwrap()
            );
        }
    }

    /// The upstream sink input already contains its routed query and target getters.
    /// Preserve optional source metadata when present; do not synthesize missing metadata.
    /// The native redo executor is also the production raw-DDL replay path.
    pub(crate) async fn execute_mysql_writer_native_event(
        down: &mut MySqlConnection,
        value: &Value,
        id: &str,
    ) -> Result<()> {
        let input = &value["event"];
        let mut ext = Extension::default();
        let mut table_id = 0;
        if !value["table_info"].is_null() {
            let info = &value["table_info"]["table_info"];
            let mut table = Table::from_value(
                info,
                input["schema_name"].as_str().unwrap(),
                input["table_name"].as_str().unwrap(),
            )?;
            table_id = table.id;
            table.set_target(crate::table_route::Name::new(
                value["target_schema"].as_str().unwrap(),
                value["target_table"].as_str().unwrap(),
            ))?;
            ext.after.push(serde_json::from_str(&table.fingerprint)?);
        }
        let record = Record::ddl(
            value["target_schema"].as_str().unwrap(),
            value["target_table"].as_str().unwrap(),
            table_id,
            input["finished_ts"].as_u64().unwrap(),
            input["type"].as_u64().unwrap(),
            input["query"].as_str().unwrap(),
            ext,
        )?;
        let record = Record::decode(&record.encode()?)?;
        assert_eq!(
            record
                .value
                .get("ddl")
                .get("table-name")
                .get("db-name")
                .text()?,
            value["target_schema"].as_str().unwrap()
        );
        execute_ddl(down, id, 0, &record, false).await
    }
    fn wire(path: &std::path::Path) -> Result<Vec<Value>> {
        std::fs::read(path)?
            .split(|byte| *byte == b'\n')
            .filter(|line| !line.is_empty())
            .map(|line| Ok(serde_json::from_slice(line)?))
            .collect()
    }

    #[tokio::test]
    #[ignore = "requires owned MYSQL_WRITER_DDL_TARGET and WIRE"]
    async fn original_routed_ddl_selects_actual_target_database_and_creates_only_target_objects(
    ) -> Result<()> {
        let uri = std::env::var("MYSQL_WRITER_DDL_TARGET")?;
        let trace = std::path::PathBuf::from(std::env::var("MYSQL_WRITER_DDL_WIRE")?);
        let mut down = crate::sql_sink::connect(&uri).await?;
        crate::worker::metadata(&mut down).await?;
        down.execute("DROP DATABASE IF EXISTS target_db").await?;
        let absent: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM information_schema.schemata WHERE schema_name='source_db'",
        )
        .fetch_one(&mut down)
        .await?;
        assert_eq!(absent, 0);
        let native = fixture();
        let calls = calls(&native);
        assert_eq!(calls.len(), 2);
        let mut observations = Vec::new();
        for call in calls {
            let value = event(call);
            let input = &value["event"];
            let first = wire(&trace)?.len();
            execute_mysql_writer_native_event(&mut down, value, &uuid::Uuid::new_v4().to_string())
                .await?;
            let selected: Option<String> = sqlx::query_scalar("SELECT DATABASE()")
                .fetch_one(&mut down)
                .await?;
            let commands = wire(&trace)?
                .into_iter()
                .skip(first)
                .filter(|row| row["kind"] == "request" && row["command"] == 3)
                .map(|row| row["sql"].as_str().unwrap().to_owned())
                .collect::<Vec<_>>();
            let query = input["query"].as_str().unwrap();
            // Production may add its provenance comment; compare the executable SQL.
            let executable = commands
                .iter()
                .map(|sql| {
                    sql.strip_prefix("/*")
                        .and_then(|body| body.split_once("*/"))
                        .map_or(sql.as_str(), |(_, body)| body.trim_start())
                })
                .collect::<Vec<_>>();
            assert_eq!(executable.iter().filter(|sql| **sql == query).count(), 1);
            let use_target = commands
                .iter()
                .filter(|sql| sql.as_str() == "USE `target_db`")
                .count();
            if input["type"] == 3 {
                assert_eq!(selected.as_deref(), Some("target_db"));
                assert_eq!(use_target, 1);
                let columns = sqlx::query("SHOW COLUMNS FROM target_db.source_table_routed")
                    .fetch_all(&mut down)
                    .await?;
                assert_eq!(columns.len(), 1);
                assert_eq!(columns[0].try_get::<String, _>("Field")?, "id");
                assert_eq!(
                    String::from_utf8(columns[0].try_get::<Vec<u8>, _>("Key")?)?,
                    "PRI"
                );
            } else {
                assert_eq!(use_target, 0);
            }
            let source_objects: i64 = sqlx::query_scalar(
                "SELECT COUNT(*) FROM information_schema.schemata WHERE schema_name='source_db'",
            )
            .fetch_one(&mut down)
            .await?;
            assert_eq!(source_objects, 0);
            observations.push(json!({"root":call["root"],"site":call["site"],"sequence":call["sequence"],"query":query,"target_schema":value["target_schema"],"target_table":value["target_table"],"selected_database":selected,"use_target":use_target,"source_objects":source_objects,"commands":commands,"source_metadata_present":!value["table_info"].is_null()}));
        }
        println!(
            "MYSQL_WRITER_NATIVE_ROUTED_DDL {}",
            json!({"completed":true,"observations":observations,"missing_metadata_not_invented":true,"real_target_objects_verified":true})
        );
        Ok(())
    }
}

#[cfg(test)]
mod route_test {
    use super::*;
    use serde_json::{json, Value};

    fn rules() -> crate::table_route::Spec {
        crate::table_route::Spec::from_replica(&json!({"sink":{"dispatchers":[{"matcher":["*.*"],"target-schema":"{schema}_dst","target-table":"{table}_dst"}]}})).unwrap()
    }
    fn database(db: &str, kind: u64) -> Value {
        json!({"type":kind,"schema_name":db,"binlog":{"DBInfo":{"id":42,"db_name":{"O":db,"L":db},"charset":"utf8mb4","collate":"utf8mb4_bin"}}})
    }
    fn view(db: &str, other: &str) -> Value {
        json!({"type":21,"schema_name":db,"table_name":"v","sql_mode":0,
        "query":"CREATE ALGORITHM=MERGE SQL SECURITY INVOKER VIEW v AS SELECT 1",
        "binlog":{"TableInfo":{"id":43,"name":{"O":"v","L":"v"},"charset":"utf8mb4","view":{
            "view_select":format!("SELECT a.id AS id,b.v AS v,'{db}.base literal' AS note FROM `{db}`.base AS a JOIN `{other}`.other AS b ON a.id=b.id"),
            "view_algorithm":1,"view_security":1,"view_checkoption":1,"view_cols":[]}}}})
    }
    fn frame(job: &Value, rules: &crate::table_route::Spec, before: Vec<Value>) -> Record {
        let ddl = crate::schema_ddl::prepare_routed(job, 100, rules).unwrap();
        let record = Record::ddl(
            ddl.table.target_db(),
            ddl.table.target_name(),
            0,
            100,
            job["type"].as_u64().unwrap(),
            &ddl.query,
            Extension {
                job: Some(job.clone()),
                table_route: rules.clone(),
                before,
                ..Default::default()
            },
        )
        .unwrap();
        Record::decode(&record.encode().unwrap()).unwrap()
    }

    fn archive_table(db: &str, name: &str, id: i64, weak: bool) -> Table {
        let fixture: Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/sql-batch-native.json"
        ))
        .unwrap();
        let mut schema = fixture["tables"][if weak { "weak" } else { "pk" }].clone();
        schema["id"] = id.into();
        schema["charset"] = "utf8mb4".into();
        schema["collate"] = "utf8mb4_bin".into();
        for column in schema["cols"].as_array_mut().unwrap() {
            column["type"]["Charset"] = "binary".into();
            column["type"]["Collate"] = "binary".into();
        }
        let mut table = Table::from_value_mode(&schema, db, name, weak).unwrap();
        rules()
            .compile()
            .unwrap()
            .project_table(&mut table)
            .unwrap();
        table
    }
    fn archive_row(table: &Table, ts: u64, values: &[i64], delete: bool) -> Record {
        let values: Vec<String> = values.iter().map(ToString::to_string).collect();
        Record::from_values(
            table,
            ts - 1,
            ts,
            table.id,
            (!delete).then_some(values.as_slice()),
            delete.then_some(values.as_slice()),
            None,
            None,
            delete.then_some(values.clone()),
        )
        .unwrap()
    }
    fn archive_schema(table: &Table) -> Value {
        serde_json::from_str(&table.fingerprint).unwrap()
    }
    fn archive_object(job: &Value, ts: u64) -> Record {
        let ddl = crate::schema_ddl::prepare_routed(job, ts, &rules()).unwrap();
        Record::ddl(
            ddl.table.target_db(),
            ddl.table.target_name(),
            0,
            ts,
            job["type"].as_u64().unwrap(),
            &ddl.query,
            Extension {
                job: Some(job.clone()),
                table_route: rules(),
                ..Default::default()
            },
        )
        .unwrap()
    }
    fn archive_ddl(job: Value, ts: u64, before: &[&Table], after: &[&Table]) -> Record {
        let kind = job["type"].as_u64().unwrap();
        let query = rules()
            .compile()
            .unwrap()
            .rewrite_ddl(
                job["query"].as_str().unwrap(),
                job["schema_name"].as_str().unwrap(),
                kind,
            )
            .unwrap();
        let table = after.first().or_else(|| before.first()).unwrap();
        Record::ddl(
            table.target_db(),
            table.target_name(),
            table.id,
            ts,
            kind,
            &query,
            Extension {
                job: Some(job),
                table_route: rules(),
                before: before.iter().map(|t| archive_schema(t)).collect(),
                after: after.iter().map(|t| archive_schema(t)).collect(),
                ..Default::default()
            },
        )
        .unwrap()
    }

    #[tokio::test]
    #[ignore = "requires TABLE_ROUTE_TEST_TARGET and retained TABLE_ROUTE_TEST_DIRECTORY"]
    async fn real_routed_archives_resume_after_ddl_before_checkpoint_without_source_names() {
        use crate::redo::archive::Writer;
        use std::{fs, path::PathBuf};
        let uri = std::env::var("TABLE_ROUTE_TEST_TARGET").unwrap();
        let directory = PathBuf::from(std::env::var("TABLE_ROUTE_TEST_DIRECTORY").unwrap());
        fs::create_dir_all(&directory).unwrap();
        for native_only in [false, true] {
            let suffix = uuid::Uuid::new_v4().simple().to_string();
            let source = format!("archive_src_{suffix}");
            let target = format!("{source}_dst");
            let base = archive_table(&source, "base", 41, false);
            let weak = archive_table(&source, "weak", 51, true);
            let renamed = archive_table(&source, "renamed", 41, false);
            let weak_new = archive_table(&source, "weak_new", 51, true);
            let truncated = archive_table(&source, "renamed", 42, false);
            let source_info = |table: &Table| {
                let mut schema: Value =
                    serde_json::from_str(&table.source_table().unwrap().fingerprint).unwrap();
                schema["name"] = json!({"O":table.name,"L":table.name});
                schema
            };
            let rename = json!({"type":47,"table_id":41,"schema_name":source,
            "query":format!("RENAME TABLE `{source}`.base TO `{source}`.renamed,`{source}`.weak TO `{source}`.weak_new"),
            "involving_schema_info":[{"database":source,"table":"base"},{"database":source,"table":"renamed"},{"database":source,"table":"weak"},{"database":source,"table":"weak_new"}],
            "binlog":{"MultipleTableInfos":[source_info(&renamed),source_info(&weak_new)]}});
            let mut view_job = view(&source, &source);
            view_job["binlog"]["TableInfo"]["view"]["view_select"] =
                format!("SELECT b.id AS id,b.u AS u,b.v AS v FROM `{source}`.renamed AS b").into();
            let mut drop_view = view_job.clone();
            drop_view["type"] = 24.into();
            let truncate = json!({"type":11,"table_id":41,"schema_name":source,"table_name":"renamed","query":format!("TRUNCATE TABLE `{source}`.renamed"),"binlog":{"TableInfo":source_info(&truncated)}});
            let absent = |table: &Table| {
                let mut absent = Table::absent_mode(&source, &table.name, table.force_replicate);
                rules()
                    .compile()
                    .unwrap()
                    .project_table(&mut absent)
                    .unwrap();
                absent
            };
            let removed = absent(&truncated);
            let weak_removed = absent(&weak_new);
            let drop_table = |table: &Table| json!({"type":4,"table_id":table.id,"schema_name":source,"table_name":table.name,"query":format!("DROP TABLE {}",table.qualified)});
            let mut records = vec![archive_object(&database(&source, 1), 20)];
            for table in [&base, &weak] {
                records.push(
                    Record::ddl(
                        table.target_db(),
                        table.target_name(),
                        table.id,
                        30,
                        3,
                        &table.create_sql(0).unwrap(),
                        Extension {
                            after: vec![archive_schema(table)],
                            ..Default::default()
                        },
                    )
                    .unwrap(),
                );
            }
            records.extend([
                archive_row(&base, 40, &[1, 10, 100], false),
                archive_row(&base, 40, &[2, 20, 200], false),
                archive_row(&weak, 40, &[1, 10, 100], false),
                archive_row(&weak, 40, &[1, 10, 100], false),
                archive_ddl(rename.clone(), 50, &[&base, &weak], &[&renamed, &weak_new]),
                archive_row(&renamed, 60, &[3, 30, 300], false),
                archive_row(&weak_new, 60, &[1, 10, 100], true),
                archive_object(&view_job, 70),
                archive_ddl(truncate, 75, &[&renamed], &[&truncated]),
                archive_row(&truncated, 76, &[9, 90, 900], false),
                archive_object(&drop_view, 80),
                archive_ddl(drop_table(&truncated), 90, &[&truncated], &[&removed]),
                archive_ddl(drop_table(&weak_new), 90, &[&weak_new], &[&weak_removed]),
                archive_object(&database(&source, 2), 100),
            ]);
            let meta = Meta::new(10, json!({"snapshot":false,"table_route":rules()})).unwrap();
            let indexed = directory.join(format!("{suffix}-indexed"));
            let mut writer = Writer::open(&indexed, Some(meta.clone()), 16 << 20)
                .await
                .unwrap();
            writer.begin().await.unwrap();
            for record in records {
                writer.append(vec![record]).await.unwrap();
            }
            writer.commit(meta.capture.clone(), 110, 10).await.unwrap();
            writer.close().await.unwrap();
            let path = if native_only {
                let path = directory.join(format!("{suffix}-native"));
                fs::create_dir(&path).unwrap();
                for entry in fs::read_dir(&indexed).unwrap() {
                    let entry = entry.unwrap();
                    let name = entry.file_name();
                    let name = name.to_str().unwrap();
                    if name.ends_with(".log") || name.ends_with(".meta") {
                        fs::copy(entry.path(), path.join(name)).unwrap();
                    }
                }
                assert!(!path.join("archive.sqlite").exists());
                path
            } else {
                indexed
            };
            let location = Location::file(&path).unwrap();
            let mut reader = Reader::open_location(&location).await.unwrap();
            let restored_meta = reader.meta().await.unwrap();
            let mut restored = reader.batch(50, 0, 64 << 10).await.unwrap();
            assert_eq!(restored.len(), 1);
            let (rename_seq, rename_record) = restored.remove(0);
            let ext = rename_record.extension().unwrap().unwrap();
            assert_eq!(ext.job.as_ref(), Some(&rename));
            assert_eq!(ext.table_route, rules());
            assert_eq!(ext.before[0]["id"], 41);
            assert_eq!(ext.before[1]["id"], 51);
            let renamed_meta = Table::from_value(&ext.after[0], "", "").unwrap();
            assert_eq!(renamed_meta.db, source);
            assert_eq!(renamed_meta.target_db(), target);
            assert_eq!(renamed_meta.id, 41);
            let truncated_row = reader.batch(76, 0, 64 << 10).await.unwrap();
            assert_eq!(truncated_row.len(), 1);
            assert_eq!(
                truncated_row[0]
                    .1
                    .value
                    .get("row")
                    .get("row")
                    .get("table")
                    .get("tbl-id")
                    .int()
                    .unwrap(),
                42
            );
            reader.close().await.unwrap();
            let (_stop, receiver) = watch::channel(false);
            let options = Options {
                bytes: 64 << 10,
                start: None,
                preserve_transactions: false,
                disk_bytes: 16 << 20,
            };
            assert_eq!(
                once(
                    &location,
                    &uri,
                    options,
                    Some(40),
                    receiver.clone(),
                    None,
                    None
                )
                .await
                .unwrap(),
                40
            );
            let (mut down, checkpoint, _) =
                connect_replay(&uri, &restored_meta, None, None, Some(&location), None)
                    .await
                    .unwrap();
            assert_eq!(checkpoint, 40);
            for table in [&base, &weak] {
                let count: i64 = sqlx::query_scalar(
                    format!("SELECT COUNT(*) FROM {}", table.target_qualified()).as_str(),
                )
                .fetch_one(&mut down)
                .await
                .unwrap();
                assert_eq!(count, 2);
            }
            let barrier: u64 =
                sqlx::query_scalar("SELECT ts FROM tidb_cdc.redo_checkpoints WHERE id=?")
                    .bind(&restored_meta.id)
                    .fetch_one(&mut down)
                    .await
                    .unwrap();
            assert!(
                barrier < checkpoint,
                "ordinary replay advanced the SQL barrier"
            );
            let mut reader = Reader::open_location(&location).await.unwrap();
            align_barrier(&mut down, &reader, &restored_meta.id, checkpoint)
                .await
                .unwrap();
            reader.close().await.unwrap();
            // A completed durable DDL intent with the old root checkpoint is the
            // state left by process loss between implicit-commit SQL and ack.
            ddl_record(
                &mut down,
                &restored_meta,
                40,
                50,
                rename_seq,
                &rename_record,
            )
            .await
            .unwrap();
            let pending: (u64, i64, i64) = sqlx::query_as(
                "SELECT ts,seq,CAST(done AS SIGNED) FROM tidb_cdc.redo_pending WHERE id=?",
            )
            .bind(&restored_meta.id)
            .fetch_one(&mut down)
            .await
            .unwrap();
            assert_eq!(pending, (50, rename_seq, 1));
            let checkpoint: u64 =
                sqlx::query_scalar("SELECT ts FROM tidb_cdc.redo_checkpoints WHERE id=?")
                    .bind(&restored_meta.id)
                    .fetch_one(&mut down)
                    .await
                    .unwrap();
            assert_eq!(checkpoint, 40);
            fs::write(path.join("interrupted-rename.json"),serde_json::to_vec_pretty(&json!({"id":restored_meta.id,"checkpoint":checkpoint,"ts":50,"seq":rename_seq,"done":1})).unwrap()).unwrap();
            down.close().await.unwrap();
            for boundary in [70, 70, 79, 79] {
                assert_eq!(
                    once(
                        &location,
                        &uri,
                        options,
                        Some(boundary),
                        receiver.clone(),
                        None,
                        None
                    )
                    .await
                    .unwrap(),
                    boundary
                );
                let mut down = crate::sql_sink::connect(&uri).await.unwrap();
                let rows:Vec<(i64,i64,i64)>=sqlx::query_as(format!("SELECT CAST(id AS SIGNED),CAST(u AS SIGNED),CAST(v AS SIGNED) FROM {}.v_dst ORDER BY id",quote(&target)).as_str()).fetch_all(&mut down).await.unwrap();
                assert_eq!(
                    rows,
                    if boundary == 70 {
                        vec![(1, 10, 100), (2, 20, 200), (3, 30, 300)]
                    } else {
                        vec![(9, 90, 900)]
                    }
                );
                let weak_count: i64 = sqlx::query_scalar(
                    format!("SELECT COUNT(*) FROM {}", weak_new.target_qualified()).as_str(),
                )
                .fetch_one(&mut down)
                .await
                .unwrap();
                assert_eq!(weak_count, 1);
                let pending: i64 =
                    sqlx::query_scalar("SELECT COUNT(*) FROM tidb_cdc.redo_pending WHERE id=?")
                        .bind(&restored_meta.id)
                        .fetch_one(&mut down)
                        .await
                        .unwrap();
                assert_eq!(pending, 0);
                down.close().await.unwrap();
            }
            let mut down = crate::sql_sink::connect(&uri).await.unwrap();
            down.execute(
                format!(
                    "CREATE TABLE {}.sentinel(id INT PRIMARY KEY)",
                    quote(&target)
                )
                .as_str(),
            )
            .await
            .unwrap();
            down.execute(format!("INSERT INTO {}.sentinel VALUES(99)", quote(&target)).as_str())
                .await
                .unwrap();
            down.close().await.unwrap();
            for _ in 0..2 {
                assert_eq!(
                    once(
                        &location,
                        &uri,
                        options,
                        Some(110),
                        receiver.clone(),
                        None,
                        None
                    )
                    .await
                    .unwrap(),
                    110
                );
            }
            let mut down = crate::sql_sink::connect(&uri).await.unwrap();
            let kept: i32 =
                sqlx::query_scalar(format!("SELECT id FROM {}.sentinel", quote(&target)).as_str())
                    .fetch_one(&mut down)
                    .await
                    .unwrap();
            assert_eq!(kept, 99);
            let objects: Vec<String> = sqlx::query_scalar(
            "SELECT CAST(TABLE_NAME AS CHAR) FROM information_schema.tables WHERE table_schema=?",
        )
        .bind(&target)
        .fetch_all(&mut down)
        .await
        .unwrap();
            assert_eq!(objects, ["sentinel"]);
            let absent: i64 = sqlx::query_scalar(
                "SELECT COUNT(*) FROM information_schema.schemata WHERE schema_name=?",
            )
            .bind(&source)
            .fetch_one(&mut down)
            .await
            .unwrap();
            assert_eq!(absent, 0);
            let members: Vec<String> = sqlx::query_scalar(
                "SELECT CAST(table_name AS CHAR) FROM tidb_cdc.table_members WHERE feed=?",
            )
            .bind(feed(&restored_meta.id))
            .fetch_all(&mut down)
            .await
            .unwrap();
            assert_eq!(members.len(), 5);
            assert!(members
                .iter()
                .all(|name| name.starts_with(&format!("{target}."))));
            let result = json!({"source":source,"target":target,"archive":path,"id":restored_meta.id,"native_only":native_only,"final_checkpoint":110,"source_physical_ids":[41,42,51],"rename_root_checkpoint_before_recovery":40,"weak_rows_after_delete":1,"completed":true});
            fs::write(
                path.join("routing-replay-verification.json"),
                serde_json::to_vec_pretty(&result).unwrap(),
            )
            .unwrap();
            println!("TABLE_ROUTE_ARCHIVE_RECEIPT {result}");
        }
    }

    #[test]
    fn cold_object_frames_keep_source_metadata_and_validate_target_name_overlays() {
        let rules = rules();
        let job = view("source", "other");
        let record = frame(
            &job,
            &rules,
            vec![json!({"db_name":"source","table_name":"base","id":51})],
        );
        let ddl = record.value.get("ddl");
        assert_eq!(
            ddl.get("table-name").get("db-name").text().unwrap(),
            "source_dst"
        );
        assert_eq!(
            ddl.get("table-name").get("tbl-name").text().unwrap(),
            "v_dst"
        );
        let names = ddl.get("ddl").get("blocked-table-names").array().unwrap();
        assert_eq!(names.len(), 1);
        assert_eq!(names[0].get("schema-name").text().unwrap(), "source_dst");
        assert_eq!(names[0].get("table-name").text().unwrap(), "base_dst");
        let ext = record.extension().unwrap().unwrap();
        assert_eq!(ext.job.as_ref(), Some(&job));
        assert_eq!(ext.before[0]["id"], 51);
        assert_eq!(ext.table_route, rules);
        let mut wrong = ext.before[0].clone();
        wrong["ticdc_rs_target"] = json!({"schema":"wrong","table":"base_dst"});
        assert!(ext.target_name(&wrong).is_err());
        let legacy = Extension {
            before: vec![
                json!({"db_name":"s","table_name":"t","ticdc_rs_target":{"schema":"d","table":"r"}}),
            ],
            ..Default::default()
        };
        assert_eq!(
            legacy.target_names().unwrap(),
            [("d".into(), "r".into())].into()
        );
        assert!(serde_json::to_value(Extension::default())
            .unwrap()
            .get("table_route")
            .is_none());
    }

    #[tokio::test]
    #[ignore = "requires TABLE_ROUTE_TEST_TARGET real MySQL or TiDB"]
    async fn real_routed_objects_survive_cold_frames_and_preserve_unselected_targets() {
        use sqlx::Executor;
        let uri = std::env::var("TABLE_ROUTE_TEST_TARGET").unwrap();
        let rules = rules();
        for cold in [false, true] {
            let suffix = uuid::Uuid::new_v4().simple().to_string();
            let db = format!("object_src_{suffix}");
            let other = format!("object_other_{suffix}");
            let target = format!("{db}_dst");
            let other_target = format!("{other}_dst");
            let id = uuid::Uuid::new_v4().to_string();
            let mut down = crate::sql_sink::connect(&uri).await.unwrap();
            crate::configure_session(&mut down).await.unwrap();
            crate::worker::metadata(&mut down).await.unwrap();
            for source in [&db, &other] {
                let job = database(source, 1);
                if cold {
                    execute_ddl(&mut down, &id, 1, &frame(&job, &rules, vec![]), false)
                        .await
                        .unwrap();
                } else {
                    crate::schema_ddl::prepare_routed(&job, 100, &rules)
                        .unwrap()
                        .execute(&mut down, "object-test", false)
                        .await
                        .unwrap();
                }
            }
            down.execute(
                format!(
                    "CREATE TABLE {}.base_dst (id INT PRIMARY KEY);",
                    quote(&target)
                )
                .as_str(),
            )
            .await
            .unwrap();
            down.execute(
                format!(
                    "CREATE TABLE {}.other_dst (id INT PRIMARY KEY,v VARCHAR(40));",
                    quote(&other_target)
                )
                .as_str(),
            )
            .await
            .unwrap();
            down.execute(format!("INSERT INTO {}.base_dst VALUES(7)", quote(&target)).as_str())
                .await
                .unwrap();
            down.execute(
                format!(
                    "INSERT INTO {}.other_dst VALUES(7,'payload')",
                    quote(&other_target)
                )
                .as_str(),
            )
            .await
            .unwrap();
            let job = view(&db, &other);
            let original = job.clone();
            for replay in [false, true] {
                // A fresh connection and decoded native frame model independent
                // cold DDL execution. Durable archive restart is tested separately.
                down = crate::sql_sink::connect(&uri).await.unwrap();
                crate::configure_session(&mut down).await.unwrap();
                if cold {
                    execute_ddl(&mut down, &id, 2, &frame(&job, &rules, vec![]), replay)
                        .await
                        .unwrap();
                } else {
                    crate::schema_ddl::prepare_routed(&job, 100, &rules)
                        .unwrap()
                        .execute(&mut down, "object-test", replay)
                        .await
                        .unwrap();
                }
                crate::view_ddl::validate_catalog(&mut down, &job, true, &rules)
                    .await
                    .unwrap();
                let rows: Vec<(i32, String, String)> = sqlx::query_as(
                    format!(
                        "SELECT id,CAST(v AS CHAR),CAST(note AS CHAR) FROM {}.v_dst",
                        quote(&target)
                    )
                    .as_str(),
                )
                .fetch_all(&mut down)
                .await
                .unwrap();
                assert_eq!(rows, [(7, "payload".into(), format!("{db}.base literal"))]);
                assert_eq!(job, original);
            }
            let alter = database(&db, 26);
            if cold {
                execute_ddl(&mut down, &id, 3, &frame(&alter, &rules, vec![]), false)
                    .await
                    .unwrap();
            } else {
                crate::schema_ddl::prepare_routed(&alter, 100, &rules)
                    .unwrap()
                    .execute(&mut down, "object-test", false)
                    .await
                    .unwrap();
            }
            if cold {
                down.execute(
                    format!(
                        "CREATE TABLE {}.sentinel (id INT PRIMARY KEY)",
                        quote(&target)
                    )
                    .as_str(),
                )
                .await
                .unwrap();
                down.execute(
                    format!("INSERT INTO {}.sentinel VALUES(99)", quote(&target)).as_str(),
                )
                .await
                .unwrap();
            }
            let drop = database(&db, 2);
            if cold {
                let before = vec![
                    json!({"db_name":db,"table_name":"base","id":51}),
                    json!({"db_name":db,"table_name":"v","view":job["binlog"]["TableInfo"]["view"]}),
                ];
                execute_ddl(&mut down, &id, 4, &frame(&drop, &rules, before), false)
                    .await
                    .unwrap();
                let kept: i32 = sqlx::query_scalar(
                    format!("SELECT id FROM {}.sentinel", quote(&target)).as_str(),
                )
                .fetch_one(&mut down)
                .await
                .unwrap();
                assert_eq!(kept, 99);
                let removed:i64=sqlx::query_scalar("SELECT COUNT(*) FROM information_schema.tables WHERE table_schema=? AND table_name IN ('base_dst','v_dst')").bind(&target).fetch_one(&mut down).await.unwrap();
                assert_eq!(removed, 0);
            } else {
                crate::schema_ddl::prepare_routed(&drop, 100, &rules)
                    .unwrap()
                    .execute(&mut down, "object-test", false)
                    .await
                    .unwrap();
            }
            let absent: i64 = sqlx::query_scalar(
                "SELECT COUNT(*) FROM information_schema.schemata WHERE schema_name IN (?,?)",
            )
            .bind(&db)
            .bind(&other)
            .fetch_one(&mut down)
            .await
            .unwrap();
            assert_eq!(absent, 0);
            let other_rows: i64 = sqlx::query_scalar(
                format!("SELECT COUNT(*) FROM {}.other_dst", quote(&other_target)).as_str(),
            )
            .fetch_one(&mut down)
            .await
            .unwrap();
            assert_eq!(other_rows, 1);
            println!("TABLE_ROUTE_OBJECT_RECEIPT {{\"source\":\"{db}\",\"target\":\"{target}\",\"cold\":{cold}}}");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    #[ignore = "requires isolated ADMISSION_TEST_TARGET real MySQL or TiDB"]
    async fn offline_apply_waits_for_managed_session_and_excludes_other_appliers() -> Result<()> {
        let url = std::env::var("ADMISSION_TEST_TARGET")?;
        let meta = Meta::new(100, serde_json::json!({"owner": "1:managed:test"}))?;
        let (previous, _) = connect(&url, &meta, None, None).await?;

        // A disconnected capture's SQL session can outlive it during DDL.
        let mut takeover = std::pin::pin!(connect(&url, &meta, None, None));
        assert!(tokio::time::timeout(Duration::from_secs(2), &mut takeover)
            .await
            .is_err());
        previous.close().await?;
        let (current, checkpoint) = takeover.await?;
        assert_eq!(checkpoint, meta.base);

        let error = connect(&url, &meta, None, None).await.unwrap_err();
        assert!(error.to_string().contains("another redo applier"));
        current.close().await?;
        Ok(())
    }

    #[test]
    fn decoded_schema_cache_tracks_complete_metadata_and_bounds_retained_memory() {
        let fixture: Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/sql-batch-native.json"
        ))
        .unwrap();
        let mut schema = fixture["tables"]["pk"].clone();
        schema["db_name"] = "cache_db".into();
        schema["table_name"] = "items".into();
        let mut cache = DecodedSchemas::default();
        let first = cache.get(&schema).unwrap();
        assert!(std::sync::Arc::ptr_eq(&first, &cache.get(&schema).unwrap()));
        let mut changed = schema.clone();
        changed["cols"][1]["name"] = serde_json::json!({"O":"renamed","L":"renamed"});
        let renamed = cache.get(&changed).unwrap();
        assert!(!std::sync::Arc::ptr_eq(&first, &renamed));
        assert_eq!(renamed.columns[1].name, "renamed");
        changed["ticdc_rs_filtered_data"] = true.into();
        let filtered = cache.get(&changed).unwrap();
        assert!(filtered.filtered_data && !renamed.filtered_data);
        changed["cols"][0]["state"] = 0.into();
        assert!(cache.get(&changed).is_err());
        assert!(std::sync::Arc::ptr_eq(&first, &cache.get(&schema).unwrap()));
        for i in 0..100 {
            let mut next = schema.clone();
            next["table_name"] = format!("items_{i}").into();
            cache.get(&next).unwrap();
            assert!(cache.entries.len() <= 32 && cache.bytes <= DECODED_SCHEMA_BUDGET);
        }
        let mut oversized = schema.clone();
        oversized["comment"] = "x".repeat(1 << 18).into();
        let before = (cache.entries.len(), cache.bytes);
        let large = cache.get(&oversized).unwrap();
        assert!(!std::sync::Arc::ptr_eq(
            &large,
            &cache.get(&oversized).unwrap()
        ));
        assert_eq!((cache.entries.len(), cache.bytes), before);
        let wide: Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/redo-wide-ycsb-schema.json"
        ))
        .unwrap();
        let decoded = cache.get(&wide).unwrap();
        assert_eq!(decoded.columns.len(), 101);
        assert!(std::sync::Arc::ptr_eq(&decoded, &cache.get(&wide).unwrap()));
        assert!(cache.bytes <= DECODED_SCHEMA_BUDGET);
    }
    #[test]
    fn validation_proofs_expire_change_root_and_exclude_unversioned_schemas() {
        let mut cache = ValidationCache::default();
        let (mut schemas, since) = cache.begin("root-a");
        schemas.insert("schema-v1".into());
        schemas.insert("native:db.table".into());
        cache.finish("root-a", schemas, since);
        assert_eq!(cache.begin("root-a").0, HashSet::from(["schema-v1".into()]));
        let (_, original_since) = cache.begin("root-a");
        assert_eq!(original_since, since); // Reuse must not extend the proof.
        assert!(cache.begin("root-b").0.is_empty());
        cache.finish(
            "root-b",
            HashSet::from(["schema-v2".into()]),
            Instant::now() - Duration::from_secs(2),
        );
        assert!(cache.begin("root-b").0.is_empty());
        cache.finish(
            "root-b",
            (0..129).map(|n| format!("schema-{n}")).collect(),
            Instant::now(),
        );
        assert!(cache.begin("root-b").0.is_empty());
        cache.finish(
            "root-b",
            HashSet::from(["x".repeat((1 << 20) + 1)]),
            Instant::now(),
        );
        assert!(cache.begin("root-b").0.is_empty());
    }

    use crate::ddl_audit::{Chunk, Row};
    use serde_json::Value;

    #[test]
    fn native_redo_text_and_binary_have_distinct_sql_encodings() {
        let bytes = M::Binary("中国".as_bytes().to_vec());
        assert_eq!(
            native_sql(&bytes, 254, 0, "gbk", chrono_tz::UTC).unwrap(),
            "CONVERT(X'e4b8ade59bbd' USING utf8mb4)"
        );
        assert_eq!(
            native_sql(&bytes, 252, 1, "binary", chrono_tz::UTC).unwrap(),
            "X'e4b8ade59bbd'"
        );
        assert_eq!(
            native_sql(&M::Nil, 254, 0, "gbk", chrono_tz::UTC).unwrap(),
            "NULL"
        );
        assert_eq!(
            native_sql(
                &M::String("2001-09-09 09:46:40.123456".into()),
                7,
                0,
                "binary",
                crate::sql_timestamp::zone("Asia/Shanghai").unwrap()
            )
            .unwrap(),
            "CONVERT_TZ('2001-09-09 09:46:40.123456','Asia/Shanghai','+00:00')"
        );
    }

    #[test]
    fn managed_session_identity_uses_the_manifest_generation_and_rejects_missing_binding() {
        let state =
            serde_json::json!({"cluster_id":7,"owner":"7:managed:controller:feed/redo/generation"});
        let first = Meta::new(10, state.clone()).unwrap();
        let second = Meta::new(10, state).unwrap();
        assert_ne!(first.id, second.id);
        assert_eq!(
            session_feed(&first).unwrap(),
            session_feed(&second).unwrap()
        );
        assert_eq!(source_cluster(&first).unwrap(), 7);
        let unbound = Meta::new(10, serde_json::json!({"cluster_id":0,"owner":null})).unwrap();
        assert!(session_feed(&unbound).is_err());
        assert!(source_cluster(&unbound).is_err());
    }

    #[test]
    fn exchange_needs_two_schemas_and_declared_ordinary_row_proofs() -> Result<()> {
        let f: Value =
            serde_json::from_str(include_str!("../../../tests/fixtures/exchange-job.json"))?;
        let exchange = crate::exchange::Exchange::from_job(&f["job"])?;
        let before = f["before"]
            .as_array()
            .unwrap()
            .iter()
            .map(|s| Table::from_value(s, "", ""))
            .collect::<Result<Vec<_>>>()?;
        let after = before
            .iter()
            .map(|t| Ok(serde_json::from_str(&exchange.after(t)?.fingerprint)?))
            .collect::<Result<Vec<Value>>>()?;
        let ext = Extension {
            before: before
                .iter()
                .map(|t| serde_json::from_str(&t.fingerprint))
                .collect::<std::result::Result<_, _>>()?,
            after,
            job: Some(f["job"].clone()),
            ..Default::default()
        };
        let record =
            |ext| Record::ddl("exchange_probe", "nt", 115, 100, 42, &exchange.query(), ext);
        assert!(declare_ddl(&record(Extension::default())?, &mut HashMap::new()).is_err());
        assert!(declare_ddl(&record(ext.clone())?, &mut HashMap::new()).is_err());
        let mut checks = HashMap::new();
        declare_ddl(
            &record(Extension {
                ddl_totals: Some(vec![Some(2), Some(1)]),
                ..ext
            })?,
            &mut checks,
        )?;
        assert_eq!(checks.len(), 2);
        Ok(())
    }

    #[test]
    fn ddl_proofs_require_declarations_and_preserve_native_none_frames() {
        let fixture: Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/generated-tables.json"
        ))
        .unwrap();
        let table = Table::from_value(&fixture["tables"][0]["table_info"], "db", "t").unwrap();
        let schema: Value = serde_json::from_str(&table.fingerprint).unwrap();
        let ext = Extension {
            before: vec![schema.clone()],
            after: vec![schema],
            job: Some(serde_json::json!({"id":1})),
            ..Default::default()
        };
        let record = |ext| {
            Record::ddl(
                "db",
                "t",
                table.id,
                100,
                60,
                "ALTER TABLE t COMMENT='x'",
                ext,
            )
            .unwrap()
        };
        let mut checks = HashMap::new();
        let error = declare_ddl(&record(ext.clone()), &mut checks)
            .err()
            .unwrap();
        assert!(error.is::<ddl::Fatal>());
        assert!(checks.is_empty());
        let legacy = record(Extension::default()).encode().unwrap();
        assert!(!Record::decode(&legacy)
            .unwrap()
            .value
            .get("_ticdc_rs")
            .text()
            .unwrap()
            .contains("ddl_totals"));
        declare_ddl(
            &record(Extension {
                ddl_totals: Some(vec![Some(1)]),
                ..ext
            }),
            &mut checks,
        )
        .unwrap();
        assert_eq!(checks[&table.fingerprint].total, 1);
        let proof = Record::ddl_proof(
            &table,
            100,
            Chunk {
                rows: vec![Row {
                    keys: Some(vec!["1".into()]),
                    values: vec![(7, serde_json::json!({"json":1.0,"types":["DOUBLE"]}))],
                    count: 1,
                }],
                total: Some(1),
            },
        )
        .unwrap();
        let mut bytes = Vec::new();
        super::super::codec::write_frame(&mut bytes, &proof).unwrap();
        let decoded = super::super::codec::read_frame(&mut bytes.as_slice())
            .unwrap()
            .unwrap();
        assert_eq!(decoded.kind().unwrap(), 2);
        assert_eq!(decoded.ts().unwrap(), 100);
        assert_eq!(decoded.value.get("ddl").get("type").uint().unwrap(), 0);
        let ext = decoded.extension().unwrap().unwrap();
        assert_eq!(
            proof_schema(&decoded, &ext).unwrap().fingerprint,
            table.fingerprint
        );
        let chunk = ext.ddl_rows.unwrap();
        assert_eq!(chunk.total, Some(1));
        assert_eq!(chunk.rows[0].values[0].1["types"][0], "DOUBLE");
        assert_eq!(chunk.rows[0].keys.as_ref().unwrap()[0], "1");
    }
}

#[cfg(test)]
mod native_baseline_test {
    use super::*;
    use crate::redo::native::tests::{sample_row, without_rust_extension};
    use std::{fs, path::PathBuf};

    const CHECKPOINT: u64 = 20;
    const RESOLVED: u64 = 30;

    struct Archive(PathBuf);
    impl Drop for Archive {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    fn archive(records: &[Record]) -> Result<Archive> {
        let id = uuid::Uuid::new_v4().simple().to_string();
        let path = std::env::temp_dir().join(format!("native-baseline-{id}"));
        fs::create_dir(&path)?;
        let archive = Archive(path);
        fs::write(
            archive.0.join(format!("capture_default_{id}_meta_x.meta")),
            super::super::codec::meta(CHECKPOINT, RESOLVED)?,
        )?;
        for record in records {
            let kind = if record.kind()? == 1 { "row" } else { "ddl" };
            let mut file = fs::File::create(archive.0.join(format!(
                "capture_default_{id}_{kind}_{}_x.log",
                record.ts()?
            )))?;
            super::super::codec::write_frame(&mut file, record)?;
        }
        Ok(archive)
    }

    async fn apply(archive: &Archive, uri: &str) -> Result<u64> {
        let location = Location::parse(&format!("file://{}", archive.0.display()))?;
        let (_send, stop) = watch::channel(false);
        once(
            &location,
            uri,
            Options {
                bytes: 1 << 20,
                start: None,
                preserve_transactions: false,
                disk_bytes: 64 << 20,
            },
            None,
            stop,
            None,
            None,
        )
        .await
    }

    #[tokio::test]
    #[ignore = "requires REDO_NATIVE_BASELINE_TEST_TARGET real MySQL or TiDB"]
    async fn native_checkpoint_ddl_is_idempotent_without_hiding_later_errors_or_swapping_partitions(
    ) -> Result<()> {
        let uri = std::env::var("REDO_NATIVE_BASELINE_TEST_TARGET")?;
        let mut down = crate::sql_sink::connect(&uri).await?;
        crate::configure_session(&mut down).await?;
        let db = format!("redo_boundary_{}", uuid::Uuid::new_v4().simple());
        let table = format!("{}.items", quote(&db));
        let create = format!("CREATE TABLE {table}(id INT PRIMARY KEY, payload VARBINARY(64))");
        let ddl = |ts, query| {
            Record::ddl(&db, "items", 1, ts, 3, query, Extension::default())
                .map(without_rust_extension)
        };
        down.execute(format!("CREATE DATABASE {}", quote(&db)).as_str())
            .await?;
        let result: Result<()> = async {
        down.execute(create.as_str()).await?;
        down.execute(format!("INSERT INTO {table} VALUES (1, 'old')").as_str()).await?;

        let positive = archive(&[
            ddl(CHECKPOINT, &create)?,
            sample_row(&db, CHECKPOINT + 2, b"pending")?,
        ])?;
        ensure!(apply(&positive, &uri).await? == RESOLVED, "replay did not reach resolved");
        let value: Vec<u8> = sqlx::query_scalar(&format!("SELECT payload FROM {table} WHERE id = 1"))
            .fetch_one(&mut down).await?;
        ensure!(value == b"pending", "pending row was not delivered");

        let future = archive(&[ddl(CHECKPOINT + 1, &create)?])?;
        let error = apply(&future, &uri).await.unwrap_err();
        ensure!(format!("{error:#}").contains("1050"), "future duplicate CREATE was hidden: {error:#}");

        let invalid = archive(&[ddl(CHECKPOINT, "THIS IS INVALID SQL")?])?;
        ensure!(apply(&invalid, &uri).await.is_err(), "invalid checkpoint SQL was hidden");

        down.execute(format!("CREATE TABLE {}.pt(id BIGINT PRIMARY KEY) PARTITION BY RANGE(id)(PARTITION p0 VALUES LESS THAN(MAXVALUE))", quote(&db)).as_str()).await?;
        down.execute(format!("CREATE TABLE {}.nt(id BIGINT PRIMARY KEY)", quote(&db)).as_str()).await?;
        down.execute(format!("INSERT INTO {}.pt VALUES(100)", quote(&db)).as_str()).await?;
        down.execute(format!("INSERT INTO {}.nt VALUES(25)", quote(&db)).as_str()).await?;
        let exchange = without_rust_extension(Record::ddl(&db, "pt", 1, CHECKPOINT, 42, &format!("ALTER TABLE {}.pt EXCHANGE PARTITION p0 WITH TABLE {}.nt", quote(&db), quote(&db)), Extension::default())?);
        let exchange = archive(&[exchange])?;
        ensure!(apply(&exchange, &uri).await? == RESOLVED, "native boundary exchange rejected");
        let p: i64 = sqlx::query_scalar(&format!("SELECT id FROM {}.pt", quote(&db))).fetch_one(&mut down).await?;
        let n: i64 = sqlx::query_scalar(&format!("SELECT id FROM {}.nt", quote(&db))).fetch_one(&mut down).await?;
        ensure!((p,n) == (100,25), "checkpoint exchange was applied twice");
        Ok(())
    }.await;
        down.execute(format!("DROP DATABASE {}", quote(&db)).as_str())
            .await?;
        result
    }
}
