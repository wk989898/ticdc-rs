//! One fixed-Tso snapshot, resumed by the primary-key tuple. Data and the scan
//! cursor commit together; CDC cannot start until this baseline is complete.
use crate::{
    codec::{decimal_literal, quote, temporal_literal, Column, Table},
    ddl::{self, Fatal},
    json,
    source::Pd,
};
use anyhow::{ensure, Context, Result};
use sqlx::{mysql::MySqlRow, Connection, Executor, MySqlConnection, Row};
use tokio_stream::StreamExt;
mod json_types;
mod record_keys;
use json_types::typed_page;

fn expression(col: &Column) -> String {
    let name = quote(&col.name);
    match col.tp {
        4 | 5 => name, // Read native FLOAT/DOUBLE: a SQL string cast can round them.
        1 | 2 | 3 | 8 | 9 | 13 => format!("CAST({name} AS CHAR)"),
        // TiDB's inferred CHAR length can truncate -0.<scale digits> by one.
        246 => format!("CAST({name} AS CHAR(70))"),
        7 | 10 | 11 | 12 => format!("CAST({name} AS CHAR(32))"),
        245 => format!("CAST({name} AS CHAR CHARACTER SET utf8mb4)"),
        225 => format!("VEC_AS_TEXT({name})"),
        16 | 247 | 248 => format!("CAST(CAST({name} AS UNSIGNED) AS CHAR)"),
        _ if col
            .collation()
            .is_some_and(|(charset, _)| !matches!(charset, "utf8" | "utf8mb3" | "utf8mb4")) =>
        {
            format!("CAST(HEX(CONVERT({name} USING utf8mb4)) AS CHAR)")
        }
        _ => format!("CAST(HEX({name}) AS CHAR)"),
    }
}

fn scan_fields(table: &Table, wire: bool, audit: bool) -> String {
    let mut fields = table
        .columns
        .iter()
        .enumerate()
        .map(|(i, c)| {
            if table.read_value(i, wire) {
                expression(c)
            } else {
                "NULL".into()
            }
        })
        .collect::<Vec<_>>();
    if table.keyless() {
        fields.push("CAST(_tidb_rowid AS CHAR)".into());
    }
    if audit {
        fields.extend(crate::audit::projections(table));
    }
    fields.join(",")
}

fn scan_cursor(table: &Table, row: &MySqlRow, values: &[String]) -> Result<String> {
    if table.keyless() {
        Ok(row
            .try_get::<String, _>(table.columns.len())?
            .parse::<i64>()?
            .to_string())
    } else {
        table.cursor_text(values)
    }
}

fn values(row: &MySqlRow, table: &Table, wire: bool) -> Result<Vec<String>> {
    table
        .columns
        .iter()
        .enumerate()
        .map(|(i, col)| {
            if !table.read_value(i, wire) {
                return Ok("NULL".into());
            }
            let text = match col.tp {
                4 => row
                    .try_get::<Option<f32>, _>(i)?
                    .map(|v| format!("{:e}", f64::from(v))),
                5 => row.try_get::<Option<f64>, _>(i)?.map(|v| format!("{v:e}")),
                _ => row.try_get::<Option<String>, _>(i)?,
            };
            let Some(text) = text else {
                return Ok("NULL".into());
            };
            match col.tp {
                4 | 5 => {
                    ensure!(
                        text.parse::<f64>()?.is_finite(),
                        "non-finite snapshot float"
                    );
                    Ok(text)
                }
                1 | 2 | 3 | 8 | 9 | 13 | 16 | 247 | 248 => Ok(text.parse::<i128>()?.to_string()),
                246 => decimal_literal(&text),
                245 => json::sql(&text),
                225 => crate::vector::sql(&text, col.vector_dimension()?),
                7 | 10 | 11 | 12 => temporal_literal(&text),
                _ => {
                    ensure!(
                        text.len() % 2 == 0 && text.bytes().all(|b| b.is_ascii_hexdigit()),
                        "invalid HEX snapshot value"
                    );
                    Ok(format!("X'{text}'"))
                }
            }
        })
        .collect()
}

pub(crate) fn row_source(
    table: &Table,
    row: &MySqlRow,
    literals: &[String],
    partition: &str,
    row_clause: Option<&str>,
) -> Result<String> {
    if let Some(from) = row_clause {
        return Ok(from.to_owned());
    }
    let predicate = if table.keyless() {
        format!(
            "_tidb_rowid={}",
            row.try_get::<String, _>(table.columns.len())?
                .parse::<i64>()?
        )
    } else {
        table.predicate(&table.key_literals(literals)?)?
    };
    Ok(format!("{}{partition} WHERE {predicate}", table.qualified))
}

/// A virtual identity is not stored in rowcodec. Read the exact old key by its
/// physical row handle at commit_ts-1, which is protected by the checkpoint's
/// GC safepoint. Base-column equality is insufficient for CI strings/JSON types.
pub async fn old_key(
    up: &mut MySqlConnection,
    table: &Table,
    row: &crate::cdcpb::event::Row,
) -> Result<Vec<String>> {
    ensure!(
        !table.integer && !table.common && table.matches_key(&row.key) && row.key.len() == 19,
        "invalid hidden row handle"
    );
    let handle = (u64::from_be_bytes(row.key[11..].try_into()?) ^ (1 << 63)) as i64;
    let physical = (u64::from_be_bytes(row.key[1..9].try_into()?) ^ (1 << 63)) as i64;
    let partition = if table.partition.is_some() {
        let schema: serde_json::Value = serde_json::from_str(&table.fingerprint)?;
        let name = schema["partition"]["definitions"]
            .as_array()
            .context("missing partitions")?
            .iter()
            .find(|p| p["id"].as_i64() == Some(physical))
            .context("missing old physical partition")?["name"]["O"]
            .as_str()
            .context("missing partition name")?;
        format!(" PARTITION({})", quote(name))
    } else {
        String::new()
    };
    sqlx::query("SET SESSION tidb_snapshot=?")
        .bind((row.commit_ts - 1).to_string())
        .execute(&mut *up)
        .await?;
    let fields = table
        .columns
        .iter()
        .enumerate()
        .map(|(i, c)| {
            if table.keys.iter().any(|(key, _)| *key == i) {
                expression(c)
            } else {
                "NULL".into()
            }
        })
        .collect::<Vec<_>>()
        .join(",");
    let source = sqlx::query(&format!(
        "SELECT {fields} FROM {}{partition} WHERE _tidb_rowid={handle}",
        table.qualified
    ))
    .fetch_one(&mut *up)
    .await
    .context("read virtual key preimage at commit_ts-1")?;
    table.key_literals(&values(&source, table, false)?)
}

#[derive(serde::Serialize, serde::Deserialize)]
struct PartitionCursor {
    partition: usize,
    key: Option<String>,
}

pub async fn run(
    pd: &mut Pd,
    control: &mut crate::worker::Control,
    down: &mut MySqlConnection,
    table: &Table,
    feed: &str,
    checkpoint: u64,
    batch_size: usize,
) -> Result<()> {
    let state = sqlx::query("SELECT ts,last_key,CAST(done AS UNSIGNED) AS done,rows_copied FROM tidb_cdc.snapshots WHERE feed=?")
        .bind(feed).fetch_optional(&mut *down).await?;
    // Older feeds have an existing incremental baseline, not a new snapshot.
    let Some(state) = state else {
        return Ok(());
    };
    if state.try_get::<u64, _>("done")? != 0 {
        return Ok(());
    }
    if control.recovery.deferred(table, checkpoint) {
        sqlx::query("UPDATE tidb_cdc.snapshots SET done=1 WHERE feed=?")
            .bind(feed)
            .execute(down)
            .await?;
        return Ok(());
    }
    let ts: u64 = state.try_get("ts")?;
    ensure!(
        ts == checkpoint && table.present(),
        "snapshot/checkpoint state mismatch"
    );
    let mut cursor: Option<String> = state.try_get("last_key")?;
    let mut copied: u64 = state.try_get("rows_copied")?;
    if control.mq.as_ref().is_some_and(|mq| mq.snapshot_row_keys())
        || record_keys::Cursor::is_record_cursor(cursor.as_deref())?
    {
        return Box::pin(record_keys::run(
            pd, control, down, table, feed, ts, cursor, copied, batch_size,
        ))
        .await;
    }
    let wire = control.mq.is_some();
    let partitioned = wire || table.keyless();
    let schema: serde_json::Value = serde_json::from_str(&table.fingerprint)?;
    let partitions = schema["partition"]["definitions"]
        .as_array()
        .map(|p| {
            p.iter()
                .map(|p| {
                    Ok((
                        p["name"]["O"]
                            .as_str()
                            .context("missing partition name")?
                            .to_string(),
                        p["id"].as_i64().context("missing partition ID")?,
                    ))
                })
                .collect::<Result<Vec<_>>>()
        })
        .transpose()?
        .unwrap_or_default();
    let mut part = if partitioned {
        cursor
            .as_ref()
            .map(|c| serde_json::from_str::<PartitionCursor>(c))
            .transpose()?
            .map_or(0, |c| c.partition)
    } else {
        0
    };
    if partitioned {
        ensure!(
            part < partitions.len().max(1),
            "snapshot partition cursor out of bounds"
        );
    }
    if !wire {
        if ddl::table_engine(down, table.target_db(), table.target_name())
            .await?
            .is_none()
        {
            if cursor.is_some() {
                return Err(Fatal("snapshot target is missing after cursor advanced; refusing to skip previously copied rows".into()).into());
            }
            crate::schema_ddl::bootstrap_table(
                down,
                pd.clone(),
                ts,
                table,
                control.authority.as_ref(),
            )
            .await?;
            let mode: String = sqlx::query_scalar("SELECT @@SESSION.sql_mode")
                .fetch_one(&mut *down)
                .await?;
            let create = table.create_sql(if mode.contains("NO_BACKSLASH_ESCAPES") {
                1 << 20
            } else {
                0
            })?;
            let create = crate::vector::project(down, &create).await?;
            down.execute(crate::worker::ddl_sql(feed, &create).as_str())
                .await
                .map_err(|error| -> anyhow::Error {
                    // Native IsRetryableDDLError excludes MySQL ErrParse.
                    // An unsupported VECTOR definition cannot heal by retrying
                    // the same snapshot CREATE against the same SQL target.
                    let syntax = error
                        .as_database_error()
                        .and_then(|e| e.try_downcast_ref::<sqlx::mysql::MySqlDatabaseError>())
                        .is_some_and(|e| e.number() == 1064);
                    if syntax {
                        Fatal(format!(
                            "snapshot CREATE TABLE failed: {error}; query={create}"
                        ))
                        .into()
                    } else {
                        error.into()
                    }
                })?;
        }
        ddl::validate(down, table)
            .await
            .map_err(|e| Fatal(format!("snapshot target schema: {e:#}")))?;
        if cursor.is_none() {
            let existing = sqlx::query(&format!(
                "SELECT 1 FROM {} LIMIT 1",
                table.target_qualified()
            ))
            .fetch_optional(&mut *down)
            .await?;
            if existing.is_some() {
                return Err(Fatal("a new full snapshot requires an empty target; use SNAPSHOT=0 for a preloaded baseline when creating the feed".into()).into());
            }
        }
    }
    let mut up = control
        .connect_upstream()
        .await
        .context("connect snapshot source")?;
    crate::configure_session(&mut up).await?;
    sqlx::query("SET SESSION tidb_snapshot=?")
        .bind(ts.to_string())
        .execute(&mut up)
        .await?;
    let fields = scan_fields(table, wire, !wire);
    let names = table.key_names();
    log::info!(
        "snapshot start table={} ts={ts} copied={copied} resumed={}",
        table.qualified,
        cursor.is_some()
    );
    let mut fetch_limit = batch_size;
    loop {
        if control.stopped() {
            return Ok(());
        }
        pd.protect(feed, ts).await?;
        let started = std::time::Instant::now();
        let key_cursor = if partitioned {
            cursor
                .as_ref()
                .map(|c| serde_json::from_str::<PartitionCursor>(c))
                .transpose()?
                .and_then(|c| c.key)
        } else {
            cursor.clone()
        };
        let partition_clause = if partitioned && !partitions.is_empty() {
            format!(" PARTITION({})", quote(&partitions[part].0))
        } else {
            String::new()
        };
        let predicate = if let Some(last) = &key_cursor {
            format!(
                " WHERE ({names})>({})",
                table.key_tuple(&table.cursor(last)?)?
            )
        } else {
            String::new()
        };
        let statement = format!(
            "SELECT {fields} FROM {}{partition_clause}{predicate} ORDER BY {} LIMIT {fetch_limit}",
            table.qualified, names
        );
        let mut scan = sqlx::query(&statement).fetch(&mut up);
        let mut rows = Vec::new();
        let mut raw = Vec::new();
        let mut bytes = 0;
        let mut exhausted = false;
        loop {
            let Some(row) = scan.next().await else {
                exhausted = true;
                break;
            };
            let row = row?;
            let literals = values(&row, table, wire)?;
            let cost = literals.iter().map(String::len).sum::<usize>()
                + if wire {
                    0
                } else {
                    crate::audit::row_bytes(
                        table,
                        &row,
                        table.columns.len() + usize::from(table.keyless()),
                    )?
                };
            if !rows.is_empty() && bytes + cost > control.sorter.batch_bytes() {
                break;
            }
            bytes += cost;
            raw.push(literals);
            rows.push(row);
            if bytes >= control.sorter.batch_bytes() || rows.len() >= fetch_limit {
                break;
            }
        }
        drop(scan);
        if !exhausted {
            fetch_limit = next_fetch_limit(
                fetch_limit,
                batch_size,
                rows.len(),
                bytes,
                control.sorter.batch_bytes(),
            );
        }
        control.stats.batch(rows.len(), bytes);
        let partition_done = exhausted && rows.len() < batch_size;
        let done = partition_done && (!partitioned || part + 1 >= partitions.len());
        let mut wire_rows = Vec::new();
        let mut converted = Vec::with_capacity(rows.len());
        let mut audits = Vec::new();
        let mut accepted = Vec::new();
        let page = typed_page(&mut up, table, &rows, raw, wire, &partition_clause, None).await?;
        for (row, (literals, wire_values)) in rows.iter().zip(page) {
            let keep = if control.event_filter.spec.event_filters.is_empty() {
                true
            } else {
                let from = row_source(table, row, &literals, &partition_clause, None)?;
                !control.event_filter.snapshot(&mut up, table, &from).await?
            };
            accepted.push(keep);
            if !wire {
                if let Some(values) = crate::audit::from_snapshot(
                    &mut up,
                    table,
                    row,
                    &literals,
                    &partition_clause,
                    None,
                )
                .await?
                {
                    audits.push(values);
                }
            }
            if wire {
                wire_rows.push(wire_values);
            }
            converted.push(literals);
        }
        let next = rows
            .last()
            .zip(converted.last())
            .map(|(row, values)| scan_cursor(table, row, values))
            .transpose()?
            .or_else(|| key_cursor.clone());
        let rows = converted
            .into_iter()
            .zip(&accepted)
            .filter(|(_, keep)| **keep)
            .map(|(row, _)| row)
            .collect::<Vec<_>>();
        if wire {
            wire_rows = wire_rows
                .into_iter()
                .zip(&accepted)
                .filter(|(_, keep)| **keep)
                .map(|(row, _)| row)
                .collect();
        }
        if !audits.is_empty() {
            audits = audits
                .into_iter()
                .zip(&accepted)
                .filter(|(_, keep)| **keep)
                .map(|(row, _)| row)
                .collect();
        }
        let next = if partitioned {
            if partition_done && !done {
                serde_json::to_string(&PartitionCursor {
                    partition: part + 1,
                    key: None,
                })?
            } else {
                serde_json::to_string(&PartitionCursor {
                    partition: part,
                    key: next,
                })?
            }
        } else {
            next.unwrap_or_default()
        };
        let next = if next.is_empty() { None } else { Some(next) };
        let mut tx = down.begin().await?;
        let actual: u64 =
            sqlx::query_scalar("SELECT ts FROM tidb_cdc.checkpoints WHERE feed=? FOR UPDATE")
                .bind(feed)
                .fetch_one(&mut *tx)
                .await?;
        ensure!(
            actual == ts,
            "another process advanced the feed during snapshot"
        );
        let state = sqlx::query("SELECT last_key,CAST(done AS UNSIGNED) AS done FROM tidb_cdc.snapshots WHERE feed=? FOR UPDATE")
            .bind(feed).fetch_one(&mut *tx).await?;
        ensure!(
            state.try_get::<Option<String>, _>("last_key")? == cursor
                && state.try_get::<u64, _>("done")? == 0,
            "another process advanced the snapshot cursor"
        );
        if let Some(mq) = &control.mq {
            if cursor.is_none() {
                // Bootstrap precedes snapshot rows at S. Consumers commonly
                // flush DML <= a DDL's TSO before executing that DDL.
                ensure!(ts > 2, "invalid snapshot TSO");
                mq.ddl(
                    &[(table.db.clone(), table.name.clone())],
                    0,
                    ts - 2,
                    1,
                    &format!("CREATE DATABASE IF NOT EXISTS {}", quote(&table.db)),
                    &[table],
                )
                .await?;
                mq.ddl(
                    &[(table.db.clone(), table.name.clone())],
                    0,
                    ts - 1,
                    3,
                    &table.create_sql(0)?,
                    &[table],
                )
                .await?;
            }
            mq.snapshot_rows(table, ts, partitions.get(part).map(|p| p.1), &wire_rows)
                .await?;
            mq.flush_rows().await?;
        } else if !rows.is_empty() {
            let tuples = rows
                .iter()
                .map(|v| format!("({})", table.values_sql(v)))
                .collect::<Vec<_>>()
                .join(",");
            let written = (&mut *tx)
                .execute(format!("{} {tuples}", table.replace_prefix()).as_str())
                .await?;
            if (table.virtual_key() || !table.audit.is_empty())
                && written.rows_affected() != rows.len() as u64
            {
                return Err(
                    Fatal("computed virtual keys collided during the snapshot".into()).into(),
                );
            }
            for (i, values) in rows.iter().enumerate() {
                crate::audit::verify(&mut tx, table, values, audits.get(i)).await?;
            }
        }
        sqlx::query("UPDATE tidb_cdc.snapshots SET last_key=?,done=?,rows_copied=rows_copied+? WHERE feed=?")
            .bind(&next).bind(done).bind(rows.len() as u64).bind(feed).execute(&mut *tx).await?;
        tx.commit().await?;
        control.stats.telemetry.record(
            "snapshot",
            started.elapsed(),
            true,
            rows.len() as u64,
            bytes as u64,
        );
        cursor = next;
        if partitioned && partition_done && !done {
            part += 1;
        }
        copied += rows.len() as u64;
        log::info!("snapshot batch rows={} copied={copied} ts={ts}", rows.len());
        if done {
            log::info!(
                "snapshot complete table={} rows={copied} ts={ts}; CDC resumes from the same TSO",
                table.qualified
            );
            return Ok(());
        }
    }
}

fn next_fetch_limit(current: usize, max: usize, rows: usize, bytes: usize, budget: usize) -> usize {
    if rows < current || bytes >= budget {
        return rows.max(1);
    }
    // Grow after an inexpensive full page. The scan still enforces the byte
    // limit when the next page contains a wider row.
    let estimated = budget.saturating_mul(rows) / bytes.max(1);
    estimated.clamp(current, current.saturating_mul(2).min(max))
}

/// Read one partition of a fixed-TSO snapshot for a durable capture sink.
pub(crate) struct CaptureBatch {
    pub rows: Vec<(Vec<String>, Vec<serde_json::Value>)>,
    pub next: Option<String>,
    pub exhausted: bool,
    pub audits: Vec<crate::audit::Values>,
    pub sources: Vec<String>,
}
pub(crate) enum Position<'a> {
    Key(Option<&'a str>),
    Offset(u64),
}
pub(crate) async fn capture_batch(
    up: &mut MySqlConnection,
    table: &Table,
    partition: Option<&str>,
    position: Position<'_>,
    limit: usize,
    bytes: usize,
) -> Result<CaptureBatch> {
    let partition_clause = partition
        .map(|p| format!(" PARTITION({})", quote(p)))
        .unwrap_or_default();
    let names = table.key_names();
    let fields = scan_fields(table, true, true);
    let (cursor, offset) = match position {
        Position::Key(cursor) => (cursor, None),
        Position::Offset(offset) => (None, Some(offset)),
    };
    let predicate = cursor
        .map(|last| {
            Ok::<_, anyhow::Error>(format!(
                " WHERE ({names})>({})",
                table.key_tuple(&table.cursor(last)?)?
            ))
        })
        .transpose()?
        .unwrap_or_default();
    let suffix = offset.map(|n| format!(" OFFSET {n}")).unwrap_or_default();
    let sql = format!(
        "SELECT {fields} FROM {}{partition_clause}{predicate} ORDER BY {names} LIMIT {limit}{suffix}",
        table.qualified
    );
    let mut scan = sqlx::query(&sql).fetch(&mut *up);
    let mut source = Vec::new();
    let mut raw = Vec::new();
    let mut total = 0;
    let mut exhausted = false;
    loop {
        let Some(row) = scan.next().await else {
            exhausted = true;
            break;
        };
        let row = row?;
        let literals = values(&row, table, true)?;
        let cost = literals.iter().map(String::len).sum::<usize>()
            + crate::audit::row_bytes(
                table,
                &row,
                table.columns.len() + usize::from(table.keyless()),
            )?;
        if !source.is_empty() && total + cost > bytes {
            break;
        }
        total += cost;
        raw.push(literals);
        source.push(row);
        if total >= bytes || source.len() >= limit {
            break;
        }
    }
    drop(scan);
    let rows = typed_page(up, table, &source, raw, true, &partition_clause, offset).await?;
    let mut audits = Vec::new();
    let mut sources = Vec::new();
    for (i, (row, values)) in source.iter().zip(&rows).enumerate() {
        let row_clause = offset.map(|n| {
            format!(
                "{}{partition_clause} ORDER BY {names} LIMIT 1 OFFSET {}",
                table.qualified,
                n + i as u64
            )
        });
        if let Some(audit) = crate::audit::from_snapshot(
            up,
            table,
            row,
            &values.0,
            &partition_clause,
            row_clause.as_deref(),
        )
        .await?
        {
            audits.push(audit);
        }
        sources.push(row_source(
            table,
            row,
            &values.0,
            &partition_clause,
            row_clause.as_deref(),
        )?);
    }
    let next = source
        .last()
        .zip(rows.last())
        .map(|(row, (values, _))| scan_cursor(table, row, values))
        .transpose()?
        .or_else(|| cursor.map(str::to_owned));
    Ok(CaptureBatch {
        rows,
        next,
        exhausted,
        audits,
        sources,
    })
}

#[cfg(test)]
mod json_tests {
    use super::*;
    use serde_json::json;

    #[tokio::test]
    #[ignore = "requires SQL_PREDICATE_TEST_SOCKET pointing to an isolated MySQL or TiDB"]
    async fn snapshot_json_types_follow_each_row_across_page_boundaries() -> Result<()> {
        let options = sqlx::mysql::MySqlConnectOptions::new()
            .username("root")
            .socket(std::env::var("SQL_PREDICATE_TEST_SOCKET")?);
        let mut up = MySqlConnection::connect_with(&options).await?;
        let db = format!("snapshot_json_{}", uuid::Uuid::new_v4().simple());
        let table = Table::from_value(
            &json!({"id":120,"pk_is_handle":true,"cols":[
                {"id":1,"state":5,"name":{"O":"id","L":"id"},"type":{"Tp":3,"Flag":3}},
                {"id":2,"state":5,"name":{"O":"doc","L":"doc"},"type":{"Tp":245,"Flag":0}}
            ]}),
            &db,
            "docs",
        )?;
        up.execute(format!("CREATE DATABASE {db}").as_str()).await?;
        let result = async {
            up.execute(format!("CREATE TABLE {db}.docs(id INT PRIMARY KEY,doc JSON)").as_str())
                .await?;
            let data = (1..=256)
                .rev()
                .map(|i| {
                    let n = if i % 2 == 0 { "1e0" } else { "1" };
                    format!("({i}, JSON_OBJECT('n',{n},'s','item{i}'))")
                })
                .collect::<Vec<_>>()
                .join(",");
            up.execute(
                format!("INSERT INTO {db}.docs VALUES {data},(257,NULL),(258,'[]'),(259,'[1]')")
                    .as_str(),
            )
            .await?;
            let page =
                capture_batch(&mut up, &table, None, Position::Key(None), 256, 1 << 20).await?;
            ensure!(page.rows.len() == 256, "short snapshot");
            for (j, (values, fields)) in page.rows.iter().enumerate() {
                let i = j + 1;
                let doc: serde_json::Value = serde_json::from_str(fields[1].as_str().unwrap())?;
                ensure!(
                    doc["s"] == format!("item{i}") && doc["n"].is_f64() == (i % 2 == 0),
                    "row {i}: {doc}"
                );
                ensure!(
                    values[1].contains("1e0") == (i % 2 == 0),
                    "unexpected JSON literal {}",
                    values[1]
                );
            }
            let tail = capture_batch(
                &mut up,
                &table,
                None,
                Position::Key(page.next.as_deref()),
                10,
                1 << 20,
            )
            .await?;
            ensure!(
                tail.rows.len() == 3
                    && tail.rows[0].1[1].is_null()
                    && tail.rows[1].1[1] == "[]"
                    && tail.rows[2].1[1] == "[1]",
                "wrong JSON tail"
            );
            let offset =
                capture_batch(&mut up, &table, None, Position::Offset(255), 4, 1 << 20).await?;
            ensure!(
                offset.rows[0] == page.rows[255] && offset.rows[1..] == tail.rows,
                "offset scan mismatch"
            );
            // Interleaved path sets must not exchange type information. A wide
            // document also needs multiple projections for one row.
            let wide = serde_json::to_string(&vec![1; 257])?;
            up.execute(
                format!("INSERT INTO {db}.docs VALUES (260,'{wide}'),(261,'[1.5]')").as_str(),
            )
            .await?;
            let mixed = capture_batch(
                &mut up,
                &table,
                None,
                Position::Key(Some("258")),
                3,
                1 << 20,
            )
            .await?;
            ensure!(
                mixed.rows.len() == 3
                    && mixed.rows[0].1[1] == "[1]"
                    && mixed.rows[1].1[1] == wide
                    && mixed.rows[2].1[1] == "[1.5]",
                "mixed JSON types"
            );
            Ok::<_, anyhow::Error>(())
        }
        .await;
        up.execute(format!("DROP DATABASE {db}").as_str()).await?;
        result
    }
}

#[cfg(test)]
mod page_size_tests {
    use super::next_fetch_limit;

    #[test]
    fn wide_row_does_not_permanently_shrink_snapshot_pages() {
        let mut limit = next_fetch_limit(256, 256, 1, 2048, 1024);
        assert_eq!(limit, 1);
        for expected in [2, 4, 8, 16, 32, 64, 128, 256, 256] {
            limit = next_fetch_limit(limit, 256, limit, limit * 4, 1024);
            assert_eq!(limit, expected);
        }
        assert_eq!(next_fetch_limit(16, 256, 16, 1000, 1024), 16);
        assert_eq!(next_fetch_limit(16, 256, 4, 900, 1024), 4);
    }
}
