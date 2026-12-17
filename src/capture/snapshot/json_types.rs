//! Snapshot JSON text loses the distinction between e.g. INTEGER and DOUBLE.
//! Probe matching paths together, retaining a separate type list for each row.
use super::{json, quote, scan_cursor, MySqlConnection, MySqlRow, Row, Table};
use anyhow::{ensure, Context, Result};
use serde_json::Value;
use std::collections::HashMap;

const MAX_ROWS: usize = 256;
const MAX_PATHS: usize = 256;
const MAX_KEY_BYTES: usize = 256 * 1024;
type SnapshotRow = (Vec<String>, Vec<Value>);

struct Scan<'a> {
    table: &'a Table,
    rows: &'a [MySqlRow],
    partition: &'a str,
    offset: Option<u64>,
}

impl Scan<'_> {
    // The unique ordering and fixed snapshot must match the page scan, including
    // for non-adjacent rows in a group. Bound the SQL even for wide composite keys.
    fn source(&self, page: &[SnapshotRow], indices: &[usize]) -> Result<(String, usize)> {
        let names = self.table.key_names();
        let source = format!("{}{}", self.table.qualified, self.partition);
        if let Some(start) = self.offset {
            // Offset scans need not have a stable tuple for an IN lookup.
            let offset = start + indices[0] as u64;
            return Ok((
                format!("{source} ORDER BY {names} LIMIT 1 OFFSET {offset}"),
                1,
            ));
        }
        let mut keys = String::new();
        let mut count = 0;
        for &index in indices {
            let values = &page[index].0;
            let tuple = if self.table.keyless() {
                scan_cursor(self.table, &self.rows[index], values)?
            } else {
                self.table.key_tuple(&self.table.key_literals(values)?)?
            };
            if count > 0 {
                if keys.len() + tuple.len() + 3 > MAX_KEY_BYTES {
                    break;
                }
                keys.push(',');
            }
            keys.push('(');
            keys.push_str(&tuple);
            keys.push(')');
            count += 1;
        }
        Ok((
            format!("{source} WHERE ({names}) IN ({keys}) ORDER BY {names}"),
            count,
        ))
    }
}

async fn probe(
    up: &mut MySqlConnection,
    column: &str,
    paths: &[String],
    from: &str,
    count: usize,
) -> Result<Vec<Vec<String>>> {
    let mut types = vec![Vec::new(); count];
    for chunk in paths.chunks(MAX_PATHS) {
        let expressions = chunk
            .iter()
            .map(|path| {
                format!(
                    "CAST(JSON_TYPE(JSON_EXTRACT({},{})) AS CHAR CHARACTER SET utf8mb4)",
                    quote(column),
                    json::utf8(path)
                )
            })
            .collect::<Vec<_>>()
            .join(",");
        let rows = sqlx::query(&format!("SELECT {expressions} FROM {from}"))
            .fetch_all(&mut *up)
            .await?;
        ensure!(rows.len() == count, "snapshot JSON row count changed");
        for (types, row) in types.iter_mut().zip(rows) {
            for j in 0..chunk.len() {
                types.push(
                    row.try_get::<Option<String>, _>(j)?
                        .context("missing snapshot JSON path")?,
                );
            }
        }
    }
    Ok(types)
}

pub(super) async fn typed_page(
    up: &mut MySqlConnection,
    table: &Table,
    rows: &[MySqlRow],
    literals: Vec<Vec<String>>,
    wire: bool,
    partition: &str,
    offset: Option<u64>,
) -> Result<Vec<SnapshotRow>> {
    let mut page = literals
        .into_iter()
        .map(|values| {
            let mut fields = Vec::new();
            if wire {
                for (col, value) in table.columns.iter().zip(&values) {
                    fields.push(if col.virtual_generated() || col.tp == 245 {
                        Value::Null
                    } else {
                        col.wire_literal(value)?
                    });
                }
            }
            Ok((values, fields))
        })
        .collect::<Result<Vec<_>>>()?;
    let scan = Scan {
        table,
        rows,
        partition,
        offset,
    };
    for (i, col) in table.columns.iter().enumerate() {
        if col.tp != 245 || !table.read_value(i, wire) {
            continue;
        }
        for (chunk, batch) in rows.chunks(MAX_ROWS).enumerate() {
            let mut groups = HashMap::<Vec<String>, Vec<usize>>::new();
            for (j, row) in batch.iter().enumerate() {
                if let Some(text) = row.try_get::<Option<&str>, _>(i)? {
                    groups
                        .entry(json::scalar_paths(text)?)
                        .or_default()
                        .push(chunk * MAX_ROWS + j);
                }
            }
            for (paths, indices) in groups {
                // Cap retained type strings as well as the width of each SELECT.
                let limit = (MAX_ROWS * MAX_PATHS / paths.len().max(1)).max(1);
                let mut remaining = indices.as_slice();
                while !remaining.is_empty() {
                    let (from, count) = if paths.is_empty() {
                        (String::new(), remaining.len())
                    } else {
                        scan.source(&page, &remaining[..remaining.len().min(limit)])?
                    };
                    let types = probe(up, &col.name, &paths, &from, count).await?;
                    for (&index, types) in remaining.iter().zip(types) {
                        let text = rows[index].try_get::<&str, _>(i)?;
                        let (values, fields) = &mut page[index];
                        if wire && !col.virtual_generated() {
                            fields[i] = Value::String(json::snapshot_text(text, &types)?);
                        }
                        values[i] = json::snapshot_sql(text, &types)?;
                    }
                    remaining = &remaining[count..];
                }
            }
        }
    }
    Ok(page)
}
