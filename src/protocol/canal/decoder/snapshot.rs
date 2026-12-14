//! Snapshot reads follow the pinned common.MustSnapshotQuery and buildData paths.
use super::{
    data::{Cell, Data},
    wire,
};
use anyhow::{ensure, Context, Result};
use serde_json::Value;
use sqlx::{Column as _, Executor, MySqlPool, Row as _};
use std::collections::BTreeMap;
use tokio_stream::StreamExt;

pub struct Source {
    pool: MySqlPool,
    limit: usize,
}
pub(super) struct Resolved {
    pub message: wire::Message,
    pub data: Data,
    pub old: Data,
}

impl Source {
    /// The pool is used for upstream snapshot reads and retains the native
    /// tidb_snapshot session behavior when its connection returns to the pool.
    /// `limit` bounds total value bytes scanned in each snapshot query.
    pub fn new(pool: MySqlPool, limit: usize) -> Result<Self> {
        ensure!(limit > 0, "invalid Canal snapshot read limit");
        Ok(Self { pool, limit })
    }

    pub(super) async fn assemble(&self, message: &wire::Message) -> Result<Resolved> {
        ensure!(message.base_initialized, "Canal JSON base message is null");
        let ts = message.commit_ts()?;
        let keys = message.primary_keys.as_deref().unwrap_or_default();
        let mut conditions = BTreeMap::new();
        // Go only evaluates getData inside the primary-key loop. In particular,
        // an empty row array is unused when no condition keys exist.
        if !keys.is_empty() {
            let current = wire::first(&message.data)?;
            for name in keys {
                conditions.insert(
                    name.clone(),
                    current.get(name).cloned().unwrap_or(wire::InputValue::Null),
                );
            }
        }
        let mut result = Resolved {
            message: wire::Message {
                base_initialized: true,
                schema: message.schema.clone(),
                table: message.table.clone(),
                primary_keys: message.primary_keys.clone(),
                event_type: message.event_type.clone(),
                extension: Some(wire::Extension {
                    commit_ts: ts,
                    ..Default::default()
                }),
                ..Default::default()
            },
            data: Data::new(),
            old: Data::new(),
        };
        // Unknown inner kinds do not issue a query. They still reach normal
        // schema construction, whose state survives the later kind rejection.
        if !matches!(message.event_type.as_str(), "INSERT" | "UPDATE" | "DELETE") {
            return Ok(result);
        }
        let query = condition_query(&message.schema, &message.table, &conditions)?;
        let (data, mysql_types) = self
            .read(
                if message.event_type == "DELETE" {
                    ts.wrapping_sub(1)
                } else {
                    ts
                },
                &query,
            )
            .await?;
        result.data = data;
        result.message.mysql_types = Some(mysql_types);
        if message.event_type == "UPDATE" {
            result.old = self.read(ts.wrapping_sub(1), &query).await?.0;
        }
        Ok(result)
    }

    async fn read(&self, ts: u64, query: &str) -> Result<(Data, BTreeMap<String, String>)> {
        let mut connection = self.pool.acquire().await?;
        if let Err(error) = (&mut *connection)
            .execute(format!("set @@tidb_snapshot={ts}").as_str())
            .await
        {
            connection.abort();
            return Err(error.into());
        }
        let mut capture = connection.capture_result_metadata();
        let mut stream = (&mut *capture).fetch(query);
        let mut last = None;
        let mut error = None;
        let mut stopped = false;
        let mut consumed = 0usize;
        while let Some(row) = stream.next().await {
            let row = match row {
                Ok(row) => row,
                Err(e) => {
                    error = Some(e);
                    break;
                }
            };
            let mut values = Vec::with_capacity(row.len());
            for (index, column) in row.columns().iter().enumerate() {
                let bytes = row.try_get_unchecked::<Option<&[u8]>, _>(index)?;
                let value = if let Some(bytes) = bytes {
                    consumed = consumed
                        .checked_add(bytes.len())
                        .context("Canal snapshot size overflow")?;
                    ensure!(consumed <= self.limit, "Canal snapshot read limit exceeded");
                    if stopped {
                        None
                    } else {
                        match normalize_driver(
                            column
                                .protocol_type()
                                .context("missing MySQL protocol metadata")?,
                            bytes,
                        ) {
                            Ok(value) => Some(value),
                            Err(_) => {
                                stopped = true;
                                None
                            }
                        }
                    }
                } else {
                    None
                };
                if !stopped {
                    values.push(value);
                }
            }
            if !stopped {
                last = Some(values);
            }
        }
        drop(stream);
        let columns = capture.result_columns().map(<[_]>::to_vec);
        if error.is_some() {
            capture.abort();
        }
        let Some(columns) = columns else {
            if let Some(error) = error {
                return Err(error.into());
            }
            anyhow::bail!("Canal snapshot query returned no column metadata")
        };
        // The pinned Go helper does not check Rows.Err after Next stops. A
        // driver conversion error therefore leaves the previous whole row.
        let values = last.unwrap_or_else(|| vec![None; columns.len()]);
        let mut data = Data::new();
        let mut types = BTreeMap::new();
        for (column, bytes) in columns.iter().zip(values) {
            let mut mysql_type = database_type(
                column
                    .protocol_type()
                    .context("missing MySQL protocol metadata")?,
            )
            .to_ascii_lowercase();
            if mysql_type.starts_with("enum") || mysql_type.starts_with("set") {
                mysql_type = "varchar".into();
            }
            let value = match bytes {
                None => Cell::Json(Value::Null),
                Some(bytes) if mysql_type.contains("binary") || mysql_type.contains("blob") => {
                    Cell::Latin1(bytes)
                }
                Some(bytes)
                    if mysql_type.contains("bit")
                        && !mysql_type.contains("binary")
                        && !mysql_type.contains("blob") =>
                {
                    let bytes = bytes
                        .iter()
                        .position(|b| *b != 0)
                        .map(|at| &bytes[at..])
                        .unwrap_or(&[]);
                    ensure!(bytes.len() <= 8, "invalid snapshot bit value");
                    let value = bytes
                        .iter()
                        .fold(0u64, |value, b| value << 8 | u64::from(*b));
                    Cell::Json(Value::String(value.to_string()))
                }
                Some(bytes) => Cell::Text(bytes),
            };
            data.insert(column.name().to_owned(), value);
            types.insert(column.name().to_owned(), mysql_type);
        }
        Ok((data, types))
    }
}

fn normalize_driver((tp, flags, _): (u8, u16, u16), bytes: &[u8]) -> Result<Vec<u8>> {
    let text = || std::str::from_utf8(bytes);
    let text = match tp {
        1 | 2 | 3 | 9 | 13 => text()?.parse::<i64>()?.to_string(),
        8 if flags & 32 != 0 => crate::storage::csv::decoder::value::commit(text()?)?.to_string(),
        8 => text()?.parse::<i64>()?.to_string(),
        4 | 5 => {
            let bits = crate::storage::csv::decoder::value::parse_float(text()?, tp == 4)?;
            let text = if tp == 4 {
                f32::from_bits(bits as u32).to_string()
            } else {
                f64::from_bits(bits).to_string()
            };
            general_float(&text)
        }
        _ => return Ok(bytes.to_vec()),
    };
    Ok(text.into_bytes())
}

// fmt's shortest %v uses FormatFloat('g', -1, width): scientific notation
// below exponent -4 or from exponent 6, with a signed two-digit exponent.
fn general_float(text: &str) -> String {
    match text {
        "inf" => return "+Inf".into(),
        "-inf" => return "-Inf".into(),
        "NaN" => return "NaN".into(),
        _ => {}
    }
    let (sign, body) = text
        .strip_prefix('-')
        .map_or(("", text), |body| ("-", body));
    let dot = body.find('.').unwrap_or(body.len());
    let digits: Vec<_> = body.bytes().filter(|b| *b != b'.').collect();
    let Some(first) = digits.iter().position(|b| *b != b'0') else {
        return text.into();
    };
    let exponent = dot as i32 - first as i32 - 1;
    if (-4..6).contains(&exponent) {
        return text.into();
    }
    let mut significant = digits[first..].to_vec();
    while significant.last() == Some(&b'0') {
        significant.pop();
    }
    let mut out = String::from(sign);
    out.push(char::from(significant[0]));
    if significant.len() > 1 {
        out.push('.');
        out.push_str(std::str::from_utf8(&significant[1..]).unwrap());
    }
    out.push('e');
    out.push(if exponent < 0 { '-' } else { '+' });
    out.push_str(&format!("{:02}", exponent.abs()));
    out
}

fn database_type((tp, flags, charset): (u8, u16, u16)) -> String {
    // go-sql-driver/mysql retains only the low byte of the wire collation.
    let binary = (charset as u8) == 63;
    let text = match tp {
        0 | 246 => "DECIMAL",
        1 => "TINYINT",
        2 => "SMALLINT",
        3 => "INT",
        4 => "FLOAT",
        5 => "DOUBLE",
        6 => "NULL",
        7 => "TIMESTAMP",
        8 => "BIGINT",
        9 => "MEDIUMINT",
        10 | 14 => "DATE",
        11 => "TIME",
        12 => "DATETIME",
        13 => "YEAR",
        16 => "BIT",
        242 => "VECTOR",
        245 => "JSON",
        247 => "ENUM",
        248 => "SET",
        255 => "GEOMETRY",
        254 if flags & 256 != 0 => "ENUM",
        254 if flags & 2048 != 0 => "SET",
        254 if binary => "BINARY",
        254 => "CHAR",
        15 | 253 if binary => "VARBINARY",
        15 | 253 => "VARCHAR",
        249 if binary => "TINYBLOB",
        249 => "TINYTEXT",
        250 if binary => "MEDIUMBLOB",
        250 => "MEDIUMTEXT",
        251 if binary => "LONGBLOB",
        251 => "LONGTEXT",
        252 if binary => "BLOB",
        252 => "TEXT",
        _ => "",
    };
    if flags & 32 != 0 && matches!(tp, 1 | 2 | 3 | 8 | 9) {
        format!("UNSIGNED {text}")
    } else {
        text.into()
    }
}

pub(super) fn condition_query(
    schema: &str,
    table: &str,
    conditions: &BTreeMap<String, wire::InputValue>,
) -> Result<String> {
    let values = conditions
        .iter()
        .map(|(key, value)| {
            Ok(format!(
                "{key} = {}",
                value.display(|v| general_float(&v.to_string()))?
            ))
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(format!(
        "select * from {schema}.{table} where {}",
        values.join(" and ")
    ))
}

#[cfg(test)]
#[path = "snapshot/tests.rs"]
pub(super) mod tests;
