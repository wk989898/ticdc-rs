//! Simple handle-key-only records query the two native snapshot timestamps.
use super::{counter, row_kind, schema::Schema, text, RowKind};
use anyhow::{ensure, Context, Result};
use base64::{engine::general_purpose::STANDARD, Engine};
use serde_json::{json, Map, Value};
use sqlx::{Column as _, Executor, MySqlPool, Row as _};
use tokio_stream::StreamExt;

pub struct Source {
    pool: MySqlPool,
    limit: usize,
}
impl Source {
    pub fn new(pool: MySqlPool, limit: usize) -> Result<Self> {
        ensure!(limit > 0, "invalid Simple snapshot read limit");
        Ok(Self { pool, limit })
    }
    pub(super) async fn assemble(&self, message: &Value, schema: &Schema) -> Result<Value> {
        let zone: String = self
            .pool
            .fetch_one("SELECT @@global.time_zone")
            .await?
            .try_get(0)?;
        let mut result = message.clone();
        result["handleKeyOnly"] = json!(false);
        result["claimCheckLocation"] = json!("");
        let kind = row_kind(message)?;
        let commit = counter(message, "commitTs");
        if kind != RowKind::Delete {
            result["data"] = self
                .read(message, commit, &message["data"], schema, &zone)
                .await?;
        }
        if kind != RowKind::Insert {
            result["old"] = self
                .read(
                    message,
                    commit.wrapping_sub(1),
                    &message["old"],
                    schema,
                    &zone,
                )
                .await?;
        }
        Ok(result)
    }
    async fn read(
        &self,
        message: &Value,
        ts: u64,
        conditions: &Value,
        schema: &Schema,
        zone: &str,
    ) -> Result<Value> {
        let conditions = conditions
            .as_object()
            .context("Simple snapshot key data is not a map")?;
        let display = |value: &Value| {
            if value.is_null() {
                "<nil>".to_owned()
            } else {
                value
                    .as_str()
                    .map(str::to_owned)
                    .unwrap_or_else(|| value.to_string())
            }
        };
        let query = format!(
            "select * from {}.{} where {}",
            text(message, "database"),
            text(message, "table"),
            conditions
                .iter()
                .map(|(name, value)| format!("{name} = {}", display(value)))
                .collect::<Vec<_>>()
                .join(" and ")
        );
        let mut connection = self.pool.acquire().await?;
        if let Err(error) = (&mut *connection)
            .execute(format!("set @@tidb_snapshot={ts}").as_str())
            .await
        {
            connection.abort();
            return Err(error.into());
        }
        let mut capture = connection.capture_result_metadata();
        let mut stream = (&mut *capture).fetch(query.as_str());
        let mut last = None;
        let mut error = None;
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
            for (index, _) in row.columns().iter().enumerate() {
                let bytes = row.try_get_unchecked::<Option<&[u8]>, _>(index)?;
                if let Some(bytes) = bytes {
                    consumed = consumed
                        .checked_add(bytes.len())
                        .context("Simple snapshot size overflow")?;
                }
                ensure!(
                    consumed <= self.limit,
                    "Simple snapshot read limit exceeded"
                );
                values.push(bytes.map(<[u8]>::to_vec));
            }
            last = Some(values);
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
            anyhow::bail!("Simple snapshot query returned no column metadata");
        };
        let values = last.unwrap_or_else(|| vec![None; columns.len()]);
        let mut data = Map::new();
        for (column, value) in columns.iter().zip(values) {
            let metadata = schema.native["cols"]
                .as_array()
                .and_then(|cols| cols.iter().find(|c| c["name"]["O"] == column.name()))
                .context("Simple snapshot column is absent from schema")?;
            let value = match value {
                None => Value::Null,
                Some(bytes) => {
                    let tp = metadata["type"]["Tp"]
                        .as_u64()
                        .context("Simple snapshot column type")?;
                    let flags = metadata["type"]["Flag"].as_u64().unwrap_or(0);
                    match tp {
                        16 => {
                            let significant = bytes
                                .iter()
                                .position(|b| *b != 0)
                                .map_or(&[][..], |at| &bytes[at..]);
                            ensure!(significant.len() <= 8, "Simple snapshot BIT overflow");
                            json!(significant
                                .iter()
                                .fold(0u64, |n, b| n << 8 | u64::from(*b))
                                .to_string())
                        }
                        7 => json!({"location":zone,"value":String::from_utf8_lossy(&bytes)}),
                        247 | 248 => {
                            let scalar = crate::storage::csv::decoder::value::scalar(
                                metadata,
                                Some(&bytes),
                                "base64",
                            )?;
                            let number = match scalar {
                                super::Scalar::Enum(n) | super::Scalar::Set(n) => n,
                                _ => unreachable!(),
                            };
                            json!(number.to_string())
                        }
                        10 | 11 | 12 | 225 | 245 => json!(String::from_utf8_lossy(&bytes)),
                        _ if flags & 128 != 0 => json!(STANDARD.encode(&bytes)),
                        _ => json!(String::from_utf8_lossy(&bytes)),
                    }
                }
            };
            data.insert(column.name().to_owned(), value);
        }
        Ok(Value::Object(data))
    }
}
