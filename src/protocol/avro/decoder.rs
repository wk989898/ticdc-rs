//! Registry-backed Avro consumption keeps decoded rows independent of input buffers.
use super::{Codec, Config, Datum, Registry, SchemaId};
use crate::open::decoder::SharedTables;
pub use crate::open::decoder::{Blocked, Column, MessageType, RowKind, Scalar};
use anyhow::{bail, ensure, Context, Result};
use serde::Serialize;
use serde_json::{json, Value};
use std::{collections::BTreeMap, sync::Arc};

mod command;
mod metadata;
pub(crate) use command::command;
#[cfg(test)]
#[path = "decoder/tests.rs"]
mod tests;
mod value;

pub struct Decoder {
    config: Config,
    index: usize,
    registry: Option<Arc<Registry>>,
    topic: String,
    limit: usize,
    key: Option<Vec<u8>>,
    value: Option<Vec<u8>>,
    tables: SharedTables,
}
pub struct DmlMessage {
    pub table_id: i64,
    pub schema: String,
    pub table: String,
    pub commit_ts: u64,
    pub kind: RowKind,
    key: BTreeMap<String, Datum>,
    values: BTreeMap<String, Datum>,
    codec: Arc<Codec>,
    tables: SharedTables,
}
pub struct DmlEvent {
    pub table_id: i64,
    pub schema: String,
    pub table: String,
    pub start_ts: u64,
    pub commit_ts: u64,
    pub kind: RowKind,
    pub columns: Option<Vec<Column>>,
    pub before: Option<Vec<Column>>,
    pub checksum: Option<Value>,
    metadata: metadata::Metadata,
}
impl DmlEvent {
    pub fn table_info(&self) -> &Value {
        &self.metadata.native
    }
    #[cfg(test)]
    pub fn pre_sqls(&self) -> &[String; 3] {
        &self.metadata.sql
    }
}
#[derive(Debug, Serialize)]
pub struct DdlEvent {
    pub schema: String,
    pub table: String,
    pub query: String,
    pub commit_ts: u64,
    pub action: u64,
    pub blocked: Option<Blocked>,
    pub extra_schema: String,
    pub extra_table: String,
}

impl Decoder {
    pub fn new(
        config: Config,
        index: usize,
        registry: Option<Arc<Registry>>,
        topic: String,
        limit: usize,
    ) -> Result<Self> {
        ensure!(limit > 0, "Avro message limit must be positive");
        config.validate()?;
        Ok(Self {
            config,
            index,
            registry,
            topic,
            limit,
            key: None,
            value: None,
            tables: SharedTables::default(),
        })
    }
    pub fn add_key_value(&mut self, key: Option<&[u8]>, value: Option<&[u8]>) -> Result<()> {
        ensure!(
            self.key.is_none() && self.value.is_none(),
            "Avro key/value is already set"
        );
        ensure!(
            key.map_or(0, <[u8]>::len)
                .saturating_add(value.map_or(0, <[u8]>::len))
                <= self.limit,
            "Avro message limit exceeded"
        );
        self.key = key.map(<[u8]>::to_vec);
        self.value = value.map(<[u8]>::to_vec);
        Ok(())
    }
    pub fn has_next(&self) -> Result<Option<MessageType>> {
        if self.key.is_some() {
            return Ok(Some(MessageType::Row));
        }
        let Some(bytes) = &self.value else {
            return Ok(None);
        };
        Ok(Some(match bytes.first().context("empty Avro value")? {
            0 => MessageType::Row,
            1 => MessageType::Ddl,
            2 => MessageType::Resolved,
            _ => bail!("invalid Avro message prefix"),
        }))
    }
    pub fn next_resolved(&mut self) -> Result<u64> {
        let bytes = self
            .value
            .as_ref()
            .context("Avro resolved value is not set")?;
        let ts = u64::from_be_bytes(
            bytes
                .get(1..9)
                .context("truncated Avro resolved marker")?
                .try_into()?,
        );
        self.value = None;
        Ok(ts)
    }
    pub fn next_ddl(&mut self) -> Result<DdlEvent> {
        let bytes = self.value.as_ref().context("Avro DDL value is not set")?;
        ensure!(bytes.first() == Some(&1), "invalid Avro DDL marker");
        let payload: Value = serde_json::from_slice(&bytes[1..])?;
        self.value = None;
        let schema = payload["schema"].as_str().unwrap_or_default().to_owned();
        let table = payload["table"].as_str().unwrap_or_default().to_owned();
        let query = payload["query"].as_str().unwrap_or_default().to_owned();
        let (action, statement) = crate::canal::decoder::action::parse_query(&query)?;
        let (blocked, old) = if self.index == 0 {
            let (blocked, old) = self
                .tables
                .lock()
                .map_err(|_| anyhow::anyhow!("Avro table state lock poisoned"))?
                .ddl(&schema, &table, action, &statement)?;
            (Some(blocked), old)
        } else {
            (None, None)
        };
        let (extra_schema, extra_table) = old.unwrap_or_default();
        Ok(DdlEvent {
            schema,
            table,
            query,
            commit_ts: payload["commitTs"].as_u64().unwrap_or(0),
            action,
            blocked,
            extra_schema,
            extra_table,
        })
    }
    async fn decode(&self, bytes: &[u8]) -> Result<(BTreeMap<String, Datum>, Arc<Codec>)> {
        let registry = self
            .registry
            .as_ref()
            .context("Avro schema registry is not provided")?;
        let glue = registry.registry_type() == "glue";
        if glue {
            ensure!(bytes.starts_with(&[3, 0]), "invalid Glue Avro header");
        } else {
            ensure!(
                bytes.first() == Some(&0),
                "invalid Confluent Avro magic byte"
            );
        }
        let (id, offset) = SchemaId::from_header(bytes, glue)?;
        let codec = registry.lookup(&self.topic, &id).await?;
        let (datum, _) = codec.decode(&bytes[offset..])?;
        let Datum::Record(values) = datum else {
            bail!("Avro record is not a map");
        };
        Ok((values, codec))
    }
    pub async fn next_dml(&mut self) -> Result<DmlMessage> {
        let key_bytes = self.key.take().unwrap_or_default();
        let (key, key_codec) = self.decode(&key_bytes).await?;
        let delete = self.value.as_ref().is_none_or(Vec::is_empty)
            || self.config.extension
                && self.config.watermark
                && self.value.as_ref().is_some_and(|b| b.first() == Some(&3));
        let (values, codec, ts) = if delete {
            let ts = if let Some(bytes) = self.value.as_ref().filter(|b| !b.is_empty()) {
                ensure!(bytes.len() == 9, "invalid Avro delete marker length");
                u64::from_be_bytes(bytes[1..].try_into()?)
            } else {
                0
            };
            self.value = None;
            (key.clone(), key_codec, ts)
        } else {
            let bytes = self.value.take().context("Avro DML value is not set")?;
            let (values, codec) = self.decode(&bytes).await?;
            let Some(Datum::Long(ts)) = values.get("_tidb_commit_ts") else {
                bail!("Avro commit timestamp is missing");
            };
            let ts = *ts as u64;
            (values, codec, ts)
        };
        let (schema, table) = metadata::names(codec.schema())?;
        let table_id = self
            .tables
            .lock()
            .map_err(|_| anyhow::anyhow!("Avro table state lock poisoned"))?
            .allocate(&schema, &table)?;
        Ok(DmlMessage {
            table_id,
            schema,
            table,
            commit_ts: ts,
            kind: if delete {
                RowKind::Delete
            } else {
                RowKind::Insert
            },
            key,
            values,
            codec,
            tables: self.tables.clone(),
        })
    }
}
impl DmlMessage {
    pub fn materialize(&self) -> Result<Option<DmlEvent>> {
        let metadata = metadata::Metadata::build(
            self.table_id,
            #[cfg(test)]
            &self.schema,
            &self.table,
            self.codec.schema(),
            &self.key,
        )?;
        let columns = value::columns(self.codec.schema(), &self.values, &self.key)?;
        self.tables
            .lock()
            .map_err(|_| anyhow::anyhow!("Avro table state lock poisoned"))?
            .track(&self.schema, &self.table)?;
        let mut checksum = None;
        if self.kind != RowKind::Delete {
            if let Some(Datum::String(expected)) = self
                .values
                .get("_tidb_row_level_checksum")
                .filter(|value| !matches!(value,Datum::String(s) if s.is_empty()))
            {
                let expected = expected.parse::<u64>()? as u32;
                let corrupted = matches!(
                    self.values.get("_tidb_corrupted"),
                    Some(Datum::Boolean(true))
                );
                checksum = Some(
                    json!({"current":expected,"previous":0,"corrupted":corrupted,"version":0}),
                );
                if expected != 0 && {
                    let mut checksum_metadata = metadata.native.clone();
                    // ParseTime keeps MaxFsp inside Time even though the
                    // synthetic FieldType.Decimal is zero.
                    for column in checksum_metadata["cols"]
                        .as_array_mut()
                        .into_iter()
                        .flatten()
                    {
                        if matches!(column["type"]["Tp"].as_u64(), Some(7 | 12)) {
                            column["type"]["Decimal"] = json!(6);
                        }
                    }
                    crate::simple::decoder::checksum_native(&columns, &checksum_metadata)?
                } != expected
                {
                    return Ok(None);
                }
            }
        }
        Ok(Some(DmlEvent {
            table_id: self.table_id,
            schema: self.schema.clone(),
            table: self.table.clone(),
            start_ts: self.commit_ts,
            commit_ts: self.commit_ts,
            kind: self.kind,
            columns: (self.kind != RowKind::Delete).then(|| columns.clone()),
            before: (self.kind == RowKind::Delete).then_some(columns),
            checksum,
            metadata,
        }))
    }
}
