//! TiCDC CSV batch consumer with owned messages and lazy typed materialization.
use super::Config;
use crate::open::decoder::{RowKind, Scalar};
use anyhow::{bail, ensure, Context, Result};
#[cfg(test)]
include!("decoder/decoder_inline_tests.rs");
use base64::Engine;
use serde::Serialize;
use serde_json::Value;
use std::{io::BufRead, sync::Arc};
mod command;
mod json;
mod parser;
pub(crate) mod value;
pub(crate) use command::command;
#[cfg(test)]
#[path = "decoder/tests.rs"]
pub(crate) mod tests;

#[derive(Debug)]
pub(crate) struct DecodeFailed(pub String);
impl std::fmt::Display for DecodeFailed {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "CSV decode failed: {}", self.0)
    }
}
impl std::error::Error for DecodeFailed {}
fn failed(message: impl Into<String>) -> anyhow::Error {
    DecodeFailed(message.into()).into()
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize)]
pub(crate) struct Record {
    pub operation: String,
    pub table: String,
    pub schema: String,
    pub commit_ts: u64,
    pub columns: Vec<Option<Vec<u8>>>,
}
impl Record {
    pub(crate) fn decode(config: &Config, fields: Vec<Option<Vec<u8>>>) -> Result<Self> {
        ensure!(fields.len() >= 4, DecodeFailed("the csv row should have at least four columns(operation-type, table-name, schema-name, commit-ts)".into()));
        let text = |index: usize| -> Result<String> {
            Ok(std::str::from_utf8(fields[index].as_deref().unwrap_or_default())?.to_owned())
        };
        let operation = text(0)?;
        ensure!(
            matches!(operation.as_str(), "I" | "D" | "U"),
            DecodeFailed(format!("invalid operation type {operation}"))
        );
        let table = text(1)?;
        let schema = text(2)?;
        let commit_ts = if config.include_commit_ts {
            let original = text(3)?;
            value::commit(&original).with_context(|| {
                DecodeFailed(format!(
                    "the 4th column({original}) of csv row should be a valid commit-ts"
                ))
            })?
        } else {
            0
        };
        let start =
            3 + usize::from(config.include_commit_ts) + usize::from(config.output_old_value);
        // The original consumer skips, but does not validate, is-updated.
        let columns = fields.into_iter().skip(start).collect();
        Ok(Self {
            operation,
            table,
            schema,
            commit_ts,
            columns,
        })
    }
}
#[derive(Debug)]
struct Schema {
    id: i64,
    source_schema: String,
    source_table: String,
    value: Value,
}
#[derive(Clone, Debug)]
pub(crate) struct Message {
    pub table_id: i64,
    pub record: Record,
    schema: Arc<Schema>,
    config: Arc<Config>,
}
#[derive(Debug, Serialize)]
pub(crate) struct Column {
    pub id: i64,
    pub name: String,
    pub mysql_type: u64,
    pub flags: u64,
    #[serde(serialize_with = "json::scalar")]
    pub value: Scalar,
}

#[cfg(test)]
#[path = "decoder/json_tests.rs"]
mod json_tests;
#[derive(Debug, Serialize)]
pub(crate) struct Event {
    pub table_id: i64,
    pub physical_table_id: i64,
    pub start_ts: u64,
    pub commit_ts: u64,
    pub schema: String,
    pub table: String,
    pub kind: RowKind,
    pub columns: Vec<Column>,
    #[cfg(test)]
    #[serde(skip)]
    metadata: Arc<Schema>,
}
#[cfg(test)]
impl Event {
    pub(crate) fn table_info(&self) -> &Value {
        &self.metadata.value
    }
}
impl Message {
    pub(crate) fn materialize(&self) -> Result<Event> {
        let columns = self.schema.value["cols"]
            .as_array()
            .context("missing CSV table columns")?;
        ensure!(
            columns.len() == self.record.columns.len(),
            DecodeFailed(format!(
                "the column length of csv message {} doesn't equal to that of tableInfo {}",
                self.record.columns.len(),
                columns.len()
            ))
        );
        let mut values = Vec::with_capacity(columns.len());
        for (column, raw) in columns.iter().zip(&self.record.columns) {
            values.push(Column {
                id: column["id"].as_i64().context("missing CSV column ID")?,
                name: column["name"]["O"]
                    .as_str()
                    .context("missing CSV column name")?
                    .to_owned(),
                mysql_type: column["type"]["Tp"]
                    .as_u64()
                    .context("missing CSV column type")?,
                flags: column["type"]["Flag"].as_u64().unwrap_or(0),
                value: value::scalar(column, raw.as_deref(), &self.config.binary_encoding_method)
                    .with_context(|| {
                    DecodeFailed("convert CSV field to native MySQL value".into())
                })?,
            });
        }
        Ok(Event {
            table_id: self.table_id,
            physical_table_id: 0,
            start_ts: self.record.commit_ts,
            commit_ts: self.record.commit_ts,
            schema: self.schema.source_schema.clone(),
            table: self.schema.source_table.clone(),
            kind: if self.record.operation == "D" {
                RowKind::Delete
            } else {
                RowKind::Insert
            },
            columns: values,
            #[cfg(test)]
            metadata: self.schema.clone(),
        })
    }
}

pub(crate) struct Decoder<R> {
    parser: parser::Parser<R>,
    config: Arc<Config>,
    schema: Arc<Schema>,
    current: Record,
    closed: bool,
}
impl<R: BufRead> Decoder<R> {
    pub(crate) fn new(
        config: Config,
        table_info: Value,
        source_schema: &str,
        input: R,
        terminator: &str,
        limit: usize,
    ) -> Result<Self> {
        let id = table_info["id"].as_i64().context("missing CSV table ID")?;
        let source_table = table_info["name"]["O"]
            .as_str()
            .context("missing CSV table name")?
            .to_owned();
        let columns = table_info["cols"]
            .as_array()
            .context("missing CSV table columns")?;
        let mut parser =
            parser::Parser::new(input, &config.delimiter, &config.quote, terminator, limit)?;
        if config.output_field_header {
            let header = parser
                .record_fields(None)?
                .context("CSV header is missing")?;
            ensure!(
                header.len() >= columns.len(),
                DecodeFailed("CSV header has fewer names than table columns".into())
            );
            for (field, column) in header[header.len() - columns.len()..].iter().zip(columns) {
                let actual = crate::filter::go_lowercase(std::str::from_utf8(
                    field.as_deref().context("null CSV header")?,
                )?);
                let original = column["name"]["O"]
                    .as_str()
                    .context("missing CSV column name")?;
                let expected = column["name"]["L"]
                    .as_str()
                    .map(str::to_owned)
                    .unwrap_or_else(|| crate::filter::go_lowercase(original).into_owned());
                ensure!(
                    actual == expected,
                    DecodeFailed("check column name order failed".into())
                );
            }
        }
        Ok(Self {
            parser,
            config: Arc::new(config),
            schema: Arc::new(Schema {
                id,
                source_schema: source_schema.to_owned(),
                source_table,
                value: table_info,
            }),
            current: Record {
                operation: "I".into(),
                ..Default::default()
            },
            closed: false,
        })
    }
    /// Like the original CSV HasNext, each call advances a record. It is not a
    /// cached peek. A previously returned owned message stays valid.
    pub(crate) fn has_next(&mut self) -> Result<bool> {
        if self.closed {
            return Ok(false);
        }
        let fields = match self.parser.record_fields(Some(self.config.null.as_bytes())) {
            Ok(fields) => fields,
            Err(error) => {
                self.closed = true;
                return Err(error);
            }
        };
        let Some(fields) = fields else {
            self.closed = true;
            return Ok(false);
        };
        self.current = match Record::decode(&self.config, fields) {
            Ok(row) => row,
            Err(error) => {
                self.closed = true;
                return Err(error);
            }
        };
        Ok(true)
    }
    pub(crate) fn next_message(&self) -> Result<Message> {
        ensure!(
            !self.closed,
            DecodeFailed("batch decoder is closed, cannot fetch the next DML event".into())
        );
        Ok(Message {
            table_id: self.schema.id,
            record: self.current.clone(),
            schema: self.schema.clone(),
            config: self.config.clone(),
        })
    }
}

#[cfg(test)]
#[path = "decoder/scalar_boundary_tests.rs"]
mod scalar_boundary_tests;

#[cfg(test)]
#[path = "decoder/decimal_boundary_tests.rs"]
mod decimal_boundary_tests;

#[cfg(test)]
#[path = "decoder/float_boundary_tests.rs"]
mod float_boundary_tests;

#[cfg(test)]
#[path = "decoder/temporal_boundary_tests.rs"]
mod temporal_boundary_tests;
