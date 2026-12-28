//! Sink diagnostics retain native values independently of the wire projection.
use super::Message;
use crate::codec::{Column, Table};
use anyhow::{ensure, Context, Result};
use base64::{engine::general_purpose::STANDARD, Engine};
use serde::{Serialize, Serializer};

#[derive(Clone, Debug, PartialEq)]
pub enum LogValue {
    Null,
    Int(i64),
    Uint(u64),
    Float32(f32),
    Float64(f64),
    Text(String),
    Bytes(Vec<u8>),
}

impl Serialize for LogValue {
    fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        match self {
            Self::Null => serializer.serialize_none(),
            Self::Int(value) => serializer.serialize_i64(*value),
            Self::Uint(value) => serializer.serialize_u64(*value),
            Self::Float32(value) => serializer.serialize_f32(*value),
            Self::Float64(value) => serializer.serialize_f64(*value),
            Self::Text(value) => serializer.serialize_str(value),
            Self::Bytes(value) => serializer.serialize_str(&STANDARD.encode(value)),
        }
    }
}

impl LogValue {
    fn column(column: &Column, value: &impl crate::codec::WireCell) -> Result<Self> {
        if value.is_null() {
            return Ok(Self::Null);
        }
        Ok(match column.tp {
            1 | 2 | 3 | 8 | 9 | 13 if column.flag & 32 == 0 => {
                Self::Int(value.signed().context("invalid signed diagnostic value")?)
            }
            1 | 2 | 3 | 8 | 9 | 13 | 16 | 247 | 248 => Self::Uint(
                value
                    .unsigned()
                    .context("invalid unsigned diagnostic value")?,
            ),
            4 => {
                let value = value.float().context("invalid FLOAT diagnostic value")? as f32;
                Self::Float32(if value.is_finite() { value } else { 0.0 })
            }
            5 => {
                let value = value.float().context("invalid DOUBLE diagnostic value")?;
                Self::Float64(if value.is_finite() { value } else { 0.0 })
            }
            15 | 249..=254 => {
                let bytes = if let Some(raw) = value.raw_bytes() {
                    raw.to_vec()
                } else {
                    let text = value.text().context("invalid byte diagnostic value")?;
                    if matches!(column.tp, 249..=252) {
                        STANDARD.decode(text)?
                    } else if column.flag & 128 != 0 {
                        ensure!(text.len() % 4 == 0, "invalid binary diagnostic length");
                        text.as_bytes()
                            .chunks_exact(4)
                            .map(|chunk| {
                                ensure!(&chunk[..2] == b"\\x", "invalid binary diagnostic escape");
                                Ok(u8::from_str_radix(std::str::from_utf8(&chunk[2..])?, 16)?)
                            })
                            .collect::<Result<Vec<_>>>()?
                    } else {
                        text.as_bytes().to_vec()
                    }
                };
                match column.metadata()["type"]["Charset"].as_str() {
                    Some(charset) if !charset.is_empty() && charset != "binary" => {
                        Self::Text(String::from_utf8(bytes)?)
                    }
                    _ => Self::Bytes(bytes),
                }
            }
            245 => Self::Text(crate::json::checksum_from_text(
                value.text().context("invalid JSON diagnostic value")?,
            )?),
            _ => Self::Text(
                value
                    .text()
                    .context("invalid text diagnostic value")?
                    .into(),
            ),
        })
    }
}

#[derive(Clone, Debug, Default, PartialEq, Serialize)]
#[serde(rename_all = "PascalCase")]
pub struct MessageLogInfo {
    pub rows: Option<Vec<RowLogInfo>>,
    #[serde(rename = "DDL")]
    pub ddl: Option<DdlLogInfo>,
    pub checkpoint: Option<CheckpointLogInfo>,
}

#[derive(Clone, Debug, PartialEq, Serialize)]
#[serde(rename_all = "PascalCase")]
pub struct RowLogInfo {
    #[serde(rename = "Type")]
    pub kind: String,
    pub database: String,
    pub table: String,
    pub start_ts: u64,
    pub commit_ts: u64,
    pub primary_keys: Option<Vec<ColumnLogInfo>>,
}

impl RowLogInfo {
    pub fn from_values<T: crate::codec::WireCell>(
        table: &Table,
        start_ts: u64,
        commit_ts: u64,
        after: Option<&[T]>,
        before: Option<&[T]>,
    ) -> Result<Self> {
        let kind = match (after.is_some(), before.is_some()) {
            (true, false) => "insert",
            (true, true) => "update",
            (false, true) => "delete",
            (false, false) => "unknown",
        };
        let mut keys = Vec::new();
        if let Some(values) = after.or(before) {
            ensure!(
                values.len() == table.columns.len(),
                "diagnostic column count mismatch"
            );
            // RowEvent.PrimaryKeyColumn walks physical columns; a UNIQUE used
            // as a replication handle is not a declared primary key.
            for (column, value) in table
                .columns
                .iter()
                .zip(values)
                .filter(|(c, _)| c.flag & 2 != 0)
            {
                keys.push(ColumnLogInfo {
                    name: column.name.clone(),
                    value: LogValue::column(column, value)?,
                });
            }
        }
        Ok(Self {
            kind: kind.into(),
            database: table.db.clone(),
            table: table.name.clone(),
            start_ts,
            commit_ts,
            primary_keys: (!keys.is_empty()).then_some(keys),
        })
    }
}

#[derive(Clone, Debug, PartialEq, Serialize)]
#[serde(rename_all = "PascalCase")]
pub struct ColumnLogInfo {
    pub name: String,
    pub value: LogValue,
}

#[derive(Clone, Debug, PartialEq, Serialize)]
#[serde(rename_all = "PascalCase")]
pub struct DdlLogInfo {
    pub query: String,
    pub start_ts: u64,
    pub commit_ts: u64,
}

#[derive(Clone, Debug, PartialEq, Serialize)]
#[serde(rename_all = "PascalCase")]
pub struct CheckpointLogInfo {
    pub commit_ts: u64,
}

#[cfg(test)]
pub fn build_message_log_info(events: &[Option<RowLogInfo>]) -> Option<MessageLogInfo> {
    let rows: Vec<_> = events.iter().flatten().cloned().collect();
    (!rows.is_empty()).then_some(MessageLogInfo {
        rows: Some(rows),
        ..Default::default()
    })
}

#[cfg(test)]
pub fn attach_message_log_info(
    messages: &mut [Message],
    events: &[Option<RowLogInfo>],
) -> Option<String> {
    if messages.is_empty() || events.is_empty() {
        return None;
    }
    let mut event_index = 0;
    let mut mismatch = None;
    for (index, message) in messages.iter_mut().enumerate() {
        let remaining = events.len() - event_index;
        let mut needed = message.rows_count;
        if needed > remaining as i64 {
            annotate(
                &mut mismatch,
                format!("messageIndex={index} rowsNeeded={needed} remaining={remaining}"),
            );
            needed = remaining as i64;
        }
        if needed <= 0 {
            message.log_info = None;
            continue;
        }
        message.log_info =
            build_message_log_info(&events[event_index..event_index + needed as usize]);
        event_index += needed as usize;
        if event_index >= events.len() {
            break;
        }
    }
    if event_index != events.len() {
        annotate(
            &mut mismatch,
            format!(
                "eventsRemaining={} totalEvents={}",
                events.len() - event_index,
                events.len()
            ),
        );
    }
    mismatch
}

#[cfg(test)]
fn annotate(error: &mut Option<String>, message: String) {
    *error = Some(format!(
        "{message}: {}",
        error
            .as_deref()
            .unwrap_or("message rows count mismatches row events")
    ));
}

pub fn set_ddl_message_log_info(message: Option<&mut Message>, event: Option<&DdlLogInfo>) {
    if let (Some(message), Some(event)) = (message, event) {
        message.log_info.get_or_insert_with(Default::default).ddl = Some(event.clone());
    }
}

pub fn set_checkpoint_message_log_info(message: Option<&mut Message>, commit_ts: u64) {
    if let Some(message) = message {
        message
            .log_info
            .get_or_insert_with(Default::default)
            .checkpoint = Some(CheckpointLogInfo { commit_ts });
    }
}
