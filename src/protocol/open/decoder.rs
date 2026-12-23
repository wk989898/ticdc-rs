//! A bounded Open v1 consumer. Values retain their MySQL scalar types;
//! this decoder does not perform snapshot queries or claim-check retrieval.
use super::{Columns, RowValue};
use crate::large_message::Compression;
use anyhow::{bail, ensure, Context, Result};
use base64::{engine::general_purpose::STANDARD, Engine};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{borrow::Cow, io::Read};

pub(crate) mod binary_json;
mod command;
mod tables;
pub use tables::{Blocked, Index, Influence, SharedTables, Tables};
#[cfg(test)]
#[path = "decoder/state_tests.rs"]
mod state_tests;
pub(crate) use command::command;
#[cfg(test)]
#[path = "decoder/tests.rs"]
mod tests;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum MessageType {
    Row,
    Ddl,
    Resolved,
}

#[derive(Deserialize)]
struct Key {
    ts: u64,
    #[serde(default)]
    scm: String,
    #[serde(default)]
    tbl: String,
    t: u8,
    ptn: Option<i64>,
    #[serde(default)]
    ohk: bool,
    #[serde(default)]
    ccl: String,
}
impl Key {
    fn kind(&self) -> Result<MessageType> {
        match self.t {
            1 => Ok(MessageType::Row),
            2 => Ok(MessageType::Ddl),
            3 => Ok(MessageType::Resolved),
            other => bail!("unknown Open message type {other}"),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct DateTime {
    pub year: u16,
    pub month: u8,
    pub day: u8,
    pub hour: u8,
    pub minute: u8,
    pub second: u8,
    pub micro: u32,
}
#[derive(Clone, Debug, PartialEq, Serialize)]
#[serde(tag = "kind", content = "value", rename_all = "snake_case")]
pub enum Scalar {
    Null,
    Signed(i64),
    Unsigned(u64),
    Float32(f32),
    Float64(f64),
    Bytes(Vec<u8>),
    Decimal(String),
    DateTime(DateTime),
    DurationMicros(i64),
    Bit(u64),
    Enum(u64),
    Set(u64),
    Json(Vec<u8>),
    Vector(Vec<u8>),
}
#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct Column {
    pub name: String,
    pub mysql_type: u64,
    pub flags: u64,
    pub handle_key: bool,
    pub value: Scalar,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum RowKind {
    Insert,
    Update,
    Delete,
}
#[derive(Debug, Serialize)]
pub struct RowChange {
    pub table_id: i64,
    pub indices: Vec<Index>,
    pub partial: bool,
    pub commit_ts: u64,
    pub schema: String,
    pub table: String,
    pub partition: Option<i64>,
    pub kind: RowKind,
    pub columns: Vec<Column>,
    pub before: Option<Vec<Column>>,
}
#[derive(Debug, Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum Event {
    Row(RowChange),
    Ddl {
        commit_ts: u64,
        schema: String,
        table: String,
        query: String,
        action: u64,
        blocked: Option<Blocked>,
        extra_schema: Option<String>,
        extra_table: Option<String>,
    },
    Resolved {
        ts: u64,
    },
}

pub struct Decoder {
    keys: Vec<u8>,
    values: Vec<u8>,
    key_offset: usize,
    value_offset: usize,
    next: Option<Key>,
    compression: Compression,
    limit: usize,
    tables: SharedTables,
    partition_index: usize,
}
impl Decoder {
    pub fn new(compression: Compression, limit: usize) -> Result<Self> {
        Self::with_tables(compression, limit, 0, SharedTables::default())
    }
    pub fn with_tables(
        compression: Compression,
        limit: usize,
        partition_index: usize,
        tables: SharedTables,
    ) -> Result<Self> {
        // Match the pinned Go constructor's allocator reset. A consumer group
        // constructs its decoder lanes before it starts processing records.
        ensure!(limit > 0, "Open message limit must be positive");
        tables
            .lock()
            .map_err(|_| anyhow::anyhow!("Open table state lock poisoned"))?
            .reset();
        Ok(Self {
            keys: Vec::new(),
            values: Vec::new(),
            key_offset: 0,
            value_offset: 0,
            next: None,
            compression,
            limit,
            tables,
            partition_index,
        })
    }
    pub fn add_key_value(&mut self, key: &[u8], value: &[u8]) -> Result<()> {
        ensure!(
            self.next.is_none()
                && self.key_offset == self.keys.len()
                && self.value_offset == self.values.len(),
            "previous Open record is not consumed"
        );
        ensure!(key.len() >= 8, "truncated Open version");
        ensure!(
            u64::from_be_bytes(key[..8].try_into()?) == 1,
            "unsupported Open version"
        );
        ensure!(
            key.len()
                .checked_add(value.len())
                .is_some_and(|n| n <= self.limit),
            "Open record exceeds message limit"
        );
        self.keys = key[8..].to_vec();
        self.values = value.to_vec();
        self.key_offset = 0;
        self.value_offset = 0;
        Ok(())
    }
    pub fn has_next(&mut self) -> Result<Option<MessageType>> {
        if let Some(next) = &self.next {
            return Ok(Some(next.kind()?));
        }
        let key_empty = self.key_offset == self.keys.len();
        let value_empty = self.value_offset == self.values.len();
        ensure!(key_empty == value_empty, "unpaired Open key/value frames");
        if key_empty {
            return Ok(None);
        }
        let (raw, end) = frame(&self.keys, self.key_offset)?;
        let next: Key = serde_json::from_slice(raw).context("invalid Open key")?;
        let kind = next.kind()?;
        ensure!(
            next.ccl.is_empty(),
            "Open claim-check records require external reconstruction"
        );
        self.key_offset = end;
        self.next = Some(next);
        Ok(Some(kind))
    }
    pub fn next_event(&mut self) -> Result<Event> {
        let key = self
            .next
            .as_ref()
            .context("call has_next before consuming an Open event")?;
        let kind = key.kind()?;
        let (raw, end) = frame(&self.values, self.value_offset)?;
        let value = decompress(self.compression, raw, self.limit)?;
        let event = match kind {
            MessageType::Row => {
                let mut row = row(
                    key,
                    serde_json::from_slice(&value).context("invalid Open row")?,
                )?;
                row.table_id = self
                    .tables
                    .lock()
                    .map_err(|_| anyhow::anyhow!("Open table state lock poisoned"))?
                    .track(&key.scm, &key.tbl)?;
                Event::Row(row)
            }
            MessageType::Resolved => {
                ensure!(value.is_empty(), "Open resolved value must be empty");
                Event::Resolved { ts: key.ts }
            }
            MessageType::Ddl => {
                #[derive(Deserialize)]
                struct Ddl {
                    q: String,
                    t: u64,
                }
                let ddl: Ddl = serde_json::from_slice(&value).context("invalid Open DDL")?;
                let (blocked, extra) = if self.partition_index == 0 {
                    let (blocked, extra) = self
                        .tables
                        .lock()
                        .map_err(|_| anyhow::anyhow!("Open table state lock poisoned"))?
                        .ddl(&key.scm, &key.tbl, ddl.t, &ddl.q)?;
                    (Some(blocked), extra)
                } else {
                    (None, None)
                };
                let (extra_schema, extra_table) = match extra {
                    Some((schema, table)) => (Some(schema), Some(table)),
                    None => (None, None),
                };
                Event::Ddl {
                    commit_ts: key.ts,
                    schema: key.scm.clone(),
                    table: key.tbl.clone(),
                    query: ddl.q,
                    action: ddl.t,
                    blocked,
                    extra_schema,
                    extra_table,
                }
            }
        };
        self.value_offset = end;
        self.next = None;
        Ok(event)
    }
}

fn frame(bytes: &[u8], offset: usize) -> Result<(&[u8], usize)> {
    let header_end = offset.checked_add(8).context("Open frame overflow")?;
    let length = u64::from_be_bytes(
        bytes
            .get(offset..header_end)
            .context("truncated Open length")?
            .try_into()?,
    );
    let end = header_end
        .checked_add(usize::try_from(length)?)
        .context("Open frame overflow")?;
    Ok((
        bytes
            .get(header_end..end)
            .context("truncated Open payload")?,
        end,
    ))
}
fn decompress(method: Compression, bytes: &[u8], limit: usize) -> Result<Cow<'_, [u8]>> {
    // Check the declared Snappy length before allocating, and cap streaming LZ4.
    // Empty resolved values are not compressed by the producer.
    if bytes.is_empty() {
        return Ok(Cow::Borrowed(bytes));
    }
    let result = match method {
        Compression::None => Cow::Borrowed(bytes),
        Compression::Snappy => {
            ensure!(
                snap::raw::decompress_len(bytes)? <= limit,
                "Open decompression limit exceeded"
            );
            Cow::Owned(snap::raw::Decoder::new().decompress_vec(bytes)?)
        }
        Compression::Lz4 => {
            let mut out = Vec::new();
            lz4_flex::frame::FrameDecoder::new(bytes)
                .take((limit as u64).saturating_add(1))
                .read_to_end(&mut out)?;
            Cow::Owned(out)
        }
    };
    ensure!(result.len() <= limit, "Open decompression limit exceeded");
    Ok(result)
}
fn row(key: &Key, value: RowValue) -> Result<RowChange> {
    let nonempty = |v: &Option<Columns>| v.as_ref().is_some_and(|v| !v.0.is_empty());
    let (kind, current, previous) = if nonempty(&value.d) {
        ensure!(
            !nonempty(&value.u) && !nonempty(&value.p),
            "mixed Open delete and update"
        );
        (RowKind::Delete, value.d.unwrap(), None)
    } else {
        ensure!(nonempty(&value.u), "Open row has no columns");
        let kind = if nonempty(&value.p) {
            RowKind::Update
        } else {
            RowKind::Insert
        };
        (kind, value.u.unwrap(), value.p)
    };
    let current_columns = columns(current)?;
    let before = if kind == RowKind::Update {
        // Both images have sorted, unique names. Only unchanged columns need
        // a second copy when the producer omitted them from the preimage.
        let mut previous = columns(previous.unwrap())?.into_iter().peekable();
        let mut full = Vec::with_capacity(current_columns.len());
        for column in &current_columns {
            if let Some(old) = previous.next_if(|old| old.name == column.name) {
                ensure!(
                    old.mysql_type == column.mysql_type && old.flags == column.flags,
                    "Open preimage metadata differs"
                );
                full.push(old);
            } else {
                full.push(column.clone());
            }
        }
        ensure!(
            previous.next().is_none(),
            "Open preimage has an unknown column"
        );
        Some(full)
    } else {
        None
    };
    Ok(RowChange {
        table_id: 0,
        indices: tables::indices(&current_columns),
        partial: key.ohk,
        commit_ts: key.ts,
        schema: key.scm.clone(),
        table: key.tbl.clone(),
        partition: key.ptn,
        kind,
        columns: current_columns,
        before,
    })
}
fn columns(raw: Columns) -> Result<Vec<Column>> {
    let mut out = Vec::with_capacity(raw.0.len());
    for (name, column) in raw.0 {
        out.push(Column {
            name,
            mysql_type: column.t,
            flags: column.f,
            handle_key: column.h.unwrap_or(false),
            value: scalar(column.t, column.f, &column.v)?,
        });
    }
    out.sort_unstable_by(|a, b| a.name.cmp(&b.name));
    for pair in out.windows(2) {
        ensure!(
            pair[0].name != pair[1].name,
            "duplicate Open column {}",
            pair[0].name
        );
    }
    Ok(out)
}
pub(crate) fn scalar(tp: u64, flags: u64, value: &Value) -> Result<Scalar> {
    if value.is_null() {
        return Ok(Scalar::Null);
    }
    let text = || value.as_str().context("Open scalar must be a string");
    let unsigned = || {
        value
            .as_u64()
            .context("Open scalar must be an unsigned integer")
    };
    Ok(match tp {
        1 | 2 | 3 | 8 | 9 if flags & 128 != 0 => Scalar::Unsigned(unsigned()?),
        1 | 2 | 3 | 8 | 9 | 13 => {
            Scalar::Signed(value.as_i64().context("Open scalar must be an integer")?)
        }
        4 => {
            let number = value.as_f64().context("invalid Open float")? as f32;
            ensure!(number.is_finite(), "non-finite Open float32");
            Scalar::Float32(number)
        }
        5 => Scalar::Float64(value.as_f64().context("invalid Open double")?),
        15 | 253 | 254 => Scalar::Bytes(if flags & 1 != 0 {
            unquote(text()?)?
        } else {
            text()?.as_bytes().to_vec()
        }),
        249..=252 => Scalar::Bytes(STANDARD.decode(text()?)?),
        7 | 10 | 12 => Scalar::DateTime(date_time(text()?, tp == 10)?),
        11 => Scalar::DurationMicros(duration(text()?)?),
        16 => Scalar::Bit(unsigned()?),
        247 => Scalar::Enum(unsigned()?),
        248 => Scalar::Set(unsigned()?),
        245 => Scalar::Json(binary_json::parse(text()?)?),
        246 => Scalar::Decimal(crate::codec::decimal_literal(text()?)?),
        225 => Scalar::Vector(crate::vector::encode(text()?)?),
        other => bail!("unsupported Open MySQL type {other}"),
    })
}

fn fraction(text: &str) -> Result<(&str, u32)> {
    let (whole, fraction) = text.split_once('.').unwrap_or((text, ""));
    ensure!(
        fraction.len() <= 6 && fraction.bytes().all(|b| b.is_ascii_digit()),
        "invalid temporal fraction"
    );
    Ok((
        whole,
        if fraction.is_empty() {
            0
        } else {
            fraction.parse::<u32>()? * 10u32.pow(6 - fraction.len() as u32)
        },
    ))
}
fn date_time(text: &str, date_only: bool) -> Result<DateTime> {
    let (text, micro) = fraction(text)?;
    let (date, time) = text.split_once(' ').unwrap_or((text, "00:00:00"));
    ensure!(
        !date_only || time == "00:00:00" && micro == 0,
        "DATE contains a time"
    );
    let d = date
        .split('-')
        .map(str::parse::<u16>)
        .collect::<std::result::Result<Vec<_>, _>>()?;
    let t = time
        .split(':')
        .map(str::parse::<u8>)
        .collect::<std::result::Result<Vec<_>, _>>()?;
    ensure!(
        d.len() == 3
            && t.len() == 3
            && d[0] <= 9999
            && d[1] <= 12
            && d[2] <= 31
            && t[0] <= 23
            && t[1] <= 59
            && t[2] <= 59,
        "invalid Open date/time"
    );
    // MySQL permits all-zero and partial-zero dates. Validate complete dates.
    if d.iter().all(|n| *n != 0) {
        ensure!(
            chrono::NaiveDate::from_ymd_opt(d[0] as i32, d[1] as u32, d[2] as u32).is_some(),
            "invalid Open calendar date"
        );
    }
    Ok(DateTime {
        year: d[0],
        month: d[1] as u8,
        day: d[2] as u8,
        hour: t[0],
        minute: t[1],
        second: t[2],
        micro,
    })
}
fn duration(text: &str) -> Result<i64> {
    let (whole, micro) = fraction(text)?;
    let negative = whole.starts_with('-');
    let t = whole
        .strip_prefix('-')
        .unwrap_or(whole)
        .split(':')
        .map(str::parse::<u64>)
        .collect::<std::result::Result<Vec<_>, _>>()?;
    ensure!(
        t.len() == 3 && t[0] <= 838 && t[1] <= 59 && t[2] <= 59,
        "invalid Open duration"
    );
    let micros = ((t[0] * 3600 + t[1] * 60 + t[2]) * 1_000_000 + u64::from(micro)) as i64;
    Ok(if negative { -micros } else { micros })
}
pub(super) fn unquote(text: &str) -> Result<Vec<u8>> {
    let mut chars = text.chars();
    let mut out = Vec::new();
    while let Some(c) = chars.next() {
        if c != '\\' {
            let mut buf = [0; 4];
            out.extend_from_slice(c.encode_utf8(&mut buf).as_bytes());
            continue;
        }
        let escape = chars.next().context("truncated Open binary escape")?;
        let byte = match escape {
            'a' => Some(7),
            'b' => Some(8),
            'f' => Some(12),
            'n' => Some(10),
            'r' => Some(13),
            't' => Some(9),
            'v' => Some(11),
            '\\' => Some(92),
            '"' => Some(34),
            _ => None,
        };
        if let Some(byte) = byte {
            out.push(byte);
            continue;
        }
        let width = match escape {
            'x' => 2,
            'u' => 4,
            'U' => 8,
            _ => bail!("invalid Open binary escape"),
        };
        let hex = chars.by_ref().take(width).collect::<String>();
        ensure!(
            hex.len() == width && hex.bytes().all(|b| b.is_ascii_hexdigit()),
            "invalid Open hex escape"
        );
        let value = u32::from_str_radix(&hex, 16)?;
        if escape == 'x' {
            out.push(value as u8);
        } else {
            let c = char::from_u32(value).context("invalid Open Unicode escape")?;
            let mut buf = [0; 4];
            out.extend_from_slice(c.encode_utf8(&mut buf).as_bytes());
        }
    }
    Ok(out)
}
