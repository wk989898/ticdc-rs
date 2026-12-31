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
pub(crate) use command::command;
pub use tables::{Blocked, Index, Influence, SharedTables, Tables};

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
        // Match the reference constructor's allocator reset. A consumer group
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

#[cfg(test)]
mod state_tests {
    //! Supplemental component regressions grounded in the now-executed original
    //! Open DDL/index/handle-only roots. Exact root mapping still needs the full oracle.
    use super::*;
    use crate::open::{self, Frame};
    use std::sync::{Arc, Mutex};

    fn control(decoder: &mut Decoder, schema: &str, table: &str, kind: u64, query: &str) -> Event {
        let packet = open::control(
            Frame::ddl(schema, table, 1, kind, query).unwrap(),
            Compression::None,
        )
        .unwrap();
        decoder.add_key_value(&packet.key, &packet.value).unwrap();
        assert_eq!(decoder.has_next().unwrap(), Some(MessageType::Ddl));
        let result = decoder.next_event().unwrap();
        assert_eq!(decoder.has_next().unwrap(), None);
        result
    }
    fn row(
        decoder: &mut Decoder,
        partition: Option<i64>,
        partial: bool,
        columns: &str,
    ) -> RowChange {
        let mut key = serde_json::json!({"ts":7,"scm":"test","tbl":"t","t":1});
        if let Some(id) = partition {
            key["ptn"] = Value::from(id);
        }
        if partial {
            key["ohk"] = Value::Bool(true);
        }
        let packet = open::packets(
            vec![Frame {
                key: serde_json::to_vec(&key).unwrap(),
                value: format!("{{\"u\":{columns}}}").into_bytes(),
                ..Default::default()
            }],
            1_000_000,
            4,
        )
        .unwrap()
        .remove(0);
        decoder.add_key_value(&packet.key, &packet.value).unwrap();
        assert_eq!(decoder.has_next().unwrap(), Some(MessageType::Row));
        let Event::Row(result) = decoder.next_event().unwrap() else {
            panic!("not a row");
        };
        assert_eq!(decoder.has_next().unwrap(), None);
        result
    }
    const COLUMNS: &str = r#"{"a":{"t":1,"h":true,"f":11,"v":1},"b":{"t":3,"f":65,"v":1}}"#;

    #[test]
    fn ddl_sequence_preserves_barriers_old_rename_names_and_case_insensitive_ids() {
        let state = Arc::new(Mutex::new(Tables::default()));
        let mut d = Decoder::with_tables(Compression::None, 1_000_000, 0, state.clone()).unwrap();
        assert!(
            matches!(control(&mut d,"abc","",1,"create database abc"),Event::Ddl{blocked:Some(Blocked{influence:Influence::Normal,table_ids}),..} if table_ids.is_empty())
        );
        assert!(
            matches!(control(&mut d,"abc","",2,"drop database abc"),Event::Ddl{blocked:Some(Blocked{influence:Influence::Database,table_ids}),..} if table_ids.is_empty())
        );
        assert!(
            matches!(control(&mut d,"test","t",3,"create table t(a int primary key,b int)"),Event::Ddl{blocked:Some(Blocked{table_ids,..}),..} if table_ids.is_empty())
        );
        let first = row(&mut d, None, false, COLUMNS);
        assert!(first.table_id > 0);
        assert!(state
            .lock()
            .unwrap()
            .blocked("TEST", "T")
            .contains(&first.table_id));
        for (kind, query) in [(5, "alter table t add column c int"), (4, "drop table t")] {
            assert!(
                matches!(control(&mut d,"test","t",kind,query),Event::Ddl{blocked:Some(Blocked{influence:Influence::Normal,table_ids}),..} if table_ids==[first.table_id])
            );
        }
        assert!(
            matches!(control(&mut d,"test","t1",14,"rename table `test`.`t` to `test`.`t1`"),
        Event::Ddl{blocked:Some(Blocked{table_ids,..}),extra_schema:Some(schema),extra_table:Some(table),..}
        if table_ids==[first.table_id]&&schema=="test"&&table=="t")
        );
        assert_eq!(
            state.lock().unwrap().allocate("Test", "T").unwrap(),
            first.table_id
        );
    }

    #[test]
    fn partition_exchange_and_decoder_lanes_share_the_same_synthetic_table_ids() {
        let state = Arc::new(Mutex::new(Tables::default()));
        let mut ddl = Decoder::with_tables(Compression::None, 1_000_000, 0, state.clone()).unwrap();
        let mut rows =
            Decoder::with_tables(Compression::None, 1_000_000, 1, state.clone()).unwrap();
        control(
            &mut ddl,
            "test",
            "t",
            3,
            "create table t(a int primary key,b int)",
        );
        let a = row(&mut rows, Some(100), false, COLUMNS);
        let b = row(&mut rows, Some(200), false, COLUMNS);
        assert_eq!(a.table_id, b.table_id);
        assert_ne!(a.partition, b.partition);
        control(
            &mut ddl,
            "test",
            "t2",
            3,
            "create table t2(a int primary key,b int)",
        );
        let t2 = state.lock().unwrap().allocate("test", "t2").unwrap();
        assert!(
            matches!(control(&mut ddl,"test","t",42,"alter table t exchange partition p1 with table t2"),
        Event::Ddl{blocked:Some(Blocked{table_ids,..}),..} if table_ids==[a.table_id,t2])
        );
        control(
            &mut ddl,
            "db2",
            "t2",
            3,
            "create table db2.t2(a int primary key,b int)",
        );
        let other = state.lock().unwrap().allocate("db2", "t2").unwrap();
        assert!(
            matches!(control(&mut ddl,"test","t",42,"alter table `test`.`t` exchange partition p2 with table `db2`.`t2` without validation"),
        Event::Ddl{blocked:Some(Blocked{table_ids,..}),..} if table_ids==[a.table_id,other])
        );
        assert!(matches!(
            control(&mut rows, "test", "t", 5, "alter table t add column c int"),
            Event::Ddl { blocked: None, .. }
        ));
        assert!(Tables::default()
            .ddl(
                "test",
                "t",
                42,
                "alter table t exchange partition p1 with table t2 garbage"
            )
            .is_err());
        let _reset = Decoder::with_tables(Compression::None, 1_000_000, 0, state.clone()).unwrap();
        assert!(state.lock().unwrap().blocked("test", "t").is_empty());
        assert_eq!(state.lock().unwrap().allocate("test", "t").unwrap(), 1);
    }

    #[test]
    fn primary_unique_indices_and_handle_only_rows_preserve_the_native_contract() {
        let mut d = Decoder::new(Compression::None, 1_000_000).unwrap();
        let complete = row(
            &mut d,
            None,
            false,
            r#"{"a":{"t":3,"h":true,"f":11,"v":1},"b":{"t":3,"f":81,"v":1},"c":{"t":3,"f":65,"v":1}}"#,
        );
        assert!(!complete.partial);
        assert_eq!(complete.indices.len(), 2);
        assert_eq!(
            (
                complete.indices[0].id,
                complete.indices[0].name.as_str(),
                complete.indices[0].primary
            ),
            (1, "primary", true)
        );
        assert_eq!(
            (
                complete.indices[1].id,
                complete.indices[1].name.as_str(),
                complete.indices[1].primary
            ),
            (2, "b_idx", false)
        );
        assert_eq!(complete.indices[1].columns[0].offset, 1);
        let partial = row(&mut d, None, true, r#"{"a":{"t":3,"h":true,"f":11,"v":1}}"#);
        assert!(partial.partial);
        assert_eq!(partial.columns.len(), 1);
        assert_eq!(partial.columns[0].name, "a");
        assert_eq!(partial.table_id, complete.table_id);
        assert_eq!(partial.indices.len(), 1);
        assert_eq!(partial.columns[0].value, Scalar::Signed(1));
    }
}

#[cfg(test)]
mod tests {
    //! Original SQL/table/chunk/message observations from the reference tests.
    //! Native rowcodec bytes independently anchor binary JSON and binary strings.
    use super::*;
    use crate::{
        cdcpb::event::Row,
        codec::Table,
        open::{self, Frame},
    };
    use serde_json::json;
    use sha2::{Digest, Sha256};

    fn fixture() -> Vec<Value> {
        include_str!("../../../tests/fixtures/original-open-native-types.jsonl")
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect()
    }
    fn cells(raw: &[u8]) -> crate::compat::collections::BTreeMap<i64, Option<&[u8]>> {
        assert_eq!(&raw[..2], &[128, 0]);
        let n = u16::from_le_bytes(raw[2..4].try_into().unwrap()) as usize;
        let null = u16::from_le_bytes(raw[4..6].try_into().unwrap()) as usize;
        let ids = &raw[6..6 + n + null];
        let start = 6 + n + null + 2 * n;
        let mut result = crate::compat::collections::BTreeMap::new();
        let mut last = 0;
        for (i, id) in ids.iter().enumerate() {
            let cell = if i < n {
                let end = u16::from_le_bytes(
                    raw[6 + n + null + 2 * i..8 + n + null + 2 * i]
                        .try_into()
                        .unwrap(),
                ) as usize;
                let cell = &raw[start + last..start + end];
                last = end;
                Some(cell)
            } else {
                None
            };
            assert!(result.insert(i64::from(*id), cell).is_none());
        }
        assert_eq!(start + last, raw.len());
        result
    }
    fn compare(column: &Column, source: &Value, cell: Option<&[u8]>) {
        assert_eq!(column.name, source["name"].as_str().unwrap());
        assert_eq!(column.mysql_type, source["type"].as_u64().unwrap());
        if source["value"].is_null() {
            assert_eq!(column.value, Scalar::Null);
            return;
        }
        let raw = cell.unwrap();
        match &column.value {
            Scalar::Signed(value) => assert_eq!(Some(*value), source["value"].as_i64()),
            Scalar::Unsigned(value) => assert_eq!(Some(*value), source["value"].as_u64()),
            Scalar::Float32(value) => assert_eq!(
                u64::from(value.to_bits()),
                source["float_bits"].as_u64().unwrap()
            ),
            Scalar::Float64(value) => {
                assert_eq!(value.to_bits(), source["float_bits"].as_u64().unwrap())
            }
            Scalar::Bytes(value) | Scalar::Json(value) | Scalar::Vector(value) => {
                assert_eq!(value, raw)
            }
            Scalar::Decimal(value) => assert_eq!(value, source["source_text"].as_str().unwrap()),
            Scalar::Bit(value) => assert_eq!(
                *value,
                STANDARD
                    .decode(source["value"].as_str().unwrap())
                    .unwrap()
                    .iter()
                    .fold(0, |n, b| (n << 8) | u64::from(*b))
            ),
            Scalar::Enum(value) | Scalar::Set(value) => {
                assert_eq!(Some(*value), source["value"]["Value"].as_u64())
            }
            Scalar::DurationMicros(value) => {
                let mut bytes = [if raw.last().unwrap() & 128 == 0 {
                    0
                } else {
                    255
                }; 8];
                bytes[..raw.len()].copy_from_slice(raw);
                assert_eq!(*value, i64::from_le_bytes(bytes) / 1000);
            }
            Scalar::DateTime(value) => {
                let mut bytes = [0; 8];
                bytes[..raw.len()].copy_from_slice(raw);
                let packed = u64::from_le_bytes(bytes);
                let ym = packed >> 46;
                let hms = (packed >> 24) & 0x1ffff;
                assert_eq!(
                    (
                        u64::from(value.year),
                        u64::from(value.month),
                        u64::from(value.day)
                    ),
                    (ym / 13, ym % 13, (packed >> 41) & 31)
                );
                assert_eq!(
                    (
                        u64::from(value.hour),
                        u64::from(value.minute),
                        u64::from(value.second),
                        u64::from(value.micro)
                    ),
                    (hms >> 12, (hms >> 6) & 63, hms & 63, packed & 0xffffff)
                );
            }
            Scalar::Null => panic!("unexpected null column"),
        }
    }
    fn check(root: &str, builds: usize) {
        let mut checked = 0;
        for record in fixture().iter().filter(|record| record["root"] == root) {
            let row = &record["rows"][0];
            let source = &row["after"];
            let raw = STANDARD.decode(source["row_v2"].as_str().unwrap()).unwrap();
            assert_eq!(
                format!("{:x}", Sha256::digest(&raw)),
                source["row_v2_sha256"].as_str().unwrap()
            );
            let cells = cells(&raw);
            let packet = &record["messages"][0];
            let key = STANDARD.decode(packet["key"].as_str().unwrap()).unwrap();
            let value = STANDARD.decode(packet["value"].as_str().unwrap()).unwrap();
            let mut decoder = Decoder::new(Compression::None, 1024 * 1024).unwrap();
            assert_eq!(decoder.has_next().unwrap(), None);
            decoder.add_key_value(&key, &value).unwrap();
            assert_eq!(decoder.has_next().unwrap(), Some(MessageType::Row));
            let Event::Row(decoded) = decoder.next_event().unwrap() else {
                panic!("not a row")
            };
            assert_eq!(decoded.commit_ts, row["commit_ts"].as_u64().unwrap());
            assert_eq!(decoded.schema, row["target_schema"].as_str().unwrap());
            assert_eq!(decoded.table, row["target_table"].as_str().unwrap());
            assert_eq!(decoded.kind, RowKind::Insert);
            assert!(decoded.before.is_none());
            assert_eq!(
                decoded.columns.len(),
                source["columns"].as_array().unwrap().len()
            );
            for original in source["columns"].as_array().unwrap() {
                let column = decoded
                    .columns
                    .iter()
                    .find(|c| c.name == original["name"].as_str().unwrap())
                    .unwrap();
                compare(column, original, cells[&original["id"].as_i64().unwrap()]);
                assert_eq!(
                    column.flags,
                    row["column_flags"][&column.name].as_u64().unwrap()
                );
                assert_eq!(column.handle_key, column.flags & 2 != 0);
            }
            drop(cells);
            assert_eq!(decoder.has_next().unwrap(), None);
            // Exercise the real producer from the same native row and catalog,
            // then decode its output through the same consumer used by the CLI.
            let table = Table::from_value(
                &row["table_info"],
                row["source_schema"].as_str().unwrap(),
                row["source_table"].as_str().unwrap(),
            )
            .unwrap();
            let mut native_key = table.prefix.clone();
            native_key.extend_from_slice(
                &(source["handle"].as_i64().unwrap() as u64 ^ (1 << 63)).to_be_bytes(),
            );
            let native = Row {
                key: native_key,
                value: raw,
                commit_ts: decoded.commit_ts,
                op_type: 1,
                ..Default::default()
            };
            let produced = open::row(&table, &native, None).unwrap().unwrap();
            let [produced]: [_; 1] = open::packets(vec![produced], 1024 * 1024, 64)
                .unwrap()
                .try_into()
                .ok()
                .unwrap();
            assert_eq!(
                serde_json::from_slice::<Value>(&produced.key[16..]).unwrap(),
                serde_json::from_slice::<Value>(&key[16..]).unwrap()
            );
            assert_eq!(
                serde_json::from_slice::<Value>(&produced.value[8..]).unwrap(),
                serde_json::from_slice::<Value>(&value[8..]).unwrap()
            );
            decoder
                .add_key_value(&produced.key, &produced.value)
                .unwrap();
            assert_eq!(decoder.has_next().unwrap(), Some(MessageType::Row));
            let Event::Row(roundtrip) = decoder.next_event().unwrap() else {
                panic!("not a row")
            };
            assert_eq!(roundtrip.columns, decoded.columns);
            assert_eq!(decoder.has_next().unwrap(), None);
            println!(
                "OPEN_ORIGINAL_BUILD {}",
                json!({"root":root,"encoder":record["encoder"],
            "Go_key":packet["key"],"Go_value":packet["value"],"Rust_key":STANDARD.encode(&produced.key),
            "Rust_value":STANDARD.encode(&produced.value),"decoded":decoded})
            );
            checked += 1;
        }
        assert_eq!(checked, builds);
    }
    #[test]
    fn original_encode_flag() {
        check("TestEncodeFlag", 1);
    }
    #[test]
    fn original_integer_types() {
        check("TestIntegerTypes", 2);
    }
    #[test]
    fn original_float_types() {
        check("TestFloatTypes", 1);
    }
    #[test]
    fn original_time_types() {
        check("TestTimeTypes", 1);
    }
    #[test]
    fn original_string_types() {
        check("TestStringTypes", 1);
    }
    #[test]
    fn original_blob_types() {
        check("TestBlobTypes", 1);
    }
    #[test]
    fn original_text_types() {
        check("TestTextTypes", 1);
    }
    #[test]
    fn original_vector_type() {
        check("TestVectorType", 1);
    }
    #[test]
    fn original_collation() {
        check("TestCollation", 1);
    }
    #[test]
    fn original_other_types() {
        check("TestOtherTypes", 1);
    }

    fn packet(value: &str) -> crate::message::Message {
        open::packets(
            vec![Frame {
                key: br#"{"ts":19,"scm":"s","tbl":"t","t":1}"#.to_vec(),
                value: value.as_bytes().to_vec(),
                ..Default::default()
            }],
            1_000_000,
            4,
        )
        .unwrap()
        .remove(0)
    }
    #[test]
    fn batched_update_delete_compression_and_control_events() {
        for compression in [Compression::None, Compression::Snappy, Compression::Lz4] {
            let values = [
                r#"{"u":{"a":{"t":8,"f":0,"v":2},"b":{"t":15,"f":0,"v":"unchanged"}},"p":{"a":{"t":8,"f":0,"v":1}}}"#,
                r#"{"d":{"a":{"t":8,"f":0,"v":2}}}"#,
            ];
            let frames = values
                .iter()
                .map(|v| {
                    let mut p = packet(v);
                    Frame {
                        key: p.key.drain(16..).collect(),
                        value: compression.encode(p.value.drain(8..).collect()).unwrap(),
                        ..Default::default()
                    }
                })
                .collect();
            let p = open::packets(frames, 1_000_000, 4).unwrap().remove(0);
            let mut d = Decoder::new(compression, 1_000_000).unwrap();
            d.add_key_value(&p.key, &p.value).unwrap();
            assert_eq!(d.has_next().unwrap(), Some(MessageType::Row));
            assert_eq!(d.has_next().unwrap(), Some(MessageType::Row));
            assert!(d.add_key_value(&p.key, &p.value).is_err());
            let Event::Row(row) = d.next_event().unwrap() else {
                panic!()
            };
            assert_eq!(row.kind, RowKind::Update);
            let old = row.before.unwrap();
            assert_eq!(old[0].value, Scalar::Signed(1));
            assert_eq!(old[1], row.columns[1]);
            assert_eq!(d.has_next().unwrap(), Some(MessageType::Row));
            let Event::Row(row) = d.next_event().unwrap() else {
                panic!()
            };
            assert_eq!(row.kind, RowKind::Delete);
            assert_eq!(d.has_next().unwrap(), None);
            let ddl = open::control(
                Frame::ddl("s", "t", 20, 3, "create table t(a int)").unwrap(),
                compression,
            )
            .unwrap();
            d.add_key_value(&ddl.key, &ddl.value).unwrap();
            assert_eq!(d.has_next().unwrap(), Some(MessageType::Ddl));
            assert!(matches!(
                d.next_event().unwrap(),
                Event::Ddl {
                    commit_ts: 20,
                    action: 3,
                    ..
                }
            ));
            assert_eq!(d.has_next().unwrap(), None);
            let resolved = open::control(Frame::resolved(21).unwrap(), compression).unwrap();
            d.add_key_value(&resolved.key, &resolved.value).unwrap();
            assert_eq!(d.has_next().unwrap(), Some(MessageType::Resolved));
            assert!(matches!(
                d.next_event().unwrap(),
                Event::Resolved { ts: 21 }
            ));
            assert_eq!(d.has_next().unwrap(), None);
        }
    }
    #[test]
    fn sparse_preimages_merge_in_column_order_and_reject_invalid_columns() {
        let decode = |previous: &str| -> Result<RowChange> {
            let current =
                r#"{"d":{"t":8,"f":0,"v":4},"a":{"t":8,"f":0,"v":1},"b":{"t":8,"f":0,"v":2}}"#;
            let p = packet(&format!(r#"{{"u":{current},"p":{{{previous}}}}}"#));
            let mut decoder = Decoder::new(Compression::None, 1024)?;
            decoder.add_key_value(&p.key, &p.value)?;
            assert_eq!(decoder.has_next()?, Some(MessageType::Row));
            let Event::Row(row) = decoder.next_event()? else {
                panic!("expected row")
            };
            Ok(row)
        };
        let row = decode(r#""d":{"t":8,"f":0,"v":40},"a":{"t":8,"f":0,"v":null}"#).unwrap();
        let before = row.before.unwrap();
        assert_eq!(before.len(), 3);
        assert_eq!(before[0].value, Scalar::Null);
        assert_eq!(before[1], row.columns[1]);
        assert_eq!(before[2].value, Scalar::Signed(40));
        assert_eq!(row.columns[2].value, Scalar::Signed(4));

        for (previous, error) in [
            (r#""c":{"t":8,"f":0,"v":3}"#, "unknown column"),
            (r#""z":{"t":8,"f":0,"v":3}"#, "unknown column"),
            (r#""b":{"t":8,"f":128,"v":3}"#, "metadata differs"),
            (r#""b":{"t":3,"f":0,"v":3}"#, "metadata differs"),
            (
                r#""d":{"t":8,"f":0,"v":1},"a":{"t":8,"f":0,"v":2},"d":{"t":8,"f":0,"v":3}"#,
                "duplicate Open column d",
            ),
        ] {
            assert!(decode(previous).unwrap_err().to_string().contains(error));
        }
    }

    #[test]
    fn uncompressed_values_are_borrowed_and_decompression_respects_exact_limits() {
        let raw = b"Open payload";
        assert!(matches!(
            decompress(Compression::None, raw, raw.len()).unwrap(),
            Cow::Borrowed(_)
        ));
        for method in [Compression::None, Compression::Lz4, Compression::Snappy] {
            let encoded = method.encode(raw.to_vec()).unwrap();
            assert!(decompress(method, &encoded, raw.len() - 1).is_err());
            for limit in [raw.len(), usize::MAX] {
                assert_eq!(decompress(method, &encoded, limit).unwrap().as_ref(), raw);
            }
        }
    }

    #[test]
    fn malformed_frames_types_and_decompression_are_bounded() {
        for (key, value) in [(vec![], vec![]), (2u64.to_be_bytes().to_vec(), vec![])] {
            assert!(Decoder::new(Compression::None, 100)
                .unwrap()
                .add_key_value(&key, &value)
                .is_err());
        }
        for value in [
            r#"{"u":{"a":{"t":8,"f":0,"v":18446744073709551615}}}"#,
            r#"{"u":{"a":{"t":8,"f":128,"v":-1}}}"#,
            r#"{"u":{"a":{"t":15,"f":1,"v":"\\xzz"}}}"#,
            r#"{"u":{"a":{"t":10,"f":0,"v":"2020-02-30"}}}"#,
            r#"{"u":{"a":{"t":99,"f":0,"v":1}}}"#,
            r#"{"u":{"a":{"t":8,"f":0,"v":1},"a":{"t":8,"f":0,"v":2}}}"#,
        ] {
            let p = packet(value);
            let mut d = Decoder::new(Compression::None, 1_000_000).unwrap();
            d.add_key_value(&p.key, &p.value).unwrap();
            d.has_next().unwrap();
            assert!(d.next_event().is_err(), "{value}");
        }
        let p = packet(r#"{"u":{"a":{"t":8,"f":0,"v":1}}}"#);
        for n in 8..p.key.len() {
            let mut d = Decoder::new(Compression::None, 1_000_000).unwrap();
            d.add_key_value(&p.key[..n], &p.value).unwrap();
            assert!(d.has_next().is_err());
        }
        for n in 0..p.value.len() {
            let mut d = Decoder::new(Compression::None, 1_000_000).unwrap();
            d.add_key_value(&p.key, &p.value[..n]).unwrap();
            if d.has_next().is_ok() {
                assert!(d.next_event().is_err());
            }
        }
        for compression in [Compression::Snappy, Compression::Lz4] {
            let bytes = compression.encode(vec![b'x'; 4096]).unwrap();
            assert!(decompress(compression, &bytes, 100).is_err());
        }
        {
            let value = r#"{"ts":1,"t":1,"ccl":"file:///x"}"#;
            let mut key = 1u64.to_be_bytes().to_vec();
            key.extend((value.len() as u64).to_be_bytes());
            key.extend(value.bytes());
            let mut d = Decoder::new(Compression::None, 1000).unwrap();
            d.add_key_value(&key, &p.value).unwrap();
            assert!(d.has_next().is_err());
        }
        assert!(Decoder::new(Compression::None, 0).is_err());
        assert_eq!(
            unquote(r#"\x00\xff\u4e2d\U0001f642\a\v\\\""#).unwrap(),
            [&[0, 255][..], "中🙂".as_bytes(), &[7, 11, 92, 34]].concat()
        );
        assert!(unquote(r"\uD800").is_err());
        let quotation: Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/routing-string-quotation.json"
        ))
        .unwrap();
        let table_row = fixture()
            .into_iter()
            .find(|r| r["root"] == "TestStringTypes")
            .unwrap();
        let table = Table::from_value(&table_row["rows"][0]["table_info"], "test", "t").unwrap();
        let column = table.columns.iter().find(|c| c.name == "c").unwrap();
        let cases = quotation["quote_cases"].as_array().unwrap();
        assert_eq!(cases.len(), 7);
        for case in cases {
            let bytes = STANDARD.decode(case["bytes"].as_str().unwrap()).unwrap();
            let hex = bytes.iter().map(|b| format!("{b:02X}")).collect::<String>();
            let wire = column.wire_literal(&format!("X'{hex}'")).unwrap();
            let quoted = case["quoted"].as_str().unwrap();
            assert_eq!(
                *open::wire_value(column, &wire).unwrap(),
                Value::String(quoted[1..quoted.len() - 1].to_owned())
            );
        }

        assert_eq!(duration("-838:59:59.123456").unwrap(), -3_020_399_123_456);
        assert_eq!(date_time("0000-00-00", true).unwrap().year, 0);
    }
    #[test]
    fn jsonl_consumer_uses_typed_decoder_and_rejects_oversized_input() {
        let rows = fixture();
        let mut output = Vec::new();
        let lines = rows
            .iter()
            .map(|r| serde_json::to_string(&r["messages"][0]).unwrap() + "\n")
            .collect::<String>();
        command::decode(
            &mut lines.as_bytes(),
            &mut output,
            Compression::None,
            1_000_000,
        )
        .unwrap();
        let events = String::from_utf8(output)
            .unwrap()
            .lines()
            .map(|l| serde_json::from_str::<Value>(l).unwrap())
            .collect::<Vec<_>>();
        assert_eq!(events.len(), 11);
        assert!(events.iter().all(|e| e["type"] == "row"));
        assert!(command::decode(
            &mut lines.as_bytes(),
            &mut Vec::new(),
            Compression::None,
            32
        )
        .is_err());
        assert_eq!(
            binary_json::parse(r#"{"key1":"value1"}"#).unwrap(),
            vec![
                1, 1, 0, 0, 0, 30, 0, 0, 0, 19, 0, 0, 0, 4, 0, 12, 23, 0, 0, 0, 107, 101, 121, 49,
                6, 118, 97, 108, 117, 101, 49
            ]
        );
    }
}
