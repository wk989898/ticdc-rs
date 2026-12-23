//! TiCDC Open Protocol v1 key/value framing and typed row columns.
use crate::message::Message as Packet;
use crate::{
    cdcpb::event::Row,
    codec::Table,
    large_message::{Compression, Spec, TooLarge, RECORD_OVERHEAD},
};
use anyhow::{ensure, Context, Result};
use serde::{ser::SerializeMap, Deserialize, Serialize};
use serde_json::{json, Value};
mod config;
pub use config::Config;
#[cfg(test)]
use config::InvalidData;
#[cfg(test)]
mod config_tests;
#[cfg(test)]
mod contract_tests;

#[derive(Serialize, Deserialize)]
struct Header {
    ts: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    scm: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    tbl: Option<String>,
    t: u8,
    #[serde(skip_serializing_if = "Option::is_none")]
    ohk: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    ptn: Option<i64>,
}
#[derive(Serialize, Deserialize)]
struct ColumnValue {
    t: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    h: Option<bool>,
    f: u64,
    v: Value,
}
struct Columns(Vec<(String, ColumnValue)>);
impl Serialize for Columns {
    fn serialize<S: serde::Serializer>(
        &self,
        serializer: S,
    ) -> std::result::Result<S::Ok, S::Error> {
        let mut map = serializer.serialize_map(Some(self.0.len()))?;
        for (name, column) in &self.0 {
            map.serialize_entry(name, column)?;
        }
        map.end()
    }
}
impl<'de> Deserialize<'de> for Columns {
    fn deserialize<D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> std::result::Result<Self, D::Error> {
        struct Visitor;
        impl<'de> serde::de::Visitor<'de> for Visitor {
            type Value = Columns;
            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("an Open column map")
            }
            fn visit_map<A: serde::de::MapAccess<'de>>(
                self,
                mut map: A,
            ) -> std::result::Result<Columns, A::Error> {
                let mut fields = Vec::new();
                while let Some(field) = map.next_entry()? {
                    fields.push(field);
                }
                Ok(Columns(fields))
            }
        }
        deserializer.deserialize_map(Visitor)
    }
}
#[derive(Default, Serialize, Deserialize)]
struct RowValue {
    #[serde(skip_serializing_if = "Option::is_none")]
    u: Option<Columns>,
    #[serde(skip_serializing_if = "Option::is_none")]
    p: Option<Columns>,
    #[serde(skip_serializing_if = "Option::is_none")]
    d: Option<Columns>,
}
#[derive(Default)]
pub struct Frame {
    pub key: Vec<u8>,
    pub value: Vec<u8>,
    pub log_info: Option<crate::message::MessageLogInfo>,
}
impl Frame {
    pub fn row(
        table: &Table,
        ts: u64,
        partition: Option<i64>,
        after: Option<&[Value]>,
        before: Option<&[Value]>,
        selector: Option<&crate::filter::ColumnFilter>,
    ) -> Result<Self> {
        Self::row_with_column_flags(table, ts, partition, after, before, selector, None)
    }
    pub(crate) fn row_with_column_flags(
        table: &Table,
        ts: u64,
        partition: Option<i64>,
        after: Option<&[Value]>,
        before: Option<&[Value]>,
        selector: Option<&crate::filter::ColumnFilter>,
        column_flags: Option<&std::collections::BTreeMap<String, u64>>,
    ) -> Result<Self> {
        let key = Header {
            ts,
            scm: Some(table.target_db().into()),
            tbl: Some(table.target_name().into()),
            t: 1,
            ohk: None,
            ptn: partition,
        };
        let mut value = RowValue::default();
        if let Some(after) = after {
            value.u = Some(columns(table, after, selector, column_flags)?);
            if let Some(before) = before {
                value.p = Some(columns(table, before, selector, column_flags)?);
            }
        } else if let Some(before) = before {
            value.d = Some(columns(table, before, selector, column_flags)?);
        } else {
            anyhow::bail!("row frame has no data");
        }
        Ok(Self {
            key: serde_json::to_vec(&key)?,
            value: serde_json::to_vec(&value)?,
            log_info: crate::message::build_message_log_info(&[Some(
                crate::message::RowLogInfo::from_values(table, 0, ts, after, before)?,
            )]),
        })
    }
    pub(crate) fn prepare(self, spec: Option<&Spec>, max: usize) -> Result<Prepared> {
        let method = spec.map_or(Compression::None, |s| s.compression);
        if method == Compression::None {
            if self.length() <= max {
                return Ok(Prepared {
                    frame: Ok(self),
                    claim: None,
                });
            }
            if spec.is_none() {
                return Err(TooLarge(self.length(), max).into());
            }
        }
        let full = Self {
            key: self.key.clone(),
            value: method.encode(self.value.clone())?,
            log_info: self.log_info.clone(),
        };
        if full.length() <= max {
            return Ok(Prepared {
                frame: Ok(full),
                claim: None,
            });
        }
        let Some(spec) = spec.filter(|s| s.handle_key_only || s.claim_check.is_some()) else {
            return Err(TooLarge(full.length(), max).into());
        };
        spec.validate_open()?;
        let claim = spec
            .claim_check
            .as_ref()
            .map(|s| s.prepare(&enhanced(full)))
            .transpose()?;
        let frame = self
            .handle_only(claim.as_ref().map(|c| c.location.as_str()))
            .and_then(|mut frame| {
                frame.value = method.encode(frame.value)?;
                Ok(frame)
            });
        // The caller publishes the complete object before checking this result.
        // Native Open writes even when handle-key projection or pointer size fails.
        Ok(Prepared { frame, claim })
    }
    fn length(&self) -> usize {
        self.key.len() + self.value.len() + 24 + RECORD_OVERHEAD
    }
    fn handle_only(self, location: Option<&str>) -> Result<Self> {
        let mut key: Header = serde_json::from_slice(&self.key)?;
        let mut value: RowValue =
            serde_json::from_slice(&self.value).context("invalid Open row payload")?;
        for columns in [&mut value.u, &mut value.d].into_iter().flatten() {
            columns.0.retain(|(_, column)| column.h == Some(true));
            if columns.0.is_empty() {
                return Err(config::invalid_data());
            }
        }
        if let Some(before) = &mut value.p {
            before.0.retain(|(_, column)| column.h == Some(true));
        }
        key.ohk = Some(true);
        let partition = if location.is_some() {
            key.ptn.take()
        } else {
            None
        };
        let mut key = serde_json::to_vec(&key)?;
        if let Some(location) = location {
            // The pinned writer emits ohk twice, with false last. Keep both
            // fields, including their bytes in the native size calculation.
            key.pop();
            key.extend_from_slice(b",\"ohk\":false,\"ccl\":");
            serde_json::to_writer(&mut key, location)?;
            if let Some(id) = partition {
                key.extend_from_slice(b",\"ptn\":");
                serde_json::to_writer(&mut key, &id)?;
            }
            key.push(b'}');
        }
        Ok(Self {
            key,
            value: serde_json::to_vec(&value)?,
            log_info: self.log_info,
        })
    }
    pub fn ddl(db: &str, table: &str, ts: u64, kind: u64, query: &str) -> Result<Self> {
        let key = Header {
            ts,
            scm: Some(db.into()),
            tbl: Some(table.into()),
            t: 2,
            ohk: None,
            ptn: None,
        };
        Ok(Self {
            key: serde_json::to_vec(&key)?,
            value: serde_json::to_vec(&json!({"q":query,"t":kind}))?,
            log_info: Some(crate::message::MessageLogInfo {
                ddl: Some(crate::message::DdlLogInfo {
                    query: query.into(),
                    start_ts: 0,
                    commit_ts: ts,
                }),
                ..Default::default()
            }),
        })
    }
    pub fn resolved(ts: u64) -> Result<Self> {
        Ok(Self {
            key: serde_json::to_vec(&Header {
                ts,
                scm: None,
                tbl: None,
                t: 3,
                ohk: None,
                ptn: None,
            })?,
            value: Vec::new(),
            log_info: Some(crate::message::MessageLogInfo {
                checkpoint: Some(crate::message::CheckpointLogInfo { commit_ts: ts }),
                ..Default::default()
            }),
        })
    }
}
pub(crate) struct Prepared {
    pub frame: Result<Frame>,
    pub claim: Option<crate::claim_check::Claim>,
}
impl Prepared {
    pub fn finish(self, max: usize) -> Result<Frame> {
        let frame = self.frame?;
        if frame.length() > max {
            return Err(TooLarge(frame.length(), max).into());
        }
        Ok(frame)
    }
}
fn enhanced(frame: Frame) -> Packet {
    let mut key = 1u64.to_be_bytes().to_vec();
    key.extend((frame.key.len() as u64).to_be_bytes());
    key.extend(frame.key);
    let mut value = (frame.value.len() as u64).to_be_bytes().to_vec();
    value.extend(frame.value);
    Packet {
        key,
        value,
        claim: None,
        tombstone: false,
        rows_count: frame
            .log_info
            .as_ref()
            .and_then(|i| i.rows.as_ref())
            .map_or(0, |r| r.len() as i64),
        log_info: frame.log_info,
        callback: None,
    }
}
pub(crate) fn control(mut frame: Frame, compression: Compression) -> Result<Packet> {
    if !frame.value.is_empty() {
        frame.value = compression.encode(frame.value)?;
    }
    Ok(enhanced(frame))
}
fn wire_value(column: &crate::codec::Column, value: &Value) -> Result<Value> {
    if value.is_null() {
        return Ok(Value::Null);
    }
    if column.tp == 245 {
        return Ok(Value::String(crate::json::checksum_from_text(
            value
                .as_str()
                .context("Open JSON column must contain JSON text")?,
        )?));
    }
    if matches!(column.tp, 15 | 253 | 254) && column.flag & 128 != 0 {
        // Shared wire values keep lossless hexadecimal bytes. Only Open's
        // producer boundary applies strconv.Quote and removes its outer quotes.
        let bytes = decoder::unquote(
            value
                .as_str()
                .context("Open binary column must be a string")?,
        )?;
        let quoted = crate::replica_validation::go_quote::quote_bytes(&bytes);
        return Ok(Value::String(quoted[1..quoted.len() - 1].to_owned()));
    }
    Ok(value.clone())
}

fn columns(
    table: &Table,
    values: &[Value],
    selector: Option<&crate::filter::ColumnFilter>,
    column_flags: Option<&std::collections::BTreeMap<String, u64>>,
) -> Result<Columns> {
    ensure!(
        values.len() == table.columns.len(),
        "wire column count mismatch"
    );
    let flags = match column_flags {
        Some(flags) => table
            .columns
            .iter()
            .map(|c| flags.get(&c.name).copied().unwrap_or(0))
            .collect(),
        None => table.wire_flags()?,
    };
    let mut columns = Vec::new();
    for (i, (column, value)) in table.columns.iter().zip(values).enumerate() {
        if column.virtual_generated() || selector.is_some_and(|s| !s.matches(&column.name)) {
            continue;
        }
        columns.push((
            column.name.clone(),
            ColumnValue {
                t: column.tp,
                h: table.keys.iter().any(|(key, _)| *key == i).then_some(true),
                f: flags[i],
                v: wire_value(column, value)?,
            },
        ));
    }
    ensure!(!columns.is_empty(), "row has no visible stored columns");
    Ok(Columns(columns))
}
pub fn row(
    table: &Table,
    row: &Row,
    selector: Option<&crate::filter::ColumnFilter>,
) -> Result<Option<Frame>> {
    let before = if row.old_value.is_empty() {
        None
    } else {
        Some(table.wire_values(&row.key, &row.old_value)?)
    };
    let after = if row.op_type == 2 {
        None
    } else {
        ensure!(row.op_type == 1, "unknown row operation");
        Some(table.wire_values(&row.key, &row.value)?)
    };
    if after.is_none() && before.is_none() {
        return Ok(None);
    }
    if before.is_some() && before == after {
        return Ok(None);
    }
    let partition = if table.partition.is_some() {
        ensure!(row.key.len() >= 9, "missing physical table ID");
        Some((u64::from_be_bytes(row.key[1..9].try_into()?) ^ (1 << 63)) as i64)
    } else {
        None
    };
    let mut frame = Frame::row(
        table,
        row.commit_ts,
        partition,
        after.as_deref(),
        before.as_deref(),
        selector,
    )?;
    if let Some(rows) = frame.log_info.as_mut().and_then(|info| info.rows.as_mut()) {
        for info in rows {
            info.start_ts = row.start_ts;
        }
    }
    Ok(Some(frame))
}
/// One Kafka record starts with a version. Every row has independent key/value
/// length prefixes; only data frames may be batched by the caller.
pub fn packets(frames: Vec<Frame>, max_bytes: usize, max_rows: usize) -> Result<Vec<Packet>> {
    ensure!(max_rows > 0, "max-batch-size must be positive");
    let mut packets = Vec::new();
    let mut current = Packet {
        key: 1u64.to_be_bytes().to_vec(),
        value: Vec::new(),
        claim: None,
        tombstone: false,
        ..Default::default()
    };
    let mut events = Vec::with_capacity(frames.len());
    let mut count = 0;
    for frame in frames {
        let size = frame.length();
        if size > max_bytes {
            return Err(TooLarge(size, max_bytes).into());
        }
        if count > 0
            && (count >= max_rows
                || current.key.len()
                    + current.value.len()
                    + 16
                    + frame.key.len()
                    + frame.value.len()
                    + RECORD_OVERHEAD
                    > max_bytes)
        {
            current.rows_count = count as i64;
            packets.push(current);
            current = Packet {
                key: 1u64.to_be_bytes().to_vec(),
                value: Vec::new(),
                claim: None,
                tombstone: false,
                ..Default::default()
            };
            count = 0;
        }
        current
            .key
            .extend_from_slice(&(frame.key.len() as u64).to_be_bytes());
        current.key.extend(frame.key);
        current
            .value
            .extend_from_slice(&(frame.value.len() as u64).to_be_bytes());
        current.value.extend(frame.value);
        events.push(
            frame
                .log_info
                .and_then(|info| info.rows)
                .and_then(|mut rows| (!rows.is_empty()).then(|| rows.remove(0))),
        );
        count += 1;
    }
    if count > 0 {
        current.rows_count = count as i64;
        packets.push(current);
    }
    if let Some(error) = crate::message::attach_message_log_info(&mut packets, &events) {
        anyhow::bail!(error);
    }
    Ok(packets)
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod large_tests;

pub(crate) mod decoder;
