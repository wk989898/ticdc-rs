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
    #[cfg(test)]
    pub fn row(
        table: &Table,
        ts: u64,
        partition: Option<i64>,
        after: Option<&[Value]>,
        before: Option<&[Value]>,
        selector: Option<&crate::filter::ColumnFilter>,
    ) -> Result<Self> {
        RowEncoder::new(table, selector, &Default::default()).encode(ts, partition, after, before)
    }

    #[cfg(test)]
    pub(crate) fn row_with_column_flags(
        table: &Table,
        ts: u64,
        partition: Option<i64>,
        after: Option<&[Value]>,
        before: Option<&[Value]>,
        selector: Option<&crate::filter::ColumnFilter>,
        column_flags: Option<&crate::compat::collections::BTreeMap<String, u64>>,
    ) -> Result<Self> {
        let plans = crate::mq::plans::Plans::default();
        if let Some(flags) = column_flags {
            let flags: Vec<_> = table
                .columns
                .iter()
                .map(|c| flags.get(&c.name).copied().unwrap_or(0))
                .collect();
            let _ = plans.open.set(Projection::new(table, selector, &flags)?);
        }
        let mut encoder = RowEncoder::new(table, selector, &plans);
        encoder.encode(ts, partition, after, before)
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
fn wire_value<'a>(
    column: &crate::codec::Column,
    value: &'a Value,
) -> Result<std::borrow::Cow<'a, Value>> {
    if value.is_null() {
        return Ok(std::borrow::Cow::Borrowed(value));
    }
    if column.tp == 245 {
        return Ok(std::borrow::Cow::Owned(Value::String(
            crate::json::wire_text(
                value
                    .as_str()
                    .context("Open JSON column must contain JSON text")?,
            )?,
        )));
    }
    if matches!(column.tp, 15 | 253 | 254) && column.flag & 128 != 0 {
        // Shared wire values keep lossless hexadecimal bytes. Only Open's
        // producer boundary applies strconv.Quote and removes its outer quotes.
        let bytes = decoder::unquote(
            value
                .as_str()
                .context("Open binary column must be a string")?,
        )?;
        let quoted = crate::compat::escape::quote_bytes(&bytes);
        return Ok(std::borrow::Cow::Owned(Value::String(
            quoted[1..quoted.len() - 1].to_owned(),
        )));
    }
    Ok(std::borrow::Cow::Borrowed(value))
}

/// Each prefix includes the escaped column name and its invariant metadata.
/// Offsets refer to the table's physical column order, including for updates.
pub(crate) struct Projection {
    fields: Vec<(usize, Vec<u8>)>,
    image_size: usize,
}

impl Projection {
    fn new(
        table: &Table,
        selector: Option<&crate::filter::ColumnFilter>,
        flags: &[u64],
    ) -> Result<Self> {
        use std::io::Write;
        let mut fields = Vec::new();
        let mut image_size = 2;
        for (i, col) in table.columns.iter().enumerate() {
            if col.virtual_generated() || selector.is_some_and(|s| !s.matches(&col.name)) {
                continue;
            }
            let mut prefix = Vec::with_capacity(col.name.len() + 40);
            if !fields.is_empty() {
                prefix.push(b',');
            }
            serde_json::to_writer(&mut prefix, &col.name)?;
            write!(prefix, r#":{{"t":{},"#, col.tp)?;
            if table.keys.iter().any(|(key, _)| *key == i) {
                prefix.extend_from_slice(br#""h":true,"#);
            }
            write!(prefix, r#""f":{},"v":"#, flags[i])?;
            image_size += prefix.len() + 9;
            fields.push((i, prefix));
        }
        ensure!(!fields.is_empty(), "row has no visible stored columns");
        Ok(Self { fields, image_size })
    }

    fn write_image<T: crate::codec::WireCell>(
        &self,
        out: &mut Vec<u8>,
        table: &Table,
        values: &[T],
    ) -> Result<()> {
        ensure!(
            values.len() == table.columns.len(),
            "wire column count mismatch"
        );
        out.push(b'{');
        for (index, prefix) in &self.fields {
            out.extend_from_slice(prefix);
            let column = &table.columns[*index];
            let value = &values[*index];
            if let Some(raw) = value.raw_bytes() {
                if matches!(column.tp, 249..=252) {
                    // Base64 has no JSON escape characters.
                    use base64::{engine::general_purpose::STANDARD, Engine};
                    out.push(b'"');
                    let start = out.len();
                    out.resize(start + raw.len().div_ceil(3) * 4, 0);
                    STANDARD.encode_slice(raw, &mut out[start..])?;
                    out.push(b'"');
                } else {
                    let quoted = crate::compat::escape::quote_bytes(raw);
                    serde_json::to_writer(&mut *out, &quoted[1..quoted.len() - 1])?;
                }
            } else if column.tp == 245
                || (matches!(column.tp, 15 | 253 | 254) && column.flag & 128 != 0)
            {
                let input = value.json();
                serde_json::to_writer(&mut *out, wire_value(column, &input)?.as_ref())?;
            } else {
                serde_json::to_writer(&mut *out, value)?;
            }
            out.push(b'}');
        }
        out.push(b'}');
        Ok(())
    }

    fn encode<T: crate::codec::WireCell>(
        &self,
        table: &Table,
        after: Option<&[T]>,
        before: Option<&[T]>,
    ) -> Result<Vec<u8>> {
        let images = usize::from(after.is_some()) + usize::from(before.is_some());
        let mut out = crate::message::buffer::take(12 + self.image_size * images);
        if let Some(after) = after {
            out.extend_from_slice(br#"{"u":"#);
            self.write_image(&mut out, table, after)?;
            if let Some(before) = before {
                out.extend_from_slice(br#","p":"#);
                self.write_image(&mut out, table, before)?;
            }
        } else if let Some(before) = before {
            out.extend_from_slice(br#"{"d":"#);
            self.write_image(&mut out, table, before)?;
        } else {
            anyhow::bail!("row frame has no data");
        }
        out.push(b'}');
        Ok(out)
    }
}
#[cfg(test)]
pub fn row(
    table: &Table,
    row: &Row,
    selector: Option<&crate::filter::ColumnFilter>,
) -> Result<Option<Frame>> {
    let mut buffers = crate::codec::TypedBuffers::default();
    let images = buffers.decode(table, row)?;
    RowEncoder::new(table, selector, &Default::default()).row(row, images)
}

/// Only build the version's column projection once a row survives filtering.
pub(crate) struct RowEncoder<'a> {
    table: &'a Table,
    selector: Option<&'a crate::filter::ColumnFilter>,
    plans: &'a crate::mq::plans::Plans,
}

impl<'a> RowEncoder<'a> {
    pub(crate) fn new(
        table: &'a Table,
        selector: Option<&'a crate::filter::ColumnFilter>,
        plans: &'a crate::mq::plans::Plans,
    ) -> Self {
        Self {
            table,
            selector,
            plans,
        }
    }
    pub(crate) fn encode<T: crate::codec::WireCell>(
        &mut self,
        ts: u64,
        partition: Option<i64>,
        after: Option<&[T]>,
        before: Option<&[T]>,
    ) -> Result<Frame> {
        let (table, selector) = (self.table, self.selector);
        let projection = crate::mq::plans::prepare(&self.plans.open, || {
            Projection::new(table, selector, &table.wire_flags())
        })?;
        let key = Header {
            ts,
            scm: Some(table.target_db().into()),
            tbl: Some(table.target_name().into()),
            t: 1,
            ohk: None,
            ptn: partition,
        };
        let mut encoded_key = crate::message::buffer::take(128);
        serde_json::to_writer(&mut encoded_key, &key)?;
        Ok(Frame {
            key: encoded_key,
            value: projection.encode(table, after, before)?,
            log_info: Some(crate::message::MessageLogInfo {
                rows: Some(vec![crate::message::RowLogInfo::from_values(
                    table, 0, ts, after, before,
                )?]),
                ..Default::default()
            }),
        })
    }

    pub(crate) fn row(
        &mut self,
        row: &Row,
        images: crate::codec::WireImages<'_, crate::codec::Datum<'_>>,
    ) -> Result<Option<Frame>> {
        let table = self.table;
        let crate::codec::WireImages { before, after } = images;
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
        let mut frame = self.encode(row.commit_ts, partition, after, before)?;
        if let Some(rows) = frame.log_info.as_mut().and_then(|info| info.rows.as_mut()) {
            for info in rows {
                info.start_ts = row.start_ts;
            }
        }
        Ok(Some(frame))
    }
}
#[cfg(test)]
pub fn packets(frames: Vec<Frame>, max_bytes: usize, max_rows: usize) -> Result<Vec<Packet>> {
    batched_packets(frames, max_bytes, max_bytes, max_rows)
}

#[cfg(test)]
pub(crate) fn batched_packets(
    frames: Vec<Frame>,
    max_bytes: usize,
    max_batch_bytes: usize,
    max_rows: usize,
) -> Result<Vec<Packet>> {
    let mut builder = PacketBuilder::new(max_bytes, max_batch_bytes, max_rows)?;
    for frame in frames {
        builder.push(frame)?;
    }
    Ok(builder.finish())
}

/// The record limit applies to every frame. The smaller batching limit
/// applies when adding a second or subsequent frame to a record.
pub(crate) struct PacketBuilder {
    packets: Vec<Packet>,
    max_bytes: usize,
    batch_limit: usize,
    max_rows: usize,
}

impl PacketBuilder {
    pub(crate) fn new(max_bytes: usize, max_batch_bytes: usize, max_rows: usize) -> Result<Self> {
        ensure!(max_rows > 0, "max-batch-size must be positive");
        Ok(Self {
            packets: Vec::new(),
            max_bytes,
            batch_limit: max_bytes.min(max_batch_bytes),
            max_rows,
        })
    }

    pub(crate) fn push(&mut self, frame: Frame) -> Result<()> {
        let size = frame.length();
        if size > self.max_bytes {
            return Err(TooLarge(size, self.max_bytes).into());
        }
        if self.packets.last().is_none_or(|packet| {
            packet.rows_count as usize >= self.max_rows
                || packet.key.len()
                    + packet.value.len()
                    + 16
                    + frame.key.len()
                    + frame.value.len()
                    + RECORD_OVERHEAD
                    > self.batch_limit
        }) {
            let mut key = crate::message::buffer::take(frame.key.len() + 16);
            key.extend_from_slice(&1u64.to_be_bytes());
            self.packets.push(Packet {
                key,
                value: crate::message::buffer::take(frame.value.len() + 8),
                ..Default::default()
            });
        }
        let packet = self.packets.last_mut().unwrap();
        for (out, bytes) in [
            (&mut packet.key, frame.key),
            (&mut packet.value, frame.value),
        ] {
            out.extend_from_slice(&(bytes.len() as u64).to_be_bytes());
            out.extend_from_slice(&bytes);
            crate::message::buffer::recycle(bytes);
        }
        if let Some(row) = frame
            .log_info
            .and_then(|info| info.rows)
            .and_then(|v| v.into_iter().next())
        {
            packet
                .log_info
                .get_or_insert_with(Default::default)
                .rows
                .get_or_insert_with(Vec::new)
                .push(row);
        }
        packet.rows_count += 1;
        Ok(())
    }

    pub(crate) fn finish(self) -> Vec<Packet> {
        self.packets
    }
}

pub(crate) mod decoder;

#[cfg(test)]
mod config_tests {
    use super::*;

    fn table() -> Table {
        let original: Value =
            include_str!("../../../tests/fixtures/original-open-native-types.jsonl")
                .lines()
                .map(|l| serde_json::from_str::<Value>(l).unwrap())
                .find(|r| r["root"] == "TestIntegerTypes")
                .unwrap();
        let mut schema = original["rows"][0]["table_info"].clone();
        schema["cols"].as_array_mut().unwrap().truncate(3);
        Table::from_value(&schema, "test", "t").unwrap()
    }
    fn row(after: Option<&[Value]>, before: Option<&[Value]>) -> Frame {
        Frame::row(&table(), 42, Some(99), after, before, None).unwrap()
    }
    fn body(frame: &Frame) -> Value {
        serde_json::from_slice(&frame.value).unwrap()
    }

    #[test]
    fn updated_old_columns_preserve_null_transitions_and_complete_after_image() {
        let before = [json!(1), Value::Null, json!(2)];
        let after = [json!(1), json!(5), Value::Null];
        let config = Config {
            only_output_updated_columns: true,
            ..Default::default()
        };
        let original = row(Some(&after), Some(&before));
        let key = original.key.clone();
        let projected = original.configured(&config).unwrap();
        assert_eq!(projected.key, key);
        let value = body(&projected);
        assert_eq!(value["u"].as_object().unwrap().len(), 3);
        assert_eq!(value["p"].as_object().unwrap().len(), 2);
        assert!(value["p"].get("id").is_none());
        assert_eq!(value["p"]["a"]["v"], Value::Null);
        assert_eq!(value["p"]["b"]["v"], 2);
        let [packet]: [_; 1] = packets(vec![projected], 1024, 16)
            .unwrap()
            .try_into()
            .unwrap_or_else(|_| panic!("one packet"));
        let mut decoder = decoder::Decoder::new(Compression::None, 1024 * 1024).unwrap();
        decoder.add_key_value(&packet.key, &packet.value).unwrap();
        assert_eq!(decoder.has_next().unwrap(), Some(decoder::MessageType::Row));
        let decoder::Event::Row(decoded) = decoder.next_event().unwrap() else {
            panic!("row")
        };
        let old = decoded.before.unwrap();
        assert_eq!(old.len(), 3);
        assert_eq!(
            old.iter().find(|c| c.name == "id").unwrap().value,
            decoder::Scalar::Signed(1)
        );
        assert_eq!(
            old.iter().find(|c| c.name == "a").unwrap().value,
            decoder::Scalar::Null
        );
        assert_eq!(
            old.iter().find(|c| c.name == "b").unwrap().value,
            decoder::Scalar::Unsigned(2)
        );
    }

    #[test]
    fn updated_columns_match_by_name_and_keep_preimage_order() {
        let config = Config {
            only_output_updated_columns: true,
            ..Default::default()
        };
        let after = [json!(1), json!(2), json!(3)];
        let before = [json!(9), json!(2), json!(1)];
        for sparse in [false, true] {
            let mut frame = row(Some(&after), Some(&before));
            let mut value: RowValue = serde_json::from_slice(&frame.value).unwrap();
            let old = &mut value.p.as_mut().unwrap().0;
            old.reverse();
            if sparse {
                old.retain(|(name, _)| name != "a");
            }
            frame.value = serde_json::to_vec(&value).unwrap();

            let projected = frame.configured(&config).unwrap();
            let value: RowValue = serde_json::from_slice(&projected.value).unwrap();
            let old = value.p.unwrap().0;
            assert_eq!(old.len(), 2);
            assert_eq!(old[0].0, "b");
            assert_eq!(old[0].1.v, 1);
            assert_eq!(old[1].0, "id");
            assert_eq!(old[1].1.v, 9);
        }
    }

    #[test]
    fn old_value_and_delete_projection_apply_to_their_own_row_kinds() {
        let before = [json!(1), json!(2), json!(3)];
        let after = [json!(1), json!(4), json!(3)];
        let config = Config {
            output_old_value: false,
            delete_only_handle_key_columns: true,
            ..Default::default()
        };
        let update = row(Some(&after), Some(&before))
            .configured(&config)
            .unwrap();
        assert!(body(&update).get("p").is_none());
        assert_eq!(body(&update)["u"].as_object().unwrap().len(), 3);
        let insert = row(Some(&after), None).configured(&config).unwrap();
        assert_eq!(body(&insert)["u"].as_object().unwrap().len(), 3);
        let delete = row(None, Some(&before)).configured(&config).unwrap();
        assert_eq!(body(&delete)["d"].as_object().unwrap().len(), 1);
        assert_eq!(body(&delete)["d"]["id"]["v"], 1);
        assert!(serde_json::from_slice::<Value>(&delete.key)
            .unwrap()
            .get("ohk")
            .is_none());
        let mut no_handle = table();
        no_handle.keys.clear();
        let invalid = Frame::row(&no_handle, 42, None, None, Some(&before), None)
            .unwrap()
            .configured(&config)
            .err()
            .unwrap();
        assert!(invalid.is::<InvalidData>() && invalid.is::<crate::ddl::Fatal>());
        let large = Frame::row(&no_handle, 42, None, Some(&after), None, None)
            .unwrap()
            .handle_only(None)
            .err()
            .unwrap();
        assert!(large.is::<InvalidData>() && large.is::<crate::ddl::Fatal>());
    }

    #[test]
    fn unchanged_old_image_remains_empty_and_handle_projection_accepts_it() {
        let after = [json!(1), json!(2), json!(3)];
        let config = Config {
            only_output_updated_columns: true,
            ..Default::default()
        };
        let frame = row(Some(&after), Some(&after)).configured(&config).unwrap();
        assert_eq!(body(&frame)["p"], json!({}));
        let projected = frame.handle_only(None).unwrap();
        assert_eq!(body(&projected)["p"], json!({}));
        assert_eq!(body(&projected)["u"].as_object().unwrap().len(), 1);
        assert_eq!(
            serde_json::from_slice::<Value>(&projected.key).unwrap()["ohk"],
            true
        );
    }

    #[test]
    fn native_binding_preserves_first_query_value_file_merge_and_legacy_serialization() {
        let uri = "kafka://broker/events?protocol=open-protocol";
        let legacy = crate::kafka::Spec::parse(uri, vec![]).unwrap();
        let encoded = serde_json::to_value(&legacy).unwrap();
        assert!(encoded.get("open").is_none());
        assert_eq!(
            serde_json::from_value::<crate::kafka::Spec>(encoded).unwrap(),
            legacy
        );
        for value in ["1", "t", "T", "TRUE", "true", "True"] {
            let parsed = crate::kafka::Spec::parse(
                &format!(
                    "{uri}&only-output-updated-columns={value}&only-output-updated-columns=false"
                ),
                vec![],
            )
            .unwrap();
            assert!(parsed.open.only_output_updated_columns);
        }
        let replica = json!({"sink":{"open":{"output_old_value":false},"only_output_updated_columns":true,"delete_only_output_handle_key_columns":true}});
        let crate::mq::Spec::Kafka(bound) = crate::mq::Spec::native(
            &format!("{uri}&only-output-updated-columns=false"),
            &replica,
        )
        .unwrap() else {
            panic!("Kafka")
        };
        assert_eq!(
            bound.open,
            Config {
                output_old_value: false,
                only_output_updated_columns: true,
                delete_only_handle_key_columns: true
            }
        );
        let mut forbidden = replica.clone();
        forbidden["force_replicate"] = json!(true);
        assert!(crate::mq::Spec::native(uri, &forbidden)
            .unwrap_err()
            .to_string()
            .contains("ErrCodecInvalidConfig"));
        assert!(
            !Config::configured(uri, Some(&json!({"sink":{"open":{}}})))
                .unwrap()
                .output_old_value
        );
        assert!(
            Config::configured(&format!("{uri}&only-output-updated-columns=invalid"), None)
                .is_err()
        );
    }

    #[test]
    fn old_value_projection_precedes_message_sizing_and_compression() {
        let mut table = table();
        table.columns[1].tp = 15;
        table.columns[1].flag = 0;
        let after = [json!(1), json!("new"), json!(3)];
        let before = [json!(1), json!("old".repeat(10_000)), json!(3)];
        let original = Frame::row(&table, 42, None, Some(&after), Some(&before), None).unwrap();
        assert!(original.prepare(None, 512).err().unwrap().is::<TooLarge>());
        let config = Config {
            output_old_value: false,
            ..Default::default()
        };
        let projected = Frame::row(&table, 42, None, Some(&after), Some(&before), None)
            .unwrap()
            .configured(&config)
            .unwrap();
        assert!(projected.length() < 512);
        let spec = Spec {
            compression: Compression::Snappy,
            handle_key_only: false,
            claim_check: None,
        };
        let projected = projected
            .prepare(Some(&spec), 512)
            .unwrap()
            .finish(512)
            .unwrap();
        let [packet]: [_; 1] = packets(vec![projected], 512, 16)
            .unwrap()
            .try_into()
            .unwrap_or_else(|_| panic!("one packet"));
        let mut decoder = decoder::Decoder::new(Compression::Snappy, 1024 * 1024).unwrap();
        decoder.add_key_value(&packet.key, &packet.value).unwrap();
        assert_eq!(decoder.has_next().unwrap(), Some(decoder::MessageType::Row));
        let decoder::Event::Row(decoded) = decoder.next_event().unwrap() else {
            panic!("row")
        };
        assert!(decoded.before.is_none() && decoded.columns.len() == 3);
    }
}

#[cfg(test)]
mod contract_tests {
    //! Replays original calls against the production Open codec and consumer.
    use super::*;
    use crate::compat::collections::BTreeMap;
    use base64::{engine::general_purpose::STANDARD, Engine};
    use decoder::{Decoder, Event, MessageType, RowChange, RowKind, Scalar, SharedTables};

    fn records(root: &str) -> Vec<Value> {
        include_str!("../../../tests/fixtures/original-open-contract.jsonl")
            .lines()
            .map(|l| serde_json::from_str::<Value>(l).unwrap())
            .filter(|r| r["root"] == root)
            .collect()
    }
    fn bytes(value: &Value) -> Vec<u8> {
        STANDARD.decode(value.as_str().unwrap()).unwrap()
    }
    fn config(raw: &Value) -> Config {
        Config {
            output_old_value: raw["OpenOutputOldValue"].as_bool().unwrap(),
            only_output_updated_columns: raw["OnlyOutputUpdatedColumns"].as_bool().unwrap(),
            delete_only_handle_key_columns: raw["DeleteOnlyHandleKeyColumns"].as_bool().unwrap(),
        }
    }
    fn compression(raw: &Value) -> Compression {
        serde_json::from_value(
            raw["LargeMessageHandle"]["large-message-handle-compression"].clone(),
        )
        .unwrap()
    }
    fn large(raw: &Value) -> Option<Spec> {
        let method = compression(raw);
        let option = raw["LargeMessageHandle"]["large-message-handle-option"]
            .as_str()
            .unwrap();
        assert!(matches!(option, "none" | "handle-key-only"));
        (method != Compression::None || option == "handle-key-only").then_some(Spec {
            compression: method,
            handle_key_only: option == "handle-key-only",
            claim_check: None,
        })
    }
    fn values(table: &Table, row: &Value) -> Option<Vec<Value>> {
        if row.is_null() {
            return None;
        }
        let mut key = table.prefix.clone();
        key.extend_from_slice(&(row["handle"].as_i64().unwrap() as u64 ^ (1 << 63)).to_be_bytes());
        Some(table.wire_values(&key, &bytes(&row["row_v2"])).unwrap())
    }
    fn input(raw: &Value, flags: Option<&Value>) -> Result<Frame> {
        let mut table = Table::from_value_mode(
            &raw["table_info"],
            raw["source_schema"].as_str().unwrap(),
            raw["source_table"].as_str().unwrap(),
            true,
        )?;
        table.set_target(crate::table_route::Name::new(
            raw["target_schema"].as_str().unwrap(),
            raw["target_table"].as_str().unwrap(),
        ))?;
        let selected = raw["selected"]
            .as_object()
            .unwrap()
            .iter()
            .filter(|(_, v)| v.as_bool() == Some(true))
            .map(|(n, _)| n.clone())
            .collect::<Vec<_>>();
        let selector = crate::filter::ColumnFilter::compile(&selected)?;
        let after = values(&table, &raw["after"]);
        let before = values(&table, &raw["before"]);
        let flags = flags.map(|f| {
            f.as_object()
                .unwrap()
                .iter()
                .map(|(n, v)| (n.clone(), v.as_u64().unwrap()))
                .collect::<BTreeMap<_, _>>()
        });
        Frame::row_with_column_flags(
            &table,
            raw["commit_ts"].as_u64().unwrap(),
            raw["is_partition"]
                .as_bool()
                .unwrap()
                .then(|| raw["physical_table_id"].as_i64().unwrap()),
            after.as_deref(),
            before.as_deref(),
            Some(&selector),
            flags.as_ref(),
        )
    }
    fn check_error(result: Result<Frame>, expected: &Value) -> Option<Frame> {
        if expected.is_null() {
            return Some(result.unwrap());
        }
        let error = result.err().expect("original call rejected this input");
        assert_eq!(
            error.is::<TooLarge>(),
            expected["message_too_large"].as_bool().unwrap()
        );
        assert_eq!(
            error.is::<InvalidData>(),
            expected["invalid_data"].as_bool().unwrap()
        );
        None
    }
    fn packet_rows(packet: &Packet) -> usize {
        let mut decoder = Decoder::new(Compression::None, 16 * 1024 * 1024).unwrap();
        decoder.add_key_value(&packet.key, &packet.value).unwrap();
        let mut count = 0;
        while decoder.has_next().unwrap().is_some() {
            assert!(matches!(decoder.next_event().unwrap(), Event::Row(_)));
            count += 1
        }
        count
    }
    fn packet(actual: &Packet, expected: &Value) {
        assert_eq!(
            actual.key,
            bytes(&expected["key"]),
            "exact original key bytes"
        );
        assert_eq!(
            actual.value,
            bytes(&expected["value"]),
            "exact original value bytes"
        );
        assert_eq!(
            actual.key.len() + actual.value.len() + RECORD_OVERHEAD,
            expected["length"].as_u64().unwrap() as usize
        );
    }
    fn cells(row: &Value) -> BTreeMap<u64, Option<Vec<u8>>> {
        let raw = bytes(&row["row_v2"]);
        assert_eq!(&raw[..2], &[128, 0]);
        let n = u16::from_le_bytes(raw[2..4].try_into().unwrap()) as usize;
        let null = u16::from_le_bytes(raw[4..6].try_into().unwrap()) as usize;
        let ids = &raw[6..6 + n + null];
        let start = 6 + n + null + 2 * n;
        let mut out = BTreeMap::new();
        let mut last = 0;
        for (i, id) in ids.iter().enumerate() {
            let cell = if i < n {
                let end = u16::from_le_bytes(
                    raw[6 + n + null + 2 * i..8 + n + null + 2 * i]
                        .try_into()
                        .unwrap(),
                ) as usize;
                let v = raw[start + last..start + end].to_vec();
                last = end;
                Some(v)
            } else {
                None
            };
            assert!(out.insert(u64::from(*id), cell).is_none());
        }
        assert_eq!(start + last, raw.len());
        out
    }
    fn columns(actual: &[decoder::Column], expected: &Value) -> usize {
        let source = expected["columns"].as_array().unwrap();
        assert_eq!(actual.len(), source.len());
        let cells = cells(expected);
        for original in source {
            let column = actual
                .iter()
                .find(|c| c.name == original["name"].as_str().unwrap())
                .unwrap();
            assert_eq!(column.mysql_type, original["type"].as_u64().unwrap());
            let cell = cells[&original["id"].as_u64().unwrap()].as_deref();
            match &column.value {
                Scalar::Null => assert!(original["value"].is_null() && cell.is_none()),
                Scalar::Signed(v) => assert_eq!(Some(*v), original["value"].as_i64()),
                Scalar::Unsigned(v) => assert_eq!(Some(*v), original["value"].as_u64()),
                Scalar::Bytes(v) | Scalar::Json(v) => assert_eq!(Some(v.as_slice()), cell),
                Scalar::Decimal(v) => assert_eq!(v, original["source_text"].as_str().unwrap()),
                other => panic!("unexpected original remaining-root scalar {other:?}"),
            }
        }
        source.len()
    }
    fn kind(value: &Value) -> RowKind {
        match value.as_u64().unwrap() {
            0 => RowKind::Delete,
            1 => RowKind::Insert,
            2 => RowKind::Update,
            _ => panic!("row kind"),
        }
    }
    fn change(actual: &RowChange, before: &Value, after: &Value) -> usize {
        let mut fields = 0;
        if after.is_null() {
            assert_eq!(actual.kind, RowKind::Delete);
            assert!(actual.before.is_none());
            fields += columns(&actual.columns, before)
        } else {
            fields += columns(&actual.columns, after);
            if before.is_null() {
                assert_eq!(actual.kind, RowKind::Insert);
                assert!(actual.before.is_none())
            } else {
                assert_eq!(actual.kind, RowKind::Update);
                fields += columns(actual.before.as_ref().unwrap(), before)
            }
        }
        fields
    }
    fn row(actual: &RowChange, expected: &Value) -> usize {
        assert_eq!(actual.table_id, expected["table_id"].as_i64().unwrap());
        assert_eq!(actual.commit_ts, expected["commit_ts"].as_u64().unwrap());
        assert_eq!(actual.schema, expected["schema"].as_str().unwrap());
        assert_eq!(actual.table, expected["table"].as_str().unwrap());
        let rows = expected["rows"].as_array().unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(actual.kind, kind(&rows[0]["row_type"]));
        let indices = expected["table_info"]["index_info"]
            .as_array()
            .map(Vec::as_slice)
            .unwrap_or_default();
        assert_eq!(actual.indices.len(), indices.len());
        for (index, reference) in actual.indices.iter().zip(indices) {
            assert_eq!(index.id, reference["id"].as_i64().unwrap());
            assert_eq!(index.name, reference["idx_name"]["O"].as_str().unwrap());
            assert_eq!(index.primary, reference["is_primary"].as_bool().unwrap());
            assert_eq!(index.unique, reference["is_unique"].as_bool().unwrap());
            let cols = reference["idx_cols"].as_array().unwrap();
            assert_eq!(index.columns.len(), cols.len());
            for (a, b) in index.columns.iter().zip(cols) {
                assert_eq!(a.name, b["name"]["O"].as_str().unwrap());
                assert_eq!(a.offset, b["offset"].as_u64().unwrap() as usize)
            }
        }
        change(actual, &rows[0]["before"], &rows[0]["after"])
    }
    fn ddl(actual: Event, expected: &Value) {
        let Event::Ddl {
            commit_ts,
            schema,
            table,
            query,
            action,
            blocked,
            extra_schema,
            extra_table,
        } = actual
        else {
            panic!("DDL")
        };
        assert_eq!(commit_ts, expected["commit_ts"].as_u64().unwrap());
        assert_eq!(schema, expected["schema"].as_str().unwrap());
        assert_eq!(table, expected["table"].as_str().unwrap());
        assert_eq!(query, expected["query"].as_str().unwrap());
        assert_eq!(action, expected["type"].as_u64().unwrap());
        assert_eq!(
            extra_schema.as_deref().unwrap_or_default(),
            expected["extra_schema"].as_str().unwrap()
        );
        assert_eq!(
            extra_table.as_deref().unwrap_or_default(),
            expected["extra_table"].as_str().unwrap()
        );
        if expected["blocked"].is_null() {
            assert!(blocked.is_none())
        } else {
            let blocked = blocked.unwrap();
            let reference = &expected["blocked"];
            let influence = match reference["InfluenceType"].as_u64().unwrap() {
                0 => decoder::Influence::All,
                1 => decoder::Influence::Database,
                2 => decoder::Influence::Normal,
                _ => panic!("barrier"),
            };
            assert_eq!(blocked.influence, influence);
            let mut actual = blocked.table_ids;
            actual.sort_unstable();
            let mut expected = reference["TableIDs"]
                .as_array()
                .map(|v| v.iter().map(|v| v.as_i64().unwrap()).collect::<Vec<_>>())
                .unwrap_or_default();
            expected.sort_unstable();
            assert_eq!(actual, expected);
        }
    }
    fn message_row(raw: &[u8]) -> RowChange {
        let frame = Frame {
            key: serde_json::to_vec(&json!({"ts":1,"scm":"test","tbl":"message","t":1})).unwrap(),
            value: raw.to_vec(),
            ..Default::default()
        };
        let packet = control(frame, Compression::None).unwrap();
        let mut decoder = Decoder::new(Compression::None, 1024 * 1024).unwrap();
        decoder.add_key_value(&packet.key, &packet.value).unwrap();
        assert_eq!(decoder.has_next().unwrap(), Some(MessageType::Row));
        let Event::Row(row) = decoder.next_event().unwrap() else {
            panic!("row")
        };
        row
    }

    fn check(root: &str) {
        let records = records(root);
        assert!(!records.is_empty());
        let shared = SharedTables::default();
        let mut decoders = BTreeMap::new();
        let mut encoder = None;
        let mut pending = Vec::new();
        let mut last = None;
        let mut low_key = Vec::new();
        let mut low_value = Vec::new();
        let mut reference_key = Vec::new();
        let mut reference_value = Vec::new();
        let mut fields = 0;
        let mut builds = 0;
        let mut ddl_count = 0;
        let mut assertions = 0;
        let mut producer_packets = 0;
        for (offset, record) in records.iter().enumerate() {
            assert_eq!(record["sequence"].as_u64().unwrap(), offset as u64 + 1);
            let data = &record["data"];
            match record["kind"].as_str().unwrap() {
                "new_encoder" => {
                    assert!(data["error"].is_null());
                    let cfg = data["config"].clone();
                    crate::codec_config::validate_sizes(
                        cfg["MaxMessageBytes"].as_u64().unwrap() as usize,
                        cfg["MaxBatchSize"].as_u64().unwrap() as usize,
                    )
                    .unwrap();
                    if let Some(large) = large(&cfg) {
                        large.validate_open().unwrap()
                    }
                    encoder = Some(cfg);
                }
                "append" => {
                    let cfg = encoder.as_ref().unwrap();
                    let maximum = cfg["MaxMessageBytes"].as_u64().unwrap() as usize;
                    let result = input(&data["input"], None)
                        .and_then(|f| f.configured(&config(cfg)))
                        .and_then(|f| f.prepare(large(cfg).as_ref(), maximum))
                        .and_then(|f| f.finish(maximum));
                    if let Some(frame) = check_error(result, &data["error"]) {
                        pending.push(frame)
                    }
                }
                "build" => {
                    let cfg = encoder.as_ref().unwrap();
                    let expected = data["messages"].as_array().unwrap();
                    let actual = packets(
                        std::mem::take(&mut pending),
                        cfg["MaxMessageBytes"].as_u64().unwrap() as usize,
                        cfg["MaxBatchSize"].as_u64().unwrap() as usize,
                    )
                    .unwrap();
                    assert_eq!(actual.len(), expected.len());
                    for (a, b) in actual.iter().zip(expected) {
                        packet(a, b);
                        assert_eq!(packet_rows(a), b["rows"].as_u64().unwrap() as usize)
                    }
                    producer_packets += actual.len();
                    builds += 1;
                }
                "encode_ddl" | "encode_resolved" => {
                    assert!(data["error"].is_null());
                    let cfg = encoder.as_ref().unwrap();
                    let source = &data["input"];
                    let frame = if record["kind"] == "encode_ddl" {
                        Frame::ddl(
                            source["target_schema"].as_str().unwrap(),
                            source["target_table"].as_str().unwrap(),
                            source["commit_ts"].as_u64().unwrap(),
                            source["type"].as_u64().unwrap(),
                            source["query"].as_str().unwrap(),
                        )
                        .unwrap()
                    } else {
                        Frame::resolved(data["ts"].as_u64().unwrap()).unwrap()
                    };
                    packet(&control(frame, compression(cfg)).unwrap(), &data["message"]);
                }
                "new_decoder" => {
                    let lane = data["lane"].as_u64().unwrap() as usize;
                    decoders.insert(
                        lane,
                        Decoder::with_tables(
                            compression(&data["config"]),
                            16 * 1024 * 1024,
                            lane,
                            shared.clone(),
                        )
                        .unwrap(),
                    );
                }
                "decode_packet" => decoders
                    .get_mut(&(data["lane"].as_u64().unwrap() as usize))
                    .unwrap()
                    .add_key_value(&bytes(&data["key"]), &bytes(&data["value"]))
                    .unwrap(),
                "has_next" => {
                    let actual = decoders
                        .get_mut(&(data["lane"].as_u64().unwrap() as usize))
                        .unwrap()
                        .has_next()
                        .unwrap();
                    let expected = if !data["exists"].as_bool().unwrap() {
                        None
                    } else {
                        Some(match data["type"].as_u64().unwrap() {
                            1 => MessageType::Row,
                            2 => MessageType::Ddl,
                            3 => MessageType::Resolved,
                            _ => panic!("message type"),
                        })
                    };
                    assert_eq!(actual, expected);
                }
                "decoded_dml_message" => {
                    let event = decoders
                        .get_mut(&(data["lane"].as_u64().unwrap() as usize))
                        .unwrap()
                        .next_event()
                        .unwrap();
                    let Event::Row(row) = &event else {
                        panic!("row")
                    };
                    assert_eq!(row.table_id, data["table_id"].as_i64().unwrap());
                    assert_eq!(row.commit_ts, data["commit_ts"].as_u64().unwrap());
                    assert_eq!(row.schema, data["schema"].as_str().unwrap());
                    assert_eq!(row.table, data["table"].as_str().unwrap());
                    assert_eq!(row.kind, kind(&data["row_type"]));
                    last = Some(event);
                }
                "materialized_dml" => {
                    let Some(Event::Row(actual)) = &last else {
                        panic!("row")
                    };
                    fields += row(actual, data)
                }
                "decoded_ddl" => {
                    ddl(
                        decoders
                            .get_mut(&(data["lane"].as_u64().unwrap() as usize))
                            .unwrap()
                            .next_event()
                            .unwrap(),
                        &data["event"],
                    );
                    ddl_count += 1
                }
                "decoded_resolved" => {
                    let event = decoders
                        .get_mut(&(data["lane"].as_u64().unwrap() as usize))
                        .unwrap()
                        .next_event()
                        .unwrap();
                    let Event::Resolved { ts } = event else {
                        panic!("resolved")
                    };
                    assert_eq!(ts, data["ts"].as_u64().unwrap())
                }
                "compare_row" => {
                    let Some(Event::Row(actual)) = &last else {
                        panic!("row")
                    };
                    fields += change(actual, &data["source_before"], &data["source_after"])
                }
                "encode_row" => {
                    assert_eq!(data["claim_location"], "");
                    let cfg = &data["config"];
                    let result = input(&data["input"], Some(&data["explicit_column_flags"]))
                        .and_then(|f| f.configured(&config(cfg)))
                        .and_then(|f| {
                            if data["handle_only"] == true {
                                f.handle_only(None)
                            } else {
                                Ok(f)
                            }
                        })
                        .and_then(|mut f| {
                            f.value = compression(cfg).encode(f.value)?;
                            Ok(f)
                        });
                    if let Some(frame) = check_error(result, &data["error"]) {
                        assert_eq!(frame.key, bytes(&data["key"]));
                        assert_eq!(frame.value, bytes(&data["value"]));
                        assert_eq!(frame.length(), data["length"].as_u64().unwrap() as usize);
                        reference_key = bytes(&data["key"]);
                        reference_value = bytes(&data["value"]);
                        low_key = frame.key;
                        low_value = frame.value;
                    } else {
                        reference_key.clear();
                        reference_value.clear();
                        low_key.clear();
                        low_value.clear()
                    }
                }
                "message_row_encode" | "message_row_decode" => {
                    let raw = bytes(&data["bytes"]);
                    let model: RowValue = serde_json::from_slice(&raw).unwrap();
                    let encoded = serde_json::to_vec(&model).unwrap();
                    assert_eq!(encoded, raw);
                    let expected = if record["kind"] == "message_row_encode" {
                        &data["input"]
                    } else {
                        &data["output"]
                    };
                    assert_eq!(serde_json::to_value(model).unwrap(), *expected);
                    let decoded = message_row(&encoded);
                    assert_eq!(decoded.columns.len(), 1);
                    if root == "TestVarBinaryCol" {
                        assert_eq!(
                            decoded.columns[0].value,
                            Scalar::Bytes(b"\x89PNG\r\n\x1a\n".to_vec())
                        )
                    }
                }
                "format_column" => {
                    let encoded = serde_json::to_vec(&json!({"u":{"test":data["input"]}})).unwrap();
                    let actual = message_row(&encoded);
                    assert_eq!(
                        actual.columns[0].value,
                        Scalar::Bytes(bytes(&data["output_value"]["value"]))
                    );
                }
                "callback" => {
                    // Callback completion is checked by the real stream/ack tests.
                    assert!(matches!(
                        root,
                        "TestEncoderOneMessage" | "TestEncoderMultipleMessage"
                    ));
                }
                "assertion" => {
                    assertions += 1;
                    if matches!(data["helper"].as_str(), Some("Contains" | "NotContains"))
                        && record["site"]
                            .as_str()
                            .unwrap()
                            .starts_with("codec_test.go:")
                    {
                        let args = data["arguments"].as_array().unwrap();
                        let original = args[0]["value"].as_str().unwrap().as_bytes();
                        let actual = if original == reference_key.as_slice() {
                            &low_key
                        } else {
                            assert_eq!(original, reference_value.as_slice());
                            &low_value
                        };
                        let text = std::str::from_utf8(actual).unwrap();
                        assert_eq!(
                            text.contains(args[1]["value"].as_str().unwrap()),
                            data["helper"] == "Contains"
                        );
                    }
                }
                other => panic!("unhandled original call {other}"),
            }
        }
        assert!(pending.is_empty());
        assert!(assertions > 0);
        println!(
            "OPEN_CONTRACT_CASE {}",
            json!({"root":root,"records":records.len(),"original_dynamic_assertions":assertions,"producer_builds":builds,"producer_packets":producer_packets,"decoded_ddls":ddl_count,"native_field_comparisons":fields,"original_observation_order_checked":true,"callback_completion_requires_stream_ack_tests":matches!(root,"TestEncoderOneMessage"|"TestEncoderMultipleMessage")})
        );
    }

    macro_rules! original {
        ($name:ident,$root:literal) => {
            #[test]
            fn $name() {
                check($root)
            }
        };
    }
    original!(original_create_table_ddl, "TestCreateTableDDL");
    original!(original_ddl_sequence, "TestDDLSequence");
    original!(original_dml_event, "TestDMLEvent");
    original!(
        original_dml_event_with_column_selector,
        "TestDMLEventWithColumnSelector"
    );
    original!(original_e2_e_partition_table, "TestE2EPartitionTable");
    original!(original_encode_checkpoint, "TestEncodeCheckpoint");
    original!(
        original_encode_routed_ddl_event_uses_target_names,
        "TestEncodeRoutedDDLEventUsesTargetNames"
    );
    original!(
        original_encode_routed_dml_event_uses_target_names,
        "TestEncodeRoutedDMLEventUsesTargetNames"
    );
    original!(
        original_encoder_multiple_message,
        "TestEncoderMultipleMessage"
    );
    original!(original_encoder_one_message, "TestEncoderOneMessage");
    original!(original_format_col, "TestFormatCol");
    original!(original_generate_column, "TestGenerateColumn");
    original!(original_handle_only_event, "TestHandleOnlyEvent");
    original!(
        original_large_message_with_handle_enable_handle_key_only,
        "TestLargeMessageWithHandleEnableHandleKeyOnly"
    );
    original!(
        original_large_message_without_handle,
        "TestLargeMessageWithoutHandle"
    );
    original!(original_message_too_large, "TestMessageTooLarge");
    original!(original_non_binary_string_col, "TestNonBinaryStringCol");
    original!(
        original_only_output_updated_column,
        "TestOnlyOutputUpdatedColumn"
    );
    original!(
        original_only_output_updated_event,
        "TestOnlyOutputUpdatedEvent"
    );
    original!(original_pk_with_uk, "TestPKWithUK");
    original!(original_rename_table, "TestRenameTable");
    original!(
        original_row_changed2_msg_only_handle_key_columns,
        "TestRowChanged2MsgOnlyHandleKeyColumns"
    );
    original!(
        original_unique_key_without_pkdml_event,
        "TestUniqueKeyWithoutPKDMLEvent"
    );
    original!(original_var_binary_col, "TestVarBinaryCol");
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn cached_prefixes_match_ordered_row_bytes() -> Result<()> {
        let mut raw = serde_json::from_str::<Value>(include_str!(
            "../../../tests/fixtures/sql-batch-native.json"
        ))?["tables"]["pk"]
            .take();
        let name = "a\"\\\n<&>";
        raw["cols"][1]["name"] = json!({"O":name,"L":name});
        raw["cols"][1]["type"]["Tp"] = json!(253);
        raw["cols"][1]["type"]["Charset"] = json!("utf8mb4");
        raw["cols"][2]["type"]["Tp"] = json!(1);
        let table = Table::from_value(&raw, "db", "t")?;
        let flags = table.wire_flags();
        let old = &[json!(1), Value::Null, json!(-2)][..];
        let new = &[json!(2), json!("文\\字\n\""), Value::Null][..];
        let only_id = crate::filter::ColumnFilter::compile(&["id".into()])?;
        for selector in [None, Some(&only_id)] {
            let plans = Default::default();
            let mut encoder = RowEncoder::new(&table, selector, &plans);
            let reference = |values: &[Value]| {
                let mut fields = Vec::new();
                for (i, c) in table.columns.iter().enumerate() {
                    if selector.is_some() && i != 0 {
                        continue;
                    }
                    fields.push((
                        c.name.clone(),
                        ColumnValue {
                            t: c.tp,
                            h: (i == 0).then_some(true),
                            f: flags[i],
                            v: values[i].clone(),
                        },
                    ));
                }
                Columns(fields)
            };
            for (after, before) in [(Some(new), None), (Some(new), Some(old)), (None, Some(old))] {
                let expected = RowValue {
                    u: after.map(reference),
                    p: before.filter(|_| after.is_some()).map(reference),
                    d: before.filter(|_| after.is_none()).map(reference),
                };
                let frame = encoder.encode(42, None, after, before)?;
                assert_eq!(frame.value, serde_json::to_vec(&expected)?);
            }
            assert!(encoder
                .encode(42, None, Some(new), Some(&old[..2]))
                .is_err());
        }
        Ok(())
    }

    #[test]
    fn wide_row_preserves_all_column_flags_and_large_before_after_values() {
        let fixture: Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/sql-compaction-native.json"
        ))
        .unwrap();
        let mut schema = fixture["table"].clone();
        let template = schema["cols"][2].clone();
        let mut cols = vec![schema["cols"][0].clone()];
        for i in 0..200 {
            let mut column = template.clone();
            let name = format!("c{i:03}");
            column["id"] = json!(i + 2);
            column["offset"] = json!(i + 1);
            column["name"] = json!({"O":name,"L":name});
            column["type"]["Tp"] = json!(15);
            column["type"]["Flag"] = json!(0);
            column["type"]["Flen"] = json!(256);
            column["type"]["Charset"] = json!("utf8mb4");
            column["type"]["Collate"] = json!("utf8mb4_bin");
            cols.push(column);
        }
        schema["cols"] = json!(cols);
        let table = Table::from_value(&schema, "wide", "rows").unwrap();
        let mut after = vec![json!(1)];
        after.extend((0..200).map(|_| json!("new".repeat(32))));
        after[1] = json!("new".repeat(30_000));
        let mut before = vec![json!(1)];
        before.extend((0..200).map(|_| json!("old".repeat(32))));
        before[1] = json!("old".repeat(30_000));
        let frame = Frame::row(&table, 42, None, Some(&after), Some(&before), None).unwrap();
        let value: Value = serde_json::from_slice(&frame.value).unwrap();
        for (image, values) in [("u", &after), ("p", &before)] {
            assert_eq!(value[image].as_object().unwrap().len(), 201);
            assert_eq!(value[image]["id"]["f"].as_u64().unwrap() & (2 | 8), 2 | 8);
            assert_eq!(value[image]["id"]["h"], true);
            assert_eq!(value[image]["id"]["v"], 1);
            for i in 0..200 {
                let column = &value[image][format!("c{i:03}")];
                assert_eq!(column["f"], 64);
                assert!(column.get("h").is_none());
                assert_eq!(column["v"], values[i + 1]);
            }
        }
    }
    #[test]
    fn checkpoint_framing_and_batch_limits_are_exact() {
        let packets = packets(vec![Frame::resolved(123).unwrap()], 1024, 16).unwrap();
        let p = &packets[0];
        assert_eq!(&p.key[..8], &1u64.to_be_bytes());
        assert_eq!(&p.value, &0u64.to_be_bytes());
        let len = u64::from_be_bytes(p.key[8..16].try_into().unwrap()) as usize;
        assert_eq!(len, p.key.len() - 16);
        assert_eq!(
            serde_json::from_slice::<Value>(&p.key[16..]).unwrap(),
            json!({"ts":123,"t":3})
        );
        let frames = (0..3)
            .map(|n| Frame::ddl("db", "t", n, 3, "CREATE TABLE t(id INT)").unwrap())
            .collect();
        assert_eq!(super::packets(frames, 1024, 1).unwrap().len(), 3);
        assert!(super::packets(
            vec![Frame::ddl("db", "t", 1, 3, &"x".repeat(1000)).unwrap()],
            256,
            1
        )
        .is_err());
    }
}

#[cfg(test)]
mod large_tests {
    use super::*;
    use base64::{engine::general_purpose::STANDARD, Engine};
    use serde_json::json;
    use std::io::Read;

    fn fixture() -> Value {
        serde_json::from_str(include_str!(
            "../../../tests/fixtures/open-large-native.json"
        ))
        .unwrap()
    }
    fn decoded(bytes: &[u8], method: Compression) -> Vec<u8> {
        match method {
            Compression::None => bytes.to_vec(),
            Compression::Snappy => snap::raw::Decoder::new().decompress_vec(bytes).unwrap(),
            Compression::Lz4 => {
                let mut raw = Vec::new();
                lz4_flex::frame::FrameDecoder::new(bytes)
                    .read_to_end(&mut raw)
                    .unwrap();
                raw
            }
        }
    }
    fn frames(packet: &Packet, method: Compression) -> Value {
        assert_eq!(&packet.key[..8], &1u64.to_be_bytes());
        let mut keys = &packet.key[8..];
        let mut values = packet.value.as_slice();
        let mut messages = Vec::new();
        while !keys.is_empty() {
            let size = u64::from_be_bytes(keys[..8].try_into().unwrap()) as usize;
            let mut key: Value = serde_json::from_slice(&keys[8..8 + size]).unwrap();
            keys = &keys[8 + size..];
            let size = u64::from_be_bytes(values[..8].try_into().unwrap()) as usize;
            let value = if size == 0 {
                Value::Null
            } else {
                serde_json::from_slice(&decoded(&values[8..8 + size], method)).unwrap()
            };
            values = &values[8 + size..];
            if key["ccl"].is_string() {
                key["ccl"] = json!("$CLAIM");
            }
            messages.push(json!({"key":key,"value":value}));
        }
        assert!(values.is_empty());
        json!(messages)
    }
    #[test]
    fn native_open_single_batch_objects_and_error_side_effect_order() {
        let fixture = fixture();
        assert_eq!(fixture["cases"].as_array().unwrap().len(), 756);
        for (serial, case) in fixture["cases"].as_array().unwrap().iter().enumerate() {
            let table = Table::from_value_mode(
                &fixture["tables"][case["mode"].as_str().unwrap()],
                "large",
                "items",
                true,
            )
            .unwrap();
            let method: Compression = serde_json::from_value(case["compression"].clone()).unwrap();
            let max = case["limit"].as_u64().unwrap() as usize;
            let spec = Spec {
                compression: method,
                handle_key_only: case["policy"] == "handle-key-only",
                claim_check: if case["policy"] == "claim-check" {
                    Some(crate::claim_check::Spec {
                        storage_uri: case["storage_uri"].as_str().unwrap().into(),
                        raw_value: false,
                    })
                } else {
                    None
                },
            };
            let mut prepared = Vec::new();
            let mut objects = Vec::new();
            let mut failed = false;
            for input in case["inputs"].as_array().unwrap() {
                let frame = Frame::row(
                    &table,
                    input["ts"].as_u64().unwrap(),
                    None,
                    input["after"].as_array().map(Vec::as_slice),
                    input["before"].as_array().map(Vec::as_slice),
                    None,
                )
                .unwrap();
                let pending = match frame.prepare(Some(&spec), max) {
                    Ok(p) => p,
                    Err(_) => {
                        failed = true;
                        break;
                    }
                };
                if let Some(claim) = &pending.claim {
                    let wrapper: Value = serde_json::from_slice(&claim.bytes).unwrap();
                    let packet = Packet {
                        key: STANDARD.decode(wrapper["key"].as_str().unwrap()).unwrap(),
                        value: STANDARD.decode(wrapper["value"].as_str().unwrap()).unwrap(),
                        claim: None,
                        tombstone: false,
                        ..Default::default()
                    };
                    objects.push(frames(&packet, method));
                    assert_eq!(
                        spec.claim_check
                            .as_ref()
                            .unwrap()
                            .location(&claim.name)
                            .unwrap(),
                        claim.location
                    );
                }
                match pending.finish(max) {
                    Ok(frame) => prepared.push(frame),
                    Err(_) => {
                        failed = true;
                        break;
                    }
                }
            }
            assert_eq!(failed, case["error"] == true, "error {serial}");
            let mut native_objects = case["objects"]
                .as_array()
                .unwrap()
                .iter()
                .map(|o| o["expected"].clone())
                .collect::<Vec<_>>();
            objects.sort_by_key(|v| v[0]["key"]["ts"].as_u64().unwrap());
            native_objects.sort_by_key(|v| v[0]["key"]["ts"].as_u64().unwrap());
            assert_eq!(objects, native_objects, "publication before error {serial}");
            if failed {
                continue;
            }
            let packets = packets(prepared, max, case["batch"].as_u64().unwrap() as usize).unwrap();
            let expected = case["packets"].as_array().unwrap();
            assert_eq!(packets.len(), expected.len(), "batch count {serial}");
            for (packet, expected) in packets.iter().zip(expected) {
                assert_eq!(
                    frames(packet, method),
                    expected["expected"],
                    "packet {serial}"
                );
                assert!(packet.key.len() + packet.value.len() + RECORD_OVERHEAD <= max);
                if method == Compression::None {
                    assert_eq!(
                        packet.key.len() + packet.value.len() + RECORD_OVERHEAD,
                        expected["length"].as_u64().unwrap() as usize,
                        "length {serial}"
                    );
                }
            }
        }
    }
    #[test]
    fn native_open_control_framing_compression_and_size_exemption() {
        let fixture = fixture();
        assert_eq!(fixture["controls"].as_array().unwrap().len(), 9);
        for case in fixture["controls"].as_array().unwrap() {
            let method: Compression = serde_json::from_value(case["compression"].clone()).unwrap();
            let frame = match case["kind"].as_str().unwrap() {
                "ddl" => Frame::ddl(
                    "large",
                    "items",
                    470232271403876354,
                    5,
                    "ALTER TABLE large.items ADD n INT",
                ),
                "schema" => Frame::ddl(
                    "large",
                    "",
                    470232271403876354,
                    1,
                    "ALTER TABLE large.items ADD n INT",
                ),
                _ => Frame::resolved(470232271403876354),
            }
            .unwrap();
            let packet = control(frame, method).unwrap();
            assert_eq!(frames(&packet, method), case["packet"]["expected"]);
            if method == Compression::Lz4 && case["kind"] != "resolved" {
                let native = STANDARD
                    .decode(case["packet"]["value"].as_str().unwrap())
                    .unwrap();
                assert_eq!(
                    &packet.value[8..15],
                    &native[8..15],
                    "native LZ4 frame header"
                );
            }
            assert!(packet.key.len() + packet.value.len() > 1);
        }
    }
}
