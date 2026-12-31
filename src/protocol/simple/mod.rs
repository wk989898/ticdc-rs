//! TiCDC Simple JSON messages carry their schema version and independent DML records.
mod avro;
pub(crate) mod bootstrap;
pub(crate) mod decoder;
mod schema;
use crate::compat::collections::BTreeMap;
use crate::{
    codec::{Table, WireCell},
    large_message::{Compression, Spec as Large, TooLarge, RECORD_OVERHEAD},
    message::{
        json::{bytes as json_bytes, offsets, plain_text},
        Message,
    },
};
use anyhow::{ensure, Context, Result};
use base64::{engine::general_purpose::STANDARD, Engine};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(default, deny_unknown_fields)]
pub struct Config {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub include_start_ts: Option<bool>,
    pub encoding_format: String,
    pub bootstrap_interval_secs: i64,
    pub bootstrap_message_count: i32,
    pub bootstrap_all_partitions: bool,
    pub bootstrap_at_start: bool,
    pub checksum: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub large_message: Option<Large>,
}
impl Default for Config {
    fn default() -> Self {
        Self {
            include_start_ts: None,
            encoding_format: "json".into(),
            bootstrap_interval_secs: 120,
            bootstrap_message_count: 10000,
            bootstrap_all_partitions: true,
            bootstrap_at_start: false,
            checksum: false,
            large_message: None,
        }
    }
}
impl Config {
    pub fn apply_replica(&mut self, replica: &Value) -> Result<()> {
        let sink = &replica["sink"];
        self.include_start_ts = self
            .include_start_ts
            .or_else(|| sink["simple"]["include_start_ts"].as_bool());
        if let Some(v) = sink["send_bootstrap_interval_in_sec"].as_i64() {
            self.bootstrap_interval_secs = v;
        }
        if let Some(v) = sink["send_bootstrap_in_msg_count"].as_i64() {
            self.bootstrap_message_count = v.try_into()?;
        }
        if let Some(v) = sink["send_bootstrap_to_all_partition"].as_bool() {
            self.bootstrap_all_partitions = v;
        }
        if let Some(v) = sink["send-all-bootstrap-at-start"].as_bool() {
            self.bootstrap_at_start = v;
        }
        // The replica's top-level integrity setting also controls the Simple
        // envelope. Individual old/new row images may predate checksumming.
        self.checksum = replica["integrity"]["integrity_check_level"] == "correctness";
        self.large_message = Large::from_replica(replica)?;
        self.validate()
    }
    pub fn validate(&self) -> Result<()> {
        ensure!(
            matches!(self.encoding_format.as_str(), "json" | "avro"),
            "Simple encoding format {} is not implemented",
            self.encoding_format
        );
        ensure!(
            self.include_start_ts != Some(true) || self.encoding_format == "json",
            "simple-include-start-ts requires JSON encoding"
        );
        if let Some(large) = &self.large_message {
            large.validate(true)?;
        }
        Ok(())
    }
    pub fn bootstrap_enabled(&self) -> bool {
        self.bootstrap_interval_secs > 0 && self.bootstrap_message_count > 0
    }
    pub(crate) fn for_protocol(self, protocol: Option<&str>) -> Option<Self> {
        (protocol == Some("simple")).then_some(self)
    }
    pub fn bootstrap_at_start_enabled(&self) -> bool {
        self.bootstrap_enabled() && self.bootstrap_at_start
    }
    fn compression(&self) -> Compression {
        self.large_message
            .as_ref()
            .map_or(Compression::None, |l| l.compression)
    }
}
#[derive(Serialize, Clone)]
pub struct Checksum {
    pub version: u8,
    pub corrupted: bool,
    pub current: u32,
    pub previous: u32,
}
pub(crate) struct Projection {
    selected: Vec<usize>,
    keys: Vec<usize>,
}

struct Image<'a, T> {
    table: &'a Table,
    values: &'a [T],
    offsets: &'a [usize],
}

impl<T: WireCell> Serialize for Image<'_, T> {
    fn serialize<S: serde::Serializer>(
        &self,
        serializer: S,
    ) -> std::result::Result<S::Ok, S::Error> {
        use serde::ser::{Error, SerializeMap};
        let mut out = serializer.serialize_map(Some(self.offsets.len()))?;
        for &i in self.offsets {
            let col = &self.table.columns[i];
            let value = &self.values[i];
            if value.is_null() {
                out.serialize_entry(&col.name, &())?;
            } else if let Some(raw) = value.raw_bytes() {
                if col.flag & 128 != 0 {
                    out.serialize_entry(&col.name, &STANDARD.encode(raw))?;
                } else if let Ok(text) = std::str::from_utf8(raw) {
                    out.serialize_entry(&col.name, text)?;
                } else {
                    out.serialize_entry(
                        &col.name,
                        &json_byte_string(raw).map_err(S::Error::custom)?,
                    )?;
                }
            } else if matches!(col.tp, 4 | 5 | 7 | 245 | 249..=252)
                || (matches!(col.tp, 15 | 253 | 254) && col.flag & 128 != 0)
            {
                let cell = converted(col, value).map_err(S::Error::custom)?;
                out.serialize_entry(&col.name, &cell)?;
            } else if let Some(text) = plain_text(value) {
                out.serialize_entry(&col.name, &text)?;
            } else {
                out.serialize_entry(&col.name, &value.json().to_string())?;
            }
        }
        out.end()
    }
}

#[derive(Serialize)]
#[serde(untagged)]
enum Cell {
    Value(Value),
    Raw(Box<serde_json::value::RawValue>),
}

fn json_byte_string(mut bytes: &[u8]) -> Result<Box<serde_json::value::RawValue>> {
    let mut out = String::from("\"");
    while !bytes.is_empty() {
        let (valid, bad) = match std::str::from_utf8(bytes) {
            Ok(_) => (bytes.len(), 0),
            Err(e) => (
                e.valid_up_to(),
                if e.error_len().is_some() {
                    1
                } else {
                    bytes.len() - e.valid_up_to()
                },
            ),
        };
        if valid > 0 {
            // RawValue bypasses the outer formatter, so escape valid fragments here.
            let part = String::from_utf8(json_bytes(&std::str::from_utf8(&bytes[..valid])?)?)?;
            out.push_str(&part[1..part.len() - 1]);
        }
        for _ in 0..bad {
            out.push_str("\\ufffd");
        }
        bytes = &bytes[valid + bad..];
    }
    out.push('"');
    Ok(serde_json::value::RawValue::from_string(out)?)
}
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Envelope<'a, T: WireCell = Value> {
    version: u8,
    #[serde(rename = "database", skip_serializing_if = "String::is_empty")]
    schema: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    table: String,
    #[serde(rename = "tableID", skip_serializing_if = "zero_i64")]
    table_id: i64,
    #[serde(rename = "type")]
    kind: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    sql: String,
    #[serde(skip_serializing_if = "zero_u64")]
    start_ts: u64,
    commit_ts: u64,
    build_ts: i64,
    #[serde(skip_serializing_if = "zero_u64")]
    schema_version: u64,
    #[serde(skip_serializing_if = "String::is_empty")]
    claim_check_location: String,
    #[serde(skip_serializing_if = "false_value")]
    handle_key_only: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    checksum: Option<Checksum>,
    #[serde(skip_serializing_if = "Option::is_none")]
    data: Option<Image<'a, T>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    old: Option<Image<'a, T>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    table_schema: Option<schema::TableSchema>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pre_table_schema: Option<schema::TableSchema>,
}
fn zero_i64(v: &i64) -> bool {
    *v == 0
}
fn zero_u64(v: &u64) -> bool {
    *v == 0
}
fn false_value(v: &bool) -> bool {
    !*v
}
impl<T: WireCell> Envelope<'_, T> {
    fn new(kind: &str, ts: u64, build_ts: i64) -> Self {
        Self {
            version: 1,
            schema: String::new(),
            table: String::new(),
            table_id: 0,
            kind: kind.into(),
            sql: String::new(),
            start_ts: 0,
            commit_ts: ts,
            build_ts,
            schema_version: 0,
            claim_check_location: String::new(),
            handle_key_only: false,
            checksum: None,
            data: None,
            old: None,
            table_schema: None,
            pre_table_schema: None,
        }
    }
}
pub fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64
}
fn native_marshal<T: WireCell>(value: &Envelope<'_, T>, cfg: &Config) -> Result<Vec<u8>> {
    cfg.compression().encode(if cfg.encoding_format == "avro" {
        avro::encode(value)?
    } else {
        json_bytes(value)?
    })
}
fn packet_with<'a, T: WireCell>(
    value: &Envelope<'a, T>,
    cfg: &Config,
    marshal: &impl Fn(&Envelope<'a, T>, &Config) -> Result<Vec<u8>>,
) -> Result<Message> {
    Ok(Message {
        value: marshal(value, cfg)?,
        ..Default::default()
    })
}
fn packet(value: &Envelope, cfg: &Config) -> Result<Message> {
    packet_with(value, cfg, &native_marshal)
}

fn check(message: &Message, max: usize) -> Result<()> {
    let length = message.key.len() + message.value.len() + RECORD_OVERHEAD;
    if length > max {
        return Err(TooLarge(length, max).into());
    }
    Ok(())
}
pub fn watermark(ts: u64, cfg: &Config, build_ts: i64) -> Result<Message> {
    watermark_with(ts, cfg, build_ts, &native_marshal)
}
fn watermark_with(
    ts: u64,
    cfg: &Config,
    build_ts: i64,
    marshal: &impl Fn(&Envelope, &Config) -> Result<Vec<u8>>,
) -> Result<Message> {
    Ok(packet_with(&Envelope::new("WATERMARK", ts, build_ts), cfg, marshal)?.with_checkpoint(ts))
}
pub fn bootstrap(table: &Table, cfg: &Config, max: usize, build_ts: i64) -> Result<Message> {
    let mut env = Envelope::new("BOOTSTRAP", 0, build_ts);
    env.table_schema = Some(schema::TableSchema::new(table)?);
    let packet = packet(&env, cfg)?;
    check(&packet, max)?;
    Ok(packet)
}
fn ddl_kind(kind: u64) -> &'static str {
    match kind {
        3 => "CREATE",
        14 | 47 => "RENAME",
        7 | 9 | 32 => "CINDEX",
        8 | 10 | 33 => "DINDEX",
        4 => "ERASE",
        11 => "TRUNCATE",
        5 | 6 | 12 | 13 | 15 | 17 | 18 | 19 | 20 | 22 | 23 | 41 | 42 | 61 | 64 | 71 | 72 => "ALTER",
        _ => "QUERY",
    }
}
#[allow(clippy::too_many_arguments)]
pub fn ddl(
    kind: u64,
    query: &str,
    ts: u64,
    table: Option<&Table>,
    pre: Option<&Table>,
    cfg: &Config,
    max: usize,
    build_ts: i64,
) -> Result<Message> {
    ddl_with(
        kind,
        query,
        ts,
        table,
        pre,
        cfg,
        max,
        build_ts,
        &native_marshal,
    )
}
#[allow(clippy::too_many_arguments)]
fn ddl_with(
    kind: u64,
    query: &str,
    ts: u64,
    table: Option<&Table>,
    pre: Option<&Table>,
    cfg: &Config,
    max: usize,
    build_ts: i64,
    marshal: &impl Fn(&Envelope, &Config) -> Result<Vec<u8>>,
) -> Result<Message> {
    let avro_create = cfg.encoding_format == "avro" && kind == 3;
    let kind = ddl_kind(kind);
    let mut env = Envelope::new(kind, ts, build_ts);
    env.sql = query.into();
    env.table_schema = table.map(schema::TableSchema::new).transpose()?;
    env.pre_table_schema = if avro_create {
        None
    } else {
        pre.map(schema::TableSchema::new).transpose()?
    };
    let packet = packet_with(&env, cfg, marshal)?;
    check(&packet, max)?;
    Ok(packet.with_ddl(query, 0, ts))
}
fn timestamp(text: &str) -> Result<Value> {
    use chrono::TimeZone;
    let zone = crate::sql_timestamp::server_zone()?;
    let value = if text.starts_with("0000-") || zone == chrono_tz::UTC {
        text.to_owned()
    } else {
        let utc = chrono::NaiveDateTime::parse_from_str(text, "%Y-%m-%d %H:%M:%S%.f")?;
        let mut rendered = zone
            .from_utc_datetime(&utc)
            .format("%Y-%m-%d %H:%M:%S")
            .to_string();
        if let Some((_, fraction)) = text.split_once('.') {
            rendered.push('.');
            rendered.push_str(fraction);
        }
        rendered
    };
    Ok(json!({"location":zone.name(),"value":value}))
}
fn converted(col: &crate::codec::Column, value: &impl WireCell) -> Result<Cell> {
    let converted = match col.tp {
        7 => timestamp(value.text().context("Simple timestamp is not text")?)?,
        249..=252 => {
            let raw = STANDARD.decode(value.text().context("Simple BLOB wire value")?)?;
            if col.flag & 128 != 0 {
                Value::String(STANDARD.encode(raw))
            } else {
                match String::from_utf8(raw) {
                    Ok(text) => Value::String(text),
                    Err(err) => return Ok(Cell::Raw(json_byte_string(err.as_bytes())?)),
                }
            }
        }
        15 | 253 | 254 => {
            let escaped = value.text().context("Simple binary wire value")?;
            let bytes = escaped
                .split("\\x")
                .skip(1)
                .map(|b| u8::from_str_radix(b, 16))
                .collect::<std::result::Result<Vec<_>, _>>()?;
            Value::String(STANDARD.encode(bytes))
        }
        245 => Value::String(crate::json::checksum_from_text(
            value.text().context("Simple JSON wire value")?,
        )?),
        4 => Value::String(
            (value.json().as_f64().context("Simple FLOAT wire value")? as f32).to_string(),
        ),
        5 => Value::String(
            value
                .json()
                .as_f64()
                .context("Simple DOUBLE wire value")?
                .to_string(),
        ),
        _ => unreachable!(),
    };
    Ok(Cell::Value(converted))
}

fn columns<'a, T: WireCell>(
    table: &'a Table,
    values: &'a [T],
    only_keys: bool,
    selector: Option<&crate::filter::ColumnFilter>,
    cfg: &Config,
    plans: &'a crate::mq::plans::Plans,
) -> Result<Option<Image<'a, T>>> {
    ensure!(
        values.len() == table.columns.len(),
        "Simple column count mismatch"
    );
    let projection = plans.simple.get_or_init(|| {
        let selected = offsets(table, selector);
        let keys = selected
            .iter()
            .copied()
            .filter(|i| table.keys.iter().any(|(k, _)| k == i))
            .collect();
        Projection { selected, keys }
    });
    let offsets = if only_keys {
        &projection.keys
    } else {
        &projection.selected
    };
    // In Avro an empty projected map is still present.
    Ok(
        (!offsets.is_empty() || cfg.encoding_format == "avro").then_some(Image {
            table,
            values,
            offsets,
        }),
    )
}
#[allow(clippy::too_many_arguments)]
#[cfg(test)]
pub fn row_values(
    table: &Table,
    physical: i64,
    ts: u64,
    after: Option<&[Value]>,
    before: Option<&[Value]>,
    checksum: Option<Checksum>,
    cfg: &Config,
    max: usize,
    selector: Option<&crate::filter::ColumnFilter>,
    build_ts: i64,
) -> Result<Message> {
    cached_row_values(
        table,
        physical,
        ts,
        after,
        before,
        checksum,
        cfg,
        max,
        selector,
        build_ts,
        &Default::default(),
    )
}
#[allow(clippy::too_many_arguments)]
pub(crate) fn cached_row_values(
    table: &Table,
    physical: i64,
    ts: u64,
    after: Option<&[Value]>,
    before: Option<&[Value]>,
    checksum: Option<Checksum>,
    cfg: &Config,
    max: usize,
    selector: Option<&crate::filter::ColumnFilter>,
    build_ts: i64,
    plans: &crate::mq::plans::Plans,
) -> Result<Message> {
    row_values_with(
        table,
        0,
        physical,
        ts,
        after,
        before,
        checksum,
        cfg,
        max,
        selector,
        build_ts,
        &native_marshal,
        plans,
    )
}
#[allow(clippy::too_many_arguments)]
fn row_values_with<'a, T: WireCell>(
    table: &'a Table,
    start_ts: u64,
    physical: i64,
    ts: u64,
    after: Option<&'a [T]>,
    before: Option<&'a [T]>,
    checksum: Option<Checksum>,
    cfg: &Config,
    max: usize,
    selector: Option<&crate::filter::ColumnFilter>,
    build_ts: i64,
    marshal: &impl Fn(&Envelope<'a, T>, &Config) -> Result<Vec<u8>>,
    plans: &'a crate::mq::plans::Plans,
) -> Result<Message> {
    let log_info = crate::message::RowLogInfo::from_values(table, start_ts, ts, after, before)?;
    let mut env = Envelope::new(
        if after.is_none() {
            "DELETE"
        } else if before.is_some() {
            "UPDATE"
        } else {
            "INSERT"
        },
        ts,
        build_ts,
    );
    if cfg.include_start_ts == Some(true) {
        env.start_ts = start_ts;
    }
    env.schema = table.target_db().into();
    env.table = table.target_name().into();
    env.table_id = physical;
    env.schema_version = table.schema_version;
    env.checksum = checksum;
    env.data = after
        .map(|r| columns(table, r, false, selector, cfg, plans))
        .transpose()?
        .flatten();
    env.old = before
        .map(|r| columns(table, r, false, selector, cfg, plans))
        .transpose()?
        .flatten();
    let full = packet_with(&env, cfg, marshal)?;
    if check(&full, max).is_ok() {
        return Ok(full.with_row(log_info));
    }
    let Some(policy) = cfg
        .large_message
        .as_ref()
        .filter(|p| p.handle_key_only || p.claim_check.is_some())
    else {
        return Err(TooLarge(full.value.len() + RECORD_OVERHEAD, max).into());
    };
    let claim = policy
        .claim_check
        .as_ref()
        .map(|s| s.prepare(&full))
        .transpose()?;
    env.handle_key_only = true;
    env.claim_check_location = claim.as_ref().map_or(String::new(), |c| c.location.clone());
    env.data = after
        .map(|r| columns(table, r, true, selector, cfg, plans))
        .transpose()?
        .flatten();
    env.old = before
        .map(|r| columns(table, r, true, selector, cfg, plans))
        .transpose()?
        .flatten();
    let mut packet = packet_with(&env, cfg, marshal)?;
    packet.claim = claim;
    // Claim publication precedes the final pointer-size check in Kafka::send.
    if packet.claim.is_none() {
        check(&packet, max)?;
    }
    Ok(packet.with_row(log_info))
}
pub(crate) fn row_checksum(
    table: &Table,
    row: &crate::cdcpb::event::Row,
) -> Result<Option<Checksum>> {
    let mut checksum = None;
    let mut cc = Checksum {
        version: 0,
        corrupted: false,
        current: 0,
        previous: 0,
    };
    for (old, raw) in [
        (true, row.old_value.as_slice()),
        (
            false,
            if row.op_type == 2 {
                &[]
            } else {
                row.value.as_slice()
            },
        ),
    ] {
        if raw.first() != Some(&128) {
            continue;
        }
        let parts = crate::codec::decode_row_parts(raw)?;
        if let Some(stored) = parts.checksum {
            cc.version = stored.version;
            let value = crate::integrity::column_checksum(table, &row.key, raw)?;
            if old {
                cc.previous = value
            } else {
                cc.current = value
            };
            cc.corrupted |= crate::integrity::verify(table, &row.key, raw, old)?.is_some();
        }
    }
    if cc.current != 0 || cc.previous != 0 {
        checksum = Some(cc);
    }
    Ok(checksum)
}
#[cfg(test)]
pub fn row(
    table: &Table,
    row: &crate::cdcpb::event::Row,
    cfg: &Config,
    max: usize,
    selector: Option<&crate::filter::ColumnFilter>,
) -> Result<Option<Message>> {
    let mut buffers = crate::codec::TypedBuffers::default();
    let images = buffers.decode(table, row)?;
    decoded_row(table, row, images, cfg, max, selector, &Default::default())
}

pub(crate) fn decoded_row<T: WireCell>(
    table: &Table,
    row: &crate::cdcpb::event::Row,
    images: crate::codec::WireImages<'_, T>,
    cfg: &Config,
    max: usize,
    selector: Option<&crate::filter::ColumnFilter>,
    plans: &crate::mq::plans::Plans,
) -> Result<Option<Message>> {
    let crate::codec::WireImages { before, after } = images;
    if after.is_none() && before.is_none() {
        return Ok(None);
    }
    let checksum = if cfg.checksum {
        row_checksum(table, row)?
    } else {
        None
    };
    let physical = if row.key.len() >= 9 {
        (u64::from_be_bytes(row.key[1..9].try_into()?) ^ (1 << 63)) as i64
    } else {
        table.id
    };
    Ok(Some(row_values_with(
        table,
        row.start_ts,
        physical,
        row.commit_ts,
        after,
        before,
        checksum,
        cfg,
        max,
        selector,
        now_ms(),
        &native_marshal,
        plans,
    )?))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn check_original_bootstrap_config(root: &str, at_start: bool) -> usize {
        let fixture: Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/original-sink-update-bootstrap-cases.json"
        ))
        .unwrap();
        assert_eq!(
            fixture["commit"],
            "07713a9579ca948514e5e208cb8aa81a2afc6790"
        );
        let mut checked = 0;
        for row in fixture["observations"].as_array().unwrap() {
            if row["root"] != root {
                continue;
            }
            let mut sink = row["input"].clone();
            let start = sink
                .as_object_mut()
                .unwrap()
                .remove("send_all_bootstrap_at_start")
                .unwrap();
            sink["send-all-bootstrap-at-start"] = start;
            let replica = json!({"sink": sink});
            // The original getter accepts an unvalidated SinkConfig, including a
            // nil protocol. Use the production protocol selector before asking the
            // periodic/startup predicates; full Kafka construction validates more.
            let mut cfg = Config::default();
            cfg.apply_replica(&replica).unwrap();
            let selected = cfg.for_protocol(row["input"]["protocol"].as_str());
            let actual = selected.as_ref().is_some_and(|cfg| {
                if at_start {
                    cfg.bootstrap_at_start_enabled()
                } else {
                    cfg.bootstrap_enabled()
                }
            });
            assert_eq!(actual, row["enabled"].as_bool().unwrap(), "{row}");
            let constructed = crate::mq::Spec::native("kafka://127.0.0.1:9092/events", &replica);
            if row["input"]["protocol"].is_null() {
                assert!(constructed
                    .unwrap_err()
                    .to_string()
                    .contains("unknown Kafka protocol"));
            } else {
                let crate::mq::Spec::Kafka(spec) = constructed.unwrap() else {
                    panic!("expected the native Kafka sink");
                };
                assert_eq!(spec.simple, selected);
            }
            checked += 1;
        }
        checked
    }

    #[test]
    fn borrowed_binary_matches_snapshot_for_json_and_avro() -> Result<()> {
        let (table, row) = crate::codec::bench::binary_fixture(8)?;
        let mut buffers = crate::codec::TypedBuffers::default();
        let images = buffers.decode(&table, &row)?;
        let new = table.wire_values(&row.key, &row.value)?;
        let old = table.wire_values(&row.key, &row.old_value)?;
        for format in ["json", "avro"] {
            let cfg = Config {
                encoding_format: format.into(),
                ..Default::default()
            };
            let plans = Default::default();
            let actual = row_values_with(
                &table,
                0,
                1,
                42,
                images.after,
                images.before,
                None,
                &cfg,
                usize::MAX,
                None,
                7,
                &native_marshal,
                &plans,
            )?;
            let expected = cached_row_values(
                &table,
                1,
                42,
                Some(&new),
                Some(&old),
                None,
                &cfg,
                usize::MAX,
                None,
                7,
                &plans,
            )?;
            assert_eq!(actual.value, expected.value, "{format}");
        }
        Ok(())
    }

    #[test]
    fn typed_and_snapshot_rows_preserve_escaped_bytes_and_schema_version() -> Result<()> {
        use crate::codec::Datum;
        let mut schema = serde_json::from_str::<Value>(include_str!(
            "../../../tests/fixtures/sql-batch-native.json"
        ))?["tables"]["pk"]
            .take();
        schema["update_timestamp"] = json!(123);
        schema["cols"][1]["type"]["Tp"] = json!(253);
        schema["cols"][2]["type"]["Tp"] = json!(252);
        let table = Table::from_value(&schema, "db", "t")?;
        let cfg = Config::default();
        let plans = Default::default();
        let data = [
            Datum::Signed(i64::MIN),
            Datum::Text("<&>\u{2028}\u{2029}".into()),
            Datum::Text(STANDARD.encode(b"<\xff&").into()),
        ];
        let old = [Datum::Signed(i64::MIN), Datum::Null, Datum::Null];
        let packet = row_values_with(
            &table,
            0,
            8,
            9,
            Some(&data),
            Some(&old),
            None,
            &cfg,
            usize::MAX,
            None,
            10,
            &native_marshal,
            &plans,
        )?;
        let snapshot = cached_row_values(
            &table,
            8,
            9,
            Some(&data.map(Value::from)),
            Some(&old.map(Value::from)),
            None,
            &cfg,
            usize::MAX,
            None,
            10,
            &plans,
        )?;
        assert_eq!(packet.value, snapshot.value);
        assert_eq!(
            std::str::from_utf8(&packet.value)?,
            concat!(
                r#"{"version":1,"database":"db","table":"t","tableID":8,"type":"UPDATE","#,
                r#""commitTs":9,"buildTs":10,"schemaVersion":123,"data":{"id":"-9223372036854775808","#,
                r#""u":"\u003c\u0026\u003e\u2028\u2029","v":"\u003c\ufffd\u0026"},"#,
                r#""old":{"id":"-9223372036854775808","u":null,"v":null}}"#,
            )
        );
        Ok(())
    }

    #[test]
    fn original_simple_bootstrap_gates_preserve_default_protocol_and_zero_count() {
        assert_eq!(
            check_original_bootstrap_config("TestShouldSendBootstrapMsg", false),
            3
        );
    }

    #[test]
    fn original_simple_bootstrap_start_preserves_false_and_true_requests() {
        assert_eq!(
            check_original_bootstrap_config("TestShouldSendAllBootstrapAtStart", true),
            2
        );
    }
    #[test]
    fn native_json_all_types_schema_controls_rows_and_exact_bytes() {
        if utc_oracle("simple::tests::native_json_all_types_schema_controls_rows_and_exact_bytes") {
            return;
        }
        let fixture: Value =
            serde_json::from_str(include_str!("../../../tests/fixtures/simple-native.json"))
                .unwrap();
        assert_eq!(fixture["cases"].as_array().unwrap().len(), 42);
        let cfg = Config::default();
        let mut checked = 0;
        for case in fixture["cases"].as_array().unwrap() {
            let table = Table::from_value(&case["table_info"], "simple", "items").unwrap();
            let hex = case["raw"].as_str().unwrap();
            let raw = (0..hex.len())
                .step_by(2)
                .map(|i| u8::from_str_radix(&hex[i..i + 2], 16).unwrap())
                .collect::<Vec<_>>();
            let mut key = table.prefix.clone();
            key.extend((1u64 ^ (1 << 63)).to_be_bytes());
            let values = table.wire_values(&key, &raw).unwrap();
            for record in case["messages"].as_array().unwrap() {
                let expected = &record["expected"];
                let build = expected["buildTs"].as_i64().unwrap();
                let kind = record["kind"].as_str().unwrap();
                let message = match kind {
                    "watermark" => watermark(470232271403876354, &cfg, build).unwrap(),
                    "bootstrap" => bootstrap(&table, &cfg, 100_000_000, build).unwrap(),
                    "INSERT" | "UPDATE" | "DELETE" => row_values(
                        &table,
                        42,
                        470232271403876354,
                        if kind != "DELETE" {
                            Some(&values)
                        } else {
                            None
                        },
                        if kind != "INSERT" {
                            Some(&values)
                        } else {
                            None
                        },
                        Some(Checksum {
                            version: 1,
                            corrupted: false,
                            current: 123,
                            previous: 456,
                        }),
                        &cfg,
                        100_000_000,
                        None,
                        build,
                    )
                    .unwrap(),
                    _ => ddl(
                        kind.parse::<u64>().unwrap(),
                        "ALTER TABLE simple.items ADD COLUMN n INT",
                        470232271403876354,
                        Some(&table),
                        None,
                        &cfg,
                        100_000_000,
                        build,
                    )
                    .unwrap(),
                };
                assert!(message.key.is_empty());
                let actual: Value = serde_json::from_slice(&message.value).unwrap();
                assert_eq!(&actual, expected, "case {} kind {kind}", case["name"]);
                assert_eq!(
                    message.value,
                    STANDARD.decode(record["value"].as_str().unwrap()).unwrap(),
                    "bytes case {} kind {kind}",
                    case["name"]
                );
                checked += 1;
            }
        }
        assert_eq!(checked, 546);
        assert_eq!(fixture["ddl_types"].as_object().unwrap().len(), 256);
        for (kind, expected) in fixture["ddl_types"].as_object().unwrap() {
            assert_eq!(
                ddl_kind(kind.parse().unwrap()),
                expected.as_str().unwrap(),
                "DDL action {kind}"
            );
        }
    }
    #[tokio::test]
    async fn native_projection_keeps_bootstrap_checksum_and_legacy_protocol_bindings() {
        let uri = "kafka://localhost/events?protocol=simple";
        let replica=crate::native_toml::replica("[integrity]\nintegrity-check-level='correctness'\ncorruption-handle-level='error'\n[sink]\nsend-bootstrap-interval-in-sec=5\nsend-bootstrap-in-msg-count=100\nsend-all-bootstrap-at-start=true\n").unwrap();
        let prepared = crate::replica_validation::prepare(
            &json!({"sink_uri":uri,"replica_config":replica}),
            |_| async { Ok(()) },
        )
        .await
        .unwrap();
        crate::native_create::runtime_guard(&prepared.replica, uri)
            .await
            .unwrap();
        let crate::mq::Spec::Kafka(spec) = crate::mq::Spec::native(uri, &prepared.replica).unwrap()
        else {
            panic!()
        };
        let cfg = spec.simple.as_ref().unwrap();
        assert_eq!(cfg.bootstrap_interval_secs, 5);
        assert_eq!(cfg.bootstrap_message_count, 100);
        assert!(cfg.bootstrap_at_start);
        assert!(cfg.checksum);
        let mut disabled = cfg.clone();
        disabled.apply_replica(&json!({})).unwrap();
        assert!(!disabled.checksum);
        let saved = serde_json::to_value(&spec).unwrap();
        assert_eq!(
            serde_json::to_value(
                serde_json::from_value::<crate::kafka::Spec>(saved.clone()).unwrap()
            )
            .unwrap(),
            saved
        );
        let old = crate::kafka::Spec::parse("kafka://localhost/events", vec![]).unwrap();
        assert!(serde_json::to_value(old).unwrap().get("simple").is_none());
    }

    pub(super) fn utc_oracle(test: &str) -> bool {
        const ENV: &str = "TICDC_RS_FIXED_SIMPLE_ORACLE_TEST";
        const CHILD: &str = "FIXED_SIMPLE_ORACLE_CHILD ";
        if std::env::var(ENV).as_deref() == Ok(test) {
            let actual = crate::sql_timestamp::server_zone().unwrap().name();
            assert_eq!(actual, "UTC");
            println!("{CHILD}{}", serde_json::json!({"test":test,"zone":actual}));
            return false;
        }
        let child = std::process::Command::new(std::env::current_exe().unwrap())
            .args([test, "--exact", "--test-threads=1", "--show-output"])
            .env("TZ", "UTC")
            .env(ENV, test)
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::piped())
            .spawn()
            .unwrap();
        let pid = child.id();
        let output = child.wait_with_output().unwrap();
        assert!(
            output.status.success(),
            "{test}: {} {}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        let stdout = String::from_utf8(output.stdout).unwrap();
        assert!(
            stdout.contains("test result: ok. 1 passed; 0 failed; 0 ignored;"),
            "{stdout}"
        );
        let markers: Vec<_> = stdout
            .lines()
            .filter_map(|s| s.strip_prefix(CHILD))
            .collect();
        assert_eq!(markers.len(), 1, "{stdout}");
        let actual: serde_json::Value = serde_json::from_str(markers[0]).unwrap();
        assert_eq!(actual, serde_json::json!({"test":test,"zone":"UTC"}));
        println!(
            "FIXED_SIMPLE_ORACLE_CONTEXT {}",
            serde_json::json!({"test":test,"zone":"UTC","child_pid":pid})
        );
        true
    }

    #[test]
    fn simple_start_ts_uri_overrides_toml_and_requires_json() {
        let replica =
            crate::native_toml::replica("[sink.simple]\ninclude-start-ts = true").unwrap();
        let mut config = Config::default();
        config.apply_replica(&replica).unwrap();
        assert_eq!(config.include_start_ts, Some(true));
        config.encoding_format = "avro".into();
        assert!(config.validate().is_err());
        let mut overridden = crate::kafka::Spec::parse(
            "kafka://broker/events?protocol=simple&simple-include-start-ts=false",
            Vec::new(),
        )
        .unwrap()
        .simple
        .unwrap();
        overridden.apply_replica(&replica).unwrap();
        assert_eq!(overridden.include_start_ts, Some(false));
    }
}

#[cfg(test)]
mod large_tests {
    use super::*;
    use std::io::Read;
    fn plain(bytes: &[u8], method: Compression) -> Vec<u8> {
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
    fn json(bytes: &[u8], method: Compression) -> Value {
        serde_json::from_slice(&plain(bytes, method)).unwrap()
    }
    fn normalized(bytes: &[u8], method: Compression) -> Value {
        let mut v = json(bytes, method);
        v["buildTs"] = json!(0);
        if v["claimCheckLocation"].is_string() {
            v["claimCheckLocation"] = json!("$CLAIM");
        }
        v
    }
    fn stored(bytes: &[u8], raw_value: bool) -> Vec<u8> {
        if raw_value {
            bytes.to_vec()
        } else {
            let v: Value = serde_json::from_slice(bytes).unwrap();
            assert!(v["key"].is_null());
            STANDARD.decode(v["value"].as_str().unwrap()).unwrap()
        }
    }
    #[test]
    fn native_json_compression_handles_claim_objects_raw_value_and_error_order() {
        let fixture: Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/simple-large-native.json"
        ))
        .unwrap();
        assert_eq!(fixture["cases"].as_array().unwrap().len(), 1008);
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
            let raw_value = case["raw_value"] == true;
            let cfg = Config {
                large_message: Some(Large {
                    compression: method,
                    handle_key_only: case["policy"] == "handle-key-only",
                    claim_check: if case["policy"] == "claim-check" {
                        Some(crate::claim_check::Spec {
                            storage_uri: case["storage_uri"].as_str().unwrap().into(),
                            raw_value,
                        })
                    } else {
                        None
                    },
                }),
                ..Default::default()
            };
            let mut packets = Vec::new();
            let mut objects = Vec::new();
            let mut failed = false;
            let native_packets = case["packets"].as_array().unwrap();
            let native_objects = case["objects"].as_array().unwrap();
            for input in case["inputs"].as_array().unwrap() {
                let ts = input["ts"].as_u64().unwrap();
                let build = native_packets
                    .iter()
                    .map(|p| {
                        json(
                            &STANDARD.decode(p["value"].as_str().unwrap()).unwrap(),
                            method,
                        )
                    })
                    .chain(native_objects.iter().map(|o| {
                        json(
                            &stored(
                                &STANDARD.decode(o["bytes"].as_str().unwrap()).unwrap(),
                                raw_value,
                            ),
                            method,
                        )
                    }))
                    .find(|v| v["commitTs"] == ts)
                    .and_then(|v| v["buildTs"].as_i64())
                    .unwrap_or(1793818000000);
                let packet = match row_values(
                    &table,
                    table.id,
                    ts,
                    input["after"].as_array().map(Vec::as_slice),
                    input["before"].as_array().map(Vec::as_slice),
                    None,
                    &cfg,
                    max,
                    None,
                    build,
                ) {
                    Ok(p) => p,
                    Err(_) => {
                        failed = true;
                        break;
                    }
                };
                if let Some(claim) = &packet.claim {
                    objects.push(normalized(&stored(&claim.bytes, raw_value), method));
                    assert_eq!(
                        cfg.large_message
                            .as_ref()
                            .unwrap()
                            .claim_check
                            .as_ref()
                            .unwrap()
                            .location(&claim.name)
                            .unwrap(),
                        claim.location
                    );
                }
                if check(&packet, max).is_err() {
                    failed = true;
                    break;
                }
                packets.push(packet);
            }
            assert_eq!(failed, case["error"] == true, "error {serial}");
            let mut expected_objects = native_objects
                .iter()
                .map(|o| o["expected"].clone())
                .collect::<Vec<_>>();
            objects.sort_by_key(|v| v["commitTs"].as_u64().unwrap());
            expected_objects.sort_by_key(|v| v["commitTs"].as_u64().unwrap());
            assert_eq!(
                objects, expected_objects,
                "objects published before errors {serial}"
            );
            if failed {
                continue;
            }
            assert_eq!(
                packets.len(),
                native_packets.len(),
                "one Simple row per message {serial}"
            );
            for (packet, expected) in packets.iter().zip(native_packets) {
                assert_eq!(
                    normalized(&packet.value, method),
                    expected["expected"],
                    "record {serial}"
                );
                assert!(packet.key.is_empty());
                assert!(packet.value.len() + RECORD_OVERHEAD <= max);
            }
        }
    }
    #[test]
    fn native_ddl_size_check_and_compressed_watermark_exemption() {
        let fixture: Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/simple-large-native.json"
        ))
        .unwrap();
        assert_eq!(fixture["controls"].as_array().unwrap().len(), 9);
        for case in fixture["controls"].as_array().unwrap() {
            let method: Compression = serde_json::from_value(case["compression"].clone()).unwrap();
            let cfg = Config {
                large_message: Some(Large {
                    compression: method,
                    handle_key_only: false,
                    claim_check: None,
                }),
                ..Default::default()
            };
            if case["kind"] == "resolved" {
                let native = STANDARD
                    .decode(case["packet"]["value"].as_str().unwrap())
                    .unwrap();
                let build = json(&native, method)["buildTs"].as_i64().unwrap();
                let packet = watermark(470232271403876354, &cfg, build).unwrap();
                assert_eq!(
                    normalized(&packet.value, method),
                    case["packet"]["expected"]
                );
                assert!(packet.value.len() + RECORD_OVERHEAD > 1);
            } else {
                assert!(case["error"] == true);
                assert!(ddl(
                    if case["kind"] == "ddl" { 5 } else { 1 },
                    "ALTER TABLE large.items ADD n INT",
                    470232271403876354,
                    None,
                    None,
                    &cfg,
                    1,
                    1793818000000
                )
                .is_err());
            }
        }
    }
}

#[cfg(test)]
mod avro_tests {
    use super::*;

    #[test]
    fn native_view_metadata_and_nil_events_match_simple_avro_bytes() {
        let fixture: Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/mq-view-metadata-native.json"
        ))
        .unwrap();
        let previous = &fixture["cases"][0]["table_info"];
        let config = Config {
            encoding_format: "avro".into(),
            ..Default::default()
        };
        let mut checked = 0;
        for case in fixture["cases"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|c| c["protocol"] == "simple-avro")
        {
            assert!(case["encode_error"].is_null() && case["encode_panic"].is_null());
            assert_eq!(case["omitted"], false);
            let target = (
                case["target_schema"].as_str().unwrap().to_owned(),
                case["target_table"].as_str().unwrap().to_owned(),
            );
            let metadata = crate::mq::DdlMetadata {
                info: &case["table_info"],
                previous_info: Some(previous),
                header: None,
                previous: None,
                target_header: Some(&target),
                target_previous: None,
            };
            let table = crate::kafka::simple_view_metadata(
                case["source_schema"].as_str().unwrap(),
                case["source_table"].as_str().unwrap(),
                metadata,
            )
            .unwrap();
            let native = STANDARD.decode(case["value"].as_str().unwrap()).unwrap();
            let expected = read(&native);
            let build = payload(&expected)["buildTs"].as_i64().unwrap();
            let actual = ddl(
                case["ddl_type"].as_u64().unwrap(),
                case["query"].as_str().unwrap(),
                case["commit_ts"].as_u64().unwrap(),
                table.as_ref(),
                None,
                &config,
                1_000_000,
                build,
            )
            .unwrap();
            assert_eq!(read(&actual.value), expected);
            assert_eq!(actual.value, native);
            checked += 1;
        }
        assert_eq!(checked, 12);
    }

    #[test]
    fn native_target_route_simple_avro_rows_bootstrap_and_ddl_are_byte_exact() {
        use crate::mq::routing_tests::{fixture, table, values, TS};
        let fixture = fixture();
        let table = table(&fixture);
        let cfg = Config {
            encoding_format: "avro".into(),
            ..Default::default()
        };
        let mut checked = 0;
        for (records, dml) in [(&fixture["cases"], true), (&fixture["ddls"], false)] {
            for case in records
                .as_array()
                .unwrap()
                .iter()
                .filter(|c| c["protocol"] == "simple-avro")
            {
                let native = STANDARD.decode(case["value"].as_str().unwrap()).unwrap();
                let expected = read(&native);
                let build = payload(&expected)["buildTs"].as_i64().unwrap();
                let kind = case["kind"].as_str().unwrap();
                let actual = if dml {
                    let (after, before) = values(kind);
                    row_values(
                        &table,
                        42,
                        TS,
                        after.as_deref(),
                        before.as_deref(),
                        None,
                        &cfg,
                        1_000_000,
                        None,
                        build,
                    )
                    .unwrap()
                } else if kind == "bootstrap" {
                    bootstrap(&table, &cfg, 1_000_000, build).unwrap()
                } else {
                    let action = case["ddl_type"].as_u64().unwrap();
                    ddl(
                        action,
                        case["query"].as_str().unwrap(),
                        TS,
                        (action != 2).then_some(&table),
                        None,
                        &cfg,
                        1_000_000,
                        build,
                    )
                    .unwrap()
                };
                assert_eq!(read(&actual.value), expected, "{kind}");
                assert_eq!(actual.value, native, "{kind}");
                checked += 1;
            }
        }
        assert_eq!(checked, 7);
    }

    /// Independent, schema-driven reader used only to compare the encoded bytes against the reference.
    /// It deliberately does not share the production writer's branch constants.
    pub(super) fn read(bytes: &[u8]) -> Value {
        struct Reader<'a> {
            bytes: &'a [u8],
            definitions: BTreeMap<String, Value>,
        }
        impl Reader<'_> {
            fn take(&mut self, n: usize) -> Vec<u8> {
                let v = self.bytes[..n].to_vec();
                self.bytes = &self.bytes[n..];
                v
            }
            fn long(&mut self) -> i64 {
                let mut out = 0u64;
                for shift in (0..70).step_by(7) {
                    let b = self.take(1)[0];
                    out |= u64::from(b & 127) << shift;
                    if b & 128 == 0 {
                        return ((out >> 1) as i64) ^ -((out & 1) as i64);
                    }
                }
                panic!("Avro varint overflow")
            }
            fn blob(&mut self) -> Vec<u8> {
                let n = usize::try_from(self.long()).unwrap();
                self.take(n)
            }
            fn name(schema: &Value) -> String {
                if let Some(name) = schema.as_str() {
                    return name.into();
                }
                let Some(name) = schema["name"].as_str() else {
                    return schema["type"].as_str().unwrap().into();
                };
                match schema["namespace"].as_str() {
                    Some(namespace) => format!("{namespace}.{name}"),
                    None => name.into(),
                }
            }
            fn value(&mut self, schema: &Value) -> Value {
                if let Some(types) = schema.as_array() {
                    let index = usize::try_from(self.long()).unwrap();
                    let branch = &types[index];
                    if branch == "null" {
                        return Value::Null;
                    }
                    let name = Self::name(branch);
                    let v = self.value(branch);
                    return json!({name:v});
                }
                if let Some(name) = schema.as_str() {
                    return match name {
                        "null" => Value::Null,
                        "boolean" => {
                            let v = self.take(1)[0];
                            assert!(v <= 1);
                            json!(v == 1)
                        }
                        "long" | "int" => json!(self.long()),
                        "float" => {
                            json!({"float32_bits":u32::from_le_bytes(self.take(4).try_into().unwrap())})
                        }
                        "double" => {
                            json!({"float64_bits":u64::from_le_bytes(self.take(8).try_into().unwrap())})
                        }
                        "string" => {
                            let bytes = self.blob();
                            match String::from_utf8(bytes) {
                                Ok(s) => json!(s),
                                Err(error) => {
                                    json!({"invalid_utf8":STANDARD.encode(error.into_bytes())})
                                }
                            }
                        }
                        "bytes" => json!(STANDARD.encode(self.blob())),
                        _ => {
                            let definition = self.definitions[name].clone();
                            self.value(&definition)
                        }
                    };
                }
                match schema["type"].as_str().unwrap() {
                    "record" => {
                        let mut out = serde_json::Map::new();
                        for field in schema["fields"].as_array().unwrap() {
                            out.insert(
                                field["name"].as_str().unwrap().into(),
                                self.value(&field["type"]),
                            );
                        }
                        Value::Object(out)
                    }
                    "enum" => {
                        let index = usize::try_from(self.long()).unwrap();
                        schema["symbols"][index].clone()
                    }
                    "array" | "map" => {
                        let mut array = Vec::new();
                        let mut map = serde_json::Map::new();
                        loop {
                            let mut count = self.long();
                            if count == 0 {
                                break;
                            }
                            let end = if count < 0 {
                                count = -count;
                                let size = usize::try_from(self.long()).unwrap();
                                Some(self.bytes.len() - size)
                            } else {
                                None
                            };
                            assert!(count <= 1_000_000);
                            for _ in 0..count {
                                if schema["type"] == "map" {
                                    let key = String::from_utf8(self.blob()).unwrap();
                                    assert!(map
                                        .insert(key, self.value(&schema["values"]))
                                        .is_none());
                                } else {
                                    array.push(self.value(&schema["items"]));
                                }
                            }
                            if let Some(end) = end {
                                assert_eq!(end, self.bytes.len())
                            }
                        }
                        if schema["type"] == "map" {
                            Value::Object(map)
                        } else {
                            Value::Array(array)
                        }
                    }
                    other => panic!("unsupported test reader schema {other}"),
                }
            }
        }
        let schema: Value = serde_json::from_str(include_str!("message.avsc")).unwrap();
        let definitions = schema
            .as_array()
            .unwrap()
            .iter()
            .map(|v| (Reader::name(v), v.clone()))
            .collect();
        let mut reader = Reader { bytes, definitions };
        let result = reader.value(&schema);
        assert!(reader.bytes.is_empty());
        result
    }
    pub(super) fn payload(v: &Value) -> &Value {
        v["com.pingcap.simple.avro.Message"]["payload"]
            .as_object()
            .unwrap()
            .values()
            .next()
            .unwrap()
    }
    pub(super) fn normalized(mut value: Value) -> Value {
        fn visit(v: &mut Value) {
            match v {
                Value::Array(values) => {
                    for v in values {
                        visit(v)
                    }
                }
                Value::Object(fields) => {
                    for (key, v) in fields {
                        if key == "buildTs" {
                            *v = json!(0)
                        } else if key == "claimCheckLocation" && !v.is_null() {
                            *v = json!({"string":"$CLAIM"})
                        } else {
                            visit(v)
                        }
                    }
                }
                _ => {}
            }
        }
        visit(&mut value);
        value
    }
    #[test]
    fn native_avro_all_types_schema_unions_controls_and_rows() {
        if super::tests::utc_oracle(
            "simple::avro_tests::native_avro_all_types_schema_unions_controls_and_rows",
        ) {
            return;
        }
        let fixture: Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/simple-avro-native.json"
        ))
        .unwrap();
        assert_eq!(fixture["cases"].as_array().unwrap().len(), 42);
        let cfg = Config {
            encoding_format: "avro".into(),
            ..Default::default()
        };
        cfg.validate().unwrap();
        let mut checked = 0;
        let mut exact = 0;
        for case in fixture["cases"].as_array().unwrap() {
            let table = Table::from_value(&case["table_info"], "simple", "items").unwrap();
            let hex = case["raw"].as_str().unwrap();
            let raw = (0..hex.len())
                .step_by(2)
                .map(|i| u8::from_str_radix(&hex[i..i + 2], 16).unwrap())
                .collect::<Vec<_>>();
            let mut key = table.prefix.clone();
            key.extend((1u64 ^ (1 << 63)).to_be_bytes());
            let values = table.wire_values(&key, &raw).unwrap();
            for record in case["messages"].as_array().unwrap() {
                let native = STANDARD.decode(record["value"].as_str().unwrap()).unwrap();
                let expected = read(&native);
                let build = payload(&expected)["buildTs"].as_i64().unwrap();
                let kind = record["kind"].as_str().unwrap();
                let actual = match kind {
                    "watermark" => watermark(470232271403876354, &cfg, build).unwrap(),
                    "bootstrap" => bootstrap(&table, &cfg, 100_000_000, build).unwrap(),
                    "INSERT" | "UPDATE" | "DELETE" => row_values(
                        &table,
                        42,
                        470232271403876354,
                        if kind != "DELETE" {
                            Some(&values)
                        } else {
                            None
                        },
                        if kind != "INSERT" {
                            Some(&values)
                        } else {
                            None
                        },
                        Some(Checksum {
                            version: 1,
                            corrupted: false,
                            current: 123,
                            previous: 456,
                        }),
                        &cfg,
                        100_000_000,
                        None,
                        build,
                    )
                    .unwrap(),
                    _ => ddl(
                        kind.parse().unwrap(),
                        "ALTER TABLE simple.items ADD COLUMN n INT",
                        470232271403876354,
                        Some(&table),
                        None,
                        &cfg,
                        100_000_000,
                        build,
                    )
                    .unwrap(),
                };
                assert!(actual.key.is_empty());
                assert_eq!(
                    read(&actual.value),
                    expected,
                    "case {} kind {kind}",
                    case["name"]
                );
                if !matches!(kind, "INSERT" | "UPDATE" | "DELETE") {
                    assert_eq!(actual.value, native, "bytes {} {kind}", case["name"]);
                    exact += 1;
                }
                checked += 1;
            }
        }
        assert_eq!(checked, 546);
        assert_eq!(exact, 420);
        assert_eq!(fixture["ddl_types"].as_object().unwrap().len(), 256);
        for (kind, expected) in fixture["ddl_types"].as_object().unwrap() {
            assert_eq!(ddl_kind(kind.parse().unwrap()), expected.as_str().unwrap());
        }
    }

    #[test]
    fn native_avro_previous_schema_and_create_omission() {
        let fixture: Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/simple-avro-native.json"
        ))
        .unwrap();
        let cfg = Config {
            encoding_format: "avro".into(),
            ..Default::default()
        };
        assert_eq!(fixture["pre_ddl"].as_array().unwrap().len(), 4);
        for case in fixture["pre_ddl"].as_array().unwrap() {
            let table = Table::from_value(&case["table_info"], "simple", "items").unwrap();
            let previous = Table::from_value(&case["previous_info"], "previous", "items").unwrap();
            let native = STANDARD.decode(case["value"].as_str().unwrap()).unwrap();
            let expected = read(&native);
            let build = payload(&expected)["buildTs"].as_i64().unwrap();
            let message = ddl(
                case["kind"].as_u64().unwrap(),
                "DDL with previous schema",
                470232271403876354,
                Some(&table),
                Some(&previous),
                &cfg,
                1000000,
                build,
            )
            .unwrap();
            assert_eq!(
                message.value, native,
                "DDL previous schema {}",
                case["kind"]
            );
        }
    }

    #[test]
    fn native_defaults_preserve_bit_bytes_and_both_wire_formats() {
        let fixture: Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/simple-default-native.json"
        ))
        .unwrap();
        assert_eq!(fixture["cases"].as_array().unwrap().len(), 13);
        for case in fixture["cases"].as_array().unwrap() {
            let table = Table::from_value(&case["table_info"], "defaults", "items").unwrap();
            for format in ["json", "avro"] {
                let native = STANDARD
                    .decode(case["messages"][format]["value"].as_str().unwrap())
                    .unwrap();
                let build = if format == "json" {
                    serde_json::from_slice::<Value>(&native).unwrap()["buildTs"]
                        .as_i64()
                        .unwrap()
                } else {
                    payload(&read(&native))["buildTs"].as_i64().unwrap()
                };
                let cfg = Config {
                    encoding_format: format.into(),
                    ..Default::default()
                };
                let message = bootstrap(&table, &cfg, 1000000, build).unwrap();
                assert_eq!(message.value, native, "{} {format}", case["name"]);
            }
        }
    }
}

#[cfg(test)]
mod avro_large_tests {
    use super::*;
    use std::io::Read;
    fn plain(bytes: &[u8], method: Compression) -> Vec<u8> {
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
    fn json(bytes: &[u8], method: Compression) -> Value {
        super::avro_tests::read(&plain(bytes, method))
    }
    fn normalized(bytes: &[u8], method: Compression) -> Value {
        super::avro_tests::normalized(json(bytes, method))
    }
    fn at(v: &Value) -> &Value {
        super::avro_tests::payload(v)
    }

    fn stored(bytes: &[u8], raw_value: bool) -> Vec<u8> {
        if raw_value {
            bytes.to_vec()
        } else {
            let v: Value = serde_json::from_slice(bytes).unwrap();
            assert!(v["key"].is_null());
            STANDARD.decode(v["value"].as_str().unwrap()).unwrap()
        }
    }
    #[test]
    fn native_avro_compression_handles_claim_objects_raw_value_and_error_order() {
        let fixture: Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/simple-avro-large-native.json"
        ))
        .unwrap();
        assert_eq!(fixture["cases"].as_array().unwrap().len(), 1008);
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
            let raw_value = case["raw_value"] == true;
            let cfg = Config {
                encoding_format: "avro".into(),
                large_message: Some(Large {
                    compression: method,
                    handle_key_only: case["policy"] == "handle-key-only",
                    claim_check: if case["policy"] == "claim-check" {
                        Some(crate::claim_check::Spec {
                            storage_uri: case["storage_uri"].as_str().unwrap().into(),
                            raw_value,
                        })
                    } else {
                        None
                    },
                }),
                ..Default::default()
            };
            let mut packets = Vec::new();
            let mut objects = Vec::new();
            let mut failed = false;
            let native_packets = case["packets"].as_array().unwrap();
            let native_objects = case["objects"].as_array().unwrap();
            for input in case["inputs"].as_array().unwrap() {
                let ts = input["ts"].as_u64().unwrap();
                let build = native_packets
                    .iter()
                    .map(|p| {
                        json(
                            &STANDARD.decode(p["value"].as_str().unwrap()).unwrap(),
                            method,
                        )
                    })
                    .chain(native_objects.iter().map(|o| {
                        json(
                            &stored(
                                &STANDARD.decode(o["bytes"].as_str().unwrap()).unwrap(),
                                raw_value,
                            ),
                            method,
                        )
                    }))
                    .find(|v| at(v)["commitTs"] == ts)
                    .and_then(|v| at(&v)["buildTs"].as_i64())
                    .unwrap_or(1793818000000);
                let packet = match row_values(
                    &table,
                    table.id,
                    ts,
                    input["after"].as_array().map(Vec::as_slice),
                    input["before"].as_array().map(Vec::as_slice),
                    None,
                    &cfg,
                    max,
                    None,
                    build,
                ) {
                    Ok(p) => p,
                    Err(_) => {
                        failed = true;
                        break;
                    }
                };
                if let Some(claim) = &packet.claim {
                    objects.push(normalized(&stored(&claim.bytes, raw_value), method));
                    assert_eq!(
                        cfg.large_message
                            .as_ref()
                            .unwrap()
                            .claim_check
                            .as_ref()
                            .unwrap()
                            .location(&claim.name)
                            .unwrap(),
                        claim.location
                    );
                }
                if check(&packet, max).is_err() {
                    failed = true;
                    break;
                }
                packets.push(packet);
            }
            assert_eq!(failed, case["error"] == true, "error {serial}");
            let mut expected_objects = native_objects
                .iter()
                .map(|o| o["expected"].clone())
                .collect::<Vec<_>>();
            objects.sort_by_key(|v| at(v)["commitTs"].as_u64().unwrap());
            expected_objects.sort_by_key(|v| at(v)["commitTs"].as_u64().unwrap());
            assert_eq!(
                objects, expected_objects,
                "objects published before errors {serial}"
            );
            if failed {
                continue;
            }
            assert_eq!(
                packets.len(),
                native_packets.len(),
                "one Simple row per message {serial}"
            );
            for (packet, expected) in packets.iter().zip(native_packets) {
                assert_eq!(
                    normalized(&packet.value, method),
                    expected["expected"],
                    "record {serial}"
                );
                assert!(packet.key.is_empty());
                assert!(packet.value.len() + RECORD_OVERHEAD <= max);
            }
        }
    }
    #[test]
    fn native_ddl_size_check_and_compressed_watermark_exemption() {
        let fixture: Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/simple-avro-large-native.json"
        ))
        .unwrap();
        assert_eq!(fixture["controls"].as_array().unwrap().len(), 9);
        for case in fixture["controls"].as_array().unwrap() {
            let method: Compression = serde_json::from_value(case["compression"].clone()).unwrap();
            let cfg = Config {
                encoding_format: "avro".into(),
                large_message: Some(Large {
                    compression: method,
                    handle_key_only: false,
                    claim_check: None,
                }),
                ..Default::default()
            };
            if case["kind"] == "resolved" {
                let native = STANDARD
                    .decode(case["packet"]["value"].as_str().unwrap())
                    .unwrap();
                let build = at(&json(&native, method))["buildTs"].as_i64().unwrap();
                let packet = watermark(470232271403876354, &cfg, build).unwrap();
                assert_eq!(
                    normalized(&packet.value, method),
                    case["packet"]["expected"]
                );
                assert!(packet.value.len() + RECORD_OVERHEAD > 1);
            } else {
                assert!(case["error"] == true);
                assert!(ddl(
                    if case["kind"] == "ddl" { 5 } else { 1 },
                    "ALTER TABLE large.items ADD n INT",
                    470232271403876354,
                    None,
                    None,
                    &cfg,
                    1,
                    1793818000000
                )
                .is_err());
            }
        }
    }

    #[test]
    fn compressed_avro_checks_its_exact_encoded_boundary() {
        let fixture: Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/simple-avro-large-native.json"
        ))
        .unwrap();
        let table = Table::from_value(&fixture["tables"]["pk"], "large", "items").unwrap();
        let after = vec![
            json!(1),
            json!("a moderately long payload with a repeated repeated suffix"),
            json!(7),
        ];
        let before = vec![json!(1), json!("previous value"), json!(7)];
        for method in [Compression::None, Compression::Snappy, Compression::Lz4] {
            let cfg = Config {
                encoding_format: "avro".into(),
                large_message: Some(Large {
                    compression: method,
                    handle_key_only: false,
                    claim_check: None,
                }),
                ..Default::default()
            };
            for (after, before) in [
                (Some(after.as_slice()), None),
                (Some(after.as_slice()), Some(before.as_slice())),
                (None, Some(before.as_slice())),
            ] {
                let encode = |max| {
                    row_values(
                        &table,
                        table.id,
                        470232271403876354,
                        after,
                        before,
                        None,
                        &cfg,
                        max,
                        None,
                        1793820785000,
                    )
                };
                let packet = encode(1000000).unwrap();
                let boundary = packet.value.len() + RECORD_OVERHEAD;
                assert_eq!(encode(boundary).unwrap().value, packet.value);
                let error = encode(boundary - 1).err().unwrap();
                let error = error.downcast_ref::<TooLarge>().unwrap();
                assert_eq!((error.0, error.1), (boundary, boundary - 1));
            }
        }
    }
}
