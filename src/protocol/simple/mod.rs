//! TiCDC Simple JSON messages carry their schema version and independent DML records.
mod avro;
pub(crate) mod bootstrap;
pub(crate) mod decoder;
mod schema;
use crate::{
    codec::Table,
    large_message::{Compression, Spec as Large, TooLarge, RECORD_OVERHEAD},
    message::Message,
};
use anyhow::{ensure, Context, Result};
use base64::{engine::general_purpose::STANDARD, Engine};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::BTreeMap;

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
        // Native v2 retains legacy integrity metadata. Its sink DTO omits
        // SinkConfig.Integrity, which the new-architecture codec consumes.
        // Explicit codec configurations retain their checksum setting.
        self.checksum = false;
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
#[derive(Serialize)]
#[serde(untagged)]
enum Cell {
    Value(Value),
    Raw(Box<serde_json::value::RawValue>),
    #[serde(skip_serializing)]
    Avro(avro::Datum),
}
fn go_byte_string(mut bytes: &[u8]) -> Result<Box<serde_json::value::RawValue>> {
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
            let part = serde_json::to_string(std::str::from_utf8(&bytes[..valid])?)?;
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
struct Envelope {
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
    data: Option<BTreeMap<String, Cell>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    old: Option<BTreeMap<String, Cell>>,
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
impl Envelope {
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
pub fn version(table: &Table) -> Result<u64> {
    let v: Value = serde_json::from_str(&table.fingerprint)?;
    Ok(v["update_timestamp"].as_u64().unwrap_or(0))
}
fn json_bytes(value: &impl Serialize) -> Result<Vec<u8>> {
    Ok(String::from_utf8(serde_json::to_vec(value)?)?
        .replace('&', "\\u0026")
        .replace('<', "\\u003c")
        .replace('>', "\\u003e")
        .replace('\u{2028}', "\\u2028")
        .replace('\u{2029}', "\\u2029")
        .into_bytes())
}
fn native_marshal(value: &Envelope, cfg: &Config) -> Result<Vec<u8>> {
    cfg.compression().encode(if cfg.encoding_format == "avro" {
        avro::encode(value)?
    } else {
        json_bytes(value)?
    })
}
fn packet_with(
    value: &Envelope,
    cfg: &Config,
    marshal: &impl Fn(&Envelope, &Config) -> Result<Vec<u8>>,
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
fn columns(
    table: &Table,
    values: &[Value],
    only_keys: bool,
    selector: Option<&crate::filter::ColumnFilter>,
    cfg: &Config,
) -> Result<Option<BTreeMap<String, Cell>>> {
    if cfg.encoding_format == "avro" {
        return avro::columns(table, values, only_keys, selector);
    }
    ensure!(
        values.len() == table.columns.len(),
        "Simple column count mismatch"
    );
    let mut out = BTreeMap::new();
    for (i, (col, value)) in table.columns.iter().zip(values).enumerate() {
        if col.virtual_generated()
            || selector.is_some_and(|s| !s.matches(&col.name))
            || only_keys && !table.keys.iter().any(|(k, _)| *k == i)
        {
            continue;
        }
        if matches!(col.tp, 249..=252) && col.flag & 128 == 0 && !value.is_null() {
            let raw = STANDARD.decode(value.as_str().context("Simple BLOB wire value")?)?;
            if std::str::from_utf8(&raw).is_err() {
                out.insert(col.name.clone(), Cell::Raw(go_byte_string(&raw)?));
                continue;
            }
        }
        let value = if value.is_null() {
            Value::Null
        } else {
            match col.tp {
                7 => timestamp(value.as_str().context("Simple timestamp is not text")?)?,
                249..=252 => {
                    let raw = STANDARD.decode(value.as_str().context("Simple BLOB wire value")?)?;
                    Value::String(if col.flag & 128 != 0 {
                        STANDARD.encode(raw)
                    } else {
                        String::from_utf8_lossy(&raw).into_owned()
                    })
                }
                15 | 253 | 254 if col.flag & 128 != 0 => {
                    let escaped = value.as_str().context("Simple binary wire value")?;
                    let bytes = escaped
                        .split("\\x")
                        .skip(1)
                        .map(|b| u8::from_str_radix(b, 16))
                        .collect::<std::result::Result<Vec<_>, _>>()?;
                    Value::String(STANDARD.encode(bytes))
                }
                245 => Value::String(crate::json::checksum_from_text(
                    value.as_str().context("Simple JSON wire value")?,
                )?),
                4 => Value::String(
                    (value.as_f64().context("Simple FLOAT wire value")? as f32).to_string(),
                ),
                5 => Value::String(
                    value
                        .as_f64()
                        .context("Simple DOUBLE wire value")?
                        .to_string(),
                ),
                _ => Value::String(
                    value
                        .as_str()
                        .map(str::to_owned)
                        .unwrap_or_else(|| value.to_string()),
                ),
            }
        };
        out.insert(col.name.clone(), Cell::Value(value));
    }
    Ok((!out.is_empty()).then_some(out))
}
#[allow(clippy::too_many_arguments)]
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
    )
}
#[allow(clippy::too_many_arguments)]
fn row_values_with(
    table: &Table,
    start_ts: u64,
    physical: i64,
    ts: u64,
    after: Option<&[Value]>,
    before: Option<&[Value]>,
    checksum: Option<Checksum>,
    cfg: &Config,
    max: usize,
    selector: Option<&crate::filter::ColumnFilter>,
    build_ts: i64,
    marshal: &impl Fn(&Envelope, &Config) -> Result<Vec<u8>>,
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
    env.schema_version = version(table)?;
    env.checksum = checksum;
    env.data = after
        .map(|r| columns(table, r, false, selector, cfg))
        .transpose()?
        .flatten();
    env.old = before
        .map(|r| columns(table, r, false, selector, cfg))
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
        .map(|r| columns(table, r, true, selector, cfg))
        .transpose()?
        .flatten();
    env.old = before
        .map(|r| columns(table, r, true, selector, cfg))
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
pub fn row(
    table: &Table,
    row: &crate::cdcpb::event::Row,
    cfg: &Config,
    max: usize,
    selector: Option<&crate::filter::ColumnFilter>,
) -> Result<Option<Message>> {
    let before = if row.old_value.is_empty() {
        None
    } else {
        Some(table.wire_values(&row.key, &row.old_value)?)
    };
    let after = if row.op_type == 2 {
        None
    } else {
        ensure!(row.op_type == 1, "unknown Simple row operation");
        Some(table.wire_values(&row.key, &row.value)?)
    };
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
        after.as_deref(),
        before.as_deref(),
        checksum,
        cfg,
        max,
        selector,
        now_ms(),
        &native_marshal,
    )?))
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod large_tests;

#[cfg(test)]
mod avro_tests;

#[cfg(test)]
mod avro_large_tests;
