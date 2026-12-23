//! TiCDC Canal-JSON: one row per JSON value, with optional TiDB timestamps.
pub(crate) mod decoder;
#[cfg(test)]
mod encoder_options_tests;
#[cfg(test)]
mod original_metadata_tests;
pub(crate) mod row_batch;
pub(crate) mod txn;
use crate::{codec::Table, message::Message};
use anyhow::{ensure, Context, Result};
use base64::{engine::general_purpose::STANDARD, Engine};
use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};
use std::time::{SystemTime, UNIX_EPOCH};

#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(default, deny_unknown_fields)]
pub struct Config {
    pub enable_tidb_extension: bool,
    pub only_output_updated_columns: bool,
    pub content_compatible: bool,
    #[serde(skip_serializing_if = "disabled")]
    pub output_row_key: bool,
    #[serde(skip_serializing_if = "disabled")]
    pub delete_only_handle_key_columns: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub large_message: Option<crate::large_message::Spec>,
}

fn disabled(value: &bool) -> bool {
    !value
}

impl Config {
    pub(crate) fn bind_output_row_key(&mut self, uri: &str) -> Result<()> {
        let parsed = crate::go_uri::Uri::parse(uri)?;
        self.output_row_key = match parsed.get("output-row-key") {
            b"" | b"0" | b"f" | b"F" | b"FALSE" | b"false" | b"False" => false,
            b"1" | b"t" | b"T" | b"TRUE" | b"true" | b"True" => true,
            bytes => {
                return Err(crate::ddl::Fatal(format!(
                    "[CDC:ErrSinkInvalidConfig]sink config invalid: strconv.ParseBool: parsing {}: invalid syntax",
                    crate::replica_validation::go_quote::quote_bytes(bytes)
                )).into());
            }
        };
        Ok(())
    }

    pub(crate) fn apply_replica(&mut self, replica: &Value) -> Result<()> {
        let sink = &replica["sink"];
        self.content_compatible |= sink["content_compatible"].as_bool().unwrap_or(false);
        self.only_output_updated_columns |= sink["only_output_updated_columns"]
            .as_bool()
            .unwrap_or(false)
            || self.content_compatible;
        self.delete_only_handle_key_columns = sink["delete_only_output_handle_key_columns"]
            .as_bool()
            .unwrap_or(false);
        // Config.Apply reads the embedded SinkConfig field. The native v2 API
        // does not copy the top-level force_replicate flag into that field.
        if self.delete_only_handle_key_columns && sink["force_replicate"] == true {
            return Err(crate::ddl::Fatal("[CDC:ErrCodecInvalidConfig]force-replicate must be disabled when configuration \"delete-only-output-handle-key-columns\" is true.".into()).into());
        }
        Ok(())
    }
}

fn envelope(db: &str, table: &str, ts: u64, kind: &str, ddl: bool) -> Result<Value> {
    Ok(json!({
        "id":0,"database":db,"table":table,"pkNames":null,"isDdl":ddl,"type":kind,
        "es":ts >> 18,"ts":SystemTime::now().duration_since(UNIX_EPOCH)?.as_millis() as u64,
        "sql":"","sqlType":null,"mysqlType":null,"data":null,"old":null
    }))
}

fn packet(value: &Value, config: &Config) -> Result<Message> {
    let bytes = serde_json::to_vec(value)?;
    let value = config
        .large_message
        .as_ref()
        .map(|spec| spec.compression)
        .unwrap_or_default()
        .encode(bytes)?;
    Ok(Message {
        key: Vec::new(),
        value,
        claim: None,
        tombstone: false,
        ..Default::default()
    })
}
fn checked(message: Message, max_bytes: usize) -> Result<Message> {
    let size = message.key.len() + message.value.len() + crate::large_message::RECORD_OVERHEAD;
    if size > max_bytes {
        return Err(crate::large_message::TooLarge(size, max_bytes).into());
    }
    Ok(message)
}
fn handle_projection(message: &mut Value, table: &Table) {
    let keep = |name: &str| {
        table
            .keys
            .iter()
            .any(|(index, _)| table.columns[*index].name == name)
    };
    for name in ["data", "old"] {
        if let Some(rows) = message[name].as_array_mut() {
            for row in rows {
                if let Some(columns) = row.as_object_mut() {
                    columns.retain(|name, _| keep(name));
                }
            }
        }
    }
    for name in ["sqlType", "mysqlType"] {
        if let Some(columns) = message[name].as_object_mut() {
            columns.retain(|name, _| keep(name));
            if columns.is_empty() {
                message[name] = Value::Null;
            }
        }
    }
}

fn column(column: &crate::codec::Column, value: &Value) -> Result<(Value, i32)> {
    let binary = column.flag & 128 != 0;
    let mut java = match column.tp {
        1 => -6,
        2 => 5,
        3 | 9 | 247 => 4,
        8 => -5,
        4 => 7,
        5 => 8,
        7 | 12 => 93,
        10 => 91,
        11 => 92,
        16 | 248 => -7,
        246 => 3,
        249..=252 => {
            if binary {
                2004
            } else {
                2005
            }
        }
        15 | 253 => {
            if binary {
                2004
            } else {
                12
            }
        }
        254 => {
            if binary {
                2004
            } else {
                1
            }
        }
        _ => 12,
    };
    if value.is_null() {
        return Ok((Value::Null, java));
    }
    if column.flag & 32 != 0 {
        if let Some(n) = value.as_u64() {
            java = match column.tp {
                1 if n > i8::MAX as u64 => 5,
                2 if n > i16::MAX as u64 => 4,
                3 if n > i32::MAX as u64 => -5,
                8 if n > i64::MAX as u64 => 3,
                _ => java,
            };
        }
    }
    let text = if matches!(column.tp, 249..=252) {
        let bytes = STANDARD.decode(value.as_str().context("invalid blob wire value")?)?;
        if binary {
            bytes.into_iter().map(char::from).collect()
        } else {
            String::from_utf8(bytes)?
        }
    } else if matches!(column.tp, 15 | 253 | 254) && binary {
        let text = value.as_str().context("invalid binary string wire value")?;
        ensure!(text.len() % 4 == 0, "invalid binary string length");
        let mut result = String::new();
        for chunk in text.as_bytes().chunks_exact(4) {
            ensure!(&chunk[..2] == b"\\x", "invalid binary string escape");
            result.push(char::from(u8::from_str_radix(
                std::str::from_utf8(&chunk[2..])?,
                16,
            )?));
        }
        result
    } else if matches!(column.tp, 4 | 5) {
        // Display is fixed-point, like strconv.FormatFloat(..., 'f', -1, bits).
        if column.tp == 4 {
            (value.as_f64().context("invalid FLOAT wire value")? as f32).to_string()
        } else {
            value
                .as_f64()
                .context("invalid DOUBLE wire value")?
                .to_string()
        }
    } else if column.tp == 245 {
        crate::json::checksum_from_text(value.as_str().context("invalid JSON wire value")?)?
    } else if let Some(text) = value.as_str() {
        text.into()
    } else {
        ensure!(value.is_number(), "invalid numeric wire value");
        value.to_string()
    };
    Ok((Value::String(text), java))
}

#[cfg(test)]
pub fn row(
    table: &Table,
    ts: u64,
    after: Option<&[Value]>,
    before: Option<&[Value]>,
    config: &Config,
    max_bytes: usize,
) -> Result<Message> {
    row_selected(table, ts, after, before, config, max_bytes, None)
}

#[cfg(test)]
pub(crate) fn row_selected(
    table: &Table,
    ts: u64,
    after: Option<&[Value]>,
    before: Option<&[Value]>,
    config: &Config,
    max_bytes: usize,
    selector: Option<&crate::filter::ColumnFilter>,
) -> Result<Message> {
    row_selected_with_key(table, ts, after, before, config, max_bytes, selector, None)
}
pub(crate) fn row_selected_with_key(
    table: &Table,
    ts: u64,
    after: Option<&[Value]>,
    before: Option<&[Value]>,
    config: &Config,
    max_bytes: usize,
    selector: Option<&crate::filter::ColumnFilter>,
    row_key: Option<&[u8]>,
) -> Result<Message> {
    let values = after.or(before).context("Canal-JSON row has no data")?;
    ensure!(
        values.len() == table.columns.len() && before.is_none_or(|v| v.len() == values.len()),
        "Canal-JSON column count mismatch"
    );
    let log_info = crate::message::RowLogInfo::from_values(table, 0, ts, after, before)?;
    let kind = if after.is_none() {
        "DELETE"
    } else if before.is_none() {
        "INSERT"
    } else {
        "UPDATE"
    };
    let mut message = envelope(table.target_db(), table.target_name(), ts, kind, false)?;
    // RowEvent.PrimaryKeyColumnNames walks schema columns, including when the
    // primary index order differs. An implicit UNIQUE is not a primary key.
    message["pkNames"] = json!(table
        .columns
        .iter()
        .filter(|c| c.flag & 2 != 0)
        .map(|c| &c.name)
        .collect::<Vec<_>>());
    let (mut data, mut old, mut types, mut mysql) =
        (Map::new(), Map::new(), Map::new(), Map::new());
    for (i, col) in table.columns.iter().enumerate() {
        if col.virtual_generated() || selector.is_some_and(|s| !s.matches(&col.name)) {
            continue;
        }
        let (value, java) = column(col, &values[i])?;
        if let (Some(_), Some(before)) = (after, before) {
            let (previous, _) = column(col, &before[i])?;
            if !(config.only_output_updated_columns || config.content_compatible)
                || previous != value
            {
                old.insert(col.name.clone(), previous);
            }
        }
        data.insert(col.name.clone(), value);
        types.insert(col.name.clone(), json!(java));
        mysql.insert(
            col.name.clone(),
            json!(col.canal_type(config.content_compatible)?),
        );
    }
    ensure!(!data.is_empty(), "Canal-JSON row has no stored columns");
    message["data"] = json!([data]);
    if kind == "UPDATE" {
        message["old"] = json!([old]);
    }
    message["sqlType"] = Value::Object(types);
    message["mysqlType"] = Value::Object(mysql);
    if kind == "DELETE" && config.delete_only_handle_key_columns {
        handle_projection(&mut message, table);
    }
    if config.enable_tidb_extension {
        message["_tidb"] = json!({"commitTs":ts});
        if config.output_row_key {
            message["_tidb"]["rowkey"] = json!(row_key.map(|key| STANDARD.encode(key)));
        }
    }
    let full = packet(&message, config)?;
    if full.value.len() + crate::large_message::RECORD_OVERHEAD <= max_bytes {
        return Ok(full.with_row(log_info));
    }
    if config
        .large_message
        .as_ref()
        .is_some_and(|spec| spec.handle_key_only)
    {
        config
            .large_message
            .as_ref()
            .unwrap()
            .validate(config.enable_tidb_extension)?;
        handle_projection(&mut message, table);
        message["_tidb"]["onlyHandleKey"] = json!(true);
        let reduced = checked(packet(&message, config)?, max_bytes)?;
        log::warn!(
            "Canal-JSON oversized row uses handle-key-only table={} original_length={} length={} max_message_bytes={max_bytes}",
            table.qualified,
            full.value.len() + crate::large_message::RECORD_OVERHEAD,
            reduced.value.len() + crate::large_message::RECORD_OVERHEAD,
        );
        return Ok(reduced.with_row(log_info));
    }
    if let Some(claim_spec) = config
        .large_message
        .as_ref()
        .and_then(|spec| spec.claim_check.as_ref())
    {
        config
            .large_message
            .as_ref()
            .unwrap()
            .validate(config.enable_tidb_extension)?;
        let claim = claim_spec.prepare(&full)?;
        handle_projection(&mut message, table);
        message["_tidb"]["claimCheckLocation"] = json!(claim.location);
        let mut pointer = packet(&message, config)?;
        pointer.claim = Some(claim);
        // The transport publishes the object first, then checks reference size,
        // matching native claim-check's publication-before-encoding-error order.
        return Ok(pointer.with_row(log_info));
    }
    Ok(checked(full, max_bytes)?.with_row(log_info))
}

pub(crate) fn check_reference(message: &Message, max_bytes: usize) -> Result<()> {
    let length = message.key.len() + message.value.len() + crate::large_message::RECORD_OVERHEAD;
    if length > max_bytes {
        return Err(crate::large_message::TooLarge(length, max_bytes).into());
    }
    Ok(())
}

#[cfg(test)]
pub fn event(
    table: &Table,
    row: &crate::cdcpb::event::Row,
    config: &Config,
    max_bytes: usize,
) -> Result<Option<Message>> {
    event_selected(table, row, config, max_bytes, None)
}
pub(crate) fn event_selected(
    table: &Table,
    row: &crate::cdcpb::event::Row,
    config: &Config,
    max_bytes: usize,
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
        ensure!(row.op_type == 1, "unknown row operation");
        Some(table.wire_values(&row.key, &row.value)?)
    };
    if after.is_none() && before.is_none() || before.is_some() && before == after {
        return Ok(None);
    }
    Ok(Some(
        self::row_selected_with_key(
            table,
            row.commit_ts,
            after.as_deref(),
            before.as_deref(),
            config,
            max_bytes,
            selector,
            Some(&row.key),
        )?
        .with_start_ts(row.start_ts),
    ))
}

pub fn ddl(
    db: &str,
    table: &str,
    ts: u64,
    kind: u64,
    query: &str,
    config: &Config,
    _max_bytes: usize,
) -> Result<Message> {
    let event = match kind {
        3 => "CREATE",
        4 => "ERASE",
        11 => "TRUNCATE",
        14 | 47 => "RENAME",
        7 | 9 | 32 => "CINDEX",
        8 | 10 | 33 => "DINDEX",
        5 | 6 | 12 | 13 | 15 | 17 | 18 | 19 | 20 | 22 | 23 | 37 | 38 | 41 | 61 | 64 | 71 | 72 => {
            "ALTER"
        }
        _ => "QUERY",
    };
    let mut message = envelope(
        db,
        if kind == 1 || kind == 2 { "" } else { table },
        ts,
        event,
        true,
    )?;
    message["sql"] = json!(query);
    if config.enable_tidb_extension {
        message["_tidb"] = json!({"commitTs":ts});
    }
    Ok(packet(&message, config)?.with_ddl(query, 0, ts))
}

pub fn resolved(ts: u64, config: &Config, _max_bytes: usize) -> Result<Option<Message>> {
    if !config.enable_tidb_extension {
        return Ok(None);
    }
    let mut message = envelope("", "", ts, "TIDB_WATERMARK", false)?;
    message["_tidb"] = json!({"watermarkTs":ts});
    Ok(Some(packet(&message, config)?.with_checkpoint(ts)))
}

#[cfg(test)]
mod tests;
