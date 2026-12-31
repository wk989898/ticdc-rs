//! TiCDC Canal-JSON: one row per JSON value, with optional TiDB timestamps.
pub(crate) mod decoder;
pub(crate) mod row_batch;
pub(crate) mod txn;
use crate::compat::collections::BTreeMap;
use crate::{
    codec::{Table, WireCell},
    message::{
        json::{offsets, plain_text, Text},
        Message,
    },
};
use anyhow::{ensure, Context, Result};
use base64::{engine::general_purpose::STANDARD, Engine};
use serde::ser::SerializeMap;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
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
        let parsed = crate::compat::uri::Uri::parse(uri)?;
        self.output_row_key = match parsed.get("output-row-key") {
            b"" | b"0" | b"f" | b"F" | b"FALSE" | b"false" | b"False" => false,
            b"1" | b"t" | b"T" | b"TRUE" | b"true" | b"True" => true,
            bytes => {
                return Err(crate::ddl::Fatal(format!(
                    "[CDC:ErrSinkInvalidConfig]sink config invalid: strconv.ParseBool: parsing {}: invalid syntax",
                    crate::compat::escape::quote_bytes(bytes)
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

fn packet(value: &impl Serialize, config: &Config) -> Result<Message> {
    let mut bytes = crate::message::buffer::take(512);
    serde_json::to_writer(&mut bytes, value)?;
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

fn jdbc_type(column: &crate::codec::Column, value: &impl WireCell) -> i32 {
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
    if column.flag & 32 != 0 {
        if let Some(n) = value.unsigned() {
            java = match column.tp {
                1 if n > i8::MAX as u64 => 5,
                2 if n > i16::MAX as u64 => 4,
                3 if n > i32::MAX as u64 => -5,
                8 if n > i64::MAX as u64 => 3,
                _ => java,
            };
        }
    }
    java
}

fn column<'a>(column: &crate::codec::Column, value: &'a impl WireCell) -> Result<Text<'a>> {
    if value.is_null() {
        return Ok(Text::Null);
    }
    let binary = column.flag & 128 != 0;
    let text = if let Some(raw) = value.raw_bytes() {
        if !binary {
            return Ok(Text::String(std::str::from_utf8(raw)?.into()));
        }
        raw.iter().copied().map(char::from).collect()
    } else if matches!(column.tp, 249..=252) {
        let bytes = STANDARD.decode(value.text().context("invalid blob wire value")?)?;
        if binary {
            bytes.into_iter().map(char::from).collect()
        } else {
            String::from_utf8(bytes)?
        }
    } else if matches!(column.tp, 15 | 253 | 254) && binary {
        let text = value.text().context("invalid binary string wire value")?;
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
            (value.json().as_f64().context("invalid FLOAT wire value")? as f32).to_string()
        } else {
            value
                .json()
                .as_f64()
                .context("invalid DOUBLE wire value")?
                .to_string()
        }
    } else if column.tp == 245 {
        crate::json::checksum_from_text(value.text().context("invalid JSON wire value")?)?
    } else if let Some(text) = plain_text(value) {
        return Ok(text);
    } else {
        let json = value.json();
        ensure!(json.is_number(), "invalid numeric wire value");
        json.to_string()
    };
    Ok(Text::String(text.into()))
}

struct Image<'a, T> {
    table: &'a Table,
    offsets: &'a [usize],
    values: &'a [T],
    // For changed-column mode, compare the normalized wire text.
    compare: Option<&'a [T]>,
}

impl<T: WireCell> Serialize for Image<'_, T> {
    fn serialize<S: serde::Serializer>(
        &self,
        serializer: S,
    ) -> std::result::Result<S::Ok, S::Error> {
        use serde::ser::Error;
        let mut map =
            serializer.serialize_map(self.compare.is_none().then_some(self.offsets.len()))?;
        for &i in self.offsets {
            let col = &self.table.columns[i];
            let text = column(col, &self.values[i]).map_err(S::Error::custom)?;
            if let Some(current) = self.compare {
                if text == column(col, &current[i]).map_err(S::Error::custom)? {
                    continue;
                }
            }
            map.serialize_entry(&col.name, &text)?;
        }
        map.end()
    }
}

struct SqlTypes<'a, T>(&'a Table, &'a [usize], &'a [T]);
impl<T: WireCell> Serialize for SqlTypes<'_, T> {
    fn serialize<S: serde::Serializer>(
        &self,
        serializer: S,
    ) -> std::result::Result<S::Ok, S::Error> {
        let mut map = serializer.serialize_map(Some(self.1.len()))?;
        for &i in self.1 {
            let col = &self.0.columns[i];
            map.serialize_entry(&col.name, &jdbc_type(col, &self.2[i]))?;
        }
        map.end()
    }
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
    row_selected_with_key(
        table,
        ts,
        txn::Row {
            after,
            before,
            row_key: None,
        },
        config,
        max_bytes,
        selector,
    )
}
pub(crate) fn row_selected_with_key(
    table: &Table,
    ts: u64,
    row: txn::Row<'_>,
    config: &Config,
    max_bytes: usize,
    selector: Option<&crate::filter::ColumnFilter>,
) -> Result<Message> {
    RowEncoder::new(table, config, selector, &Default::default())?.encode(
        ts,
        row.after,
        row.before,
        max_bytes,
        row.row_key,
    )
}

// Fields follow serde_json::Map's lexical order for byte-compatible packets.
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct RowPayload<'a, T: WireCell> {
    #[serde(rename = "_tidb", skip_serializing_if = "Option::is_none")]
    extension: Option<Value>,
    data: [Image<'a, T>; 1],
    database: &'a str,
    es: u64,
    id: u64,
    is_ddl: bool,
    mysql_type: &'a serde_json::value::RawValue,
    old: Option<[Image<'a, T>; 1]>,
    pk_names: &'a [String],
    sql: &'a str,
    sql_type: SqlTypes<'a, T>,
    table: &'a str,
    ts: u64,
    #[serde(rename = "type")]
    kind: &'a str,
}

pub(crate) struct RowEncoder<'a> {
    table: &'a Table,
    config: &'a Config,
    columns: &'a Columns,
}

pub(crate) struct Columns {
    selected: Vec<usize>,
    mysql: Box<serde_json::value::RawValue>,
    primary: Vec<String>,
}

impl<'a> RowEncoder<'a> {
    pub(crate) fn new(
        table: &'a Table,
        config: &'a Config,
        selector: Option<&crate::filter::ColumnFilter>,
        plans: &'a crate::mq::plans::Plans,
    ) -> Result<Self> {
        let columns = crate::mq::plans::prepare(&plans.canal, || {
            let selected = offsets(table, selector);
            let primary = table
                .columns
                .iter()
                .filter(|c| c.flag & 2 != 0)
                .map(|c| c.name.clone())
                .collect();
            let mut mysql = BTreeMap::new();
            for &i in &selected {
                let col = &table.columns[i];
                mysql.insert(&col.name, col.canal_type(config.content_compatible)?);
            }
            Ok(Columns {
                selected,
                mysql: serde_json::value::to_raw_value(&mysql)?,
                primary,
            })
        })?;
        Ok(Self {
            table,
            config,
            columns,
        })
    }
    pub(crate) fn encode<T: WireCell>(
        &self,
        ts: u64,
        after: Option<&[T]>,
        before: Option<&[T]>,
        max_bytes: usize,
        row_key: Option<&[u8]>,
    ) -> Result<Message> {
        let (table, config) = (self.table, self.config);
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

        let selected = self.columns.selected.as_slice();
        ensure!(!selected.is_empty(), "Canal-JSON row has no stored columns");
        let data = Image {
            table,
            offsets: selected,
            values,
            compare: None,
        };
        let old = after.and(before).map(|previous| {
            [Image {
                table,
                offsets: selected,
                values: previous,
                compare: (config.only_output_updated_columns || config.content_compatible)
                    .then_some(values),
            }]
        });
        let extension = config.enable_tidb_extension.then(|| {
            let mut tidb = json!({"commitTs":ts});
            if config.output_row_key {
                tidb["rowkey"] = json!(row_key.map(|key| STANDARD.encode(key)));
            }
            tidb
        });
        let payload = RowPayload {
            extension,
            data: [data],
            database: table.target_db(),
            es: ts >> 18,
            id: 0,
            is_ddl: false,
            mysql_type: &self.columns.mysql,
            old,
            pk_names: &self.columns.primary,
            sql: "",
            sql_type: SqlTypes(table, selected, values),
            table: table.target_name(),
            ts: SystemTime::now().duration_since(UNIX_EPOCH)?.as_millis() as u64,
            kind,
        };
        // Only messages needing handle projection or claim-check need a mutable tree.
        let mut projected = None;
        let full = if kind == "DELETE" && config.delete_only_handle_key_columns {
            let mut message = serde_json::to_value(&payload)?;
            handle_projection(&mut message, table);
            let full = packet(&message, config)?;
            projected = Some(message);
            full
        } else {
            packet(&payload, config)?
        };
        if full.value.len() + crate::large_message::RECORD_OVERHEAD <= max_bytes {
            return Ok(full.with_row(log_info));
        }

        let mut message = match projected {
            Some(message) => message,
            None => serde_json::to_value(payload)?,
        };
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

    pub(crate) fn event(
        &self,
        row: &crate::cdcpb::event::Row,
        images: crate::codec::WireImages<'_, crate::codec::Datum<'_>>,
        max: usize,
    ) -> Result<Option<Message>> {
        let crate::codec::WireImages { before, after } = images;
        if before == after {
            return Ok(None);
        }
        Ok(Some(
            self.encode(row.commit_ts, after, before, max, Some(&row.key))?
                .with_start_ts(row.start_ts),
        ))
    }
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
#[cfg(test)]
pub(crate) fn event_selected(
    table: &Table,
    row: &crate::cdcpb::event::Row,
    config: &Config,
    max_bytes: usize,
    selector: Option<&crate::filter::ColumnFilter>,
) -> Result<Option<Message>> {
    let mut buffers = crate::codec::TypedBuffers::default();
    let images = buffers.decode(table, row)?;
    RowEncoder::new(table, config, selector, &Default::default())?.event(row, images, max_bytes)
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
mod encoder_options_tests {
    use super::*;

    fn fixture() -> Value {
        serde_json::from_str(include_str!(
            "../../../tests/fixtures/canal-encoder-options-native.json"
        ))
        .unwrap()
    }

    fn without_wall_clock(mut packet: Value) -> Value {
        assert!(packet["ts"].as_u64().unwrap() > 0);
        packet.as_object_mut().unwrap().remove("ts");
        packet
    }

    #[test]
    fn row_key_and_delete_projection_match_actual_native_encoder() {
        let fixture = fixture();
        let inputs = fixture["catalog"]["rows"].as_array().unwrap();
        let expected = fixture["observations"]["rows"].as_array().unwrap();
        assert_eq!((inputs.len(), expected.len()), (85, 85));
        let mut accepted = 0;
        let mut rejected = 0;
        for (input, reference) in inputs.iter().zip(expected) {
            assert_eq!(input["label"], reference["label"]);
            let table = Table::from_value_mode(
                &input["table_info"],
                input["schema"].as_str().unwrap(),
                input["table_info"]["name"]["O"].as_str().unwrap(),
                input["allow_ineligible"] == true,
            )
            .unwrap();
            let values = |name: &str| input[name].as_array().map(Vec::as_slice);
            let selector = input["selected"].as_array().map(|names| {
                crate::filter::ColumnFilter::compile(
                    &names
                        .iter()
                        .map(|n| n.as_str().unwrap().to_owned())
                        .collect::<Vec<_>>(),
                )
                .unwrap()
            });
            let key = input["row_key"]
                .as_str()
                .map(|s| STANDARD.decode(s).unwrap());
            let config = Config {
                enable_tidb_extension: input["extension"] == true,
                output_row_key: input["output_row_key"] == true,
                delete_only_handle_key_columns: input["delete_only_handle_key_columns"] == true,
                content_compatible: input["content_compatible"] == true,
                only_output_updated_columns: input["only_output_updated_columns"] == true,
                ..Default::default()
            };
            let result = row_selected_with_key(
                &table,
                input["commit_ts"].as_u64().unwrap(),
                txn::Row {
                    after: values("after"),
                    before: values("before"),
                    row_key: key.as_deref(),
                },
                &config,
                10 << 20,
                selector.as_ref(),
            );
            assert_eq!(
                result.is_ok(),
                reference["accepted"] == true,
                "{}: {:?}",
                input["label"],
                result.as_ref().err()
            );
            if let Ok(message) = result {
                let packet: Value = serde_json::from_slice(&message.value).unwrap();
                assert_eq!(
                    without_wall_clock(packet),
                    without_wall_clock(reference["packet"].clone()),
                    "{}",
                    input["label"]
                );
                accepted += 1;
            } else {
                assert!(reference["error"]
                    .as_str()
                    .unwrap()
                    .contains("not found valid columns"));
                rejected += 1;
            }
        }
        assert_eq!((accepted, rejected), (82, 3));
        println!("CANAL_NATIVE_ENCODER_OPTIONS 85 rows;82 accepted;3 rejected;all fields except wall-clock ts compared");
    }

    #[test]
    fn original_rowkey_reaches_the_encoder_from_a_wire_row() {
        let fixture = fixture();
        let input = &fixture["original_wire_input"];
        let table = Table::from_value(&input["table_info"], "test", "t").unwrap();
        let event = crate::cdcpb::event::Row {
            key: STANDARD.decode(input["row_key"].as_str().unwrap()).unwrap(),
            value: STANDARD
                .decode(input["after"]["row_v2"].as_str().unwrap())
                .unwrap(),
            op_type: 1,
            commit_ts: input["commit_ts"].as_u64().unwrap(),
            ..Default::default()
        };
        let config = Config {
            enable_tidb_extension: true,
            output_row_key: true,
            content_compatible: true,
            only_output_updated_columns: true,
            ..Default::default()
        };
        let message = event_selected(&table, &event, &config, 10 << 20, None)
            .unwrap()
            .unwrap();
        let actual: Value = serde_json::from_slice(&message.value).unwrap();
        assert_eq!(
            without_wall_clock(actual),
            without_wall_clock(fixture["original_packet"].clone())
        );
    }

    #[test]
    fn native_output_row_key_binding_and_mq_replica_projection() {
        let fixture = fixture();
        let inputs = fixture["catalog"]["configs"].as_array().unwrap();
        let expected = fixture["observations"]["configs"].as_array().unwrap();
        assert_eq!((inputs.len(), expected.len()), (41, 41));
        for (input, reference) in inputs.iter().zip(expected) {
            assert_eq!(input["label"], reference["label"]);
            let uri = input["uri"].as_str().unwrap();
            let mut replica = input["replica"].clone();
            let mut result = if crate::storage::is_storage(uri) {
                // This exercises Config.Apply's codec boundary. ChangeFeedInfo
                // later clears MQ-only file fields for an admitted storage feed.
                crate::storage::Spec::native(uri, &replica).map(|s| s.canal)
            } else {
                crate::mq::Spec::native(uri, &replica).map(|s| match s {
                    crate::mq::Spec::Kafka(s) => s.canal.unwrap(),
                    crate::mq::Spec::Pulsar(s) => s.canal,
                    _ => unreachable!(),
                })
            };
            if !input["embedded_force_replicate"].is_null() {
                replica["sink"]["force_replicate"] = input["embedded_force_replicate"].clone();
            }
            if let Ok(config) = &mut result {
                if let Err(error) = config.apply_replica(&replica) {
                    result = Err(error);
                }
            }
            assert_eq!(
                result.is_ok(),
                reference["accepted"] == true,
                "{}: {result:?}",
                input["label"]
            );
            match result {
                Ok(config) => {
                    let actual = json!({
                        "enable_tidb_extension":config.enable_tidb_extension,
                        "output_row_key":config.output_row_key,
                        "delete_only_handle_key_columns":config.delete_only_handle_key_columns,
                        "only_output_updated_columns":config.only_output_updated_columns,
                        "content_compatible":config.content_compatible,
                    });
                    assert_eq!(actual, reference["config"], "{}", input["label"]);
                }
                Err(error) => assert_eq!(
                    error.to_string(),
                    reference["error"].as_str().unwrap(),
                    "{}",
                    input["label"]
                ),
            }
        }
        println!("CANAL_NATIVE_ENCODER_OPTIONS_CONFIG 41 actual native v2 API to Config.Apply cases compared");
    }

    #[test]
    fn old_bindings_keep_their_bytes_and_enabled_options_round_trip() {
        let old = r#"{"enable_tidb_extension":true,"only_output_updated_columns":false,"content_compatible":false}"#;
        let config: Config = serde_json::from_str(old).unwrap();
        assert_eq!(serde_json::to_string(&config).unwrap(), old);
        for (row_key, delete) in [(true, false), (false, true), (true, true)] {
            let config = Config {
                output_row_key: row_key,
                delete_only_handle_key_columns: delete,
                ..Default::default()
            };
            let encoded = serde_json::to_value(&config).unwrap();
            assert_eq!(encoded.get("output_row_key").is_some(), row_key);
            assert_eq!(
                encoded.get("delete_only_handle_key_columns").is_some(),
                delete
            );
            assert_eq!(serde_json::from_value::<Config>(encoded).unwrap(), config);
        }
    }

    #[test]
    fn rowkey_query_bytes_and_duplicates_match_native_across_sink_schemes() {
        let fixture: Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/canal-output-row-key-native-URI.json"
        ))
        .unwrap();
        let inputs = fixture["catalog"]["configs"].as_array().unwrap();
        let observations = fixture["observations"]["configs"].as_array().unwrap();
        assert_eq!((inputs.len(), observations.len()), (120, 120));
        for (input, reference) in inputs.iter().zip(observations) {
            assert_eq!(input["label"], reference["label"]);
            let uri = input["uri"].as_str().unwrap();
            let mut results = vec![crate::mq::Spec::native(uri, &input["replica"])];
            if !uri.starts_with("pulsar+http:") {
                results.push(crate::mq::Spec::parse(uri, vec![]));
            }
            for result in results {
                assert_eq!(
                    result.is_ok(),
                    reference["accepted"] == true,
                    "{}: {:?}",
                    input["label"],
                    result.as_ref().err()
                );
                match result {
                    Ok(spec) => {
                        let config = match spec {
                            crate::mq::Spec::Kafka(s) => s.canal.unwrap(),
                            crate::mq::Spec::Pulsar(s) => s.canal,
                            crate::mq::Spec::Storage(s) => s.canal,
                            _ => unreachable!(),
                        };
                        assert_eq!(
                            config.output_row_key,
                            reference["config"]["output_row_key"] == true,
                            "{}",
                            input["label"]
                        );
                    }
                    Err(error) => assert_eq!(
                        error.to_string(),
                        reference["error"].as_str().unwrap(),
                        "{}",
                        input["label"]
                    ),
                }
            }
        }
        println!("CANAL_NATIVE_ROWKEY_URI 120 cases;5 schemes;native and supported legacy entrypoints compared");
    }

    #[tokio::test]
    async fn native_runtime_guard_accepts_canal_delete_projection() {
        for uri in [
            "kafka://host/events?protocol=canal-json",
            "pulsar://host/events?protocol=canal-json",
        ] {
            let prepared = crate::replica_validation::prepare(
            &json!({"sink_uri":uri,"replica_config":{"sink":{"delete_only_output_handle_key_columns":true}}}),
            |_| async {Ok(())},
        ).await.unwrap();
            crate::native_create::runtime_guard(&prepared.replica, uri)
                .await
                .unwrap();
        }
    }
}

#[cfg(test)]
mod original_metadata_tests {
    //! Original Canal DDL, checkpoint, and routed-name contracts, using captured inputs.
    use super::{decoder, Config};
    use crate::{codec::Table, large_message::Compression, message::Message};
    use base64::{engine::general_purpose::STANDARD, Engine};
    use serde_json::{json, Value};

    const LIMIT: usize = 10 << 20;

    fn records(root: &str, kind: &str) -> Vec<Value> {
        let fixture: Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/canal-DDL-checkpoint-native.json"
        ))
        .unwrap();
        fixture["observations"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|record| record["root"] == root && record["kind"] == kind)
            .map(|record| record["data"].clone())
            .collect()
    }

    fn config(record: &Value) -> Config {
        assert_eq!(record["config"]["Protocol"], 5);
        assert_eq!(record["error"], Value::Null);
        assert_eq!(record["returned_non_nil"], true);
        Config {
            enable_tidb_extension: record["config"]["EnableTiDBExtension"].as_bool().unwrap(),
            ..Default::default()
        }
    }

    fn encoder_config(root: &str, encoded: &Value) -> Config {
        let constructors = records(root, "new_row_encoder");
        let constructor = constructors
            .iter()
            .find(|record| record["object_id"] == encoded["encoder_id"])
            .unwrap();
        config(constructor)
    }

    fn document(value: &[u8]) -> Value {
        let mut value: Value = serde_json::from_slice(value).unwrap();
        // Both implementations use wall-clock milliseconds here, independently
        // from the exact commit TSO and its physical millisecond component.
        assert!(value["ts"].as_u64().unwrap() > 0);
        value.as_object_mut().unwrap().remove("ts");
        value
    }

    fn compare_packet(message: &Message, reference: &Value) -> Value {
        assert!(message.key.is_empty());
        assert!(reference["key"].is_null());
        let expected = STANDARD
            .decode(reference["value"].as_str().unwrap())
            .unwrap();
        let actual = document(&message.value);
        assert_eq!(actual, document(&expected));
        actual
    }

    fn decoder(config: &Config) -> decoder::Decoder {
        decoder::Decoder::new(config.enable_tidb_extension, Compression::None, LIMIT).unwrap()
    }

    fn encode_ddl(root: &str, encoded: &Value) -> (Config, Message) {
        assert!(encoded["error"].is_null());
        let config = encoder_config(root, encoded);
        let input = &encoded["input"];
        let message = super::ddl(
            input["target_schema"].as_str().unwrap(),
            input["target_table"].as_str().unwrap(),
            input["commit_ts"].as_u64().unwrap(),
            input["type"].as_u64().unwrap(),
            input["query"].as_str().unwrap(),
            &config,
            LIMIT,
        )
        .unwrap();
        compare_packet(&message, &encoded["message"]);
        (config, message)
    }

    #[test]
    fn original_encode_checkpoint_event() {
        let root = "TestEncodeCheckpointEvent";
        let checkpoints = records(root, "encode_checkpoint");
        assert_eq!(checkpoints.len(), 2);
        for checkpoint in checkpoints {
            let config = encoder_config(root, &checkpoint);
            let ts = checkpoint["commit_ts"].as_u64().unwrap();
            assert_eq!(ts, 2333);
            assert!(checkpoint["error"].is_null());
            let message = super::resolved(ts, &config, LIMIT).unwrap();
            if !config.enable_tidb_extension {
                assert!(message.is_none());
                assert!(checkpoint["message"].is_null());
                // The original test continues here. Its later disabled-decoder
                // branch has no native observations and is not claimed executed.
                continue;
            }
            let message = message.unwrap();
            compare_packet(&message, &checkpoint["message"]);
            let mut decoder = decoder(&config);
            decoder.add_key_value(&message.key, &message.value).unwrap();
            assert_eq!(
                decoder.has_next().unwrap(),
                Some(decoder::MessageType::Resolved)
            );
            assert_eq!(decoder.next_resolved_event().unwrap(), ts);
            assert_eq!(decoder.has_next().unwrap(), None);
        }
    }

    #[test]
    fn original_checkpoint_event_value_marshal() {
        let root = "TestCheckpointEventValueMarshal";
        let checkpoints = records(root, "encode_checkpoint");
        assert_eq!(checkpoints.len(), 1);
        let checkpoint = &checkpoints[0];
        let config = encoder_config(root, checkpoint);
        let ts = checkpoint["commit_ts"].as_u64().unwrap();
        assert_eq!(ts, 1024);
        let message = super::resolved(ts, &config, LIMIT).unwrap().unwrap();
        let value = compare_packet(&message, &checkpoint["message"]);
        assert_eq!(value["_tidb"]["watermarkTs"], ts);
        assert_eq!(value["type"], "TIDB_WATERMARK");
        assert_eq!(value["database"], "");
        assert_eq!(value["table"], "");
        assert_eq!(value["sql"], "");
        assert_eq!(value["isDdl"], false);
        assert_eq!(value["es"], 0);
        for name in ["data", "old", "sqlType", "mysqlType"] {
            assert!(value.as_object().unwrap().contains_key(name));
            assert!(value[name].is_null(), "{name}");
        }
    }

    #[test]
    fn original_new_canal_json_message_from_ddl() {
        let root = "TestNewCanalJSONMessageFromDDL";
        let messages = records(root, "ddl_JSON");
        assert_eq!(messages.len(), 2);
        for encoded in messages {
            let config = encoder_config(root, &encoded);
            let input = &encoded["input"];
            let ts = input["commit_ts"].as_u64().unwrap();
            let message = super::ddl(
                input["target_schema"].as_str().unwrap(),
                input["target_table"].as_str().unwrap(),
                ts,
                input["type"].as_u64().unwrap(),
                input["query"].as_str().unwrap(),
                &config,
                LIMIT,
            )
            .unwrap();
            let value = document(&message.value);
            let mut expected = encoded["message"].clone();
            assert!(expected["ts"].as_u64().unwrap() > 0);
            expected.as_object_mut().unwrap().remove("ts");
            assert_eq!(value, expected);
            assert!(value.is_object());
            assert_eq!(value["es"], ts >> 18);
            assert_eq!(value["isDdl"], true);
            assert_eq!(value["database"], "test");
            assert_eq!(value["table"], "person");
            assert_eq!(value["sql"], input["query"]);
            assert_eq!(value["type"], "CREATE");
            if config.enable_tidb_extension {
                assert!(value["_tidb"].is_object());
                assert_eq!(value["_tidb"]["commitTs"], ts);
            } else {
                assert!(!value.as_object().unwrap().contains_key("_tidb"));
            }
        }
    }

    #[test]
    fn original_ddl_event_with_extension() {
        let root = "TestDDLEventWithExtension";
        let messages = records(root, "encode_ddl");
        assert_eq!(messages.len(), 1);
        let encoded = &messages[0];
        let (config, message) = encode_ddl(root, encoded);
        assert!(config.enable_tidb_extension);
        let mut decoder = decoder(&config);
        decoder.add_key_value(&message.key, &message.value).unwrap();
        assert_eq!(decoder.has_next().unwrap(), Some(decoder::MessageType::Ddl));
        let event = decoder.next_ddl_event().unwrap();
        let input = &encoded["input"];
        assert_eq!(event.query, input["query"].as_str().unwrap());
        assert_eq!(event.commit_ts, input["commit_ts"].as_u64().unwrap());
        assert_eq!(event.schema, input["schema"].as_str().unwrap());
        assert_eq!(event.table, input["table"].as_str().unwrap());
    }

    #[test]
    fn original_encode_routed_ddl_event_uses_target_names() {
        let root = "TestEncodeRoutedDDLEventUsesTargetNames";
        let messages = records(root, "encode_ddl");
        assert_eq!(messages.len(), 1);
        let (config, message) = encode_ddl(root, &messages[0]);
        let mut decoder = decoder(&config);
        decoder.add_key_value(&message.key, &message.value).unwrap();
        assert_eq!(decoder.has_next().unwrap(), Some(decoder::MessageType::Ddl));
        let event = decoder.next_ddl_event().unwrap();
        assert_eq!(event.schema, "target_db");
        assert_eq!(event.table, "target_table");
        assert!(event.query.contains("`target_db`.`target_table`"));
    }

    #[test]
    fn original_encode_routed_dml_event_uses_target_names() {
        let root = "TestEncodeRoutedDMLEventUsesTargetNames";
        let appends = records(root, "append_row");
        assert_eq!(appends.len(), 1);
        let append = &appends[0];
        let config = encoder_config(root, append);
        let input = &append["input"];
        let mut table = Table::from_value_mode(
            &input["table_info"],
            input["source_schema"].as_str().unwrap(),
            input["source_table"].as_str().unwrap(),
            true,
        )
        .unwrap();
        table
            .set_target(crate::table_route::Name::new("target_db", "target_table"))
            .unwrap();
        let native = &input["after"];
        assert_eq!(native["native_reencoded_same_chunk"], true);
        let mut key = vec![b't'];
        key.extend_from_slice(&((table.id as u64) ^ (1 << 63)).to_be_bytes());
        key.extend_from_slice(b"_r");
        key.extend_from_slice(
            &((native["handle"].as_i64().unwrap() as u64) ^ (1 << 63)).to_be_bytes(),
        );
        let values = table
            .wire_values(
                &key,
                &STANDARD.decode(native["row_v2"].as_str().unwrap()).unwrap(),
            )
            .unwrap();
        let message = super::row(
            &table,
            input["commit_ts"].as_u64().unwrap(),
            Some(&values),
            None,
            &config,
            LIMIT,
        )
        .unwrap();
        let builds = records(root, "build");
        assert_eq!(builds.len(), 1);
        assert_eq!(builds[0]["messages"].as_array().unwrap().len(), 1);
        compare_packet(&message, &builds[0]["messages"][0]);
        let mut decoder = decoder(&config);
        decoder.add_key_value(&message.key, &message.value).unwrap();
        assert_eq!(decoder.has_next().unwrap(), Some(decoder::MessageType::Row));
        let event = decoder.next_dml_message().unwrap().materialize().unwrap();
        assert_eq!(event.schema, "target_db");
        assert_eq!(event.table, "target_table");
        assert_eq!(event.table_info()["name"]["O"], "target_table");
        assert_eq!(event.commit_ts, 0);
    }

    #[test]
    fn original_checkpoint_ts() {
        let root = "TestCheckpointTs";
        let checkpoints = records(root, "encode_checkpoint");
        assert_eq!(checkpoints.len(), 2);
        for checkpoint in checkpoints {
            let config = encoder_config(root, &checkpoint);
            let ts = checkpoint["commit_ts"].as_u64().unwrap();
            assert_eq!(ts, 179394);
            let message = super::resolved(ts, &config, LIMIT).unwrap();
            if !config.enable_tidb_extension {
                assert!(message.is_none());
                assert!(checkpoint["message"].is_null());
                continue;
            }
            let message = message.unwrap();
            compare_packet(&message, &checkpoint["message"]);
            let mut decoder = decoder(&config);
            decoder.add_key_value(&message.key, &message.value).unwrap();
            assert_eq!(
                decoder.has_next().unwrap(),
                Some(decoder::MessageType::Resolved)
            );
            assert_eq!(decoder.next_resolved_event().unwrap(), ts);
        }
    }

    #[test]
    fn original_create_table_ddl() {
        let root = "TestCreateTableDDL";
        let messages = records(root, "encode_ddl");
        assert_eq!(messages.len(), 2);
        for encoded in messages {
            let (config, message) = encode_ddl(root, &encoded);
            let mut decoder = decoder(&config);
            decoder.add_key_value(&message.key, &message.value).unwrap();
            assert_eq!(decoder.has_next().unwrap(), Some(decoder::MessageType::Ddl));
            let event = decoder.next_ddl_event().unwrap();
            let input = &encoded["input"];
            assert_eq!(event.query, input["query"].as_str().unwrap());
            assert_eq!(event.action, input["type"].as_u64().unwrap());
            assert_eq!(
                serde_json::to_value(&event.blocked.influence).unwrap(),
                json!("normal")
            );
            assert_eq!(event.schema, input["schema"].as_str().unwrap());
            assert_eq!(event.table, input["table"].as_str().unwrap());
            if config.enable_tidb_extension {
                assert_eq!(event.commit_ts, input["commit_ts"].as_u64().unwrap());
            } else {
                assert_eq!(event.commit_ts, 0);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn table(columns: Vec<Value>) -> Table {
        let mut fixture: Value =
            serde_json::from_str(include_str!("../../../tests/fixtures/decimal-rows.json"))
                .unwrap();
        let schema = &mut fixture["table_info"];
        let mut cols = vec![schema["cols"][0].clone()];
        for (i, mut column) in columns.into_iter().enumerate() {
            column["id"] = json!(i + 2);
            column["state"] = json!(5);
            cols.push(column);
        }
        schema["cols"] = json!(cols);
        Table::from_value(schema, "test", "canal").unwrap()
    }
    fn col(name: &str, tp: u64, flag: u64, length: i64, scale: i64) -> Value {
        json!({"name":{"O":name},"type":{"Tp":tp,"Flag":flag,"Flen":length,"Decimal":scale,"Charset":"binary","Elems":["a","b"]}})
    }
    fn decode(message: Message) -> Value {
        assert!(message.key.is_empty());
        serde_json::from_slice(&message.value).unwrap()
    }
    #[test]
    fn cached_columns_preserve_per_row_unsigned_types_and_changed_values() -> Result<()> {
        use crate::codec::Datum;
        let table = table(vec![col("u", 8, 32, 20, 0), col("a", 253, 0, 20, 0)]);
        let cfg = Config {
            only_output_updated_columns: true,
            ..Default::default()
        };
        let plans = Default::default();
        let encoder = RowEncoder::new(&table, &cfg, None, &plans)?;
        let before = [Datum::Signed(1), Datum::Unsigned(42), Datum::Null];
        let after = [
            Datum::Signed(1),
            Datum::Unsigned(u64::MAX),
            Datum::Text("x".into()),
        ];
        let insert = decode(encoder.encode(1, Some(&before), None, usize::MAX, None)?);
        assert_eq!(insert["sqlType"]["u"], -5);
        let update = decode(encoder.encode(2, Some(&after), Some(&before), usize::MAX, None)?);
        assert_eq!(update["sqlType"]["u"], 3);
        assert_eq!(update["data"][0]["u"], u64::MAX.to_string());
        assert_eq!(update["old"], json!([{"u":"42","a":null}]));
        let snapshot = [json!(1), json!("42"), Value::Null];
        let unchanged = decode(encoder.encode(
            3,
            Some(&before.map(Value::from)),
            Some(&snapshot),
            usize::MAX,
            None,
        )?);
        assert_eq!(unchanged["old"], json!([{}]));
        Ok(())
    }

    #[test]
    fn binary_latin1_and_text_are_lossless_with_numeric_values_as_strings() {
        let table = table(vec![
            col("b", 252, 128, 0, 0),
            col("v", 253, 128, 20, 0),
            col("txt", 251, 0, 0, 0),
            col("f", 4, 0, 12, -1),
            col("j", 245, 0, 0, 0),
        ]);
        let bytes: Vec<u8> = (0..=255).collect();
        let values = vec![
            json!(1),
            json!(STANDARD.encode(&bytes)),
            json!("\\xff\\x00"),
            json!(STANDARD.encode("中文")),
            json!(0.1),
            json!("{\"double\":1.0}"),
        ];
        let message = decode(
            row(
                &table,
                123 << 18,
                Some(&values),
                None,
                &Config::default(),
                10000,
            )
            .unwrap(),
        );
        assert_eq!(message["type"], "INSERT");
        assert_eq!(message["es"], 123);
        assert_eq!(message["pkNames"], json!(["id"]));
        assert!(message.get("_tidb").is_none());
        assert_eq!(
            message["data"][0]["b"]
                .as_str()
                .unwrap()
                .chars()
                .map(|c| c as u8)
                .collect::<Vec<_>>(),
            bytes
        );
        assert_eq!(message["data"][0]["v"], "ÿ\0");
        assert_eq!(message["data"][0]["txt"], "中文");
        assert_eq!(message["data"][0]["f"], "0.1");
        assert_eq!(message["data"][0]["j"], "{\"double\": 1}");
        assert_eq!(message["sqlType"]["b"], 2004);
        assert_eq!(message["sqlType"]["txt"], 2005);
        assert_eq!(message["old"], Value::Null);
    }
    #[test]
    fn unsigned_jdbc_promotion_depends_on_value_and_null_keeps_declared_type() {
        for (tp, boundary, base, promoted) in [
            (1, i8::MAX as u64, -6, 5),
            (2, i16::MAX as u64, 5, 4),
            (3, i32::MAX as u64, 4, -5),
            (8, i64::MAX as u64, -5, 3),
        ] {
            let table = table(vec![col("u", tp, 32, 20, 0)]);
            for (value, expected) in [
                (json!(boundary), base),
                (json!(boundary + 1), promoted),
                (Value::Null, base),
            ] {
                let message = decode(
                    row(
                        &table,
                        1,
                        Some(&[json!(1), value]),
                        None,
                        &Config::default(),
                        10000,
                    )
                    .unwrap(),
                );
                assert_eq!(message["sqlType"]["u"], expected, "tp={tp}");
            }
        }
    }
    #[test]
    fn primary_names_follow_schema_order_and_implicit_unique_is_empty() {
        let mut table = table(vec![col("second", 8, 0, 20, 0)]);
        table.columns[1].flag |= 2;
        table.keys = vec![(1, None), (0, None)];
        let message = decode(
            row(
                &table,
                1,
                Some(&[json!(1), json!(2)]),
                None,
                &Config::default(),
                10000,
            )
            .unwrap(),
        );
        assert_eq!(message["pkNames"], json!(["id", "second"]));
        table.primary = false;
        table.integer = false;
        table.keys = vec![(0, None)];
        for col in &mut table.columns {
            col.flag &= !2;
        }
        let message = decode(
            row(
                &table,
                1,
                Some(&[json!(1), json!(2)]),
                None,
                &Config::default(),
                10000,
            )
            .unwrap(),
        );
        assert_eq!(message["pkNames"], json!([]));
    }
    #[test]
    fn update_old_columns_null_transitions_and_full_types_follow_options() {
        let mut e = col("e", 247, 0, 1, 0);
        e["type"]["Elems"] = json!(["a'b", "line\n\\end"]);
        let table = table(vec![
            col("d", 246, 0, 65, 30),
            col("tm", 11, 0, 17, 6),
            col("s", 253, 0, 20, 0),
            e,
        ]);
        let before = vec![
            json!(1),
            json!("1.000000000000000000000000000000"),
            json!("-12:34:56.123456"),
            Value::Null,
            json!(1),
        ];
        let mut after = before.clone();
        after[3] = json!("new");
        let mut config = Config {
            enable_tidb_extension: true,
            ..Config::default()
        };
        let full = decode(row(&table, 99, Some(&after), Some(&before), &config, 10000).unwrap());
        assert_eq!(full["old"][0].as_object().unwrap().len(), 5);
        assert_eq!(full["mysqlType"]["d"], "decimal");
        config.content_compatible = true;
        let changed = decode(row(&table, 99, Some(&after), Some(&before), &config, 10000).unwrap());
        assert_eq!(changed["old"], json!([{"s":null}]));
        assert_eq!(changed["_tidb"], json!({"commitTs":99}));
        assert_eq!(changed["mysqlType"]["id"], "bigint(20)");
        assert_eq!(changed["mysqlType"]["d"], "decimal(65,30)");
        assert_eq!(changed["mysqlType"]["tm"], "time(6)");
        assert_eq!(changed["mysqlType"]["e"], "enum('a''b','line\\n\\end')");
        let deleted = decode(row(&table, 100, None, Some(&after), &config, 10000).unwrap());
        assert_eq!(deleted["type"], "DELETE");
        assert_eq!(deleted["old"], Value::Null);
        assert_eq!(deleted["data"], changed["data"]);
    }
    #[test]
    fn ddl_mapping_extension_watermarks_and_oversized_rows_are_explicit() {
        let mut config = Config::default();
        assert!(resolved(100, &config, 1000).unwrap().is_none());
        config.enable_tidb_extension = true;
        let watermark = decode(resolved(100, &config, 1000).unwrap().unwrap());
        assert_eq!(watermark["type"], "TIDB_WATERMARK");
        assert_eq!(watermark["_tidb"], json!({"watermarkTs":100}));
        for (kind, name) in [
            (1, "QUERY"),
            (3, "CREATE"),
            (4, "ERASE"),
            (5, "ALTER"),
            (7, "CINDEX"),
            (8, "DINDEX"),
            (11, "TRUNCATE"),
            (47, "RENAME"),
            (72, "ALTER"),
        ] {
            let value = decode(ddl("db", "t", 100, kind, "query", &config, 1000).unwrap());
            assert_eq!(value["type"], name);
            assert_eq!(value["isDdl"], true);
        }
        let table = table(vec![col("txt", 253, 0, 1000, 0)]);
        let error = row(
            &table,
            1,
            Some(&[json!(1), json!("x".repeat(1000))]),
            None,
            &config,
            512,
        )
        .err()
        .unwrap();
        assert!(error
            .downcast_ref::<crate::large_message::TooLarge>()
            .is_some());
    }
}
