//! TiCDC's Debezium JSON envelopes, including schema changes and watermarks.
mod columns;
mod ddl;
pub mod decoder;
mod schema;
use crate::{codec::Table, message::Message};
use anyhow::{ensure, Result};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(default, deny_unknown_fields)]
pub struct Config {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub avro: Option<Box<crate::avro::Config>>,
    pub extension: bool,
    pub disable_schema: bool,
    pub old_value: bool,
    pub cluster_id: String,
    pub compression: crate::large_message::Compression,
}
impl Default for Config {
    fn default() -> Self {
        Self {
            avro: None,
            extension: false,
            disable_schema: false,
            old_value: true,
            cluster_id: "default".into(),
            compression: Default::default(),
        }
    }
}
impl Config {
    pub fn apply_replica(&mut self, replica: &Value, uri: &str) -> Result<()> {
        let parsed = crate::go_uri::Uri::parse(uri)?;
        if !parsed
            .query
            .contains_key(b"debezium-disable-schema".as_slice())
        {
            self.disable_schema = replica["sink"]["debezium_disable_schema"]
                .as_bool()
                .unwrap_or(false);
        }
        if let Some(avro) = &mut self.avro {
            ensure!(!self.disable_schema, "Debezium Avro requires schema");
            let codec = &replica["sink"]["kafka_config"]["codec_config"];
            for (key, mode) in [
                ("avro-decimal-handling-mode", &mut avro.decimal),
                ("avro-bigint-unsigned-handling-mode", &mut avro.unsigned),
            ] {
                if parsed.get(key).is_empty() {
                    if let Some(v) = codec[key.replace('-', "_")].as_str() {
                        *mode = v.to_owned();
                    }
                }
            }
            avro.apply_replica(replica)?;
        }
        self.old_value = replica["sink"]["debezium"]["output_old_value"]
            .as_bool()
            .unwrap_or(true);
        let large = &replica["sink"]["kafka_config"]["large_message_handle"];
        ensure!(
            large["large_message_handle_option"]
                .as_str()
                .is_none_or(|s| matches!(s, "" | "none")),
            "Debezium does not support large-message references"
        );
        self.compression = serde_json::from_value(json!(large
            ["large_message_handle_compression"]
            .as_str()
            .filter(|s| !s.is_empty())
            .unwrap_or("none")))?;
        ensure!(
            self.avro.is_none() || self.compression == crate::large_message::Compression::None,
            "Debezium Avro requires uncompressed Connect messages"
        );
        Ok(())
    }
}
fn bytes(value: &Value) -> Result<Vec<u8>> {
    Ok(serde_json::to_string(value)?
        .replace('&', "\\u0026")
        .replace('<', "\\u003c")
        .replace('>', "\\u003e")
        .replace('\u{2028}', "\\u2028")
        .replace('\u{2029}', "\\u2029")
        .into_bytes())
}
fn packet(key: Value, value: Value, cfg: &Config) -> Result<Message> {
    Ok(Message {
        key: cfg.compression.encode(bytes(&key)?)?,
        value: cfg.compression.encode(bytes(&value)?)?,
        claim: None,
        tombstone: false,
        ..Default::default()
    })
}
fn source(db: &str, table: &str, ts: u64, cfg: &Config) -> Value {
    let mut value = json!({"version":"2.4.0.Final","connector":"TiCDC","name":cfg.cluster_id,"ts_ms":ts>>18,"snapshot":"false","db":db,"table":table,"server_id":0,"gtid":null,"file":"","pos":0,"row":0,"thread":0,"query":null,"commit_ts":ts,"cluster_id":cfg.cluster_id});
    if cfg.avro.is_some() {
        value["snapshot"] = Value::Null;
        value["thread"] = Value::Null;
    }
    value
}
// Legacy snapshots route database DDL through a table's topic. The database
// envelope itself must carry no table identity.
pub(crate) fn ddl_table_name(name: &str, kind: u64) -> &str {
    if crate::schema_ddl::is_schema_kind(kind) {
        ""
    } else {
        name
    }
}
pub(super) fn sanitize(name: &str, topic: bool) -> String {
    let mut out = String::new();
    for (i, c) in name.chars().enumerate() {
        if c.is_ascii_alphabetic()
            || c == '_'
            || c.is_ascii_digit() && (topic || i > 0)
            || topic && c == '.'
        {
            out.push(c)
        } else {
            out.push('_');
            if i == 0 && !topic && c.is_ascii_digit() {
                out.push(c)
            }
        }
    }
    out
}
fn topic_name(table: &Table, cfg: &Config) -> String {
    format!(
        "{}.{}.{}",
        sanitize(&cfg.cluster_id, false),
        sanitize(table.target_db(), false),
        sanitize(table.target_name(), true)
    )
}
#[allow(clippy::too_many_arguments)]
pub fn row_values(
    table: &Table,
    ts: u64,
    after: Option<&[Value]>,
    before: Option<&[Value]>,
    cfg: &Config,
    selector: Option<&crate::filter::ColumnFilter>,
    now: i64,
) -> Result<Message> {
    let values = after
        .or(before)
        .ok_or_else(|| anyhow::anyhow!("Debezium row has no data"))?;
    let mut key = json!({"payload":columns::values(table,values,true,None,cfg)?});
    let mut value = json!({"payload":{"source":source(table.target_db(),table.target_name(),ts,cfg),"ts_ms":now,"transaction":null,"op":if after.is_none(){"d"}else if before.is_some(){"u"}else{"c"}}});
    value["payload"]["after"] = if let Some(after) = after {
        columns::values(table, after, false, selector, cfg)?
    } else {
        Value::Null
    };
    match before {
        None => value["payload"]["before"] = Value::Null,
        Some(before) if after.is_none() || cfg.old_value => {
            value["payload"]["before"] = columns::values(table, before, false, selector, cfg)?;
        }
        Some(_) => {}
    }
    if !cfg.disable_schema {
        let name = topic_name(table, cfg);
        let (key_name, row_name, envelope_name) = if cfg.avro.is_some() {
            (
                format!("{name}Key"),
                name.clone(),
                format!("{name}Envelope"),
            )
        } else {
            (
                format!("{name}.Key"),
                format!("{name}.Value"),
                format!("{name}.Envelope"),
            )
        };
        key["schema"] = json!({"type":"struct","name":key_name,"optional":false,"fields":schema::fields(table,cfg,true,None)?});
        let fields = schema::fields(table, cfg, false, selector)?;
        let before = json!({"type":"struct","optional":true,"name":row_name,"field":"before","fields":fields});
        let mut after = before.clone();
        after["field"] = json!("after");
        let mut envelope = schema::envelope(&envelope_name);
        let tail = envelope["fields"].as_array_mut().unwrap();
        tail.insert(0, after);
        tail.insert(0, before);
        value["schema"] = envelope;
    }
    Ok(
        packet(key, value, cfg)?.with_row(crate::message::RowLogInfo::from_values(
            table, 0, ts, after, before,
        )?),
    )
}
pub fn row(
    table: &Table,
    row: &crate::cdcpb::event::Row,
    cfg: &Config,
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
        ensure!(row.op_type == 1, "unknown Debezium row operation");
        Some(table.wire_values(&row.key, &row.value)?)
    };
    if after.is_none() && before.is_none() {
        return Ok(None);
    }
    Ok(Some(
        row_values(
            table,
            row.commit_ts,
            after.as_deref(),
            before.as_deref(),
            cfg,
            selector,
            crate::simple::now_ms(),
        )?
        .with_start_ts(row.start_ts),
    ))
}
pub fn watermark(ts: u64, cfg: &Config, now: i64) -> Result<Option<Message>> {
    if !cfg.extension {
        return Ok(None);
    }
    let mut key = json!({"payload":{}});
    let mut value =
        json!({"payload":{"source":source("","",ts,cfg),"ts_ms":now,"transaction":null,"op":"m"}});
    if !cfg.disable_schema {
        let name = format!("{}.watermark", sanitize(&cfg.cluster_id, false));
        key["schema"] =
            json!({"type":"struct","name":format!("{name}.Key"),"optional":false,"fields":[]});
        value["schema"] = schema::envelope(&format!("{name}.Envelope"));
    }
    Ok(Some(packet(key, value, cfg)?.with_checkpoint(ts)))
}
pub use ddl::ddl;

#[cfg(test)]
mod tests;

#[cfg(test)]
mod topic_name_tests;

#[cfg(test)]
mod original_codec_tests;

#[cfg(test)]
mod original_ddl_tests;

#[cfg(test)]
mod original_suite_tests;
