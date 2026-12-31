//! TiCDC's Debezium JSON envelopes, including schema changes and watermarks.
mod columns;
mod ddl;
pub mod decoder;
mod schema;
use crate::{codec::Table, message::Message};
use anyhow::{ensure, Result};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
enum BinaryMode {
    #[default]
    Base64,
    Base64UrlSafe,
    Bytes,
    Hex,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub(crate) struct Handling {
    binary: BinaryMode,
    decimal_string: bool,
    unsigned_string: bool,
}

impl Handling {
    fn is_default(&self) -> bool {
        self == &Self::default()
    }

    pub(crate) fn configured(
        parsed: &crate::compat::uri::Uri,
        settings: &Value,
        json_protocol: bool,
    ) -> Result<Self> {
        let mode = |key: &str, default: &'static str| -> Result<&str> {
            let option = format!("debezium-{key}-handling-mode");
            if parsed.query.contains_key(option.as_bytes()) {
                return Ok(std::str::from_utf8(parsed.get(&option))?);
            }
            Ok(settings[format!("{}_handling_mode", key.replace('-', "_"))]
                .as_str()
                .unwrap_or(default))
        };
        let result = Self {
            decimal_string: match mode("decimal", "double")? {
                "double" => false,
                "string" => true,
                _ => anyhow::bail!("debezium-decimal-handling-mode must be double or string"),
            },
            unsigned_string: match mode("bigint-unsigned", "long")? {
                "long" => false,
                "string" => true,
                _ => anyhow::bail!("debezium-bigint-unsigned-handling-mode must be long or string"),
            },
            binary: match mode("binary", "base64")? {
                "base64" => BinaryMode::Base64,
                "bytes" => BinaryMode::Bytes,
                "base64-url-safe" => BinaryMode::Base64UrlSafe,
                "hex" => BinaryMode::Hex,
                _ => anyhow::bail!("invalid debezium-binary-handling-mode"),
            },
        };
        ensure!(
            json_protocol || result.is_default(),
            "Debezium handling modes require protocol=debezium"
        );
        Ok(result)
    }

    fn binary_value(&self, raw: &[u8]) -> String {
        use base64::{engine::general_purpose, Engine};
        match self.binary {
            BinaryMode::Hex => hex::encode(raw),
            BinaryMode::Base64UrlSafe => general_purpose::URL_SAFE.encode(raw),
            BinaryMode::Base64 | BinaryMode::Bytes => general_purpose::STANDARD.encode(raw),
        }
    }

    fn string_number(&self, tp: u64, flag: u64) -> bool {
        (tp == 246 && self.decimal_string) || (tp == 8 && flag & 32 != 0 && self.unsigned_string)
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(default, deny_unknown_fields)]
pub struct Config {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub avro: Option<Box<crate::avro::Config>>,
    pub extension: bool,
    pub disable_schema: bool,
    pub old_value: bool,
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub include_start_ts: bool,
    #[serde(skip_serializing_if = "Handling::is_default")]
    pub(crate) handling: Handling,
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
            include_start_ts: false,
            handling: Handling::default(),
            cluster_id: "default".into(),
            compression: Default::default(),
        }
    }
}
impl Config {
    pub fn apply_replica(&mut self, replica: &Value, uri: &str) -> Result<()> {
        let parsed = crate::compat::uri::Uri::parse(uri)?;
        self.handling =
            Handling::configured(&parsed, &replica["sink"]["debezium"], self.avro.is_none())?;
        if !parsed
            .query
            .contains_key(b"debezium-disable-schema".as_slice())
        {
            self.disable_schema = replica["sink"]["debezium_disable_schema"]
                .as_bool()
                .unwrap_or(false);
        }
        if !parsed
            .query
            .contains_key(b"debezium-include-start-ts".as_slice())
        {
            self.include_start_ts = replica["sink"]["debezium"]["include_start_ts"]
                .as_bool()
                .unwrap_or(false);
        }
        if let Some(avro) = &mut self.avro {
            ensure!(
                !self.include_start_ts,
                "debezium-include-start-ts requires protocol=debezium"
            );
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
            avro.apply_registry(replica)?;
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
use crate::message::json::{bytes, bytes_with_capacity};
fn packet(key: Value, value: Value, cfg: &Config) -> Result<Message> {
    Ok(Message {
        key: cfg.compression.encode(bytes(&key)?)?,
        value: cfg.compression.encode(bytes(&value)?)?,
        claim: None,
        tombstone: false,
        ..Default::default()
    })
}
// Serialize in lexical order, matching the existing JSON object encoding.
#[derive(Serialize)]
struct Source<'a> {
    cluster_id: &'a str,
    commit_ts: u64,
    connector: &'static str,
    db: &'a str,
    file: &'static str,
    gtid: (),
    name: &'a str,
    pos: u64,
    query: (),
    row: u64,
    server_id: u64,
    snapshot: Option<&'static str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    start_ts: Option<u64>,
    table: &'a str,
    thread: Option<u64>,
    ts_ms: u64,
    version: &'static str,
}

fn source<'a>(db: &'a str, table: &'a str, ts: u64, cfg: &'a Config) -> Source<'a> {
    Source {
        cluster_id: &cfg.cluster_id,
        commit_ts: ts,
        connector: "TiCDC",
        db,
        file: "",
        gtid: (),
        name: &cfg.cluster_id,
        pos: 0,
        query: (),
        row: 0,
        server_id: 0,
        snapshot: cfg.avro.is_none().then_some("false"),
        start_ts: None,
        table,
        thread: cfg.avro.is_none().then_some(0),
        ts_ms: ts >> 18,
        version: "2.4.0.Final",
    }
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
#[cfg(test)]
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
    RowEncoder::new(table, cfg, selector, &Default::default())?.encode(ts, after, before, now)
}

#[derive(Serialize)]
struct Envelope<'a, T> {
    payload: T,
    #[serde(skip_serializing_if = "Option::is_none")]
    schema: Option<&'a serde_json::value::RawValue>,
}

#[derive(Serialize)]
struct Payload<'a, T: crate::codec::WireCell> {
    after: Option<columns::Image<'a, T>>,
    // INSERT includes a null before. UPDATE can omit it entirely.
    #[serde(skip_serializing_if = "Option::is_none")]
    before: Option<Option<columns::Image<'a, T>>>,
    op: &'static str,
    source: Source<'a>,
    transaction: (),
    ts_ms: i64,
}

impl<T: Serialize> Envelope<'_, T> {
    fn encode(&self, size: usize) -> Result<Vec<u8>> {
        let schema_len = self.schema.map_or(0, |s| s.get().len());
        bytes_with_capacity(self, schema_len + size + 32)
    }
}

pub(crate) struct RowEncoder<'a> {
    table: &'a Table,
    cfg: &'a Config,
    schemas: &'a Schemas,
}

#[derive(Default)]
pub(crate) struct Schemas {
    key_columns: columns::Projection,
    row_columns: columns::Projection,
    key_schema: Option<Box<serde_json::value::RawValue>>,
    value_schema: Option<Box<serde_json::value::RawValue>>,
}
impl<'a> RowEncoder<'a> {
    pub(crate) fn new(
        table: &'a Table,
        cfg: &'a Config,
        selector: Option<&'a crate::filter::ColumnFilter>,
        plans: &'a crate::mq::plans::Plans,
    ) -> Result<Self> {
        let schemas = crate::mq::plans::prepare(&plans.debezium, || {
            let mut schemas = Schemas {
                key_columns: columns::Projection::new(table, true, None),
                row_columns: columns::Projection::new(table, false, selector),
                ..Default::default()
            };
            if cfg.disable_schema {
                return Ok(schemas);
            }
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
            let key = json!({"type":"struct","name":key_name,"optional":false,"fields":schema::fields(table,cfg,true,None)?});
            let fields = schema::fields(table, cfg, false, selector)?;
            let before = json!({"type":"struct","optional":true,"name":row_name,"field":"before","fields":fields});
            let mut after = before.clone();
            after["field"] = json!("after");
            let mut envelope = schema::envelope(&envelope_name);
            if cfg.include_start_ts {
                envelope["fields"][0]["fields"]
                    .as_array_mut()
                    .unwrap()
                    .push(json!({"type":"int64","optional":false,"field":"start_ts"}));
            }
            let tail = envelope["fields"].as_array_mut().unwrap();
            tail.insert(0, after);
            tail.insert(0, before);

            // Raw fragments bypass the formatter, so cache the already escaped bytes.
            let raw = |schema: &Value| -> Result<_> {
                Ok(serde_json::value::RawValue::from_string(
                    String::from_utf8(bytes(schema)?)?,
                )?)
            };
            schemas.key_schema = Some(raw(&key)?);
            schemas.value_schema = Some(raw(&envelope)?);
            Ok(schemas)
        })?;
        Ok(Self {
            table,
            cfg,
            schemas,
        })
    }

    pub(crate) fn encode<T: crate::codec::WireCell>(
        &self,
        ts: u64,
        after: Option<&[T]>,
        before: Option<&[T]>,
        now: i64,
    ) -> Result<Message> {
        self.encode_at(0, ts, after, before, now)
    }

    fn encode_at<T: crate::codec::WireCell>(
        &self,
        start_ts: u64,
        ts: u64,
        after: Option<&[T]>,
        before: Option<&[T]>,
        now: i64,
    ) -> Result<Message> {
        let (table, cfg, schemas) = (self.table, self.cfg, self.schemas);
        let values = after
            .or(before)
            .ok_or_else(|| anyhow::anyhow!("Debezium row has no data"))?;
        let key = Envelope {
            payload: schemas.key_columns.image(table, values, cfg)?,
            schema: schemas.key_schema.as_deref(),
        };
        let image = |values| schemas.row_columns.image(table, values, cfg);
        let payload = Payload {
            after: after.map(image).transpose()?,
            before: match before {
                None => Some(None),
                Some(values) if after.is_none() || cfg.old_value => Some(Some(image(values)?)),
                Some(_) => None,
            },
            op: if after.is_none() {
                "d"
            } else if before.is_some() {
                "u"
            } else {
                "c"
            },
            source: Source {
                start_ts: cfg.include_start_ts.then_some(start_ts),
                ..source(table.target_db(), table.target_name(), ts, cfg)
            },
            transaction: (),
            ts_ms: now,
        };
        let images = usize::from(payload.after.is_some())
            + usize::from(matches!(payload.before, Some(Some(_))));
        let value = Envelope {
            payload,
            schema: schemas.value_schema.as_deref(),
        };
        Ok(Message {
            key: cfg
                .compression
                .encode(key.encode(schemas.key_columns.estimated_size)?)?,
            value: cfg
                .compression
                .encode(value.encode(384 + images * schemas.row_columns.estimated_size)?)?,
            ..Default::default()
        }
        .with_row(crate::message::RowLogInfo::from_values(
            table, 0, ts, after, before,
        )?))
    }

    pub(crate) fn row(
        &self,
        row: &crate::cdcpb::event::Row,
        images: crate::codec::WireImages<'_, crate::codec::Datum<'_>>,
    ) -> Result<Option<Message>> {
        if images.routing_values().is_none() {
            return Ok(None);
        }
        Ok(Some(
            self.encode_at(
                row.start_ts,
                row.commit_ts,
                images.after,
                images.before,
                crate::simple::now_ms(),
            )?
            .with_start_ts(row.start_ts),
        ))
    }
}

#[cfg(test)]
pub fn row(
    table: &Table,
    row: &crate::cdcpb::event::Row,
    cfg: &Config,
    selector: Option<&crate::filter::ColumnFilter>,
) -> Result<Option<Message>> {
    let mut buffers = crate::codec::TypedBuffers::default();
    RowEncoder::new(table, cfg, selector, &Default::default())?
        .row(row, buffers.decode(table, row)?)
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
mod tests {
    use super::*;
    use base64::{engine::general_purpose::STANDARD, Engine};
    #[test]
    fn streamed_images_match_sorted_payload_bytes() -> Result<()> {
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
        let old = &[json!(1), Value::Null, json!("-128")][..];
        let new = &[json!(2), json!("文<&>\u{2028}"), json!(128)][..];
        let prior = json!({"id":1,(name):null,"v":-128});
        let current = json!({"id":2,(name):new[1],"v":-1});
        for (old_value, disable_schema, avro) in [
            (true, false, false),
            (true, true, false),
            (false, false, false),
            (false, true, false),
            (true, false, true),
        ] {
            let cfg = Config {
                old_value,
                disable_schema,
                avro: avro.then(Default::default),
                ..Default::default()
            };
            let plans = Default::default();
            let encoder = RowEncoder::new(&table, &cfg, None, &plans)?;
            let mut source = json!({
                "version":"2.4.0.Final","connector":"TiCDC","name":"default","ts_ms":1,
                "snapshot":"false","db":"db","table":"t","server_id":0,"gtid":null,
                "file":"","pos":0,"row":0,"thread":0,"query":null,"commit_ts":262145,
                "cluster_id":"default"
            });
            if avro {
                source["thread"] = Value::Null;
                source["snapshot"] = Value::Null;
            }
            for (op, after, before) in [
                ("c", Some(new), None),
                ("u", Some(new), Some(old)),
                ("d", None, Some(old)),
            ] {
                let mut key = json!({"payload":{"id":if op=="d" {1} else {2}}});
                let mut value = json!({"payload":{
                    "op":op, "source":source, "transaction":null, "ts_ms":23,
                    "after":after.map(|_| &current), "before":before.map(|_| &prior)
                }});
                if op == "u" && !old_value {
                    value["payload"].as_object_mut().unwrap().remove("before");
                }
                if !disable_schema {
                    key["schema"] =
                        serde_json::from_str(encoder.schemas.key_schema.as_ref().unwrap().get())?;
                    value["schema"] =
                        serde_json::from_str(encoder.schemas.value_schema.as_ref().unwrap().get())?;
                }
                let message = encoder.encode(262145, after, before, 23)?;
                assert_eq!(message.key, bytes(&key)?);
                assert_eq!(message.value, bytes(&value)?);
            }
            assert!(encoder.encode(42, Some(&new[..2]), None, 23).is_err());
        }
        Ok(())
    }

    #[test]
    fn cached_schema_and_payload_escape_json_strings_identically() -> Result<()> {
        let value = json!({"<key&>":"文字\\\"\n<&>\u{2028}\u{2029}"});
        let reference = serde_json::to_string(&value)?
            .replace('&', "\\u0026")
            .replace('<', "\\u003c")
            .replace('>', "\\u003e")
            .replace('\u{2028}', "\\u2028")
            .replace('\u{2029}', "\\u2029");
        let raw = serde_json::value::RawValue::from_string(String::from_utf8(bytes(&value)?)?)?;
        let envelope = Envelope {
            payload: value,
            schema: Some(&raw),
        };
        assert_eq!(
            String::from_utf8(bytes(&envelope)?)?,
            format!("{{\"payload\":{reference},\"schema\":{reference}}}")
        );
        Ok(())
    }

    #[test]
    fn start_ts_is_declared_only_for_dml_and_uri_overrides_replica() {
        let fixture: Value =
            serde_json::from_str(include_str!("../../../tests/fixtures/debezium-native.json"))
                .unwrap();
        let case = &fixture["cases"][0];
        let table = Table::from_value(&case["table_info"], "db", "t").unwrap();
        let mut key = table.prefix.clone();
        key.extend((1u64 ^ (1 << 63)).to_be_bytes());
        let row = crate::cdcpb::event::Row {
            key,
            start_ts: 93,
            commit_ts: 104,
            value: hex::decode(case["raw"].as_str().unwrap()).unwrap(),
            op_type: 1,
            ..Default::default()
        };
        for (extra, enabled) in [("", true), ("&debezium-include-start-ts=false", false)] {
            let uri = format!(
                "kafka://broker/events?protocol=debezium&enable-tidb-extension=true{extra}"
            );
            let crate::mq::Spec::Kafka(spec) = crate::mq::Spec::native(
                &uri,
                &json!({"sink":{"debezium":{"include_start_ts":true}}}),
            )
            .unwrap() else {
                panic!()
            };
            let cfg = spec.debezium.unwrap();
            let packet = super::row(&table, &row, &cfg, None).unwrap().unwrap();
            let data: Value = serde_json::from_slice(&packet.value).unwrap();
            assert_eq!(
                data["payload"]["source"]["start_ts"].as_u64(),
                enabled.then_some(93)
            );
            assert_eq!(
                data["schema"]["fields"][2]["fields"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .any(|f| f["field"] == "start_ts"),
                enabled
            );
            let control: Value =
                serde_json::from_slice(&watermark(105, &cfg, 1).unwrap().unwrap().value).unwrap();
            assert!(control["payload"]["source"].get("start_ts").is_none());
        }
    }

    #[test]
    fn handling_modes_bind_from_toml_and_uri_without_changing_defaults() {
        let replica = crate::native_toml::replica(
            r#"[sink.debezium]
decimal-handling-mode = "string"
bigint-unsigned-handling-mode = "string"
binary-handling-mode = "bytes"
"#,
        )
        .unwrap();
        let kafka = |options: &str| {
            let uri = format!("kafka://broker/events?protocol=debezium{options}");
            let crate::mq::Spec::Kafka(spec) = crate::mq::Spec::native(&uri, &replica).unwrap()
            else {
                panic!("expected Kafka")
            };
            spec.debezium.unwrap()
        };
        let files = kafka("");
        assert!(files.handling.decimal_string && files.handling.unsigned_string);
        assert_eq!(files.handling.binary, BinaryMode::Bytes);
        assert_eq!(files.handling.binary_value(&[0xfb, 0xff]), "+/8=");
        let override_modes = kafka("&debezium-decimal-handling-mode=double&debezium-bigint-unsigned-handling-mode=long&debezium-binary-handling-mode=base64-url-safe");
        assert!(
            !override_modes.handling.decimal_string && !override_modes.handling.unsigned_string
        );
        assert_eq!(override_modes.handling.binary_value(&[0xfb, 0xff]), "-_8=");
        assert_eq!(
            kafka("&debezium-binary-handling-mode=hex")
                .handling
                .binary_value(&[0xfb, 0xff]),
            "fbff"
        );
        let default = serde_json::to_value(Config::default()).unwrap();
        assert!(default.get("handling").is_none());
        assert_eq!(
            serde_json::from_value::<Config>(default).unwrap().handling,
            Handling::default()
        );
        for invalid in [
            "debezium-decimal-handling-mode=long",
            "debezium-bigint-unsigned-handling-mode=double",
            "debezium-binary-handling-mode=",
            "debezium-binary-handling-mode=raw",
        ] {
            let uri = format!("kafka://broker/events?protocol=debezium&{invalid}");
            assert!(crate::mq::Spec::native(&uri, &replica).is_err(), "{uri}");
        }
        assert!(crate::kafka::Spec::parse(
            "kafka://broker/events?protocol=open-protocol&debezium-binary-handling-mode=hex",
            vec![]
        )
        .is_err());
    }

    #[test]
    fn handling_modes_preserve_large_defaults_and_binary_types() {
        let cfg = Config {
            handling: Handling {
                decimal_string: true,
                unsigned_string: true,
                binary: BinaryMode::Bytes,
            },
            ..Default::default()
        };
        for (tp, flag, default, kind, expected) in [
            (
                8,
                0,
                "9007199254740993",
                "int64",
                json!(9007199254740993_i64),
            ),
            (
                8,
                32,
                "18446744073709551615",
                "string",
                json!("18446744073709551615"),
            ),
            (
                246,
                0,
                "-0.10000000000000000001",
                "string",
                json!("-0.10000000000000000001"),
            ),
            (15, 128, "ab", "bytes", json!("YWI=")),
            (15, 0, "ab", "string", json!("ab")),
        ] {
            let meta = json!({"name":{"O":"c"},"type":{"Tp":tp,"Flag":flag},"default":default});
            let field = schema::field(&meta, &cfg).unwrap();
            assert_eq!(field["type"], kind);
            assert_eq!(field["default"], expected);
        }
    }

    fn diff(a: &Value, b: &Value, path: &str) -> String {
        if let (Some(a), Some(b)) = (a.as_object(), b.as_object()) {
            for k in a.keys().chain(b.keys()) {
                let x = a.get(k).unwrap_or(&Value::Null);
                let y = b.get(k).unwrap_or(&Value::Null);
                if x != y || a.contains_key(k) != b.contains_key(k) {
                    return diff(x, y, &format!("{path}/{k}"));
                }
            }
        }
        if let (Some(a), Some(b)) = (a.as_array(), b.as_array()) {
            if a.len() != b.len() {
                return format!("{path} lengths {} != {}", a.len(), b.len());
            }
            for (i, (a, b)) in a.iter().zip(b).enumerate() {
                if a != b {
                    return diff(a, b, &format!("{path}/{i}"));
                }
            }
        }
        format!("{path}: {a:?} != {b:?}")
    }

    #[test]
    fn native_all_types_schemas_old_values_controls_and_ddl_actions() {
        verify_native(
            include_str!("../../../tests/fixtures/debezium-native.json"),
            336,
            1024,
        );
    }

    #[test]
    fn native_defaults_widths_temporal_precision_and_generated_columns() {
        verify_native(
            include_str!("../../../tests/fixtures/debezium-edge-native.json"),
            384,
            0,
        );
    }

    fn verify_native(text: &str, expected_cases: usize, expected_actions: usize) {
        let fixture: Value = serde_json::from_str(text).unwrap();
        let cases = fixture["cases"].as_array().unwrap();
        assert_eq!(cases.len(), expected_cases);
        let ts = 470232271403876354;
        let mut checked = 0;
        for case in cases {
            let cfg = Config {
                extension: case["extension"].as_bool().unwrap(),
                disable_schema: case["disable_schema"].as_bool().unwrap(),
                old_value: case["old"].as_bool().unwrap(),
                cluster_id: "cluster.alpha".into(),
                ..Default::default()
            };
            let table = Table::from_value(&case["table_info"], "dbz.db", "items").unwrap();
            let text = case["raw"].as_str().unwrap();
            let raw = (0..text.len())
                .step_by(2)
                .map(|i| u8::from_str_radix(&text[i..i + 2], 16).unwrap())
                .collect::<Vec<_>>();
            let mut key = table.prefix.clone();
            key.extend((1u64 ^ (1 << 63)).to_be_bytes());
            let values = table.wire_values(&key, &raw).unwrap();
            for expected in case["messages"].as_array().unwrap() {
                let kind = expected["kind"].as_str().unwrap();
                let packet = match kind {
                    "watermark" => watermark(ts, &cfg, 0).unwrap(),
                    "table-ddl" => ddl(
                        "dbz.db",
                        "items",
                        ts,
                        17,
                        "ALTER TABLE `dbz.db`.`items` COMMENT='native'",
                        Some(&case["table_info"]),
                        None,
                        &cfg,
                        0,
                    )
                    .unwrap(),
                    "INSERT" | "UPDATE" | "DELETE" => Some(
                        row_values(
                            &table,
                            ts,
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
                            &cfg,
                            None,
                            0,
                        )
                        .unwrap(),
                    ),
                    _ => panic!("unknown native kind"),
                };
                if expected["omitted"] == true {
                    assert!(packet.is_none());
                    continue;
                }
                let packet = packet.unwrap();
                assert!(!packet.tombstone);
                let key: Value = serde_json::from_slice(&packet.key).unwrap();
                let value: Value = serde_json::from_slice(&packet.value).unwrap();
                assert!(
                    key == expected["expected_key"],
                    "key {} {kind} extension={} schema={} old={} {}",
                    case["name"],
                    cfg.extension,
                    !cfg.disable_schema,
                    cfg.old_value,
                    diff(&key, &expected["expected_key"], "")
                );
                assert!(
                    value == expected["expected_value"],
                    "value {} {kind} extension={} schema={} old={} {}",
                    case["name"],
                    cfg.extension,
                    !cfg.disable_schema,
                    cfg.old_value,
                    diff(&value, &expected["expected_value"], "")
                );
                checked += 1;
            }
        }
        assert_eq!(checked, expected_cases / 2 * 9);
        assert_eq!(fixture["ddls"].as_array().unwrap().len(), expected_actions);
        for expected in fixture["ddls"].as_array().unwrap() {
            let cfg = Config {
                extension: expected["extension"].as_bool().unwrap(),
                disable_schema: expected["disable_schema"].as_bool().unwrap(),
                cluster_id: "cluster.alpha".into(),
                ..Default::default()
            };
            let kind = expected["kind"].as_str().unwrap().parse::<u64>().unwrap();
            let actual = ddl(
                "dbz.db",
                "items",
                ts,
                kind,
                "ALTER TABLE `dbz.db`.`items` MODIFY v BIGINT",
                Some(&cases[0]["table_info"]),
                Some(("previous", "olditems")),
                &cfg,
                0,
            )
            .unwrap();
            if expected["omitted"] == true {
                assert!(actual.is_none(), "DDL {kind}");
                continue;
            }
            assert!(expected["error"].is_null());
            let actual = actual.unwrap();
            let key: Value = serde_json::from_slice(&actual.key).unwrap();
            let value: Value = serde_json::from_slice(&actual.value).unwrap();
            assert_eq!(key, expected["expected_key"], "DDL key {kind}");
            assert!(
                value == expected["expected_value"],
                "DDL value {kind} {}",
                diff(&value, &expected["expected_value"], "")
            );
            let native = STANDARD
                .decode(expected["value"].as_str().unwrap())
                .unwrap();
            assert!(!native.is_empty());
        }
    }

    #[test]
    fn native_options_and_compression_cover_keys_values_and_controls() {
        for kind in [1, 2, 26] {
            assert_eq!(ddl_table_name("t", kind), "");
        }
        for kind in [3, 4, 14, 21, 24, 42] {
            assert_eq!(ddl_table_name("t", kind), "t");
        }
        let mut replica = crate::config_binding::replica_defaults();
        replica["sink"]["debezium_disable_schema"] = json!(true);
        replica["sink"]["debezium"]["output_old_value"] = json!(false);
        replica["sink"]["kafka_config"]["large_message_handle"] = json!({
            "large_message_handle_option":"none", "large_message_handle_compression":"snappy"
        });
        let spec = crate::mq::Spec::native(
        "kafka://broker/events?protocol=debezium&enable-tidb-extension=true&debezium-disable-schema=false",
        &replica,
    ).unwrap().with_cluster_id("custom-cluster");
        let crate::mq::Spec::Kafka(spec) = spec else {
            panic!("expected Kafka")
        };
        let cfg = spec.debezium.unwrap();
        assert!(!cfg.disable_schema);
        assert!(!cfg.old_value);
        assert!(cfg.extension);
        assert_eq!(cfg.cluster_id, "custom-cluster");
        assert_eq!(cfg.compression, crate::large_message::Compression::Snappy);
        for option in ["handle-key-only", "claim-check"] {
            replica["sink"]["kafka_config"]["large_message_handle"]
                ["large_message_handle_option"] = json!(option);
            assert!(
                crate::mq::Spec::native("kafka://broker/events?protocol=debezium", &replica)
                    .is_err()
            );
        }
        for uri in [
            "kafka://broker/events?debezium-disable-schema=true",
            "kafka://broker/events?protocol=debezium&only-output-updated-columns=true",
        ] {
            assert!(crate::kafka::Spec::parse(uri, vec![]).is_err());
        }
        let fixture: Value =
            serde_json::from_str(include_str!("../../../tests/fixtures/debezium-native.json"))
                .unwrap();
        let case = &fixture["cases"][0];
        let table = Table::from_value(&case["table_info"], "dbz.db", "items").unwrap();
        let plain = Config {
            extension: true,
            ..Default::default()
        };
        let messages = |cfg: &Config| {
            vec![
                row_values(
                    &table,
                    470232271403876354,
                    Some(&[json!(1), json!(2)]),
                    None,
                    cfg,
                    None,
                    0,
                )
                .unwrap(),
                watermark(470232271403876354, cfg, 0).unwrap().unwrap(),
                ddl(
                    "dbz.db",
                    "items",
                    470232271403876354,
                    4,
                    "DROP TABLE `dbz.db`.`items`",
                    Some(&case["table_info"]),
                    None,
                    cfg,
                    0,
                )
                .unwrap()
                .unwrap(),
            ]
        };
        let decode = |method, bytes: &[u8]| match method {
            crate::large_message::Compression::None => bytes.to_vec(),
            crate::large_message::Compression::Snappy => {
                snap::raw::Decoder::new().decompress_vec(bytes).unwrap()
            }
            crate::large_message::Compression::Lz4 => {
                use std::io::Read;
                let mut out = Vec::new();
                lz4_flex::frame::FrameDecoder::new(bytes)
                    .read_to_end(&mut out)
                    .unwrap();
                out
            }
        };
        let expected = messages(&plain);
        for compression in [
            crate::large_message::Compression::None,
            crate::large_message::Compression::Snappy,
            crate::large_message::Compression::Lz4,
        ] {
            let cfg = Config {
                compression,
                ..plain.clone()
            };
            for (message, expected) in messages(&cfg).iter().zip(&expected) {
                assert_eq!(decode(compression, &message.key), expected.key);
                assert_eq!(decode(compression, &message.value), expected.value);
                assert!(!message.tombstone);
            }
        }
    }

    #[test]
    fn native_view_exchange_and_primary_index_order_schemas() {
        let fixture: Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/debezium-ddl-native.json"
        ))
        .unwrap();
        let cases = fixture["cases"].as_array().unwrap();
        assert_eq!(cases.len(), 28);
        compare_native_ddl_schemas(cases);
    }

    #[test]
    fn native_explicit_and_implicit_primary_key_schemas() {
        let fixture: Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/debezium-primary-native.json"
        ))
        .unwrap();
        let cases = fixture["cases"].as_array().unwrap();
        assert_eq!(cases.len(), 52);
        compare_native_ddl_schemas(cases);
    }

    #[test]
    fn native_zero_invalid_and_nullable_timestamp_defaults() {
        let fixture: Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/debezium-timestamp-default-native.json"
        ))
        .unwrap();
        let cases = fixture["cases"].as_array().unwrap();
        assert_eq!(cases.len(), 40);
        for case in cases {
            let cfg = Config {
                extension: case["extension"].as_bool().unwrap(),
                ..Default::default()
            };
            let actual = case["columns"]
                .as_array()
                .unwrap()
                .iter()
                .map(|column| schema::field(column, &cfg).unwrap())
                .collect::<Vec<_>>();
            assert_eq!(json!(actual), case["expected_fields"], "{}", case["label"]);
        }
    }

    #[test]
    fn native_sql_null_temporal_ddl_defaults() {
        let fixture: Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/debezium-timestamp-default-native.json"
        ))
        .unwrap();
        let cases = fixture["ddl_cases"].as_array().unwrap();
        assert_eq!(cases.len(), 4);
        for case in cases {
            let cfg = Config {
                extension: case["extension"].as_bool().unwrap(),
                disable_schema: case["disable_schema"].as_bool().unwrap(),
                cluster_id: "cluster.alpha".into(),
                ..Default::default()
            };
            let packet = ddl(
                "test",
                "nullable_temporal",
                470232271403876354,
                3,
                case["query"].as_str().unwrap(),
                Some(&case["table_info"]),
                None,
                &cfg,
                0,
            )
            .unwrap()
            .unwrap();
            let key: Value = serde_json::from_slice(&packet.key).unwrap();
            let value: Value = serde_json::from_slice(&packet.value).unwrap();
            assert_eq!(key, case["expected_key"]);
            assert_eq!(value, case["expected_value"]);
        }
    }

    fn compare_native_ddl_schemas(cases: &[Value]) {
        for case in cases {
            let cfg = Config {
                extension: case["extension"].as_bool().unwrap(),
                disable_schema: case["disable_schema"].as_bool().unwrap(),
                cluster_id: "cluster.alpha".into(),
                ..Default::default()
            };
            let actual = ddl(
                case["db"].as_str().unwrap(),
                case["table"].as_str().unwrap(),
                470232271403876354,
                case["kind"].as_u64().unwrap(),
                case["query"].as_str().unwrap(),
                Some(&case["table_info"]),
                Some((
                    case["previous_db"].as_str().unwrap(),
                    case["previous_table"].as_str().unwrap(),
                )),
                &cfg,
                0,
            )
            .unwrap()
            .unwrap();
            let key: Value = serde_json::from_slice(&actual.key).unwrap();
            let value: Value = serde_json::from_slice(&actual.value).unwrap();
            assert_eq!(key, case["expected_key"], "{}", case["label"]);
            assert!(
                value == case["expected_value"],
                "{} {}",
                case["label"],
                diff(&value, &case["expected_value"], "")
            );
        }
    }
}

#[cfg(test)]
mod topic_name_tests {
    use super::*;

    // All four upstream name sanitization cases.
    #[test]
    fn original_sanitize_name() {
        assert_eq!(
            sanitize("normalColumnName123", false),
            "normalColumnName123"
        );
        assert_eq!(
            sanitize("1ColumnNameStartWithNumber", false),
            "_1ColumnNameStartWithNumber"
        );
        assert_eq!(sanitize("A.B", false), "A_B");
        assert_eq!(sanitize("columnNameWith中文", false), "columnNameWith__");
    }

    // Upstream schema topic naming cases.
    #[test]
    fn original_get_schema_topic_name() {
        let table = Table::absent("1A.B", "columnNameWith中文");
        assert_eq!(
            topic_name(&table, &Config::default()),
            "default._1A_B.columnNameWith__"
        );
    }

    // Supplemental boundary corpus, emitted by the reference production helpers.
    #[test]
    fn name_and_topic_corpus() {
        let fixture: Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/debezium-topic-names-native.json"
        ))
        .unwrap();
        let rows = fixture.as_array().unwrap();
        assert_eq!(rows.len(), 442);
        for (i, row) in rows.iter().enumerate() {
            let cfg = Config {
                cluster_id: row["namespace"].as_str().unwrap().into(),
                ..Default::default()
            };
            let table = Table::absent(
                row["schema"].as_str().unwrap(),
                row["table"].as_str().unwrap(),
            );
            assert_eq!(
                topic_name(&table, &cfg),
                row["qualified"].as_str().unwrap(),
                "qualified row {i}"
            );
            if i < 441 {
                let input = row[["namespace", "schema", "table"][i % 3]]
                    .as_str()
                    .unwrap();
                assert_eq!(
                    sanitize(input, false),
                    row["name"].as_str().unwrap(),
                    "name row {i}"
                );
                assert_eq!(
                    sanitize(input, true),
                    row["topic"].as_str().unwrap(),
                    "topic row {i}"
                );
            }
        }
    }

    #[test]
    fn sanitized_names_reach_key_value_and_envelope_schemas() {
        let fixture: Value =
            serde_json::from_str(include_str!("../../../tests/fixtures/debezium-native.json"))
                .unwrap();
        let case = &fixture["cases"][0];
        let table = Table::from_value(&case["table_info"], "schema-name", "topic-name").unwrap();
        let text = case["raw"].as_str().unwrap();
        let raw = (0..text.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(&text[i..i + 2], 16).unwrap())
            .collect::<Vec<_>>();
        let mut key = table.prefix.clone();
        key.extend((1u64 ^ (1 << 63)).to_be_bytes());
        let values = table.wire_values(&key, &raw).unwrap();
        let cfg = Config {
            cluster_id: "cluster-id".into(),
            ..Default::default()
        };
        let packet = row_values(
            &table,
            470232271403876354,
            Some(&values),
            None,
            &cfg,
            None,
            0,
        )
        .unwrap();
        let key: Value = serde_json::from_slice(&packet.key).unwrap();
        let value: Value = serde_json::from_slice(&packet.value).unwrap();
        assert_eq!(
            key["schema"]["name"],
            "cluster_id.schema_name.topic_name.Key"
        );
        assert_eq!(
            value["schema"]["name"],
            "cluster_id.schema_name.topic_name.Envelope"
        );
        let row_fields = value["schema"]["fields"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|field| matches!(field["field"].as_str(), Some("before" | "after")))
            .collect::<Vec<_>>();
        assert_eq!(row_fields.len(), 2);
        for field in row_fields {
            assert_eq!(field["name"], "cluster_id.schema_name.topic_name.Value");
        }
        assert_eq!(value["payload"]["source"]["name"], "cluster-id");
        assert_eq!(value["payload"]["source"]["db"], "schema-name");
        assert_eq!(value["payload"]["source"]["table"], "topic-name");
    }
}

#[cfg(test)]
mod original_codec_tests {
    use super::*;

    fn verify_original_codec(root: &str, assertions: usize, calls: usize, json_assertions: usize) {
        let fixture: Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/debezium-codec-original-assertions.json"
        ))
        .unwrap();
        assert_eq!(fixture["original_assertions"], 39);
        assert_eq!(fixture["codec_calls"], 15);
        let rows = fixture["observations"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|r| r["root"] == root)
            .collect::<Vec<_>>();
        assert_eq!(rows.len(), assertions + calls);
        let first = rows.iter().find(|r| r["kind"] == "codec_call").unwrap();
        let setup_rows = match root {
            "TestCheckPointEvent" => vec![],
            "TestEncodeInsert" => vec![first["after"].as_array()],
            "TestEncodeUpdate" => vec![first["before"].as_array(), first["after"].as_array()],
            "TestEncodeDelete" => vec![first["before"].as_array()],
            _ => panic!("unknown original root"),
        };
        let setup_table = if root == "TestCheckPointEvent" {
            None
        } else {
            Some(
                Table::from_value(
                    &first["table_info"],
                    first["db"].as_str().unwrap(),
                    first["table"].as_str().unwrap(),
                )
                .unwrap(),
            )
        };
        let mut last: Option<(&Value, Result<Message>)> = None;
        let (
            mut checked,
            mut encoded,
            mut json_checked,
            mut nil_checked,
            mut present,
            mut next_row,
        ) = (0, 0, 0, 0, 0, 0);
        for (i, row) in rows.iter().enumerate() {
            assert_eq!(row["sequence"].as_u64().unwrap(), i as u64 + 1);
            if row["kind"] == "codec_call" {
                encoded += 1;
                let native = &row["config"];
                let mut cfg = Config {
                    cluster_id: native["cluster_id"].as_str().unwrap().into(),
                    disable_schema: native["disable_schema"].as_bool().unwrap(),
                    old_value: native["old_value"].as_bool().unwrap(),
                    extension: native["extension"].as_bool().unwrap(),
                    ..Default::default()
                };
                let ts = row["ts"].as_u64().unwrap();
                let now = native["now_ms"].as_i64().unwrap();
                let result = if row["helper"] == "EncodeCheckpointEvent" {
                    // The upstream root calls the low-level serializer, bypassing its
                    // BatchEncoder extension gate. Rust exposes the gated entry.
                    // Check that gate, then enable it to test the same serializer.
                    assert!(!cfg.extension);
                    assert!(watermark(ts, &cfg, now).unwrap().is_none());
                    cfg.extension = true;
                    watermark(ts, &cfg, now)
                        .map(|packet| packet.expect("enabled checkpoint packet"))
                } else {
                    (|| -> Result<Message> {
                        let table = Table::from_value(
                            &row["table_info"],
                            row["db"].as_str().unwrap(),
                            row["table"].as_str().unwrap(),
                        )?;
                        row_values(
                            &table,
                            ts,
                            row["after"].as_array().map(Vec::as_slice),
                            row["before"].as_array().map(Vec::as_slice),
                            &cfg,
                            None,
                            now,
                        )
                    })()
                };
                last = Some((row, result));
                continue;
            }
            checked += 1;
            let helper = row["helper"].as_str().unwrap();
            match helper {
                "NotNil" | "True" => {
                    // TiCDC's fixture obtains chunk rows from its in-process TiDB.
                    // Load that actual native schema and its retained row values.
                    let ordinal = if helper == "NotNil" {
                        &mut present
                    } else {
                        &mut next_row
                    };
                    let input = setup_rows[*ordinal].expect("original source row must exist");
                    let table = setup_table
                        .as_ref()
                        .expect("original source table must exist");
                    assert!(table.present());
                    assert_eq!(input.len(), table.columns.len());
                    assert!(!input.is_empty());
                    *ordinal += 1;
                }
                "Nil" => {
                    assert_eq!(row["nil"], true);
                    let (_, packet) = last.as_ref().unwrap();
                    assert!(
                        packet.is_ok(),
                        "original {root} codec error at {}: {:?}",
                        row["site"],
                        packet.as_ref().err()
                    );
                    nil_checked += 1;
                }
                "JSONEq" => {
                    let site = row["site"].as_str().unwrap();
                    assert_eq!(
                        row["expected"],
                        fixture["assertion_sites"][site]["expected_literal"]
                    );
                    let expected: Value =
                        serde_json::from_str(row["expected"].as_str().unwrap()).unwrap();
                    let native_actual: Value =
                        serde_json::from_str(row["actual"].as_str().unwrap()).unwrap();
                    assert_eq!(expected, native_actual);
                    let (call, packet) = last.as_ref().unwrap();
                    let packet = packet.as_ref().unwrap();
                    let key = match call["helper"].as_str().unwrap() {
                        "EncodeKey" => {
                            assert_eq!(row["actual"], call["output"]);
                            true
                        }
                        "EncodeValue" => {
                            assert_eq!(row["actual"], call["output"]);
                            false
                        }
                        "EncodeCheckpointEvent" => {
                            if row["actual"] == call["key"] {
                                true
                            } else {
                                assert_eq!(row["actual"], call["value"]);
                                false
                            }
                        }
                        _ => panic!("unknown native encoder call"),
                    };
                    let actual: Value =
                        serde_json::from_slice(if key { &packet.key } else { &packet.value })
                            .unwrap();
                    assert_eq!(expected, actual, "original {root} JSON assertion {site}");
                    json_checked += 1;
                }
                _ => panic!("unmapped original assertion {helper}"),
            }
        }
        assert_eq!(
            (checked, encoded, json_checked, nil_checked),
            (assertions, calls, json_assertions, calls)
        );
        assert_eq!((present, next_row), (setup_rows.len(), setup_rows.len()));
    }

    #[test]
    fn original_encode_insert() {
        verify_original_codec("TestEncodeInsert", 10, 4, 4);
    }

    #[test]
    fn original_encode_update() {
        verify_original_codec("TestEncodeUpdate", 16, 6, 6);
    }

    #[test]
    fn original_encode_delete() {
        verify_original_codec("TestEncodeDelete", 10, 4, 4);
    }

    #[test]
    fn original_checkpoint_event() {
        verify_original_codec("TestCheckPointEvent", 3, 1, 2);
    }
}

#[cfg(test)]
mod original_ddl_tests {
    use super::*;

    fn fixture() -> Value {
        serde_json::from_str(include_str!(
            "../../../tests/fixtures/debezium-ddl-original-assertions.json"
        ))
        .unwrap()
    }

    fn encode(call: &Value, batch: bool) -> Result<Option<Message>> {
        let cfg = Config {
            cluster_id: call["config"]["cluster_id"].as_str().unwrap().into(),
            disable_schema: call["config"]["disable_schema"].as_bool().unwrap(),
            extension: call["config"]["extension"].as_bool().unwrap(),
            old_value: call["config"]["old_value"].as_bool().unwrap(),
            ..Default::default()
        };
        let previous = Some((
            call["previous_db"].as_str().unwrap(),
            call["previous_table"].as_str().unwrap(),
        ));
        let db = call["db"].as_str().unwrap();
        let table = call["table"].as_str().unwrap();
        let ts = call["ts"].as_u64().unwrap();
        let kind = call["kind_code"].as_u64().unwrap();
        let query = call["query"].as_str().unwrap();
        let info = Some(&call["table_info"]);
        let now = call["config"]["now_ms"].as_i64().unwrap();
        if batch {
            ddl(db, table, ts, kind, query, info, previous, &cfg, now)
        } else {
            super::ddl::encode_ddl(db, table, ts, kind, query, info, previous, &cfg, now).map(Some)
        }
    }

    fn verify(
        root: &str,
        assertions: usize,
        calls: usize,
        json_count: usize,
        contains_count: usize,
    ) {
        let fixture = fixture();
        assert_eq!(fixture["original_assertions"], 16);
        assert_eq!(fixture["codec_calls"], 5);
        let rows: Vec<_> = fixture["observations"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|row| row["root"] == root)
            .collect();
        assert_eq!(rows.len(), assertions + calls);
        let setup = rows.iter().find(|row| row["kind"] == "codec_call").unwrap();
        let mut last: Option<(&Value, Result<Option<Message>>)> = None;
        let (mut checked, mut encoded, mut json_checked, mut contains_checked) = (0, 0, 0, 0);
        for (index, row) in rows.iter().enumerate() {
            assert_eq!(row["sequence"], index + 1);
            if row["kind"] == "codec_call" {
                let result = encode(row, false);
                if row["error_nil"] == true {
                    let packet = result.as_ref().unwrap().as_ref().unwrap();
                    // Compare the complete observed output, including its exact
                    // uint64 TSO. No JSON fields or integer values are normalized.
                    for (output, data) in [("key", &packet.key), ("value", &packet.value)] {
                        let expected: Value =
                            serde_json::from_str(row[output].as_str().unwrap()).unwrap();
                        let actual: Value = serde_json::from_slice(data).unwrap();
                        assert_eq!(expected, actual, "{root} {output} at {}", row["site"]);
                    }
                }
                last = Some((row, result));
                encoded += 1;
                continue;
            }
            checked += 1;
            let site = row["site"].as_str().unwrap();
            match row["helper"].as_str().unwrap() {
                "NotNil" => {
                    assert_eq!(row["not_nil"], true);
                    let table = Table::from_value(
                        &setup["table_info"],
                        setup["origin_db"].as_str().unwrap(),
                        setup["origin_table"].as_str().unwrap(),
                    )
                    .unwrap();
                    assert!(table.present());
                    assert!(!table.columns.is_empty());
                }
                "Nil" | "NoError" => {
                    assert_eq!(row["nil"], true);
                    assert!(last.as_ref().unwrap().1.is_ok(), "{root} {site}");
                }
                "ErrorIs" => {
                    let (call, result) = last.as_ref().unwrap();
                    let error = result.as_ref().err().expect("expected codec error");
                    assert!(error.is::<super::ddl::UnsupportedDdlType>());
                    assert_eq!(row["matched"], true);
                    assert_eq!(row["code"], super::ddl::UnsupportedDdlType::CODE);
                    assert_eq!(row["expected_code"], super::ddl::UnsupportedDdlType::CODE);
                    assert_eq!(error.to_string(), call["error"].as_str().unwrap());
                    assert_eq!(call["batch_omitted_without_error"], true);
                    assert!(encode(call, true).unwrap().is_none());
                }
                "JSONEq" | "Contains" => {
                    assert_eq!(
                        row["expected"],
                        fixture["assertion_sites"][site]["expected_literal"]
                    );
                    let (call, result) = last.as_ref().unwrap();
                    let packet = result.as_ref().unwrap().as_ref().unwrap();
                    let data = if row["actual"] == call["key"] {
                        &packet.key
                    } else {
                        assert_eq!(row["actual"], call["value"]);
                        &packet.value
                    };
                    if row["helper"] == "JSONEq" {
                        let expected: Value =
                            serde_json::from_str(row["expected"].as_str().unwrap()).unwrap();
                        let actual: Value = serde_json::from_slice(data).unwrap();
                        assert_eq!(expected, actual, "original {root} assertion {site}");
                        json_checked += 1;
                    } else {
                        assert!(
                            std::str::from_utf8(data)
                                .unwrap()
                                .contains(row["expected"].as_str().unwrap()),
                            "original {root} assertion {site}"
                        );
                        contains_checked += 1;
                    }
                }
                other => panic!("unmapped original assertion {other}"),
            }
        }
        assert_eq!(
            (checked, encoded, json_checked, contains_checked),
            (assertions, calls, json_count, contains_count)
        );
    }

    #[test]
    fn original_ddl_event() {
        verify("TestDDLEvent", 10, 4, 6, 0);
    }

    #[test]
    fn original_table_route_ddl_rename_uses_target_names() {
        verify("TestTableRouteDDLRenameUsesTargetNames", 6, 1, 0, 4);
    }

    #[test]
    fn batch_skips_only_unsupported_ddl_errors() {
        let cfg = Config::default();
        for kind in [0, 255, 1024] {
            let error =
                super::ddl::encode_ddl("test", "table", 1, kind, "DDL", None, None, &cfg, 0)
                    .err()
                    .expect("expected codec error");
            assert!(error.is::<super::ddl::UnsupportedDdlType>());
            assert!(ddl("test", "table", 1, kind, "DDL", None, None, &cfg, 0)
                .unwrap()
                .is_none());
        }
        for kind in [3, 14] {
            let error = ddl("test", "table", 1, kind, "DDL", None, None, &cfg, 0)
                .err()
                .expect("expected codec error");
            assert!(!error.is::<super::ddl::UnsupportedDdlType>());
            assert!(error.to_string().contains("lacks table metadata"));
        }
    }
}

#[cfg(test)]
mod original_suite_tests {
    use super::*;
    use base64::{engine::general_purpose::STANDARD, Engine};
    use std::io::{BufRead, BufReader};

    fn original_records(root: &str) -> Vec<Value> {
        let raw =
            include_bytes!("../../../tests/fixtures/debezium-original-data-type-suites.jsonl.gz");
        let records: Vec<Value> = BufReader::new(flate2::read::GzDecoder::new(raw.as_slice()))
            .lines()
            .map(|line| serde_json::from_str(&line.unwrap()).unwrap())
            .filter(|row: &Value| row["root"] == root)
            .collect();
        assert_eq!(records.len(), 16);
        for (index, record) in records.iter().enumerate() {
            assert_eq!(record["sequence"], index + 1);
            assert_eq!(record["test"], format!("{root}/TestDataTypes"));
        }
        records
    }

    fn operation<'a>(records: &'a [Value], kind: &str) -> &'a Value {
        let mut found = records.iter().filter(|row| row["kind"] == kind);
        let result = &found.next().unwrap()["data"];
        assert!(
            found.next().is_none(),
            "duplicate original operation {kind}"
        );
        result
    }

    fn binary(raw: &Value) -> Vec<u8> {
        STANDARD.decode(raw.as_str().unwrap()).unwrap()
    }

    fn original_json(raw: &[u8]) -> Value {
        fn numbers(value: &mut Value) {
            match value {
                Value::Number(number) => *value = json!(number.as_f64().unwrap()),
                Value::Array(values) => values.iter_mut().for_each(numbers),
                Value::Object(values) => values.values_mut().for_each(numbers),
                _ => {}
            }
        }
        let mut value: Value = serde_json::from_slice(raw).unwrap();
        numbers(&mut value);
        // The upstream filter checks membership in ignoredRecordPaths. Its bool value
        // is unused, so schema is ignored for both suite configurations.
        value.as_object_mut().unwrap().remove("schema");
        let payload = value["payload"].as_object_mut().unwrap();
        payload.remove("source");
        payload.remove("ts_ms");
        value
    }

    fn replay(root: &str, disable_schema: bool) {
        let records = original_records(root);
        let original_ddl =
            include_str!("../../../tests/fixtures/debezium-original-datatype.ddl.sql");
        let original_dml =
            include_str!("../../../tests/fixtures/debezium-original-datatype.dml.sql");
        let golden_value =
            include_bytes!("../../../tests/fixtures/debezium-original-datatype.dbz.json");
        let golden_key =
            include_bytes!("../../../tests/fixtures/debezium-original-datatype.dbz.key.json");
        // These compile-time reads preserve the original four successful file reads.
        assert!(original_ddl.starts_with("CREATE TABLE foo("));
        assert!(original_dml.starts_with("INSERT INTO foo VALUES ("));
        let _: Value = serde_json::from_slice(golden_value).unwrap();
        let _: Value = serde_json::from_slice(golden_key).unwrap();
        let ctor = operation(&records, "new_row_encoder");
        assert_eq!(ctor["time_zone"], "UTC");
        assert_eq!(ctor["returned_non_nil"], true);
        assert!(ctor["error"].is_null());
        let native = &ctor["config"];
        assert_eq!(native["DebeziumDisableSchema"], disable_schema);
        assert_eq!(native["EnableTiDBExtension"], false);
        let config = Config {
            extension: native["EnableTiDBExtension"].as_bool().unwrap(),
            disable_schema: native["DebeziumDisableSchema"].as_bool().unwrap(),
            old_value: native["DebeziumOutputOldValue"].as_bool().unwrap(),
            cluster_id: ctor["cluster_id"].as_str().unwrap().into(),
            ..Default::default()
        };
        let append = operation(&records, "append_row");
        assert!(append["error"].is_null());
        let input = &append["input"];
        assert_eq!(input["source_schema"], "test");
        assert_eq!(input["source_table"], "foo");
        assert!(input["before"].is_null());
        assert_eq!(input["commit_ts"], 1);
        let mut table = Table::from_value_mode(
            &input["table_info"],
            input["source_schema"].as_str().unwrap(),
            input["source_table"].as_str().unwrap(),
            true,
        )
        .unwrap();
        table
            .set_target(crate::table_route::Name::new(
                input["target_schema"].as_str().unwrap(),
                input["target_table"].as_str().unwrap(),
            ))
            .unwrap();
        assert!(table.present());
        let row = &input["after"];
        assert_eq!(row["native_reencoded_same_chunk"], true);
        assert_eq!(row["synthetic_key_is_not_physical_TiKV_capture"], true);
        let mut lookup = vec![b't'];
        lookup.extend_from_slice(&((table.id as u64) ^ (1 << 63)).to_be_bytes());
        lookup.extend_from_slice(b"_r");
        lookup.extend_from_slice(
            &((row["handle"].as_i64().unwrap() as u64) ^ (1 << 63)).to_be_bytes(),
        );
        let values = table.wire_values(&lookup, &binary(&row["row_v2"])).unwrap();
        assert_eq!(values.len(), row["columns"].as_array().unwrap().len());
        let build = operation(&records, "build");
        assert_eq!(build["encoder_id"], ctor["object_id"]);
        assert_eq!(append["encoder_id"], ctor["object_id"]);
        assert_eq!(build["messages"].as_array().unwrap().len(), 1);
        let packet = &build["messages"][0];
        let native_value: Value = serde_json::from_slice(&binary(&packet["value"])).unwrap();
        let native_key: Value = serde_json::from_slice(&binary(&packet["key"])).unwrap();
        let produced = row_values(
            &table,
            1,
            Some(&values),
            None,
            &config,
            None,
            native_value["payload"]["ts_ms"].as_i64().unwrap(),
        )
        .unwrap();
        // Full native packet comparisons supplement the narrower original golden
        // comparator. In particular, the complete enabled schema is checked here.
        assert_eq!(
            serde_json::from_slice::<Value>(&produced.key).unwrap(),
            native_key
        );
        assert_eq!(
            serde_json::from_slice::<Value>(&produced.value).unwrap(),
            native_value
        );
        assert_eq!(native_value.get("schema").is_none(), disable_schema);
        let comparisons: Vec<_> = records
            .iter()
            .filter(|row| row["kind"] == "original_JSON_compare")
            .collect();
        assert_eq!(comparisons.len(), 2);
        for ((comparison, golden), actual) in comparisons
            .iter()
            .zip([golden_value.as_slice(), golden_key.as_slice()])
            .zip([produced.value.as_slice(), produced.key.as_slice()])
        {
            let comparison = &comparison["data"];
            assert_eq!(binary(&comparison["expected"]), golden);
            assert_eq!(comparison["disable_schema"], disable_schema);
            assert_eq!(comparison["original_comparator_passed"], true);
            assert_eq!(original_json(actual), original_json(golden));
        }
        let mut assertions = [0; 3];
        for record in records.iter().filter(|row| row["kind"] == "assertion") {
            let data = &record["data"];
            assert_eq!(data["original_assertion_passed"], true);
            match data["helper"].as_str().unwrap() {
                "NotNil" => {
                    assert!(table.present());
                    assertions[0] += 1;
                }
                "Nil" => {
                    assert!(data["arguments"][0].is_null());
                    assertions[1] += 1;
                }
                "Len" => {
                    assert_eq!(data["arguments"][1]["value"], 1);
                    assertions[2] += 1;
                }
                helper => panic!("unmapped original assertion {helper}"),
            }
        }
        assert_eq!(assertions, [1, 9, 1]);
        println!("DEBEZIUM_ORIGINAL_SUITE {root};11 assertions;2 golden comparisons;{} native source columns;complete native key/value/schema", values.len());
    }

    #[test]
    fn original_suite_enable_schema() {
        replay("TestDebeziumSuiteEnableSchema", false);
    }

    #[test]
    fn original_suite_disable_schema() {
        replay("TestDebeziumSuiteDisableSchema", true);
    }
}
