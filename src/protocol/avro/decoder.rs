//! Registry-backed Avro consumption keeps decoded rows independent of input buffers.
use super::{Codec, Config, Datum, Registry, SchemaId};
use crate::compat::collections::BTreeMap;
use crate::open::decoder::SharedTables;
pub use crate::open::decoder::{Blocked, Column, MessageType, RowKind, Scalar};
use anyhow::{bail, ensure, Context, Result};
use serde::Serialize;
use serde_json::{json, Value};
use std::sync::Arc;

mod command;
mod metadata;
pub(crate) use command::command;
mod value;

pub struct Decoder {
    config: Config,
    index: usize,
    registry: Option<Arc<Registry>>,
    topic: String,
    limit: usize,
    key: Option<Vec<u8>>,
    value: Option<Vec<u8>>,
    tables: SharedTables,
}
pub struct DmlMessage {
    pub table_id: i64,
    pub schema: String,
    pub table: String,
    pub commit_ts: u64,
    pub kind: RowKind,
    key: BTreeMap<String, Datum>,
    values: BTreeMap<String, Datum>,
    before: Option<BTreeMap<String, Datum>>,
    codec: Arc<Codec>,
    tables: SharedTables,
}
pub struct DmlEvent {
    pub table_id: i64,
    pub schema: String,
    pub table: String,
    pub start_ts: u64,
    pub commit_ts: u64,
    pub kind: RowKind,
    pub columns: Option<Vec<Column>>,
    pub before: Option<Vec<Column>>,
    pub checksum: Option<Value>,
    metadata: metadata::Metadata,
}
impl DmlEvent {
    pub fn table_info(&self) -> &Value {
        &self.metadata.native
    }
    #[cfg(test)]
    pub fn pre_sqls(&self) -> &[String; 3] {
        &self.metadata.sql
    }
}
#[derive(Debug, Serialize)]
pub struct DdlEvent {
    pub schema: String,
    pub table: String,
    pub query: String,
    pub commit_ts: u64,
    pub action: u64,
    pub blocked: Option<Blocked>,
    pub extra_schema: String,
    pub extra_table: String,
}

impl Decoder {
    pub fn new(
        config: Config,
        index: usize,
        registry: Option<Arc<Registry>>,
        topic: String,
        limit: usize,
    ) -> Result<Self> {
        ensure!(limit > 0, "Avro message limit must be positive");
        config.validate()?;
        Ok(Self {
            config,
            index,
            registry,
            topic,
            limit,
            key: None,
            value: None,
            tables: SharedTables::default(),
        })
    }
    pub fn add_key_value(&mut self, key: Option<&[u8]>, value: Option<&[u8]>) -> Result<()> {
        ensure!(
            self.key.is_none() && self.value.is_none(),
            "Avro key/value is already set"
        );
        ensure!(
            key.map_or(0, <[u8]>::len)
                .saturating_add(value.map_or(0, <[u8]>::len))
                <= self.limit,
            "Avro message limit exceeded"
        );
        self.key = key.map(<[u8]>::to_vec);
        self.value = value.map(<[u8]>::to_vec);
        Ok(())
    }
    pub fn has_next(&self) -> Result<Option<MessageType>> {
        if self.key.is_some() {
            return Ok(Some(MessageType::Row));
        }
        let Some(bytes) = &self.value else {
            return Ok(None);
        };
        Ok(Some(match bytes.first().context("empty Avro value")? {
            0 => MessageType::Row,
            1 => MessageType::Ddl,
            2 => MessageType::Resolved,
            _ => bail!("invalid Avro message prefix"),
        }))
    }
    pub fn next_resolved(&mut self) -> Result<u64> {
        let bytes = self
            .value
            .as_ref()
            .context("Avro resolved value is not set")?;
        let ts = u64::from_be_bytes(
            bytes
                .get(1..9)
                .context("truncated Avro resolved marker")?
                .try_into()?,
        );
        self.value = None;
        Ok(ts)
    }
    pub fn next_ddl(&mut self) -> Result<DdlEvent> {
        let bytes = self.value.as_ref().context("Avro DDL value is not set")?;
        ensure!(bytes.first() == Some(&1), "invalid Avro DDL marker");
        let payload: Value = serde_json::from_slice(&bytes[1..])?;
        self.value = None;
        let schema = payload["schema"].as_str().unwrap_or_default().to_owned();
        let table = payload["table"].as_str().unwrap_or_default().to_owned();
        let query = payload["query"].as_str().unwrap_or_default().to_owned();
        let (action, statement) = crate::canal::decoder::action::parse_query(&query)?;
        let (blocked, old) = if self.index == 0 {
            let (blocked, old) = self
                .tables
                .lock()
                .map_err(|_| anyhow::anyhow!("Avro table state lock poisoned"))?
                .ddl(&schema, &table, action, &statement)?;
            (Some(blocked), old)
        } else {
            (None, None)
        };
        let (extra_schema, extra_table) = old.unwrap_or_default();
        Ok(DdlEvent {
            schema,
            table,
            query,
            commit_ts: payload["commitTs"].as_u64().unwrap_or(0),
            action,
            blocked,
            extra_schema,
            extra_table,
        })
    }
    async fn decode(&self, bytes: &[u8]) -> Result<(BTreeMap<String, Datum>, Arc<Codec>)> {
        let registry = self
            .registry
            .as_ref()
            .context("Avro schema registry is not provided")?;
        let glue = registry.registry_type() == "glue";
        if glue {
            ensure!(bytes.starts_with(&[3, 0]), "invalid Glue Avro header");
        } else {
            ensure!(
                bytes.first() == Some(&0),
                "invalid Confluent Avro magic byte"
            );
        }
        let (id, offset) = SchemaId::from_header(bytes, glue)?;
        let codec = registry.lookup(&self.topic, &id).await?;
        let (datum, _) = codec.decode(&bytes[offset..])?;
        let Datum::Record(values) = datum else {
            bail!("Avro record is not a map");
        };
        Ok((values, codec))
    }
    pub async fn next_dml(&mut self) -> Result<DmlMessage> {
        let key_bytes = self.key.take().unwrap_or_default();
        let (key, key_codec) = self.decode(&key_bytes).await?;
        let delete = self.value.as_ref().is_none_or(Vec::is_empty)
            || self.config.extension
                && self.config.watermark
                && self.value.as_ref().is_some_and(|b| b.first() == Some(&3));
        let (values, codec, ts, kind, before) = if delete {
            let ts = if let Some(bytes) = self.value.as_ref().filter(|b| !b.is_empty()) {
                ensure!(bytes.len() == 9, "invalid Avro delete marker length");
                u64::from_be_bytes(bytes[1..].try_into()?)
            } else {
                0
            };
            self.value = None;
            (key.clone(), key_codec, ts, RowKind::Delete, None)
        } else {
            let bytes = self.value.take().context("Avro DML value is not set")?;
            let (mut values, codec) = self.decode(&bytes).await?;
            let image = values.remove("_ticdc_before");
            let ts = match values.get("_tidb_commit_ts") {
                Some(Datum::Long(ts)) => *ts as u64,
                None if image.is_some() && !self.config.extension => 0,
                _ => bail!("Avro commit timestamp is missing"),
            };
            // Older schemas carry no before image. Keep their upsert semantics.
            let (kind, before) = match (image, values.get("_tidb_op")) {
                (None, _) => (RowKind::Insert, None),
                (Some(Datum::Null), Some(Datum::String(op))) if op == "c" => {
                    (RowKind::Insert, None)
                }
                (Some(Datum::Record(row)), Some(Datum::String(op))) if op == "u" => {
                    (RowKind::Update, Some(row))
                }
                (Some(Datum::Record(row)), Some(Datum::String(op))) if op == "d" => {
                    (RowKind::Delete, Some(row))
                }
                _ => bail!("invalid Avro operation or before image"),
            };
            (values, codec, ts, kind, before)
        };
        let (schema, table) = metadata::names(codec.schema())?;
        let table_id = self
            .tables
            .lock()
            .map_err(|_| anyhow::anyhow!("Avro table state lock poisoned"))?
            .allocate(&schema, &table)?;
        Ok(DmlMessage {
            table_id,
            schema,
            table,
            commit_ts: ts,
            kind,
            key,
            values,
            before,
            codec,
            tables: self.tables.clone(),
        })
    }
}
impl DmlMessage {
    pub fn materialize(&self) -> Result<Option<DmlEvent>> {
        let metadata = metadata::Metadata::build(
            self.table_id,
            #[cfg(test)]
            &self.schema,
            &self.table,
            self.codec.schema(),
            &self.key,
        )?;
        let delete = self.kind == RowKind::Delete;
        let image = if delete {
            self.before.as_ref().unwrap_or(&self.values)
        } else {
            &self.values
        };
        let columns = value::columns(self.codec.schema(), image, &self.key)?;
        self.tables
            .lock()
            .map_err(|_| anyhow::anyhow!("Avro table state lock poisoned"))?
            .track(&self.schema, &self.table)?;
        let mut checksum = None;
        if !delete || self.before.is_some() {
            if let Some(Datum::String(expected)) = self
                .values
                .get("_tidb_row_level_checksum")
                .filter(|value| !matches!(value,Datum::String(s) if s.is_empty()))
            {
                let expected = expected.parse::<u32>()?;
                let corrupted = matches!(
                    self.values.get("_tidb_corrupted"),
                    Some(Datum::Boolean(true))
                );
                let (current, previous) = if delete { (0, expected) } else { (expected, 0) };
                checksum = Some(
                    json!({"current":current,"previous":previous,"corrupted":corrupted,"version":0}),
                );
                if expected != 0 {
                    let mut checksum_metadata = metadata.native.clone();
                    // The Avro schema omits temporal precision. Fractional
                    // digits in each value, including trailing zeros, affect
                    // TiDB's checksum of its textual representation.
                    for (i, column) in columns.iter().enumerate() {
                        if matches!(column.mysql_type, 7 | 11 | 12) {
                            if let Some(Datum::String(text)) = image.get(&column.name) {
                                let fsp =
                                    text.split_once('.').map_or(0, |(_, digits)| digits.len());
                                ensure!(fsp <= 6, "invalid Avro fractional seconds precision");
                                checksum_metadata["cols"][i]["type"]["Decimal"] = json!(fsp);
                            }
                        }
                    }
                    let actual =
                        crate::simple::decoder::checksum_native(&columns, &checksum_metadata)?;
                    ensure!(
                        actual == expected,
                        "Avro row checksum mismatch at commit TS {}",
                        self.commit_ts
                    );
                }
            }
        }
        let (columns, before) = if delete {
            (None, Some(columns))
        } else {
            let before = self
                .before
                .as_ref()
                .map(|row| value::columns(self.codec.schema(), row, &self.key))
                .transpose()?;
            (Some(columns), before)
        };
        Ok(Some(DmlEvent {
            table_id: self.table_id,
            schema: self.schema.clone(),
            table: self.table.clone(),
            start_ts: self.commit_ts,
            commit_ts: self.commit_ts,
            kind: self.kind,
            columns,
            before,
            checksum,
            metadata,
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::compat::collections::BTreeMap;
    use base64::{engine::general_purpose::STANDARD, Engine};

    fn fixture() -> Value {
        serde_json::from_str(include_str!(
            "../../../tests/fixtures/avro-original-native.json"
        ))
        .unwrap()
    }
    fn bytes(value: &Value) -> Option<Vec<u8>> {
        value.as_str().map(|s| STANDARD.decode(s).unwrap())
    }
    fn config(native: &Value) -> Config {
        Config {
            decimal: native["AvroDecimalHandlingMode"].as_str().unwrap().into(),
            unsigned: native["AvroBigintUnsignedHandlingMode"]
                .as_str()
                .unwrap()
                .into(),
            extension: native["EnableTiDBExtension"].as_bool().unwrap(),
            watermark: native["AvroEnableWatermark"].as_bool().unwrap(),
            checksum: native["EnableRowChecksum"].as_bool().unwrap(),
            ..Default::default()
        }
    }
    fn cell(row: &Value, id: u64) -> Vec<u8> {
        let raw = bytes(&row["row_v2"]).unwrap();
        assert_eq!(raw[0], 128);
        let count = u16::from_le_bytes(raw[2..4].try_into().unwrap()) as usize;
        let nulls = u16::from_le_bytes(raw[4..6].try_into().unwrap()) as usize;
        let (width, offset) = if raw[1] & 1 != 0 { (4, 4) } else { (1, 2) };
        let number = |bytes: &[u8]| {
            bytes
                .iter()
                .enumerate()
                .fold(0u64, |n, (i, b)| n | (u64::from(*b) << (8 * i)))
        };
        let ends = 6 + (count + nulls) * width;
        let start = ends + count * offset;
        let mut begin = 0;
        for i in 0..count {
            let end = number(&raw[ends + i * offset..ends + (i + 1) * offset]) as usize;
            if number(&raw[6 + i * width..6 + (i + 1) * width]) == id {
                return raw[start + begin..start + end].to_vec();
            }
            begin = end;
        }
        panic!("missing native cell {id}")
    }
    fn columns(actual: &[Column], row: &Value) {
        let expected = row["columns"].as_array().unwrap();
        assert_eq!(actual.len(), expected.len());
        for (actual, expected) in actual.iter().zip(expected) {
            assert_eq!(actual.name, expected["name"].as_str().unwrap());
            assert_eq!(actual.mysql_type, expected["type"].as_u64().unwrap());
            assert_eq!(actual.flags, expected["flags"].as_u64().unwrap());
            match &actual.value {
                Scalar::Null => assert_eq!(expected["go_type"], "<nil>"),
                Scalar::Signed(n) => assert_eq!(Some(*n), expected["value"].as_i64()),
                Scalar::Unsigned(n) => assert_eq!(Some(*n), expected["value"].as_u64()),
                Scalar::Float32(n) => assert_eq!(
                    u64::from(n.to_bits()),
                    expected["float_bits"].as_u64().unwrap()
                ),
                Scalar::Float64(n) => {
                    assert_eq!(n.to_bits(), expected["float_bits"].as_u64().unwrap())
                }
                Scalar::Bytes(bytes) => assert_eq!(
                    bytes.iter().map(|b| format!("{b:02x}")).collect::<String>(),
                    expected["bytes_hex"].as_str().unwrap()
                ),
                Scalar::Decimal(value) => {
                    assert_eq!(value, expected["source_text"].as_str().unwrap())
                }
                Scalar::Enum(n) | Scalar::Set(n) => {
                    assert_eq!(Some(*n), expected["value"]["Value"].as_u64())
                }
                Scalar::Bit(n) => assert_eq!(
                    *n,
                    bytes(&expected["value"])
                        .unwrap()
                        .iter()
                        .fold(0u64, |n, b| n << 8 | u64::from(*b))
                ),
                Scalar::Json(bytes) | Scalar::Vector(bytes) => {
                    assert_eq!(bytes, &cell(row, expected["id"].as_u64().unwrap()))
                }
                Scalar::DurationMicros(n) => {
                    assert_eq!(*n * 1000, expected["value"]["Duration"].as_i64().unwrap())
                }
                Scalar::DateTime(value) => {
                    let expected = crate::storage::csv::decoder::value::parse_datetime(
                        expected["source_text"].as_str().unwrap(),
                        actual.mysql_type as u8,
                        6,
                    )
                    .unwrap();
                    assert_eq!(
                        [
                            u32::from(value.year),
                            u32::from(value.month),
                            u32::from(value.day),
                            u32::from(value.hour),
                            u32::from(value.minute),
                            u32::from(value.second),
                            value.micro
                        ],
                        expected
                    );
                }
            }
        }
    }
    fn event(actual: &DmlEvent, expected: &Value) {
        assert_eq!(actual.table_id, expected["table_id"].as_i64().unwrap());
        assert_eq!(actual.commit_ts, expected["commit_ts"].as_u64().unwrap());
        assert_eq!(actual.start_ts, expected["start_ts"].as_u64().unwrap());
        assert_eq!(
            actual.schema,
            expected["table_info"]["schema"].as_str().unwrap()
        );
        assert_eq!(
            actual.table,
            expected["table_info"]["table"].as_str().unwrap()
        );
        assert_eq!(actual.table_info(), &expected["table_info"]["table_info"]);
        for (i, key) in ["pre_insert", "pre_replace", "pre_update"]
            .iter()
            .enumerate()
        {
            assert_eq!(
                actual.pre_sqls()[i],
                expected["table_info"][*key].as_str().unwrap()
            );
        }
        let native = &expected["rows"][0];
        if actual.kind == RowKind::Delete {
            assert!(actual.columns.is_none());
            columns(actual.before.as_ref().unwrap(), native);
        } else {
            assert!(actual.before.is_none());
            columns(actual.columns.as_ref().unwrap(), native);
        }
        assert_eq!(
            actual.kind == RowKind::Delete,
            bytes(&expected["row_types"]).unwrap()[0] == 0
        );
    }

    #[tokio::test]
    async fn original_decoder_streams_registry_lookup_metadata_and_all_native_rows() {
        let f = fixture();
        let mut counts = [0usize; 4];
        for root in f["roots"].as_array().unwrap() {
            let peer = super::super::original_registry_tests::Peer::new().await;
            let mut active = BTreeMap::<String, Decoder>::new();
            let mut messages = BTreeMap::<String, DmlMessage>::new();
            for record in f["records"]
                .as_array()
                .unwrap()
                .iter()
                .filter(|r| &r["root"] == root)
            {
                let data = &record["data"];
                let identity = data["decoder"]["identity"].as_str().unwrap_or_default();
                match record["kind"].as_str().unwrap() {
                    "append_row" => {
                        if data["error"].is_null() {
                            peer.schemas(&data["schema_cache"]);
                        }
                    }
                    "encode_key" | "encode_value" => {
                        if data["error"].is_null() {
                            peer.schemas(&data["cache"]);
                        }
                    }
                    "new_decoder" => {
                        let registry = Arc::new(Registry::open(&peer.url).await.unwrap());
                        let decoder = Decoder::new(
                            config(&data["config"]),
                            data["decoder"]["idx"].as_u64().unwrap() as usize,
                            Some(registry),
                            data["decoder"]["topic"].as_str().unwrap().into(),
                            64 << 20,
                        )
                        .unwrap();
                        active.insert(identity.into(), decoder);
                        counts[0] += 1;
                    }
                    "add" => {
                        active
                            .get_mut(identity)
                            .unwrap()
                            .add_key_value(
                                bytes(&data["key"]).as_deref(),
                                bytes(&data["value"]).as_deref(),
                            )
                            .unwrap();
                    }
                    "has_next" => {
                        let actual = active[identity].has_next().unwrap();
                        let expected = match data["kind"].as_u64().unwrap() {
                            0 => None,
                            1 => Some(MessageType::Row),
                            2 => Some(MessageType::Ddl),
                            3 => Some(MessageType::Resolved),
                            _ => panic!(),
                        };
                        assert_eq!(actual, expected);
                    }
                    "dml" => {
                        let msg = active.get_mut(identity).unwrap().next_dml().await.unwrap();
                        let expected = &data["message"];
                        assert_eq!(msg.table_id, expected["table_id"].as_i64().unwrap());
                        assert_eq!(msg.schema, expected["schema"].as_str().unwrap());
                        assert_eq!(msg.table, expected["table"].as_str().unwrap());
                        assert_eq!(msg.commit_ts, expected["commit_ts"].as_u64().unwrap());
                        assert_eq!(msg.kind == RowKind::Delete, expected["row_type"] == 0);
                        messages.insert(expected["identity"].as_str().unwrap().into(), msg);
                    }
                    "materialize" => {
                        let msg = &messages[data["message"]["identity"].as_str().unwrap()];
                        event(&msg.materialize().unwrap().unwrap(), &data["event"]);
                        counts[1] += 1;
                    }
                    "ddl" => {
                        let actual = active.get_mut(identity).unwrap().next_ddl().unwrap();
                        let expected = &data["event"];
                        assert_eq!(actual.schema, expected["schema"].as_str().unwrap());
                        assert_eq!(actual.table, expected["table"].as_str().unwrap());
                        assert_eq!(actual.query, expected["query"].as_str().unwrap());
                        assert_eq!(actual.commit_ts, expected["commit_ts"].as_u64().unwrap());
                        assert_eq!(actual.action, expected["action"].as_u64().unwrap());
                        let blocked = actual.blocked.as_ref().unwrap();
                        assert_eq!(
                            blocked.table_ids,
                            expected["blocked_tables"]["TableIDs"]
                                .as_array()
                                .into_iter()
                                .flatten()
                                .map(|n| n.as_i64().unwrap())
                                .collect::<Vec<_>>()
                        );
                        counts[2] += 1;
                    }
                    "resolved" => {
                        assert_eq!(
                            active.get_mut(identity).unwrap().next_resolved().unwrap(),
                            data["ts"].as_u64().unwrap()
                        );
                        counts[3] += 1;
                    }
                    _ => {}
                }
            }
        }
        assert_eq!(counts, [9, 6, 2, 1]);
    }

    #[test]
    fn bounded_input_and_control_markers_keep_consumed_state() {
        let mut decoder = Decoder::new(Config::default(), 1, None, "test".into(), 9).unwrap();
        assert!(decoder.add_key_value(None, Some(&[0; 10])).is_err());
        assert_eq!(decoder.has_next().unwrap(), None);
        let mut marker = vec![2];
        marker.extend(u64::MAX.to_be_bytes());
        decoder.add_key_value(None, Some(&marker)).unwrap();
        assert!(decoder.add_key_value(None, Some(&marker)).is_err());
        assert_eq!(decoder.next_resolved().unwrap(), u64::MAX);
        assert_eq!(decoder.has_next().unwrap(), None);
        decoder.add_key_value(None, Some(&[])).unwrap();
        assert!(decoder.has_next().is_err());
    }

    #[tokio::test]
    async fn temporal_checksums_use_the_precision_of_the_encoded_value() {
        let fixture: Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/avro-registry-roundtrip-native.json"
        ))
        .unwrap();
        let peer = super::super::original_registry_tests::Peer::new().await;
        let cases = fixture["cases"].as_array().unwrap();
        assert_eq!(cases.len(), 8);
        for case in cases {
            peer.schemas(&json!({
                "key":{"codec":{"schema":case["schemas"]["1"]},"schema_id":{"confluent":1}},
                "value":{"codec":{"schema":case["schemas"]["2"]},"schema_id":{"confluent":2}}
            }));
            let registry = Arc::new(Registry::open(&peer.url).await.unwrap());
            let mut decoder =
                Decoder::new(Config::default(), 0, Some(registry), "rows".into(), 1 << 20).unwrap();
            decoder
                .add_key_value(
                    bytes(&case["key"]).as_deref(),
                    bytes(&case["value"]).as_deref(),
                )
                .unwrap();
            let mut msg = decoder.next_dml().await.unwrap();
            let event = msg.materialize().unwrap().unwrap();
            assert_eq!(
                event.checksum.unwrap()["current"],
                case["checksum"],
                "{}",
                case["name"]
            );
            msg.values
                .insert("_tidb_row_level_checksum".into(), Datum::String("1".into()));
            let error = msg
                .materialize()
                .err()
                .expect("a mismatch must stop the decoder");
            assert!(error.to_string().contains("checksum mismatch"));
        }
    }

    #[tokio::test]
    async fn lazy_row_owns_native_schema_and_values_after_later_input() {
        let f = fixture();
        let rows = f["records"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|r| r["root"] == "TestEncodeRoutedDMLEventUsesTargetNames")
            .collect::<Vec<_>>();
        let find = |kind: &str| rows.iter().copied().find(|r| r["kind"] == kind).unwrap();
        let peer = super::super::original_registry_tests::Peer::new().await;
        peer.schemas(&find("append_row")["data"]["schema_cache"]);
        let constructor = &find("new_decoder")["data"];
        let registry = Arc::new(Registry::open(&peer.url).await.unwrap());
        let mut decoder = Decoder::new(
            config(&constructor["config"]),
            0,
            Some(registry),
            constructor["decoder"]["topic"].as_str().unwrap().into(),
            64 << 20,
        )
        .unwrap();
        let packet = &find("add")["data"];
        decoder
            .add_key_value(
                bytes(&packet["key"]).as_deref(),
                bytes(&packet["value"]).as_deref(),
            )
            .unwrap();
        let message = decoder.next_dml().await.unwrap();
        let mut marker = vec![2];
        marker.extend(991u64.to_be_bytes());
        decoder.add_key_value(None, Some(&marker)).unwrap();
        assert_eq!(decoder.next_resolved().unwrap(), 991);
        assert_eq!(decoder.has_next().unwrap(), None);
        event(
            &message.materialize().unwrap().unwrap(),
            &find("materialize")["data"]["event"],
        );
    }
}
