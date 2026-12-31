use super::MessageType;
use crate::compat::collections::BTreeMap;
use crate::{large_message::Compression, open::decoder::RowKind};
use anyhow::{bail, ensure, Context, Result};
use serde::Deserialize;
use std::io::Read;

mod bind;
mod stream;
pub(super) use bind::InputValue;
pub(super) use stream::Stream;
pub(super) type Data = BTreeMap<String, InputValue>;

#[derive(Clone, Default)]
pub(super) struct Extension {
    pub commit_ts: u64,
    pub watermark_ts: u64,
    pub only_handle_key: bool,
    pub claim_check_location: String,
}
#[derive(Clone, Default)]
pub(super) struct Message {
    pub schema: String,
    pub table: String,
    pub primary_keys: Option<Vec<String>>,
    pub ddl: bool,
    pub event_type: String,
    pub query: String,
    pub mysql_types: Option<BTreeMap<String, String>>,
    pub data: Option<Vec<Data>>,
    pub old: Option<Vec<Data>>,
    pub extension: Option<Extension>,
    pub extension_enabled: bool,
    // Unmarshal into a zero wrapper leaves the embedded JSONMessage nil until
    // a recognized base field appears; normal decoder construction allocates it.
    pub base_initialized: bool,
}
impl<'de> Deserialize<'de> for Message {
    fn deserialize<D: serde::Deserializer<'de>>(decoder: D) -> std::result::Result<Self, D::Error> {
        let raw = Box::<serde_json::value::RawValue>::deserialize(decoder)?;
        strict(raw.get().as_bytes()).map_err(serde::de::Error::custom)
    }
}
pub(super) fn strict(bytes: &[u8]) -> Result<Message> {
    let (tape, used) = crate::compat::json::tape::Tape::parse(bytes, true)
        .map_err(|e| anyhow::anyhow!("{e:?}"))?;
    ensure!(
        bytes[used..]
            .iter()
            .all(|b| matches!(b, b' ' | b'\t' | b'\r' | b'\n')),
        "trailing Canal claim JSON"
    );
    bind::message(tape, true, false)
}

impl Message {
    pub fn kind(&self) -> MessageType {
        if self.ddl {
            MessageType::Ddl
        } else if self.event_type == "TIDB_WATERMARK" {
            MessageType::Resolved
        } else {
            MessageType::Row
        }
    }
    pub fn row_kind(&self) -> Result<RowKind> {
        Ok(match self.event_type.as_str() {
            "INSERT" => RowKind::Insert,
            "UPDATE" => RowKind::Update,
            "DELETE" => RowKind::Delete,
            other => bail!("unknown Canal DML event type {other}"),
        })
    }
    pub fn commit_ts(&self) -> Result<u64> {
        match &self.extension {
            Some(ext) => Ok(ext.commit_ts),
            None if !self.extension_enabled => Ok(0),
            None => bail!("Canal TiDB extension is null"),
        }
    }
}

pub(super) fn first(rows: &Option<Vec<Data>>) -> Result<Data> {
    match rows {
        None => Ok(Data::new()),
        Some(rows) => rows.first().cloned().context("empty Canal row array"),
    }
}

pub(super) fn decompress(method: Compression, bytes: &[u8], limit: usize) -> Result<Vec<u8>> {
    let result = match method {
        Compression::None => bytes.to_vec(),
        Compression::Snappy => {
            ensure!(
                snap::raw::decompress_len(bytes)? <= limit,
                "Canal decompression limit exceeded"
            );
            snap::raw::Decoder::new().decompress_vec(bytes)?
        }
        Compression::Lz4 => {
            let mut out = Vec::new();
            lz4_flex::frame::FrameDecoder::new(bytes)
                .take(limit as u64 + 1)
                .read_to_end(&mut out)?;
            out
        }
    };
    ensure!(result.len() <= limit, "Canal decompression limit exceeded");
    Ok(result)
}

#[cfg(test)]
pub(super) mod tests {
    use super::*;
    use crate::compat::collections::BTreeMap;
    use serde_json::Value;

    pub(crate) fn fixture() -> Value {
        serde_json::from_str(include_str!(
            "../../../../tests/fixtures/canal-JSON-native.json"
        ))
        .unwrap()
    }
    pub(crate) fn bytes(text: &str) -> Vec<u8> {
        (0..text.len())
            .step_by(2)
            .map(|at| u8::from_str_radix(&text[at..at + 2], 16).unwrap())
            .collect()
    }
    fn message_type(kind: MessageType) -> u64 {
        match kind {
            MessageType::Row => 1,
            MessageType::Ddl => 2,
            MessageType::Resolved => 3,
        }
    }
    pub(crate) fn row_type(kind: RowKind) -> u64 {
        match kind {
            RowKind::Delete => 0,
            RowKind::Insert => 1,
            RowKind::Update => 2,
        }
    }

    #[test]
    fn json_binding_and_buffer_stages_match_native_consumer() {
        let fixture = fixture();
        let (mut stages, mut conditions) = (0, 0);
        for case in fixture["cases"].as_array().unwrap() {
            let label = case["input"]["label"].as_str().unwrap();
            let extension = case["input"]["extension"].as_bool().unwrap();
            let mut stream = Stream::default();
            let mut current = None::<Message>;
            let mut captured = BTreeMap::new();
            let mut inputs = case["input"]["actions"]
                .as_array()
                .unwrap()
                .iter()
                .filter(|a| a["op"] == "add");
            for expected in case["native"]["trace"].as_array().unwrap() {
                let success = expected["ok"].as_bool().unwrap();
                let value = &expected["data"];
                let handle = expected["handle"].as_str().unwrap();
                match expected["op"].as_str().unwrap() {
                    "add" => {
                        let action = inputs.next().unwrap();
                        let bytes = bytes(action["hex"].as_str().unwrap());
                        assert_eq!(stream.add(&bytes, 1 << 20).is_ok(), success, "{label}");
                        assert_eq!(Some(bytes.len() as u64), value["bytes"].as_u64());
                        stages += 1;
                    }
                    "has" => {
                        let result = stream.next(extension);
                        assert_eq!(
                            result.is_ok(),
                            success,
                            "{label}: {:?}",
                            result.as_ref().err()
                        );
                        if let Ok(message) = result {
                            assert_eq!(
                                message.is_some(),
                                value["exists"].as_bool().unwrap(),
                                "{label}"
                            );
                            if let Some(message) = message {
                                assert_eq!(
                                    Some(message_type(message.kind())),
                                    value["type"].as_u64(),
                                    "{label}"
                                );
                                current = Some(message);
                            }
                        }
                        stages += 1;
                    }
                    "dml" => {
                        let result = (|| {
                            let message = current.as_ref().context("missing message")?;
                            ensure!(message.kind() == MessageType::Row, "not DML");
                            let kind = message.row_kind()?;
                            let ts = message.commit_ts()?;
                            Ok::<_, anyhow::Error>((message.clone(), kind, ts))
                        })();
                        assert_eq!(
                            result.is_ok(),
                            success,
                            "{label}: {:?}",
                            result.as_ref().err()
                        );
                        if let Ok((message, kind, ts)) = result {
                            assert_eq!(
                                message.schema,
                                value["schema"].as_str().unwrap(),
                                "{label}"
                            );
                            assert_eq!(message.table, value["table"].as_str().unwrap(), "{label}");
                            assert_eq!(Some(ts), value["commit_ts"].as_u64(), "{label}");
                            assert_eq!(Some(row_type(kind)), value["row_type"].as_u64());
                            captured.insert(handle.to_owned(), message);
                        }
                        stages += 1;
                    }
                    "resolved" => {
                        let result = (|| {
                            let message = current.as_ref().context("missing message")?;
                            ensure!(message.kind() == MessageType::Resolved, "not watermark");
                            Ok::<_, anyhow::Error>(
                                message
                                    .extension
                                    .as_ref()
                                    .context("missing extension")?
                                    .watermark_ts,
                            )
                        })();
                        assert_eq!(result.is_ok(), success, "{label}");
                        if let Ok(ts) = result {
                            assert_eq!(Some(ts), value["ts"].as_u64());
                        }
                        stages += 1;
                    }
                    "materialize" if case["input"]["upstream"] == true => {
                        let message = captured.get(handle).unwrap();
                        let data = first(&message.data).unwrap();
                        let values = message
                            .primary_keys
                            .as_ref()
                            .unwrap()
                            .iter()
                            .map(|name| {
                                (
                                    name.clone(),
                                    data.get(name).cloned().unwrap_or(InputValue::Null),
                                )
                            })
                            .collect();
                        let query = super::super::snapshot::condition_query(
                            &message.schema,
                            &message.table,
                            &values,
                        )
                        .unwrap();
                        assert_eq!(
                            query,
                            case["native"]["commands"][1].as_str().unwrap(),
                            "{label}"
                        );
                        conditions += 1;
                    }
                    _ => {}
                }
            }
        }
        assert_eq!((stages, conditions), (1347, 12));
        println!(
        "CANAL_NATIVE_JSON_WIRE 403 cases;1347 stages;12 snapshot conditions;10000 depth boundary"
    );
    }
}
