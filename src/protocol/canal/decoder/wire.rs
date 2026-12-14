use super::MessageType;
use crate::{large_message::Compression, open::decoder::RowKind};
use anyhow::{bail, ensure, Context, Result};
use serde::Deserialize;
use serde_json::Value;
use std::{collections::BTreeMap, io::Read};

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
    let (tape, used) =
        crate::go_json::tape::Tape::parse(bytes, true).map_err(|e| anyhow::anyhow!("{e:?}"))?;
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
#[path = "wire/tests.rs"]
pub(super) mod tests;
