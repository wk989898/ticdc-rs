//! TiCDC Avro records and Confluent or AWS Glue Schema Registry envelopes.
pub(crate) mod connect;
mod datum;
pub mod decoder;
mod glue;
#[cfg(test)]
mod original_registry_tests;
mod registry;
mod schema;
mod wire;

use crate::{codec::Table, message::Message, simple::Checksum};
use anyhow::{ensure, Result};
pub use datum::{Codec, Datum};
pub use registry::{Registry, SchemaId};
use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(default, deny_unknown_fields)]
pub struct Config {
    pub registry: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub glue: Option<glue::Config>,
    pub decimal: String,
    pub unsigned: String,
    pub extension: bool,
    pub watermark: bool,
    pub checksum: bool,
    pub keyspace: String,
}
impl Default for Config {
    fn default() -> Self {
        Self {
            registry: String::new(),
            glue: None,
            decimal: "precise".into(),
            unsigned: "long".into(),
            extension: false,
            watermark: false,
            checksum: false,
            keyspace: "default".into(),
        }
    }
}
impl Config {
    pub fn validate(&self) -> Result<()> {
        if let Some(glue) = &self.glue {
            ensure!(
                self.registry.is_empty(),
                "schema-registry and glue-schema-registry-config cannot be set together"
            );
            glue.validate()?;
        }
        ensure!(
            matches!(self.decimal.as_str(), "precise" | "string"),
            "invalid Avro decimal handling mode"
        );
        ensure!(
            matches!(self.unsigned.as_str(), "long" | "string"),
            "invalid Avro unsigned bigint handling mode"
        );
        if self.registry.is_empty() {
            return Ok(());
        }
        let url = reqwest::Url::parse(&self.registry)?;
        ensure!(
            matches!(url.scheme(), "http" | "https") && url.host_str().is_some(),
            "invalid Avro schema registry URL"
        );
        Ok(())
    }
    pub fn apply_replica(&mut self, replica: &Value) -> Result<()> {
        if self.registry.is_empty() {
            self.registry = replica["sink"]["schema_registry"]
                .as_str()
                .unwrap_or("")
                .into();
        }
        let glue = &replica["sink"]["kafka_config"]["glue_schema_registry_config"];
        if !glue.is_null() {
            self.glue = Some(serde_json::from_value(glue.clone())?);
        }
        // Native v2 retains legacy integrity metadata. Its sink DTO omits
        // SinkConfig.Integrity, which the new-architecture codec consumes.
        // Explicit codec configurations retain their checksum setting.
        self.checksum = false;
        ensure!(
            !self.registry.is_empty() || self.glue.is_some(),
            "Avro requires a schema registry"
        );
        self.validate()
    }
    fn controls(&self) -> bool {
        self.extension && self.watermark
    }
}

pub fn unavailable(error: &anyhow::Error) -> bool {
    error.downcast_ref::<registry::Error>().is_some()
}

fn packet(key: Vec<u8>, value: Vec<u8>, tombstone: bool) -> Message {
    Message {
        key,
        value,
        tombstone,
        claim: None,
        ..Default::default()
    }
}
pub fn watermark(ts: u64, cfg: &Config) -> Option<Message> {
    cfg.controls()
        .then(|| marker(2, ts, Vec::new()).with_checkpoint(ts))
}
fn marker(kind: u8, ts: u64, key: Vec<u8>) -> Message {
    let mut value = vec![kind];
    value.extend(ts.to_be_bytes());
    packet(key, value, false)
}
pub fn ddl(
    db: &str,
    table: &str,
    ts: u64,
    kind: u64,
    query: &str,
    cfg: &Config,
) -> Result<Option<Message>> {
    if !cfg.controls() {
        return Ok(None);
    }
    #[derive(Serialize)]
    #[serde(rename_all = "camelCase")]
    struct Ddl<'a> {
        query: &'a str,
        r#type: u64,
        schema: &'a str,
        table: &'a str,
        commit_ts: u64,
    }
    let json = serde_json::to_string(&Ddl {
        query,
        r#type: kind,
        schema: db,
        table,
        commit_ts: ts,
    })?
    .replace('&', "\\u0026")
    .replace('<', "\\u003c")
    .replace('>', "\\u003e")
    .replace('\u{2028}', "\\u2028")
    .replace('\u{2029}', "\\u2029");
    let mut value = vec![1];
    value.extend(json.bytes());
    Ok(Some(packet(vec![], value, false).with_ddl(query, 0, ts)))
}

pub struct Encoder {
    cfg: Config,
    registry: Registry,
}
impl Encoder {
    pub async fn open(cfg: Config) -> Result<Self> {
        cfg.validate()?;
        ensure!(
            !cfg.registry.is_empty() || cfg.glue.is_some(),
            "Avro requires a schema registry"
        );
        let registry = Registry::from_config(&cfg).await?;
        Ok(Self { cfg, registry })
    }
    #[allow(clippy::too_many_arguments)]
    #[cfg(test)]
    pub async fn row_values_with_callback(
        &self,
        topic: &str,
        table: &Table,
        ts: u64,
        after: Option<&[Value]>,
        before: Option<&[Value]>,
        checksum: Option<&Checksum>,
        max: usize,
        selector: Option<&crate::filter::ColumnFilter>,
        callback: impl FnOnce() + Send + 'static,
    ) -> Result<Message> {
        Ok(self
            .row_values(topic, table, ts, after, before, checksum, max, selector)
            .await?
            .with_callback(callback))
    }
    #[allow(clippy::too_many_arguments)]
    pub async fn row_values(
        &self,
        topic: &str,
        table: &Table,
        ts: u64,
        after: Option<&[Value]>,
        before: Option<&[Value]>,
        checksum: Option<&Checksum>,
        max: usize,
        selector: Option<&crate::filter::ColumnFilter>,
    ) -> Result<Message> {
        let values = after
            .or(before)
            .ok_or_else(|| anyhow::anyhow!("Avro row has no data"))?;
        let key_plan = schema::Plan::new(table, &self.cfg, true, selector)?;
        let key = if key_plan.empty() {
            Vec::new()
        } else {
            self.encode(topic, table, &key_plan, values, ts, false, None, true)
                .await?
        };
        let packet = if after.is_none() {
            if self.cfg.controls() {
                marker(3, ts, key)
            } else {
                packet(key, vec![], true)
            }
        } else {
            let plan = schema::Plan::new(table, &self.cfg, false, selector)?;
            let value = self
                .encode(
                    topic,
                    table,
                    &plan,
                    values,
                    ts,
                    before.is_some(),
                    checksum,
                    false,
                )
                .await?;
            packet(key, value, false)
        };
        let size = packet.key.len() + packet.value.len() + crate::large_message::RECORD_OVERHEAD;
        if size > max {
            return Err(crate::large_message::TooLarge(size, max).into());
        }
        Ok(packet.with_row(crate::message::RowLogInfo::from_values(
            table, 0, ts, after, before,
        )?))
    }
    #[allow(clippy::too_many_arguments)]
    async fn encode(
        &self,
        topic: &str,
        table: &Table,
        plan: &schema::Plan,
        values: &[Value],
        ts: u64,
        update: bool,
        checksum: Option<&Checksum>,
        key: bool,
    ) -> Result<Vec<u8>> {
        let subject = format!(
            "{}-{}",
            topic.replace('.', "_"),
            if key { "key" } else { "value" }
        );
        let id = self
            .registry
            .register(&subject, crate::simple::version(table)?, &plan.schema)
            .await?;
        Ok(id.envelope(&plan.encode(values, ts, update, checksum)?))
    }
    pub async fn row(
        &self,
        topic: &str,
        table: &Table,
        row: &crate::cdcpb::event::Row,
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
            ensure!(row.op_type == 1, "unknown Avro row operation");
            Some(table.wire_values(&row.key, &row.value)?)
        };
        if after.is_none() && before.is_none() {
            return Ok(None);
        }
        let checksum = if self.cfg.checksum {
            crate::simple::row_checksum(table, row)?
        } else {
            None
        };
        Ok(Some(
            self.row_values(
                topic,
                table,
                row.commit_ts,
                after.as_deref(),
                before.as_deref(),
                checksum.as_ref(),
                max,
                selector,
            )
            .await?
            .with_start_ts(row.start_ts),
        ))
    }
}

#[cfg(test)]
mod tests;
