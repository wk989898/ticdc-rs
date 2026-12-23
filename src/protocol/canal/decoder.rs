//! Canal JSON consumer state and lazy schema versions.
use crate::large_message::Compression;
pub use crate::open::decoder::MessageType;
use crate::open::decoder::{Column, RowKind, SharedTables, Tables};
use anyhow::{ensure, Context, Result};
use serde_json::Value;
use std::sync::{Arc, Mutex};

pub(crate) mod action;
mod cache;
mod command;
mod output;
pub(crate) use command::command;
mod data;
mod ddl;
mod schema;
mod snapshot;
mod value;
mod wire;
pub use ddl::DdlEvent;
pub use snapshot::Source as SnapshotSource;

struct State {
    schemas: Mutex<cache::Cache<schema::Schema>>,
    tables: SharedTables,
    claims: Option<Arc<crate::claim_check::Reader>>,
    upstream: Option<Arc<SnapshotSource>>,
    compression: Compression,
    limit: usize,
}

pub struct Decoder {
    stream: wire::Stream,
    next: Option<Arc<wire::Message>>,
    extension: bool,
    compression: Compression,
    limit: usize,
    state: Arc<State>,
}

#[cfg_attr(
    not(test),
    expect(dead_code, reason = "lazy metadata is checked by decoder tests")
)]
pub struct DmlMessage {
    pub table_id: i64,
    pub commit_ts: u64,
    pub schema: String,
    pub table: String,
    pub kind: RowKind,
    message: Arc<wire::Message>,
    state: Arc<State>,
}

pub struct DmlEvent {
    pub table_id: i64,
    pub commit_ts: u64,
    pub schema: String,
    pub table: String,
    pub kind: RowKind,
    pub partial: bool,
    pub columns: Option<Vec<Column>>,
    pub before: Option<Vec<Column>>,
    metadata: Arc<schema::Schema>,
}

impl DmlEvent {
    pub fn table_info(&self) -> &Value {
        &self.metadata.native
    }

    #[cfg(test)]
    pub fn pre_insert_sql(&self) -> &str {
        &self.metadata.pre_sqls()[0]
    }

    #[cfg(test)]
    pub fn pre_replace_sql(&self) -> &str {
        &self.metadata.pre_sqls()[1]
    }

    #[cfg(test)]
    pub fn pre_update_sql(&self) -> &str {
        &self.metadata.pre_sqls()[2]
    }
}

impl Decoder {
    #[cfg(test)]
    pub fn new(extension: bool, compression: Compression, limit: usize) -> Result<Self> {
        Self::with_tables(extension, compression, limit, SharedTables::default())
    }

    #[cfg(test)]
    pub fn with_tables(
        extension: bool,
        compression: Compression,
        limit: usize,
        tables: SharedTables,
    ) -> Result<Self> {
        Self::with_claim_check(extension, compression, limit, tables, None)
    }

    #[cfg(test)]
    pub fn with_claim_check(
        extension: bool,
        compression: Compression,
        limit: usize,
        tables: SharedTables,
        claims: Option<Arc<crate::claim_check::Reader>>,
    ) -> Result<Self> {
        Self::with_sources(extension, compression, limit, tables, claims, None)
    }

    pub fn with_sources(
        extension: bool,
        compression: Compression,
        limit: usize,
        tables: SharedTables,
        claims: Option<Arc<crate::claim_check::Reader>>,
        upstream: Option<Arc<SnapshotSource>>,
    ) -> Result<Self> {
        ensure!(
            limit > 0 && limit < usize::MAX,
            "invalid Canal message limit"
        );
        *tables
            .lock()
            .map_err(|_| anyhow::anyhow!("Canal table state lock poisoned"))? = Tables::default();
        Ok(Self {
            stream: wire::Stream::default(),
            next: None,
            extension,
            compression,
            limit,
            state: Arc::new(State {
                schemas: Mutex::default(),
                tables,
                claims,
                upstream,
                compression,
                limit,
            }),
        })
    }

    pub fn add_key_value(&mut self, _key: &[u8], value: &[u8]) -> Result<()> {
        let bytes = wire::decompress(self.compression, value, self.limit)?;
        self.stream.add(&bytes, self.limit)
    }

    pub fn has_next(&mut self) -> Result<Option<MessageType>> {
        let Some(message) = self.stream.next(self.extension)? else {
            return Ok(None);
        };
        let kind = message.kind();
        self.next = Some(Arc::new(message));
        Ok(Some(kind))
    }

    pub fn next_dml_message(&self) -> Result<DmlMessage> {
        let message = self
            .next
            .as_ref()
            .context("call has_next before consuming Canal DML")?;
        ensure!(
            message.kind() == MessageType::Row,
            "Canal message is not DML"
        );
        let table_id = self
            .state
            .tables
            .lock()
            .map_err(|_| anyhow::anyhow!("Canal table state lock poisoned"))?
            .track(&message.schema, &message.table)?;
        Ok(DmlMessage {
            table_id,
            commit_ts: message.commit_ts()?,
            schema: message.schema.clone(),
            table: message.table.clone(),
            kind: message.row_kind()?,
            message: Arc::clone(message),
            state: Arc::clone(&self.state),
        })
    }

    pub fn next_resolved_event(&self) -> Result<u64> {
        let message = self
            .next
            .as_ref()
            .context("call has_next before consuming Canal watermark")?;
        ensure!(
            message.kind() == MessageType::Resolved,
            "Canal message is not a watermark"
        );
        Ok(message
            .extension
            .as_ref()
            .context("Canal watermark requires TiDB extension")?
            .watermark_ts)
    }

    pub(super) fn observe_ddl(&self, schema: &str, table: &str, commit_ts: u64) -> Result<()> {
        self.state
            .schemas
            .lock()
            .map_err(|_| anyhow::anyhow!("Canal schema cache lock poisoned"))?
            .observe_ddl(schema, table, commit_ts);
        Ok(())
    }
}

impl DmlMessage {
    #[cfg(test)]
    pub fn materialize(&self) -> Result<DmlEvent> {
        let message = &self.message;
        ensure!(
            self.state.upstream.is_none()
                || !message
                    .extension
                    .as_ref()
                    .is_some_and(|ext| ext.only_handle_key),
            "Canal upstream snapshots require async materialization"
        );
        ensure!(
            message
                .extension
                .as_ref()
                .is_none_or(|ext| ext.claim_check_location.is_empty()),
            "Canal claim-check records require external retrieval"
        );
        self.decode(message)
    }

    pub async fn materialize_async(&self) -> Result<DmlEvent> {
        let mut message = Arc::clone(&self.message);
        for _ in 0..64 {
            if message
                .extension
                .as_ref()
                .is_some_and(|ext| ext.only_handle_key)
            {
                if let Some(upstream) = &self.state.upstream {
                    let resolved = upstream.assemble(&message).await?;
                    return self
                        .decode_rows(&resolved.message, Some((resolved.data, resolved.old)));
                }
            }
            let Some(location) = message
                .extension
                .as_ref()
                .map(|ext| ext.claim_check_location.as_str())
                .filter(|location| !location.is_empty())
            else {
                return self.decode(&message);
            };
            let reader = self
                .state
                .claims
                .as_ref()
                .context("Canal claim-check storage is not configured")?;
            // No schema or table mutex is held while awaiting storage.
            let bytes = reader.read(location).await?;
            let bytes = wire::decompress(self.state.compression, &bytes, self.state.limit)?;
            let decoded = wire::strict(&bytes)?;
            ensure!(
                decoded.extension.is_some(),
                "Canal claim-check message requires TiDB extension"
            );
            message = Arc::new(decoded);
        }
        anyhow::bail!("Canal claim-check nesting limit exceeded")
    }

    fn decode(&self, message: &wire::Message) -> Result<DmlEvent> {
        self.decode_rows(message, None)
    }

    fn decode_rows(
        &self,
        message: &wire::Message,
        rows: Option<(data::Data, data::Data)>,
    ) -> Result<DmlEvent> {
        ensure!(message.base_initialized, "Canal JSON base message is null");
        let mysql_types = message.mysql_types.clone().unwrap_or_default();
        let primary_keys = message
            .primary_keys
            .clone()
            .unwrap_or_default()
            .into_iter()
            .collect();
        let commit_ts = message.commit_ts()?;
        let metadata = self
            .state
            .schemas
            .lock()
            .map_err(|_| anyhow::anyhow!("Canal schema cache lock poisoned"))?
            .get_or_try_insert_with(&message.schema, &message.table, commit_ts, || {
                let table_id = self
                    .state
                    .tables
                    .lock()
                    .map_err(|_| anyhow::anyhow!("Canal table state lock poisoned"))?
                    .track(&message.schema, &message.table)?;
                schema::build(
                    table_id,
                    &message.schema,
                    &message.table,
                    &mysql_types,
                    &primary_keys,
                )
            })?;
        // Native queryTableInfo publishes its allocator/cache effects before
        // the row-kind switch can reject a claim-check inner message.
        let kind = message.row_kind()?;
        let (current, mut previous) = match rows {
            Some(rows) => rows,
            None => (
                data::from_json(wire::first(&message.data)?),
                if kind == RowKind::Update {
                    data::from_json(wire::first(&message.old)?)
                } else {
                    data::Data::new()
                },
            ),
        };
        let (columns, before) = match kind {
            RowKind::Insert => (Some(columns(&metadata, &current)?), None),
            RowKind::Delete => (None, Some(columns(&metadata, &current)?)),
            RowKind::Update => {
                for (name, value) in &current {
                    previous
                        .entry(name.clone())
                        .or_insert_with(|| value.clone());
                }
                (
                    Some(columns(&metadata, &current)?),
                    Some(columns(&metadata, &previous)?),
                )
            }
        };
        Ok(DmlEvent {
            table_id: metadata.id,
            commit_ts: message.commit_ts()?,
            schema: metadata.schema.clone(),
            table: metadata.table.clone(),
            kind,
            partial: message
                .extension
                .as_ref()
                .is_some_and(|ext| ext.only_handle_key),
            columns,
            before,
            metadata,
        })
    }
}

fn columns(metadata: &schema::Schema, values: &data::Data) -> Result<Vec<Column>> {
    metadata
        .fields
        .iter()
        .map(|field| {
            Ok(Column {
                name: field.name.clone(),
                mysql_type: u64::from(field.tp),
                flags: field.flags,
                handle_key: field.flags & 2 != 0,
                value: data::parse(field, values.get(&field.name))?,
            })
        })
        .collect()
}

#[cfg(test)]
#[path = "decoder/claim_order_tests.rs"]
mod claim_order_tests;
#[cfg(test)]
#[path = "decoder/claim_tests.rs"]
mod claim_tests;
#[cfg(test)]
#[path = "decoder/json_tests.rs"]
mod json_tests;
#[cfg(test)]
#[path = "decoder/snapshot_tests.rs"]
mod snapshot_tests;
#[cfg(test)]
#[path = "decoder/stream_tests.rs"]
mod stream_tests;
#[cfg(test)]
#[path = "decoder/temporal_tests.rs"]
mod temporal_tests;

#[cfg(test)]
#[path = "decoder/original_scalar_tests.rs"]
mod original_scalar_tests;

#[cfg(test)]
#[path = "decoder/original_selection_tests.rs"]
mod original_selection_tests;

#[cfg(test)]
#[path = "decoder/original_large_tests.rs"]
mod original_large_tests;

#[cfg(test)]
#[path = "decoder/original_e2e_tests.rs"]
mod original_e2e_tests;
