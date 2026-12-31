use super::{Binding, Connect, Ddl, EventSink, Plugin, Route, Spec};
use crate::{cdcpb::event::Row, codec::Table, mq::SnapshotRow, storage};
use anyhow::{ensure, Result};
use async_trait::async_trait;
use serde_json::Value;
use std::sync::Arc;

pub(super) struct ObjectStorage;

#[async_trait]
impl Plugin for ObjectStorage {
    fn name(&self) -> &'static str {
        "storage"
    }

    fn schemes(&self) -> &'static [&'static str] {
        &[
            "s3", "file", "local", "gs", "gcs", "azure", "azblob", "noop",
        ]
    }

    fn bind(&self, uri: &str, routes: Vec<Route>, replica: Option<&Value>) -> Result<Binding> {
        ensure!(
            routes.is_empty(),
            "storage layout uses schema/table paths, not MQ routes"
        );
        let spec = match replica {
            Some(replica) => storage::Spec::native(uri, replica)?,
            None => storage::Spec::parse(uri)?,
        };
        Ok(Binding::External(Spec::Storage(Box::new(spec))))
    }

    async fn connect(&self, spec: Spec, context: Connect<'_>) -> Result<Arc<dyn EventSink>> {
        let Spec::Storage(spec) = spec else {
            anyhow::bail!("invalid storage sink binding");
        };
        let spec = *spec;
        let sink = storage::Storage::connect_scoped(
            spec,
            context.feed,
            context.registry,
            true,
            context.scope,
        )
        .await
        .map_err(storage::classify)?;
        Ok(sink)
    }

    fn unavailable(&self, error: &anyhow::Error) -> bool {
        storage::unavailable(error)
    }
}

#[async_trait]
impl EventSink for storage::Storage {
    async fn rows(&self, table: &Table, rows: &[Row]) -> Result<()> {
        self.rows(table, rows).await.map_err(storage::classify)
    }

    async fn snapshot_batch(
        &self,
        table: &Table,
        ts: u64,
        partition: Option<i64>,
        rows: &[SnapshotRow<'_>],
    ) -> Result<()> {
        self.snapshot_batch(table, ts, partition, rows)
            .await
            .map_err(storage::classify)
    }

    async fn write_ddl(&self, event: Ddl<'_>) -> Result<()> {
        let projected = event
            .metadata
            .and_then(|m| m.target_header)
            .map(|name| [name.clone()]);
        let names = projected
            .as_ref()
            .map_or(event.names, |names| names.as_slice());
        self.ddl(names, event.tables, event.ts, event.kind, event.query)
            .await
            .map_err(storage::classify)
    }

    async fn resolved(&self, ts: u64, _names: &[(&str, &str)]) -> Result<()> {
        self.resolved(ts).await.map_err(storage::classify)
    }

    async fn register(&self, table: &Table) -> Result<()> {
        self.register(table).await.map_err(storage::classify)
    }

    async fn flush_rows(&self) -> Result<()> {
        self.flush_rows().await.map_err(storage::classify)
    }

    async fn observe_schema(&self, table: &Table, ts: u64) -> Result<()> {
        self.observe_schema(table, ts)
            .await
            .map_err(storage::classify)
    }

    fn snapshot_row_keys(&self) -> bool {
        self.snapshot_row_keys()
    }

    fn storage_window(&self) -> Option<storage::Window> {
        Some(self.window())
    }
}
