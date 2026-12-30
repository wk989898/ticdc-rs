use super::{Binding, Connect, Ddl, EventSink, Plugin, Route, Spec, Transport};
use crate::{cdcpb::event::Row, codec::Table, mq::SnapshotRow, pulsar};
use anyhow::{Context, Result};
use async_trait::async_trait;
use serde_json::Value;
use std::sync::Arc;

pub(super) struct Pulsar;

#[async_trait]
impl Plugin for Pulsar {
    fn name(&self) -> &'static str {
        "pulsar"
    }

    fn schemes(&self) -> &'static [&'static str] {
        &["pulsar", "pulsar+ssl", "pulsar+http", "pulsar+https"]
    }

    fn bind(&self, uri: &str, routes: Vec<Route>, replica: Option<&Value>) -> Result<Binding> {
        let spec = if let Some(replica) = replica {
            let mut spec = pulsar::Spec::parse_native(uri, replica)?;
            spec.native_router = crate::mq_route::Spec::from_replica(replica)?;
            spec.canal.apply_replica(replica)?;
            spec.apply_replica(replica)?;
            spec
        } else {
            pulsar::Spec::parse(uri, routes)?
        };
        Ok(Binding::External(Spec::Pulsar(Box::new(spec))))
    }

    async fn connect(&self, spec: Spec, context: Connect<'_>) -> Result<Arc<dyn EventSink>> {
        let Spec::Pulsar(spec) = spec else {
            anyhow::bail!("invalid Pulsar sink binding");
        };
        let spec = *spec;
        let state = context
            .transport
            .and_then(|state| state.downcast::<pulsar::Transport>().ok())
            .map(|state| (*state).clone());
        let sink = match (context.scope, state) {
            (None, None) => pulsar::Pulsar::connect(spec, context.feed, context.registry).await?,
            (scope, state) => {
                pulsar::Pulsar::connect_scoped(spec, context.feed, context.registry, state, scope)
                    .await?
            }
        };
        Ok(sink)
    }

    fn unavailable(&self, error: &anyhow::Error) -> bool {
        pulsar::unavailable(error)
    }
}

#[async_trait]
impl EventSink for pulsar::Pulsar {
    async fn rows(&self, table: &Table, rows: &[Row]) -> Result<()> {
        self.rows(table, rows).await
    }

    async fn snapshot_batch(
        &self,
        table: &Table,
        ts: u64,
        _partition: Option<i64>,
        rows: &[SnapshotRow<'_>],
    ) -> Result<()> {
        self.snapshot_batch(table, ts, rows).await
    }

    async fn write_ddl(&self, event: Ddl<'_>) -> Result<()> {
        self.ddl(
            event.names,
            event.rename,
            event.start_ts,
            event.ts,
            event.kind,
            event.query,
            event.tables,
            event.metadata,
        )
        .await
    }

    async fn resolved(&self, ts: u64, names: &[(&str, &str)]) -> Result<()> {
        self.resolved(ts, names).await
    }

    async fn register(&self, table: &Table) -> Result<()> {
        self.register(table).await
    }

    fn snapshot_row_keys(&self) -> bool {
        self.snapshot_row_keys()
    }

    fn split_renames(&self) -> bool {
        true
    }

    fn logical_renames(&self) -> bool {
        self.logical_renames()
    }

    fn transport(&self) -> Option<Transport> {
        Some(Arc::new(self.transport()))
    }

    fn supports_rows_window(&self) -> bool {
        true
    }

    async fn rows_window(&self, tables: &[&Table], groups: Vec<(usize, Vec<Row>)>) -> Result<()> {
        let rows = groups
            .iter()
            .map(|(index, rows)| {
                Ok((
                    *tables.get(*index).context("unknown MQ window table")?,
                    rows.as_slice(),
                ))
            })
            .collect::<Result<Vec<_>>>()?;
        self.rows_window(rows).await
    }
}
