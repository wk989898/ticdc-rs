use super::{Binding, Connect, Ddl, EventSink, Plugin, Route, Spec, Transport};
use crate::{cdcpb::event::Row, codec::Table, kafka, mq::SnapshotRow};
use anyhow::{ensure, Result};
use async_trait::async_trait;
use serde_json::Value;
use std::sync::Arc;

pub(super) struct Kafka;

#[async_trait]
impl Plugin for Kafka {
    fn name(&self) -> &'static str {
        "kafka"
    }

    fn schemes(&self) -> &'static [&'static str] {
        &["kafka", "kafka+ssl"]
    }

    fn bind(&self, uri: &str, routes: Vec<Route>, replica: Option<&Value>) -> Result<Binding> {
        let spec = if let Some(replica) = replica {
            let mut spec = kafka::Spec::parse_native(uri, replica)?;
            spec.native_router = crate::mq_route::Spec::from_replica(replica)?;
            spec.column_selectors = crate::column_selector::Spec::from_replica(replica)?;
            let large = if let Some(config) = &mut spec.debezium {
                config.apply_replica(replica, uri)?;
                None
            } else {
                crate::large_message::Spec::from_replica(replica)?
            };
            if let Some(config) = &mut spec.simple {
                config.apply_replica(replica)?;
            } else if let Some(config) = &mut spec.avro {
                ensure!(
                    large.is_none(),
                    "Avro large-message handling is not implemented"
                );
                config.apply_replica(replica)?;
            } else if let Some(config) = &mut spec.canal {
                config.apply_replica(replica)?;
                config.large_message = large;
            } else {
                spec.open_large_message = large;
                spec.open = crate::open::Config::configured(uri, Some(replica))?;
            }
            spec
        } else {
            kafka::Spec::parse(uri, routes)?
        };
        Ok(Binding::External(Spec::Kafka(Box::new(spec))))
    }

    async fn connect(&self, spec: Spec, context: Connect<'_>) -> Result<Arc<dyn EventSink>> {
        let Spec::Kafka(spec) = spec else {
            anyhow::bail!("invalid Kafka sink binding");
        };
        let spec = *spec;
        let state = context
            .transport
            .and_then(|state| state.downcast::<kafka::Transport>().ok())
            .map(|state| (*state).clone());
        let sink = match (context.scope, state) {
            (None, None) => kafka::Kafka::connect(spec, context.feed, context.registry).await?,
            (scope, Some(state)) => {
                kafka::Kafka::connect_using(
                    spec,
                    context.feed,
                    context.registry,
                    scope,
                    Some(state),
                )
                .await?
            }
            (scope, None) => {
                kafka::Kafka::connect_scoped(spec, context.feed, context.registry, scope).await?
            }
        };
        Ok(sink)
    }

    fn unavailable(&self, error: &anyhow::Error) -> bool {
        kafka::unavailable(error) || crate::avro::unavailable(error)
    }
}

#[async_trait]
impl EventSink for kafka::Kafka {
    async fn rows(&self, table: &Table, rows: &[Row]) -> Result<()> {
        self.rows(table, rows).await
    }

    async fn snapshot_batch(
        &self,
        table: &Table,
        ts: u64,
        partition: Option<i64>,
        rows: &[SnapshotRow<'_>],
    ) -> Result<()> {
        self.snapshot_batch(table, ts, partition, rows).await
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

    fn preserve_rename_query(&self) -> bool {
        self.logical_renames()
    }

    fn transport(&self) -> Option<Transport> {
        Some(Arc::new(self.transport()))
    }

    fn supports_rows_window(&self) -> bool {
        self.supports_partition_window()
    }

    async fn rows_window(&self, tables: &[&Table], groups: Vec<(usize, Vec<Row>)>) -> Result<()> {
        self.rows_partition_window(tables, groups).await
    }
}
