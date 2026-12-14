//! Statically linked sink plugins. URI selection and runtime construction share
//! the same registry while persisted bindings retain their original formats.
use crate::{
    cdcpb::event::Row,
    codec::Table,
    filter,
    mq::{DdlMetadata, Route, SnapshotRow, Spec, Transport},
    storage,
    worker::{Config, Control},
};
use anyhow::{bail, ensure, Context, Result};
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{collections::BTreeMap, sync::OnceLock};

#[cfg(feature = "failpoints")]
mod audit_file;
mod blackhole;
mod kafka;
mod mysql;
mod pulsar;
mod storage_sink;

const BUILT_INS: &[&dyn Plugin] = &[
    &mysql::MySql,
    &kafka::Kafka,
    &pulsar::Pulsar,
    &storage_sink::ObjectStorage,
    &blackhole::Blackhole,
];

// Register additional source-linked plugins here.
const EXTENSIONS: &[&dyn Plugin] = &[
    #[cfg(feature = "failpoints")]
    &audit_file::AuditFilePlugin,
    #[cfg(test)]
    &tests::ProbePlugin,
];

pub(crate) enum Binding {
    Sql(String),
    External(Spec),
}

/// Stable plugin identity and configuration stored in the manifest and fenced
/// sink binding. The plugin owns the format of its JSON configuration.
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(crate) struct Extension {
    pub sink_plugin: String,
    pub config: Value,
}

pub(crate) struct Connect<'a> {
    pub feed: &'a str,
    pub registry: sqlx::MySqlPool,
    pub scope: Option<storage::ShareScope>,
    pub transport: Option<Transport>,
}

#[async_trait]
pub(crate) trait Plugin: Sync {
    fn name(&self) -> &'static str;

    fn schemes(&self) -> &'static [&'static str];

    fn matches_uri(&self, uri: &str) -> bool {
        uri.split_once("://")
            .is_some_and(|(scheme, _)| self.schemes().contains(&scheme))
    }

    fn bind(&self, uri: &str, routes: Vec<Route>, replica: Option<&Value>) -> Result<Binding>;

    fn validate_config(&self, _config: &Value) -> Result<()> {
        bail!(
            "sink plugin '{}' does not use extension configuration",
            self.name()
        )
    }

    async fn connect(
        &self,
        _spec: Spec,
        _context: Connect<'_>,
    ) -> Result<std::sync::Arc<dyn EventSink>> {
        bail!(
            "sink plugin '{}' does not use the event pipeline",
            self.name()
        )
    }

    async fn connect_sql(&self, _downstream: &str) -> Result<sqlx::MySqlConnection> {
        bail!(
            "sink plugin '{}' does not use the SQL pipeline",
            self.name()
        )
    }

    async fn open_managed(
        &self,
        _config: Config,
        _filter: filter::Spec,
        _feed: String,
    ) -> Result<Box<dyn ManagedSink>> {
        bail!(
            "sink plugin '{}' does not use a dedicated managed engine",
            self.name()
        )
    }

    fn unavailable(&self, _error: &anyhow::Error) -> bool {
        false
    }
}

/// An external sink shares the source pipeline and its fenced checkpoints.
/// Delivery methods report success after acceptance, and resolved must make
/// all preceding events durable before the coordinator can advance progress.
#[async_trait]
pub(crate) trait EventSink: Send + Sync {
    async fn rows(&self, table: &Table, rows: &[Row]) -> Result<()>;

    async fn snapshot_batch(
        &self,
        table: &Table,
        ts: u64,
        partition: Option<i64>,
        rows: &[SnapshotRow<'_>],
    ) -> Result<()>;

    async fn write_ddl(&self, event: Ddl<'_>) -> Result<()>;

    async fn resolved(&self, ts: u64, names: &[(&str, &str)]) -> Result<()>;

    async fn register(&self, _table: &Table) -> Result<()> {
        Ok(())
    }

    async fn flush_rows(&self) -> Result<()> {
        Ok(())
    }

    async fn observe_schema(&self, _table: &Table, _ts: u64) -> Result<()> {
        Ok(())
    }

    fn snapshot_row_keys(&self) -> bool {
        false
    }

    fn storage_window(&self) -> Option<storage::Window> {
        None
    }

    fn split_renames(&self) -> bool {
        false
    }

    fn logical_renames(&self) -> bool {
        false
    }

    fn preserve_rename_query(&self) -> bool {
        false
    }

    fn transport(&self) -> Option<Transport> {
        None
    }

    fn supports_rows_window(&self) -> bool {
        false
    }

    async fn rows_window(&self, _tables: &[&Table], _groups: Vec<(usize, Vec<Row>)>) -> Result<()> {
        bail!("sink does not support buffered broker windows")
    }
}

pub(crate) struct Ddl<'a> {
    pub names: &'a [(String, String)],
    pub rename: Option<&'a (String, String)>,
    pub start_ts: u64,
    pub ts: u64,
    pub kind: u64,
    pub query: &'a str,
    pub tables: &'a [&'a Table],
    pub metadata: Option<DdlMetadata<'a>>,
}

#[async_trait]
pub(crate) trait ManagedSink: Send {
    async fn run(self: Box<Self>, control: Control) -> Result<()>;
}

struct Registry {
    by_name: BTreeMap<&'static str, &'static dyn Plugin>,
    disabled: Vec<String>,
}

impl Registry {
    fn new(plugins: impl IntoIterator<Item = &'static dyn Plugin>, disabled: &str) -> Result<Self> {
        let mut by_name = BTreeMap::new();
        let mut schemes = BTreeMap::new();
        for plugin in plugins {
            let name = plugin.name();
            ensure!(
                by_name.insert(name, plugin).is_none(),
                "duplicate sink plugin '{name}'"
            );
            for scheme in plugin.schemes() {
                ensure!(
                    schemes.insert(scheme, name).is_none(),
                    "duplicate sink URI scheme '{scheme}'"
                );
            }
        }
        let disabled = disabled
            .split(',')
            .map(str::trim)
            .filter(|name| !name.is_empty())
            .map(|name| {
                ensure!(by_name.contains_key(name), "unknown sink plugin '{name}'");
                Ok(name.to_owned())
            })
            .collect::<Result<_>>()?;
        Ok(Self { by_name, disabled })
    }

    fn named(&self, name: &str) -> Result<&'static dyn Plugin> {
        self.by_name
            .get(name)
            .copied()
            .with_context(|| format!("unknown sink plugin '{name}'"))
    }

    fn require(&self, name: &str) -> Result<&'static dyn Plugin> {
        let plugin = self.named(name)?;
        ensure!(
            !self.disabled.iter().any(|disabled| disabled == name),
            "sink plugin '{name}' is disabled"
        );
        Ok(plugin)
    }

    fn for_uri(&self, uri: &str) -> Result<&'static dyn Plugin> {
        self.by_name
            .values()
            .find(|plugin| plugin.matches_uri(uri))
            .copied()
            .context("unsupported sink URI scheme")
    }
}

fn registry() -> Result<&'static Registry> {
    static REGISTRY: OnceLock<Result<Registry, String>> = OnceLock::new();
    REGISTRY
        .get_or_init(|| {
            let disabled = match std::env::var("TICDC_DISABLED_SINK_PLUGINS") {
                Ok(value) => value,
                Err(std::env::VarError::NotPresent) => String::new(),
                Err(error) => return Err(format!("invalid TICDC_DISABLED_SINK_PLUGINS: {error}")),
            };
            Registry::new(BUILT_INS.iter().chain(EXTENSIONS).copied(), &disabled)
                .map_err(|error| error.to_string())
        })
        .as_ref()
        .map_err(|error| anyhow::anyhow!("{error}"))
}

pub(crate) fn initialize() -> Result<()> {
    registry()?;
    Ok(())
}

pub(crate) fn require_for_uri(uri: &str) -> Result<()> {
    let registry = registry()?;
    registry.require(registry.for_uri(uri)?.name())?;
    Ok(())
}

pub(crate) fn bind(uri: &str, routes: Vec<Route>, replica: Option<&Value>) -> Result<Binding> {
    let registry = registry()?;
    let plugin = registry.require(registry.for_uri(uri)?.name())?;
    let binding = plugin.bind(uri, routes, replica)?;
    if let Binding::External(spec) = &binding {
        ensure!(
            spec.plugin_name() == plugin.name(),
            "sink plugin returned a binding for a different plugin"
        );
        spec.validate()?;
    }
    Ok(binding)
}

pub(crate) fn require_for_config(config: &Config) -> Result<&'static dyn Plugin> {
    match &config.mq {
        Some(spec) => require(spec.plugin_name()),
        None => require("mysql"),
    }
}

pub(crate) async fn connect_downstream(config: &Config) -> Result<sqlx::MySqlConnection> {
    let plugin = require_for_config(config)?;
    if config.mq.is_none() {
        plugin.connect_sql(&config.downstream).await
    } else {
        // External event plugins share SQL-backed source/checkpoint metadata.
        Ok(crate::sql_sink::connect(&config.downstream).await?)
    }
}

pub(crate) fn require(name: &str) -> Result<&'static dyn Plugin> {
    registry()?.require(name)
}

pub(crate) fn validate(extension: &Extension) -> Result<()> {
    registry()?
        .named(&extension.sink_plugin)?
        .validate_config(&extension.config)
}

pub(crate) fn unavailable(error: &anyhow::Error) -> bool {
    registry().is_ok_and(|registry| {
        registry
            .by_name
            .values()
            .any(|plugin| plugin.unavailable(error))
    })
}

#[cfg(test)]
mod tests;
