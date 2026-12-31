//! Statically linked sink plugins. URI selection and runtime construction share
//! the same registry while persisted bindings retain their original formats.
use crate::compat::collections::BTreeMap;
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
use std::sync::OnceLock;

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
        config: Config,
        filter: filter::Spec,
        feed: String,
    ) -> Result<Box<dyn ManagedSink>> {
        if config.pd_sink && matches!(self.name(), "kafka" | "pulsar" | "storage") {
            return Ok(Box::new(
                crate::blackhole::Engine::open(config, filter, feed).await?,
            ));
        }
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
mod tests {
    use super::*;
    use serde_json::json;
    use std::sync::{Arc, Mutex};

    pub(super) struct ProbePlugin;

    #[async_trait]
    impl Plugin for ProbePlugin {
        fn name(&self) -> &'static str {
            "plugin-test"
        }

        fn schemes(&self) -> &'static [&'static str] {
            &["plugin-test"]
        }

        fn bind(&self, uri: &str, routes: Vec<Route>, _replica: Option<&Value>) -> Result<Binding> {
            ensure!(routes.is_empty(), "unexpected broker routes");
            let uri = reqwest::Url::parse(uri)?;
            Ok(Binding::External(Spec::Plugin(Extension {
                sink_plugin: self.name().into(),
                config: json!({ "destination": uri.host_str() }),
            })))
        }

        fn validate_config(&self, config: &Value) -> Result<()> {
            ensure!(
                config["destination"].is_string(),
                "missing test sink destination"
            );
            Ok(())
        }

        async fn connect(&self, spec: Spec, context: Connect<'_>) -> Result<Arc<dyn EventSink>> {
            let Spec::Plugin(spec) = spec else {
                bail!("expected an extension binding");
            };
            let calls = context
                .transport
                .and_then(|transport| transport.downcast::<Mutex<Vec<String>>>().ok())
                .context("missing test observer")?;
            calls.lock().unwrap().push(format!(
                "{}:{}",
                context.feed,
                spec.config["destination"].as_str().unwrap()
            ));
            Ok(Arc::new(ProbeSink(calls)))
        }
    }

    struct ProbeSink(Arc<Mutex<Vec<String>>>);

    impl ProbeSink {
        fn record(&self, event: &str) -> Result<()> {
            self.0.lock().unwrap().push(event.into());
            Ok(())
        }
    }

    #[async_trait]
    impl EventSink for ProbeSink {
        async fn rows(&self, _table: &Table, _rows: &[Row]) -> Result<()> {
            self.record("rows")
        }

        async fn snapshot_batch(
            &self,
            _table: &Table,
            _ts: u64,
            _partition: Option<i64>,
            _rows: &[SnapshotRow<'_>],
        ) -> Result<()> {
            self.record("snapshot")
        }

        async fn write_ddl(&self, _event: Ddl<'_>) -> Result<()> {
            self.record("ddl")
        }

        async fn resolved(&self, _ts: u64, _names: &[(&str, &str)]) -> Result<()> {
            self.record("resolved")
        }
    }

    #[test]
    fn built_in_plugins_are_enabled_and_route_aliases() -> Result<()> {
        let registry = Registry::new(BUILT_INS.iter().copied(), "")?;
        for (name, uris) in [
            ("mysql", ["mysql://localhost", "tidb+ssl://localhost"]),
            (
                "kafka",
                ["kafka://localhost/topic", "kafka+ssl://localhost/topic"],
            ),
            (
                "pulsar",
                [
                    "pulsar+http://localhost/topic",
                    "pulsar+https://localhost/topic",
                ],
            ),
            ("storage", ["file:///tmp/events", "s3://bucket/prefix"]),
            ("blackhole", ["blackhole://", "blackhole:///"]),
        ] {
            for uri in uris {
                assert_eq!(registry.for_uri(uri)?.name(), name);
                assert_eq!(registry.require(name)?.name(), name);
            }
        }
        let Binding::Sql(dsn) = bind("tidb://root@localhost", vec![], Some(&json!({})))? else {
            bail!("expected SQL binding");
        };
        let dsn = reqwest::Url::parse(&dsn)?;
        assert_eq!(dsn.scheme(), "mysql");
        assert_eq!(dsn.username(), "root");
        assert_eq!(dsn.host_str(), Some("localhost"));
        assert_eq!(dsn.port(), Some(4000));
        Ok(())
    }

    #[test]
    fn registry_rejects_disabled_and_duplicate_plugins() -> Result<()> {
        let registry = Registry::new(BUILT_INS.iter().copied(), "kafka, mysql")?;
        assert_eq!(registry.for_uri("kafka+ssl://host")?.name(), "kafka");
        assert!(registry.require("kafka").is_err());
        assert!(registry.require("mysql").is_err());
        assert!(registry.require("storage").is_ok());
        assert!(registry.for_uri("unregistered://").is_err());
        assert!(Registry::new(BUILT_INS.iter().copied(), "missing").is_err());
        assert!(Registry::new(BUILT_INS.iter().chain(BUILT_INS).copied(), "").is_err());
        Ok(())
    }

    #[tokio::test]
    async fn extension_binding_reopens_and_delivers_events() -> Result<()> {
        let uri = "plugin-test://destination";
        let binding = Spec::parse(uri, vec![])?;
        assert_eq!(Spec::native(uri, &json!({}))?, binding);
        let saved = serde_json::to_value(&binding)?;
        assert_eq!(saved["sink_plugin"], "plugin-test");
        let restored: Spec = serde_json::from_value(saved)?;
        assert_eq!(restored, binding);
        assert!(Spec::parse("plugin-test:///missing-destination", vec![]).is_err());

        let calls = Arc::new(Mutex::new(Vec::<String>::new()));
        let registry = sqlx::mysql::MySqlPoolOptions::new().connect_lazy("mysql://localhost")?;
        let sink = crate::mq::Sink::with_registry_using_transport(
            restored,
            "feed",
            registry,
            Some(calls.clone()),
        )
        .await?;
        let table = Table::absent("test", "items");
        sink.snapshot_rows(&table, 10, None, &[]).await?;
        sink.rows(&table, &[]).await?;
        sink.ddl(&[], 10, 11, 3, "CREATE TABLE items (id INT)", &[&table])
            .await?;
        sink.resolved(12, &[("test", "items")]).await?;
        assert_eq!(
            *calls.lock().unwrap(),
            ["feed:destination", "snapshot", "rows", "ddl", "resolved"]
        );
        Ok(())
    }
}
