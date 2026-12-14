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
