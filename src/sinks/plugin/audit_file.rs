//! JSON Lines sink used by the plugin development guide and integration case.
use super::{Binding, Connect, Ddl, EventSink, Extension, Plugin, Route, Spec};
use crate::{cdcpb::event::Row, codec::Table, mq::SnapshotRow};
use anyhow::{bail, ensure, Context, Result};
use async_trait::async_trait;
use base64::{engine::general_purpose::STANDARD, Engine as _};
use prost::Message;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::{path::PathBuf, sync::Arc};
use tokio::{fs::File, io::AsyncWriteExt, sync::Mutex};

pub(super) struct AuditFilePlugin;

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Config {
    path: PathBuf,
}

impl Config {
    fn restore(value: &Value) -> Result<Self> {
        let config: Self = serde_json::from_value(value.clone())?;
        ensure!(
            config.path.is_absolute(),
            "audit-file requires an absolute path"
        );
        Ok(config)
    }
}

#[async_trait]
impl Plugin for AuditFilePlugin {
    fn name(&self) -> &'static str {
        "audit-file"
    }

    fn schemes(&self) -> &'static [&'static str] {
        &["audit-file"]
    }

    fn bind(&self, uri: &str, routes: Vec<Route>, _replica: Option<&Value>) -> Result<Binding> {
        ensure!(
            routes.is_empty(),
            "audit-file does not support broker routes"
        );
        let url = reqwest::Url::parse(uri)?;
        ensure!(
            url.host_str().is_none() && url.query().is_none() && url.fragment().is_none(),
            "use audit-file:///absolute/path without authority, query, or fragment"
        );
        let path = percent_encoding::percent_decode_str(url.path()).decode_utf8()?;
        Ok(Binding::External(Spec::Plugin(Extension {
            sink_plugin: self.name().into(),
            config: serde_json::to_value(Config {
                path: PathBuf::from(path.as_ref()),
            })?,
        })))
    }

    fn validate_config(&self, config: &Value) -> Result<()> {
        Config::restore(config)?;
        Ok(())
    }

    async fn connect(&self, spec: Spec, _context: Connect<'_>) -> Result<Arc<dyn EventSink>> {
        let Spec::Plugin(extension) = spec else {
            bail!("expected an audit-file extension binding");
        };
        let config = Config::restore(&extension.config)?;
        let file = File::options()
            .create(true)
            .append(true)
            .open(&config.path)
            .await
            .with_context(|| format!("open {}", config.path.display()))?;
        Ok(Arc::new(AuditFile(Mutex::new(file))))
    }
}

struct AuditFile(Mutex<File>);

impl AuditFile {
    async fn append(&self, event: Value) -> Result<()> {
        let mut entry = serde_json::to_vec(&event)?;
        entry.push(b'\n');
        let mut file = self.0.lock().await;
        file.write_all(&entry).await?;
        file.flush().await?;
        file.sync_data().await?;
        Ok(())
    }
}

#[async_trait]
impl EventSink for AuditFile {
    async fn snapshot_batch(
        &self,
        table: &Table,
        ts: u64,
        partition: Option<i64>,
        rows: &[SnapshotRow<'_>],
    ) -> Result<()> {
        let values: Vec<_> = rows.iter().map(|row| row.values).collect();
        self.append(json!({
            "event": "snapshot", "db": table.db, "table": table.name,
            "ts": ts, "partition": partition, "rows": values,
        }))
        .await
    }

    async fn rows(&self, table: &Table, rows: &[Row]) -> Result<()> {
        let records: Vec<_> = rows
            .iter()
            .map(|row| {
                json!({
                    "commit_ts": row.commit_ts,
                    "row_pb_base64": STANDARD.encode(row.encode_to_vec()),
                })
            })
            .collect();
        self.append(json!({
            "event": "dml", "db": table.db, "table": table.name, "rows": records,
        }))
        .await
    }

    async fn write_ddl(&self, event: Ddl<'_>) -> Result<()> {
        self.append(json!({
            "event": "ddl", "ts": event.ts, "tables": event.names, "sql": event.query,
        }))
        .await
    }

    async fn resolved(&self, ts: u64, names: &[(&str, &str)]) -> Result<()> {
        self.append(json!({"event": "resolved", "ts": ts, "tables": names}))
            .await
    }
}
