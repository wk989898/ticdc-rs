//! Bind source connections to the actual storage codec and PD metadata group.
use crate::{
    source::{KeyspaceIdentity, Pd},
    tls::Transport,
};
use anyhow::{ensure, Context, Result};
use sqlx::{Connection, MySqlConnection};
use std::time::Duration;

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct Binding {
    pub(crate) scope: Option<KeyspaceIdentity>,
    pub(crate) cluster: Option<u64>,
}
#[derive(Debug)]
pub(crate) struct Mismatch(pub(crate) &'static str);
impl std::fmt::Display for Mismatch {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "source identity mismatch: {}", self.0)
    }
}
impl std::error::Error for Mismatch {}

#[derive(Debug, serde::Deserialize, PartialEq)]
struct Instance {
    ddl_id: String,
    ip: String,
    listening_port: u16,
    status_port: u16,
    start_timestamp: u64,
    keyspace: String,
    #[serde(default)]
    assumed_keyspace: Option<String>,
}
impl Binding {
    pub(crate) fn configured(scope: Option<KeyspaceIdentity>) -> Self {
        Self {
            scope,
            cluster: None,
        }
    }
    pub(crate) fn bind(&mut self, pd: &Pd) -> Result<()> {
        match (&self.scope, pd.keyspace_meta()) {
            (Some(scope), Some(meta)) => {
                scope.validate()?;
                ensure!(
                    scope.name == meta.name && scope.id == meta.id && meta.state == 0,
                    Mismatch("PD keyspace name, ID or state")
                );
                ensure!(
                    self.cluster.is_none_or(|cluster| cluster == pd.cluster_id),
                    Mismatch("PD cluster changed")
                );
                ensure!(pd.cluster_id != 0, Mismatch("empty PD cluster"));
                self.cluster = Some(pd.cluster_id);
            }
            (None, None) => (),
            _ => return Err(Mismatch("PD keyspace selection").into()),
        }
        Ok(())
    }
    pub(crate) fn check_values(&self, name: &str, id: &str, cluster: &str) -> Result<()> {
        let Some(scope) = &self.scope else {
            return Ok(());
        };
        let expected = self.cluster.context(Mismatch("unbound source cluster"))?;
        ensure!(
            name == scope.name && id == scope.id.to_string(),
            Mismatch("SQL keyspace name or ID")
        );
        ensure!(
            expected != 0 && cluster == expected.to_string(),
            Mismatch("SQL cluster")
        );
        Ok(())
    }
    pub(crate) async fn connect(&self, tls: &Transport, uri: &str) -> Result<MySqlConnection> {
        if self.scope.is_some() {
            ensure!(self.cluster.is_some(), Mismatch("unbound source cluster"));
        }
        let mut connection = MySqlConnection::connect_with(&tls.sql_options(uri)?).await?;
        if self.scope.is_some() {
            // KEYSPACE_META comes from GetStore().GetCodec(), unlike a configured
            // name. Cluster ID distinguishes identical names/IDs in another PD.
            let rows: Vec<(String, String)> = sqlx::query_as(
                "SELECT KEYSPACE_NAME,KEYSPACE_ID FROM information_schema.KEYSPACE_META",
            )
            .fetch_all(&mut connection)
            .await?;
            ensure!(rows.len() == 1, Mismatch("SQL codec metadata row count"));
            let cluster: String = sqlx::query_scalar(
                "SELECT VARIABLE_VALUE FROM mysql.tidb WHERE VARIABLE_NAME='cluster_id'",
            )
            .fetch_one(&mut connection)
            .await?;
            self.check_values(&rows[0].0, &rows[0].1, &cluster)?;
        }
        Ok(connection)
    }
    pub(crate) async fn status(&self, tls: &Transport, uri: &str, pd: &Pd) -> Result<()> {
        let Some(scope) = &self.scope else {
            return Ok(());
        };
        self.clone().bind(pd)?;
        let mut url = reqwest::Url::parse(uri)?;
        url.path_segments_mut()
            .map_err(|_| anyhow::anyhow!("invalid source status URL"))?
            .clear()
            .push("info");
        let info: Instance = tls
            .http()
            .timeout(Duration::from_secs(5))
            .build()?
            .get(url)
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?;
        ensure!(
            info.keyspace == scope.name && info.assumed_keyspace.is_none(),
            Mismatch("status keyspace or assumed SYSTEM node")
        );
        ensure!(
            !info.ddl_id.is_empty()
                && info
                    .ddl_id
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b == b'-'),
            Mismatch("invalid status instance ID")
        );
        let key = format!("/tidb/server/info/{}", info.ddl_id);
        let response = pd.metadata_range(key.as_bytes(), false).await?;
        ensure!(
            response.kvs.len() == 1,
            Mismatch("status instance has no scoped registration")
        );
        let row = &response.kvs[0];
        ensure!(
            row.key == key.as_bytes() && row.lease != 0,
            Mismatch("status registration is not live")
        );
        let registered: Instance = serde_json::from_slice(&row.value)?;
        ensure!(
            info == registered,
            Mismatch("status registration differs from selected instance")
        );
        Ok(())
    }
}
impl crate::worker::Config {
    pub(crate) fn source_binding(&self, pd: &Pd) -> Result<Binding> {
        let mut binding = Binding::configured(self.keyspace.clone());
        binding.bind(pd)?;
        Ok(binding)
    }
    pub(crate) async fn connect_upstream(&self, pd: &Pd) -> Result<MySqlConnection> {
        self.source_binding(pd)?
            .connect(&self.tls, &self.upstream)
            .await
    }
    pub(crate) async fn check_source_status(&self, pd: &Pd) -> Result<()> {
        self.source_binding(pd)?
            .status(&self.tls, &self.status, pd)
            .await
    }
}

pub(crate) async fn discover(config: &mut crate::worker::Config) -> Result<()> {
    let pd = config.bound_pd().await?;
    let binding = config.source_binding(&pd)?;
    let response = pd.metadata_range(b"/topology/tidb/", true).await?;
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)?
        .as_nanos();
    let configured = reqwest::Url::parse(&config.upstream)?;
    let pd_url = reqwest::Url::parse(&pd.connections.verified_url().await?)?;
    let mut last_error = None;
    for (host, port) in crate::api_auth::topology(&response.kvs, now) {
        let address = if host.contains(':') {
            format!("[{host}]:{port}")
        } else {
            format!("{host}:{port}")
        };
        let key = format!("/topology/tidb/{address}/info");
        let Some(row) = response.kvs.iter().find(|kv| kv.key == key.as_bytes()) else {
            continue;
        };
        let value: serde_json::Value = serde_json::from_slice(&row.value)?;
        let Some(status_port) = value["status_port"]
            .as_u64()
            .and_then(|n| u16::try_from(n).ok())
            .filter(|p| *p != 0)
        else {
            continue;
        };
        let mut hosts = vec![host.as_str()];
        if configured.host_str() == pd_url.host_str()
            && configured.host_str() != Some(host.as_str())
        {
            if let Some(alias) = configured.host_str() {
                hosts.insert(0, alias);
            }
        }
        for host in hosts {
            let mut sql = configured.clone();
            sql.set_host(Some(host))?;
            sql.set_port(Some(port))
                .map_err(|_| anyhow::anyhow!("invalid source SQL port"))?;
            let mut status = reqwest::Url::parse(&config.tls.uri(&address, ""))?;
            status.set_host(Some(host))?;
            status
                .set_port(Some(status_port))
                .map_err(|_| anyhow::anyhow!("invalid source status port"))?;
            let result = tokio::time::timeout(Duration::from_secs(6), async {
                let connection = binding.connect(&config.tls, sql.as_str()).await?;
                binding.status(&config.tls, status.as_str(), &pd).await?;
                connection.close().await?;
                Ok::<_, anyhow::Error>(())
            })
            .await;
            match result {
                Ok(Ok(())) => {
                    config.upstream = sql.to_string();
                    config.status = status.to_string();
                    return Ok(());
                }
                Ok(Err(error)) => last_error = Some(error),
                Err(error) => last_error = Some(error.into()),
            }
        }
    }
    Err(last_error.unwrap_or_else(|| anyhow::anyhow!("no live TiDB topology in selected keyspace")))
}
#[cfg(test)]
mod native_test;
#[cfg(test)]
mod tests;
