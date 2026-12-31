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
            (None, None) => {
                ensure!(
                    self.cluster.is_none_or(|cluster| cluster == pd.cluster_id),
                    Mismatch("PD cluster changed")
                );
                self.cluster = Some(pd.cluster_id);
            }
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
        } else if let Some(expected) = self.cluster {
            let address: String = sqlx::query_scalar(
                "SELECT INSTANCE FROM information_schema.cluster_info WHERE TYPE='pd' LIMIT 1",
            )
            .fetch_one(&mut connection)
            .await?;
            let actual = Pd::connect_with(&tls.uri(&address, ""), tls.clone()).await?;
            ensure!(actual.cluster_id == expected, Mismatch("SQL cluster"));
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
mod native_test {
    use super::*;
    use crate::worker::{Config, Control, Worker};
    use sqlx::Executor;

    struct Running {
        stop: tokio::sync::watch::Sender<bool>,
        task: tokio::task::JoinHandle<Result<()>>,
        checkpoint: crate::worker::Standalone,
    }
    impl Drop for Running {
        fn drop(&mut self) {
            let _ = self.stop.send(true);
            self.task.abort();
        }
    }
    impl Running {
        async fn start(config: &Config, feed: &str) -> Result<Self> {
            let worker = Worker::open(config.clone(), Some(feed)).await?;
            let checkpoint = crate::worker::Standalone::for_test(config, feed).await?;
            let (stop, control) = Control::new(config.upstream.clone());
            Ok(Self {
                checkpoint,
                stop,
                task: tokio::spawn(worker.run(control)),
            })
        }
        async fn check(&mut self) -> Result<()> {
            if self.task.is_finished() {
                let result = (&mut self.task).await?;
                anyhow::bail!("worker ended before requested replication boundary: {result:?}");
            }
            Ok(())
        }
        async fn stop(&mut self) -> Result<()> {
            self.stop.send(true)?;
            tokio::time::timeout(Duration::from_secs(30), &mut self.task).await???;
            Ok(())
        }
        async fn wait(
            &mut self,
            down: &mut MySqlConnection,
            feed: &str,
            ts: u64,
            expected: &[(i64, i64)],
        ) -> Result<u64> {
            tokio::time::timeout(Duration::from_secs(90), async {
            loop {
                self.check().await?;
                let rows: Vec<(i64,i64)> = sqlx::query_as("SELECT CAST(id AS SIGNED), CAST(v AS SIGNED) FROM x208_source_binding.items ORDER BY id").fetch_all(&mut *down).await?;
                let checkpoint = self.checkpoint.read_saved().await?;
                let done: bool = sqlx::query_scalar("SELECT done FROM tidb_cdc.snapshots WHERE feed=?").bind(feed).fetch_one(&mut *down).await?;
                if done && rows == expected && checkpoint > 0 && checkpoint >= ts { return Ok(checkpoint); }
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        }).await.context("waiting for actual worker snapshot/DML and durable checkpoint")?
        }
    }
    async fn tso(pd: &mut Pd) -> Result<u64> {
        let (physical, logical) = pd.tso().await?;
        Ok((physical as u64) << 18 | logical as u64)
    }
    async fn unmodified(down: &mut MySqlConnection) -> Result<()> {
        let count: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM information_schema.schemata WHERE schema_name='tidb_cdc'",
        )
        .fetch_one(down)
        .await?;
        ensure!(count == 0, "invalid source created target metadata");
        Ok(())
    }
    #[tokio::test]
    #[ignore = "requires the genuine owned NextGen source and separate downstream clusters"]
    async fn native_scoped_source_binding_snapshot_dml_and_worker_recovery() {
        let _ = crate::logging::init(None, log::LevelFilter::Info);
        let result: Result<()> = async {
        let endpoint = std::env::var("TICDC_TEST_NEXTGEN_PD")?;
        for (name,id,source_port,status_port,target_port,delta) in [
            ("keyspace1",1,4000,10080,3306,0),
            ("SYSTEM",0xfffffe,4100,11080,3406,100),
        ] {
            let mut config = Config::from_env()?;
            config.pd = endpoint.clone();
            config.keyspace = Some(KeyspaceIdentity { name: name.into(), id });
            config.upstream = format!("mysql://root@127.0.0.1:{source_port}");
            config.status = format!("http://127.0.0.1:{status_port}");
            config.downstream = format!("mysql://root@127.0.0.1:{target_port}");
            config.table = "x208_source_binding.items".into();
            config.snapshot = true;
            config.sorter_dir = Some(format!("/tmp/tidb_cdc_test/source-binding-sorter/{name}").into());
            let mut pd = config.bound_pd().await?;
            let feed = format!("{}:managed:x208-{name}",pd.cluster_id);
            config.check_source_status(&pd).await?;
            let mut up = config.connect_upstream(&pd).await?;
            let mut down = MySqlConnection::connect(&config.downstream).await?;
            unmodified(&mut down).await?;
            for port in if id == 1 { vec![4100,3306] } else { vec![4000,3406] } {
                let mut wrong = config.clone();
                wrong.upstream = format!("mysql://root@127.0.0.1:{port}");
                let error = match Worker::open(wrong.clone(), Some(&feed)).await {
                    Ok(_) => anyhow::bail!("wrong keyspace/cluster SQL accepted"),
                    Err(error) => error,
                };
                ensure!(error.is::<Mismatch>(), "unexpected SQL rejection: {error:#}");
                unmodified(&mut down).await?;
                let error = match crate::catalog::Multi::open(wrong, crate::filter::Spec { rules:vec!["x208_source_binding.*".into()], case_sensitive:false }, feed.clone()).await {
                    Ok(_) => anyhow::bail!("catalog accepted wrong source"),
                    Err(error) => error,
                };
                ensure!(error.is::<Mismatch>(), "unexpected catalog rejection: {error:#}");
                unmodified(&mut down).await?;
            }
            for port in if id == 1 { vec![11080,20080] } else { vec![10080,21080] } {
                let mut wrong = config.clone();
                wrong.status = format!("http://127.0.0.1:{port}");
                let error = match Worker::open(wrong,Some(&feed)).await {
                    Ok(_) => anyhow::bail!("foreign status accepted"),
                    Err(error) => error,
                };
                ensure!(error.is::<Mismatch>(), "unexpected status rejection: {error:#}");
                unmodified(&mut down).await?;
            }
            // Start from wrong endpoints: scoped topology must replace both only
            // after SQL codec identity and the leased registration are verified.
            config.upstream = config.downstream.clone();
            config.status = "http://127.0.0.1:20080".into();
            config.bind_source().await?;
            config.check_source_status(&pd).await?;
            config.connect_upstream(&pd).await?.close().await?;
            for connection in [&mut up,&mut down] {
                connection.execute("CREATE DATABASE x208_source_binding").await?;
                connection.execute("CREATE TABLE x208_source_binding.items(id BIGINT PRIMARY KEY,v BIGINT NOT NULL)").await?;
            }
            sqlx::query("INSERT INTO x208_source_binding.items VALUES(1,?),(2,?)").bind(11+delta).bind(12+delta).execute(&mut up).await?;
            let mut running = Running::start(&config,&feed).await?;
            let baseline = running.wait(&mut down,&feed,0,&[(1,11+delta),(2,12+delta)]).await?;
            let mut tx = up.begin().await?;
            sqlx::query("INSERT INTO x208_source_binding.items VALUES(3,?)").bind(13+delta).execute(&mut *tx).await?;
            sqlx::query("UPDATE x208_source_binding.items SET v=? WHERE id=1").bind(21+delta).execute(&mut *tx).await?;
            tx.execute("DELETE FROM x208_source_binding.items WHERE id=2").await?;
            tx.commit().await?;
            let boundary = tso(&mut pd).await?;
            let checkpoint = running.wait(&mut down,&feed,boundary,&[(1,21+delta),(3,13+delta)]).await?;
            running.stop().await?;
            ensure!(checkpoint > baseline,"worker checkpoint did not advance");
            let mut recovered = Running::start(&config,&feed).await?;
            sqlx::query("UPDATE x208_source_binding.items SET v=? WHERE id=1").bind(22+delta).execute(&mut up).await?;
            let resumed_boundary = tso(&mut pd).await?;
            let resumed = recovered.wait(&mut down,&feed,resumed_boundary,&[(1,22+delta),(3,13+delta)]).await?;
            recovered.stop().await?;
            ensure!(resumed > checkpoint,"recovered worker did not advance");
            println!("NEXTGEN_SOURCE_BINDING keyspace={name} id={id} source_sql={} target_sql={target_port} baseline={baseline} checkpoint={checkpoint} resumed={resumed} snapshot_rows=2 dml=4 sql_keyspace_and_cluster_rejected=true status_keyspace_and_cluster_rejected=true invalid_target_untouched=true scoped_topology_verified=true worker_reopened=true",config.upstream);
        }
        Ok(())
    }.await;
        result.unwrap();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::source::scoped_gc_test::Fixture;
    use serde_json::{json, Value};
    use std::sync::{Arc, Mutex};

    fn configured(name: &str, id: u32, cluster: u64) -> Binding {
        Binding {
            scope: Some(KeyspaceIdentity {
                name: name.into(),
                id,
            }),
            cluster: Some(cluster),
        }
    }
    #[test]
    fn scoped_source_sql_identity_uses_real_codec_name_id_and_cluster_rows() {
        let cases: Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/source-identity-native.json"
        ))
        .unwrap();
        let rows = cases["sql_identity"].as_object().unwrap();
        assert_eq!(rows.len(), 5);
        let user = rows["4000"]["stdout"]
            .as_str()
            .unwrap()
            .lines()
            .collect::<Vec<_>>();
        let cluster = user[1].parse::<u64>().unwrap();
        let binding = configured("keyspace1", 1, cluster);
        for (port, row) in rows {
            let text = row["stdout"].as_str().unwrap().lines().collect::<Vec<_>>();
            let (name, id) = text[0].split_once('\t').unwrap();
            assert_eq!(
                binding.check_values(name, id, text[1]).is_ok(),
                matches!(port.as_str(), "4000" | "4001"),
                "port {port}"
            );
        }
        for (name, id, cluster) in [
            ("keyspace1", "0", cluster.to_string()),
            ("keyspace1", "+1", cluster.to_string()),
            ("", "", cluster.to_string()),
            ("keyspace1", "1", "0".into()),
        ] {
            assert!(binding.check_values(name, id, &cluster).is_err());
        }
        assert!(Binding::default().check_values("", "", "").is_ok());
    }

    struct Http {
        url: String,
        info: Arc<Mutex<Value>>,
        task: tokio::task::JoinHandle<()>,
    }
    impl Drop for Http {
        fn drop(&mut self) {
            self.task.abort();
        }
    }
    async fn http(name: &str) -> Http {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let info = Arc::new(Mutex::new(
            json!({"ddl_id":"node-a","ip":"127.0.0.1","listening_port":4000,"status_port":port,"keyspace":name,"start_timestamp":1}),
        ));
        let current = info.clone();
        let app = axum::Router::new().route(
            "/info",
            axum::routing::get(move || {
                let current = current.clone();
                async move { axum::Json(current.lock().unwrap().clone()) }
            }),
        );
        let task = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        Http {
            url: format!("http://127.0.0.1:{port}"),
            info,
            task,
        }
    }
    async fn pd(fixture: &Fixture, name: &str) -> Pd {
        Pd::connect_keyspace(&fixture.url(), Default::default(), Some(name))
            .await
            .unwrap()
    }

    #[tokio::test]
    async fn scoped_source_status_requires_live_registration_in_selected_metadata_namespace() {
        let fixture = Fixture::new().await;
        let http = http("keyspace1").await;
        let pd = pd(&fixture, "keyspace1").await;
        let key = b"/keyspaces/tidb/1/tidb/server/info/node-a";
        fixture.put_metadata(
            key,
            &serde_json::to_vec(&*http.info.lock().unwrap()).unwrap(),
        );
        let binding = configured("keyspace1", 1, pd.cluster_id);
        binding
            .status(&Default::default(), &http.url, &pd)
            .await
            .unwrap();
        assert_eq!(fixture.metadata_requests(), vec![key.to_vec()]);
    }

    #[tokio::test]
    async fn scoped_source_status_rejects_other_keyspace_and_assumed_system_nodes() {
        let fixture = Fixture::new().await;
        let http = http("keyspace1").await;
        let pd = pd(&fixture, "SYSTEM").await;
        let binding = configured("SYSTEM", 0xfffffe, pd.cluster_id);
        assert!(binding
            .status(&Default::default(), &http.url, &pd)
            .await
            .is_err());
        http.info.lock().unwrap()["keyspace"] = json!("SYSTEM");
        http.info.lock().unwrap()["assumed_keyspace"] = json!("SYSTEM");
        assert!(binding
            .status(&Default::default(), &http.url, &pd)
            .await
            .is_err());
        assert!(fixture.metadata_requests().is_empty());
    }

    #[tokio::test]
    async fn scoped_source_metadata_range_normalizes_only_the_selected_scope() {
        let fixture = Fixture::new().await;
        let pd = pd(&fixture, "keyspace1").await;
        fixture.put_metadata(b"/keyspaces/tidb/1/tidb/server/info/node-a", b"registered");
        let rows = pd
            .metadata_range(b"/tidb/server/info/node-a", false)
            .await
            .unwrap();
        assert_eq!(rows.kvs.len(), 1);
        assert_eq!(rows.kvs[0].key, b"/tidb/server/info/node-a");
        assert_eq!(rows.kvs[0].value, b"registered");
        fixture.override_metadata_key(Some(
            b"/keyspaces/tidb/16777214/tidb/server/info/node-a".to_vec(),
        ));
        assert!(pd
            .metadata_range(b"/tidb/server/info/node-a", false)
            .await
            .is_err());
    }
}
