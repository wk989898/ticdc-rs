use super::*;
use crate::worker::{Config, Control, Worker};
use sqlx::Executor;

struct Running {
    stop: tokio::sync::watch::Sender<bool>,
    task: tokio::task::JoinHandle<Result<()>>,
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
        let (stop, control) = Control::new(config.upstream.clone());
        Ok(Self {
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
                let checkpoint: u64 = sqlx::query_scalar("SELECT ts FROM tidb_cdc.checkpoints WHERE feed=?").bind(feed).fetch_one(&mut *down).await?;
                let done: bool = sqlx::query_scalar("SELECT done FROM tidb_cdc.snapshots WHERE feed=?").bind(feed).fetch_one(&mut *down).await?;
                if done && rows == expected && checkpoint >= ts { return Ok(checkpoint); }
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
