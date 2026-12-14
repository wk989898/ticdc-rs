//! Exercise the real pump with committed sorter input and a ready error frame.
use super::*;
use anyhow::{ensure, Context};
use serde_json::{json, Value};
use sqlx::Connection;

const PROBE: &str = "cached DDL pump consumed the next source message";

fn job_row(jobs: &crate::codec::Table, db: &str, id: u64, ts: u64) -> Row {
    let job = json!({"id":id,"type":1,"state":4,"schema_id":id,"schema_name":db,
        "query":format!("CREATE DATABASE `{db}`"),
        "binlog":{"DBInfo":{"id":id,"db_name":{"O":db,"L":db}}}});
    let bytes = serde_json::to_vec(&job).unwrap();
    let mut value = vec![128, 0, 1, 0, 0, 0, 5];
    value.extend_from_slice(&(bytes.len() as u16).to_le_bytes());
    value.extend_from_slice(&bytes);
    let mut key = jobs.prefix.clone();
    key.extend_from_slice(&id.to_be_bytes());
    Row {
        r#type: LogType::Committed as i32,
        op_type: 1,
        start_ts: ts - 1,
        commit_ts: ts,
        key,
        value,
        ..Default::default()
    }
}

#[tokio::test]
#[ignore = "requires disposable CACHED_DDL_PUMP_TEST_TARGET and bootstrapped CACHED_DDL_PUMP_TEST_PD"]
async fn cached_ddl_pump_reads_committed_prefix_before_waiting_for_source() -> anyhow::Result<()> {
    let target = std::env::var("CACHED_DDL_PUMP_TEST_TARGET")?;
    let endpoint = std::env::var("CACHED_DDL_PUMP_TEST_PD")?;
    let (failed, _) = tokio::sync::watch::channel(false);
    let token = uuid::Uuid::new_v4().simple().to_string();
    let mut presence = crate::presence::Presence::register(
        &endpoint,
        &format!("cached-pump-{token}"),
        "127.0.0.1:1",
        failed,
    )
    .await?;
    ensure!(presence.try_lead().await?, "test coordinator did not lead");
    let root = presence.authority().context("missing test owner")?;
    let mut pd = Pd::connect(&endpoint).await?;
    let mut down = crate::sql_sink::connect(&target).await?;
    crate::worker::metadata(&mut down).await?;
    let mut results = Vec::new();
    for incomplete in [false, true] {
        let feed = format!("{}:managed:{token}:cached-{incomplete}", pd.cluster_id);
        let parent = root
            .assign(&feed, b"maintainer".to_vec(), &root.capture_id)
            .await?;
        let (physical, logical) = pd.tso().await?;
        let checkpoint = (physical as u64) << 18 | logical as u64;
        let ddl_ts = checkpoint + 20;
        let complete = checkpoint + 30;
        let wanted = format!("cached_pump_{token}");
        let filter = crate::filter::Spec {
            rules: vec![format!("{wanted}.*")],
            case_sensitive: false,
        };
        let catalog = crate::catalog::Catalog {
            catalog_version: 1,
            filter: filter.clone(),
            force_replicate: false,
            table_route: Default::default(),
            next_key: 1,
            tables: vec![],
            views: vec![],
        };
        sqlx::query("INSERT INTO tidb_cdc.checkpoints(feed,ts,schema_json) VALUES(?,?,?)")
            .bind(&feed)
            .bind(checkpoint)
            .bind(serde_json::to_string(&catalog)?)
            .execute(&mut down)
            .await?;
        crate::sql_session::claim(&mut down, Some(&parent), &feed, Some(pd.cluster_id)).await?;
        let mut schema: Value =
            serde_json::from_str(include_str!("../../../../tests/fixtures/add-column-job.json"))?;
        schema = schema["binlog"]["TableInfo"].clone();
        schema["id"] = json!(100001);
        schema["cols"][1]["name"]["O"] = json!("job_meta");
        schema["cols"][1]["id"] = json!(5);
        let jobs = crate::codec::Table::from_value(&schema, "mysql", "tidb_ddl_job")?;
        let (mut puller, sender, directory) =
            super::with_regions_at(&[1, 2], checkpoint, Some(&feed)).await;
        puller.pd = pd.clone();
        puller.tick = tokio::time::interval_at(
            tokio::time::Instant::now() + Duration::from_secs(3600),
            Duration::from_secs(3600),
        );
        let (start, end) = jobs.spans()[0].clone();
        puller.source_ranges = [
            (
                Span {
                    table_id: jobs.id,
                    start,
                    end,
                },
                1,
            ),
            (
                Span {
                    table_id: 7,
                    start: b"r".to_vec(),
                    end: b"s".to_vec(),
                },
                2,
            ),
        ].into_iter().collect();
        puller.pipeline.store.begin().await?;
        for id in [1, 2] {
            puller
                .pipeline
                .push(
                    id,
                    Row {
                        r#type: LogType::Initialized as i32,
                        ..Default::default()
                    },
                )
                .await?;
        }
        puller
            .pipeline
            .push(
                1,
                job_row(&jobs, "unselected_cached_schema", 11, checkpoint + 12),
            )
            .await?;
        puller
            .pipeline
            .push(1, job_row(&jobs, &wanted, 12, ddl_ts))
            .await?;
        puller.pipeline.resolve(&[1], complete);
        let global = if incomplete {
            checkpoint + 10
        } else {
            complete
        };
        puller.pipeline.resolve(&[2], global);
        puller.pipeline.store.finish().await?;
        sender
            .send(Err(anyhow::anyhow!(PROBE)))
            .await
            .map_err(|_| anyhow::anyhow!("source probe channel closed"))?;
        let mut config = crate::worker::Config::from_env()?;
        config.authority = Some(parent.clone());
        config.gc_revision = None; // No desired or retired table actors in this empty catalog.
        config.pd = endpoint.clone();
        config.downstream = format!(
            "{target}{}worker-count=1",
            if target.contains('?') { '&' } else { '?' }
        );
        config.span_sinks = true;
        config.region_split = None;
        config.mq = None;
        let (_stop, mut control) = crate::worker::Control::new(config.upstream.clone());
        control.configure(&config);
        control.publish_checkpoint(checkpoint);
        let result = crate::span_sink::pump(
            &config,
            &feed,
            &catalog,
            &jobs,
            &filter.compile()?,
            &mut crate::database_names::Names::default(),
            &mut puller,
            &mut down,
            &mut pd,
            &mut control,
        )
        .await;
        let outcome=async {
            if incomplete {
                let error=result.err().context("DDL crossed an incomplete source frontier")?;
                ensure!(error.to_string().contains(PROBE),"wrong partial-frontier outcome: {error:#}");
                ensure!(puller.pipeline.checkpoint==global,"partial frontier was not the only published prefix");
            } else {
                let end=result.context("committed DDL forced an unnecessary source receive")?;
                ensure!(end==Some(complete),"wrong completed source frontier");
                ensure!(puller.pipeline.checkpoint==ddl_ts-1,"root crossed the DDL boundary");
                let pending=puller.receiver.try_recv().context("cached DDL consumed the ready source probe")?;
                ensure!(pending.err().is_some_and(|e|e.to_string().contains(PROBE)),"ready source probe changed");
            }
            let durable:u64=sqlx::query_scalar("SELECT ts FROM tidb_cdc.checkpoints WHERE feed=?").bind(&feed).fetch_one(&mut down).await?;
            ensure!(durable==puller.pipeline.checkpoint && durable<ddl_ts,"durable root crossed unresolved DDL");
            let stamps=puller.pipeline.store.prefix_stamps(durable,complete,&jobs.prefix).await?;
            ensure!(stamps.contains(&ddl_ts),"cached DDL disappeared before catalog application");
            parent.check().await?;
            Ok::<_,anyhow::Error>(json!({"incomplete":incomplete,"durable_checkpoint":durable,"ddl_ts":ddl_ts,"complete_frontier":complete,"global_frontier":global,"ddl_retained":true,"fresh_parent_valid":true}))
        }.await;
        if let Some(pool) = control.sql_control.take() {
            pool.close().await?;
        }
        crate::sql_session::release(&mut down, &feed).await?;
        drop(puller);
        drop(sender);
        std::fs::remove_dir_all(directory)?;
        results.push(outcome?);
    }
    down.close().await?;
    presence.close().await;
    println!(
        "CACHED_DDL_PUMP_RESULT {}",
        json!({"completed":true,"complete_prefix_returns_before_source_receive":true,"root_checkpoint_stops_before_ddl":true,"partial_source_frontier_blocks_publication":true,"cases":results})
    );
    Ok(())
}
