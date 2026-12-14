//! Actual catalog entry, real SQL/PD and the production HTTP dispatcher.
use super::*;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicUsize, Ordering};

#[tokio::test]
#[ignore = "requires disposable TiDB DDL_CATALOG_TEST_TARGET and bootstrapped independent DDL_CATALOG_TEST_PD"]
async fn coordinated_catalog_rename_preserves_sixteen_participants_and_budget() -> Result<()> {
    run_protocol(16, 1, false).await
}

#[tokio::test]
#[ignore = "requires disposable TiDB DDL_CATALOG_TEST_TARGET and bootstrapped independent DDL_CATALOG_TEST_PD"]
async fn coordinated_catalog_rename_with_dml_five_ranges_two_captures() -> Result<()> {
    run_protocol(5, 2, true).await
}

#[tokio::test]
#[ignore = "requires disposable TiDB DDL_CATALOG_TEST_TARGET and bootstrapped independent DDL_CATALOG_TEST_PD"]
async fn coordinated_catalog_rename_with_dml_five_ranges_one_capture() -> Result<()> {
    run_protocol(5, 1, true).await
}

async fn run_protocol(ranges: usize, captures: usize, preceding_dml: bool) -> Result<()> {
    let target = std::env::var("DDL_CATALOG_TEST_TARGET")?;
    let endpoint = std::env::var("DDL_CATALOG_TEST_PD")?;
    let token = uuid::Uuid::new_v4().simple().to_string();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let address = listener.local_addr()?.to_string();
    let (failed, failed_rx) = tokio::sync::watch::channel(false);
    let mut presence = crate::presence::Presence::register(
        &endpoint,
        &format!("catalog-budget-{token}"),
        &address,
        failed,
    )
    .await?;
    ensure!(presence.try_lead().await?, "test owner did not lead");
    let mut listeners = vec![listener];
    let mut extra_presences = Vec::new();
    for _ in 1..captures {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let (failed, _) = tokio::sync::watch::channel(false);
        let extra = crate::presence::Presence::register(
            &endpoint,
            &format!("catalog-budget-{token}"),
            &listener.local_addr()?.to_string(),
            failed,
        )
        .await?;
        extra_presences.push(extra);
        listeners.push(listener);
    }
    let root = presence.authority()?;
    let capture_ids = std::iter::once(root.capture_id.clone())
        .chain(
            extra_presences
                .iter()
                .map(|p| p.registration().capture_id.clone()),
        )
        .collect::<Vec<_>>();
    let visible = root
        .captures()
        .await?
        .into_iter()
        .map(|(id, _)| id)
        .collect::<BTreeSet<_>>();
    ensure!(
        visible == capture_ids.iter().cloned().collect::<BTreeSet<_>>()
            && visible.len() == captures,
        "fixture captures must all register in the same CDC cluster"
    );
    let mut pd = Pd::connect(&endpoint).await?;
    let feed = format!("{}:managed:{token}:catalog-budget", pd.cluster_id);
    let parent = root
        .assign(&feed, b"maintainer".to_vec(), &root.capture_id)
        .await?;
    let ddl = parent
        .assign(
            &crate::dispatcher::slot(&feed),
            b"ddl".to_vec(),
            &root.capture_id,
        )
        .await?;
    let db = format!("catalog_budget_{token}");
    let mut observer = crate::sql_sink::connect(&target).await?;
    worker::metadata(&mut observer).await?;
    let version: String = sqlx::query_scalar("SELECT VERSION()")
        .fetch_one(&mut observer)
        .await?;
    ensure!(
        version.contains("TiDB"),
        "catalog fixture requires TiDB physical identity"
    );
    observer
        .execute(format!("CREATE DATABASE {}", quote(&db)).as_str())
        .await?;
    let fixture: Value =
        serde_json::from_str(include_str!("../../../tests/fixtures/add-column-job.json"))?;
    let mut info = fixture["binlog"]["TableInfo"].clone();
    info["cols"].as_array_mut().unwrap().truncate(2);
    info["name"] = json!({"O":"original","L":"original"});
    let table = Table::from_value(&info, &db, "original")?;
    observer.execute(table.create_sql(0)?.as_str()).await?;
    observer
        .execute(
            format!(
                "INSERT INTO {} VALUES(7,'preserved')",
                table.target_qualified()
            )
            .as_str(),
        )
        .await?;
    let physical:i64=sqlx::query_scalar("SELECT CAST(TIDB_TABLE_ID AS SIGNED) FROM information_schema.tables WHERE table_schema=? AND table_name='original'").bind(&db).fetch_one(&mut observer).await?;
    let mut catalog = Catalog {
        catalog_version: 1,
        table_route: Default::default(),
        filter: Spec {
            rules: vec![format!("{db}.*")],
            case_sensitive: true,
        },
        force_replicate: false,
        next_key: 1,
        tables: vec![],
        views: vec![],
    };
    catalog.add(&table)?;
    let mut job_info = info.clone();
    job_info["id"] = json!(table.id + 1000);
    job_info["name"] = json!({"O":"tidb_ddl_job","L":"tidb_ddl_job"});
    let jobs = Table::from_value(&job_info, "mysql", "tidb_ddl_job")?;
    let (start, end) = table.spans()[0].clone();
    let mut boundaries = vec![start];
    for n in 1_u64..ranges as u64 {
        let mut key = table.prefix.clone();
        key.extend_from_slice(&((n * 1000) ^ (1 << 63)).to_be_bytes());
        boundaries.push(crate::codec::comparable(&key));
    }
    boundaries.push(end);
    ensure!(
        boundaries.windows(2).all(|p| p[0] < p[1]),
        "invalid fixture ranges"
    );
    let replicas = boundaries
        .windows(2)
        .enumerate()
        .map(|(n, p)| crate::source::layout::Replica {
            id: format!("part-{n:02}"),
            capture: capture_ids[n % captures].clone(),
            span: crate::source::Span {
                table_id: table.physical[0],
                start: p[0].clone(),
                end: p[1].clone(),
            },
        })
        .collect::<Vec<_>>();
    let layout = crate::source::layout::Layout {
        physical: table.physical.clone(),
        spans: replicas.clone(),
    };
    layout.validate(&table)?;
    let plan = crate::source::layout::Plan {
        tables: BTreeMap::from([(table.id, layout)]),
        ..Default::default()
    };
    parent
        .assign(
            &crate::source::layout::key(&feed),
            serde_json::to_vec(&plan)?,
            &root.capture_id,
        )
        .await?;
    parent
        .assign(
            &crate::dispatcher::barrier(&feed),
            b"false".to_vec(),
            &root.capture_id,
        )
        .await?;
    let roles = replicas
        .iter()
        .map(|r| {
            let route = crate::span_sink::Route {
                table: table.id,
                replica: r.id.clone(),
                span: r.span.clone(),
                capture: r.capture.clone(),
                layout_revision: 1,
                catalog_revision: 1,
                hint_revision: None,
            };
            format!("{}/span/{}", crate::dispatcher::slot(&feed), route.id())
        })
        .collect::<Vec<_>>();
    let (physical_tso, logical) = pd.tso().await?;
    let checkpoint = (physical_tso as u64) << 18 | logical as u64;
    for (key, schema) in [
        (&feed, serde_json::to_string(&catalog)?),
        (&child(&feed, 1), table.fingerprint.clone()),
    ] {
        sqlx::query("INSERT INTO tidb_cdc.checkpoints VALUES(?,?,?)")
            .bind(key)
            .bind(checkpoint)
            .bind(schema)
            .execute(&mut observer)
            .await?;
    }
    let mut config = Config::from_env()?;
    config.downstream = target.clone();
    config.pd = endpoint.clone();
    config.authority = Some(ddl.clone());
    config.gc_revision = Some(parent.epoch);
    config.span_sinks = true;
    config.mq = None;
    config.snapshot = false;
    let (stopped, stopped_rx) = tokio::sync::watch::channel(false);
    let directory = std::env::temp_dir().join(format!("catalog-protocol-{token}"));
    let requests = Arc::new(AtomicUsize::new(0));
    let mut services = Vec::new();
    let mut servers = Vec::new();
    for (index, listener) in listeners.into_iter().enumerate() {
        let registration = if index == 0 {
            presence.registration()
        } else {
            extra_presences[index - 1].registration()
        };
        let service = crate::dispatcher::Service::new(
            config.clone(),
            registration,
            pd.cluster_id,
            directory.join(index.to_string()),
            stopped_rx.clone(),
            failed_rx.clone(),
        );
        let counted = requests.clone();
        let router = service.clone().router().layer(axum::middleware::from_fn(
            move |request: axum::extract::Request, next: axum::middleware::Next| {
                let counted = counted.clone();
                async move {
                    if request.uri().path().ends_with("/ddl-batch") {
                        counted.fetch_add(1, Ordering::Relaxed);
                    }
                    next.run(request).await
                }
            },
        ));
        let mut shutdown = stopped_rx.clone();
        servers.push(tokio::spawn(async move {
            axum::serve(listener, router)
                .with_graceful_shutdown(async move { crate::presence::fenced(&mut shutdown).await })
                .await
        }));
        services.push(service);
    }
    let (stop, mut control) = Control::new(config.upstream.clone());
    control.configure(&config);
    control.catalog(&catalog)?;
    let mut down = crate::sql_sink::connect(&target).await?;
    crate::configure_session(&mut down).await?;
    crate::sql_session::claim(&mut down, Some(&ddl), &feed, Some(pd.cluster_id)).await?;
    let mut observations = Vec::new();
    let mut samples = Vec::new();
    let mut expected = vec![(7_i64, "preserved".to_string())];
    let mut full_samples = Vec::new();
    let mut dml_samples = Vec::new();
    let mut duplicate_flush_samples = Vec::new();
    for sample in 0_u64..6 {
        let ts = if preceding_dml {
            checkpoint + (sample + 1) * 20
        } else {
            checkpoint + sample + 1
        };
        let full_started = std::time::Instant::now();
        let mut dml_elapsed = 0.0;
        let mut duplicate_elapsed = 0.0;
        let mut pipeline = None;
        let sorter_directory = directory.join(format!("sorter-{sample}"));
        if preceding_dml {
            let prior = if sample == 0 {
                checkpoint
            } else {
                checkpoint + sample * 20
            };
            let mut input = crate::pipeline::Pipeline::new(
                [1],
                prior,
                &feed,
                &sorter_directory,
                config.sorter.clone(),
                Arc::new(crate::sorter::Stats::default()),
            )
            .await?;
            input.store.begin().await?;
            input
                .push(
                    1,
                    crate::cdcpb::event::Row {
                        r#type: crate::cdcpb::event::LogType::Initialized as i32,
                        ..Default::default()
                    },
                )
                .await?;
            let current = catalog.tables[0].table()?;
            for index in 0..ranges {
                let handle = index as u64 * 1000 + sample + 11;
                let value = format!("before-{sample}-{index}");
                let mut key = current.prefix.clone();
                key.extend_from_slice(&(handle ^ (1 << 63)).to_be_bytes());
                let mut bytes = vec![128, 0, 1, 0, 0, 0, 2];
                bytes.extend_from_slice(&(value.len() as u16).to_le_bytes());
                bytes.extend_from_slice(value.as_bytes());
                ensure!(
                    current.decode(&bytes, current.handle(&key)?)?
                        == vec![
                            handle.to_string(),
                            crate::codec::hex_literal(value.as_bytes())
                        ],
                    "invalid DML fixture"
                );
                input
                    .push(
                        1,
                        crate::cdcpb::event::Row {
                            r#type: crate::cdcpb::event::LogType::Committed as i32,
                            op_type: 1,
                            key,
                            value: bytes,
                            start_ts: ts - 3,
                            commit_ts: ts - 2,
                            ..Default::default()
                        },
                    )
                    .await?;
                expected.push((handle as i64, value));
            }
            input.resolve(&[1], ts);
            input.store.finish().await?;
            let mut flush_config = config.clone();
            flush_config.authority = Some(parent.clone());
            let (_stop, mut flush_control) = Control::new(config.upstream.clone());
            flush_control.configure(&flush_config);
            flush_control.catalog(&catalog)?;
            let flush_down = crate::sql_sink::connect(&target).await?;
            let mut worker = Multi {
                config: flush_config,
                filter: catalog.filter.compile()?,
                feed: feed.clone(),
                pd: pd.clone(),
                down: flush_down,
                jobs: jobs.clone(),
                mq: None,
                source_resume: None,
                mq_scheduler: Default::default(),
            };
            observer
                .execute(format!("SELECT 'protocol-dml-start-{db}-{sample}'").as_str())
                .await?;
            let started = std::time::Instant::now();
            worker
                .flush(&catalog, ts - 1, &mut input, &mut flush_control)
                .await?;
            dml_elapsed = started.elapsed().as_secs_f64();
            input.acknowledge(ts - 1).await?;
            let persisted: Vec<u64> = sqlx::query_scalar(
                "SELECT ts FROM tidb_cdc.span_checkpoints WHERE feed=? ORDER BY span",
            )
            .bind(&feed)
            .fetch_all(&mut observer)
            .await?;
            // Multi::flush publishes the root and retires its covered range
            // cursors in the same SQL transaction. The root now owns that prefix.
            ensure!(
                persisted.is_empty(),
                "published root left covered range cursors: {persisted:?}"
            );
            let delivered: Vec<(i64, String)> = sqlx::query_as(&format!(
                "SELECT id,v FROM {} ORDER BY id",
                current.target_qualified()
            ))
            .fetch_all(&mut observer)
            .await?;
            expected.sort_unstable();
            ensure!(delivered == expected, "range rows differ before DDL");
            let child_ts: u64 =
                sqlx::query_scalar("SELECT ts FROM tidb_cdc.checkpoints WHERE feed=?")
                    .bind(child(&feed, 1))
                    .fetch_one(&mut observer)
                    .await?;
            ensure!(child_ts == ts - 1, "table prefix differs before DDL");
            observer
                .execute(format!("SELECT 'protocol-duplicate-start-{db}-{sample}'").as_str())
                .await?;
            let started = std::time::Instant::now();
            worker
                .flush(&catalog, ts - 1, &mut input, &mut flush_control)
                .await?;
            duplicate_elapsed = started.elapsed().as_secs_f64();
            observer
                .execute(format!("SELECT 'protocol-duplicate-end-{db}-{sample}'").as_str())
                .await?;
            let (root_ts, _) = load(&mut observer, &feed).await?;
            ensure!(
                root_ts == ts - 1 && input.checkpoint == ts - 1,
                "DML prefix publication differs"
            );
            worker.down.close().await?;
            if let Some(pool) = flush_control.sql_control.take() {
                pool.close().await?;
            }
            pipeline = Some(input);
        }
        let old = catalog.tables[0].table()?.name;
        let new = if old == "original" {
            "renamed"
        } else {
            "original"
        };
        let mut job = fixture.clone();
        job["id"] = json!(900000 + sample);
        job["type"] = json!(14);
        job["state"] = json!(4);
        job["schema_name"] = json!(db);
        job["table_name"] = json!(old);
        job["table_id"] = json!(table.id);
        job["query"] = json!(format!(
            "RENAME TABLE {}.{} TO {}.{}",
            quote(&db),
            quote(&old),
            quote(&db),
            quote(new)
        ));
        let mut next_info = info.clone();
        next_info["name"] = json!({"O":new,"L":new});
        job["binlog"]["TableInfo"] = next_info;
        job["binlog"]["finished_ts"] = json!(ts);
        let witness = Witness {
            old: format!("budget_old_{token}_{sample}"),
            new: format!("budget_new_{token}_{sample}"),
        };
        observer
            .execute(format!("SELECT 'ddl-protocol-start-{db}-{sample}'").as_str())
            .await?;
        let before = requests.load(Ordering::Relaxed);
        let started = std::time::Instant::now();
        let (after, returned) = Multi::apply_dispatched(
            config.clone(),
            feed.clone(),
            down,
            pd.clone(),
            jobs.clone(),
            &catalog,
            ts,
            job,
            Some(witness),
            false,
            pipeline.as_mut(),
            &mut control,
        )
        .await?;
        let elapsed = started.elapsed().as_secs_f64();
        down = returned;
        observer
            .execute(format!("SELECT 'ddl-protocol-end-{db}-{sample}'").as_str())
            .await?;
        let full_elapsed = full_started.elapsed().as_secs_f64();
        let rpc = requests.load(Ordering::Relaxed) - before;
        ensure!(
            rpc == 2
                * (0..captures)
                    .map(|n| ((ranges + captures - 1 - n) / captures).div_ceil(8))
                    .sum::<usize>(),
            "did not execute both two-cohort DDL phases: {rpc}"
        );
        let (root_ts, saved) = load(&mut observer, &feed).await?;
        ensure!(
            root_ts == ts && serde_json::to_value(&saved)? == serde_json::to_value(&after)?,
            "catalog root differs"
        );
        let rows: Vec<(i64, String)> = sqlx::query_as(&format!(
            "SELECT id,v FROM {}.{} ORDER BY id",
            quote(&db),
            quote(new)
        ))
        .fetch_all(&mut observer)
        .await?;
        expected.sort_unstable();
        ensure!(rows == expected, "rename changed row values");
        let actual:i64=sqlx::query_scalar("SELECT CAST(TIDB_TABLE_ID AS SIGNED) FROM information_schema.tables WHERE table_schema=? AND table_name=?").bind(&db).bind(new).fetch_one(&mut observer).await?;
        ensure!(actual == physical, "rename changed physical identity");
        for name in ["pending_ddl", "span_blocks"] {
            let count: i64 = sqlx::query_scalar(&format!(
                "SELECT COUNT(*) FROM tidb_cdc.{name} WHERE feed=?"
            ))
            .bind(&feed)
            .fetch_one(&mut observer)
            .await?;
            ensure!(count == 0, "DDL left pending rows in {name}");
        }
        let assignments = parent.assignments(&roles).await?;
        let epochs = assignments
            .iter()
            .map(|r| r.as_ref().map(|(_, r)| *r))
            .collect::<Option<BTreeSet<_>>>()
            .context("missing participant assignment")?;
        ensure!(
            epochs.len() == ranges,
            "participants lost independent epochs"
        );
        let prefix = format!("{}/span/", crate::dispatcher::slot(&feed));
        let registered: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM tidb_cdc.worker_connections WHERE LEFT(feed,?)=?",
        )
        .bind(prefix.len() as u64)
        .bind(prefix.as_bytes())
        .fetch_one(&mut observer)
        .await?;
        if !preceding_dml {
            ensure!(registered == 0, "completed participants retained SQL roles");
        } else {
            // A generic preparation borrower may release an idle DML role.
            // Every retained registration must still be one of these ranges;
            // completed DDL control roles may never remain in the pool.
            ensure!(
                registered <= ranges as i64,
                "unbounded idle range registrations"
            );
            let retained: Vec<Vec<u8>> = sqlx::query_scalar(
                "SELECT feed FROM tidb_cdc.worker_connections WHERE LEFT(feed,?)=?",
            )
            .bind(prefix.len() as u64)
            .bind(prefix.as_bytes())
            .fetch_all(&mut observer)
            .await?;
            ensure!(
                retained
                    .iter()
                    .all(|key| roles.iter().any(|role| role.as_bytes() == key)),
                "completed DDL retained a control role"
            );
        }
        if sample != 0 {
            samples.push(elapsed);
            full_samples.push(full_elapsed);
            dml_samples.push(dml_elapsed);
            duplicate_flush_samples.push(duplicate_elapsed);
        }
        observations.push(json!({"sample":sample,"ts":ts,"rpc_batches":rpc,"rows_preserved":true,"physical_identity_preserved":true,"independent_epochs":epochs.len(),"root_exact":true,"pending_cleared":true,"actual_rows":rows.len(),"dml_seconds":dml_elapsed,"duplicate_flush_seconds":duplicate_elapsed,"full_seconds":full_elapsed}));
        if let Some(mut input) = pipeline {
            input.acknowledge(ts).await?;
            drop(input);
            std::fs::remove_dir_all(sorter_directory)?;
        }
        catalog = after;
    }
    crate::sql_session::release(&mut down, &feed).await?;
    down.close().await?;
    stopped.send_replace(true);
    stop.send_replace(true);
    for service in services {
        service.wait_closed().await?;
    }
    for server in servers {
        tokio::time::timeout(Duration::from_secs(10), server).await???;
    }
    let retained: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM tidb_cdc.worker_connections WHERE LEFT(feed,?)=?")
            .bind(format!("{}/span/", crate::dispatcher::slot(&feed)).len() as u64)
            .bind(format!("{}/span/", crate::dispatcher::slot(&feed)).as_bytes())
            .fetch_one(&mut observer)
            .await?;
    ensure!(retained == 0, "capture shutdown left SQL range roles");
    observer
        .execute(format!("DROP DATABASE {}", quote(&db)).as_str())
        .await?;
    observer.close().await?;
    for mut extra in extra_presences {
        extra.close().await;
    }
    presence.close().await;
    if directory.exists() {
        std::fs::remove_dir_all(directory)?;
    }
    println!(
        "CATALOG_PARTICIPANT_BUDGET {}",
        json!({"completed":true,"scope":db,"samples":samples,"cases":observations,"ranges":ranges,"captures":captures,"preceding_dml":preceding_dml,"full_samples":full_samples,"dml_samples":dml_samples,"duplicate_flush_samples":duplicate_flush_samples,"rounds":6,"actual_catalog_entry":true,"actual_http_dispatcher":true,"both_ddl_phases":true})
    );
    Ok(())
}
