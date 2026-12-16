use super::*;
use sha2::Digest;
use sqlx::Executor;

async fn headers_for(
    config: &Config,
    feed: &str,
    catalog: &Catalog,
    jobs: &Table,
    ts: u64,
    routes: &[crate::span_sink::Route],
    control: &Control,
) -> Result<Vec<Header>> {
    let mut headers = Vec::new();
    for route in routes {
        let operation = Operation::Span {
            route: route.clone(),
            memory: 4096,
            block: None,
        };
        let (assigned, _) = assign(
            config,
            feed,
            route.table,
            &operation,
            control.replicating_ts,
            &control.table_replicating_ts,
            control.recovery.clone(),
        )
        .await?;
        headers.push(Header {
            ordered_digest: None,
            feed: feed.into(),
            revision: assigned.epoch,
            checkpoint: ts - 1,
            after: Some(ts - 1),
            ts,
            catalog: catalog.clone().into(),
            jobs: serde_json::from_str(&jobs.fingerprint)?,
            operation,
        });
    }
    Ok(headers)
}

fn clone_headers(headers: &[Header]) -> Result<Vec<Header>> {
    Ok(serde_json::from_slice(&serde_json::to_vec(headers)?)?)
}

#[tokio::test]
#[ignore = "requires disposable real DML_PREP_TEST_PD/TARGET"]
async fn concurrent_dml_preparation_budget_and_real_delivery() -> Result<()> {
    let commits = match std::env::var("DML_PREP_TEST_COMMITS").as_deref() {
        Ok("2") => 2,
        Ok("1") | Err(_) => 1,
        Ok(_) => anyhow::bail!("DML_PREP_TEST_COMMITS must be 1 or 2"),
    };
    use std::sync::atomic::Ordering;
    let target = std::env::var("DML_PREP_TEST_TARGET")?;
    let scope = format!("dml_prepare_{}", uuid::Uuid::new_v4().simple());
    let endpoint = std::env::var("DML_PREP_TEST_PD")?;
    let (failed, failed_rx) = watch::channel(false);
    let mut presence = crate::presence::Presence::register(
        &endpoint,
        &format!("ddl-metadata-{}", uuid::Uuid::new_v4().simple()),
        "127.0.0.1:1",
        failed.clone(),
    )
    .await?;
    ensure!(presence.try_lead().await?, "test coordinator did not lead");
    let root = presence.authority().context("missing metadata owner")?;
    let source = crate::source::Pd::connect(&endpoint).await?.cluster_id;
    let feed = format!(
        "{source}:managed:{}:metadata",
        uuid::Uuid::new_v4().simple()
    );
    let parent = root
        .assign(&feed, b"maintainer".to_vec(), &root.capture_id)
        .await?;
    let fixture: Value =
        serde_json::from_str(include_str!("../../../tests/fixtures/preflight-catalog.json"))?;
    let table = Table::from_value(&fixture["tables"][0], &scope, "metadata")?;
    let schema: Value = serde_json::from_str(&table.fingerprint)?;
    let catalog: Catalog = serde_json::from_value(json!({"catalog_version":1,
        "filter":{"rules":["*.*"],"case_sensitive":false},"next_key":2,
        "tables":[{"key":1,"schema":schema}]}))?;
    let mut job_schema = fixture["tables"][0].clone();
    job_schema["id"] = json!(table.id + 1000);
    let jobs = Table::from_value(&job_schema, "mysql", "tidb_ddl_job")?;
    let mut bounds = table.spans()[0].clone();
    let mut boundaries = vec![bounds.0.clone()];
    for n in 1_u64..8 {
        let mut key = table.prefix.clone();
        key.extend_from_slice(&((n * 1000) ^ (1 << 63)).to_be_bytes());
        boundaries.push(crate::codec::comparable(&key));
    }
    boundaries.push(std::mem::take(&mut bounds.1));
    ensure!(
        boundaries.windows(2).all(|pair| pair[0] < pair[1]),
        "invalid test ranges"
    );
    let mut plan = crate::source::layout::Plan::default();
    let replicas = boundaries
        .windows(2)
        .enumerate()
        .map(|(n, pair)| crate::source::layout::Replica {
            id: format!("part-{n}"),
            capture: root.capture_id.clone(),
            span: crate::source::Span {
                table_id: table.physical[0],
                start: pair[0].clone(),
                end: pair[1].clone(),
            },
        })
        .collect::<Vec<_>>();
    let layout = crate::source::layout::Layout {
        physical: table.physical.clone(),
        spans: replicas.clone(),
    };
    layout.validate(&table)?;
    plan.tables.insert(table.id, layout);
    let layout_key = crate::source::layout::key(&feed);
    let layout_bytes = serde_json::to_vec(&plan)?;
    let layout_revision = parent
        .assign(&layout_key, layout_bytes.clone(), &root.capture_id)
        .await?
        .epoch;
    let catalog_key = crate::span_sink::catalog_key(&feed);
    let catalog_bytes = serde_json::to_vec(&catalog)?;
    let catalog_revision = parent
        .assign(
            &catalog_key,
            sha2::Sha256::digest(catalog_bytes).to_vec(),
            &root.capture_id,
        )
        .await?
        .epoch;
    parent
        .assign(&barrier(&feed), b"false".to_vec(), &root.capture_id)
        .await?;
    let routes = replicas
        .into_iter()
        .map(|replica| crate::span_sink::Route {
            table: table.id,
            replica: replica.id,
            span: replica.span,
            capture: replica.capture,
            layout_revision,
            catalog_revision,
            hint_revision: None,
        })
        .collect::<Vec<_>>();
    let mut config = Config::from_env()?;
    config.authority = Some(parent.clone());
    config.gc_revision = Some(parent.epoch);
    config.pd = endpoint;
    config.downstream = target.clone();
    config.span_sinks = true;
    config.mq = None;
    let (stop, mut control) = Control::new(config.upstream.clone());
    control.configure(&config);
    let (stopped, stopped_rx) = watch::channel(false);
    let directory =
        std::env::temp_dir().join(format!("ddl-metadata-{}", uuid::Uuid::new_v4().simple()));
    let service = Service::new(
        config.clone(),
        root.clone(),
        source,
        directory,
        stopped_rx,
        failed_rx,
    );
    let ts = 200;
    let mut headers = headers_for(&config, &feed, &catalog, &jobs, ts, &routes, &control).await?;
    for header in &mut headers {
        header.checkpoint = 100;
        header.after = Some(100);
    }
    let epochs = headers.iter().map(|h| h.revision).collect::<BTreeSet<_>>();
    ensure!(epochs.len() == 8, "DML metadata lost distinct epochs");
    let mut baseline_samples = Vec::new();
    let mut cohort_samples = Vec::new();
    // Each sample contains 25 groups of the same eight live work records.
    // The serial loop is between groups; all eight individual calls run concurrently.
    for sample in 0..6 {
        let order = if sample % 2 == 0 {
            [false, true]
        } else {
            [true, false]
        };
        for cohort in order {
            let started = std::time::Instant::now();
            for _ in 0..25 {
                let members = if cohort {
                    service
                        .prepare_span_cohort(clone_headers(&headers)?)
                        .await
                        .context("prepare DML cohort")?
                } else {
                    let mut tasks = tokio::task::JoinSet::new();
                    for header in clone_headers(&headers)? {
                        let service = service.clone();
                        tasks.spawn(async move {
                            service.prepare(header).await.context("prepare DML member")
                        });
                    }
                    let mut members = Vec::new();
                    while let Some(result) = tasks.join_next().await {
                        members.push(result??);
                    }
                    members
                };
                ensure!(
                    members.iter().map(|m| m.revision).collect::<BTreeSet<_>>() == epochs,
                    "DML prepare changed independent assignments"
                );
            }
            let elapsed = started.elapsed().as_secs_f64();
            if sample != 0 {
                if cohort {
                    cohort_samples.push(elapsed);
                } else {
                    baseline_samples.push(elapsed);
                }
            }
        }
    }
    let mut observer = crate::sql_sink::connect(&target).await?;
    crate::worker::metadata(&mut observer).await?;
    observer
        .execute(format!("CREATE DATABASE {}", crate::codec::quote(&scope)).as_str())
        .await?;
    observer.execute(table.create_sql(0)?.as_str()).await?;
    sqlx::query("INSERT INTO tidb_cdc.checkpoints(feed,ts,schema_json) VALUES(?,100,?)")
        .bind(&feed)
        .bind(serde_json::to_string(&catalog)?)
        .execute(&mut observer)
        .await?;
    let mut full_samples = Vec::new();
    let mut expected = Vec::<i64>::new();
    let mut duplicate_body = None;
    let mut expected_raw_bytes = 0;
    crate::sql_writer::RANGE_SIZE_SCANS.store(0, Ordering::Relaxed);
    crate::sql_transport::RANGE_RAW_BYTES.store(0, Ordering::Relaxed);
    for sample in 0_u64..6 {
        let end = ts + (sample + 1) * commits - 1;
        let mut tasks = tokio::task::JoinSet::new();
        let started = std::time::Instant::now();
        for (index, mut header) in clone_headers(&headers)?.into_iter().enumerate() {
            header.ts = end;
            let mut rows = Vec::new();
            for ordinal in 0..commits {
                let handle = index as u64 * 1000 + sample * commits + ordinal + 1;
                expected.push(handle as i64);
                let mut key = table.prefix.clone();
                key.extend_from_slice(&(handle ^ (1 << 63)).to_be_bytes());
                let commit_ts = end - (commits - ordinal - 1);
                let row = crate::cdcpb::event::Row {
                    key,
                    value: vec![128, 0, 0, 0, 0, 0],
                    start_ts: commit_ts - 1,
                    commit_ts,
                    r#type: crate::cdcpb::event::LogType::Committed as i32,
                    op_type: 1,
                    ..Default::default()
                };
                ensure!(
                    table.decode(&row.value, table.handle(&row.key)?)? == vec![handle.to_string()],
                    "bad fixture row"
                );
                expected_raw_bytes += 40 + row.key.len() as u64 + row.value.len() as u64;
                rows.push(row);
            }
            let entries = crate::cdcpb::event::Entries { entries: rows }.encode_to_vec();
            let mut bytes = Vec::new();
            for frame in [serde_json::to_vec(&header)?, entries, Vec::new()] {
                bytes.extend_from_slice(&(frame.len() as u32).to_be_bytes());
                bytes.extend(frame);
            }
            if sample == 5 && index == 0 {
                duplicate_body = Some(bytes.clone());
            }
            let service = service.clone();
            tasks.spawn(async move {
                service
                    .apply(Body::from(bytes))
                    .await
                    .context("apply nonempty DML")
            });
        }
        let mut received = BTreeSet::new();
        while let Some(result) = tasks.join_next().await {
            let value = result??;
            ensure!(
                value["checkpoint"] == end
                    && value["rows"] == commits
                    && value["bytes"].as_u64().is_some_and(|n| n > 0),
                "wrong nonempty DML acknowledgement"
            );
            received.insert(value["revision"].as_u64().context("missing DML revision")?);
        }
        let elapsed = started.elapsed().as_secs_f64();
        ensure!(received == epochs, "DML acknowledgements changed epochs");
        if sample != 0 {
            full_samples.push(elapsed);
        }
        let actual: Vec<i64> = sqlx::query_scalar(&format!(
            "SELECT id FROM {} ORDER BY id",
            table.target_qualified()
        ))
        .fetch_all(&mut observer)
        .await?;
        expected.sort_unstable();
        ensure!(actual == expected, "actual DML row values differ");
        let spans: Vec<u64> = sqlx::query_scalar(
            "SELECT ts FROM tidb_cdc.span_checkpoints WHERE feed=? ORDER BY span",
        )
        .bind(&feed)
        .fetch_all(&mut observer)
        .await?;
        ensure!(spans == vec![end; 8], "DML span progress differs");
        let checkpoint: u64 =
            sqlx::query_scalar("SELECT ts FROM tidb_cdc.checkpoints WHERE feed=?")
                .bind(&feed)
                .fetch_one(&mut observer)
                .await?;
        ensure!(
            checkpoint == 100,
            "range delivery advanced global checkpoint"
        );
    }
    let sizing_scans = crate::sql_writer::RANGE_SIZE_SCANS.load(Ordering::Relaxed);
    let raw_bytes = crate::sql_transport::RANGE_RAW_BYTES.load(Ordering::Relaxed);
    ensure!(
        raw_bytes == expected_raw_bytes,
        "incorrect raw range bytes: {raw_bytes} instead of {expected_raw_bytes}"
    );
    let duplicate_point = "ticdc-rs/sql/MySQLDuplicateEntryError";
    crate::failpoints::enable(duplicate_point, "1*return(true)").await?;
    let replayed = service
        .apply(Body::from(duplicate_body.context("missing replay body")?))
        .await;
    let injection_preserved = crate::failpoints::active(duplicate_point).await;
    crate::failpoints::disable(duplicate_point).await?;
    let replayed = replayed?;
    ensure!(
        replayed["checkpoint"] == ts + 6 * commits - 1 && injection_preserved,
        "acknowledged span replay consumed a DML injection"
    );
    let replay_rows: Vec<i64> = sqlx::query_scalar(&format!(
        "SELECT id FROM {} ORDER BY id",
        table.target_qualified()
    ))
    .fetch_all(&mut observer)
    .await?;
    ensure!(
        replay_rows == expected,
        "span replay changed committed rows"
    );
    let members = service
        .prepare_span_cohort(clone_headers(&headers)?)
        .await
        .context("prepare DML cohort")?;
    let changed_role = members[1].role.clone();
    parent
        .assign(
            &changed_role,
            b"{\"replaced\":true}".to_vec(),
            &root.capture_id,
        )
        .await?;
    members[0].authority.check().await?;
    ensure!(
        members[1].authority.check().await.is_err(),
        "stale DML sibling admitted"
    );
    ensure!(
        service
            .prepare_span_cohort(clone_headers(&headers)?)
            .await
            .is_err(),
        "cohort reused stale observations"
    );
    service.prepare(clone_headers(&headers)?.remove(0)).await?;
    let scope_for_output = scope.clone();
    observer
        .execute(format!("DROP DATABASE {}", crate::codec::quote(&scope)).as_str())
        .await?;
    observer.close().await?;
    stopped.send_replace(true);
    stop.send_replace(true);
    service.wait_closed().await?;
    presence.close().await;
    println!(
        "DML_PREP_BUDGET {}",
        json!({"completed":true,"members":8,"measured_samples":5,
        "groups_per_metadata_sample":25,"concurrent_prepare_seconds":baseline_samples,
        "cohort_prepare_seconds":cohort_samples,"full_nonempty_group_seconds":full_samples,
        "real_rows":expected.len(),"commits_per_request":commits,"standalone_sizing_scans":sizing_scans,
        "raw_range_bytes":raw_bytes,"rows_exact":true,"acknowledged_replay_preserved_injection":true,"range_checkpoints_exact":true,"global_checkpoint_unchanged":true,
        "independent_epochs":true,"stale_sibling_rejected":true,"healthy_sibling_live":true,"scope":scope_for_output,
        "measurement_scope":"Fresh real etcd preparation in eight concurrent individual requests versus existing cohort helper; full baseline uses the real Service::apply with controlled committed rows and real SQL/PD. No candidate DML wire path or TiKV network producer."})
    );
    Ok(())
}
