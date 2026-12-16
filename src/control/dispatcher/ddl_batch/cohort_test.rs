use super::*;
use sha2::Digest;

async fn legacy_headers(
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
            block: Some(true),
        };
        let (assigned, _) = assign(
            config,
            feed,
            route.table,
            &operation,
            control.replicating_ts,
            &control.table_replicating_ts,
            control
                .recovery
                .for_ddl_participant(route.table, &route.replica, &route.span, ts)?,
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
#[ignore = "requires disposable real DDL_METADATA_TEST_PD"]
async fn bounded_ddl_metadata_keeps_independent_live_authorities() -> Result<()> {
    let endpoint = std::env::var("DDL_METADATA_TEST_PD")?;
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
    let ddl = parent
        .assign(&slot(&feed), b"ddl".to_vec(), &root.capture_id)
        .await?;
    let fixture: Value =
        serde_json::from_str(include_str!("../../../../tests/fixtures/preflight-catalog.json"))?;
    let table = Table::from_value(&fixture["tables"][0], "test", "metadata")?;
    let schema: Value = serde_json::from_str(&table.fingerprint)?;
    let catalog: Catalog = serde_json::from_value(json!({"catalog_version":1,
        "filter":{"rules":["*.*"],"case_sensitive":false},"next_key":2,
        "tables":[{"key":1,"schema":schema}]}))?;
    let mut job_schema = fixture["tables"][0].clone();
    job_schema["id"] = json!(table.id + 1000);
    let jobs = Table::from_value(&job_schema, "mysql", "tidb_ddl_job")?;
    let mut bounds = table.spans()[0].clone();
    let mut boundaries = vec![bounds.0.clone()];
    for n in 1..8 {
        let mut key = bounds.0.clone();
        key.push(n);
        boundaries.push(key);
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
    let mut routes = replicas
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
    config.authority = Some(ddl);
    config.gc_revision = Some(parent.epoch);
    config.pd = endpoint;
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
    let ts = 100;
    let (headers, _, _) = assign_headers(
        &config,
        &feed,
        &catalog,
        &jobs,
        ts,
        routes.clone(),
        true,
        &control,
    )
    .await?;
    let epochs = headers.iter().map(|h| h.revision).collect::<Vec<_>>();
    ensure!(
        epochs.iter().collect::<BTreeSet<_>>().len() == 8,
        "batch changed legacy acknowledgement uniqueness"
    );
    let members = service
        .prepare_span_cohort(clone_headers(&headers)?)
        .await?;
    for (member, header) in members.iter().zip(&headers) {
        ensure!(
            member.revision == header.revision
                && member.work.parent == parent.epoch
                && member.work.parent_dispatcher == config.authority.as_ref().map(|a| a.epoch),
            "wrong nested authority"
        );
        member.authority.check().await?;
    }
    let mut baseline_samples = Vec::new();
    let mut candidate_samples = Vec::new();
    for _ in 0..5 {
        let start = std::time::Instant::now();
        let baseline =
            legacy_headers(&config, &feed, &catalog, &jobs, ts, &routes, &control).await?;
        ensure!(
            baseline.iter().map(|h| h.revision).collect::<Vec<_>>() == epochs,
            "legacy warm assignment changed"
        );
        for header in baseline {
            service.prepare(header).await?;
        }
        baseline_samples.push(start.elapsed().as_secs_f64());
        let start = std::time::Instant::now();
        let (next, _, _) = assign_headers(
            &config,
            &feed,
            &catalog,
            &jobs,
            ts,
            routes.clone(),
            true,
            &control,
        )
        .await?;
        ensure!(
            next.iter().map(|h| h.revision).collect::<Vec<_>>() == epochs,
            "cohort lost idempotence"
        );
        service.prepare_span_cohort(next).await?;
        candidate_samples.push(start.elapsed().as_secs_f64());
    }
    let duplicate = vec![
        clone_headers(&headers)?.remove(0),
        clone_headers(&headers)?.remove(0),
    ];
    ensure!(
        service.prepare_span_cohort(duplicate).await.is_err(),
        "duplicate role admitted"
    );
    for field in ["feed", "catalog", "jobs", "operation"] {
        let mut changed = serde_json::to_value(&headers)?;
        match field {
            "feed" => changed[7][field] = json!("foreign:managed:c:f"),
            "catalog" => changed[7][field]["filter"]["rules"] = json!(["other.*"]),
            "jobs" => changed[7][field] = json!({}),
            _ => changed[7][field]["memory"] = json!(8192),
        }
        ensure!(
            service
                .prepare_span_cohort(serde_json::from_value(changed)?)
                .await
                .is_err(),
            "changed {field} admitted"
        );
    }
    let foreign_role = members[1].role.clone();
    parent
        .assign(
            &foreign_role,
            b"{\"guard\":true}".to_vec(),
            &root.capture_id,
        )
        .await?;
    members[0].authority.check().await?;
    ensure!(
        members[1].authority.check().await.is_err(),
        "changed sibling still admitted"
    );
    let (fresh, _, _) = assign_headers(
        &config,
        &feed,
        &catalog,
        &jobs,
        ts,
        routes.clone(),
        true,
        &control,
    )
    .await?;
    service.prepare_span_cohort(clone_headers(&fresh)?).await?;
    let new_layout = parent
        .assign(&layout_key, layout_bytes, &root.capture_id)
        .await?
        .epoch;
    ensure!(
        service
            .prepare_span_cohort(clone_headers(&fresh)?)
            .await
            .is_err(),
        "stale layout admitted"
    );
    let error = assign_headers(
        &config,
        &feed,
        &catalog,
        &jobs,
        ts,
        routes.clone(),
        true,
        &control,
    )
    .await
    .err()
    .context("stale layout sender admitted")?;
    ensure!(
        error.is::<crate::source::remote::Reconfigure>(),
        "stale routing changed its retry class: {error:#}"
    );
    for route in &mut routes {
        route.layout_revision = new_layout;
    }
    let (fresh, _, _) = assign_headers(
        &config,
        &feed,
        &catalog,
        &jobs,
        ts,
        routes.clone(),
        true,
        &control,
    )
    .await?;
    service.prepare_span_cohort(clone_headers(&fresh)?).await?;
    parent
        .assign(&barrier(&feed), b"true".to_vec(), &root.capture_id)
        .await?;
    ensure!(
        service
            .prepare_span_cohort(clone_headers(&fresh)?)
            .await
            .is_err(),
        "closed barrier admitted"
    );
    let error = assign_headers(
        &config,
        &feed,
        &catalog,
        &jobs,
        ts,
        routes.clone(),
        true,
        &control,
    )
    .await
    .err()
    .context("closed barrier sender admitted")?;
    ensure!(
        error.is::<crate::source::remote::Reconfigure>(),
        "closed barrier changed retry class"
    );
    parent
        .assign(&barrier(&feed), b"false".to_vec(), &root.capture_id)
        .await?;
    let (fresh, _, _) = assign_headers(
        &config,
        &feed,
        &catalog,
        &jobs,
        ts,
        routes.clone(),
        true,
        &control,
    )
    .await?;
    let mut current = service.prepare_span_cohort(clone_headers(&fresh)?).await?;
    // Reproduce the observed Remove-after-assignment ordering from
    // random_drop_message: the physical birth is gone, but its delivery
    // assignment remains byte-identical and would otherwise be reused.
    let retired_role = current[0].role.clone();
    let retired_revision = current[0].revision;
    let old_delivery = current[0].authority.clone();
    let sibling_role = current[1].role.clone();
    let sibling_revision = current[1].revision;
    service
        .span_actors
        .lock()
        .unwrap()
        .retired
        .insert(retired_role.clone(), retired_revision);
    let error = service.create_spans(&mut current).await.unwrap_err();
    assert!(error.is::<crate::presence::AssignmentChanged>());
    assert!(parent.assignment(&retired_role).await?.is_none());
    assert_eq!(
        parent.assignment(&sibling_role).await?.unwrap().1,
        sibling_revision
    );
    current[1].authority.check().await?;
    parent.check().await?;
    root.check().await?;
    let (fresh, _, _) =
        assign_headers(&config, &feed, &catalog, &jobs, ts, routes, true, &control).await?;
    let current = service.prepare_span_cohort(clone_headers(&fresh)?).await?;
    assert!(current[0].revision > retired_revision);
    assert_eq!(current[1].revision, sibling_revision);
    assert!(old_delivery
        .invalidate_bound_assignment(&retired_role, retired_revision)
        .await
        .is_err());
    assert!(current[0]
        .authority
        .invalidate_bound_assignment(&sibling_role, current[0].revision)
        .await
        .is_err());
    current[0].authority.check().await?;
    current[1].authority.check().await?;
    assert_eq!(
        parent.assignment(&retired_role).await?.unwrap().1,
        current[0].revision
    );
    parent
        .assign(&slot(&feed), b"replacement-ddl".to_vec(), &root.capture_id)
        .await?;
    ensure!(
        service.prepare_span_cohort(fresh).await.is_err(),
        "old DDL parent admitted"
    );
    ensure!(
        current[0].authority.check().await.is_err(),
        "old child survived parent replacement"
    );
    stopped.send_replace(true);
    stop.send_replace(true);
    service.wait_closed().await?;
    presence.close().await;
    baseline_samples.sort_by(f64::total_cmp);
    candidate_samples.sort_by(f64::total_cmp);
    println!(
        "DDL_METADATA_RESULT {}",
        json!({"completed":true,"members":8,"samples":5,
        "baseline_seconds":baseline_samples,"candidate_seconds":candidate_samples,
        "legacy_distinct_epochs_preserved":true,"idempotence_preserved":true,
        "independent_sibling_fences":true,"retired_assignment_reallocated":true,"stale_retirement_cannot_delete_replacement":true,"stale_layout_rejected":true,
        "routing_retry_class_preserved":true,"closed_barrier_rejected":true,"old_parent_rejected":true,
        "scope":"Real etcd metadata admission only; no SQL delivery or general throughput claim"})
    );
    Ok(())
}
