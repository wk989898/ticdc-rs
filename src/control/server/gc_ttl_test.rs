use super::*;

// A GC worker tick can stop at an older service's point. Check the result
// of the tick, not just whether PD accepted the request.
async fn advance_gc_worker(
    client: &mut crate::pdpb::pd_client::PdClient<tonic::transport::Channel>,
    cluster_id: u64,
    target: u64,
) -> u64 {
    let response = client
        .update_service_gc_safe_point(crate::pdpb::UpdateServiceGcSafePointRequest {
            header: Some(crate::pdpb::RequestHeader { cluster_id }),
            service_id: b"gc_worker".to_vec(),
            ttl: i64::MAX,
            safe_point: target,
        })
        .await
        .unwrap()
        .into_inner();
    let header = response.header.unwrap();
    assert!(header.error.is_none(), "{header:?}");
    assert_eq!(header.cluster_id, cluster_id);
    response.min_safe_point
}

#[tokio::test]
#[ignore = "requires BLACKHOLE_TEST_PD pointing to an owned Classic PD/etcd"]
async fn queued_gc_errors_do_not_block_a_healthy_feeds_native_lease_renewal() {
    tokio::time::timeout(Duration::from_secs(60), async {
        let endpoint = std::env::var("BLACKHOLE_TEST_PD").unwrap();
        let mut pd = Pd::connect(&endpoint).await.unwrap();
        let now = pd.tso().await.unwrap().0 as u64;
        let old = ((now - 120_000) << 18) + 1;
        let recent = (now << 18) + 1;
        let tag = format!("gc-queue-{}", uuid::Uuid::new_v4());
        let (fatal, _) = watch::channel(false);
        let mut presence = crate::presence::Presence::register(&endpoint, &tag, "127.0.0.1:1", fatal).await.unwrap();
        assert!(presence.try_lead().await.unwrap());
        let authority = presence.authority().unwrap();
        let (mut manager, _) = super::tests::manager();
        manager.base.pd = endpoint.clone();
        manager.base.gc_ttl = 60;
        manager.base.authority = Some(authority.clone());
        manager.manifest.binding.cluster_id = pd.cluster_id;
        manager.manifest.binding.cdc_cluster_id = tag;
        manager.shared = Some(authority.checkpoint_store("gc-error-queue-manifest"));
        let mut next = manager.manifest.clone();
        next.feeds.insert("ttl".into(), stopped(old));
        let mut healthy = stopped(recent);
        healthy.id = "healthy".into();
        next.feeds.insert("healthy".into(), healthy);
        manager.persist(next).await.unwrap();
        let channel = tonic::transport::Endpoint::from_shared(endpoint.clone()).unwrap().connect().await.unwrap();
        let mut client = crate::pdpb::pd_client::PdClient::new(channel);
        assert_eq!(advance_gc_worker(&mut client, pd.cluster_id, old - 1).await, old - 1);
        let state = GcState { manifest: manager.manifest.clone(), revision: Some(manager.shared.as_ref().unwrap().revision()) };
        let (_updates, updates) = watch::channel(Some(state));
        let (reports, mut blocked_controller) = tokio::sync::mpsc::channel(1);
        let tick = "ticdc-rs/coordinator/InjectUpdateGCTickerInterval";
        crate::failpoints::enable(tick, "return(1)").await.unwrap();
        let task = tokio::spawn(renew_paused_gc(manager.base.clone(), updates, reports));
        let (_, first) = tokio::time::timeout(Duration::from_secs(10), blocked_controller.recv()).await.unwrap().unwrap();
        assert_eq!(first.len(), 1);
        assert_eq!(first[0].0, "ttl");
        assert_eq!(running_error_code(&first[0].1), "CDC:ErrGCTTLExceeded");
        let key = manager.key("healthy");
        let expiry = |records: &Value| records["service_gc_safe_points"].as_array().unwrap().iter()
            .find(|record| record["service_id"].as_str().unwrap().contains(&key))
            .unwrap()["expired_at"].as_i64().unwrap();
        let initial = expiry(&points(&endpoint).await);
        // Default builds ignore the failpoint and renew private leases every
        // ten seconds. Observe a renewal *after* the queue is already full.
        let mut expiry_when_full = None;
        let until = tokio::time::Instant::now() + Duration::from_secs(35);
        loop {
            let latest = expiry(&points(&endpoint).await);
            if !blocked_controller.is_empty() {
                let queued = *expiry_when_full.get_or_insert(latest);
                if latest > queued && latest >= initial + 4 { break; }
            }
            assert!(!task.is_finished());
            assert!(tokio::time::Instant::now() < until,
                "healthy feed GC renewal stalled behind queued errors: initial_expiry={initial} latest_expiry={latest} queued={}", blocked_controller.len());
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
        assert_eq!(blocked_controller.len(), 1);
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
        crate::failpoints::disable(tick).await.unwrap();
        for id in ["ttl", "healthy"] {
            manager.feed_pd(id).await.unwrap().release(&manager.key(id)).await.unwrap();
        }
        let mut empty = manager.manifest.clone();
        empty.feeds.clear();
        manager.persist(empty).await.unwrap();
        let empty = GcState { manifest: manager.manifest.clone(), revision: Some(manager.shared.as_ref().unwrap().revision()) };
        gc::Publisher::default().round(&manager.base, &empty, true, Duration::from_secs(60)).await;
        let directory = manager.directory.clone();
        drop(manager);
        fs::remove_dir_all(directory).unwrap();
        presence.close().await;
        println!("NATIVE_GC_ERROR_QUEUE_RENEWAL_COMPLETE queued=1 healthy_native_lease_keeps_renewing=true");
    }).await.unwrap();
}

fn stopped(checkpoint: u64) -> Entry {
    serde_json::from_value(json!({"id":"ttl","table":"test.items","snapshot":false,
        "start_ts":checkpoint,"resume":{"token":"test","ts":checkpoint,"schema":null},
        "batch_size":8,"state":"stopped","error":null}))
    .unwrap()
}

#[test]
fn gc_failed_feeds_stop_protection_but_other_failures_keep_it() {
    let mut entry = stopped(100);
    assert!(entry.needs_gc());
    for code in [
        "CDC:ErrGCTTLExceeded",
        "CDC:ErrSnapshotLostByGC",
        "CDC:ErrStartTsBeforeGC",
    ] {
        entry.state = "failed".into();
        entry.last_error = Some(RunningError {
            time: String::new(),
            addr: String::new(),
            code: code.into(),
            message: String::new(),
        });
        assert!(!entry.needs_gc());
    }
    entry.last_error.as_mut().unwrap().code = "CDC:ErrRustWorkerFailed".into();
    assert!(entry.needs_gc());
    entry.state = "finished".into();
    assert!(!entry.needs_gc());
    entry.state = "removing".into();
    assert!(!entry.needs_gc());
}

async fn points(endpoint: &str) -> Value {
    reqwest::Client::new()
        .get(format!("{endpoint}/pd/api/v1/gc/safepoint"))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap()
}

#[tokio::test]
#[ignore = "requires BLACKHOLE_TEST_PD pointing to an owned Classic PD/etcd"]
async fn gc_ttl_reaches_native_leases_fails_stale_feed_and_releases_protection() {
    tokio::time::timeout(Duration::from_secs(60), async {
        let endpoint = std::env::var("BLACKHOLE_TEST_PD").unwrap();
        let mut pd = Pd::connect(&endpoint).await.unwrap();
        let now = pd.tso().await.unwrap().0;
        let checkpoint = ((now as u64 - 120_000) << 18) + 1;
        let tag = format!("gc-ttl-{}", uuid::Uuid::new_v4());
        let (fatal, _) = watch::channel(false);
        let mut presence = crate::presence::Presence::register(&endpoint, &tag, "127.0.0.1:1", fatal).await.unwrap();
        assert!(presence.try_lead().await.unwrap());
        let authority = presence.authority().unwrap();
        let (mut manager, _) = super::tests::manager();
        manager.base.pd = endpoint.clone();
        manager.base.gc_ttl = 60;
        manager.base.authority = Some(authority.clone());
        manager.manifest.binding.cluster_id = pd.cluster_id;
        manager.manifest.binding.cdc_cluster_id = tag.clone();
        manager.shared = Some(authority.checkpoint_store("gc-ttl-manifest"));
        let mut next = manager.manifest.clone();
        next.feeds.insert("ttl".into(), stopped(checkpoint));
        manager.persist(next).await.unwrap();
        let state = GcState { manifest: manager.manifest.clone(), revision: Some(manager.shared.as_ref().unwrap().revision()) };
        let external = format!("external-{tag}");
        let channel = tonic::transport::Endpoint::from_shared(endpoint.clone()).unwrap()
            .connect().await.unwrap();
        let mut client = crate::pdpb::pd_client::PdClient::new(channel);
        let response = client
            .update_service_gc_safe_point(crate::pdpb::UpdateServiceGcSafePointRequest {
                header: Some(crate::pdpb::RequestHeader { cluster_id: pd.cluster_id, ..Default::default() }),
                service_id: external.as_bytes().to_vec(), ttl: 3600, safe_point: checkpoint - 2,
                ..Default::default()
            }).await.unwrap().into_inner();
        let header = response.header.unwrap();
        assert!(header.error.is_none(), "{header:?}");
        let blocked = advance_gc_worker(&mut client, pd.cluster_id, checkpoint - 1).await;
        let mut publisher = gc::Publisher::default();
        let started = pd.tso().await.unwrap().0 / 1000;
        let protected = publisher.round(&manager.base, &state, true, Duration::from_secs(60)).await;
        let records = points(&endpoint).await;
        let sampled = pd.tso().await.unwrap().0 / 1000;
        // Release the long-lived external barrier before checking the sample
        // so an assertion failure cannot leave later GC tests blocked by it.
        pd.delete_service(&external).await.unwrap();
        assert_eq!(blocked, checkpoint - 2);
        assert!(protected.is_empty(), "{protected:?}");
        let native = crate::source::gc_compat::service(&tag, authority.etcd_cluster);
        let key = manager.key("ttl");
        let services = records["service_gc_safe_points"].as_array().unwrap();
        let own = services.iter().filter(|item| {
            item["service_id"].as_str().is_some_and(|id| id == native || id.contains(&key))
        }).collect::<Vec<_>>();
        assert_eq!(own.len(), 2, "{records}");
        // PD exposes whole seconds. Older PD truncates the grant time,
        // while GC barriers round the expiration up to the next second.
        let ttl = manager.base.gc_ttl;
        for item in own {
            assert_eq!(item["safe_point"].as_u64(), Some(checkpoint - 1));
            let expiry = item["expired_at"].as_i64().unwrap();
            assert!((started + ttl..=sampled + ttl + 1).contains(&expiry), "{item}");
            assert!(expiry - sampled >= ttl - 5, "{item}");
        }
        // Failures from a superseded manifest cannot stop a current feed.
        manager.fail_stale_gc(state.revision.map(|r| r + 1), vec![("ttl".into(), crate::source::gc_ttl::Exceeded(checkpoint).into())]).await.unwrap();
        assert_eq!(manager.manifest.feeds["ttl"].state, "stopped");
        // Removing a barrier permits advancement on the next GC tick. It
        // does not itself advance the transaction safe point on newer PD.
        assert_eq!(advance_gc_worker(&mut client, pd.cluster_id, checkpoint - 1).await, checkpoint - 1);
        let failures = publisher.round(&manager.base, &state, true, Duration::from_secs(60)).await;
        assert_eq!(failures.len(), 1);
        assert_eq!(running_error_code(&failures[0].1), "CDC:ErrGCTTLExceeded");
        manager.fail_stale_gc(state.revision, failures).await.unwrap();
        assert_eq!(manager.manifest.feeds["ttl"].state, "failed");
        assert_eq!(manager.manifest.feeds["ttl"].last_error.as_ref().unwrap().code, "CDC:ErrGCTTLExceeded");
        assert!(manager.manifest.feeds["ttl"].resume.is_none());
        let failed = GcState { manifest: manager.manifest.clone(), revision: Some(manager.shared.as_ref().unwrap().revision()) };
        assert!(publisher.round(&manager.base, &failed, true, Duration::from_secs(60)).await.is_empty());
        let remaining = points(&endpoint).await;
        assert!(!remaining["service_gc_safe_points"].as_array().unwrap().iter().any(|item| {
            item["service_id"].as_str().is_some_and(|id| id == native || id.contains(&key))
        }), "{remaining}");
        let directory = manager.directory.clone();
        drop(manager);
        fs::remove_dir_all(directory).unwrap();
        presence.close().await;
        println!("NATIVE_GC_TTL_COMPLETE aggregate_ttl=60 private_ttl=60 external_protection_respected=true stale_revision_rejected=true state=failed code=CDC:ErrGCTTLExceeded protection_removed=true");
    }).await.unwrap();
}
