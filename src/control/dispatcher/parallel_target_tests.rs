use super::*;
use crate::presence::Presence;
use tokio::sync::watch;

#[tokio::test]
#[ignore = "requires BLACKHOLE_TEST_PD pointing to an owned test PD/etcd"]
async fn native_parallel_target_uses_drain_admission_and_reconfigures_stale_cache() {
    let endpoint = std::env::var("BLACKHOLE_TEST_PD").unwrap();
    let cluster = format!("parallel-drain-test-{}", uuid::Uuid::new_v4());
    let mut owner = Presence::register(&endpoint, &cluster, "127.0.0.1:1", watch::channel(false).0)
        .await
        .unwrap();
    let mut worker =
        Presence::register(&endpoint, &cluster, "127.0.0.1:2", watch::channel(false).0)
            .await
            .unwrap();
    assert!(owner.try_lead().await.unwrap());
    let root = owner.authority().unwrap();
    let mut config = Config::from_env().unwrap();
    config.pd = endpoint;
    let source = config.connect_pd().await.unwrap().cluster_id;
    let feed = format!("{source}:managed:controller:parallel");
    config.authority = Some(
        root.assign(&feed, b"maintainer".to_vec(), &owner.capture_id)
            .await
            .unwrap(),
    );
    let hint_key = hint(&feed, 114);
    let hinted = root
        .assign(
            &hint_key,
            serde_json::to_vec(&Target {
                capture: worker.capture_id.clone(),
                address: "127.0.0.1:2".into(),
            })
            .unwrap(),
            &worker.capture_id,
        )
        .await
        .unwrap();
    let select = schedulable_target(&root, source, &feed, 114).await.unwrap();
    assert_eq!(select.0.capture, worker.capture_id);
    assert_eq!(select.1, hinted.epoch);
    let operation = |capture: &str| Operation::Parallel {
        writer: 1,
        commits: vec![10],
        target: capture.into(),
        cache: 1,
        memory: 1 << 20,
    };
    let old = assign(
        &config,
        &feed,
        114,
        &operation(&worker.capture_id),
        10,
        &BTreeMap::new(),
        Default::default(),
    )
    .await
    .unwrap();
    assert_eq!(old.1.capture, worker.capture_id);
    root.begin_drain(source, &worker.capture_id).await.unwrap();
    let fresh = schedulable_target(&root, source, &feed, 114).await.unwrap();
    assert_eq!(fresh.0.capture, owner.capture_id);
    assert_eq!(fresh.1, hinted.epoch);
    // Raw membership still observes the old hinted actor and another source
    // still permits this capture. Neither lookup may become a global filter.
    assert_eq!(
        target(&root, &feed, 114).await.unwrap().0.capture,
        worker.capture_id
    );
    assert_eq!(
        schedulable_target(&root, source + 1, &feed, 114)
            .await
            .unwrap()
            .0
            .capture,
        worker.capture_id
    );
    old.0.check().await.unwrap();
    let stale = assign(
        &config,
        &feed,
        114,
        &operation(&worker.capture_id),
        10,
        &BTreeMap::new(),
        Default::default(),
    )
    .await
    .err()
    .unwrap();
    assert!(
        stale.is::<crate::source::remote::Reconfigure>(),
        "{stale:#}"
    );
    old.0.check().await.unwrap();
    config.authority.as_ref().unwrap().check().await.unwrap();
    let next = assign(
        &config,
        &feed,
        114,
        &operation(&fresh.0.capture),
        10,
        &BTreeMap::new(),
        Default::default(),
    )
    .await
    .unwrap();
    assert_eq!(next.1.capture, owner.capture_id);
    next.0.check().await.unwrap();
    root.assign(
        &hint_key,
        serde_json::to_vec(&Target {
            capture: owner.capture_id.clone(),
            address: "127.0.0.1:1".into(),
        })
        .unwrap(),
        &owner.capture_id,
    )
    .await
    .unwrap();
    assert!(
        next.0.check().await.is_err(),
        "later manual hint must fence the old selection"
    );
    root.check().await.unwrap();
    // A retired maintainer must report its ownership loss, not hide it as a
    // recoverable routing change.
    root.assign(&feed, b"replacement".to_vec(), &owner.capture_id)
        .await
        .unwrap();
    let retired = assign(
        &config,
        &feed,
        114,
        &operation(&worker.capture_id),
        10,
        &BTreeMap::new(),
        Default::default(),
    )
    .await
    .err()
    .unwrap();
    assert!(!retired.is::<crate::source::remote::Reconfigure>());
    worker.close().await;
    owner.close().await;
}
