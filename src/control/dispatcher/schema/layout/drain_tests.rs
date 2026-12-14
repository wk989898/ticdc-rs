use super::*;
use crate::presence::Presence;
use tokio::sync::watch;

#[tokio::test]
#[ignore = "requires BLACKHOLE_TEST_PD pointing to an owned test PD/etcd"]
async fn native_fresh_discovery_excludes_drainer_without_revoking_accepted_geometry() {
    let endpoint = std::env::var("BLACKHOLE_TEST_PD").unwrap();
    let cluster = format!("schema-drain-test-{}", uuid::Uuid::new_v4());
    let mut owner = Presence::register(&endpoint, &cluster, "127.0.0.1:1", watch::channel(false).0)
        .await
        .unwrap();
    let mut worker =
        Presence::register(&endpoint, &cluster, "127.0.0.1:2", watch::channel(false).0)
            .await
            .unwrap();
    assert!(owner.try_lead().await.unwrap());
    let root = owner.authority().unwrap();
    let feed = "7:managed:controller:schema-drain";
    let parent = root
        .assign(feed, b"maintainer".to_vec(), &owner.capture_id)
        .await
        .unwrap();
    let job: Value = serde_json::from_str(include_str!(
        "../../../../../tests/fixtures/add-column-job.json"
    ))
    .unwrap();
    let table = Table::from_value(&job["binlog"]["TableInfo"], "test", "t").unwrap();
    let descriptor = Descriptor {
        feed: feed.into(),
        source: 7,
        table_id: table.id,
        table: serde_json::from_str(&table.fingerprint).unwrap(),
        present: true,
        observed_ts: 100,
        discovered_ts: Some(100),
    };
    let descriptor_epoch = root
        .assign(
            &descriptor_key(feed, table.id),
            serde_json::to_vec(&descriptor).unwrap(),
            &owner.capture_id,
        )
        .await
        .unwrap()
        .epoch;
    let session = root
        .assign(&session_key(feed), b"observer".to_vec(), &owner.capture_id)
        .await
        .unwrap();
    let hint_key = hint(feed, table.id);
    let hint_epoch = root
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
        .unwrap()
        .epoch;
    let command = |replica: &Replica, hint_revision| Command {
        feed: feed.into(),
        source: 7,
        parent: parent.epoch,
        coordinator: owner.capture_id.clone(),
        coordinator_epoch: root.coordinator_epoch,
        route: crate::span_sink::Route {
            table: table.id,
            replica: replica.id.clone(),
            span: replica.span.clone(),
            capture: replica.capture.clone(),
            layout_revision: 0,
            catalog_revision: 0,
            hint_revision: Some(hint_revision),
        },
        stage: Stage {
            descriptor_revision: descriptor_epoch,
            session_revision: session.epoch,
            discovered_ts: 100,
        },
    };
    let mut config = Config::from_env().unwrap();
    config.region_split = None;
    let before = desired(&root, &config, &descriptor, descriptor_epoch, &table)
        .await
        .unwrap();
    assert_eq!(before.spans[0].capture, worker.capture_id);
    let old = command(&before.spans[0], hint_epoch);
    let proof = old.proof(&root, false).await.unwrap();
    let saved_command = proof
        .assign(
            &command_key(&old.role()),
            serde_json::to_vec(&old).unwrap(),
            &worker.capture_id,
        )
        .await
        .unwrap();
    let ticket = old.ticket(saved_command.epoch);
    assert!(scheduled(&root, feed, parent.epoch, &ticket).await.unwrap());
    let drain = root.begin_drain(7, &worker.capture_id).await.unwrap();
    assert!(old.proof(&root, false).await.is_err());
    old.proof(&root, true).await.unwrap().check().await.unwrap();
    assert!(scheduled(&root, feed, parent.epoch, &ticket).await.unwrap());
    assert!(retained(&root, feed, &ticket).await.unwrap());
    saved_command.check().await.unwrap();
    let fresh = desired(&root, &config, &descriptor, descriptor_epoch, &table)
        .await
        .unwrap();
    assert_eq!(fresh.spans[0].capture, owner.capture_id);
    assert_eq!(fresh.spans[0].span, before.spans[0].span);
    let fresh_command = command(&fresh.spans[0], hint_epoch);
    let fresh_proof = fresh_command.proof(&root, false).await.unwrap();
    fresh_proof.check().await.unwrap();
    let fresh_receipt = fresh_proof
        .assign(
            &command_key(&fresh_command.role()),
            serde_json::to_vec(&fresh_command).unwrap(),
            &owner.capture_id,
        )
        .await
        .unwrap();
    let fresh_ticket = fresh_command.ticket(fresh_receipt.epoch);
    fresh_command
        .proof(&root, true)
        .await
        .unwrap()
        .check()
        .await
        .unwrap();
    assert!(scheduled(&root, feed, parent.epoch, &fresh_ticket)
        .await
        .unwrap());
    assert!(retained(&root, feed, &fresh_ticket).await.unwrap());
    assert!(!retained(&root, feed, &ticket).await.unwrap());
    assert!(!scheduled(&root, feed, parent.epoch, &ticket).await.unwrap());
    let clearing = root.clear_drain(&drain).await.unwrap();
    root.finish_drain_clear(&clearing).await.unwrap();
    // Clearing eligibility changes the fresh hash again, but must not erase
    // a real accepted object before its command or explicit layout changes.
    assert!(fresh_command.proof(&root, false).await.is_err());
    fresh_command
        .proof(&root, true)
        .await
        .unwrap()
        .check()
        .await
        .unwrap();
    assert!(retained(&root, feed, &fresh_ticket).await.unwrap());
    root.begin_drain(7, &worker.capture_id).await.unwrap();
    let current_hint = root
        .assign(
            &hint_key,
            serde_json::to_vec(&Target {
                capture: owner.capture_id.clone(),
                address: "127.0.0.1:1".into(),
            })
            .unwrap(),
            &owner.capture_id,
        )
        .await
        .unwrap()
        .epoch;
    assert!(
        fresh_proof.check().await.is_err(),
        "a later hint must fence the fresh selection"
    );
    root.check().await.unwrap();

    // Saved initial splits keep identities and coverage when only a capture
    // becomes inadmissible. Loading them for new work must replan that member.
    let span = before.spans[0].span.clone();
    let mut middle = span.start.clone();
    middle.push(0);
    let split = Layout {
        physical: table.physical.clone(),
        spans: vec![
            Replica {
                id: "left".into(),
                capture: worker.capture_id.clone(),
                span: crate::source::Span {
                    end: middle.clone(),
                    ..span.clone()
                },
            },
            Replica {
                id: "right".into(),
                capture: owner.capture_id.clone(),
                span: crate::source::Span {
                    start: middle,
                    ..span
                },
            },
        ],
    };
    split.validate(&table).unwrap();
    let saved = Saved {
        feed: feed.into(),
        source: 7,
        table: table.id,
        discovered: 100,
        hint: current_hint,
        layout: split.clone(),
    };
    root.assign(
        &key(feed, table.id),
        serde_json::to_vec(&saved).unwrap(),
        &owner.capture_id,
    )
    .await
    .unwrap();
    let raw = root.captures().await.unwrap();
    let eligible = root.schedulable_captures(7).await.unwrap();
    assert!(placed(&root, feed, &table, &split, current_hint, &raw)
        .await
        .unwrap());
    assert!(
        !placed(&root, feed, &table, &split, current_hint, &eligible)
            .await
            .unwrap()
    );
    assert!(planned(&root, feed, &table).await.unwrap().is_none());
    let policy = crate::source::regions::Split {
        threshold: 2,
        per_span: 1,
        write_threshold: 0,
        check_splittable: false,
        tuning: Default::default(),
    };
    config.region_split = Some(policy);
    let replanned = desired(&root, &config, &descriptor, descriptor_epoch, &table)
        .await
        .unwrap();
    assert_eq!(replanned.spans.len(), split.spans.len());
    for (new, old) in replanned.spans.iter().zip(&split.spans) {
        assert_eq!(new.id, old.id);
        assert_eq!(new.span, old.span);
        assert_eq!(new.capture, owner.capture_id);
    }
    assert_eq!(
        planned(&root, feed, &table).await.unwrap().unwrap().0,
        replanned
    );

    // An explicit published plan remains the old geometry's authority; a new
    // callback still cannot use it to admit work onto a draining capture.
    let mut plan = Plan::default();
    plan.tables.insert(table.id, before.clone());
    root.assign(
        &crate::source::layout::key(feed),
        serde_json::to_vec(&plan).unwrap(),
        &owner.capture_id,
    )
    .await
    .unwrap();
    let explicit = command(&before.spans[0], current_hint);
    explicit
        .proof(&root, true)
        .await
        .unwrap()
        .check()
        .await
        .unwrap();
    assert!(explicit.proof(&root, false).await.is_err());
    assert_eq!(
        desired(&root, &config, &descriptor, descriptor_epoch, &table)
            .await
            .unwrap(),
        before
    );
    worker.close().await;
    owner.close().await;
}
