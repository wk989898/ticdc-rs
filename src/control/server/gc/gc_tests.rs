use super::*;

#[test]
fn unavailable_sql_uses_only_confirmed_points_from_the_current_baseline() {
    let mut entry: Entry = serde_json::from_value(json!({
        "id":"feed", "table":"test.items", "snapshot":false, "start_ts":100,
        "batch_size":8, "state":"normal", "error":null
    }))
    .unwrap();
    let mut checkpoints = BTreeMap::new();
    let rows = BTreeMap::from([("feed".to_owned(), 300)]);
    let empty = BTreeMap::new();

    assert_eq!(
        Publisher::sql_checkpoint(&mut checkpoints, "feed", &entry, "sql", None),
        (None, false)
    );
    assert_eq!(
        Publisher::sql_checkpoint(&mut checkpoints, "feed", &entry, "sql", Some(&empty)),
        (Some(100), true)
    );
    assert_eq!(
        Publisher::sql_checkpoint(&mut checkpoints, "feed", &entry, "sql", Some(&rows)),
        (Some(300), true)
    );
    assert_eq!(
        Publisher::sql_checkpoint(&mut checkpoints, "feed", &entry, "sql", None),
        (Some(300), false)
    );
    assert_eq!(
        Publisher::sql_checkpoint(&mut checkpoints, "feed", &entry, "other-sql", None),
        (None, false)
    );
    entry.generation = Some("new-reset".into());
    assert_eq!(
        Publisher::sql_checkpoint(&mut checkpoints, "feed", &entry, "sql", None),
        (None, false)
    );
}

#[tokio::test]
async fn gc_round_does_not_fail_a_feed_when_only_an_obsolete_checkpoint_is_known() {
    let fixture = crate::source::scoped_gc_test::Fixture::new().await;
    let (mut manager, _) = super::super::tests::manager();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let unavailable_sql = format!("mysql://root@{}", listener.local_addr().unwrap());
    drop(listener);

    manager.base.pd = fixture.url();
    manager.base.downstream = unavailable_sql.clone();
    manager.manifest.binding.cluster_id = Pd::connect(&fixture.url()).await.unwrap().cluster_id;
    let entry: Entry = serde_json::from_value(json!({
        "id":"feed", "keyspace":{"name":"keyspace1", "id":1}, "table":"test.items",
        "snapshot":false, "start_ts":70, "batch_size":8, "state":"normal",
    }))
    .unwrap();
    let id = entry.storage_key();
    let key = entry.runtime_key(
        manager.manifest.binding.cluster_id,
        &manager.manifest.controller_id,
    );
    let identity = super::super::progress::identity(&entry);
    manager.manifest.feeds.insert(id, entry);
    let state = GcState {
        manifest: manager.manifest.clone(),
        revision: None,
    };
    let mut publisher = Publisher::default();
    for cached in [None, Some(70), Some(100)] {
        if let Some(checkpoint) = cached {
            publisher.sql_checkpoints.insert(
                key.clone(),
                (identity.clone(), unavailable_sql.clone(), checkpoint),
            );
        }
        let failures = publisher
            .round(&manager.base, &state, true, Duration::from_secs(10))
            .await;
        assert!(failures.is_empty(), "{failures:?}");
    }
    assert!(fixture
        .protected_points()
        .iter()
        .any(|(scope, service, point)| {
            *scope == Some(1) && service.ends_with(&key) && *point == 99
        }));
    fs::remove_dir_all(&manager.directory).unwrap();
}
