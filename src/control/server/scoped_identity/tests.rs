use super::*;
fn scope(name: &str, id: u32) -> Option<crate::source::KeyspaceIdentity> {
    Some(crate::source::KeyspaceIdentity {
        name: name.into(),
        id,
    })
}
fn entry(name: &str, keyspace: Option<crate::source::KeyspaceIdentity>) -> Entry {
    serde_json::from_value(json!({"id":name,"keyspace":keyspace,"table":"test.items","snapshot":true,"batch_size":8,"state":"stopped","error":null})).unwrap()
}
fn native(mut entry: Entry) -> Entry {
    entry.native = Some(crate::native_create::Feed {
        ordered_transactions: false,
        sink_uri: "mysql://root@target:3306".into(),
        downstream: Some("mysql://root@target:3306".into()),
        replica: crate::config_binding::replica_defaults(),
        created_at: "2026-11-18T00:00:00Z".into(),
        gid: crate::native_create::Gid::new(),
        epoch: None,
        creator_version: None,
    });
    entry.snapshot = false;
    entry.start_ts = Some(100);
    entry
}
#[test]
fn scoped_feed_storage_keys_keep_same_names_and_api_v2_zero_distinct() {
    let entries = [
        entry("same", None),
        entry("same", scope("keyspace1", 1)),
        entry("same", scope("SYSTEM", 0xfffffe)),
        entry("same", scope("zero", 0)),
    ];
    let map: BTreeMap<_, _> = entries
        .iter()
        .map(|e| (e.storage_key(), e.clone()))
        .collect();
    assert_eq!(map.len(), 4, "same-name feeds overwrote another keyspace");
    assert!(map.contains_key("same"));
    assert!(map.contains_key("keyspace:0:same"));
    assert!(map.contains_key("keyspace:1:same"));
    assert!(map.contains_key("keyspace:16777214:same"));
    assert!(entries.iter().all(|e| e.id == "same"));
}
#[test]
fn scoped_feed_execution_keys_match_work_gc_and_redo_namespaces() {
    let (mut manager, _) = super::super::tests::manager();
    let user = entry("same", scope("keyspace1", 1));
    let system = entry("same", scope("SYSTEM", 0xfffffe));
    let mut feeds = Vec::new();
    let mut locations = Vec::new();
    for mut entry in [user, system] {
        entry.redo = Some(
            serde_json::from_value(
                json!({"level":"eventual","storage":"file:///tmp/scoped-identity-redo"}),
            )
            .unwrap(),
        );
        entry.generation = Some("generation".into());
        let slot = entry.storage_key();
        manager.manifest.feeds.insert(slot.clone(), entry.clone());
        let work = maintainer::Work {
            run: true,
            target: "capture".into(),
            address: "127.0.0.1:1".into(),
            coordinator: "owner".into(),
            coordinator_address: String::new(),
            coordinator_epoch: 1,
            binding: manager.manifest.binding.clone(),
            controller: manager.manifest.controller_id.clone(),
            entry: entry.clone(),
        };
        let feed = work.feed();
        assert_eq!(feed, manager.key(&slot));
        assert_eq!(
            feed,
            entry.runtime_key(
                manager.manifest.binding.cluster_id,
                &manager.manifest.controller_id
            )
        );
        locations.push(manager.redo(&slot).unwrap().unwrap().location.root);
        feeds.push(feed);
    }
    assert_ne!(
        feeds[0], feeds[1],
        "maintainer assignment/checkpoint identity collided"
    );
    assert_ne!(
        locations[0], locations[1],
        "redo archive namespace collided"
    );
    assert_eq!(manager.base_info("keyspace:1:same")["id"], "same");
    assert_eq!(
        manager.base_info("keyspace:1:same")["keyspace"],
        "keyspace1"
    );
    fs::remove_dir_all(&manager.directory).unwrap();
}
#[test]
fn scoped_feed_native_records_preserve_go_keyspace_path_and_embedded_identity() {
    for (name, id) in [("keyspace1", 1), ("SYSTEM", 0xfffffe)] {
        let entry = native(entry("same", scope(name, id)));
        assert_eq!(
            native_metadata::entry_key("cluster", &entry),
            format!("/tidb/cdc/cluster/{name}/changefeed/info/same").into_bytes()
        );
        let value = native_metadata::info(&entry, 42).unwrap().unwrap();
        assert_eq!(value["id"]["display"]["name"], "same");
        assert_eq!(value["id"]["display"]["keyspace"], name);
        assert_eq!(value["keyspace-id"], id);
        let info = json!({"id":"same","keyspace":name,"state":"stopped","checkpoint_tso":100});
        let feed = entry.native.as_ref().unwrap();
        assert_eq!(
            crate::native_create::model(feed, "same", 42, 100, &info)["keyspace"],
            name
        );
        assert_eq!(
            crate::native_create::list_model(feed, "same", 42, 100, &info)["keyspace"],
            name
        );
    }
}
#[tokio::test]
async fn scoped_feed_manifest_rejects_forged_keys_before_commit_and_versions_recovery() {
    let (mut manager, _) = super::super::tests::manager();
    let mut bad = manager.manifest.clone();
    bad.feeds
        .insert("wrong".into(), entry("same", scope("keyspace1", 1)));
    assert!(
        manager.persist(bad).await.is_err(),
        "forged feed map key was committed"
    );
    assert!(!*manager.fatal.borrow() && !manager.closing);
    assert!(!manager.directory.join("changefeeds.json").exists());
    let mut next = manager.manifest.clone();
    for e in [
        entry("same", scope("keyspace1", 1)),
        entry("same", scope("SYSTEM", 0xfffffe)),
    ] {
        next.feeds.insert(e.storage_key(), e);
    }
    manager.persist(next).await.unwrap();
    let disk: Manifest =
        serde_json::from_slice(&fs::read(manager.directory.join("changefeeds.json")).unwrap())
            .unwrap();
    assert_eq!(disk.scoped_identity_version, Some(1));
    assert_eq!(disk.feeds.len(), 2);
    disk.validate_feed_identity().unwrap();
    let mut legacy = disk.clone();
    legacy.scoped_identity_version = None;
    assert!(
        legacy.validate_feed_identity().is_err(),
        "unversioned old scoped checkpoints were silently reinterpreted"
    );
    let mut wrong = disk.clone();
    wrong.scoped_identity_version = Some(2);
    assert!(wrong.validate_feed_identity().is_err());
    wrong = disk.clone();
    wrong.feeds.get_mut("keyspace:1:same").unwrap().id = "different".into();
    assert!(wrong.validate_feed_identity().is_err());
    let mut names = disk.clone();
    let e = entry("other", scope("keyspace1", 2));
    names.feeds.insert(e.storage_key(), e);
    assert!(names.validate_feed_identity().is_err());
    let mut removed = manager.manifest.clone();
    removed.feeds.remove("keyspace:1:same");
    manager.persist(removed).await.unwrap();
    assert!(manager
        .manifest
        .feeds
        .contains_key("keyspace:16777214:same"));
    fs::remove_dir_all(&manager.directory).unwrap();
}

#[test]
fn topology_recovery_accepts_exact_scope_and_rejects_namesakes() {
    let (manager, _) = crate::server::tests::manager();
    let work = |keyspace| {
        let entry: Entry = serde_json::from_value(json!({
            "id":"same", "keyspace":keyspace,"table":"test.items",
            "snapshot":false,"batch_size":8,"state":"normal","error":null
        }))
        .unwrap();
        crate::server::maintainer::Work {
            run: true,
            target: "target".to_owned(),
            address: "target:8300".to_owned(),
            coordinator: "owner".to_owned(),
            coordinator_address: "owner:8300".to_owned(),
            coordinator_epoch: 7,
            binding: manager.manifest.binding.clone(),
            controller: "controller".to_owned(),
            entry,
        }
    };
    let classic = work(Value::Null);
    let user = work(json!({"name":"keyspace1","id":1}));
    let system = work(json!({"name":"SYSTEM","id":16777214}));
    let source = manager.manifest.binding.cluster_id;
    for (current, expected) in [
        (&classic, format!("{source}:managed:controller:same")),
        (
            &user,
            format!("{source}:managed:controller:keyspace:1:same"),
        ),
        (
            &system,
            format!("{source}:managed:controller:keyspace:16777214:same"),
        ),
    ] {
        let restored: crate::server::MaintainerWork =
            serde_json::from_slice(&serde_json::to_vec(current).unwrap()).unwrap();
        assert_eq!(
            restored.routing_source(&expected, "owner", 7).unwrap(),
            Some(source)
        );
        assert_eq!(
            restored.routing_source(&expected, "old-owner", 7).unwrap(),
            None
        );
        assert_eq!(
            restored.routing_source(&expected, "owner", 6).unwrap(),
            None
        );
    }
    assert!(user.routing_source(&system.feed(), "owner", 7).is_err());
    assert!(system.routing_source(&classic.feed(), "owner", 7).is_err());
    fs::remove_dir_all(&manager.directory).unwrap();
}
