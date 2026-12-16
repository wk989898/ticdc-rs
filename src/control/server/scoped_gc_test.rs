use super::*;

fn scope(name: &str, id: u32) -> crate::source::KeyspaceIdentity {
    crate::source::KeyspaceIdentity {
        name: name.into(),
        id,
    }
}
fn entry(id: &str, keyspace: Option<crate::source::KeyspaceIdentity>, point: u64) -> Entry {
    serde_json::from_value(json!({"id":id,"keyspace":keyspace,"table":"test.items","snapshot":false,"start_ts":point,"resume":{"token":"test","ts":point,"schema":null},"batch_size":8,"state":"stopped","error":null})).unwrap()
}

#[test]
fn scoped_gc_persistence_keeps_legacy_json_and_projects_runtime_binding() {
    let (manager, _) = super::tests::manager();
    let classic = entry("classic", None, 100);
    let old = serde_json::to_value(&classic).unwrap();
    assert!(old.get("keyspace").is_none());
    let restored: Entry = serde_json::from_value(old.clone()).unwrap();
    assert!(restored.keyspace.is_none());
    assert_eq!(serde_json::to_value(restored).unwrap(), old);
    let mut base = manager.base.clone();
    base.keyspace = Some(scope("SYSTEM", 0xfffffe));
    let scoped = entry("scoped", Some(scope("zero", 0)), 100);
    assert_eq!(
        maintainer::project(base.clone(), &scoped).keyspace,
        scoped.keyspace
    );
    assert!(maintainer::project(base, &classic).keyspace.is_none());
    let value = serde_json::to_value(scoped).unwrap();
    let restored: Entry = serde_json::from_value(value.clone()).unwrap();
    assert_eq!(restored.keyspace, Some(scope("zero", 0)));
    assert_eq!(serde_json::to_value(restored).unwrap(), value);
    fs::remove_dir_all(&manager.directory).unwrap();
}

#[tokio::test]
async fn scoped_gc_persist_retains_cleanup_history_and_rejects_feed_rebinding() {
    let (mut manager, _) = super::tests::manager();
    let mut next = manager.manifest.clone();
    let value = entry("a", Some(scope("keyspace1", 1)), 100);
    let slot = value.storage_key();
    next.feeds.insert(slot.clone(), value);
    manager.persist(next).await.unwrap();
    assert!(manager
        .manifest
        .gc_keyspaces
        .contains(&scope("keyspace1", 1)));
    let mut changed = manager.manifest.clone();
    changed.feeds.get_mut(&slot).unwrap().keyspace = Some(scope("SYSTEM", 0xfffffe));
    assert!(manager.persist(changed).await.is_err());
    assert_eq!(
        manager.manifest.feeds[&slot].keyspace,
        Some(scope("keyspace1", 1))
    );
    let mut removed = manager.manifest.clone();
    removed.feeds.clear();
    removed.gc_keyspaces.clear();
    manager.persist(removed).await.unwrap();
    let disk: Manifest =
        serde_json::from_slice(&fs::read(manager.directory.join("changefeeds.json")).unwrap())
            .unwrap();
    assert!(disk.feeds.is_empty() && disk.gc_keyspaces.contains(&scope("keyspace1", 1)));
    let mut invalid = manager.manifest.clone();
    invalid.feeds.insert(
        "bad".into(),
        entry("bad", Some(scope("keyspace1", u32::MAX)), 100),
    );
    assert!(manager.persist(invalid).await.is_err());
    assert!(!*manager.fatal.borrow());
    fs::remove_dir_all(&manager.directory).unwrap();
}

#[tokio::test]
async fn scoped_gc_coordinator_protects_each_scope_through_the_actual_round() {
    let fixture = crate::source::scoped_gc_test::Fixture::new().await;
    let (mut manager, _) = super::tests::manager();
    manager.base.pd = fixture.url();
    let pd = Pd::connect(&fixture.url()).await.unwrap();
    manager.manifest.binding.cluster_id = pd.cluster_id;
    let mut manifest = manager.manifest.clone();
    manifest
        .feeds
        .insert("a".into(), entry("a", Some(scope("keyspace1", 1)), 101));
    manifest
        .feeds
        .insert("b".into(), entry("b", Some(scope("SYSTEM", 0xfffffe)), 201));
    let state = GcState {
        manifest,
        revision: None,
    };
    let mut publisher = gc::Publisher::default();
    publisher
        .round(&manager.base, &state, true, Duration::from_secs(60))
        .await;
    let points = fixture.protected_points();
    for (id, feed, point) in [(1, "a", 100), (0xfffffe, "b", 200)] {
        let key = format!(
            "ticdc-rs:keyspace:{id}:{}:managed:{}:keyspace:{id}:{feed}",
            pd.cluster_id, state.manifest.controller_id
        );
        assert!(
            points
                .iter()
                .any(|(actual, service, value)| *actual == Some(id)
                    && service == &key
                    && *value == point),
            "missing scoped protection: {points:?}"
        );
    }
    assert!(
        !points.iter().any(|(id, _, _)| id.is_none()),
        "coordinator must not protect scoped feeds in Classic"
    );
    fs::remove_dir_all(&manager.directory).unwrap();
}

#[tokio::test]
async fn retained_native_flags_keep_recovered_classic_and_scoped_gc_protected() {
    let fixture = crate::source::scoped_gc_test::Fixture::new().await;
    let (mut manager, _) = super::tests::manager();
    manager.base.pd = fixture.url();
    manager.manifest.binding.cluster_id = Pd::connect(&fixture.url()).await.unwrap().cluster_id;
    let mut manifest = manager.manifest.clone();
    let mut expected = Vec::new();
    for keyspace in [None, Some(scope("keyspace1", 1))] {
        for monitor in [false, true] {
            for check in [false, true] {
                let uri = "mysql://localhost/";
                let prepared = crate::replica_validation::prepare(
                    &json!({"sink_uri":uri,"replica_config":{
                        "enable_table_monitor":monitor,"check_gc_safe_point":check}}),
                    |_| async { Ok(()) },
                )
                .await
                .unwrap();
                crate::native_create::runtime_guard(&prepared.replica, uri)
                    .await
                    .unwrap();
                let id = format!("flags-{}", expected.len());
                let point = 200 + expected.len() as u64;
                let mut feed = entry(&id, keyspace.clone(), point);
                feed.native = Some(crate::native_create::Feed {
                    ordered_transactions: false,
                    sink_uri: uri.into(),
                    downstream: None,
                    replica: prepared.replica,
                    created_at: "2026-01-01T00:00:00Z".into(),
                    gid: crate::native_create::Gid::new(),
                    epoch: None,
                    creator_version: None,
                });
                let service = match &keyspace {
                    Some(scope) => format!(
                        "ticdc-rs:keyspace:{}:{}:managed:{}:keyspace:{}:{id}",
                        scope.id, manifest.binding.cluster_id, manifest.controller_id, scope.id
                    ),
                    None => format!(
                        "ticdc-rs:{}:managed:{}:{id}",
                        manifest.binding.cluster_id, manifest.controller_id
                    ),
                };
                expected.push((keyspace.as_ref().map(|scope| scope.id), service, point - 1));
                manifest.feeds.insert(feed.storage_key(), feed);
            }
        }
    }
    manager.persist(manifest).await.unwrap();
    let restored: Manifest =
        serde_json::from_slice(&fs::read(manager.directory.join("changefeeds.json")).unwrap())
            .unwrap();
    for (slot, feed) in &restored.feeds {
        let original = manager.manifest.feeds[slot].native.as_ref().unwrap();
        assert_eq!(feed.native.as_ref().unwrap().replica, original.replica);
    }
    let state = GcState {
        manifest: restored,
        revision: None,
    };
    gc::Publisher::default()
        .round(&manager.base, &state, true, Duration::from_secs(60))
        .await;
    let points = fixture.protected_points();
    assert_eq!(expected.len(), 8);
    assert_eq!(points.len(), expected.len());
    for point in expected {
        assert!(
            points.contains(&point),
            "missing GC protection: {point:?}; {points:?}"
        );
    }
    fs::remove_dir_all(&manager.directory).unwrap();
}

async fn native_gc_state(endpoint: &str, cluster: u64, id: u32) -> crate::pdpb::GcState {
    let channel = crate::tls::Transport::default()
        .channel(endpoint)
        .await
        .unwrap();
    let mut discovery = crate::pdpb::pd_client::PdClient::new(channel.clone());
    let members = discovery
        .get_members(crate::pdpb::GetMembersRequest::default())
        .await
        .unwrap()
        .into_inner();
    assert_eq!(members.header.unwrap().cluster_id, cluster);
    let leader = members.leader.unwrap().client_urls[0].clone();
    let mut client = tonic::client::Grpc::new(channel);
    client.ready().await.unwrap();
    let mut request = tonic::Request::new(crate::pdpb::GetGcStateRequest {
        header: Some(crate::pdpb::RequestHeader {
            cluster_id: cluster,
        }),
        keyspace_scope: Some(crate::pdpb::KeyspaceScope {
            keyspace: Some(crate::pdpb::keyspace_scope::Keyspace::KeyspaceId(id)),
        }),
        exclude_gc_barriers: false,
    });
    request
        .metadata_mut()
        .insert("pd-forwarded-host", leader.parse().unwrap());
    let response: tonic::Response<crate::pdpb::GetGcStateResponse> = client
        .unary(
            request,
            tonic::codegen::http::uri::PathAndQuery::from_static("/pdpb.PD/GetGCState"),
            tonic::codec::ProstCodec::default(),
        )
        .await
        .unwrap();
    let response = response.into_inner();
    assert_eq!(response.header.unwrap().cluster_id, cluster);
    let state = response.gc_state.unwrap();
    assert!(
        matches!(state.keyspace_scope.as_ref().unwrap().keyspace,Some(crate::pdpb::keyspace_scope::Keyspace::KeyspaceId(actual)) if actual==id)
    );
    assert!(state.is_keyspace_level_gc);
    state
}
fn barrier_point(state: &crate::pdpb::GcState, service: &str) -> Option<u64> {
    state
        .gc_barriers
        .iter()
        .find(|b| b.barrier_id == service)
        .map(|b| b.barrier_ts)
}

#[tokio::test]
#[ignore = "requires the genuine owned NextGen PD/etcd/CSE stack"]
async fn native_coordinator_gc_groups_checkpoints_and_recovers_retired_scopes() {
    tokio::time::timeout(Duration::from_secs(60),async {
        let endpoint=std::env::var("TICDC_TEST_NEXTGEN_PD").unwrap();
        let mut pd=Pd::connect(&endpoint).await.unwrap();
        let user_pd=Pd::connect_keyspace(&endpoint,Default::default(),Some("keyspace1")).await.unwrap();
        let system_pd=Pd::connect_keyspace(&endpoint,Default::default(),Some("SYSTEM")).await.unwrap();
        let user=scope("keyspace1",user_pd.codec().id().unwrap());let system=scope("SYSTEM",system_pd.codec().id().unwrap());
        let now=pd.tso().await.unwrap();let checkpoint=(now.0 as u64)<<18|now.1 as u64;
        let tag=format!("coordinator-gc-x207-{}",uuid::Uuid::new_v4());
        let (fatal,_)=watch::channel(false);
        let mut presence=crate::presence::Presence::register(&endpoint,&tag,"127.0.0.1:1",fatal).await.unwrap();
        assert!(presence.try_lead().await.unwrap());let authority=presence.authority().unwrap();
        let (mut manager,_)=super::tests::manager();manager.base.pd=endpoint.clone();manager.base.authority=Some(authority.clone());
        manager.manifest.binding.cluster_id=pd.cluster_id;manager.manifest.binding.cdc_cluster_id=tag.clone();
        manager.shared=Some(authority.checkpoint_store("coordinator-gc-manifest"));
        let mut first=manager.manifest.clone();let a=entry("a",Some(user.clone()),checkpoint);let user_slot=a.storage_key();first.feeds.insert(user_slot.clone(),a);
        let b=entry("b",Some(system.clone()),checkpoint);let system_slot=b.storage_key();first.feeds.insert(system_slot.clone(),b);manager.persist(first).await.unwrap();
        let state=GcState {manifest:manager.manifest.clone(),revision:Some(manager.shared.as_ref().unwrap().revision())};
        assert!(state.revision.unwrap()>0);
        let mut publisher=gc::Publisher::default();publisher.round(&manager.base,&state,true,Duration::from_secs(60)).await;
        let service=crate::source::gc_compat::service(&tag,authority.etcd_cluster);
        let user_service=format!("{service}:keyspace:{}",user.id);let system_service=format!("{service}:keyspace:{}",system.id);
        assert_eq!(barrier_point(&native_gc_state(&endpoint,pd.cluster_id,user.id).await,&user_service),Some(checkpoint-1));
        assert_eq!(barrier_point(&native_gc_state(&endpoint,pd.cluster_id,system.id).await,&system_service),Some(checkpoint-1));
        let scoped=manager.config(&user_slot).source_pd().await.unwrap();assert_eq!(scoped.codec().id(),Some(user.id));
        let mut wrong=manager.config(&user_slot);wrong.keyspace.as_mut().unwrap().id=system.id;
        assert!(wrong.source_pd().await.is_err());
        // An unprotectable checkpoint in one scope cannot prevent the other
        // scope from publishing its own complete newer checkpoint.
        let now=pd.tso().await.unwrap();let advanced=(now.0 as u64)<<18|now.1 as u64;assert!(advanced>checkpoint);
        let mut failed=manager.manifest.clone();failed.feeds.get_mut(&user_slot).unwrap().resume.as_mut().unwrap().ts=1;
        failed.feeds.get_mut(&system_slot).unwrap().resume.as_mut().unwrap().ts=advanced;manager.persist(failed).await.unwrap();
        let state=GcState {manifest:manager.manifest.clone(),revision:Some(manager.shared.as_ref().unwrap().revision())};
        publisher.round(&manager.base,&state,true,Duration::from_secs(60)).await;
        assert_eq!(barrier_point(&native_gc_state(&endpoint,pd.cluster_id,user.id).await,&user_service),Some(checkpoint-1));
        assert_eq!(barrier_point(&native_gc_state(&endpoint,pd.cluster_id,system.id).await,&system_service),Some(advanced-1));
        // Persist removal without allowing the old publisher to observe it.
        // A new publisher must find the retired scope from durable history.
        let user_key=manager.key(&user_slot);
        let mut user_source=manager.feed_pd(&user_slot).await.unwrap();user_source.release(&user_key).await.unwrap();
        let mut removed=manager.manifest.clone();removed.feeds.remove(&user_slot);manager.persist(removed).await.unwrap();
        let mut reopened=authority.checkpoint_store("coordinator-gc-manifest");
        let restored:Manifest=serde_json::from_slice(&reopened.load().await.unwrap().unwrap()).unwrap();
        assert!(restored.gc_keyspaces.contains(&user)&&restored.gc_keyspaces.contains(&system));
        assert!(!restored.feeds.contains_key(&user_slot));
        drop(publisher);
        let mut recovered=gc::Publisher::default();let revision=reopened.revision();
        recovered.round(&manager.base,&GcState{manifest:restored,revision:Some(revision)},true,Duration::from_secs(60)).await;
        assert_eq!(barrier_point(&native_gc_state(&endpoint,pd.cluster_id,user.id).await,&user_service),None);
        assert_eq!(barrier_point(&native_gc_state(&endpoint,pd.cluster_id,system.id).await,&system_service),Some(advanced-1));
        let system_key=manager.key(&system_slot);manager.feed_pd(&system_slot).await.unwrap().release(&system_key).await.unwrap();
        let mut empty=manager.manifest.clone();empty.feeds.clear();manager.persist(empty).await.unwrap();
        recovered.round(&manager.base,&GcState{manifest:manager.manifest.clone(),revision:Some(manager.shared.as_ref().unwrap().revision())},true,Duration::from_secs(60)).await;
        assert_eq!(barrier_point(&native_gc_state(&endpoint,pd.cluster_id,system.id).await,&system_service),None);
        let directory=manager.directory.clone();drop(manager);fs::remove_dir_all(directory).unwrap();presence.close().await;
        println!("NEXTGEN_COORDINATOR_GC user_id={} system_id={} checkpoint={} system_advanced={} incomplete_scope_retained=true persisted_cleanup_recovered=true revision_fenced=true runtime_binding_checked=true",user.id,system.id,checkpoint,advanced);
    }).await.unwrap();
}
