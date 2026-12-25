//! Stable keyspace identity in persisted feed indexes and execution namespaces.
use super::*;
impl Entry {
    pub(super) fn storage_key(&self) -> String {
        storage_key(&self.id, self.keyspace.as_ref())
    }
    pub(super) fn runtime_key(&self, cluster: u64, controller: &str) -> String {
        format!("{cluster}:managed:{controller}:{}", self.storage_key())
    }
    pub(super) fn keyspace_name(&self) -> &str {
        self.keyspace
            .as_ref()
            .map_or("default", |scope| scope.name.as_str())
    }
    pub(super) fn keyspace_id(&self) -> u32 {
        self.keyspace.as_ref().map_or(0, |scope| scope.id)
    }
}
impl Manifest {
    pub(super) fn validate_feed_identity(&self) -> Result<()> {
        ensure!(
            matches!(self.scoped_identity_version, None | Some(1)),
            "unsupported scoped feed identity version"
        );
        ensure!(
            !self.feeds.values().any(|entry| entry.keyspace.is_some())
                || self.scoped_identity_version == Some(1),
            "unversioned scoped feed identity cannot reinterpret existing checkpoints"
        );
        let mut names = BTreeMap::new();
        let mut ids = BTreeMap::new();
        let mut native_keys = BTreeSet::new();
        for (key, entry) in &self.feeds {
            validate_id(&entry.id)?;
            ensure!(
                *key == entry.storage_key(),
                "persisted changefeed key differs from its name/keyspace identity"
            );
            let scope = entry.keyspace.as_ref();
            if let Some(scope) = scope {
                scope.validate()?;
                ensure!(
                    !scope.name.contains('/') && !matches!(scope.name.as_str(), "." | ".."),
                    "invalid keyspace metadata path component"
                );
                if let Some(name) = ids.insert(scope.id, &scope.name) {
                    ensure!(
                        name == &scope.name,
                        "one keyspace ID has different persisted names"
                    );
                }
            }
            if let Some(id) = names.insert(entry.keyspace_name(), scope.map(|scope| scope.id)) {
                ensure!(
                    id == scope.map(|scope| scope.id),
                    "one keyspace name has different persisted identities"
                );
            }
            if entry.native.is_some() {
                ensure!(
                    native_keys.insert(native_metadata::entry_key(
                        &self.binding.cdc_cluster_id,
                        entry
                    )),
                    "native metadata identities collide"
                );
            }
        }
        Ok(())
    }
    pub(super) fn prepare_feed_identity(&mut self, previous: &Self) -> Result<()> {
        previous.validate_feed_identity()?;
        ensure!(
            matches!(self.scoped_identity_version, None | Some(1)),
            "unsupported scoped feed identity version"
        );
        if previous.scoped_identity_version == Some(1)
            || self.feeds.values().any(|entry| entry.keyspace.is_some())
        {
            self.scoped_identity_version = Some(1);
        }
        self.validate_feed_identity()
    }
}

pub(super) fn storage_key(name: &str, scope: Option<&crate::source::KeyspaceIdentity>) -> String {
    scope.map_or_else(
        || name.to_owned(),
        |scope| format!("keyspace:{}:{name}", scope.id),
    )
}

#[cfg(test)]
mod native_test {
    use super::*;
    use sqlx::Executor;
    struct Running {
        stop: watch::Sender<bool>,
        task: JoinHandle<Result<()>>,
    }
    impl Drop for Running {
        fn drop(&mut self) {
            let _ = self.stop.send(true);
            self.task.abort();
        }
    }
    impl Running {
        async fn start(manager: &Manager, id: &str) -> Result<Self> {
            // Exercise the production engine/config namespace with a local source.
            // Manifest ownership/CAS is tested independently with the real owner;
            // this component test does not replace a capture event-service test.
            let mut config = manager.config(id);
            config.authority = None;
            config.gc_revision = None;
            let feed = manager.key(id);
            let engine = Engine::open(config.clone(), None, feed, None).await?;
            let (stop, control) = Control::new(config.upstream);
            Ok(Self {
                stop,
                task: tokio::spawn(engine.run(control, None)),
            })
        }
        async fn stop(&mut self) -> Result<()> {
            self.stop.send(true)?;
            tokio::time::timeout(Duration::from_secs(30), &mut self.task).await???;
            Ok(())
        }
        async fn wait(
            &mut self,
            down: &mut MySqlConnection,
            table: &str,
            feed: &str,
            ts: u64,
            expected: &[(i64, i64)],
        ) -> Result<u64> {
            tokio::time::timeout(Duration::from_secs(90), async {
                loop {
                    if self.task.is_finished() {
                        let result = (&mut self.task).await?;
                        bail!("identity worker ended before requested boundary: {result:?}");
                    }
                    let rows: Vec<(i64, i64)> = sqlx::query_as(&format!(
                        "SELECT CAST(id AS SIGNED),CAST(v AS SIGNED) FROM {table} ORDER BY id"
                    ))
                    .fetch_all(&mut *down)
                    .await?;
                    let cp: u64 =
                        sqlx::query_scalar("SELECT ts FROM tidb_cdc.checkpoints WHERE feed=?")
                            .bind(feed)
                            .fetch_one(&mut *down)
                            .await?;
                    let done: bool =
                        sqlx::query_scalar("SELECT done FROM tidb_cdc.snapshots WHERE feed=?")
                            .bind(feed)
                            .fetch_one(&mut *down)
                            .await?;
                    if done && cp >= ts && rows == expected {
                        return Ok(cp);
                    }
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
            })
            .await
            .context("same-name scoped worker did not reach durable data boundary")?
        }
    }
    fn entry(id: &str, scope: crate::source::KeyspaceIdentity, table: &str) -> Result<Entry> {
        Ok(serde_json::from_value(
            json!({"id":id,"keyspace":scope,"table":table,"snapshot":true,"batch_size":8,"state":"stopped","error":null}),
        )?)
    }
    fn native(mut entry: Entry, start: u64) -> Result<Entry> {
        entry.snapshot = false;
        entry.start_ts = Some(start);
        let mut replica = crate::config_binding::replica_defaults();
        replica["filter"]["rules"] = json!([entry.table]);
        entry.filter = Some(crate::native_create::filter(&replica)?);
        let downstream = crate::sql_batch::project("mysql://root@127.0.0.1:3306", &replica)?;
        entry.native = Some(crate::native_create::Feed {
            ordered_transactions: false,
            sink_uri: "mysql://root@127.0.0.1:3306".into(),
            downstream: Some(downstream),
            replica,
            created_at: "2026-11-18T00:00:00Z".into(),
            gid: crate::native_create::Gid::new(),
            epoch: None,
            creator_version: None,
        });
        Ok(entry)
    }
    async fn tso(pd: &mut Pd) -> Result<u64> {
        let (physical, logical) = pd.tso().await?;
        Ok((physical as u64) << 18 | logical as u64)
    }
    #[tokio::test]
    #[ignore = "requires genuine owned NextGen source/target clusters and PD etcd"]
    async fn native_scoped_feed_identity_persists_same_names_and_isolates_checkpoint_recovery() {
        let _ = crate::logging::init(None, log::LevelFilter::Info);
        let result:Result<()>=async {
        let endpoint=std::env::var("TICDC_TEST_NEXTGEN_PD")?;
        let mut pd=Pd::connect(&endpoint).await?;
        let user_pd=Pd::connect_keyspace(&endpoint,Default::default(),Some("keyspace1")).await?;
        let system_pd=Pd::connect_keyspace(&endpoint,Default::default(),Some("SYSTEM")).await?;
        let user_scope=crate::source::KeyspaceIdentity {name:"keyspace1".into(),id:user_pd.codec().id().context("missing user codec")?};
        let system_scope=crate::source::KeyspaceIdentity {name:"SYSTEM".into(),id:system_pd.codec().id().context("missing SYSTEM codec")?};
        let user=entry("same",user_scope.clone(),"x209_user.items")?;
        let system=entry("same",system_scope.clone(),"x209_system.items")?;
        let user_slot=user.storage_key();let system_slot=system.storage_key();ensure!(user_slot!=system_slot,"same-name slots collided");
        let start=tso(&mut pd).await?;
        let native_user=native(entry("native-same",user_scope.clone(),"x209_user.items")?,start)?;
        let native_system=native(entry("native-same",system_scope.clone(),"x209_system.items")?,start)?;
        let native_user_slot=native_user.storage_key();let native_system_slot=native_system.storage_key();
        let tag=format!("identity-x209-{}",uuid::Uuid::new_v4());
        let (fatal,_failed)=watch::channel(false);
        let mut presence=crate::presence::Presence::register(&endpoint,&tag,"127.0.0.1:1",fatal.clone()).await?;
        ensure!(presence.try_lead().await?,"identity owner election failed");
        let (mut manager,_)=super::super::tests::manager();
        manager.base.pd=endpoint.clone();manager.base.upstream="mysql://root@127.0.0.1:4000".into();manager.base.status="http://127.0.0.1:10080".into();manager.base.downstream="mysql://root@127.0.0.1:3306".into();
        manager.base.sorter_dir=Some(manager.directory.join("sorter"));manager.base.authority=Some(presence.authority()?);manager.fatal=fatal.clone();
        manager.manifest.binding=Binding {kernel:crate::kernel::Kind::compiled(),upstream:super::super::endpoint(&manager.base.upstream)?,downstream:super::super::endpoint(&manager.base.downstream)?,pd:super::super::endpoint(&endpoint)?,status:super::super::endpoint(&manager.base.status)?,cluster_id:pd.cluster_id,cdc_cluster_id:tag.clone()};
        manager.shared=Some(presence.manifest(&tag,pd.cluster_id));
        let mut next=manager.manifest.clone();
        for e in [user.clone(),system.clone(),native_user.clone(),native_system.clone()] {next.feeds.insert(e.storage_key(),e);}
        manager.persist(next).await?;
        ensure!(manager.manifest.feeds.len()==4&&manager.manifest.scoped_identity_version==Some(1),"same-name manifest not committed");
        let user_record=manager.native_record(&native_user_slot).await?.context("user native record absent")?;
        let system_record=manager.native_record(&native_system_slot).await?.context("SYSTEM native record absent")?;
        ensure!(user_record.key==format!("/tidb/cdc/{tag}/keyspace1/changefeed/info/native-same").as_bytes()&&system_record.key==format!("/tidb/cdc/{tag}/SYSTEM/changefeed/info/native-same").as_bytes(),"native scoped lookup path mismatch");
        for (e,record) in [(&native_user,&user_record),(&native_system,&system_record)] {
            let raw:Value=serde_json::from_slice(record.value.as_deref().context("native record missing")?)?;
            ensure!(raw["id"]["display"]["name"]=="native-same"&&raw["id"]["display"]["keyspace"]==e.keyspace_name()&&raw["keyspace-id"]==e.keyspace_id(),"native embedded identity mismatch");
        }
        let user_feed=manager.key(&user_slot);let system_feed=manager.key(&system_slot);ensure!(user_feed!=system_feed,"SQL checkpoint namespaces collided");
        let mut up=MySqlConnection::connect("mysql://root@127.0.0.1:4000").await?;
        let mut sys=MySqlConnection::connect("mysql://root@127.0.0.1:4100").await?;
        let mut down=MySqlConnection::connect("mysql://root@127.0.0.1:3306").await?;
        for (source,db,delta) in [(&mut up,"x209_user",0),(&mut sys,"x209_system",100)] {
            for connection in [&mut *source,&mut down] {
                connection.execute(format!("CREATE DATABASE {db}").as_str()).await?;
                connection.execute(format!("CREATE TABLE {db}.items(id BIGINT PRIMARY KEY,v BIGINT NOT NULL)").as_str()).await?;
            }
            sqlx::query(&format!("INSERT INTO {db}.items VALUES(1,?),(2,?)")).bind(11+delta).bind(12+delta).execute(&mut *source).await?;
        }
        let mut user_run=Running::start(&manager,&user_slot).await?;
        let user_start=user_run.wait(&mut down,&user.table,&user_feed,0,&[(1,11),(2,12)]).await?;
        let mut system_run=Running::start(&manager,&system_slot).await?;
        let system_start=system_run.wait(&mut down,&system.table,&system_feed,0,&[(1,111),(2,112)]).await?;
        for (source,db,delta) in [(&mut up,"x209_user",0),(&mut sys,"x209_system",100)] {
            let mut tx=source.begin().await?;
            sqlx::query(&format!("INSERT INTO {db}.items VALUES(3,?)")).bind(13+delta).execute(&mut *tx).await?;
            sqlx::query(&format!("UPDATE {db}.items SET v=? WHERE id=1")).bind(21+delta).execute(&mut *tx).await?;
            tx.execute(format!("DELETE FROM {db}.items WHERE id=2").as_str()).await?;tx.commit().await?;
        }
        let boundary=tso(&mut pd).await?;
        let user_cp=user_run.wait(&mut down,&user.table,&user_feed,boundary,&[(1,21),(3,13)]).await?;
        let system_cp=system_run.wait(&mut down,&system.table,&system_feed,boundary,&[(1,121),(3,113)]).await?;
        ensure!(user_cp>user_start&&system_cp>system_start,"same-name checkpoints did not advance");
        user_run.stop().await?;
        let stopped_user_cp:u64=sqlx::query_scalar("SELECT ts FROM tidb_cdc.checkpoints WHERE feed=?").bind(&user_feed).fetch_one(&mut down).await?;
        ensure!(stopped_user_cp>=user_cp,"stopped worker checkpoint regressed");
        let user_cp=stopped_user_cp;
        let mut removed=manager.manifest.clone();removed.feeds.remove(&user_slot);removed.feeds.remove(&native_user_slot);manager.persist(removed).await?;
        let shared=manager.shared.as_ref().context("manifest store absent")?;
        ensure!(shared.read_record(user_record.key.clone()).await?.value.is_none(),"removed scope native metadata retained");
        ensure!(shared.read_record(system_record.key.clone()).await?.value==system_record.value,"deleting user metadata changed SYSTEM native record");
        sys.execute("UPDATE x209_system.items SET v=122 WHERE id=1").await?;let after=tso(&mut pd).await?;
        let advanced=system_run.wait(&mut down,&system.table,&system_feed,after,&[(1,122),(3,113)]).await?;system_run.stop().await?;
        let unchanged:u64=sqlx::query_scalar("SELECT ts FROM tidb_cdc.checkpoints WHERE feed=?").bind(&user_feed).fetch_one(&mut down).await?;
        println!("NEXTGEN_FEED_IDENTITY_REMOVAL stopped_user_checkpoint={user_cp} after_system_update={unchanged} system_before={system_cp} system_after={advanced}");
        ensure!(unchanged==user_cp&&advanced>system_cp,"scope removal changed the other checkpoint namespace");
        let directory=manager.directory.clone();let base=manager.base.clone();drop(manager);
        let lock=OpenOptions::new().write(true).open(directory.join("controller.lock"))?;lock.try_lock()?;
        let mut recovered=Manager::open(base,directory.clone(),fatal.clone(),"127.0.0.1:1".into(),tag.clone(),&presence,lock).await?;
        ensure!(recovered.manifest.scoped_identity_version==Some(1)&&recovered.manifest.feeds.len()==2&&recovered.manifest.feeds.contains_key(&system_slot)&&!recovered.manifest.feeds.contains_key(&user_slot),"reopened manager lost composite manifest identity");
        ensure!(recovered.key(&system_slot)==system_feed,"runtime identity changed on recovery");
        ensure!(recovered.native_record(&native_system_slot).await?.context("recovered native metadata absent")?.value==system_record.value,"native metadata changed on recovery");
        let mut resumed=Running::start(&recovered,&system_slot).await?;
        sys.execute("UPDATE x209_system.items SET v=123 WHERE id=1").await?;let after=tso(&mut pd).await?;
        let resumed_cp=resumed.wait(&mut down,&system.table,&system_feed,after,&[(1,123),(3,113)]).await?;resumed.stop().await?;
        ensure!(resumed_cp>advanced,"recovered scoped worker did not advance");
        let actual:Vec<(i64,i64)>=sqlx::query_as("SELECT CAST(id AS SIGNED),CAST(v AS SIGNED) FROM x209_user.items ORDER BY id").fetch_all(&mut down).await?;
        ensure!(actual==[(1,21),(3,13)],"SYSTEM activity changed user target data");
        drop(recovered);fs::remove_dir_all(directory)?;presence.close().await;
        println!("NEXTGEN_FEED_IDENTITY user_id={} system_id={} same_name=same target_sql=3306 user_checkpoint={user_cp} system_checkpoint={system_cp} after_remove={advanced} resumed={resumed_cp} scoped_manifest_version=1 native_paths_isolated=true shared_sink_checkpoints_isolated=true user_removed_system_continued=true manager_reopened=true local_source_engines=true snapshots=4 dml=8",user_scope.id,system_scope.id);
        Ok(())
    }.await;
        result.unwrap();
    }
}

#[cfg(test)]
mod tests {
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
}
