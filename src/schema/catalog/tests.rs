    use super::*;
    #[tokio::test]
    #[ignore = "requires VALIDATION_TEST_TARGET and VALIDATION_TEST_STATUS real TiDB"]
    async fn range_validation_checks_its_table_and_coordinator_checks_all_tables() {
        let url = std::env::var("VALIDATION_TEST_TARGET").unwrap();
        let status = std::env::var("VALIDATION_TEST_STATUS").unwrap();
        let mut down = crate::sql_sink::connect(&url).await.unwrap();
        crate::worker::metadata(&mut down).await.unwrap();
        let db = format!("scope_{}", uuid::Uuid::new_v4().simple());
        down.execute(
            format!(
                "CREATE DATABASE {};CREATE TABLE {}.a(id INT PRIMARY KEY,v INT)",
                quote(&db),
                quote(&db)
            )
            .as_str(),
        )
        .await
        .unwrap();
        let table = crate::worker::source_schema(
            &mut down,
            &reqwest::Client::new(),
            &format!("{}/schema/{db}/a", status.trim_end_matches('/')),
            &db,
            "a",
            false,
        )
        .await
        .unwrap();
        let mut schema: Value = serde_json::from_str(&table.fingerprint).unwrap();
        schema["id"] = (table.id + 1).into();
        schema["table_name"] = "absent".into();
        schema["name"] = json!({"O":"absent","L":"absent"});
        let absent = Table::from_value(&schema, &db, "absent").unwrap();
        let mut catalog = Catalog {
            catalog_version: 1,
            table_route: Default::default(),
            filter: Spec {
                rules: vec!["*.*".into()],
                case_sensitive: false,
            },
            force_replicate: false,
            next_key: 0,
            tables: Vec::new(),
            views: Vec::new(),
        };
        catalog.add(&table).unwrap();
        catalog.add(&absent).unwrap();
        let (_stop, mut control) = Control::new(url);
        let feed = format!("validation:{}", uuid::Uuid::new_v4());
        assert!(catalog
            .validate_target(&mut down, &feed, &control, false, 0)
            .await
            .is_err());
        control.target_validation_table = Some(table.id);
        catalog
            .validate_target(&mut down, &feed, &control, false, 0)
            .await
            .unwrap();
        control.target_validation_table = Some(absent.id);
        assert!(catalog
            .validate_target(&mut down, &feed, &control, false, 0)
            .await
            .is_err());
        control.target_validation_table = Some(absent.id + 1);
        assert!(catalog
            .validate_target(&mut down, &feed, &control, false, 0)
            .await
            .unwrap_err()
            .to_string()
            .contains("absent from catalog"));
        control.target_validation_table = Some(table.id);
        down.execute(format!("DROP TABLE {}.a", quote(&db)).as_str())
            .await
            .unwrap();
        assert!(catalog
            .validate_target(&mut down, &feed, &control, false, 0)
            .await
            .is_err());
        down.execute(format!("DROP DATABASE {}", quote(&db)).as_str())
            .await
            .unwrap();
    }
    #[test]
    fn parsed_catalog_tables_follow_schema_flags_clones_and_persisted_metadata() {
        let (mut catalog, _) = cycle();
        let cold = serde_json::to_vec(&catalog).unwrap();
        let original = catalog.tables[0].table().unwrap();
        assert_eq!(serde_json::to_vec(&catalog).unwrap(), cold);
        let mut changed = catalog.clone();
        changed.tables[0].schema["db_name"] = json!("OtherDB");
        changed.tables[0].schema["table_name"] = json!("renamed");
        changed.tables[0].deferred_validation = true;
        changed.tables[0].filtered_data = true;
        let table = changed.tables[0].table().unwrap();
        assert_eq!((&*table.db, &*table.name), ("OtherDB", "renamed"));
        assert!(table.deferred_validation && table.filtered_data);
        assert_eq!(
            catalog.tables[0].table().unwrap().fingerprint,
            original.fingerprint
        );
        let restored: Catalog =
            serde_json::from_slice(&serde_json::to_vec(&changed).unwrap()).unwrap();
        assert_eq!(
            restored.tables[0].table().unwrap().fingerprint,
            table.fingerprint
        );
        // A populated cache cannot conceal invalid replacement metadata.
        changed.tables[0].schema = json!({});
        assert!(changed.tables[0].table().is_err());
        changed.tables[0].set(&original).unwrap();
        changed.tables[0].deferred_validation = false;
        changed.tables[0].filtered_data = false;
        assert_eq!(
            changed.tables[0].table().unwrap().fingerprint,
            original.fingerprint
        );
        catalog.tables[0].set(&table).unwrap();
        catalog.tables[0].deferred_validation = true;
        catalog.tables[0].filtered_data = true;
        assert_eq!(
            catalog.tables[0].table().unwrap().fingerprint,
            table.fingerprint
        );
    }

    #[tokio::test]
    #[ignore = "requires a disposable SQL target via HISTORY_TEST_DOWNSTREAM"]
    async fn retained_catalog_reads_versions_and_rejects_only_below_the_floor() {
        let mut down = MySqlConnection::connect(&std::env::var("HISTORY_TEST_DOWNSTREAM").unwrap())
            .await
            .unwrap();
        worker::metadata(&mut down).await.unwrap();
        let feed = format!("history-test:{}", uuid::Uuid::new_v4());
        let mut catalog = Catalog {
            catalog_version: 1,
            table_route: Default::default(),
            filter: Spec {
                rules: vec!["test.*".into()],
                case_sensitive: true,
            },
            force_replicate: false,
            next_key: 1,
            tables: vec![],
            views: Vec::new(),
        };
        for ts in [100u64, 200] {
            sqlx::query("INSERT INTO tidb_cdc.schema_history VALUES(?,?,?)")
                .bind(&feed)
                .bind(ts)
                .bind(serde_json::to_string(&catalog).unwrap())
                .execute(&mut down)
                .await
                .unwrap();
            catalog.next_key += 1;
        }
        for (requested, next_key) in [(100, 1), (199, 1), (200, 2), (300, 2)] {
            assert_eq!(
                physical_catalog(&mut down, &feed, requested)
                    .await
                    .unwrap()
                    .next_key,
                next_key
            );
        }
        let error = physical_catalog(&mut down, &feed, 99).await.err().unwrap();
        let error = error.downcast_ref::<SnapshotLostByGc>().unwrap();
        assert_eq!((error.requested, error.floor), (99, 100));
        sqlx::query("DELETE FROM tidb_cdc.schema_history WHERE feed=?")
            .bind(&feed)
            .execute(&mut down)
            .await
            .unwrap();
    }

    #[tokio::test]
    #[ignore = "requires a disposable MySQL target and live PD/STATUS via MIXED_TEST_* variables"]
    async fn mixed_tso_commits_rows_with_intent_and_never_replays_them_after_ddl() {
        mixed_tso_recovery(false).await;
    }
    #[tokio::test]
    #[ignore = "requires disposable MySQL plus MIXED_TEST_PD and MIXED_TEST_STATUS"]
    async fn dispatched_mixed_tso_preserves_rows_and_intent_across_post_ddl_metadata_failure() {
        mixed_tso_recovery(true).await;
    }
    #[allow(clippy::too_many_arguments)]
    async fn apply_probe(
        engine: &mut Multi,
        dispatched: bool,
        before: &Catalog,
        ts: u64,
        job: Value,
        witness: Option<Witness>,
        replay: bool,
        pipeline: Option<&mut crate::pipeline::Pipeline>,
        control: &mut Control,
    ) -> Result<Catalog> {
        if !dispatched {
            return engine
                .apply(before, ts, job, witness, replay, pipeline, control)
                .await;
        }
        let spare = MySqlConnection::connect(&engine.config.downstream).await?;
        let down = std::mem::replace(&mut engine.down, spare);
        Multi::apply_dispatched(
            engine.config.clone(),
            engine.feed.clone(),
            down,
            Pd::connect(&engine.config.pd).await?,
            Table::from_value(
                &serde_json::from_str::<Value>(&engine.jobs.fingerprint)?,
                "",
                "",
            )?,
            before,
            ts,
            job,
            witness,
            replay,
            pipeline,
            control,
        )
        .await
        .map(|(catalog, _)| catalog)
    }
    async fn mixed_tso_recovery(dispatched: bool) {
        // Native schema fixture plus a deterministic rowcodec-v2 event. The
        // MySQL trigger fails only the post-DDL metadata transaction, after
        // the row+intent transaction and the implicit DDL commit have succeeded.
        let target = std::env::var("MIXED_TEST_TARGET").unwrap();
        let pd_url = std::env::var("MIXED_TEST_PD").unwrap();
        let status = std::env::var("MIXED_TEST_STATUS").unwrap();
        let mut down = MySqlConnection::connect(&target).await.unwrap();
        crate::configure_session(&mut down).await.unwrap();
        worker::metadata(&mut down).await.unwrap();
        let mut pd = Pd::connect(&pd_url).await.unwrap();
        let (physical, logical) = pd.tso().await.unwrap();
        let ts = ((physical as u64) << 18) | logical as u64;
        let token = uuid::Uuid::new_v4().simple().to_string();
        let db = format!("mixed_{token}");
        let feed = format!("{}:managed:{token}:fixture", pd.cluster_id);
        let mut job: Value =
            serde_json::from_str(include_str!("../../../tests/fixtures/add-column-job.json")).unwrap();
        job["schema_name"] = json!(db);
        job["query"] = json!(format!(
            "ALTER TABLE {}.items ADD COLUMN added INT NOT NULL DEFAULT 7",
            quote(&db)
        ));
        let mut info = job["binlog"]["TableInfo"].clone();
        info["cols"].as_array_mut().unwrap().truncate(2);
        let table = Table::from_value(&info, &db, "items").unwrap();
        down.execute(format!("CREATE DATABASE {}", quote(&db)).as_str())
            .await
            .unwrap();
        down.execute(table.create_sql(0).unwrap().as_str())
            .await
            .unwrap();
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
            views: Vec::new(),
        };
        catalog.add(&table).unwrap();
        for (name, schema) in [
            (&feed, serde_json::to_string(&catalog).unwrap()),
            (&child(&feed, 1), table.fingerprint.clone()),
        ] {
            sqlx::query("INSERT INTO tidb_cdc.checkpoints VALUES(?,?,?)")
                .bind(name)
                .bind(ts - 1)
                .bind(schema)
                .execute(&mut down)
                .await
                .unwrap();
        }
        let http = reqwest::Client::new();
        let jobs = Table::load(
            &http,
            &format!("{status}/schema/mysql/tidb_ddl_job"),
            "mysql",
            "tidb_ddl_job",
        )
        .await
        .unwrap();
        let mut config = Config::from_env().unwrap();
        config.downstream = target;
        config.pd = pd_url;
        config.status = status;
        let mut engine = Multi {
            config,
            filter: catalog.filter.compile().unwrap(),
            feed: feed.clone(),
            pd,
            down,
            jobs,
            mq: None,
            source_resume: None,
            mq_scheduler: Default::default(),
        };
        let (_stop, mut control) = Control::new("mysql://root@127.0.0.1:1".into());
        let temporary = std::env::temp_dir().join(format!("mixed-{token}"));
        let mut pipeline = crate::pipeline::Pipeline::new(
            [1],
            ts - 1,
            &feed,
            &temporary,
            crate::sorter::Spec::default(),
            Default::default(),
        )
        .await
        .unwrap();
        for (id, payload) in [(1u64, b"before"), (2, b"second")] {
            let mut key = table.prefix.clone();
            key.extend_from_slice(&(id ^ (1 << 63)).to_be_bytes());
            let mut value = vec![128, 0, 1, 0, 0, 0, 2, 6, 0];
            value.extend_from_slice(payload);
            pipeline
                .store
                .committed(&crate::cdcpb::event::Row {
                    r#type: crate::cdcpb::event::LogType::Committed as i32,
                    op_type: 1,
                    key,
                    value,
                    start_ts: ts - 2,
                    commit_ts: ts,
                    ..Default::default()
                })
                .await
                .unwrap();
        }
        let row_trigger = format!("row_fault_{token}");
        engine.down.execute(format!("CREATE TRIGGER {}.{} BEFORE INSERT ON {}.items FOR EACH ROW BEGIN IF NEW.id=2 THEN SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='owned mixed TSO row fault'; END IF; END",quote(&db),quote(&row_trigger),quote(&db)).as_str()).await.unwrap();
        let error = apply_probe(
            &mut engine,
            dispatched,
            &catalog,
            ts,
            job.clone(),
            None,
            false,
            Some(&mut pipeline),
            &mut control,
        )
        .await
        .err()
        .unwrap();
        assert!(
            error.to_string().contains("owned mixed TSO row fault"),
            "{error:#}"
        );
        let count: i64 = sqlx::query_scalar(&format!("SELECT COUNT(*) FROM {db}.items"))
            .fetch_one(&mut engine.down)
            .await
            .unwrap();
        assert_eq!(count, 0);
        let count: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM tidb_cdc.pending_ddl WHERE feed=?")
                .bind(&feed)
                .fetch_one(&mut engine.down)
                .await
                .unwrap();
        assert_eq!(count, 0);
        engine
            .down
            .execute(format!("DROP TRIGGER {}.{}", quote(&db), quote(&row_trigger)).as_str())
            .await
            .unwrap();
        let trigger = format!("fault_{token}");
        engine.down.execute(format!("CREATE TRIGGER tidb_cdc.{} BEFORE INSERT ON tidb_cdc.schema_history FOR EACH ROW BEGIN IF NEW.feed='{}' AND NEW.ts={} THEN SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='owned mixed TSO metadata fault'; END IF; END",quote(&trigger),feed,ts).as_str()).await.unwrap();
        let error = apply_probe(
            &mut engine,
            dispatched,
            &catalog,
            ts,
            job.clone(),
            None,
            false,
            Some(&mut pipeline),
            &mut control,
        )
        .await
        .err()
        .unwrap();
        assert!(
            error.to_string().contains("owned mixed TSO metadata fault"),
            "{error:#}"
        );
        let row: (String, i32) = sqlx::query_as(&format!(
            "SELECT CAST(v AS CHAR),added FROM {db}.items WHERE id=1"
        ))
        .fetch_one(&mut engine.down)
        .await
        .unwrap();
        assert_eq!(row, ("before".into(), 7));
        let cp: u64 = sqlx::query_scalar("SELECT ts FROM tidb_cdc.checkpoints WHERE feed=?")
            .bind(&feed)
            .fetch_one(&mut engine.down)
            .await
            .unwrap();
        assert_eq!(cp, ts - 1);
        let pending: u64 = sqlx::query_scalar("SELECT ts FROM tidb_cdc.pending_ddl WHERE feed=?")
            .bind(&feed)
            .fetch_one(&mut engine.down)
            .await
            .unwrap();
        assert_eq!(pending, ts);
        engine
            .down
            .execute(format!("DROP TRIGGER tidb_cdc.{}", quote(&trigger)).as_str())
            .await
            .unwrap();
        engine
            .down
            .execute(format!("UPDATE {db}.items SET v='repaired',added=77 WHERE id=1").as_str())
            .await
            .unwrap();
        // Reconnect exactly as recovery does. Reapplying the old two-column
        // row would overwrite v and reset the new added column to its default.
        engine.down = MySqlConnection::connect(&engine.config.downstream)
            .await
            .unwrap();
        crate::configure_session(&mut engine.down).await.unwrap();
        let (_, prepared) = load(&mut engine.down, &feed).await.unwrap();
        apply_probe(
            &mut engine,
            dispatched,
            &prepared,
            ts,
            job,
            None,
            true,
            None,
            &mut control,
        )
        .await
        .unwrap();
        let row: (String, i32) = sqlx::query_as(&format!(
            "SELECT CAST(v AS CHAR),added FROM {db}.items WHERE id=1"
        ))
        .fetch_one(&mut engine.down)
        .await
        .unwrap();
        assert_eq!(row, ("repaired".into(), 77));
        let cp: u64 = sqlx::query_scalar("SELECT ts FROM tidb_cdc.checkpoints WHERE feed=?")
            .bind(&feed)
            .fetch_one(&mut engine.down)
            .await
            .unwrap();
        assert_eq!(cp, ts);
        let pending: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM tidb_cdc.pending_ddl WHERE feed=?")
                .bind(&feed)
                .fetch_one(&mut engine.down)
                .await
                .unwrap();
        assert_eq!(pending, 0);
        engine
            .down
            .execute(format!("DROP DATABASE {}", quote(&db)).as_str())
            .await
            .unwrap();
        drop(pipeline);
        std::fs::remove_dir_all(temporary).unwrap();
    }
    #[test]
    fn recover_reuses_absent_members_and_discovers_flashback_destinations() {
        let (mut catalog, mut job) = cycle();
        let mut info = infos(&job)[0].clone();
        info["name"] = json!({"O":"a","L":"a"});
        catalog.tables.truncate(1);
        catalog.tables[0]
            .set(&Table::absent("catcycleprobe", "a"))
            .unwrap();
        let filter = catalog.filter.compile().unwrap();
        job["type"] = json!(25);
        job["query"] = json!("RECOVER TABLE a");
        job["binlog"]["MultipleTableInfos"] = json!([]);
        job["binlog"]["TableInfo"] = info.clone();
        let changes = plan(&mut catalog.clone(), &filter, &job, 100).unwrap();
        assert_eq!(changes.len(), 1);
        assert_eq!(changes[0].key, catalog.tables[0].key);
        assert_eq!(changes[0].ddl.query, "RECOVER TABLE a");
        assert_eq!(changes[0].ddl.table.id, info["id"].as_i64().unwrap());
        job["query"] = json!("/* upstream */ recover /* comment */ table BY JOB 123");
        assert!(plan(&mut catalog.clone(), &filter, &job, 100)
            .err()
            .unwrap()
            .to_string()
            .contains("source-to-target DDL job mapping"));
        job["query"] = json!("FLASHBACK TABLE a TO recovered");
        job["binlog"]["TableInfo"]["name"] = json!({"O":"recovered","L":"recovered"});
        let changes = plan(&mut catalog, &filter, &job, 101).unwrap();
        assert_eq!(changes.len(), 1);
        assert_ne!(changes[0].key, catalog.tables[0].key);
        assert_eq!(changes[0].ddl.table.name, "recovered");
        assert_eq!(changes[0].ddl.query, "FLASHBACK TABLE a TO recovered");
        let original = serde_json::to_value(&catalog).unwrap();
        for kind in [49, 50, 51, 52, 53, 54, 55, 56] {
            job["type"] = json!(kind);
            assert!(plan(&mut catalog, &filter, &job, 102).unwrap().is_empty());
            assert_eq!(serde_json::to_value(&catalog).unwrap(), original);
        }
    }
    #[test]
    fn recover_schema_reuses_absent_members_and_restores_only_selected_metadata() {
        let (mut catalog, cycle_job) = cycle();
        catalog.tables.clear();
        let slot = catalog.add(&Table::absent("common_1", "b")).unwrap();
        catalog.filter.rules = vec!["common_1.b".into(), "common_1.v1".into()];
        let views: Vec<Value> =
            serde_json::from_str(include_str!("../../../tests/fixtures/view-ddl-jobs.json"))
                .unwrap();
        let tables = infos(&cycle_job);
        let job = json!({
            "type":63, "schema_name":"common_1", "query":"FLASHBACK DATABASE common_1",
            "binlog":{
                "DBInfo":{"db_name":{"O":"common_1","L":"common_1"}},
                "MultipleTableInfos":[tables[0],tables[1],views[0]["binlog"]["TableInfo"]]
            }
        });
        let filter = catalog.filter.compile().unwrap();
        let changes = plan(&mut catalog, &filter, &job, 100).unwrap();
        assert_eq!(changes.len(), 1);
        assert_eq!(changes[0].key, slot);
        assert!(changes[0].ddl.job["binlog"]["MultipleTableInfos"].is_null());
        let mut after = catalog.after_changes(&changes).unwrap();
        assert_eq!(after.tables.len(), 1);
        assert_eq!(after.tables[0].table().unwrap().name, "b");
        assert_eq!(after.views.len(), 1);
        assert_eq!(
            crate::view_ddl::name(&after.views[0]).unwrap(),
            ("common_1", "v1")
        );
        assert!(plan(&mut after, &filter, &job, 101).is_err());
    }

    #[test]
    fn view_rename_advances_source_names_and_respects_delivery_filter() {
        let (mut catalog, _) = cycle();
        catalog.tables.clear();
        let views: Vec<Value> =
            serde_json::from_str(include_str!("../../../tests/fixtures/view-ddl-jobs.json"))
                .unwrap();
        catalog.views.push(views[0].clone());
        let mut info = views[0]["binlog"]["TableInfo"].clone();
        info["name"] = json!({"O":"renamed","L":"renamed"});
        let job = json!({"type":14,"schema_name":"common_1","table_id":info["id"],
            "query":"RENAME TABLE common_1.v1 TO common_1.renamed",
            "binlog":{"TableInfo":info}});
        let filter = catalog.filter.compile().unwrap();
        let mut next = catalog.clone();
        assert!(plan(&mut next, &filter, &job, 100).unwrap().is_empty());
        assert!(next.tables.is_empty());
        assert_eq!(crate::view_ddl::name(&next.views[0]).unwrap().1, "renamed");
        let engine = crate::event_filter::Engine::default();
        let selected = debezium_rename::selected_views(&catalog, &job, &engine, None).unwrap();
        let events = debezium_rename::prepare(&job, &[], &selected, &next.table_route).unwrap();
        assert_eq!(events.len(), 1);
        assert_eq!(
            events[0].query,
            "RENAME TABLE `common_1`.`v1` TO `common_1`.`renamed`;"
        );
        assert_eq!(events[0].view.as_ref().unwrap(), &info);
        let engine = crate::event_filter::Spec {
            event_filters: vec![crate::event_filter::Rule {
                matcher: vec!["common_1.v1".into()],
                ignore_event: vec!["rename table".into()],
                ..Default::default()
            }],
            ..Default::default()
        }
        .compile()
        .unwrap();
        let selected =
            debezium_rename::selected_views(&catalog, &job, &engine, Some(&mut next)).unwrap();
        assert!(selected.is_empty());
        let saved: Catalog = serde_json::from_value(serde_json::to_value(next).unwrap()).unwrap();
        assert_eq!(
            debezium_rename::delivered_view_name(&saved.views[0])
                .unwrap()
                .1,
            "v1"
        );
        assert_eq!(crate::view_ddl::name(&saved.views[0]).unwrap().1, "renamed");
    }

    fn cycle() -> (Catalog, Value) {
        let fixture: Value =
            serde_json::from_str(include_str!("../../../tests/fixtures/catalog-rename-cycle.json"))
                .unwrap();
        let job = fixture["job"].clone();
        let all = infos(&job);
        let mut catalog = Catalog {
            catalog_version: 1,
            table_route: Default::default(),
            filter: Spec {
                rules: vec!["*.*".into()],
                case_sensitive: true,
            },
            next_key: 1,
            tables: Vec::new(),
            views: Vec::new(),
            force_replicate: false,
        };
        for (info, name) in [(all[0], "a"), (all[1], "b")] {
            catalog
                .add(&Table::from_value(info, "catcycleprobe", name).unwrap())
                .unwrap();
        }
        (catalog, job)
    }
    #[test]
    fn source_create_tables_matches_native_events_before_and_after_filtering() {
        use base64::{engine::general_purpose::STANDARD, Engine};
        let fixture: Value =
            serde_json::from_str(include_str!("../../../tests/fixtures/create-tables-native.json"))
                .unwrap();
        let mut compared = 0;
        for sample in fixture["cases"].as_array().unwrap() {
            let job = &sample["job"];
            let events = sample["events"].as_array().unwrap();
            let ts = job["binlog"]["FinishedTS"].as_u64().unwrap();
            for filtered in [false, true] {
                let expected = events
                    .iter()
                    .enumerate()
                    .filter(|(i, _)| !filtered || i % 2 == 1)
                    .map(|(_, e)| e)
                    .collect::<Vec<_>>();
                let (mut catalog, _) = cycle();
                catalog.tables.clear();
                catalog.filter.rules = expected
                    .iter()
                    .map(|e| {
                        format!(
                            "{}.{}",
                            e["db"].as_str().unwrap(),
                            e["table"].as_str().unwrap()
                        )
                    })
                    .collect();
                let filter = catalog.filter.compile().unwrap();
                let mut sql_catalog = catalog.clone();
                let changes = plan_source(&mut catalog, &filter, job, ts).unwrap();
                assert_eq!(changes.len(), expected.len());
                for (change, event) in changes.iter().zip(expected) {
                    let ddl = &change.ddl;
                    assert_eq!(ddl.job, *job, "retain original job for recovery");
                    assert_eq!(ddl.table.db, event["db"].as_str().unwrap());
                    assert_eq!(ddl.table.name, event["table"].as_str().unwrap());
                    assert_eq!(ddl.query, event["source_query"].as_str().unwrap());
                    let frame = crate::open::Frame::ddl(
                        &ddl.table.db,
                        &ddl.table.name,
                        ts,
                        event["kind"].as_u64().unwrap(),
                        &ddl.query,
                    )
                    .unwrap();
                    let packet =
                        crate::open::control(frame, crate::large_message::Compression::None)
                            .unwrap();
                    assert_eq!(
                        packet.key,
                        STANDARD
                            .decode(event["open_key"].as_str().unwrap())
                            .unwrap()
                    );
                    assert_eq!(
                        packet.value,
                        STANDARD
                            .decode(event["open_value"].as_str().unwrap())
                            .unwrap()
                    );
                    if !filtered {
                        compared += 1;
                    }
                }
                // SQL sinks still render each individual CREATE from metadata.
                for change in plan(&mut sql_catalog, &filter, job, ts).unwrap() {
                    let statements = sqlparser::parser::Parser::parse_sql(
                        &sqlparser::dialect::MySqlDialect {},
                        &change.ddl.query,
                    )
                    .unwrap();
                    assert_eq!(statements.len(), 1);
                    assert_eq!(change.ddl.job, *job);
                }
            }
        }
        assert_eq!(compared, 15);
    }

    #[test]
    fn source_catalog_accepts_timestamp_conversion_without_relaxing_sql_replay() {
        for (old_tp, new_tp) in [(7, 12), (12, 7)] {
            let (mut catalog, _) = cycle();
            catalog.tables.truncate(1);
            let mut info = catalog.tables[0].schema.clone();
            info["cols"][1]["type"]["Tp"] = json!(old_tp);
            info["cols"][1]["type"]["Flen"] = json!(19);
            info["cols"][1]["type"]["Decimal"] = json!(0);
            catalog.tables[0]
                .set(&Table::from_value(&info, "", "").unwrap())
                .unwrap();
            info["cols"][1]["type"]["Tp"] = json!(new_tp);
            let job = json!({"type":12,"table_id":info["id"],"schema_name":"catcycleprobe",
                "query":"ALTER TABLE a MODIFY COLUMN n DATETIME", "binlog":{"TableInfo":info}});
            let filter = catalog.filter.compile().unwrap();
            let sql_error = plan(&mut catalog.clone(), &filter, &job, 100)
                .err()
                .unwrap();
            assert!(sql_error.to_string().contains("source session time zone"));
            assert!(relevant_source_job(&catalog, &filter, &job, 100).unwrap());
            assert_eq!(
                ddl_primary(&catalog, &job, 100, true).unwrap(),
                catalog.tables[0].table().unwrap().id
            );
            assert_eq!(
                source_ddl_writer(&catalog, &job, 100).unwrap(),
                catalog.tables[0].table().unwrap().id
            );
            let changes = plan_source(&mut catalog.clone(), &filter, &job, 100).unwrap();
            assert_eq!(changes.len(), 1);
            let next = &changes[0].ddl.table;
            assert_eq!(next.id, catalog.tables[0].table().unwrap().id);
            assert_eq!(next.columns[1].tp, new_tp);
            assert_eq!(changes[0].ddl.query, job["query"].as_str().unwrap());
            let mut malformed = job.clone();
            malformed["binlog"]["TableInfo"]["id"] = json!(999999);
            assert!(plan_source(&mut catalog.clone(), &filter, &malformed, 100).is_err());
            let excluded = Spec {
                rules: vec!["elsewhere.*".into()],
                case_sensitive: true,
            }
            .compile()
            .unwrap();
            let mut empty = catalog.clone();
            empty.tables.clear();
            assert!(!relevant_source_job(&empty, &excluded, &job, 100).unwrap());
        }
    }
    #[test]
    fn bdr_secondary_rename_keeps_source_metadata_and_filtered_data_without_sql_delivery() {
        for role in ["primary", "secondary", ""] {
            let (mut catalog, mut job) = cycle();
            job["bdr_role"] = json!(role);
            let original = job.clone();
            let mut changes = plan(
                &mut catalog,
                &Spec {
                    rules: vec!["*.*".into()],
                    case_sensitive: true,
                }
                .compile()
                .unwrap(),
                &job,
                100,
            )
            .unwrap();
            let ignored =
                delivery(&mut catalog, &mut changes, &job, &Default::default(), true).unwrap();
            assert_eq!(ignored, role != "primary");
            assert_eq!(
                changes.iter().filter(|change| change.execute).count(),
                if role == "primary" { changes.len() } else { 0 }
            );
            assert!(catalog
                .tables
                .iter()
                .all(|member| member.filtered_data && !member.deferred_validation));
            for change in changes {
                catalog
                    .tables
                    .iter_mut()
                    .find(|member| member.key == change.key)
                    .unwrap()
                    .set(&change.ddl.table)
                    .unwrap();
            }
            assert_eq!(job, original);
            let names = catalog
                .tables()
                .unwrap()
                .iter()
                .map(|table| table.name.clone())
                .collect::<std::collections::BTreeSet<_>>();
            assert!(names.contains("a") && names.contains("b"));
        }
    }

    #[test]
    fn delete_filter_does_not_reject_foreign_key_ddl() {
        let (mut catalog, job) = cycle();
        let engine = crate::event_filter::Spec {
            event_filters: vec![crate::event_filter::Rule {
                matcher: vec!["catcycleprobe.a".into()],
                ignore_event: vec!["delete".into()],
                ..Default::default()
            }],
            ..Default::default()
        }
        .compile()
        .unwrap();
        let filter = catalog.filter.compile().unwrap();
        let mut changes = plan(&mut catalog, &filter, &job, 100).unwrap();
        let ddl = json!({"type":10,"query":"ALTER TABLE a DROP FOREIGN KEY fk"});
        delivery(&mut catalog, &mut changes, &ddl, &engine, false).unwrap();
        assert!(!changes.is_empty() && changes.iter().all(|c| c.execute));
    }

    #[test]
    fn ignored_rename_uses_old_name_and_persists_source_schema_and_divergence() {
        let (mut catalog, job) = cycle();
        let engine = crate::event_filter::Spec {
            event_filters: vec![crate::event_filter::Rule {
                matcher: vec!["catcycleprobe.a".into()],
                ignore_event: vec!["rename table".into()],
                ..Default::default()
            }],
            ..Default::default()
        }
        .compile()
        .unwrap();
        let mut changes = plan(
            &mut catalog,
            &Spec {
                rules: vec!["*.*".into()],
                case_sensitive: true,
            }
            .compile()
            .unwrap(),
            &job,
            100,
        )
        .unwrap();
        delivery(&mut catalog, &mut changes, &job, &engine, false).unwrap();
        assert_eq!(changes.iter().filter(|c| !c.execute).count(), 1);
        let key = changes.iter().find(|c| !c.execute).unwrap().key;
        assert_eq!(
            catalog
                .tables
                .iter()
                .find(|m| m.key == key)
                .unwrap()
                .table()
                .unwrap()
                .name,
            "a"
        );
        for change in changes {
            catalog
                .tables
                .iter_mut()
                .find(|m| m.key == change.key)
                .unwrap()
                .set(&change.ddl.table)
                .unwrap();
        }
        let saved: Catalog =
            serde_json::from_slice(&serde_json::to_vec(&catalog).unwrap()).unwrap();
        let member = saved.tables.iter().find(|m| m.key == key).unwrap();
        let table = member.table().unwrap();
        assert_eq!(table.name, "b");
        assert_eq!(member.ignored_rename.as_ref().unwrap().table, "a");
        let mut at_drop = saved.clone();
        let drop = json!({
            "type":2, "schema_name":"catcycleprobe", "query":"DROP DATABASE catcycleprobe"
        });
        let changes = plan(&mut at_drop, &saved.filter.compile().unwrap(), &drop, 101).unwrap();
        let delivered = changes.iter().find(|c| c.key == key).unwrap();
        assert_eq!(delivered.ddl.table.target_name(), "a");
        assert!(
            member.deferred_validation
                && member.filtered_data
                && table.deferred_validation
                && table.filtered_data
        );
        assert_eq!(
            serde_json::from_str::<Value>(&table.fingerprint).unwrap()["ticdc_rs_filtered_data"],
            true
        );
    }
    #[test]
    fn ddl_routing_uses_existing_logical_table_for_cyclic_rename_and_new_id_for_create() {
        let (catalog, job) = cycle();
        let primary = ddl_primary(&catalog, &job, 100, false).unwrap();
        // Native schemastore includes DDLSpanTableID for RENAME; the barrier
        // selects that table-trigger dispatcher, independent of table affinity.
        assert_eq!(ddl_writer(&catalog, &job, 100).unwrap(), 0);
        assert!(catalog
            .tables()
            .unwrap()
            .iter()
            .any(|table| table.id == primary));
        let mut create: Value =
            serde_json::from_str(include_str!("../../../tests/fixtures/add-column-job.json")).unwrap();
        create["type"] = json!(3);
        create["table_id"] = create["binlog"]["TableInfo"]["id"].clone();
        create["schema_name"] = json!("newdb");
        create["query"] = json!("CREATE TABLE newdb.items(id INT PRIMARY KEY)");
        let empty = Catalog {
            tables: vec![],
            next_key: 1,
            ..catalog
        };
        assert_eq!(
            ddl_primary(&empty, &create, 100, false).unwrap(),
            create["table_id"].as_i64().unwrap()
        );
    }
    #[test]
    fn mq_catalog_ddl_writer_keeps_catalog_changes_on_trigger() {
        let (catalog, rename) = cycle();
        let table = catalog.tables[0].table().unwrap();
        let drop_schema = json!({"type":2,"schema_name":"catcycleprobe",
            "query":"DROP DATABASE catcycleprobe",
            "binlog":{"DBInfo":{"db_name":{"O":"catcycleprobe","L":"catcycleprobe"}}}});
        let drop_table = json!({"type":4,"schema_name":"catcycleprobe","table_id":table.id,
            "query":"DROP TABLE catcycleprobe.a",
            "binlog":{"TableInfo":catalog.tables[0].schema.clone()}});
        let mut truncate = json!({"type":11,"schema_name":"catcycleprobe","table_id":table.id,
            "query":"TRUNCATE TABLE catcycleprobe.a",
            "binlog":{"TableInfo":catalog.tables[0].schema.clone()}});
        truncate["binlog"]["TableInfo"]["id"] = json!(table.id + 1000);
        for job in [drop_schema, drop_table, rename, truncate] {
            assert_ne!(ddl_primary(&catalog, &job, 1000, true).unwrap(), 0);
            assert_eq!(source_ddl_writer(&catalog, &job, 1000).unwrap(), 0);
        }
    }
    #[test]
    fn truncate_ddl_routes_to_the_old_table_before_its_physical_id_changes() {
        let (mut catalog, _) = cycle();
        catalog.tables.clear();
        catalog.next_key = 1;
        let mut job: Value =
            serde_json::from_str(include_str!("../../../tests/fixtures/add-column-job.json")).unwrap();
        job["type"] = json!(11);
        job["schema_name"] = json!("routing");
        job["table_id"] = json!(100);
        job["query"] = json!("TRUNCATE TABLE routing.items");
        job["binlog"]["TableInfo"]["name"] = json!({"O":"items","L":"items"});
        let mut old = job["binlog"]["TableInfo"].clone();
        old["id"] = json!(100);
        catalog
            .add(&Table::from_value(&old, "routing", "items").unwrap())
            .unwrap();
        job["binlog"]["TableInfo"]["id"] = json!(200);
        assert_eq!(ddl_primary(&catalog, &job, 1000, false).unwrap(), 100);
        assert_eq!(ddl_writer(&catalog, &job, 1000).unwrap(), 0);
    }
    #[test]
    fn cyclic_rename_uses_last_occurrence_for_each_id_and_final_database() {
        let (mut catalog, mut job) = cycle();
        // The real job contains a -> tmp, b -> a, tmp -> b. Also check the
        // destination schema of the final step rather than the intermediate.
        job["involving_schema_info"][1]["database"] = json!("intermediate");
        job["involving_schema_info"][5]["database"] = json!("destination");
        let filter = catalog.filter.compile().unwrap();
        let changes = plan(&mut catalog, &filter, &job, 100).unwrap();
        assert_eq!(changes.len(), 2);
        assert_eq!(
            (
                changes[0].ddl.table.db.as_str(),
                changes[0].ddl.table.name.as_str()
            ),
            ("destination", "b")
        );
        assert_eq!(
            (
                changes[1].ddl.table.db.as_str(),
                changes[1].ddl.table.name.as_str()
            ),
            ("catcycleprobe", "a")
        );
        assert!(changes.iter().all(|c| c.execute && !c.remove));
    }
    #[test]
    fn schema_mq_events_respect_schema_filters_even_without_any_selected_tables() {
        let filter = Spec {
            rules: vec!["app.t".into(), "!excluded.*".into()],
            case_sensitive: false,
        }
        .compile()
        .unwrap();
        for kind in [1, 2, 26] {
            assert_eq!(
                object_job(&filter, &json!({"type":kind,"schema_name":"APP"})),
                Some("APP")
            );
            for name in ["excluded", "other", "mysql", "tidb_cdc"] {
                assert!(object_job(&filter, &json!({"type":kind,"schema_name":name})).is_none());
            }
        }
        assert!(object_job(&filter, &json!({"type":3,"schema_name":"app"})).is_none());
        let all = Spec {
            rules: vec!["*.*".into()],
            case_sensitive: false,
        }
        .compile()
        .unwrap();
        assert!(object_job(&all, &json!({"type":1,"schema_name":"MySQL"})).is_none());
        let exact = Spec {
            rules: vec!["MiXeD_库.*".into()],
            case_sensitive: true,
        }
        .compile()
        .unwrap();
        for kind in [1, 2, 26] {
            let job = json!({"type":kind,"schema_name":"mixed_库","binlog":{"DBInfo":{"db_name":{"O":"MiXeD_库","L":"mixed_库"}}}});
            assert_eq!(object_job(&exact, &job), Some("MiXeD_库"));
        }
    }
    #[test]
    fn ddl_scope_classification_ignores_other_databases_without_mutating_the_catalog() {
        let (catalog, rename) = cycle();
        let filter = catalog.filter.compile().unwrap();
        let before = serde_json::to_value(&catalog).unwrap();
        let unrelated = json!({"id":501,"type":1,"schema_name":"kafka_other_feed","table_id":0,"query":"CREATE DATABASE kafka_other_feed","state":4});
        assert!(!relevant_job(&catalog, &filter, &unrelated, 100).unwrap());
        assert!(relevant_job(&catalog, &filter, &rename, 100).unwrap());
        assert_eq!(before, serde_json::to_value(&catalog).unwrap());
    }
    #[test]
    fn filter_rename_transitions_and_child_progress_identity() {
        let (mut catalog, job) = cycle();
        catalog.tables.truncate(1);
        let only_old = Spec {
            rules: vec!["catcycleprobe.a".into()],
            case_sensitive: true,
        }
        .compile()
        .unwrap();
        assert!(plan(&mut catalog.clone(), &only_old, &job, 100)
            .err()
            .unwrap()
            .to_string()
            .contains("ErrSyncRenameTableFailed"));
        let error = relevant_job(&catalog, &only_old, &job, 100).unwrap_err();
        assert!(error.is::<Fatal>() && error.is::<SyncRenameTableFailed>());
        let error = ddl_primary(&catalog, &job, 100, false).unwrap_err();
        assert!(error.is::<Fatal>() && error.is::<SyncRenameTableFailed>());
        // A rename out of the filter still renames the target, then stops
        // subscribing to future events under the excluded name.
        let mut single = job.clone();
        single["type"] = json!(14);
        single["schema_name"] = json!("catcycleprobe");
        single["binlog"]["TableInfo"] = job["binlog"]["MultipleTableInfos"][0].clone();
        single["binlog"]["MultipleTableInfos"] = json!([]);
        let changes = plan(&mut catalog, &only_old, &single, 100).unwrap();
        assert_eq!(changes.len(), 1);
        assert!(changes[0].remove && changes[0].execute);
        assert_ne!(child("1:managed:a", 1), child("1:managed:a", 2));
        assert_eq!(
            worker::ddl_sql(&child("1:managed:a", 1), "CREATE TABLE t(id INT)"),
            "/*ticdc-rs:1:managed:a*/ CREATE TABLE t(id INT)"
        );
    }

    #[test]
    fn unsupported_recovery_cannot_silently_add_a_table_without_a_baseline() {
        let (mut catalog, mut job) = cycle();
        catalog.tables.clear();
        job["type"] = json!(42);
        job["schema_name"] = json!("catcycleprobe");
        job["binlog"]["TableInfo"] = job["binlog"]["MultipleTableInfos"][0].clone();
        job["binlog"]["MultipleTableInfos"] = json!([]);
        let filter = catalog.filter.compile().unwrap();
        let error = plan(&mut catalog, &filter, &job, 100).err().unwrap();
        assert!(error
            .to_string()
            .contains("unsupported table-discovery DDL 42"));
        assert!(catalog.tables.is_empty());
    }
    #[test]
    fn legacy_catalog_omits_force_mode_and_forced_renames_retain_it() {
        let (mut catalog, job) = cycle();
        let saved = serde_json::to_value(&catalog).unwrap();
        assert!(saved.get("force_replicate").is_none());
        let restored: Catalog = serde_json::from_value(saved).unwrap();
        assert!(!restored.force_replicate);
        catalog.force_replicate = true;
        for member in &mut catalog.tables {
            let old = member.table().unwrap();
            let forced = Table::from_value_mode(&member.schema, &old.db, &old.name, true).unwrap();
            member.set(&forced).unwrap();
        }
        let filter = catalog.filter.compile().unwrap();
        let changes = plan(&mut catalog, &filter, &job, 100).unwrap();
        assert_eq!(changes.len(), 2);
        assert!(changes
            .iter()
            .all(|change| change.ddl.table.force_replicate));
    }
