    use super::*;
    use crate::redo::{apply, archive};
    use serde_json::json;
    use sqlx::{Connection, Executor};

    #[test]
    fn redo_collector_metadata_preserves_legacy_state_and_round_trips_zero_update_and_removal() {
        let catalog = Catalog {
            catalog_version: 1,
            filter: Spec {
                rules: vec!["test.*".into()],
                case_sensitive: true,
            },
            table_route: Default::default(),
            force_replicate: false,
            next_key: 1,
            tables: vec![],
            views: vec![],
        };
        let legacy = json!({"cluster_id":7,"catalog":catalog,"baseline":10,"source_ts":20,
            "snapshot":false,"bootstrapped":true,"snapshot_done":true,"table":0,"partition":0,
            "cursor":null,"limit":256,"copied":0,"delivery_binding":null,"owner":null,"reservations":[]});
        let mut state: State = serde_json::from_value(legacy.clone()).unwrap();
        assert_eq!(state.collector_batch_count, None);
        assert_eq!(serde_json::to_value(&state).unwrap(), legacy);
        for count in [0, 3, 8192] {
            state.collector_batch_count = Some(count);
            let encoded = serde_json::to_value(&state).unwrap();
            let mut expected = legacy.clone();
            expected["collector_batch_count"] = json!(count);
            assert_eq!(encoded, expected);
            let restored: State = serde_json::from_value(encoded.clone()).unwrap();
            assert_eq!(restored.collector_batch_count, Some(count));
            // The independent drain reads the same published metadata field.
            assert_eq!(
                crate::source::collector_batch::Spec::redo_count(&encoded["collector_batch_count"])
                    .unwrap(),
                Some(count)
            );
        }
        state.collector_batch_count = None;
        assert_eq!(serde_json::to_value(&state).unwrap(), legacy);
        let mut invalid = legacy;
        invalid["collector_batch_count"] = json!(-1);
        assert!(serde_json::from_value::<State>(invalid.clone()).is_err());
        invalid["collector_batch_count"] = json!(8193);
        assert!(crate::source::collector_batch::Spec::redo_count(
            &invalid["collector_batch_count"]
        )
        .is_err());
    }
    #[tokio::test]
    #[ignore = "requires disposable MySQL and PD/STATUS through MIXED_TEST_* variables"]
    async fn mixed_tso_publication_and_replay_keep_old_rows_before_ddl_through_failure() {
        let target = std::env::var("MIXED_TEST_TARGET").unwrap();
        let mut down = MySqlConnection::connect(&target).await.unwrap();
        crate::configure_session(&mut down).await.unwrap();
        let mut pd = Pd::connect(&std::env::var("MIXED_TEST_PD").unwrap())
            .await
            .unwrap();
        let (physical, logical) = pd.tso().await.unwrap();
        let ts = ((physical as u64) << 18) | logical as u64;
        let token = uuid::Uuid::new_v4().simple().to_string();
        let db = format!("redo_mixed_{token}");
        let mut job: Value =
            serde_json::from_str(include_str!("../../../../tests/fixtures/add-column-job.json")).unwrap();
        job["type"] = json!(12);
        job["schema_name"] = json!(db);
        job["query"] = json!(format!(
            "ALTER TABLE {}.items CHANGE COLUMN v renamed LONGTEXT NULL",
            quote(&db)
        ));
        job["binlog"]["TableInfo"]["cols"]
            .as_array_mut()
            .unwrap()
            .truncate(2);
        let before = Table::from_value(&job["binlog"]["TableInfo"], &db, "items").unwrap();
        job["binlog"]["TableInfo"]["cols"][1]["name"] = json!({"O":"renamed","L":"renamed"});
        down.execute(format!("CREATE DATABASE {}", quote(&db)).as_str())
            .await
            .unwrap();
        down.execute(before.create_sql(0).unwrap().as_str())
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
        catalog.add(&before).unwrap();
        let mut state = State {
            scheduler: None,
            collector_batch_count: None,
            syncpoint: None,
            native_timezone: None,
            integrity: Default::default(),
            event_filter: Default::default(),
            output_raw_change_event: false,
            bdr_mode: false,
            compression: crate::redo::Compression::None,
            cluster_id: pd.cluster_id,
            catalog,
            baseline_databases: None,
            baseline: ts - 1,
            source_ts: ts - 1,
            snapshot: false,
            bootstrapped: true,
            snapshot_done: true,
            table: 0,
            partition: 0,
            cursor: None,
            limit: 256,
            copied: 0,
            delivery_binding: None,
            owner: None,
            reservations: Default::default(),
        };
        let root = std::env::temp_dir().join(format!("redo-mixed-{token}"));
        let mut writer = Writer::open(
            &root,
            Some(Meta::new(ts - 1, serde_json::to_value(&state).unwrap()).unwrap()),
            64 << 20,
        )
        .await
        .unwrap();
        let id = writer.meta.id.clone();
        let pipeline_dir = root.join("sorter");
        let mut pipeline = crate::pipeline::Pipeline::new(
            [1],
            ts - 1,
            &token,
            &pipeline_dir,
            Default::default(),
            Default::default(),
        )
        .await
        .unwrap();
        let mut key = before.prefix.clone();
        key.extend_from_slice(&(1u64 ^ (1 << 63)).to_be_bytes());
        let mut value = vec![128, 0, 1, 0, 0, 0, 2, 6, 0];
        value.extend_from_slice(b"before");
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
        let (_stop, mut control) = Control::new("mysql://root@127.0.0.1:1".into());
        let jobs = Table::load(
            &reqwest::Client::new(),
            &format!(
                "{}/schema/mysql/tidb_ddl_job",
                std::env::var("MIXED_TEST_STATUS").unwrap()
            ),
            "mysql",
            "tidb_ddl_job",
        )
        .await
        .unwrap();
        writer.begin().await.unwrap();
        dml(
            &mut writer,
            &state.catalog.tables().unwrap(),
            state.source_ts,
            ts,
            &mut pipeline,
            &mut down,
            &mut pd,
            &mut control,
            &jobs,
        )
        .await
        .unwrap();
        ddl(
            &mut writer,
            &mut state,
            ts,
            job,
            &mut down,
            &mut pd,
            &mut control,
        )
        .await
        .unwrap();
        let (_progress, progress) = watch::channel(ts - 1);
        publish(&mut writer, &state, ts, &progress).await.unwrap();
        drop(writer);
        drop(pipeline);
        let mut reader = archive::Reader::open(&root).await.unwrap();
        assert_eq!(reader.first(ts - 1, ts).await.unwrap(), Some(ts));
        assert_eq!(reader.mixed_boundary(ts).await.unwrap(), Some(1));
        let records = reader.batch(ts, 0, 1 << 20).await.unwrap();
        assert_eq!(
            records
                .iter()
                .map(|(_, r)| r.kind().unwrap())
                .collect::<Vec<_>>(),
            vec![1, 2, 2]
        );
        let seq = records.last().unwrap().0;
        reader.close().await.unwrap();
        let location = Location::parse(&format!("file://{}", root.display())).unwrap();
        let (_cancel, cancel) = watch::channel(false);
        let options = apply::Options {
            bytes: 1 << 20,
            start: None,
            disk_bytes: 10 << 30,
        };
        apply::once(
            &location,
            &target,
            options,
            Some(ts - 1),
            cancel.clone(),
            None,
            None,
        )
        .await
        .unwrap();
        let trigger = format!("redo_fault_{token}");
        down.execute(format!("CREATE TRIGGER tidb_cdc.{} BEFORE UPDATE ON tidb_cdc.redo_pending FOR EACH ROW BEGIN IF NEW.id='{}' AND NEW.ts={} AND NEW.seq={} AND NEW.done=1 THEN SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='owned redo mixed TSO fault'; END IF; END",quote(&trigger),id,ts,seq).as_str()).await.unwrap();
        let error = apply::once(
            &location,
            &target,
            options,
            None,
            cancel.clone(),
            None,
            None,
        )
        .await
        .err()
        .unwrap();
        assert!(
            format!("{error:#}").contains("owned redo mixed TSO fault"),
            "{error:#}"
        );
        let value: String = sqlx::query_scalar(&format!(
            "SELECT CAST(renamed AS CHAR) FROM {db}.items WHERE id=1"
        ))
        .fetch_one(&mut down)
        .await
        .unwrap();
        assert_eq!(value, "before");
        let cp: u64 = sqlx::query_scalar("SELECT ts FROM tidb_cdc.redo_checkpoints WHERE id=?")
            .bind(&id)
            .fetch_one(&mut down)
            .await
            .unwrap();
        assert_eq!(cp, ts - 1);
        down.execute(format!("DROP TRIGGER tidb_cdc.{}", quote(&trigger)).as_str())
            .await
            .unwrap();
        down.execute(format!("UPDATE {db}.items SET renamed='repaired' WHERE id=1").as_str())
            .await
            .unwrap();
        // Switching from central replay to ranges must adopt the already
        // committed DML prefix, including when later DDL changed its schema.
        let mut ranged = archive::Reader::open(&root).await.unwrap();
        let mut meta = ranged.meta().await.unwrap();
        meta.capture["owner"] = json!(format!("{}:managed:mixed-ranges:{token}", pd.cluster_id));
        let namespace = super::super::ranges::feed(meta.capture["owner"].as_str().unwrap(), &id);
        sqlx::query("INSERT INTO tidb_cdc.redo_range_progress VALUES(?,'enabled',0,X'',X'',?,?)")
            .bind(&namespace)
            .bind(ts - 1)
            .bind(ts - 1)
            .execute(&mut down)
            .await
            .unwrap();
        assert!(super::super::ranges::rows(
            &mut ranged,
            &mut down,
            &meta,
            ts - 1,
            ts,
            Some(1),
            options,
            &cancel,
            None,
            &target,
            &mut std::collections::HashSet::new(),
        )
        .await
        .unwrap());
        let value: String = sqlx::query_scalar(&format!(
            "SELECT CAST(renamed AS CHAR) FROM {db}.items WHERE id=1"
        ))
        .fetch_one(&mut down)
        .await
        .unwrap();
        assert_eq!(value, "repaired");
        ranged.close().await.unwrap();
        sqlx::query("DELETE FROM tidb_cdc.redo_range_progress WHERE feed=?")
            .bind(&namespace)
            .execute(&mut down)
            .await
            .unwrap();
        assert_eq!(
            apply::once(&location, &target, options, None, cancel, None, None)
                .await
                .unwrap(),
            ts
        );
        let value: String = sqlx::query_scalar(&format!(
            "SELECT CAST(renamed AS CHAR) FROM {db}.items WHERE id=1"
        ))
        .fetch_one(&mut down)
        .await
        .unwrap();
        assert_eq!(value, "repaired");
        down.execute(format!("DROP DATABASE {}", quote(&db)).as_str())
            .await
            .unwrap();
        if let Ok(path) = std::env::var("MIXED_TEST_ARCHIVE_PROOF") {
            std::fs::write(path,serde_json::to_vec_pretty(&json!({"archive_id":id,"ts":ts,"kinds":[1,2,2],"retained_archive":root})).unwrap()).unwrap();
        } else {
            std::fs::remove_dir_all(root).unwrap();
        }
    }
