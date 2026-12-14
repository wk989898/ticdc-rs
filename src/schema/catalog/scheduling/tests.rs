    use super::*;

    #[tokio::test]
    async fn table_trigger_drains_every_bounded_ddl_page_before_advancing_resolved() {
        use crate::cdcpb::event::Row;
        let base: Value =
            serde_json::from_str(include_str!("../../../../tests/fixtures/add-column-job.json")).unwrap();
        let mut info = base["binlog"]["TableInfo"].clone();
        info["id"] = json!(145);
        info["name"] = json!({"O":"t","L":"t"});
        let table = Table::from_value(&info, "test", "t").unwrap();
        let mut catalog: Catalog=serde_json::from_value(json!({"catalog_version":1,"filter":{"rules":["test.*"],"case_sensitive":false},"next_key":1,"tables":[],"views":[]})).unwrap();
        catalog.add(&table).unwrap();
        let filter = catalog.filter.compile().unwrap();
        let mut schema = info.clone();
        schema["id"] = json!(1);
        schema["cols"][1]["name"]["O"] = json!("job_meta");
        schema["cols"][1]["id"] = json!(5);
        let jobs = Table::from_value(&schema, "mysql", "tidb_ddl_job").unwrap();
        let root = std::env::temp_dir().join(format!("trigger-pages-{}", uuid::Uuid::new_v4()));
        let mut store = crate::sorter::Store::open(
            &root,
            "trigger-pages",
            crate::sorter::Spec {
                memory_quota_bytes: 1 << 20,
                disk_quota_bytes: 8 << 20,
            },
            Default::default(),
        )
        .await
        .unwrap();
        let row = |job: &Value, ts: u64| {
            let data = job.to_string();
            let mut value = vec![128, 0, 1, 0, 0, 0, 5];
            value.extend_from_slice(&(data.len() as u16).to_le_bytes());
            value.extend_from_slice(data.as_bytes());
            let mut key = jobs.prefix.clone();
            key.extend_from_slice(&ts.to_be_bytes());
            Row {
                key,
                value,
                commit_ts: ts,
                start_ts: ts - 1,
                op_type: 1,
                ..Default::default()
            }
        };
        // Pending DDL updates are real rows too. They can fill several timestamp
        // pages before the completed incarnation changes arrive in the interval.
        for ts in 100..400 {
            store
                .committed(&row(&json!({"state":1,"type":11}), ts))
                .await
                .unwrap();
        }
        for (ts, kind, old, new, query) in [
            (400, 11, 145, 171, "TRUNCATE TABLE test.t"),
            (401, 4, 171, 171, "DROP TABLE test.t"),
            (402, 3, 179, 179, "CREATE TABLE test.t(id INT PRIMARY KEY)"),
            (403, 4, 179, 179, "DROP TABLE test.t"),
            (404, 25, 179, 179, "RECOVER TABLE test.t"),
            (405, 11, 179, 187, "TRUNCATE TABLE test.t"),
            (406, 4, 187, 187, "DROP TABLE test.t"),
        ] {
            let mut post = info.clone();
            post["id"] = json!(new);
            let job = json!({"id":ts,"state":4,"type":kind,"table_id":old,"schema_name":"test","query":query,"binlog":{"TableInfo":post}});
            store.committed(&row(&job, ts)).await.unwrap();
        }
        assert_eq!(
            store
                .prefix_stamps(99, 405, &jobs.prefix)
                .await
                .unwrap()
                .len(),
            128
        );
        // An interrupted observer retires only its actual prefix. Restarting
        // from that prefix must still visit all later pages, in order.
        let mut first = DdlPages::new(99, 405, &jobs.prefix);
        let mut checkpoint = 99;
        for _ in 0..31 {
            let ts = first.next(&mut store).await.unwrap().unwrap();
            assert!(ddl::read_job(
                &store.batch(ts, &[], Some(&jobs.prefix)).await.unwrap()[0],
                &jobs
            )
            .unwrap()
            .is_none());
            store.acknowledge(ts).await.unwrap();
            checkpoint = ts;
        }
        drop(first);
        assert_eq!(checkpoint, 130);
        let mut pages = DdlPages::new(checkpoint, 405, &jobs.prefix);
        let mut completed = Vec::new();
        while let Some(ts) = pages.next(&mut store).await.unwrap() {
            assert!(ts > checkpoint && ts <= 405);
            for row in store.batch(ts, &[], Some(&jobs.prefix)).await.unwrap() {
                if let Some(job) = ddl::read_job(&row, &jobs).unwrap() {
                    for change in plan_source(&mut catalog, &filter, &job, ts).unwrap() {
                        assert!(!change.remove);
                        catalog
                            .tables
                            .iter_mut()
                            .find(|member| member.key == change.key)
                            .unwrap()
                            .set(&change.ddl.table)
                            .unwrap();
                    }
                    completed.push(ts);
                }
            }
            store.acknowledge(ts).await.unwrap();
            checkpoint = ts;
        }
        assert_eq!(catalog.tables().unwrap()[0].id,187,"all late TRUNCATE/DROP/CREATE/RECOVER transitions must precede resolved acknowledgement");
        assert_eq!(completed, vec![400, 401, 402, 403, 404, 405]);
        assert_eq!(checkpoint, 405);
        assert!(store
            .prefix_stamps(99, 405, &jobs.prefix)
            .await
            .unwrap()
            .is_empty());
        assert_eq!(store.first(406).await.unwrap(), Some(406));
        let remaining = store.batch(406, &[], Some(&jobs.prefix)).await.unwrap();
        let next = ddl::read_job(&remaining[0], &jobs).unwrap().unwrap();
        assert_eq!(
            plan_source(&mut catalog.clone(), &filter, &next, 406)
                .unwrap()
                .len(),
            1
        );
        let mut missing = catalog.clone();
        missing.tables.clear();
        assert!(plan_source(&mut missing, &filter, &next, 406)
            .err()
            .unwrap()
            .to_string()
            .contains("unsupported table-discovery DDL 4"));
        drop(store);
        std::fs::remove_dir_all(root).unwrap();
    }
    #[test]
    fn replay_preserves_future_descriptors_and_recovery_starts_a_new_lifecycle() {
        let job: Value =
            serde_json::from_str(include_str!("../../../../tests/fixtures/add-column-job.json")).unwrap();
        let table = Table::from_value(&job["binlog"]["TableInfo"], "test", "t").unwrap();
        let feed = "7:managed:controller:feed";
        let create = descriptor(feed, None, None, Some(&table), 100)
            .unwrap()
            .unwrap();
        assert_eq!(create.discovered_ts, Some(100));
        let altered = descriptor(feed, Some(&create), Some(&table), Some(&table), 200)
            .unwrap()
            .unwrap();
        assert_eq!(altered.discovered_ts, Some(100));
        assert!(descriptor(feed, Some(&altered), None, Some(&table), 100)
            .unwrap()
            .is_none());
        let dropped = descriptor(feed, Some(&altered), Some(&table), None, 300)
            .unwrap()
            .unwrap();
        assert!(!dropped.present);
        assert_eq!(dropped.table_id, table.id);
        let recovered = descriptor(feed, Some(&dropped), None, Some(&table), 400)
            .unwrap()
            .unwrap();
        assert!(recovered.present);
        assert_eq!(recovered.discovered_ts, Some(400));
        // A table already in committed history never becomes a speculative
        // CREATE just because the observer sees its first ALTER or DROP.
        let baseline = descriptor(feed, None, Some(&table), Some(&table), 500)
            .unwrap()
            .unwrap();
        assert_eq!(baseline.discovered_ts, None);
    }
