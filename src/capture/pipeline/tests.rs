    use super::*;
    async fn new(ids: impl IntoIterator<Item = u64>, checkpoint: u64) -> Pipeline {
        let root = std::env::temp_dir().join(format!(
            "ticdc-rs-sorter-test-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        Pipeline::new(
            ids,
            checkpoint,
            "unit",
            &root,
            crate::sorter::Spec::default(),
            std::sync::Arc::default(),
        )
        .await
        .unwrap()
    }
    fn row(kind: LogType, key: &str, start: u64, commit: u64, value: &str) -> Row {
        Row {
            r#type: kind as i32,
            key: key.as_bytes().into(),
            start_ts: start,
            commit_ts: commit,
            value: value.as_bytes().into(),
            op_type: 1,
            ..Row::default()
        }
    }
    async fn init(p: &mut Pipeline, id: u64) {
        p.push(id, row(LogType::Initialized, "", 0, 0, ""))
            .await
            .unwrap();
    }
    #[tokio::test]
    async fn collector_admission_waits_for_2pc_and_declines_before_pending() {
        let mut p = new([1], 10).await;
        init(&mut p, 1).await;
        let calls = std::cell::Cell::new(0);
        let mut reject = || {
            calls.set(calls.get() + 1);
            std::future::ready(false)
        };
        let mut prewrite = row(LogType::Prewrite, "a", 11, 0, "new");
        prewrite.old_value = b"old".to_vec();
        assert!(p
            .push_admitted(1, prewrite.clone(), &mut reject)
            .await
            .unwrap());
        assert_eq!(calls.get(), 0);
        assert!(!p
            .push_admitted(1, row(LogType::Commit, "a", 11, 20, ""), &mut reject)
            .await
            .unwrap());
        assert_eq!(calls.get(), 1);
        assert!(p.store.batch(20, &[], None).await.unwrap().is_empty());
        // A malformed transaction must still fail before the admission hook.
        assert!(p
            .push_admitted(1, row(LogType::Commit, "missing", 12, 25, ""), &mut reject)
            .await
            .is_err());
        assert_eq!(calls.get(), 1);
        assert_eq!(p.restart_region(1).await.unwrap(), 10);
        init(&mut p, 1).await;
        p.push(1, prewrite).await.unwrap();
        p.push(1, row(LogType::Commit, "a", 11, 20, ""))
            .await
            .unwrap();
        let rows = p.store.batch(20, &[], None).await.unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].value, b"new");
        assert_eq!(rows[0].old_value, b"old");
    }

    #[tokio::test]
    async fn collector_declined_initialization_preserves_admitted_rows_for_replay() {
        let mut p = new([1], 10).await;
        let calls = std::cell::Cell::new(0);
        let mut admit_first = || {
            calls.set(calls.get() + 1);
            std::future::ready(calls.get() == 1)
        };
        for (key, start, commit) in [("a", 11, 20), ("b", 12, 25)] {
            assert!(p
                .push_admitted(
                    1,
                    row(LogType::Commit, key, start, commit, ""),
                    &mut admit_first
                )
                .await
                .unwrap());
            assert!(p
                .push_admitted(
                    1,
                    row(LogType::Prewrite, key, start, 0, key),
                    &mut admit_first
                )
                .await
                .unwrap());
        }
        assert_eq!(calls.get(), 0);
        assert!(!p
            .push_admitted(1, row(LogType::Initialized, "", 0, 0, ""), &mut admit_first)
            .await
            .unwrap());
        assert_eq!(calls.get(), 2);
        p.resolve(&[1], 100);
        assert_eq!(p.frontier(), 10);
        assert_eq!(p.store.batch(20, &[], None).await.unwrap().len(), 1);
        assert!(p.store.batch(25, &[], None).await.unwrap().is_empty());
        assert_eq!(p.restart_region(1).await.unwrap(), 10);
        for (key, start, commit) in [("a", 11, 20), ("b", 12, 25)] {
            p.push(1, row(LogType::Committed, key, start, commit, key))
                .await
                .unwrap();
        }
        init(&mut p, 1).await;
        p.resolve(&[1], 30);
        assert_eq!(p.ready().await.1.len(), 2);
        assert_eq!(p.checkpoint, 10);
    }

    #[tokio::test]
    async fn collector_admission_ignores_control_and_acknowledged_data() {
        let mut p = new([1], 10).await;
        let mut reject = || std::future::ready(false);
        assert!(!p
            .push_admitted(
                1,
                row(LogType::Committed, "dropped", 11, 20, "new"),
                &mut reject
            )
            .await
            .unwrap());
        assert!(p.store.batch(20, &[], None).await.unwrap().is_empty());
        let mut unexpected = || -> std::future::Ready<bool> {
            panic!("control or acknowledged row consumed data admission")
        };
        for row in [
            row(LogType::Committed, "old", 1, 10, "old"),
            row(LogType::Rollback, "aborted", 5, 0, ""),
            row(LogType::Initialized, "", 0, 0, ""),
            row(LogType::Prewrite, "paired-old", 6, 0, "old"),
            row(LogType::Commit, "paired-old", 6, 9, ""),
            row(LogType::Rollback, "other", 7, 0, ""),
        ] {
            assert!(p.push_admitted(1, row, &mut unexpected).await.unwrap());
        }
        p.resolve(&[1], 30);
        assert!(p.ready().await.1.is_empty());
    }

    #[tokio::test]
    async fn shared_ddl_dml_timestamp_keeps_both_rows_until_the_whole_boundary_is_acknowledged() {
        let mut p = new([1], 10).await;
        init(&mut p, 1).await;
        p.push(1, row(LogType::Committed, "jobs/501", 11, 20, "ddl"))
            .await
            .unwrap();
        p.push(1, row(LogType::Committed, "user/4", 12, 20, "data"))
            .await
            .unwrap();
        assert_eq!(p.checkpoint, 10);
        assert_eq!(p.store.batch(20, &[], None).await.unwrap().len(), 2);
        p.resolve(&[1], 20);
        p.acknowledge(19).await.unwrap();
        assert_eq!(p.store.batch(20, &[], None).await.unwrap().len(), 2);
        p.acknowledge(20).await.unwrap();
        assert!(p.store.batch(20, &[], None).await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn global_frontier_keeps_cross_region_transaction_together() {
        let mut p = new([1, 2], 10).await;
        init(&mut p, 1).await;
        init(&mut p, 2).await;
        p.push(1, row(LogType::Committed, "b", 11, 30, "later"))
            .await
            .unwrap();
        p.push(1, row(LogType::Committed, "a", 11, 20, "first-half"))
            .await
            .unwrap();
        p.resolve(&[1], 40);
        assert_eq!(p.ready().await.0, 10);
        assert!(p.ready().await.1.is_empty());
        p.push(2, row(LogType::Committed, "z", 11, 20, "second-half"))
            .await
            .unwrap();
        p.resolve(&[2], 20);
        let (ts, rows) = p.ready().await;
        assert_eq!(ts, 20);
        assert_eq!(
            rows.iter().map(|r| r.key.clone()).collect::<Vec<_>>(),
            [b"a".to_vec(), b"z".to_vec()]
        );
        assert_eq!(p.checkpoint, 10); // Reading ready rows never acknowledges them.
        assert_eq!(p.ready().await.1.len(), 2);
        p.acknowledge(ts).await.unwrap();
        p.resolve(&[2], 40);
        assert_eq!(p.ready().await.1[0].value, b"later");
    }

    #[tokio::test]
    async fn duplicate_replacements_leave_the_original_region_and_frontier_intact() {
        let mut p = new([1], 10).await;
        init(&mut p, 1).await;
        p.resolve(&[1], 20);
        p.store.begin().await.unwrap();
        assert!(p.replace_regions(&[1], &[(2, 20), (2, 80)]).await.is_err());
        assert!(p.region_initialized(1));
        assert!(p.region_resolved(2).is_err());
        assert_eq!(p.frontier(), 20);
        p.replace_regions(&[1], &[(1, 20)]).await.unwrap();
        p.store.finish().await.unwrap();
        assert!(!p.region_initialized(1));
        assert_eq!(p.frontier(), 20);
    }

    #[tokio::test]
    async fn frontier_tracks_replaced_and_replayed_regions() {
        let mut p = new([1, 2], 10).await;
        init(&mut p, 1).await;
        init(&mut p, 2).await;
        p.resolve(&[1], 40);
        p.resolve(&[2], 30);
        assert_eq!(p.frontier(), 30);

        p.store.begin().await.unwrap();
        p.replace_regions(&[2], &[(3, 25), (4, 35)]).await.unwrap();
        p.store.finish().await.unwrap();
        p.resolve(&[3, 4], 99);
        assert_eq!(p.frontier(), 25);
        init(&mut p, 3).await;
        p.resolve(&[3], 42);
        assert_eq!(p.frontier(), 35);
        assert_eq!(p.restart_region(3).await.unwrap(), 42);
        init(&mut p, 4).await;
        p.resolve(&[4], 45);
        assert_eq!(p.frontier(), 40);
        p.resolve(&[1], 50);
        assert_eq!(p.frontier(), 42);
    }

    #[tokio::test]
    async fn matches_commit_before_scan_prewrite_and_ignores_empty_heartbeat() {
        let mut p = new([1], 10).await;
        p.push(1, row(LogType::Commit, "a", 11, 20, ""))
            .await
            .unwrap();
        p.push(1, row(LogType::Prewrite, "a", 11, 0, "correct"))
            .await
            .unwrap();
        p.push(1, row(LogType::Prewrite, "a", 11, 0, ""))
            .await
            .unwrap();
        p.resolve(&[1], 30);
        assert!(p.ready().await.1.is_empty());
        init(&mut p, 1).await;
        p.resolve(&[1], 30);
        assert_eq!(p.ready().await.1[0].value, b"correct");
    }

    #[tokio::test]
    async fn initial_scan_duplicates_and_rollback_are_safe() {
        let mut p = new([1], 10).await;
        p.push(1, row(LogType::Commit, "a", 11, 20, ""))
            .await
            .unwrap();
        p.push(1, row(LogType::Committed, "a", 11, 20, "once"))
            .await
            .unwrap();
        p.push(1, row(LogType::Committed, "a", 11, 20, "once"))
            .await
            .unwrap();
        p.push(1, row(LogType::Rollback, "b", 12, 0, ""))
            .await
            .unwrap();
        p.push(1, row(LogType::Prewrite, "b", 12, 0, "aborted"))
            .await
            .unwrap();
        p.push(1, row(LogType::Committed, "old", 1, 10, "replay"))
            .await
            .unwrap();
        init(&mut p, 1).await;
        p.resolve(&[1], 30);
        assert_eq!(p.ready().await.1.len(), 1);
        assert_eq!(p.store.prewrite_count().unwrap(), 0);
        assert!(p
            .push(1, row(LogType::Commit, "missing", 12, 25, ""))
            .await
            .is_err());
    }

    #[tokio::test]
    async fn restart_replays_only_after_durable_checkpoint() {
        let mut p = new([1], 20).await;
        init(&mut p, 1).await;
        p.push(1, row(LogType::Committed, "old", 1, 20, "done"))
            .await
            .unwrap();
        p.push(1, row(LogType::Committed, "new", 21, 30, "pending"))
            .await
            .unwrap();
        p.resolve(&[1], 40);
        p.resolve(&[1], 25); // Regressing region watermarks do not regress progress.
        assert_eq!(p.ready().await.0, 40);
        assert_eq!(p.ready().await.1.len(), 1);
        assert_eq!(p.ready().await.1[0].key, b"new");
    }

    #[tokio::test]
    async fn delete_commit_keeps_operation_when_prewrite_is_an_empty_heartbeat() {
        let mut p = new([1], 10).await;
        init(&mut p, 1).await;
        let mut heartbeat = row(LogType::Prewrite, "a", 11, 0, "");
        heartbeat.op_type = 0;
        p.push(1, heartbeat).await.unwrap();
        let mut delete = row(LogType::Commit, "a", 11, 20, "");
        delete.op_type = 2;
        p.push(1, delete).await.unwrap();
        p.resolve(&[1], 30);
        assert_eq!(p.ready().await.1[0].op_type, 2);
    }

    #[tokio::test]
    async fn old_values_survive_delete_heartbeats_and_commit_before_prewrite() {
        let mut p = new([1], 10).await;
        let mut commit = row(LogType::Commit, "a", 11, 20, "");
        commit.op_type = 2;
        p.push(1, commit).await.unwrap();
        p.push(1, row(LogType::Prewrite, "a", 11, 0, ""))
            .await
            .unwrap();
        let mut prewrite = row(LogType::Prewrite, "a", 11, 0, "");
        prewrite.op_type = 2;
        prewrite.old_value = b"old row".to_vec();
        p.push(1, prewrite.clone()).await.unwrap();
        let mut heartbeat = row(LogType::Prewrite, "a", 11, 0, "");
        heartbeat.generation = 3;
        p.push(1, heartbeat).await.unwrap();
        init(&mut p, 1).await;
        p.resolve(&[1], 30);
        assert_eq!(p.ready().await.1[0].old_value, prewrite.old_value);
        let mut update = row(LogType::Prewrite, "b", 12, 0, "new row");
        update.old_value = b"before update".to_vec();
        p.push(1, update).await.unwrap();
        let mut heartbeat = row(LogType::Prewrite, "b", 12, 0, "");
        heartbeat.generation = 3;
        heartbeat.old_value = b"old heartbeat".to_vec();
        p.push(1, heartbeat).await.unwrap();
        p.push(1, row(LogType::Commit, "b", 12, 25, ""))
            .await
            .unwrap();
        assert_eq!(p.ready().await.1[1].value, b"new row");
        assert_eq!(p.ready().await.1[1].old_value, b"before update");
    }
