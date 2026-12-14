    #[path = "tests/span_checkpoint_test.rs"]
    mod span_checkpoint_test;
    use super::*;
    use crate::cdcpb::event::{LogType, Row};

    fn table() -> Table {
        let value: serde_json::Value =
            serde_json::from_str(include_str!("../../../../tests/fixtures/preflight-catalog.json"))
                .unwrap();
        Table::from_value(&value["tables"][0], "test", "resume").unwrap()
    }
    fn row(ts: u64, key: u8) -> Row {
        Row {
            r#type: LogType::Committed as i32,
            op_type: 1,
            key: vec![key],
            value: vec![ts as u8],
            start_ts: ts - 1,
            commit_ts: ts,
            ..Default::default()
        }
    }
    async fn fixture() -> (std::path::PathBuf, Table, crate::worker::Control, Pipeline) {
        let root = std::env::temp_dir().join(format!("source-resume-{}", uuid::Uuid::new_v4()));
        let table = table();
        let (_, control) = crate::worker::Control::new(String::new());
        let mut pipeline = Pipeline::new(
            [1, 2],
            10,
            "7:managed:c:f",
            &root,
            control.sorter.clone(),
            control.stats.clone(),
        )
        .await
        .unwrap();
        pipeline.store.begin().await.unwrap();
        for id in [1, 2] {
            pipeline
                .push(
                    id,
                    Row {
                        r#type: LogType::Initialized as i32,
                        ..Default::default()
                    },
                )
                .await
                .unwrap();
        }
        pipeline.push(1, row(20, 1)).await.unwrap();
        pipeline.push(2, row(30, 2)).await.unwrap();
        pipeline
            .push(
                1,
                Row {
                    r#type: LogType::Prewrite as i32,
                    op_type: 1,
                    key: vec![9],
                    value: vec![9],
                    start_ts: 39,
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        pipeline.resolve(&[1, 2], 40);
        pipeline.store.finish().await.unwrap();
        (root, table, control, pipeline)
    }
    #[tokio::test]
    #[ignore = "requires BLACKHOLE_TEST_PD pointing to an owned test PD/etcd"]
    async fn native_redo_create_rebind_preserves_old_rows_and_gates_new_domain() {
        let endpoint = std::env::var("BLACKHOLE_TEST_PD").unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap().to_string();
        let token = uuid::Uuid::new_v4().to_string();
        let (failed, _) = tokio::sync::watch::channel(false);
        let mut presence = crate::presence::Presence::register(
            &endpoint,
            &format!("redo-create-prefix-{token}"),
            &address,
            failed,
        )
        .await
        .unwrap();
        assert!(presence.try_lead().await.unwrap());
        let owner = presence.authority().unwrap();
        let mut pd = Pd::connect(&endpoint).await.unwrap();
        let now = pd.tso().await.unwrap();
        let checkpoint = (now.0 as u64) << 18 | now.1 as u64;
        let feed = format!("{}:redo:{token}", pd.cluster_id);
        let parent = owner
            .assign(&feed, b"redo-create".to_vec(), &owner.local_capture_id)
            .await
            .unwrap();
        let root = std::env::temp_dir().join(format!("redo-create-prefix-{token}"));
        let (_stop, mut control) = crate::worker::Control::new(String::new());
        control.authority = Some(parent);
        control.sorter_dir = root.clone();
        control.downstream = "mysql://root@127.0.0.1:1/unused".into();
        let previous = table();
        assert_eq!(previous.physical.len(), 1);
        let mut info: serde_json::Value = serde_json::from_str(&previous.fingerprint).unwrap();
        info["id"] = (previous.id + 100).into();
        let created = Table::from_value(&info, "test", "created").unwrap();
        assert_ne!(created.physical, previous.physical);
        let mut puller =
            Puller::connect(&mut pd, &[&previous], checkpoint, true, &feed, &mut control)
                .await
                .unwrap();
        let old_row = row(checkpoint + 30, 2);
        puller.pipeline.store.begin().await.unwrap();
        puller.pipeline.push(1, old_row.clone()).await.unwrap();
        puller.pipeline.resolve(&[1], checkpoint + 40);
        puller.pipeline.store.finish().await.unwrap();
        puller.pipeline.acknowledge(checkpoint + 10).await.unwrap();
        let cache =
            Resume::retain_created(puller, &[&previous], &[&previous, &created], &control).unwrap();
        assert_eq!(
            cache.created_physical(),
            &std::collections::BTreeSet::from([created.physical[0]])
        );
        let mut puller = Puller::connect_cached(
            &mut pd,
            &[&previous, &created],
            checkpoint + 10,
            true,
            &feed,
            &mut control,
            Some(cache),
        )
        .await
        .unwrap();
        let old_path = puller
            .source_ranges
            .iter()
            .find(|(span, _)| span.table_id == previous.physical[0])
            .unwrap()
            .1;
        let new_path = puller
            .source_ranges
            .iter()
            .find(|(span, _)| span.table_id == created.physical[0])
            .unwrap()
            .1;
        assert_ne!(old_path, new_path);
        assert_eq!(
            puller.pipeline.region_resolved(old_path).unwrap(),
            checkpoint + 40
        );
        assert_eq!(
            puller.pipeline.region_resolved(new_path).unwrap(),
            checkpoint + 10
        );
        let collector = puller.flow.collector.as_ref().unwrap();
        assert_eq!(collector.cursor(old_path).1, checkpoint + 40);
        assert_eq!(collector.cursor(new_path).1, checkpoint + 10);
        assert_eq!(puller.pipeline.frontier(), checkpoint + 10);
        assert!(puller.pipeline.acknowledge(checkpoint + 20).await.is_err());
        assert_eq!(
            puller
                .pipeline
                .store
                .batch(checkpoint + 30, &[], None)
                .await
                .unwrap(),
            vec![old_row]
        );
        let new_row = row(checkpoint + 20, 3);
        puller.pipeline.store.begin().await.unwrap();
        puller
            .pipeline
            .push(new_path, new_row.clone())
            .await
            .unwrap();
        puller.pipeline.resolve(&[new_path], checkpoint + 40);
        puller.pipeline.store.finish().await.unwrap();
        assert_eq!(puller.pipeline.frontier(), checkpoint + 40);
        assert_eq!(
            puller
                .pipeline
                .store
                .batch(checkpoint + 20, &[], None)
                .await
                .unwrap(),
            vec![new_row]
        );
        puller.pipeline.acknowledge(checkpoint + 40).await.unwrap();
        drop(puller);
        presence.close().await;
        std::fs::remove_dir_all(root).unwrap();
        println!("REDO_CREATE_PREFIX_NATIVE old_domain_retained=true new_domain_starts_at_create=true collector_floors_verified=true premature_ack_rejected=true");
    }
    #[tokio::test]
    async fn ordered_mq_reuse_requires_a_complete_global_raw_prefix() {
        for (hole, retired, known, ready) in [
            (false, 10, true, true),
            (true, 10, true, false),
            (false, 25, true, false),
            (false, 10, false, false),
        ] {
            let (root, table, control, pipeline) = fixture().await;
            let sql_key = Key::new(7, None, &[&table], true, "7:managed:c:f", &control).unwrap();
            let mut mq_key = Key::new(7, None, &[&table], true, "7:managed:c:f", &control).unwrap();
            mq_key.ordered_mq = true;
            assert!(!mq_key.same_interests(&sql_key));
            let mut coverage = if known {
                Coverage::default()
            } else {
                Coverage::unknown()
            };
            let span = Span {
                table_id: table.id,
                start: vec![1],
                end: vec![9],
            };
            if hole {
                coverage.record(&span, 25, 10);
            }
            let cached = Resume::capture(mq_key, pipeline, retired, Some(coverage));
            if !known {
                assert!(cached.is_none());
            } else {
                let mut cached = cached.unwrap();
                assert_eq!(cached.mq_complete_prefix(10), ready);
                assert!(cached.mq_complete_prefix(25));
                assert_eq!(cached.pipeline.checkpoint, 10);
                assert_eq!(cached.pipeline.frontier(), 40);
                assert_eq!(
                    cached.pipeline.store.batch(20, &[], None).await.unwrap(),
                    vec![row(20, 1)]
                );
            }
            std::fs::remove_dir_all(root).unwrap();
        }
    }
    #[tokio::test]
    async fn complete_cached_rows_survive_new_sources_without_advancing_the_sink_prefix() {
        let (root, table, control, pipeline) = fixture().await;
        let key = Key::new(7, None, &[&table], true, "7:managed:c:f", &control).unwrap();
        let cache = Resume::capture(key, pipeline, 10, None).unwrap();
        assert!(crate::sorter::Store::open(
            &root,
            "7:managed:c:f",
            control.sorter.clone(),
            control.stats.clone()
        )
        .await
        .is_err());
        let mut restored = cache
            .take(7, None, &[&table], 10, true, "7:managed:c:f", &control)
            .await
            .unwrap()
            .map(|retained| retained.pipeline)
            .unwrap()
            .rebind_sources(vec![7, 8], 40)
            .await
            .unwrap();
        assert_eq!(restored.checkpoint, 10);
        assert_eq!(restored.frontier(), 40);
        assert_eq!(
            restored.store.batch(20, &[], None).await.unwrap(),
            vec![row(20, 1)]
        );
        assert_eq!(
            restored.store.batch(30, &[], None).await.unwrap(),
            vec![row(30, 2)]
        );
        assert_eq!(restored.store.prewrite_count().unwrap(), 0);
        restored.store.begin().await.unwrap();
        for id in [7, 8] {
            restored
                .push(
                    id,
                    Row {
                        r#type: LogType::Initialized as i32,
                        ..Default::default()
                    },
                )
                .await
                .unwrap();
        }
        restored.push(7, row(50, 3)).await.unwrap();
        restored.resolve(&[7, 8], 60);
        restored.store.finish().await.unwrap();
        restored.acknowledge(30).await.unwrap();
        assert!(restored.store.first(30).await.unwrap().is_none());
        assert_eq!(
            restored.store.batch(50, &[], None).await.unwrap(),
            vec![row(50, 3)]
        );
        drop(restored);
        let fresh = crate::sorter::Store::open(
            &root,
            "7:managed:c:f",
            control.sorter.clone(),
            control.stats.clone(),
        )
        .await
        .unwrap();
        drop(fresh);
        std::fs::remove_dir_all(root).unwrap();
    }
    #[tokio::test]
    async fn changed_source_feed_checkpoint_interest_or_recovery_rejects_reuse() {
        for scenario in 0..11 {
            let (root, table, mut control, pipeline) = fixture().await;
            let key = Key::new(7, None, &[&table], true, "7:managed:c:f", &control).unwrap();
            let cache = Resume::capture(key, pipeline, 10, None).unwrap();
            let (mut source, mut feed, mut checkpoint, mut old_values) =
                (7, "7:managed:c:f", 10, true);
            let mut next = table.clone();
            match scenario {
                0 => source = 8,
                1 => feed = "7:managed:c:other",
                2 => checkpoint = 9,
                3 => old_values = false,
                4 => {
                    next.db = "mysql".into();
                    next.name = "tidb_ddl_job".into();
                }
                5 => control.sorter.memory_quota_bytes /= 2,
                6 => {
                    control.recovery.positions.insert(
                        123,
                        crate::ddl_ts::Start {
                            ts: 25,
                            skip_dml: false,
                            skip_syncpoint: false,
                        },
                    );
                }
                7 => next.filtered_data = !next.filtered_data,
                8 => next.deferred_validation = !next.deferred_validation,
                9 => next.physical[0] += 1,
                10 => control.bdr_mode = true,
                _ => unreachable!(),
            };
            assert!(
                cache
                    .take(
                        source,
                        None,
                        &[&next],
                        checkpoint,
                        old_values,
                        feed,
                        &control
                    )
                    .await
                    .unwrap()
                    .map(|retained| retained.pipeline)
                    .is_none(),
                "scenario {scenario}"
            );
            std::fs::remove_dir_all(root).unwrap();
        }
    }
    #[tokio::test]
    async fn partial_range_retirement_cannot_certify_a_complete_cached_prefix() {
        let (root, table, control, pipeline) = fixture().await;
        assert!(Resume::capture(
            Key::new(7, None, &[&table], true, "7:managed:c:f", &control).unwrap(),
            pipeline,
            30,
            None
        )
        .unwrap()
        .take(7, None, &[&table], 10, true, "7:managed:c:f", &control)
        .await
        .unwrap()
        .map(|retained| retained.pipeline)
        .is_none());
        std::fs::remove_dir_all(root).unwrap();
        let (root, table, control, mut pipeline) = fixture().await;
        pipeline.acknowledge(30).await.unwrap();
        let cache = Resume::capture(
            Key::new(7, None, &[&table], true, "7:managed:c:f", &control).unwrap(),
            pipeline,
            30,
            None,
        )
        .unwrap();
        assert!(cache
            .take(7, None, &[&table], 30, true, "7:managed:c:f", &control)
            .await
            .unwrap()
            .map(|retained| retained.pipeline)
            .is_some());
        std::fs::remove_dir_all(root).unwrap();
    }
    #[tokio::test]
    async fn historical_cached_rows_do_not_rewind_the_new_collectors_live_handler() {
        let (root, _table, _control, mut pipeline) = fixture().await;
        let span = Span {
            table_id: 1,
            start: vec![0],
            end: vec![255],
        };
        assert!(first_live_commit(&mut pipeline, &span, 10, 40, 40)
            .await
            .unwrap()
            .is_none());
        pipeline.store.begin().await.unwrap();
        pipeline.push(1, row(50, 3)).await.unwrap();
        pipeline.resolve(&[1, 2], 60);
        pipeline.store.finish().await.unwrap();
        assert_eq!(
            first_live_commit(&mut pipeline, &span, 10, 60, 40)
                .await
                .unwrap(),
            Some(50)
        );
        assert_eq!(
            first_live_commit(&mut pipeline, &span, 10, 60, 0)
                .await
                .unwrap(),
            Some(20)
        );
        drop(pipeline);
        std::fs::remove_dir_all(root).unwrap();
    }
    #[tokio::test]
    async fn open_sorter_transaction_is_never_a_complete_handoff() {
        let (root, table, control, mut pipeline) = fixture().await;
        pipeline.store.begin().await.unwrap();
        pipeline.push(1, row(35, 4)).await.unwrap();
        assert!(Resume::capture(
            Key::new(7, None, &[&table], true, "7:managed:c:f", &control).unwrap(),
            pipeline,
            10,
            None
        )
        .is_none());
        std::fs::remove_dir_all(root).unwrap();
    }
    #[tokio::test]
    async fn no_read_ahead_or_wrong_frontier_cannot_supply_an_advanced_source_start() {
        let (root, _table, _control, pipeline) = fixture().await;
        assert!(pipeline.rebind_sources(vec![7, 8], 41).await.is_err());
        // The failed rebind happened before mutation; a new independent
        // fixture checks the empty-prefix case without relying on that value.
        std::fs::remove_dir_all(root).unwrap();
        let (root, table, control, mut pipeline) = fixture().await;
        pipeline.acknowledge(40).await.unwrap();
        assert!(Resume::capture(
            Key::new(7, None, &[&table], true, "7:managed:c:f", &control).unwrap(),
            pipeline,
            40,
            None
        )
        .is_none());
        std::fs::remove_dir_all(root).unwrap();
    }
    #[tokio::test]
    async fn durable_sql_prefix_selects_only_unacknowledged_cached_rows() {
        for checkpoint in [9, 20, 25, 30, 40, 41] {
            let (root, table, control, pipeline) = fixture().await;
            let key = Key::new(7, None, &[&table], true, "7:managed:c:f", &control).unwrap();
            let cache = Resume::capture(key, pipeline, 10, None).unwrap();
            let restored = cache
                .take(
                    7,
                    None,
                    &[&table],
                    checkpoint,
                    true,
                    "7:managed:c:f",
                    &control,
                )
                .await
                .unwrap()
                .map(|retained| retained.pipeline);
            if matches!(checkpoint, 9 | 40 | 41) {
                assert!(restored.is_none(), "checkpoint {checkpoint}");
            } else {
                let mut restored = restored
                    .unwrap()
                    .rebind_sources(vec![7, 8], 40)
                    .await
                    .unwrap();
                assert_eq!(restored.checkpoint, checkpoint);
                assert_eq!(restored.frontier(), 40);
                assert!(restored
                    .store
                    .batch(20, &[], None)
                    .await
                    .unwrap()
                    .is_empty());
                assert_eq!(
                    restored.store.batch(30, &[], None).await.unwrap(),
                    if checkpoint < 30 {
                        vec![row(30, 2)]
                    } else {
                        vec![]
                    }
                );
                drop(restored);
            }
            std::fs::remove_dir_all(root).unwrap();
        }
    }

    #[tokio::test]
    async fn current_catalog_rename_keeps_raw_rows_with_the_same_source_interests() {
        for checkpoint in [10, 25] {
            let (root, table, control, pipeline) = fixture().await;
            let mut schema: serde_json::Value = serde_json::from_str(&table.fingerprint).unwrap();
            schema["cols"][0]["name"] = serde_json::json!({"O":"renamed_id","L":"renamed_id"});
            let next = Table::from_value(&schema, "renamed_db", "renamed_table").unwrap();
            assert_ne!(table.fingerprint, next.fingerprint);
            assert_ne!(table.columns[0].name, next.columns[0].name);
            assert!(super::super::same_subscriptions(
                std::slice::from_ref(&table),
                std::slice::from_ref(&next)
            ));
            let cache = Resume::capture(
                Key::new(7, None, &[&table], true, "7:managed:c:f", &control).unwrap(),
                pipeline,
                10,
                None,
            )
            .unwrap();
            let mut restored = cache
                .take(
                    7,
                    None,
                    &[&next],
                    checkpoint,
                    true,
                    "7:managed:c:f",
                    &control,
                )
                .await
                .unwrap()
                .map(|retained| retained.pipeline)
                .unwrap();
            assert_eq!(restored.checkpoint, checkpoint);
            assert_eq!(restored.frontier(), 40);
            assert_eq!(
                restored.store.batch(30, &[], None).await.unwrap(),
                vec![row(30, 2)]
            );
            drop(restored);
            std::fs::remove_dir_all(root).unwrap();
        }
    }

    #[tokio::test]
    async fn durable_global_prefix_must_cover_every_locally_retired_range() {
        for checkpoint in [10, 24, 25, 30] {
            let (root, table, control, mut pipeline) = fixture().await;
            // The first range retired its row at 20 while the global source
            // checkpoint was still 10. Its high watermark is evidence of a
            // hole, never evidence that the other range was delivered.
            let retired = Span {
                table_id: 1,
                start: vec![0],
                end: vec![2],
            };
            pipeline.store.acknowledge_span(&retired, 25, |_| {}).await.unwrap();
            let cache = Resume::capture(
                Key::new(7, None, &[&table], true, "7:managed:c:f", &control).unwrap(),
                pipeline,
                25,
                None,
            )
            .unwrap();
            let restored = cache
                .take(
                    7,
                    None,
                    &[&table],
                    checkpoint,
                    true,
                    "7:managed:c:f",
                    &control,
                )
                .await
                .unwrap()
                .map(|retained| retained.pipeline);
            if checkpoint < 25 {
                assert!(
                    restored.is_none(),
                    "checkpoint {checkpoint} leaves an uncovered hole"
                );
            } else {
                let mut restored = restored.unwrap();
                assert_eq!(restored.checkpoint, checkpoint);
                assert!(restored
                    .store
                    .batch(20, &[], None)
                    .await
                    .unwrap()
                    .is_empty());
                assert_eq!(
                    restored.store.batch(30, &[], None).await.unwrap(),
                    if checkpoint < 30 {
                        vec![row(30, 2)]
                    } else {
                        vec![]
                    }
                );
                drop(restored);
            }
            std::fs::remove_dir_all(root).unwrap();
        }
    }

    #[tokio::test]
    async fn keyspace_identity_rejects_retained_rows_from_another_namespace() {
        use super::super::keyspace::Identity;
        let scope = |id| {
            Some(Identity {
                name: format!("keyspace-{id}"),
                id,
            })
        };
        for (saved, next) in [
            (scope(1), scope(2)),
            (None, scope(0)),
            (scope(0), None),
            (scope(1), scope(1)),
        ] {
            let same = saved == next;
            let (root, table, control, pipeline) = fixture().await;
            let key = Key::new(7, saved, &[&table], true, "7:managed:c:f", &control).unwrap();
            let cache = Resume::capture(key, pipeline, 10, None).unwrap();
            let result = cache
                .take(7, next, &[&table], 10, true, "7:managed:c:f", &control)
                .await
                .unwrap();
            assert_eq!(result.is_some(), same, "cross-keyspace cache reuse");
            if let Some(mut result) = result {
                assert_eq!(result.pipeline.checkpoint, 10);
                assert_eq!(
                    result
                        .pipeline
                        .store
                        .batch(20, &[], None)
                        .await
                        .unwrap()
                        .len(),
                    1
                );
            }
            std::fs::remove_dir_all(root).unwrap();
        }
    }
