    use super::*;
    fn scoped_work(scope: Option<crate::source::KeyspaceIdentity>, feed: &str) -> Work {
        serde_json::from_value(json!({"feed":feed,"parent":50,"keyspace":scope,
            "coordinator":"owner","coordinator_epoch":20,"target":{"capture":"capture","address":"127.0.0.1:8300"},
            "source":7,"downstream":"mysql://root@127.0.0.1:3306","upstream":"mysql://root@127.0.0.1:4000",
            "sorter":crate::sorter::Spec::default(),"integrity":crate::integrity::Spec::default(),"checkpoint_override":false})).unwrap()
    }
    #[test]
    fn native_collector_overrides_survive_dispatcher_wire_and_control_reconfiguration() {
        let mut work = scoped_work(None, "7:managed:controller:batch");
        let original = serde_json::to_value(&work).unwrap();
        assert!(original.get("collector_batch").is_none());
        for spec in [
            crate::source::collector_batch::Spec {
                count: Some(0),
                bytes: Some(0),
            },
            crate::source::collector_batch::Spec {
                count: Some(3),
                bytes: None,
            },
            crate::source::collector_batch::Spec {
                count: None,
                bytes: Some(4096),
            },
        ] {
            work.collector_batch = Some(spec);
            let restored: Work =
                serde_json::from_slice(&serde_json::to_vec(&work).unwrap()).unwrap();
            restored.verify_scope().unwrap();
            let mut config = Config::from_env().unwrap();
            restored.configure(&mut config);
            let (_, mut control) = crate::worker::Control::new(config.upstream.clone());
            control.configure(&config);
            assert_eq!(control.collector_batch, Some(spec));
            let child = control.fork(&config, 1 << 20);
            assert_eq!(child.collector_batch, Some(spec));
            work.collector_batch = None;
            work.configure(&mut config);
            control.configure(&config);
            assert_eq!(control.collector_batch, None);
            assert_eq!(serde_json::to_value(&work).unwrap(), original);
        }
        work.collector_batch = Some(crate::source::collector_batch::Spec {
            count: Some(8193),
            bytes: None,
        });
        assert!(work.verify_scope().is_err());
    }
    #[test]
    fn scoped_work_keeps_wire_identity_through_receiver_and_control_projection() {
        for (name, id) in [("keyspace1", 1), ("SYSTEM", 16777214)] {
            let scope = crate::source::KeyspaceIdentity {
                name: name.into(),
                id,
            };
            let work = scoped_work(
                Some(scope.clone()),
                &format!("7:managed:controller:keyspace:{id}:same"),
            );
            let work: Work = serde_json::from_slice(&serde_json::to_vec(&work).unwrap()).unwrap();
            let mut config = Config::from_env().unwrap();
            config.keyspace = Some(crate::source::KeyspaceIdentity {
                name: "stale".into(),
                id: 77,
            });
            work.configure(&mut config);
            assert_eq!(config.keyspace, Some(scope.clone()));
            let (_stop, mut control) = Control::new(config.upstream.clone());
            control.configure(&config);
            assert_eq!(control.source_binding.scope, Some(scope));
            assert_eq!(
                crate::ddl_ts::managed_changefeed(
                    &work.feed,
                    control.source_binding.scope.as_ref()
                )
                .unwrap(),
                Some(format!("{name}/same"))
            );
        }
        let work = scoped_work(None, "7:managed:controller:same");
        assert!(serde_json::to_value(&work)
            .unwrap()
            .get("keyspace")
            .is_none());
        let mut config = Config::from_env().unwrap();
        config.keyspace = Some(crate::source::KeyspaceIdentity {
            name: "stale".into(),
            id: 77,
        });
        work.configure(&mut config);
        assert!(config.keyspace.is_none());
    }
    #[test]
    fn scoped_work_rejects_missing_or_changed_scope_before_sink_preparation() {
        let scope = crate::source::KeyspaceIdentity {
            name: "keyspace1".into(),
            id: 1,
        };
        scoped_work(Some(scope.clone()), "7:managed:controller:keyspace:1:same")
            .verify_scope()
            .unwrap();
        scoped_work(None, "7:managed:controller:same")
            .verify_scope()
            .unwrap();
        for work in [
            scoped_work(None, "7:managed:controller:keyspace:1:same"),
            scoped_work(Some(scope.clone()), "7:managed:controller:keyspace:2:same"),
            scoped_work(Some(scope.clone()), "7:managed:controller:same"),
            scoped_work(
                Some(crate::source::KeyspaceIdentity {
                    name: "../bad".into(),
                    id: 1,
                }),
                "7:managed:controller:keyspace:1:same",
            ),
        ] {
            assert!(work.verify_scope().is_err());
        }
    }
    #[test]
    fn routing_freeze_rejects_delayed_create_after_thaw_and_parent_failover() {
        let frozen = RoutingFence {
            parent: 10,
            revision: 20,
            frozen: true,
        };
        assert!(frozen
            .check(10, 19)
            .unwrap_err()
            .is::<crate::presence::AssignmentChanged>());
        assert!(frozen.check(10, 20).is_err());
        // A delivery assignment already validated against a later canonical
        // thaw can arrive before that bootstrap broadcast reaches this node.
        frozen.check(10, 21).unwrap();
        let thawed = RoutingFence {
            parent: 10,
            revision: 21,
            frozen: false,
        };
        assert!(thawed.check(10, 20).is_err());
        thawed.check(10, 21).unwrap();
        let adopted = RoutingFence {
            parent: 30,
            revision: 40,
            frozen: true,
        };
        assert!(adopted.check(10, 41).is_err());
        assert!(adopted.check(30, 40).is_err());
        adopted.check(30, 41).unwrap();
        // A fresh parent can recreate a missing barrier at revision zero.
        adopted.check(50, 0).unwrap();
    }
    #[test]
    fn bootstrap_epochs_fence_old_control_without_retiring_an_unrelated_feed() {
        let mut epochs = MaintainerEpochs::default();
        epochs.accept("feed-a", 10).unwrap();
        epochs.accept("feed-a", 10).unwrap();
        epochs.accept("feed-a", 20).unwrap();
        assert!(epochs
            .check("feed-a", 19)
            .unwrap_err()
            .is::<crate::presence::AssignmentChanged>());
        assert!(epochs.accept("feed-a", 19).is_err());
        epochs.check("feed-a", 20).unwrap();
        epochs.check("feed-b", 1).unwrap();
        epochs.accept("feed-b", 1).unwrap();
        assert!(epochs.accept("feed-b", 0).is_err());
        assert!(epochs.accept("feed-b", u64::MAX).is_err());
        epochs.check("feed-a", 20).unwrap();
    }
    fn input(
        parts: Vec<Vec<u8>>,
    ) -> impl Stream<Item = std::result::Result<Bytes, std::io::Error>> + Unpin {
        tokio_stream::iter(parts.into_iter().map(|bytes| Ok(bytes.into())))
    }
    #[tokio::test]
    async fn received_sorter_order_accepts_mixed_events_and_rejects_duplicates_and_reordering() {
        use crate::cdcpb::event::Row;
        let root = std::env::temp_dir().join(format!("ticdc-dispatcher-{}", uuid::Uuid::new_v4()));
        let mut sender = crate::sorter::Store::open(
            &root,
            "sender",
            crate::sorter::Spec::default(),
            Arc::default(),
        )
        .await
        .unwrap();
        let mut receiver = crate::sorter::Store::open(
            &root,
            "receiver",
            crate::sorter::Spec::default(),
            Arc::default(),
        )
        .await
        .unwrap();
        if crate::sorter::SORTER_TXN {
            sender.use_transaction_order().unwrap();
            receiver.use_transaction_order().unwrap();
        }
        let row = |table: u64, key: u8, start, commit, kind| {
            let mut record = b"t".to_vec();
            record.extend_from_slice(&(table ^ (1 << 63)).to_be_bytes());
            record.extend_from_slice(b"_r");
            record.push(key);
            Row {
                key: record,
                start_ts: start,
                commit_ts: commit,
                op_type: if kind == b'D' { 2 } else { 1 },
                old_value: if kind == b'I' { vec![] } else { vec![1] },
                value: if kind == b'D' { vec![] } else { vec![2] },
                r#type: crate::cdcpb::event::LogType::Committed as i32,
                ..Default::default()
            }
        };
        // The actual sorter must put start TSO before event type, and D/U/I
        // before record key. Insert in a deliberately different order.
        for event in [
            row(2, 0, 8, 20, b'I'),
            row(1, 1, 10, 20, b'I'),
            row(1, 2, 10, 20, b'U'),
            row(1, 3, 10, 20, b'D'),
            row(1, 7, 9, 20, b'I'),
        ] {
            sender.committed(&event).await.unwrap();
        }
        let rows = sender.batch(20, &[], None).await.unwrap();
        assert_eq!(
            rows.iter()
                .map(|r| *r.key.last().unwrap())
                .collect::<Vec<_>>(),
            if crate::sorter::SORTER_TXN {
                vec![0, 7, 3, 2, 1]
            } else {
                vec![7, 3, 2, 1, 0]
            }
        );
        let mut after = (19, Vec::new());
        // Keep the same cursor across frame boundaries, as the real receiver.
        for frame in rows.chunks(2) {
            for event in frame {
                receive_order(event, &mut after).unwrap();
                receiver.received(event).await.unwrap();
            }
        }
        assert_eq!(receiver.transaction_size(20).await.unwrap().0, 5);
        assert!(receive_order(&rows[4], &mut after).is_err());
        assert!(receive_order(&rows[2], &mut after).is_err());
        // A changed start TSO could sort after an earlier encoding of the
        // same record. The receive store must reject that duplicate as well.
        let changed = row(2, 0, 11, 20, b'I');
        receive_order(&changed, &mut after).unwrap();
        assert!(receiver.received(&changed).await.is_err());
        let next = row(1, 0, 10, 21, b'D');
        receive_order(&next, &mut after).unwrap();
        receiver.received(&next).await.unwrap();
        let mut reordered = (19, Vec::new());
        receive_order(&rows[2], &mut reordered).unwrap();
        assert!(receive_order(&rows[1], &mut reordered).is_err());
        drop(sender);
        drop(receiver);
        std::fs::remove_dir_all(root).unwrap();
    }
    #[tokio::test]
    async fn ordered_window_groups_complete_cross_table_commits_in_commit_order() -> Result<()> {
        let root = std::env::temp_dir().join(format!("ticdc-dispatcher-{}", uuid::Uuid::new_v4()));
        let mut store = crate::sorter::Store::open(
            &root,
            "ordered",
            crate::sorter::Spec::default(),
            Arc::default(),
        )
        .await?;
        let catalog: Catalog = serde_json::from_value(json!({
            "catalog_version":1,"filter":{"rules":["*.*"],"case_sensitive":false},
            "next_key":1,"tables":[]
        }))?;
        let mut config = Config::from_env()?;
        config.ordered_transactions = true;
        // Reverse arrival and start order. Only commit order controls dispatch.
        for (table, start_ts, commit_ts) in [(1u64, 5, 30), (2, 9, 20), (1, 9, 20)] {
            let mut key = b"t".to_vec();
            key.extend_from_slice(&(table ^ (1 << 63)).to_be_bytes());
            key.extend_from_slice(b"_r1");
            store
                .committed(&crate::cdcpb::event::Row {
                    key,
                    start_ts,
                    commit_ts,
                    ..Default::default()
                })
                .await?;
        }
        assert_eq!(store.first(19).await?, None);
        assert_eq!(store.first(40).await?, Some(20));
        assert_eq!(
            batch_end(&config, "feed", &catalog, None, 20, 40, &mut store).await?,
            30
        );
        assert_eq!(store.ordered_end(20, 29, None)?, 20);
        assert_eq!(store.next_stamp(20, 40).await?, Some(30));
        let mut rows = store.batch(20, &[], None).await?;
        assert_eq!(rows.len(), 2);
        assert_ne!(rows[0].key, rows[1].key);
        store.acknowledge(20).await?;
        assert_eq!(store.first(40).await?, Some(30));
        assert_eq!(
            batch_end(&config, "feed", &catalog, None, 30, 40, &mut store).await?,
            30
        );
        let mut conflicting = rows.pop().unwrap();
        conflicting.commit_ts = 30;
        store.committed(&conflicting).await?;
        let error = batch_end(&config, "feed", &catalog, None, 30, 40, &mut store)
            .await
            .unwrap_err();
        assert!(error.is::<crate::ddl::Fatal>());
        assert_eq!(store.first(40).await?, Some(30));
        drop(store);
        std::fs::remove_dir_all(root)?;
        Ok(())
    }

    #[tokio::test]
    async fn ordered_digest_requires_every_table_and_commit_even_with_a_valid_final_tso() -> Result<()>
    {
        let dir = std::env::temp_dir().join(format!("ticdc-ordered-{}", uuid::Uuid::new_v4()));
        let mut source = crate::sorter::Store::open(
            &dir,
            "source",
            crate::sorter::Spec::default(),
            Arc::default(),
        )
        .await?;
        let mut receiver = crate::sorter::Store::open(
            &dir,
            "receiver",
            crate::sorter::Spec::default(),
            Arc::default(),
        )
        .await?;
        let row = |table: u64, commit_ts: u64| {
            let mut key = b"t".to_vec();
            key.extend_from_slice(&(table ^ (1 << 63)).to_be_bytes());
            key.extend_from_slice(b"_r1");
            crate::cdcpb::event::Row {
                key,
                commit_ts,
                start_ts: commit_ts - 1,
                ..Default::default()
            }
        };
        let job = row(99, 20);
        let jobs = &job.key[..11];
        let rows = [row(1, 20), row(2, 20), row(1, 30), row(3, 40)];
        for event in rows.iter().rev() {
            source.committed(event).await?;
        }
        // Control rows and data outside the request are not transmitted.
        for extra in [job.clone(), row(1, 10), row(1, 41)] {
            source.committed(&extra).await?;
        }
        let catalog: Catalog = serde_json::from_value(json!({
            "catalog_version":1,"filter":{"rules":["*.*"],"case_sensitive":false},
            "next_key":1,"tables":[]
        }))?;
        let header = Header {
            feed: "feed".into(),
            revision: 1,
            checkpoint: 10,
            after: None,
            ts: 40,
            catalog: catalog.into(),
            jobs: Value::Null,
            ordered_digest: Some(source.ordered_digest(10, 40, jobs)?),
            operation: Operation::Transactions { writer: 0 },
        };
        let mut header: Header = serde_json::from_slice(&serde_json::to_vec(&header)?)?;
        for i in [0, 3, 1, 2] {
            receiver.received(&rows[i]).await?;
            if i == 3 || i == 1 {
                assert!(header.verify_ordered_rows(&mut receiver, jobs).is_err());
            }
        }
        header.verify_ordered_rows(&mut receiver, jobs)?;
        let mut changed = rows[2].clone();
        changed.start_ts -= 1;
        receiver.committed(&changed).await?;
        assert!(header.verify_ordered_rows(&mut receiver, jobs).is_err());
        header.ordered_digest = None;
        assert!(header.verify_ordered_rows(&mut receiver, jobs).is_err());
        drop((source, receiver));
        std::fs::remove_dir_all(dir)?;
        Ok(())
    }

    #[tokio::test]
    async fn ordered_windows_stop_at_ddl_count_and_byte_limits() -> Result<()> {
        let dir = std::env::temp_dir().join(format!("ticdc-ordered-{}", uuid::Uuid::new_v4()));
        let mut store = crate::sorter::Store::open(
            &dir,
            "ordered",
            crate::sorter::Spec {
                memory_quota_bytes: 1 << 20,
                ..Default::default()
            },
            Arc::default(),
        )
        .await?;
        let row = |id: u64, ts: u64| {
            let mut key = b"t".to_vec();
            key.extend_from_slice(&(id ^ (1 << 63)).to_be_bytes());
            key.extend_from_slice(b"_r1");
            crate::cdcpb::event::Row {
                key,
                commit_ts: ts,
                start_ts: ts - 1,
                ..Default::default()
            }
        };
        let limit = crate::sorter::ORDERED_COMMITS as u64;
        store.begin().await?;
        for ts in 10..=10 + limit {
            store.committed(&row(1, ts)).await?;
        }
        store.finish().await?;
        assert_eq!(store.ordered_end(10, 10 + limit, None)?, 9 + limit);

        let job = row(99, 12);
        store.committed(&job).await?;
        let jobs = Some(&job.key[..11]);
        assert_eq!(store.ordered_end(10, 20, jobs)?, 11);
        assert_eq!(store.ordered_end(12, 20, jobs)?, 12);

        // The second table pushes this transaction over budget. Neither
        // table can be included until the whole transaction leads a window.
        let mut large = row(2, 15);
        large.value = vec![42; store.spec.batch_bytes() + 1];
        store.committed(&large).await?;
        assert_eq!(store.ordered_end(13, 20, jobs)?, 14);
        assert_eq!(store.ordered_end(15, 20, jobs)?, 15);
        let mut conflict = row(2, 18);
        conflict.start_ts -= 1;
        store.committed(&conflict).await?;
        assert_eq!(store.ordered_end(16, 20, jobs)?, 17);
        assert!(store
            .ordered_end(18, 20, jobs)
            .unwrap_err()
            .is::<crate::ddl::Fatal>());
        drop(store);
        std::fs::remove_dir_all(dir)?;
        Ok(())
    }
    #[tokio::test]
    async fn coalescing_stops_before_a_foreign_table_or_ddl_and_keeps_shared_timestamps_whole() {
        let root = std::env::temp_dir().join(format!("ticdc-dispatcher-{}", uuid::Uuid::new_v4()));
        let mut store = crate::sorter::Store::open(
            &root,
            "coalescing",
            crate::sorter::Spec::default(),
            Arc::default(),
        )
        .await
        .unwrap();
        let prefix = |id: u64| {
            let mut key = b"t".to_vec();
            key.extend_from_slice(&(id ^ (1 << 63)).to_be_bytes());
            key.extend_from_slice(b"_r");
            key
        };
        for (ts, id) in [(10u64, 1u64), (20, 1), (20, 2), (30, 99)] {
            let mut key = prefix(id);
            key.extend_from_slice(&ts.to_be_bytes());
            store
                .committed(&crate::cdcpb::event::Row {
                    key,
                    commit_ts: ts,
                    start_ts: ts - 1,
                    r#type: crate::cdcpb::event::LogType::Committed as i32,
                    ..Default::default()
                })
                .await
                .unwrap();
        }
        assert_eq!(
            store.first_outside(10, 100, &[prefix(1)]).await.unwrap(),
            Some(20)
        );
        assert_eq!(
            store.first_outside(20, 100, &[prefix(1)]).await.unwrap(),
            Some(20)
        );
        assert_eq!(
            store
                .first_outside(10, 100, &[prefix(1), prefix(2)])
                .await
                .unwrap(),
            Some(30)
        );
        assert_eq!(
            store.first_outside(10, 19, &[prefix(1)]).await.unwrap(),
            None
        );
        assert_eq!(store.next_stamp(10, 100).await.unwrap(), Some(20));
        assert_eq!(store.next_stamp(10, 19).await.unwrap(), None);
        let fixture: Value =
            serde_json::from_str(include_str!("../../../tests/fixtures/sql-compaction-native.json"))
                .unwrap();
        let mut first = Table::from_value(&fixture["table"], "test", "first").unwrap();
        first.physical = vec![1];
        let mut second = first.clone();
        second.physical = vec![2];
        assert_eq!(
            crate::sql_compaction::batch_end(&[&first, &second], 10, 100, &mut store)
                .await
                .unwrap(),
            29
        );
        assert_eq!(
            crate::sql_compaction::batch_end(&[&first, &second], 30, 100, &mut store)
                .await
                .unwrap(),
            30
        );
        assert_eq!(
            crate::sql_compaction::batch_end(&[&first], 10, 100, &mut store)
                .await
                .unwrap(),
            19
        );
        drop(store);
        std::fs::remove_dir_all(root).unwrap();
    }
    #[tokio::test]
    async fn fragmented_and_coalesced_frames_require_a_terminal_frame_and_eof() {
        let mut bytes = encode(b"header").unwrap().to_vec();
        bytes.extend_from_slice(&encode(b"rows").unwrap());
        bytes.extend_from_slice(&encode(&[]).unwrap());
        let mut frames = Frames::new(input(bytes.chunks(3).map(|p| p.to_vec()).collect()));
        assert_eq!(frames.next(20).await.unwrap().as_ref(), b"header");
        assert_eq!(frames.next(20).await.unwrap().as_ref(), b"rows");
        assert!(frames.next(20).await.unwrap().is_empty());
        frames.finish().await.unwrap();
    }
    #[tokio::test]
    async fn frame_limit_excludes_coalesced_rows_after_a_split_payload() {
        let first = encode(b"header").unwrap();
        let mut tail = first[first.len() - 1..].to_vec();
        tail.extend_from_slice(&encode(&vec![7; 65536]).unwrap());
        tail.extend_from_slice(&encode(&[]).unwrap());
        let tail = Bytes::from(tail);
        let rows = tail.slice(5..5 + 65536);
        let parts = [first.slice(..first.len() - 1), Bytes::new(), tail];
        let mut frames = Frames::new(tokio_stream::iter(parts.map(Ok::<_, std::io::Error>)));

        assert_eq!(frames.next(6).await.unwrap().as_ref(), b"header");
        let frame = frames.next(rows.len()).await.unwrap();
        assert_eq!(frame, rows);
        // The next frame should still point into the original HTTP chunk.
        assert_eq!(frame.as_ptr(), rows.as_ptr());
        assert!(frames.next(0).await.unwrap().is_empty());
        frames.finish().await.unwrap();
    }
    #[tokio::test]
    async fn complete_rows_without_terminal_or_a_truncated_payload_cannot_finish() {
        let mut frames = Frames::new(input(vec![encode(b"rows").unwrap().to_vec()]));
        assert_eq!(frames.next(20).await.unwrap().as_ref(), b"rows");
        assert!(frames.next(20).await.is_err());
        let mut frames = Frames::new(input(vec![vec![0, 0, 0, 5, 1, 2]]));
        assert!(frames.next(20).await.is_err());
        let mut frames = Frames::new(input(vec![vec![0, 0]]));
        assert!(frames.next(20).await.is_err());
    }
    #[tokio::test]
    async fn oversize_and_trailing_frames_are_rejected_before_acknowledgement() {
        let mut frames = Frames::new(input(vec![vec![0, 0, 1, 0]]));
        assert!(frames.next(255).await.is_err());
        for parts in [vec![vec![0, 0, 0, 0, 1]], vec![vec![0, 0, 0, 0], vec![1]]] {
            let mut frames = Frames::new(input(parts));
            assert!(frames.next(20).await.unwrap().is_empty());
            assert!(frames.finish().await.is_err());
        }
    }
