    #[path = "tests/scoped_test.rs"]
    mod scoped_test;
    use super::*;
    use tokio_stream::wrappers::ReceiverStream;

    #[tokio::test]
    async fn shutdown_waits_for_cancelled_stream_to_release_its_producer() {
        use futures_util::FutureExt;

        let producers = TaskTracker::new();
        let (_sender, receiver) = mpsc::channel(1);
        let (started, ready) = oneshot::channel();
        let (held, released) = oneshot::channel::<()>();
        let stream = Stream::spawn(&producers, receiver, async move {
            let _held = held;
            started.send(()).unwrap();
            std::future::pending::<()>().await;
        });
        ready.await.unwrap();
        drop(stream);
        producers.close();

        // On this single-threaded runtime the abort cannot finish until we yield.
        assert!(producers.wait().now_or_never().is_none());
        tokio::time::timeout(Duration::from_secs(1), producers.wait())
            .await
            .unwrap();
        assert!(released.now_or_never().unwrap().is_err());
    }

    #[test]
    fn mq_manual_move_keeps_unrelated_default_source_homes() {
        let select = |hints: &[Option<usize>], stable: bool| {
            let mut loads = [0; 3];
            hints
                .iter()
                .map(|hint| whole_source_index(&mut loads, *hint, stable))
                .collect::<Vec<_>>()
        };
        let initial = select(&[None; 6], true);
        assert_eq!(initial, vec![0, 1, 2, 0, 1, 2]);
        // Moving one table from A onto its B or C peer must not immediately
        // send a different table back to A, as move_table/pulsar observed.
        for table in 0..initial.len() {
            for target in 0..3 {
                let mut hints = [None; 6];
                hints[table] = Some(target);
                let mut expected = initial.clone();
                expected[table] = target;
                assert_eq!(select(&hints, true), expected);
            }
        }
        let hints = [Some(2), None, None];
        assert_eq!(select(&hints, true), vec![2, 1, 2]);
        assert_eq!(select(&hints, false), vec![2, 0, 1]);
        // New membership still gets a balanced set of virtual default homes.
        let mut loads = [0; 2];
        assert_eq!(
            (0..6)
                .map(|_| whole_source_index(&mut loads, None, true))
                .collect::<Vec<_>>(),
            vec![0, 1, 0, 1, 0, 1]
        );
    }

    #[test]
    fn source_extension_retains_whole_tables_but_rejects_removed_or_partial_physical_ranges() {
        let old = Table::from_value(&request().tables[0], "", "").unwrap();
        let mut new = old.clone();
        new.id += 100;
        new.physical = vec![new.id];
        let previous = [(old.id, old.physical.clone())].into_iter().collect();
        let added = added_tables(&previous, &[&old, &new]).unwrap();
        assert_eq!(added.iter().map(|t| t.id).collect::<Vec<_>>(), vec![new.id]);
        assert!(added_tables(&previous, &[&new]).is_none());
        let mut partitioned = old.clone();
        partitioned.physical.push(new.id);
        assert!(added_tables(&previous, &[&partitioned]).is_none());
        assert!(added_tables(&previous, &[&old]).unwrap().is_empty());
    }

    #[test]
    fn source_extension_rebuilds_when_logical_tables_change_physical_key_ownership() {
        let a = Table::from_value(&request().tables[0], "", "").unwrap();
        let mut b = a.clone();
        b.id += 100;
        b.physical = vec![b.id];
        let previous = [(a.id, a.physical.clone()), (b.id, b.physical.clone())]
            .into_iter()
            .collect();
        let (mut left, mut right) = (a.clone(), b.clone());
        std::mem::swap(&mut left.physical, &mut right.physical);
        assert!(added_tables(&previous, &[&left, &right]).is_none());
        let mut replacement = a.clone();
        replacement.id += 200;
        assert!(added_tables(&previous, &[&replacement, &b]).is_none());
        let mut alias = a.clone();
        alias.id += 300;
        assert!(added_tables(&previous, &[&a, &b, &alias]).is_none());
        let mut renamed = a.clone();
        renamed.name = "renamed".into();
        assert!(added_tables(&previous, &[&renamed, &b]).unwrap().is_empty());
    }

    #[test]
    fn managed_future_creates_activate_at_birth_without_adding_their_paths_again() {
        let old = Table::from_value(&request().tables[0], "", "").unwrap();
        let mut a = old.clone();
        a.id += 100;
        a.physical = vec![a.id];
        let mut b = old.clone();
        b.id += 200;
        b.physical = vec![b.id];
        let future = future_tables(&[], &[&old], &[(a.clone(), 20), (b.clone(), 30)], 10).unwrap();
        assert_eq!(
            future
                .iter()
                .map(|(t, birth)| (t.id, *birth))
                .collect::<Vec<_>>(),
            vec![(a.id, 20), (b.id, 30)]
        );
        let previous = [&old, &a, &b]
            .into_iter()
            .map(|t| (t.id, t.physical.clone()))
            .collect();
        let activated = future_tables(&future, &[&old, &a], &[], 20).unwrap();
        let mut subscribed = vec![&old, &a];
        subscribed.extend(activated.iter().map(|(t, _)| t));
        assert!(added_tables(&previous, &subscribed).unwrap().is_empty());
        assert_eq!(activated.len(), 1);
        assert_eq!(activated[0].0.id, b.id);
        assert!(future_tables(&activated, &[&old, &a, &b], &[], 30)
            .unwrap()
            .is_empty());
        // The buffered CREATE descriptions remain owned by the caller; the
        // planner never changes their schemas or the active table list.
        assert_eq!(future.len(), 2);
        assert_eq!(future[0].0.physical, a.physical);
    }

    #[test]
    fn managed_prefetch_rejects_missed_births_identity_changes_and_bounds_physical_ranges() {
        let old = Table::from_value(&request().tables[0], "", "").unwrap();
        let mut new = old.clone();
        new.id += 100;
        new.physical = vec![new.id];
        let previous = vec![(new.clone(), 20)];
        assert!(future_tables(&previous, &[&old], &[], 20).is_none());
        assert!(future_tables(&previous, &[&old, &new], &[], 21).is_none());
        let mut changed = new.clone();
        changed.physical.push(new.id + 1);
        assert!(future_tables(&previous, &[&old, &changed], &[], 20).is_none());
        let mut alias = new.clone();
        alias.physical = old.physical.clone();
        assert!(future_tables(&[], &[&old], &[(alias, 20)], 10).is_none());
        assert!(future_tables(&[], &[&old], &[(new.clone(), 10)], 10).is_none());
        let upcoming = (0..40)
            .map(|n| {
                let mut t = new.clone();
                t.id += n;
                t.physical = vec![t.id];
                (t, 20 + n as u64)
            })
            .collect::<Vec<_>>();
        let bounded = future_tables(&[], &[&old], &upcoming, 10).unwrap();
        assert_eq!(
            bounded.iter().map(|(t, _)| t.physical.len()).sum::<usize>(),
            32
        );
    }

    #[tokio::test]
    async fn managed_future_frontiers_hold_each_birth_and_retain_rows_before_catalog_activation() {
        let root = std::env::temp_dir().join(format!("managed-future-{}", uuid::Uuid::new_v4()));
        let mut pipeline = crate::pipeline::Pipeline::new(
            [1],
            10,
            "future",
            &root,
            Default::default(),
            Default::default(),
        )
        .await
        .unwrap();
        let (collector, _receiver) = super::super::collector::Controller::new(&[1], 10, 4096);
        pipeline.store.begin().await.unwrap();
        pipeline
            .replace_regions(&[], &[(2, 20), (3, 30)])
            .await
            .unwrap();
        for (id, birth) in [(2, 20), (3, 30)] {
            collector.add(&[id], birth).unwrap();
            pipeline
                .push(
                    id,
                    cdcpb::event::Row {
                        r#type: 5,
                        ..Default::default()
                    },
                )
                .await
                .unwrap();
            assert_eq!(collector.cursor(id).1, birth);
        }
        pipeline
            .push(
                1,
                cdcpb::event::Row {
                    r#type: 5,
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        pipeline.store.finish().await.unwrap();
        pipeline.resolve(&[1], 40);
        assert_eq!(pipeline.frontier(), 20);
        pipeline.acknowledge(20).await.unwrap();
        pipeline
            .store
            .received(&cdcpb::event::Row {
                start_ts: 31,
                commit_ts: 35,
                key: b"future-row".to_vec(),
                value: b"retained".to_vec(),
                ..Default::default()
            })
            .await
            .unwrap();
        pipeline.resolve(&[2], 40);
        assert_eq!(pipeline.frontier(), 30);
        assert!(pipeline.acknowledge(31).await.is_err());
        pipeline.acknowledge(30).await.unwrap();
        assert_eq!(
            pipeline.store.batch(35, &[], None).await.unwrap()[0].value,
            b"retained"
        );
        pipeline.resolve(&[3], 40);
        assert_eq!(pipeline.frontier(), 40);
        assert_eq!(collector.cursor(2).1, 20);
        assert_eq!(collector.cursor(3).1, 30);
        drop(pipeline);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn event_sequences_require_handshake_and_detect_lost_data_without_counting_resolved() {
        let mut sequence = Sequence::default();
        assert!(!sequence.accept(Some(2), false, true));
        assert!(sequence.accept(Some(1), true, false));
        assert!(sequence.accept(Some(1), false, false));
        assert!(sequence.accept(Some(2), false, true));
        assert!(sequence.accept(Some(2), false, false));
        // Arbitrarily many resolved messages can disappear between data.
        assert!(sequence.accept(Some(3), false, true));
        assert!(!sequence.accept(Some(4), false, false));
        assert_eq!(sequence.0, 3);
        assert!(!sequence.accept(Some(5), false, true));
        assert!(!sequence.accept(None, false, true));
        assert!(!sequence.accept(Some(1), true, false));
    }
    #[tokio::test]
    async fn publisher_assigns_handshake_and_data_sequences_before_transport() {
        let (sender, mut receiver) = mpsc::channel(8);
        let mut publisher = Publisher::new(sender, "producer".into(), Some("reader".into()));
        publisher.handshake().await.unwrap();
        publisher.frame(Event::ResolvedTs(10)).await.unwrap();
        publisher
            .frame(Event::Entries(cdcpb::event::Entries {
                entries: vec![row()],
            }))
            .await
            .unwrap();
        publisher.frame(Event::ResolvedTs(20)).await.unwrap();
        drop(publisher);
        let mut frames = Vec::new();
        while let Some(bytes) = receiver.recv().await {
            let bytes = bytes.unwrap();
            frames.push(Envelope::decode(&bytes[4..]).unwrap());
        }
        assert_eq!(
            frames.iter().map(|f| f.sequence).collect::<Vec<_>>(),
            [Some(1), Some(1), Some(2), Some(2)]
        );
        assert!(frames[0].handshake && frames[0].events.is_none());
        assert!(frames[1..]
            .iter()
            .all(|f| !f.handshake && f.events.is_some()));
    }

    #[tokio::test]
    async fn replacement_retires_only_its_legacy_group_and_old_drop_keeps_the_new_owner() {
        let groups: Groups = Arc::default();
        let mut request = request();
        request.assignment = None;
        request.span = None;
        let (old, old_retired) = GroupOwner::replace(&groups, &request, "old", &[1]);
        let old = old.unwrap();
        let mut other = request.clone();
        other.feed.push_str("-other");
        let (other_owner, mut other_retired) = GroupOwner::replace(&groups, &other, "other", &[1]);
        let mut epoch = request.clone();
        epoch.epoch += 1;
        let (epoch_owner, mut epoch_retired) = GroupOwner::replace(&groups, &epoch, "epoch", &[1]);
        let mut coordinator = request.clone();
        coordinator.coordinator.push_str("-other");
        let (coordinator_owner, mut coordinator_retired) =
            GroupOwner::replace(&groups, &coordinator, "coordinator", &[1]);
        let mut bounded = request.clone();
        bounded.span = Some(Span {
            table_id: 1,
            start: vec![0],
            end: vec![1],
        });
        assert!(GroupOwner::replace(&groups, &bounded, "bounded", &[1])
            .0
            .is_none());
        bounded.span = None;
        bounded.assignment = Some(layout::Assignment {
            table: 1,
            replica: "replica".into(),
            revision: 1,
        });
        assert!(GroupOwner::replace(&groups, &bounded, "replica", &[1])
            .0
            .is_none());
        request.checkpoint += 1;
        let (current, mut current_retired) =
            GroupOwner::replace(&groups, &request, "current", &[1]);
        tokio::time::timeout(Duration::from_secs(1), old_retired.unwrap())
            .await
            .unwrap()
            .unwrap();
        drop(old);
        assert_eq!(groups.lock().unwrap().len(), 4);
        for receiver in [
            &mut other_retired,
            &mut epoch_retired,
            &mut coordinator_retired,
            &mut current_retired,
        ] {
            assert!(matches!(
                receiver.as_mut().unwrap().try_recv(),
                Err(oneshot::error::TryRecvError::Empty)
            ));
        }
        drop((current, other_owner, epoch_owner, coordinator_owner));
        assert!(groups.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn table_retry_preserves_sibling_and_legacy_group_producers_on_the_same_capture() {
        let groups: Groups = Arc::default();
        let request = request();
        let (old, retired) = GroupOwner::replace(&groups, &request, "old", &[10]);
        let (sibling, mut sibling_retired) =
            GroupOwner::replace(&groups, &request, "sibling", &[20]);
        let (legacy, mut legacy_retired) =
            GroupOwner::replace(&groups, &request, "legacy", &[10, 20]);
        let (current, mut current_retired) =
            GroupOwner::replace(&groups, &request, "current", &[10]);
        tokio::time::timeout(Duration::from_secs(1), retired.unwrap())
            .await
            .unwrap()
            .unwrap();
        drop(old);
        assert_eq!(groups.lock().unwrap().len(), 3);
        for receiver in [
            &mut sibling_retired,
            &mut legacy_retired,
            &mut current_retired,
        ] {
            assert!(matches!(
                receiver.as_mut().unwrap().try_recv(),
                Err(oneshot::error::TryRecvError::Empty)
            ));
        }
        drop((sibling, legacy, current));
        assert!(groups.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn selection_identity_ignores_order_duplicates_checkpoint_and_table_metadata() {
        let groups: Groups = Arc::default();
        let mut request = request();
        let (old, retired) = GroupOwner::replace(&groups, &request, "old", &[30, 10, 10]);
        request.checkpoint += 1;
        request.tables[0]["comment"] = json!("schema refreshed after DDL");
        let (current, mut current_retired) =
            GroupOwner::replace(&groups, &request, "current", &[10, 30]);
        tokio::time::timeout(Duration::from_secs(1), retired.unwrap())
            .await
            .unwrap()
            .unwrap();
        drop(old);
        assert_eq!(groups.lock().unwrap().len(), 1);
        assert!(matches!(
            current_retired.as_mut().unwrap().try_recv(),
            Err(oneshot::error::TryRecvError::Empty)
        ));
        drop(current);
        assert!(groups.lock().unwrap().is_empty());
    }

    #[test]
    fn managed_and_redo_source_namespaces_bind_to_the_same_upstream_cluster() {
        let archive = "efb382c8-f970-4483-a1b2-f772311821f1";
        assert!(valid_feed(7, "7:managed:controller:feed"));
        assert!(valid_feed(7, &format!("7:redo:{archive}")));
        let meta = crate::redo::Meta {
            version: 1,
            id: archive.into(),
            base: 1,
            checkpoint: 1,
            resolved: 1,
            retained_from: None,
            capture: json!({"owner":"7:managed:controller:feed/redo/g","cluster_id":7}),
        };
        let observer = crate::redo::discovery::subscription(&meta).unwrap();
        assert!(valid_feed(7, &observer));
        assert!(!valid_feed(8, &observer));
        assert_ne!(
            observer,
            crate::dispatcher::schema::session_key(&crate::redo::discovery::feed(&meta).unwrap())
        );
        for feed in [
            format!("8:redo:{archive}"),
            "7:redo:not-an-archive-id".into(),
            format!("7:redo:{archive}/child"),
            "8:managed:controller:feed".into(),
            archive.into(),
        ] {
            assert!(!valid_feed(7, &feed), "{feed}");
        }
    }

    #[tokio::test]
    #[ignore = "requires BLACKHOLE_TEST_PD pointing to an owned test PD/etcd"]
    async fn native_redo_additive_create_keeps_live_paths_and_fences_nonadditive_aba() {
        let endpoint = std::env::var("BLACKHOLE_TEST_PD").unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap().to_string();
        let token = uuid::Uuid::new_v4().to_string();
        let (failed, failure) = watch::channel(false);
        let (_stop, stopped) = watch::channel(false);
        let mut presence = crate::presence::Presence::register(
            &endpoint,
            &format!("redo-additive-source-{token}"),
            &address,
            failed,
        )
        .await
        .unwrap();
        assert!(presence.try_lead().await.unwrap());
        let owner = presence.authority().unwrap();
        let mut pd = Pd::connect(&endpoint).await.unwrap();
        let feed = format!("{}:redo:{token}", pd.cluster_id);
        let parent = owner
            .assign(&feed, b"redo-additive".to_vec(), &owner.local_capture_id)
            .await
            .unwrap();
        let root = std::env::temp_dir().join(format!("redo-additive-source-{token}"));
        let mut base = crate::worker::Config::from_env().unwrap();
        base.sorter = crate::sorter::Spec {
            memory_quota_bytes: 8 << 20,
            disk_quota_bytes: 64 << 20,
        };
        let service = Service::new(
            base,
            presence.registration(),
            pd.clone(),
            root.join("service"),
            stopped,
            failure,
        )
        .unwrap();
        let (_cancel, mut control) = crate::worker::Control::new(String::new());
        control.authority = Some(parent.clone());
        control.downstream = "mysql://root@127.0.0.1:1/unused".into();
        control.sorter_dir = root.join("client");
        let job: Value =
            serde_json::from_str(include_str!("../../../../tests/fixtures/add-column-job.json")).unwrap();
        let table_for = |id: i64| {
            let mut info = job["binlog"]["TableInfo"].clone();
            info["id"] = id.into();
            Table::from_value(&info, "test", "additive").unwrap()
        };
        let old = table_for(101);
        let new = table_for(102);
        let third = table_for(103);
        let layout_for = |table: &Table| {
            let (start, end) = table.spans()[0].clone();
            layout::Layout {
                physical: vec![table.id],
                spans: vec![layout::Replica {
                    id: format!("replica-{}", table.id),
                    capture: owner.local_capture_id.clone(),
                    span: Span {
                        table_id: table.id,
                        start,
                        end,
                    },
                }],
            }
        };
        let mut plan = layout::Plan::default();
        plan.tables.insert(old.id, layout_for(&old));
        let first = plan.commit(&parent, &feed, 0).await.unwrap();
        let now = pd.tso().await.unwrap();
        let checkpoint = (now.0 as u64) << 18 | now.1 as u64;
        let mut puller = Puller::connect(&mut pd, &[&old], checkpoint, true, &feed, &mut control)
            .await
            .unwrap();
        let mut req = request();
        req.source = pd.cluster_id;
        req.feed = feed.clone();
        req.capture = owner.local_capture_id.clone();
        req.coordinator = owner.capture_id.clone();
        req.epoch = owner.coordinator_epoch;
        req.redo_source_parent = Some(parent.epoch);
        req.assignment = Some(layout::Assignment {
            table: old.id,
            revision: first,
            replica: plan.tables[&old.id].spans[0].id.clone(),
        });
        req.span = Some(plan.tables[&old.id].spans[0].span.clone());
        req.checkpoint = checkpoint;
        service.verify(&req).await.unwrap();
        let original_path = puller.source_ranges.iter().next().unwrap().1;
        puller.pipeline.resolve(&[original_path], checkpoint + 40);
        puller.pipeline.acknowledge(checkpoint + 10).await.unwrap();
        let before = plan.clone();
        plan.tables.insert(new.id, layout_for(&new));
        let mut admission = parent.admit(&layout::key(&feed)).await.unwrap();
        assert_ne!(admission.authority.epoch, parent.epoch);
        let second = plan
            .commit_redo_create(&admission.authority, &feed, &before, first, parent.epoch)
            .await
            .unwrap();
        admission.close().await;
        service.verify(&req).await.unwrap();
        assert!(puller
            .extend_redo_create(&[&old, &new], checkpoint + 10, &mut control)
            .await
            .unwrap());
        assert_eq!(puller.source_ranges.iter().count(), 2);
        assert_eq!(
            puller
                .source_ranges
                .iter()
                .find(|(span, _)| span.table_id == old.id)
                .unwrap()
                .1,
            original_path
        );
        let new_path = puller
            .source_ranges
            .iter()
            .find(|(span, _)| span.table_id == new.id)
            .unwrap()
            .1;
        assert_eq!(
            puller.pipeline.region_resolved(original_path).unwrap(),
            checkpoint + 40
        );
        assert_eq!(
            puller.pipeline.region_resolved(new_path).unwrap(),
            checkpoint + 10
        );
        assert_eq!(puller.pipeline.frontier(), checkpoint + 10);
        assert!(puller.pipeline.acknowledge(checkpoint + 20).await.is_err());
        let before = plan.clone();
        plan.tables.insert(third.id, layout_for(&third));
        let mut admission = parent.admit(&layout::key(&feed)).await.unwrap();
        assert_ne!(admission.authority.epoch, parent.epoch);
        let third_revision = plan
            .commit_redo_create(&admission.authority, &feed, &before, second, parent.epoch)
            .await
            .unwrap();
        admission.close().await;
        service.verify(&req).await.unwrap();
        assert!(!layout::redo_source_compatible(
            &parent,
            &feed,
            parent.epoch + 1,
            first,
            third_revision
        )
        .await
        .unwrap());
        // While a real admission commits additional layouts, the old Source
        // reader must observe the plan and marker at one revision, never a
        // mismatched pair straddling the atomic CREATE transaction.
        let verifier = service.clone();
        let old_req = req.clone();
        let (done, stop) = watch::channel(false);
        let (started, ready) = tokio::sync::oneshot::channel();
        let checking = tokio::spawn(async move {
            verifier.verify(&old_req).await.unwrap();
            started.send(()).unwrap();
            let mut checks = 1;
            while !*stop.borrow() {
                verifier.verify(&old_req).await.unwrap();
                checks += 1;
                tokio::task::yield_now().await;
            }
            checks
        });
        ready.await.unwrap();
        let mut last = third_revision;
        for id in 104..116 {
            let table = table_for(id);
            let before = plan.clone();
            plan.tables.insert(table.id, layout_for(&table));
            let mut admission = parent.admit(&layout::key(&feed)).await.unwrap();
            last = plan
                .commit_redo_create(&admission.authority, &feed, &before, last, parent.epoch)
                .await
                .unwrap();
            admission.close().await;
        }
        done.send_replace(true);
        assert!(checking.await.unwrap() > 1);
        service.verify(&req).await.unwrap();
        let mut changed = plan.clone();
        changed.tables.get_mut(&old.id).unwrap().spans[0].id = "replacement".into();
        let changed_revision = changed.commit(&parent, &feed, last).await.unwrap();
        assert!(service.verify(&req).await.is_err());
        let restored = plan.commit(&parent, &feed, changed_revision).await.unwrap();
        assert!(service.verify(&req).await.is_err());
        assert!(
            !layout::redo_source_compatible(&parent, &feed, parent.epoch, first, restored)
                .await
                .unwrap()
        );
        drop(puller);
        drop(service);
        presence.close().await;
        std::fs::remove_dir_all(root).unwrap();
        println!("REDO_ADDITIVE_SOURCE_NATIVE live_old_path_retained=true new_domain_fences_root=true nonadditive_aba_rejected=true wrong_parent_rejected=true atomic_snapshot_concurrent_creates_verified=true");
    }

    fn request() -> Subscribe {
        let schema: Value = serde_json::from_str(include_str!(
            "../../../../tests/fixtures/force-keyless-schema.json"
        ))
        .unwrap();
        let table = Table::from_value_mode(&schema, "test", "fixture", true).unwrap();
        Subscribe {
            receiver: None,
            only_reuse: false,
            assignment: None,
            redo_source_parent: None,
            span: None,
            recovery: Default::default(),
            source: 1,
            keyspace: None,
            coordinator: "coordinator".into(),
            epoch: 2,
            capture: "worker".into(),
            feed: "1:managed:controller:feed".into(),
            checkpoint: 10,
            old_values: true,
            bdr_mode: false,
            tables: vec![serde_json::from_str(&table.fingerprint).unwrap()],
            sorter: crate::sorter::Spec::default(),
        }
    }
    #[test]
    fn local_reader_offers_are_single_use_and_bound_to_the_subscription_and_capture() {
        let registry = local::Registry::default();
        let mut req = request();
        req.receiver = Some(req.capture.clone());
        let offer = registry.offer(&req).unwrap();
        let token = offer.id.to_string();
        assert!(local::Registry::default().take(&req, &token).is_err());
        registry.take(&req, &token).unwrap();
        assert!(registry.take(&req, &token).is_err());
        let offer = registry.offer(&req).unwrap();
        req.checkpoint += 1;
        assert!(registry.take(&req, &offer.id.to_string()).is_err());
        let offer = registry.offer(&req).unwrap();
        let token = offer.id.to_string();
        drop(offer);
        assert!(registry.take(&req, &token).is_err());
        req.receiver = Some("peer".into());
        let offer = registry.offer(&req).unwrap();
        assert!(registry.take(&req, &offer.id.to_string()).is_err());
    }

    #[test]
    fn bdr_subscription_retains_legacy_default_and_transports_the_enabled_flag() {
        let request = request();
        let legacy = serde_json::to_value(&request).unwrap();
        assert!(legacy.get("bdr_mode").is_none());
        assert!(
            !serde_json::from_value::<Subscribe>(legacy.clone())
                .unwrap()
                .bdr_mode
        );
        let mut enabled = legacy;
        enabled["bdr_mode"] = json!(true);
        let request: Subscribe = serde_json::from_value(enabled).unwrap();
        assert!(request.bdr_mode);
        assert_eq!(serde_json::to_value(request).unwrap()["bdr_mode"], true);
    }

    fn row() -> cdcpb::event::Row {
        let table = Table::from_value(&request().tables[0], "", "").unwrap();
        let mut key = table.prefix;
        key.extend_from_slice(&3_u64.to_be_bytes());
        cdcpb::event::Row {
            key,
            commit_ts: 20,
            start_ts: 15,
            value: vec![1, 2, 3],
            old_value: vec![4, 5, 6],
            op_type: 1,
            r#type: cdcpb::event::LogType::Committed as i32,
            ..Default::default()
        }
    }
    #[test]
    fn scheduling_groups_exempt_whole_ranges_and_use_physical_partition_ids() {
        let mut request = request();
        assert_eq!(scheduling_group(&request).unwrap(), None);
        request.tables[0]["partition"] = json!({"enable":true,"type":2,"expr":"id","definitions":[
            {"id":501,"name":{"O":"p0","L":"p0"}},
            {"id":502,"name":{"O":"p1","L":"p1"}}
        ]});
        let table = Table::from_value(&request.tables[0], "", "").unwrap();
        assert_eq!(table.physical, vec![501, 502]);
        for (id, (start, end)) in table.physical.iter().zip(table.spans()) {
            request.span = Some(Span {
                table_id: *id,
                start: start.clone(),
                end: end.clone(),
            });
            assert_eq!(scheduling_group(&request).unwrap(), None);
            let mut key = vec![b't'];
            key.extend_from_slice(&((*id as u64) ^ (1 << 63)).to_be_bytes());
            key.extend_from_slice(b"_r");
            key.extend_from_slice(&5_u64.to_be_bytes());
            request.span.as_mut().unwrap().end = crate::codec::comparable(&key);
            assert_eq!(scheduling_group(&request).unwrap(), Some(*id));
        }
        request.span.as_mut().unwrap().table_id = 999;
        assert!(scheduling_group(&request).is_err());
    }

    #[tokio::test]
    async fn remote_initialization_permit_waits_for_valid_progress_and_releases_on_exit() {
        for finish in ["data", "resolved", "cancel", "error"] {
            let mut request = request();
            request.receiver = Some("reader".into());
            let table = Table::from_value(&request.tables[0], "", "").unwrap();
            let (start, _) = table.spans().remove(0);
            let mut key = table.prefix;
            key.extend_from_slice(&5_u64.to_be_bytes());
            request.span = Some(Span {
                table_id: table.physical[0],
                start,
                end: crate::codec::comparable(&key),
            });
            let group = scheduling_group(&request).unwrap();
            let split = regions::Split {
                threshold: 1,
                per_span: 1,
                write_threshold: 0,
                check_splittable: true,
                tuning: regions::Tuning {
                    scheduling_task_count_per_node: 1,
                    ..Default::default()
                },
            };
            let admission = super::super::scheduling::Admission::new(Some(&split));
            let (frames, stream) = mpsc::channel::<std::result::Result<Bytes, std::io::Error>>(8);
            let stream = Arc::new(Mutex::new(Some(stream)));
            let (opened, mut requests) = mpsc::channel(1);
            let app = Router::new().route(
                PATH,
                post(move || {
                    let stream = stream.lock().unwrap().take().unwrap();
                    let opened = opened.clone();
                    async move {
                        opened.send(()).await.unwrap();
                        (
                            [
                                ("x-ticdc-rs-capture-id", "worker"),
                                ("x-ticdc-rs-event-protocol", "1"),
                                ("x-ticdc-rs-event-sequence", "1"),
                            ],
                            Body::from_stream(ReceiverStream::new(stream)),
                        )
                    }
                }),
            );
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let address = listener.local_addr().unwrap().to_string();
            let server = tokio::spawn(async move {
                axum::serve(listener, app).await.unwrap();
            });
            let (sender, mut receiver) = mpsc::channel(8);
            let mut flow = drop_flow();
            flow.scheduling = admission.clone();
            let task = tokio::spawn(receive_remote_with_drop(
                address,
                request,
                7,
                sender,
                flow,
                Default::default(),
                || async { false },
            ));
            tokio::time::timeout(Duration::from_secs(2), requests.recv())
                .await
                .unwrap()
                .unwrap();
            frames
                .send(Ok(Bytes::from(
                    [handshake(), sequenced(encoded(Event::ResolvedTs(10)), 1)].concat(),
                )))
                .await
                .unwrap();
            let unchanged = tokio::time::timeout(Duration::from_secs(2), receiver.recv())
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            assert!(matches!(
                unchanged.message.events[0].event,
                Some(Event::ResolvedTs(10))
            ));
            assert!(
                tokio::time::timeout(
                    Duration::from_millis(10),
                    admission.acquire("worker", group)
                )
                .await
                .is_err(),
                "{finish}"
            );
            match finish {
                "cancel" => {
                    task.abort();
                    assert!(task.await.unwrap_err().is_cancelled());
                }
                "error" => {
                    let bytes = encode(Envelope {
                        events: None,
                        error: "source failed".into(),
                        fatal: true,
                        sequence: None,
                        handshake: false,
                    })
                    .unwrap();
                    frames.send(Ok(bytes)).await.unwrap();
                    assert!(task.await.unwrap().unwrap_err().is::<Fatal>());
                }
                _ => {
                    let frame = if finish == "data" {
                        sequenced(committed_frame(20), 2)
                    } else {
                        sequenced(encoded(Event::ResolvedTs(20)), 1)
                    };
                    frames.send(Ok(Bytes::from(frame))).await.unwrap();
                    tokio::time::timeout(Duration::from_secs(2), receiver.recv())
                        .await
                        .unwrap()
                        .unwrap()
                        .unwrap();
                    // The stream stays live while a sibling initialization can start.
                    let next = tokio::time::timeout(
                        Duration::from_secs(2),
                        admission.acquire("worker", group),
                    )
                    .await
                    .unwrap()
                    .unwrap();
                    assert!(next.is_some());
                    assert!(!task.is_finished());
                    drop(next);
                    task.abort();
                    let _ = task.await;
                }
            }
            let released =
                tokio::time::timeout(Duration::from_secs(2), admission.acquire("worker", group))
                    .await
                    .unwrap()
                    .unwrap();
            assert!(released.is_some());
            server.abort();
            let _ = server.await;
        }
    }
    fn encoded(event: Event) -> Vec<u8> {
        let message = cdcpb::ChangeDataEvent {
            events: vec![cdcpb::Event {
                event: Some(event),
                ..Default::default()
            }],
            ..Default::default()
        };
        encode(Envelope {
            events: Some(message),
            error: String::new(),
            fatal: false,
            sequence: None,
            handshake: false,
        })
        .unwrap()
        .to_vec()
    }

    async fn publication_source(
        count: usize,
        value_bytes: usize,
    ) -> (Pipeline, std::path::PathBuf) {
        let root = std::env::temp_dir().join(format!("publication-{}", uuid::Uuid::new_v4()));
        let mut pipeline = Pipeline::new(
            [7],
            5,
            "publication-test",
            &root,
            crate::sorter::Spec {
                memory_quota_bytes: 1 << 20,
                disk_quota_bytes: 8 << 20,
            },
            Arc::default(),
        )
        .await
        .unwrap();
        pipeline.store.begin().await.unwrap();
        pipeline
            .push(
                7,
                cdcpb::event::Row {
                    r#type: 5,
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        let base = row();
        for i in 0..=count {
            let mut row = base.clone();
            let tail = row.key.len() - 8;
            row.key[tail..].copy_from_slice(&(i as u64).to_be_bytes());
            row.commit_ts = if i < count { 10 } else { 20 };
            row.start_ts = row.commit_ts - 1;
            row.value = vec![i as u8; value_bytes];
            row.r#type = cdcpb::event::LogType::Commit as i32;
            pipeline.store.committed(&row).await.unwrap();
        }
        pipeline.resolve(&[7], 30);
        pipeline.store.finish().await.unwrap();
        (pipeline, root)
    }
    #[tokio::test]
    async fn remote_publication_batches_within_budget_without_splitting_commit_watermarks() {
        for remote in [false, true] {
            let (mut pipeline, root) = publication_source(1025, 1024).await;
            let (sender, mut receiver) = mpsc::channel(32);
            let mut publisher = Publisher::new(
                sender,
                "producer".into(),
                Some(if remote { "reader" } else { "producer" }.into()),
            );
            publisher.handshake().await.unwrap();
            publish_interval(
                &mut pipeline,
                30,
                &mut publisher,
                if remote { 64 << 10 } else { 16 << 20 },
                |_| {},
            )
            .await
            .unwrap();
            drop(publisher);
            let mut sequence = Sequence::default();
            let mut rows = 0;
            let mut first_chunks = 0;
            let mut points = Vec::new();
            while let Some(bytes) = receiver.recv().await {
                let bytes = bytes.unwrap();
                if remote {
                    assert!(bytes.len() <= 64 << 10);
                }
                let frame = Envelope::decode(&bytes[4..]).unwrap();
                if frame.handshake {
                    assert!(sequence.accept(frame.sequence, true, false));
                    continue;
                }
                let event = frame.events.unwrap().events.remove(0).event.unwrap();
                assert!(sequence.accept(frame.sequence, false, matches!(event, Event::Entries(_))));
                match event {
                    Event::Entries(entries) => {
                        if entries.entries[0].commit_ts == 10 {
                            first_chunks += 1;
                        }
                        rows += entries.entries.len();
                    }
                    Event::ResolvedTs(ts) => {
                        assert_eq!(rows, if ts == 10 { 1025 } else { 1026 });
                        points.push(ts);
                    }
                    _ => unreachable!(),
                }
            }
            assert!(first_chunks > 1);
            assert_eq!(points, if remote { vec![10, 30] } else { vec![30] });
            assert_eq!(pipeline.checkpoint, 30);
            assert_eq!(pipeline.store.stats.pending_rows.load(Ordering::Relaxed), 0);
            drop(pipeline);
            std::fs::remove_dir_all(root).unwrap();
        }
    }
    #[tokio::test]
    async fn cancelled_remote_interval_retires_only_its_fully_published_commit() {
        let (pipeline, root) = publication_source(1025, 1024).await;
        let (sender, mut receiver) = mpsc::channel(1);
        let task = tokio::spawn(async move {
            let mut pipeline = pipeline;
            let mut publisher = Publisher::new(sender, "producer".into(), Some("reader".into()));
            publisher.handshake().await.unwrap();
            let result =
                publish_interval(&mut pipeline, 30, &mut publisher, 64 << 10, |_| {}).await;
            (pipeline, result)
        });
        let mut rows = 0;
        loop {
            let bytes = tokio::time::timeout(Duration::from_secs(5), receiver.recv())
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            let frame = Envelope::decode(&bytes[4..]).unwrap();
            if frame.handshake {
                continue;
            }
            match frame.events.unwrap().events.remove(0).event.unwrap() {
                Event::Entries(entries) => {
                    assert!(entries.entries.iter().all(|r| r.commit_ts == 10));
                    rows += entries.entries.len();
                }
                Event::ResolvedTs(ts) => {
                    assert_eq!(ts, 10);
                    assert_eq!(rows, 1025);
                    break;
                }
                _ => unreachable!(),
            }
        }
        drop(receiver);
        let (pipeline, result) = task.await.unwrap();
        assert!(result.is_err());
        assert_eq!(pipeline.checkpoint, 10);
        assert_eq!(pipeline.store.stats.pending_rows.load(Ordering::Relaxed), 1);
        drop(pipeline);
        std::fs::remove_dir_all(root).unwrap();
    }
    #[tokio::test]
    async fn remote_bootstrap_coalesces_hundreds_of_small_commits_into_one_bounded_message() {
        let (mut pipeline, root) = publication_source(0, 3).await;
        pipeline.store.begin().await.unwrap();
        for i in 1..=800_u64 {
            let mut value = row();
            let end = value.key.len();
            value.key[end - 8..].copy_from_slice(&i.to_be_bytes());
            value.commit_ts = 20 + i;
            value.start_ts = value.commit_ts - 1;
            value.value = vec![i as u8; 3];
            pipeline.store.committed(&value).await.unwrap();
        }
        pipeline.resolve(&[7], 1000);
        pipeline.store.finish().await.unwrap();
        let (sender, mut receiver) = mpsc::channel(4096);
        let mut publisher = Publisher::new(sender, "producer".into(), Some("reader".into()));
        publisher.handshake().await.unwrap();
        let mut published = 0;
        publish_interval(&mut pipeline, 1000, &mut publisher, 128 << 10, |n| {
            published += n
        })
        .await
        .unwrap();
        drop(publisher);
        let mut sequence = Sequence::default();
        let mut commits = Vec::new();
        let mut frames = 0;
        let mut points = Vec::new();
        while let Some(bytes) = receiver.recv().await {
            let bytes = bytes.unwrap();
            assert!(bytes.len() <= 128 << 10);
            let frame = Envelope::decode(&bytes[4..]).unwrap();
            if frame.handshake {
                assert!(sequence.accept(frame.sequence, true, false));
                continue;
            }
            let event = frame.events.unwrap().events.remove(0).event.unwrap();
            assert!(sequence.accept(frame.sequence, false, matches!(event, Event::Entries(_))));
            match event {
                Event::Entries(rows) => {
                    frames += 1;
                    commits.extend(rows.entries.into_iter().map(|r| r.commit_ts));
                }
                Event::ResolvedTs(ts) => {
                    assert_eq!(commits.len(), 801);
                    points.push(ts);
                }
                _ => unreachable!(),
            }
        }
        assert_eq!(frames, 1);
        assert_eq!(published, 801);
        assert_eq!(commits, (20..=820).collect::<Vec<_>>());
        assert_eq!(points, [1000]);
        assert_eq!(pipeline.checkpoint, 1000);
        assert_eq!(pipeline.store.stats.pending_rows.load(Ordering::Relaxed), 0);
        drop(pipeline);
        std::fs::remove_dir_all(root).unwrap();
    }
    #[tokio::test]
    async fn partial_publication_preserves_the_cache_prefix_until_resolved_can_be_sent() {
        let (mut pipeline, root) = publication_source(2, 3).await;
        let (sender, mut receiver) = mpsc::channel(1);
        let task = tokio::spawn(async move {
            let result = publish_interval(
                &mut pipeline,
                30,
                &mut Publisher::legacy(sender.clone()),
                1 << 20,
                |_| {},
            )
            .await;
            (pipeline, result)
        });
        let first = receiver.recv().await.unwrap().unwrap();
        assert!(matches!(
            Envelope::decode(&first[4..])
                .unwrap()
                .events
                .unwrap()
                .events[0]
                .event,
            Some(Event::Entries(_))
        ));
        drop(receiver);
        let (mut pipeline, result) = task.await.unwrap();
        assert!(result.is_err());
        assert_eq!(pipeline.checkpoint, 5);
        assert_eq!(pipeline.store.stats.pending_rows.load(Ordering::Relaxed), 3);
        let (sender, mut receiver) = mpsc::channel(8);
        publish_interval(
            &mut pipeline,
            30,
            &mut Publisher::legacy(sender.clone()),
            1 << 20,
            |_| {},
        )
        .await
        .unwrap();
        drop(sender);
        let mut commits = Vec::new();
        let mut resolved = Vec::new();
        while let Some(bytes) = receiver.recv().await {
            let bytes = bytes.unwrap();
            let event = Envelope::decode(&bytes[4..])
                .unwrap()
                .events
                .unwrap()
                .events
                .remove(0)
                .event
                .unwrap();
            match event {
                Event::Entries(rows) => {
                    commits.extend(rows.entries.iter().map(|row| row.commit_ts))
                }
                Event::ResolvedTs(ts) => resolved.push(ts),
                _ => unreachable!(),
            }
        }
        assert_eq!(commits, [10, 10, 20]);
        assert_eq!(resolved, [30]);
        assert_eq!(pipeline.checkpoint, 30);
        assert_eq!(pipeline.store.stats.pending_rows.load(Ordering::Relaxed), 0);
        drop(pipeline);
        std::fs::remove_dir_all(root).unwrap();
    }
    #[tokio::test]
    async fn publication_cursor_preserves_every_chunk_of_a_commit_before_the_next_tso() {
        let (mut pipeline, root) = publication_source(1025, 1024).await;
        let (sender, mut receiver) = mpsc::channel(32);
        let mut published = 0;
        publish_interval(
            &mut pipeline,
            30,
            &mut Publisher::legacy(sender.clone()),
            1 << 20,
            |count| published += count,
        )
        .await
        .unwrap();
        drop(sender);
        let mut first_frames = 0;
        let mut commits = Vec::new();
        let mut resolved = Vec::new();
        while let Some(bytes) = receiver.recv().await {
            let bytes = bytes.unwrap();
            let event = Envelope::decode(&bytes[4..])
                .unwrap()
                .events
                .unwrap()
                .events
                .remove(0)
                .event
                .unwrap();
            match event {
                Event::Entries(rows) => {
                    if rows.entries[0].commit_ts == 10 {
                        first_frames += 1;
                    }
                    assert!(rows
                        .entries
                        .iter()
                        .all(|row| row.r#type == cdcpb::event::LogType::Committed as i32
                            && row.value.len() == 1024));
                    commits.extend(rows.entries.iter().map(|row| row.commit_ts));
                }
                Event::ResolvedTs(ts) => {
                    assert_eq!(commits.len(), if ts == 10 { 1025 } else { 1026 });
                    resolved.push(ts);
                }
                _ => unreachable!(),
            }
        }
        assert!(first_frames > 1);
        assert_eq!(published, 1026);
        assert_eq!(commits, [vec![10; 1025], vec![20]].concat());
        assert_eq!(resolved, [10, 30]);
        assert_eq!(pipeline.checkpoint, 30);
        assert_eq!(pipeline.store.stats.pending_rows.load(Ordering::Relaxed), 0);
        drop(pipeline);
        std::fs::remove_dir_all(root).unwrap();
    }
    #[tokio::test]
    async fn interrupted_publication_retires_only_the_prefix_with_a_queued_watermark() {
        let (mut pipeline, root) = publication_source(1, 3).await;
        let (sender, mut receiver) = mpsc::channel(1);
        let task = tokio::spawn(async move {
            let result = publish_interval(
                &mut pipeline,
                30,
                &mut Publisher::legacy(sender.clone()),
                1,
                |_| {},
            )
            .await;
            (pipeline, result)
        });
        let data = receiver.recv().await.unwrap().unwrap();
        assert!(matches!(
            Envelope::decode(&data[4..]).unwrap().events.unwrap().events[0].event,
            Some(Event::Entries(_))
        ));
        let resolved = receiver.recv().await.unwrap().unwrap();
        assert_eq!(
            Envelope::decode(&resolved[4..])
                .unwrap()
                .events
                .unwrap()
                .events[0]
                .event,
            Some(Event::ResolvedTs(10))
        );
        drop(receiver);
        let (mut pipeline, result) = task.await.unwrap();
        assert!(result.is_err());
        assert_eq!(pipeline.checkpoint, 10);
        assert_eq!(pipeline.store.stats.pending_rows.load(Ordering::Relaxed), 1);
        assert_eq!(pipeline.store.first(30).await.unwrap(), Some(20));
        drop(pipeline);
        std::fs::remove_dir_all(root).unwrap();
    }
    struct DropFixture {
        requests: Mutex<Vec<Subscribe>>,
        responses: Mutex<VecDeque<(Vec<u8>, &'static str)>>,
    }
    async fn drop_fixture(
        responses: Vec<(Vec<u8>, &'static str)>,
    ) -> (String, Arc<DropFixture>, tokio::task::JoinHandle<()>) {
        let fixture = Arc::new(DropFixture {
            requests: Mutex::default(),
            responses: Mutex::new(responses.into()),
        });
        async fn response(
            State(fixture): State<Arc<DropFixture>>,
            Json(request): Json<Subscribe>,
        ) -> impl IntoResponse {
            fixture.requests.lock().unwrap().push(request);
            let (bytes, capture) = fixture.responses.lock().unwrap().pop_front().unwrap();
            let sequenced = bytes
                .get(4..)
                .and_then(|body| {
                    let size = u32::from_be_bytes(bytes[..4].try_into().ok()?) as usize;
                    Envelope::decode(body.get(..size)?).ok()
                })
                .is_some_and(|frame| frame.sequence.is_some());
            let mut response = (
                [
                    ("x-ticdc-rs-capture-id", capture),
                    ("x-ticdc-rs-event-protocol", "1"),
                ],
                Body::from(bytes),
            )
                .into_response();
            if sequenced {
                response.headers_mut().insert(
                    "x-ticdc-rs-event-sequence",
                    axum::http::HeaderValue::from_static("1"),
                );
            }
            response
        }
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap().to_string();
        let app = Router::new()
            .route(PATH, post(response))
            .with_state(fixture.clone());
        let server = tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        (address, fixture, server)
    }
    fn drop_flow() -> Flow {
        Flow {
            readers: None,
            scheduling: Default::default(),
            collector: None,
            raw_pause: Arc::default(),
            limit: Arc::new(Semaphore::new(1 << 20)),
            bytes: 1 << 20,
            stats: Arc::default(),
        }
    }
    fn committed_frame(ts: u64) -> Vec<u8> {
        let mut value = row();
        value.commit_ts = ts;
        value.start_ts = ts - 1;
        encoded(Event::Entries(cdcpb::event::Entries {
            entries: vec![value],
        }))
    }
    fn sequenced(bytes: Vec<u8>, sequence: u64) -> Vec<u8> {
        let mut frame = Envelope::decode(&bytes[4..]).unwrap();
        frame.sequence = Some(sequence);
        encode(frame).unwrap().to_vec()
    }
    fn handshake() -> Vec<u8> {
        encode(Envelope {
            events: None,
            error: String::new(),
            fatal: false,
            sequence: Some(1),
            handshake: true,
        })
        .unwrap()
        .to_vec()
    }
    #[tokio::test]
    async fn lost_remote_data_cannot_publish_resolved_and_replays_partial_rows_once() {
        let (address, fixture, server) = drop_fixture(vec![
            (
                [
                    handshake(),
                    sequenced(encoded(Event::ResolvedTs(12)), 1),
                    sequenced(committed_frame(20), 2),
                    // Data sequence 3 disappeared, but its resolved signal arrives.
                    sequenced(encoded(Event::ResolvedTs(30)), 3),
                ]
                .concat(),
                "worker",
            ),
            (
                [
                    handshake(),
                    sequenced(committed_frame(20), 2),
                    sequenced(committed_frame(25), 3),
                    sequenced(encoded(Event::ResolvedTs(30)), 3),
                ]
                .concat(),
                "worker",
            ),
        ])
        .await;
        let mut request = request();
        request.receiver = Some("reader".into());
        let mut flow = drop_flow();
        let (collector, mut receiver) = super::super::collector::Controller::new(&[7], 10, 1 << 20);
        flow.collector = Some(collector.clone());
        let stats = flow.stats.clone();
        let (sender, legacy) = mpsc::channel(8);
        let task = tokio::spawn(receive_remote_with_drop(
            address,
            request,
            7,
            sender,
            flow,
            Default::default(),
            || async { false },
        ));
        let root =
            std::env::temp_dir().join(format!("message-loss-replay-{}", uuid::Uuid::new_v4()));
        let mut pipeline = Pipeline::new(
            [7],
            10,
            "message-loss-test",
            &root,
            Default::default(),
            stats.clone(),
        )
        .await
        .unwrap();
        pipeline
            .push(
                7,
                cdcpb::event::Row {
                    r#type: 5,
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        let mut points = Vec::new();
        for _ in 0..5 {
            let mut frame = tokio::time::timeout(Duration::from_secs(5), receiver.recv())
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            pipeline.store.begin().await.unwrap();
            for event in frame.message.events {
                match event.event.unwrap() {
                    Event::Entries(entries) => {
                        for row in entries.entries {
                            pipeline.push(7, row).await.unwrap();
                        }
                    }
                    Event::ResolvedTs(ts) => {
                        points.push(ts);
                        pipeline.resolve(&[7], ts);
                    }
                    _ => unreachable!(),
                }
            }
            pipeline.store.finish().await.unwrap();
            frame
                .delivery
                .take()
                .unwrap()
                .complete(pipeline.region_resolved(7).unwrap());
        }
        assert_eq!(points, [12, 30]);
        assert_eq!(collector.cursor(7), (1, 30));
        assert_eq!(pipeline.frontier(), 30);
        for ts in [20, 25] {
            assert_eq!(pipeline.store.batch(ts, &[], None).await.unwrap().len(), 1);
        }
        assert!(task
            .await
            .unwrap()
            .unwrap_err()
            .to_string()
            .contains("stream closed"));
        let checkpoints: Vec<_> = fixture
            .requests
            .lock()
            .unwrap()
            .iter()
            .map(|r| r.checkpoint)
            .collect();
        assert_eq!(checkpoints, [10, 12]);
        drop((receiver, legacy, pipeline));
        assert_eq!(stats.queued_bytes.load(Ordering::Relaxed), 0);
        std::fs::remove_dir_all(root).unwrap();
        server.abort();
        let _ = server.await;
    }
    #[tokio::test]
    async fn lost_handshake_resets_but_lost_resolved_does_not_advance_the_sequence() {
        for lost_handshake in [true, false] {
            let complete = [
                handshake(),
                sequenced(committed_frame(20), 2),
                // Intermediate resolved signals may disappear freely.
                sequenced(committed_frame(25), 3),
                sequenced(encoded(Event::ResolvedTs(30)), 3),
            ]
            .concat();
            let mut responses = vec![(complete, "worker")];
            if lost_handshake {
                responses.insert(0, (sequenced(encoded(Event::ResolvedTs(30)), 3), "worker"));
            }
            let (address, fixture, server) = drop_fixture(responses).await;
            let mut request = request();
            request.receiver = Some("reader".into());
            let (sender, mut receiver) = mpsc::channel(8);
            let task = tokio::spawn(receive_remote_with_drop(
                address,
                request,
                7,
                sender,
                drop_flow(),
                Default::default(),
                || async { false },
            ));
            let mut events = Vec::new();
            while let Some(frame) = tokio::time::timeout(Duration::from_secs(5), receiver.recv())
                .await
                .unwrap()
            {
                events.extend(
                    frame
                        .unwrap()
                        .message
                        .events
                        .into_iter()
                        .map(|e| e.event.unwrap()),
                );
            }
            assert_eq!(events.len(), 3);
            assert_eq!(events.last(), Some(&Event::ResolvedTs(30)));
            assert!(task
                .await
                .unwrap()
                .unwrap_err()
                .to_string()
                .contains("stream closed"));
            {
                let requests = fixture.requests.lock().unwrap();
                assert_eq!(requests.len(), if lost_handshake { 2 } else { 1 });
                assert!(requests.iter().all(|r| r.checkpoint == 10));
            }
            server.abort();
            let _ = server.await;
        }
    }
    #[tokio::test]
    async fn collector_release_closes_old_http_body_and_replays_from_consumed_progress() {
        let mut large = row();
        large.commit_ts = 15;
        large.start_ts = 14;
        large.value = vec![0; 3200];
        let (address, fixture, server) = drop_fixture(vec![
            (
                [
                    committed_frame(12),
                    encoded(Event::Entries(cdcpb::event::Entries {
                        entries: vec![large],
                    })),
                    encoded(Event::ResolvedTs(100)),
                ]
                .concat(),
                "worker",
            ),
            (
                [
                    committed_frame(12),
                    committed_frame(15),
                    encoded(Event::ResolvedTs(20)),
                ]
                .concat(),
                "worker",
            ),
        ])
        .await;
        let mut flow = drop_flow();
        let (collector, mut receiver) = super::super::collector::Controller::new(&[7, 8], 10, 4096);
        flow.collector = Some(collector.clone());
        let stats = flow.stats.clone();
        let (sender, legacy) = mpsc::channel(8);
        let task = tokio::spawn(receive_remote_with_drop(
            address,
            request(),
            7,
            sender,
            flow.clone(),
            Default::default(),
            || async { false },
        ));
        let handed = tokio::time::timeout(Duration::from_secs(5), receiver.recv())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        tokio::time::timeout(Duration::from_secs(5), async {
            while stats.queued_bytes.load(Ordering::Relaxed) < 3000 {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        // Keep path 7's handler busy while real transport buffers fill. Path 8
        // supplies new work after the native five-second deadlock interval.
        tokio::time::sleep(Duration::from_millis(5100)).await;
        collector
            .enqueue(
                8,
                0,
                Received {
                    interval: None,
                    message: cdcpb::ChangeDataEvent {
                        events: vec![cdcpb::Event {
                            region_id: 8,
                            request_id: 1,
                            event: Some(Event::ResolvedTs(20)),
                        }],
                        ..Default::default()
                    },
                    _charge: flow.raw_charge(32, async { false }).await.unwrap(),
                    delivery: None,
                    _batch_charges: Vec::new(),
                },
            )
            .await;
        assert_eq!(collector.generation(7), 1);
        let healthy = receiver.recv().await.unwrap().unwrap();
        assert_eq!(healthy.message.events[0].region_id, 8);

        let root = std::env::temp_dir().join(format!("collector-replay-{}", uuid::Uuid::new_v4()));
        let mut pipeline = Pipeline::new(
            [7, 8],
            10,
            "collector-test",
            &root,
            Default::default(),
            stats.clone(),
        )
        .await
        .unwrap();
        for id in [7, 8] {
            pipeline
                .push(
                    id,
                    cdcpb::event::Row {
                        r#type: 5,
                        ..Default::default()
                    },
                )
                .await
                .unwrap();
        }
        // The handed frame survives release, even though its acknowledgement
        // belongs to the old generation. Replaying it must keep one stored row.
        let mut frames = VecDeque::from([healthy, handed]);
        let mut resolved = Vec::new();
        for index in 0..5 {
            let mut frame = if index < 2 {
                frames.pop_front().unwrap()
            } else {
                tokio::time::timeout(Duration::from_secs(5), receiver.recv())
                    .await
                    .unwrap()
                    .unwrap()
                    .unwrap()
            };
            pipeline.store.begin().await.unwrap();
            for event in frame.message.events {
                match event.event.unwrap() {
                    Event::Entries(entries) => {
                        for row in entries.entries {
                            assert_eq!(row.value, vec![1, 2, 3]);
                            pipeline.push(event.region_id, row).await.unwrap();
                        }
                    }
                    Event::ResolvedTs(ts) => {
                        resolved.push(ts);
                        pipeline.resolve(&[event.region_id], ts);
                    }
                    _ => unreachable!(),
                }
            }
            pipeline.store.finish().await.unwrap();
            let delivery = frame.delivery.take().unwrap();
            let progress = pipeline.region_resolved(delivery.path()).unwrap();
            delivery.complete(progress);
        }
        assert_eq!(resolved, [20, 20]);
        assert_eq!(pipeline.frontier(), 20);
        assert_eq!(pipeline.checkpoint, 10);
        for ts in [12, 15] {
            assert_eq!(pipeline.store.batch(ts, &[], None).await.unwrap().len(), 1);
        }
        assert!(task
            .await
            .unwrap()
            .unwrap_err()
            .to_string()
            .contains("stream closed"));
        {
            let requests = fixture.requests.lock().unwrap();
            assert_eq!(requests.len(), 2);
            assert_eq!(requests[1].checkpoint, 10);
        }
        assert_eq!(stats.queued_bytes.load(Ordering::Relaxed), 0);
        drop((receiver, legacy, pipeline));
        std::fs::remove_dir_all(root).unwrap();
        server.abort();
        let _ = server.await;
    }
    #[tokio::test]
    async fn collector_release_supersedes_an_ordered_drop_before_its_prefix_is_consumed() {
        let (address, fixture, server) = drop_fixture(vec![
            (
                [
                    committed_frame(12),
                    encoded(Event::ResolvedTs(12)),
                    committed_frame(20),
                ]
                .concat(),
                "worker",
            ),
            (
                [
                    committed_frame(12),
                    committed_frame(20),
                    encoded(Event::ResolvedTs(20)),
                ]
                .concat(),
                "worker",
            ),
        ])
        .await;
        let (collector, mut receiver) = super::super::collector::Controller::new(&[7], 10, 1 << 20);
        let mut flow = drop_flow();
        flow.collector = Some(collector.clone());
        let stats = flow.stats.clone();
        let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let invoked = calls.clone();
        let (sender, legacy) = mpsc::channel(8);
        let task = tokio::spawn(receive_remote_with_drop(
            address,
            request(),
            7,
            sender,
            flow,
            Default::default(),
            move || {
                let call = invoked.fetch_add(1, Ordering::Relaxed);
                std::future::ready(call == 2)
            },
        ));
        tokio::time::timeout(Duration::from_secs(5), async {
            while calls.load(Ordering::Relaxed) < 3 {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        // Memory release can supersede an ordered marker before its queued
        // prefix is consumed. Replay must use consumed watermark 10, not 12.
        collector.release_for_test(7);
        let mut commits = Vec::new();
        let mut resolved = Vec::new();
        for _ in 0..3 {
            let mut frame = tokio::time::timeout(Duration::from_secs(5), receiver.recv())
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            match frame.message.events.remove(0).event.unwrap() {
                Event::Entries(entries) => {
                    commits.extend(entries.entries.into_iter().map(|r| r.commit_ts))
                }
                Event::ResolvedTs(ts) => resolved.push(ts),
                _ => unreachable!(),
            }
            frame.delivery.take().unwrap().complete(10);
        }
        assert_eq!(commits, [12, 20]);
        assert_eq!(resolved, [20]);
        assert!(task
            .await
            .unwrap()
            .unwrap_err()
            .to_string()
            .contains("stream closed"));
        {
            let requests = fixture.requests.lock().unwrap();
            assert_eq!(requests.len(), 2);
            assert_eq!(requests[1].checkpoint, 10);
        }
        drop((receiver, legacy));
        assert_eq!(stats.queued_bytes.load(Ordering::Relaxed), 0);
        server.abort();
        let _ = server.await;
    }
    #[tokio::test]
    async fn in_flight_frames_reach_quota_admission_after_their_path_is_paused() {
        let (address, fixture, server) = drop_fixture(vec![
            (
                [encoded(Event::ResolvedTs(12)), committed_frame(20)].concat(),
                "worker",
            ),
            (
                [committed_frame(20), encoded(Event::ResolvedTs(20))].concat(),
                "worker",
            ),
        ])
        .await;
        let (collector, mut receiver) =
            super::super::collector::Controller::new(&[7, 8, 9, 10], 10, 1024);
        let sql = collector.sink_delivery(&[7], 11);
        let mut flow = drop_flow();
        flow.collector = Some(collector.clone());
        let stats = flow.stats.clone();
        let other = collector.clone();
        let charged = stats.clone();
        let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let invoked = calls.clone();
        let (sender, legacy) = mpsc::channel(8);
        let task = tokio::spawn(receive_remote_with_drop(
            address,
            request(),
            7,
            sender,
            flow,
            Default::default(),
            move || {
                let call = invoked.fetch_add(1, Ordering::Relaxed);
                let other = other.clone();
                let stats = charged.clone();
                async move {
                    if call == 0 {
                        let permit = Arc::new(Semaphore::new(0))
                            .acquire_many_owned(0)
                            .await
                            .unwrap();
                        stats.queued_bytes.fetch_add(2048, Ordering::Relaxed);
                        other
                            .enqueue_with_drop(
                                8,
                                0,
                                Received {
                                    interval: None,
                                    message: cdcpb::ChangeDataEvent {
                                        events: vec![cdcpb::Event {
                                            region_id: 8,
                                            event: Some(Event::Entries(cdcpb::event::Entries {
                                                entries: vec![row()],
                                            })),
                                            ..Default::default()
                                        }],
                                        ..Default::default()
                                    },
                                    _charge: Charge {
                                        _permit: permit,
                                        bytes: 2048,
                                        stats,
                                    },
                                    _batch_charges: Vec::new(),
                                    delivery: None,
                                },
                                false,
                            )
                            .await;
                    }
                    false
                }
            },
        ));
        tokio::time::timeout(Duration::from_secs(5), async {
            while calls.load(Ordering::Relaxed) < 2 {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        assert_eq!(collector.cursor(7), (0, 10));
        assert_eq!(fixture.requests.lock().unwrap().len(), 1);
        assert!(
            tokio::time::timeout(Duration::from_millis(20), collector.readable(7, 0))
                .await
                .is_err()
        );
        collector.release_for_test(8);
        drop(sql);
        let mut points = Vec::new();
        let mut commits = Vec::new();
        for _ in 0..3 {
            let mut frame = tokio::time::timeout(Duration::from_secs(5), receiver.recv())
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            let mut checkpoint = points.last().copied().unwrap_or(10);
            match frame.message.events.remove(0).event.unwrap() {
                Event::ResolvedTs(ts) => {
                    points.push(ts);
                    checkpoint = ts;
                }
                Event::Entries(entries) => {
                    commits.extend(entries.entries.into_iter().map(|r| r.commit_ts))
                }
                _ => unreachable!(),
            }
            frame.delivery.take().unwrap().complete(checkpoint);
        }
        assert_eq!(points, [12, 20]);
        assert_eq!(commits, [20]);
        assert_eq!(fixture.requests.lock().unwrap()[1].checkpoint, 12);
        assert!(task
            .await
            .unwrap()
            .unwrap_err()
            .to_string()
            .contains("stream closed"));
        drop((receiver, legacy));
        assert_eq!(stats.queued_bytes.load(Ordering::Relaxed), 0);
        server.abort();
        let _ = server.await;
    }
    #[tokio::test]
    async fn managed_drop_waits_for_the_sql_handler_and_replays_after_its_ordered_prefix() {
        let (address, fixture, server) = drop_fixture(vec![
            (
                [
                    committed_frame(12),
                    encoded(Event::ResolvedTs(12)),
                    committed_frame(20),
                    encoded(Event::ResolvedTs(100)),
                ]
                .concat(),
                "worker",
            ),
            (
                [committed_frame(20), encoded(Event::ResolvedTs(20))].concat(),
                "worker",
            ),
        ])
        .await;
        let (collector, mut receiver) =
            super::super::collector::Controller::new(&[7, 8], 10, 1 << 20);
        let sql = collector.sink_delivery(&[7], 11);
        let mut flow = drop_flow();
        flow.collector = Some(collector.clone());
        // A managed path must not wait behind this unrelated raw semaphore.
        let raw = flow
            .limit
            .clone()
            .acquire_many_owned(flow.bytes)
            .await
            .unwrap();
        let stats = flow.stats.clone();
        let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let invoked = calls.clone();
        let (sender, legacy) = mpsc::channel(8);
        let task = tokio::spawn(receive_remote_with_drop(
            address,
            request(),
            7,
            sender,
            flow,
            Default::default(),
            move || {
                let call = invoked.fetch_add(1, Ordering::Relaxed);
                std::future::ready(call == 2)
            },
        ));
        tokio::time::timeout(Duration::from_secs(5), async {
            while calls.load(Ordering::Relaxed) < 3 {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        tokio::time::sleep(Duration::from_millis(1100)).await;
        assert_eq!(fixture.requests.lock().unwrap().len(), 1);
        assert_eq!(collector.cursor(7), (0, 10));
        assert!(
            tokio::time::timeout(Duration::from_millis(20), receiver.recv())
                .await
                .is_err()
        );
        drop(sql);
        let mut commits = Vec::new();
        let mut resolved = Vec::new();
        for _ in 0..4 {
            let mut frame = tokio::time::timeout(Duration::from_secs(5), receiver.recv())
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            let mut checkpoint = resolved.last().copied().unwrap_or(10);
            match frame.message.events.remove(0).event.unwrap() {
                Event::Entries(entries) => {
                    commits.extend(entries.entries.into_iter().map(|r| r.commit_ts))
                }
                Event::ResolvedTs(ts) => {
                    resolved.push(ts);
                    checkpoint = ts;
                }
                _ => unreachable!(),
            }
            frame.delivery.take().unwrap().complete(checkpoint);
        }
        assert_eq!(commits, [12, 20]);
        assert_eq!(resolved, [12, 20]);
        assert_eq!(collector.cursor(7), (1, 20));
        assert_eq!(fixture.requests.lock().unwrap()[1].checkpoint, 12);
        assert!(task
            .await
            .unwrap()
            .unwrap_err()
            .to_string()
            .contains("stream closed"));
        drop((receiver, legacy, raw));
        assert_eq!(stats.queued_bytes.load(Ordering::Relaxed), 0);
        server.abort();
        let _ = server.await;
    }
    #[tokio::test]
    async fn dropped_batch_discards_its_old_tail_and_replays_partial_rows_from_admitted_resolved() {
        let (address, fixture, server) = drop_fixture(vec![
            (
                [
                    committed_frame(12),
                    encoded(Event::ResolvedTs(12)),
                    committed_frame(15),
                    committed_frame(20),
                    encoded(Event::ResolvedTs(100)),
                ]
                .concat(),
                "worker",
            ),
            (
                [
                    committed_frame(15),
                    committed_frame(20),
                    encoded(Event::ResolvedTs(20)),
                ]
                .concat(),
                "worker",
            ),
        ])
        .await;
        let mut subscription = request();
        let table = Table::from_value(&subscription.tables[0], "", "").unwrap();
        let (start, end) = table.spans().remove(0);
        subscription.span = Some(Span {
            table_id: table.physical[0],
            start,
            end,
        });
        let expected = serde_json::to_value(&subscription).unwrap();
        let flow = drop_flow();
        let stats = flow.stats.clone();
        let root = std::env::temp_dir().join(format!("remote-drop-{}", uuid::Uuid::new_v4()));
        let mut pipeline = Pipeline::new(
            [7],
            10,
            "drop-test",
            &root,
            Default::default(),
            stats.clone(),
        )
        .await
        .unwrap();
        pipeline
            .push(
                7,
                cdcpb::event::Row {
                    r#type: cdcpb::event::LogType::Initialized as i32,
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        let (sender, mut receiver) = mpsc::channel(8);
        let mut calls = 0;
        let task = tokio::spawn(receive_remote_with_drop(
            address,
            subscription,
            7,
            sender,
            flow,
            Default::default(),
            move || {
                calls += 1;
                std::future::ready(calls == 4)
            },
        ));
        let mut commits = Vec::new();
        let mut resolved = Vec::new();
        while let Some(frame) = tokio::time::timeout(Duration::from_secs(5), receiver.recv())
            .await
            .unwrap()
        {
            for event in frame.unwrap().message.events {
                assert_eq!(event.region_id, 7);
                match event.event.unwrap() {
                    Event::Entries(entries) => {
                        for row in entries.entries {
                            commits.push(row.commit_ts);
                            pipeline.push(7, row).await.unwrap();
                        }
                    }
                    Event::ResolvedTs(ts) => {
                        resolved.push(ts);
                        pipeline.resolve(&[7], ts);
                    }
                    _ => panic!("unexpected event"),
                }
            }
        }
        assert!(task
            .await
            .unwrap()
            .unwrap_err()
            .to_string()
            .contains("stream closed"));
        assert_eq!(commits, [12, 15, 15, 20]);
        assert_eq!(resolved, [12, 20]);
        assert_eq!(pipeline.frontier(), 20);
        assert_eq!(pipeline.checkpoint, 10);
        for ts in [12, 15, 20] {
            assert_eq!(pipeline.store.batch(ts, &[], None).await.unwrap().len(), 1);
        }
        {
            let requests = fixture.requests.lock().unwrap();
            assert_eq!(requests.len(), 2);
            assert_eq!(serde_json::to_value(&requests[0]).unwrap(), expected);
            let mut replacement = serde_json::to_value(&requests[1]).unwrap();
            assert_eq!(replacement["checkpoint"], 12);
            replacement["checkpoint"] = json!(10);
            assert_eq!(replacement, expected);
        }
        assert_eq!(stats.queued_bytes.load(Ordering::Relaxed), 0);
        drop(pipeline);
        let _ = std::fs::remove_dir_all(root);
        server.abort();
        let _ = server.await;
    }
    #[tokio::test]
    async fn drop_callback_leaves_resolved_signals_on_the_same_stream() {
        let (address, fixture, server) = drop_fixture(vec![(
            [
                encoded(Event::ResolvedTs(12)),
                encoded(Event::ResolvedTs(20)),
            ]
            .concat(),
            "worker",
        )])
        .await;
        let (sender, mut receiver) = mpsc::channel(8);
        let task = tokio::spawn(receive_remote_with_drop(
            address,
            request(),
            7,
            sender,
            drop_flow(),
            Default::default(),
            || std::future::ready(true),
        ));
        let mut frames = 0;
        while receiver.recv().await.is_some() {
            frames += 1;
        }
        assert!(task
            .await
            .unwrap()
            .unwrap_err()
            .to_string()
            .contains("stream closed"));
        assert_eq!(frames, 2);
        assert_eq!(fixture.requests.lock().unwrap().len(), 1);
        server.abort();
        let _ = server.await;
    }
    #[tokio::test]
    async fn drop_does_not_hide_invalid_rows_or_replace_their_stream() {
        let mut invalid = row();
        invalid.key = b"outside table".to_vec();
        let (address, fixture, server) = drop_fixture(vec![(
            encoded(Event::Entries(cdcpb::event::Entries {
                entries: vec![invalid],
            })),
            "worker",
        )])
        .await;
        let (sender, mut receiver) = mpsc::channel(8);
        let task = tokio::spawn(receive_remote_with_drop(
            address,
            request(),
            7,
            sender,
            drop_flow(),
            Default::default(),
            || std::future::ready(true),
        ));
        assert!(receiver.recv().await.is_none());
        assert!(task
            .await
            .unwrap()
            .unwrap_err()
            .to_string()
            .contains("invalid committed row"));
        assert_eq!(fixture.requests.lock().unwrap().len(), 1);
        server.abort();
        let _ = server.await;
    }
    #[tokio::test]
    async fn receiver_cancellation_interrupts_the_drop_reset_wait() {
        let (address, fixture, server) = drop_fixture(vec![(committed_frame(20), "worker")]).await;
        let (sender, receiver) = mpsc::channel(8);
        let dropped = Arc::new(tokio::sync::Notify::new());
        let entered = dropped.clone();
        let flow = drop_flow();
        let stats = flow.stats.clone();
        let task = tokio::spawn(receive_remote_with_drop(
            address,
            request(),
            7,
            sender,
            flow,
            Default::default(),
            move || {
                entered.notify_one();
                std::future::ready(true)
            },
        ));
        tokio::time::timeout(Duration::from_secs(2), dropped.notified())
            .await
            .unwrap();
        drop(receiver);
        tokio::time::timeout(Duration::from_millis(500), task)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(fixture.requests.lock().unwrap().len(), 1);
        assert_eq!(stats.queued_bytes.load(Ordering::Relaxed), 0);
        server.abort();
        let _ = server.await;
    }
    #[tokio::test]
    async fn replacement_stream_rechecks_capture_identity_before_accepting_replayed_rows() {
        let (address, fixture, server) = drop_fixture(vec![
            (committed_frame(20), "worker"),
            (committed_frame(20), "other-worker"),
        ])
        .await;
        let (sender, mut receiver) = mpsc::channel(8);
        let task = tokio::spawn(receive_remote_with_drop(
            address,
            request(),
            7,
            sender,
            drop_flow(),
            Default::default(),
            || std::future::ready(true),
        ));
        assert!(
            tokio::time::timeout(Duration::from_secs(3), receiver.recv())
                .await
                .unwrap()
                .is_none()
        );
        assert!(task
            .await
            .unwrap()
            .unwrap_err()
            .to_string()
            .contains("capture identity changed"));
        assert_eq!(fixture.requests.lock().unwrap().len(), 2);
        server.abort();
        let _ = server.await;
    }

    async fn receive(
        chunks: Vec<Vec<u8>>,
    ) -> (anyhow::Error, Vec<Received>, Arc<crate::sorter::Stats>) {
        receive_for(request(), chunks).await
    }
    async fn receive_for(
        request: Subscribe,
        chunks: Vec<Vec<u8>>,
    ) -> (anyhow::Error, Vec<Received>, Arc<crate::sorter::Stats>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap().to_string();
        let chunks = Arc::new(Mutex::new(Some(chunks)));
        let app = Router::new().route(
            PATH,
            post(move || {
                let chunks = chunks.lock().unwrap().take().unwrap();
                async move {
                    let (send, receive) = mpsc::channel(1);
                    tokio::spawn(async move {
                        for bytes in chunks {
                            if send
                                .send(Ok::<_, std::io::Error>(Bytes::from(bytes)))
                                .await
                                .is_err()
                            {
                                break;
                            }
                            tokio::task::yield_now().await;
                        }
                    });
                    (
                        [
                            ("x-ticdc-rs-capture-id", "worker"),
                            ("x-ticdc-rs-event-protocol", "1"),
                        ],
                        Body::from_stream(ReceiverStream::new(receive)),
                    )
                }
            }),
        );
        let server = tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        let stats = Arc::new(crate::sorter::Stats::default());
        let flow = Flow {
            readers: None,
            scheduling: Default::default(),
            collector: None,
            raw_pause: Arc::default(),
            limit: Arc::new(Semaphore::new(1 << 20)),
            bytes: 1 << 20,
            stats: stats.clone(),
        };
        let (sender, mut receiver) = mpsc::channel(8);
        let task = tokio::spawn(receive_remote(
            address,
            request,
            7,
            sender,
            flow,
            Default::default(),
        ));
        let mut frames = Vec::new();
        while let Some(frame) = tokio::time::timeout(Duration::from_secs(5), receiver.recv())
            .await
            .unwrap()
        {
            frames.push(frame.unwrap());
        }
        let error = task.await.unwrap().unwrap_err();
        server.abort();
        (error, frames, stats)
    }
    #[tokio::test]
    async fn remote_storage_failure_retains_its_fatal_classification() {
        for fatal in [false, true] {
            let envelope = Envelope {
                events: None,
                error: "event sorter failed: disk quota exceeded".into(),
                fatal,
                sequence: None,
                handshake: false,
            };
            let (error, frames, _) = receive(vec![encode(envelope).unwrap().to_vec()]).await;
            assert!(frames.is_empty());
            assert_eq!(error.is::<Fatal>(), fatal);
            assert_eq!(error.is::<RemoteFailure>(), !fatal);
            // A peer's text alone must never trigger a topology rebuild.
            assert!(!error.is::<Reconfigure>());
            assert!(error.to_string().contains("disk quota exceeded"));
        }
    }
    #[tokio::test]
    async fn fragmented_wire_preserves_committed_preimages_and_orders_watermarks() {
        let mut wire = encoded(Event::Entries(cdcpb::event::Entries {
            entries: vec![row()],
        }));
        wire.extend(encoded(Event::ResolvedTs(20)));
        let chunks = wire.chunks(3).map(<[u8]>::to_vec).collect();
        let (error, frames, stats) = receive(chunks).await;
        assert!(error.to_string().contains("stream closed"));
        assert_eq!(frames.len(), 2);
        assert_eq!(frames[0].message.events[0].region_id, 7);
        assert_eq!(frames[0].message.events[0].request_id, 1);
        let Some(Event::Entries(entries)) = &frames[0].message.events[0].event else {
            panic!("missing rows")
        };
        assert_eq!(entries.entries[0], row());
        assert_eq!(
            frames[1].message.events[0].event,
            Some(Event::ResolvedTs(20))
        );
        assert!(stats.queued_bytes.load(Ordering::Relaxed) > 0);
        drop(frames);
        assert_eq!(stats.queued_bytes.load(Ordering::Relaxed), 0);
    }
    #[tokio::test]
    async fn bounded_remote_stream_rejects_rows_from_a_sibling_span() {
        let mut request = request();
        let table = Table::from_value(&request.tables[0], "", "").unwrap();
        let (start, end) = table.spans().remove(0);
        let middle = crate::codec::comparable(&row().key);
        request.span = Some(Span {
            table_id: table.physical[0],
            start,
            end: middle.clone(),
        });
        let (_, frames, stats) = receive_for(
            request.clone(),
            vec![
                encoded(Event::Entries(cdcpb::event::Entries {
                    entries: vec![row()],
                })),
                encoded(Event::ResolvedTs(20)),
            ],
        )
        .await;
        assert!(frames.is_empty());
        assert_eq!(stats.queued_bytes.load(Ordering::Relaxed), 0);
        request.span = Some(Span {
            table_id: table.physical[0],
            start: middle,
            end,
        });
        let (_, frames, _) = receive_for(
            request,
            vec![
                encoded(Event::Entries(cdcpb::event::Entries {
                    entries: vec![row()],
                })),
                encoded(Event::ResolvedTs(20)),
            ],
        )
        .await;
        assert_eq!(frames.len(), 2);
    }
    #[tokio::test]
    async fn truncated_resolved_frame_cannot_publish_a_watermark_for_its_preceding_rows() {
        let rows = encoded(Event::Entries(cdcpb::event::Entries {
            entries: vec![row()],
        }));
        let mut resolved = encoded(Event::ResolvedTs(20));
        resolved.pop();
        let (error, frames, _) = receive(vec![rows, resolved]).await;
        assert!(error.to_string().contains("stream closed"));
        assert_eq!(frames.len(), 1);
        assert!(matches!(
            frames[0].message.events[0].event,
            Some(Event::Entries(_))
        ));
    }
    #[tokio::test]
    async fn zero_length_event_frame_rejects_the_following_watermark() {
        let mut wire = 0u32.to_be_bytes().to_vec();
        wire.extend(encoded(Event::ResolvedTs(20)));
        let (error, frames, _) = receive(vec![wire]).await;
        assert!(error
            .to_string()
            .contains("invalid event-service frame length 0"));
        assert!(frames.is_empty());
    }
    #[tokio::test]
    async fn invalid_ranges_2pc_records_and_regressing_watermarks_are_rejected() {
        for bad in [
            {
                let mut r = row();
                r.key = b"outside-assigned-table".to_vec();
                encoded(Event::Entries(cdcpb::event::Entries { entries: vec![r] }))
            },
            {
                let mut r = row();
                r.r#type = cdcpb::event::LogType::Prewrite as i32;
                encoded(Event::Entries(cdcpb::event::Entries { entries: vec![r] }))
            },
            encoded(Event::ResolvedTs(9)),
            (MAX_FRAME as u32 + 1).to_be_bytes().to_vec(),
        ] {
            let (_, frames, _) = receive(vec![bad]).await;
            assert!(frames.is_empty());
        }
        let (error, frames, _) = receive(vec![
            encoded(Event::ResolvedTs(20)),
            encoded(Event::ResolvedTs(19)),
        ])
        .await;
        assert_eq!(frames.len(), 1);
        assert!(error.to_string().contains("regressed"));
        let (error, frames, _) = receive(vec![
            encoded(Event::ResolvedTs(20)),
            encoded(Event::Entries(cdcpb::event::Entries {
                entries: vec![row()],
            })),
        ])
        .await;
        assert_eq!(frames.len(), 1);
        assert!(error.to_string().contains("invalid committed row"));
    }
