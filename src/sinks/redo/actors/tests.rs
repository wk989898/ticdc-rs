    use super::*;

    #[derive(Deserialize)]
    struct ScheduledRecording {
        before: layout::Plan,
        after: layout::Plan,
        work: Work,
        assignment_key: String,
    }

    fn scheduled_recording() -> ScheduledRecording {
        serde_json::from_str(include_str!(
            "scheduled_inventory_native_recording.json"
        ))
        .unwrap()
    }

    #[tokio::test]
    #[ignore = "requires BLACKHOLE_TEST_PD pointing to an owned test PD/etcd"]
    async fn native_whole_redo_writer_cohort_rebinds_exact_roles_and_keeps_physical_instances() {
        let endpoint = std::env::var("BLACKHOLE_TEST_PD").unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap().to_string();
        let token = uuid::Uuid::new_v4().to_string();
        let (failed, failure) = watch::channel(false);
        let (stop, stopped) = watch::channel(false);
        let mut presence = crate::presence::Presence::register(
            &endpoint,
            &format!("redo-writer-cohort-{token}"),
            &address,
            failed,
        )
        .await
        .unwrap();
        assert!(presence.try_lead().await.unwrap());
        let root = presence.authority().unwrap();
        let pd = crate::source::Pd::connect(&endpoint).await.unwrap();
        let feed = format!("{}:managed:{token}:cohort", pd.cluster_id);
        let owner = format!("{feed}/redo/generation");
        let parent=root.assign(&feed,serde_json::to_vec(&json!({"run":true,"coordinator":root.capture_id,"coordinator_epoch":root.coordinator_epoch,"capture":root.local_capture_id,"binding":{"cluster_id":pd.cluster_id},"entry":{"state":"normal","generation":"generation","redo":{"level":"eventual"}}})).unwrap(),&root.local_capture_id).await.unwrap();
        let meta = Meta {
            version: 1,
            id: token,
            base: 10,
            checkpoint: 10,
            resolved: 10,
            retained_from: None,
            capture: json!({"owner":owner,"cluster_id":pd.cluster_id}),
        };
        let namespace = format!("{}:redo:{}", pd.cluster_id, meta.id);
        let registry = Registry::new(
            crate::worker::Config::from_env().unwrap(),
            presence.registration(),
            pd.cluster_id,
            stopped,
            failure,
        );
        let served = registry.clone();
        let server =
            tokio::spawn(async move { axum::serve(listener, served.router()).await.unwrap() });
        let job: Value =
            serde_json::from_str(include_str!("../../../../tests/fixtures/add-column-job.json")).unwrap();
        let layout_for = |id: i64| {
            let mut info = job["binlog"]["TableInfo"].clone();
            info["id"] = id.into();
            let table = crate::codec::Table::from_value(&info, "test", "cohort").unwrap();
            let (start, end) = table.spans()[0].clone();
            layout::Layout {
                physical: vec![id],
                spans: vec![layout::Replica {
                    id: format!("replica-{id}"),
                    capture: root.local_capture_id.clone(),
                    span: crate::source::Span {
                        table_id: id,
                        start,
                        end,
                    },
                }],
            }
        };
        let mut plan = layout::Plan::default();
        plan.tables.insert(101, layout_for(101));
        plan.tables.insert(102, layout_for(102));
        let rev = plan.commit(&parent, &namespace, 0).await.unwrap();
        let http = client(&parent.tls).unwrap();
        let first = bind_writer_layout(&parent, &meta, &plan, rev, &http, false)
            .await
            .unwrap();
        assert_eq!(first.len(), 2);
        assert_eq!(first[0].1, first[1].1);
        let mut prior = Vec::new();
        for (work, revision) in first {
            let role = work.role().unwrap();
            let guard = tokio::time::timeout(
                Duration::from_secs(5),
                registry.acquire(&role, revision, Kind::Writer),
            )
            .await
            .unwrap()
            .unwrap();
            prior.push((
                work,
                revision,
                guard.actor.physical.instance,
                guard.authority.clone(),
            ));
        }
        // A transient ownership check failure fences only this delivery handle.
        // A fresh activation must revalidate the unchanged assignment in PD.
        let (work, revision, _, fenced) = &prior[0];
        let role = work.role().unwrap();
        let physical = registry
            .wait(&role, *revision)
            .await
            .unwrap()
            .physical
            .clone();
        fenced.fail();
        assert!(registry
            .acquire(&role, *revision, Kind::Writer)
            .await
            .is_err());
        registry.prune().await;
        registry
            .install(&Request {
                role: role.clone(),
                revision: *revision,
            })
            .await
            .unwrap();
        {
            let guard = registry
                .acquire(&role, *revision, Kind::Writer)
                .await
                .unwrap();
            assert!(Arc::ptr_eq(&physical, &guard.actor.physical));
            assert!(fenced.is_fenced());
            guard.authority.check().await.unwrap();
        }
        plan.tables.insert(103, layout_for(103));
        let next = plan.commit(&parent, &namespace, rev).await.unwrap();
        let second = bind_writer_layout(&parent, &meta, &plan, next, &http, false)
            .await
            .unwrap();
        assert_eq!(second.len(), 3);
        assert!(second
            .iter()
            .all(|(_, r)| *r == second[0].1 && *r > prior[0].1));
        for (work, revision) in second {
            let role = work.role().unwrap();
            let guard = tokio::time::timeout(
                Duration::from_secs(5),
                registry.acquire(&role, revision, Kind::Writer),
            )
            .await
            .unwrap()
            .unwrap();
            if let Some((old, old_revision, instance, old_authority)) =
                prior.iter().find(|x| x.0.shape.table == work.shape.table)
            {
                assert_eq!(old.shape, work.shape);
                assert_eq!(*instance, guard.actor.physical.instance);
                assert!(old_authority.check().await.is_err());
                assert!(registry
                    .install(&Request {
                        role: role.clone(),
                        revision: *old_revision
                    })
                    .await
                    .is_err());
            }
            assert_eq!(guard.work.layout_revision, next);
            guard.authority.check().await.unwrap();
        }
        let stale = Request {
            role: prior[0].0.role().unwrap(),
            revision: prior[0].1,
        };
        let url = format!("http://{address}{ACTIVATE_COHORT_PATH}");
        let rejected = http.post(&url).json(&[&stale]).send().await.unwrap();
        assert_eq!(rejected.status(), StatusCode::CONFLICT);
        let duplicate = http
            .post(&url)
            .json(&[&stale, &stale])
            .send()
            .await
            .unwrap();
        assert_eq!(duplicate.status(), StatusCode::BAD_REQUEST);
        stop.send_replace(true);
        presence.close().await;
        server.abort();
        let _ = server.await;
        println!("REDO_WHOLE_WRITER_COHORT_NATIVE exact_revision=true stale_role_rejected=true physical_instances_retained=true duplicate_batch_rejected=true");
    }
    #[tokio::test]
    async fn writer_activation_parallelizes_distinct_tables_and_keeps_layout_order() {
        use std::sync::atomic::AtomicUsize;
        let recording = scheduled_recording();
        let groups = recording
            .before
            .tables
            .into_iter()
            .map(|(table, layout)| (table, layout.spans))
            .collect::<Vec<_>>();
        assert!(groups.len() > WRITER_TABLE_CONCURRENCY);
        let expected = groups
            .iter()
            .flat_map(|(table, replicas)| {
                replicas
                    .iter()
                    .map(move |replica| (*table, replica.id.clone()))
            })
            .collect::<Vec<_>>();
        let first = groups
            .iter()
            .take(WRITER_TABLE_CONCURRENCY)
            .map(|(table, _)| *table)
            .collect::<std::collections::BTreeSet<_>>();
        let first = Arc::new(first);
        let barrier = Arc::new(tokio::sync::Barrier::new(WRITER_TABLE_CONCURRENCY));
        let active = Arc::new(AtomicUsize::new(0));
        let peak = Arc::new(AtomicUsize::new(0));
        let task_active = active.clone();
        let task_peak = peak.clone();
        let result = tokio::time::timeout(
            Duration::from_secs(2),
            ordered_writer_groups(groups, move |table, replicas| {
                let first = first.clone();
                let barrier = barrier.clone();
                let active = task_active.clone();
                let peak = task_peak.clone();
                async move {
                    let current = active.fetch_add(1, Ordering::SeqCst) + 1;
                    peak.fetch_max(current, Ordering::SeqCst);
                    if first.contains(&table) {
                        barrier.wait().await;
                    }
                    // Distinct table completions can arrive out of order.
                    tokio::task::yield_now().await;
                    let result = replicas
                        .into_iter()
                        .map(|replica| (table, replica.id))
                        .collect();
                    active.fetch_sub(1, Ordering::SeqCst);
                    Ok(result)
                }
            }),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(result, expected);
        assert_eq!(peak.load(Ordering::SeqCst), WRITER_TABLE_CONCURRENCY);
        assert_eq!(active.load(Ordering::SeqCst), 0);
    }

    #[test]
    fn accepted_redo_inventory_survives_native_topology_reconfiguration() {
        use sha2::{Digest, Sha256};

        let recording = scheduled_recording();
        let work = recording.work;
        let meta = work.meta(1, 2);
        let role = work.role().unwrap();
        assert!(recording
            .assignment_key
            .ends_with(&format!("{:x}", Sha256::digest(role.as_bytes()))));
        let physical = work.shape.span.as_ref().unwrap().table_id;
        for (plan, count) in [(&recording.before, 32), (&recording.after, 22)] {
            assert_eq!(plan.tables.len(), 10);
            let mut absent = BTreeMap::new();
            include_scheduled_ranges(&meta, plan, Kind::Writer, &mut absent).unwrap();
            assert_eq!(absent.len(), count + 1);
            assert!(absent.values().all(|(node, _)| node.is_empty()));
            assert_eq!(absent.values().filter(|(_, table)| *table == 0).count(), 1);
            assert_eq!(absent[&role].1, physical);

            let mut observed = BTreeMap::from([
                (role.clone(), (work.capture.clone(), physical)),
                ("actual-discovery".into(), (work.capture.clone(), 999)),
            ]);
            include_scheduled_ranges(&meta, plan, Kind::Writer, &mut observed).unwrap();
            assert_eq!(observed.len(), count + 2);
            assert_eq!(observed[&role], (work.capture.clone(), physical));
            assert_eq!(observed["actual-discovery"].1, 999);

            let mut replay = BTreeMap::new();
            include_scheduled_ranges(&meta, plan, Kind::Replay, &mut replay).unwrap();
            assert_eq!(replay.len(), count);
            assert!(replay
                .values()
                .all(|(node, table)| node.is_empty() && *table > 0));
            let mut replay_work = work.clone();
            replay_work.kind = Kind::Replay;
            assert_eq!(replay[&replay_work.role().unwrap()].1, physical);
        }
    }

    #[test]
    fn accepted_redo_inventory_rejects_inconsistent_identities() {
        let recording = scheduled_recording();
        let meta = recording.work.meta(1, 2);
        let role = recording.work.role().unwrap();
        let mut roles = BTreeMap::from([(role, ("wrong".into(), -1))]);
        assert!(
            include_scheduled_ranges(&meta, &recording.before, Kind::Writer, &mut roles).is_err()
        );

        let mut duplicate = recording.before;
        let layout = duplicate.tables.values_mut().next().unwrap();
        layout.spans.push(layout.spans[0].clone());
        assert!(
            include_scheduled_ranges(&meta, &duplicate, Kind::Writer, &mut BTreeMap::new())
                .is_err()
        );
        let layout = duplicate.tables.values_mut().next().unwrap();
        layout.spans.pop();
        layout.spans[0].span.table_id = -1;
        assert!(
            include_scheduled_ranges(&meta, &duplicate, Kind::Replay, &mut BTreeMap::new())
                .is_err()
        );
    }

    fn assignment() -> Value {
        json!({"run":true,"target":"remote-maintainer","coordinator":"owner",
            "coordinator_epoch":3,"binding":{"cluster_id":7}})
    }

    #[test]
    fn trigger_follows_the_exact_remote_maintainer_parent() {
        assert_eq!(
            parent("7:managed:c:f/redo/generation").unwrap(),
            "7:managed:c:f"
        );
        assert!(parent("7:managed:c:f/redo/").is_err());
        assert_eq!(
            maintainer_record(
                &serde_json::to_vec(&assignment()).unwrap(),
                10,
                10,
                7,
                "owner",
                3
            )
            .unwrap(),
            "remote-maintainer"
        );
        assert!(maintainer_record(
            &serde_json::to_vec(&assignment()).unwrap(),
            9,
            10,
            7,
            "owner",
            3
        )
        .is_err());
    }

    #[test]
    fn trigger_rejects_stopped_foreign_or_missing_parent_targets() {
        let valid = assignment();
        for (field, value) in [
            ("run", json!(false)),
            ("target", json!("")),
            ("coordinator", json!("other")),
            ("coordinator_epoch", json!(4)),
            ("binding", json!({"cluster_id":8})),
        ] {
            let mut changed = valid.clone();
            changed[field] = value;
            assert!(
                maintainer_record(
                    &serde_json::to_vec(&changed).unwrap(),
                    10,
                    10,
                    7,
                    "owner",
                    3
                )
                .is_err(),
                "{field}"
            );
        }
    }
