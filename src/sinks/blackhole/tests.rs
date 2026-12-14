    use super::*;

    #[test]
    fn active_inventory_is_scoped_to_one_puller_even_for_empty_selection() {
        let stats = Arc::new(crate::sorter::Stats::default());
        assert!(stats.blackhole_inventory.lock().unwrap().is_none());
        let first = ActiveInventory::enter(&stats, &[]);
        let before = stats.blackhole_inventory.lock().unwrap().clone().unwrap();
        assert!(before.tables.is_empty());
        drop(first);
        assert!(stats.blackhole_inventory.lock().unwrap().is_none());
        let second = ActiveInventory::enter(&stats, &[]);
        let after = stats.blackhole_inventory.lock().unwrap().clone().unwrap();
        assert_ne!(before.generation, after.generation);
        drop(second);
        assert!(stats.blackhole_inventory.lock().unwrap().is_none());
    }

    #[test]
    fn source_subscription_selection_uses_eligibility_not_metadata_decode_mode() {
        let fixture: serde_json::Value =
            serde_json::from_str(include_str!("../../../tests/fixtures/preflight-catalog.json")).unwrap();
        let mut catalog = Catalog {
            catalog_version: 1,
            filter: FilterSpec {
                rules: vec!["*.*".into()],
                case_sensitive: false,
            },
            table_route: Default::default(),
            force_replicate: true,
            next_key: 1,
            tables: vec![],
            views: vec![],
        };
        for name in ["pk", "nokey"] {
            let info = fixture["tables"]
                .as_array()
                .unwrap()
                .iter()
                .find(|t| t["name"]["O"] == name)
                .unwrap();
            catalog
                .add(&Table::from_value_mode(info, "selection", name, true).unwrap())
                .unwrap();
        }
        assert_eq!(
            selected(&catalog, false)
                .unwrap()
                .iter()
                .map(|t| t.name.as_str())
                .collect::<Vec<_>>(),
            ["pk"]
        );
        assert_eq!(selected(&catalog, true).unwrap().len(), 2);
        let mut info = catalog.tables[0].schema.clone();
        info["pk_is_handle"] = serde_json::json!(false);
        info["cols"][0]["type"]["Flag"] = serde_json::json!(0);
        catalog.tables[0]
            .set(&Table::from_value_mode(&info, "selection", "pk", true).unwrap())
            .unwrap();
        assert!(selected(&catalog, false).unwrap().is_empty());
        info["pk_is_handle"] = serde_json::json!(true);
        info["cols"][0]["type"]["Flag"] = serde_json::json!(4099);
        catalog.tables[0]
            .set(&Table::from_value_mode(&info, "selection", "pk", true).unwrap())
            .unwrap();
        assert_eq!(selected(&catalog, false).unwrap().len(), 1);
    }

    fn record() -> Record {
        Record {
            version: 1,
            cluster_id: 7,
            feed: "7:managed:test:feed".into(),
            baseline: 10,
            checkpoint: 20,
            rows: 2,
            ddls: 1,
            last_synced: 19,
        }
    }

    #[test]
    fn durable_cursor_rejects_wrong_source_feed_baseline_and_invalid_boundaries() {
        let original = record();
        original.validate(7, &original.feed, 10).unwrap();
        for (cluster, feed, baseline) in [
            (8, original.feed.as_str(), 10),
            (7, "other", 10),
            (7, original.feed.as_str(), 11),
        ] {
            assert!(original.validate(cluster, feed, baseline).is_err());
        }
        for (checkpoint, synced) in [(9, 0), (20, 21)] {
            let mut invalid = original.clone();
            invalid.checkpoint = checkpoint;
            invalid.last_synced = synced;
            assert!(invalid.validate(7, &original.feed, 10).is_err());
        }
        let mut value = serde_json::to_value(original).unwrap();
        value["unrecognized"] = serde_json::json!(true);
        assert!(serde_json::from_value::<Record>(value).is_err());
    }

    #[tokio::test]
    async fn blackhole_cannot_fall_through_to_a_sql_registry() {
        let spec = crate::mq::Spec::parse("blackhole://?aa=bb", vec![]).unwrap();
        let error = crate::mq::Sink::connect(spec, "this is not a SQL URI", "feed", None)
            .await
            .err()
            .unwrap();
        assert!(error.to_string().contains("without a SQL registry"));
        assert!(Spec { blackhole: false }.validate().is_err());
    }

    #[tokio::test]
    #[ignore = "requires BLACKHOLE_TEST_PD pointing to an owned test PD/etcd"]
    async fn checkpoint_cas_and_assignment_fencing_on_real_etcd() {
        let endpoint = std::env::var("BLACKHOLE_TEST_PD").unwrap();
        let pd = Pd::connect(&endpoint).await.unwrap();
        let cluster = format!("blackhole-test-{}", uuid::Uuid::new_v4());
        let (failed, _failure) = tokio::sync::watch::channel(false);
        let mut presence =
            crate::presence::Presence::register(&endpoint, &cluster, "127.0.0.1:1", failed)
                .await
                .unwrap();
        assert!(presence.try_lead().await.unwrap());
        let root = presence.authority().unwrap();
        let feed = format!("{}:managed:cursor-test:feed", pd.cluster_id);
        let mut first = Cursor::open(&root, &feed, pd.cluster_id, 10).await.unwrap();
        let mut stale = Cursor::open(&root, &feed, pd.cluster_id, 10).await.unwrap();
        let mut next = first.record.clone();
        next.checkpoint = 20;
        next.rows = 1;
        next.last_synced = 20;
        first.commit(next.clone()).await.unwrap();
        let error = stale.commit(next.clone()).await.unwrap_err();
        assert!(error.is::<crate::ddl::Fatal>());
        assert_eq!(stale.record.checkpoint, 10);
        assert_eq!(
            read(&root, &feed, pd.cluster_id, 10).await.unwrap(),
            Some(next.clone())
        );
        let mut regressed = next.clone();
        regressed.checkpoint = 19;
        assert!(first.commit(regressed).await.is_err());
        let old = root
            .assign("blackhole-owner-test", b"old".to_vec(), &root.capture_id)
            .await
            .unwrap();
        let mut old_cursor = Cursor::open(&old, &feed, pd.cluster_id, 10).await.unwrap();
        let new = root
            .assign("blackhole-owner-test", b"new".to_vec(), &root.capture_id)
            .await
            .unwrap();
        let mut successor = Cursor::open(&new, &feed, pd.cluster_id, 10).await.unwrap();
        next.checkpoint = 30;
        assert!(old_cursor.commit(next.clone()).await.is_err());
        assert_eq!(
            read(&root, &feed, pd.cluster_id, 10)
                .await
                .unwrap()
                .unwrap()
                .checkpoint,
            20
        );
        successor.commit(next.clone()).await.unwrap();
        assert_eq!(
            read(&root, &feed, pd.cluster_id, 10).await.unwrap(),
            Some(next)
        );
        remove(&root, &feed).await.unwrap();
        assert!(read(&root, &feed, pd.cluster_id, 10)
            .await
            .unwrap()
            .is_none());
        presence.close().await;
    }
