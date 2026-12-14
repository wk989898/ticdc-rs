    use super::super::archive;
    use super::*;
    use std::path::PathBuf;
    #[tokio::test]
    async fn draining_waits_for_capture_release_and_keeps_the_lock_exclusive() {
        let root = std::env::temp_dir().join(format!("redo-drain-lock-{}", unique_id().unwrap()));
        let capture = capture_lock(&root, None).await.unwrap();
        let draining = root.clone();
        let mut waiter = tokio::spawn(async move { capture_lock(&draining, None).await });
        assert!(tokio::time::timeout(Duration::from_millis(50), &mut waiter)
            .await
            .is_err());
        drop(capture);
        let drain = tokio::time::timeout(Duration::from_secs(2), waiter)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        let other = OpenOptions::new()
            .read(true)
            .write(true)
            .open(root.join("capture.lock"))
            .unwrap();
        assert!(matches!(
            other.try_lock(),
            Err(std::fs::TryLockError::WouldBlock)
        ));
        drop(drain);
        other.try_lock().unwrap();
        drop(other);
        std::fs::remove_dir_all(root).unwrap();
    }
    #[test]
    fn config_requires_explicit_supported_consistency_and_scopes_archive_generations() {
        let spec: Consistent =
            serde_json::from_value(json!({"level":"eventual","storage":"file:///tmp/redo%20root"}))
                .unwrap();
        assert!(spec.enabled().unwrap());
        assert_eq!(spec.disk_quota_bytes, 10 << 30);
        assert_ne!(
            spec.location("controller", "feed", "generation-a")
                .unwrap()
                .root,
            spec.location("controller", "feed", "generation-b")
                .unwrap()
                .root
        );
        assert_eq!(
            spec.location("controller", "feed", "generation-a")
                .unwrap()
                .root,
            PathBuf::from("/tmp/redo root/controller/feed/generation-a")
        );
        for value in [
            json!({"level":"strict"}),
            json!({"level":"eventual","storage":"gcs://bucket/path"}),
            json!({"level":"eventual","storage":"file:///tmp","disk-quota-bytes":1}),
            json!({"level":"none","storage":"file:///tmp"}),
            json!({"level":"none","retention-seconds":0}),
        ] {
            assert!(serde_json::from_value::<Consistent>(value)
                .unwrap()
                .enabled()
                .is_err());
        }
        assert!(serde_json::from_value::<Consistent>(
            json!({"level":"eventual","storage":"file:///tmp","flush-interval":100})
        )
        .is_err());
        assert!(ReplicaConfig::default().redo().unwrap().is_none());
    }
    #[tokio::test]
    async fn managed_metadata_is_owned_and_protects_the_snapshot_baseline_before_publication() {
        let root =
            std::env::temp_dir().join(format!("ticdc-rs-managed-redo-{}", unique_id().unwrap()));
        let state = json!({"owner":"controller/feed/generation","cluster_id":7,"source_ts":100,"baseline":100,"snapshot":true,"snapshot_done":false,"copied":5,"catalog":{"tables":[{"schema":{"db_name":"db","table_name":"new","id":11}}]},"reservations":[["db","old"]]});
        let writer = archive::Writer::open(&root, Some(Meta::new(97, state).unwrap()), 10 << 20)
            .await
            .unwrap();
        assert!(meta(&Location::file(&root).unwrap(), "another-owner")
            .await
            .is_err());
        let saved = meta(
            &Location::file(&root).unwrap(),
            "controller/feed/generation",
        )
        .await
        .unwrap()
        .unwrap();
        let (feed, ts) = gc(&saved, 7).unwrap();
        assert_eq!(ts, 100);
        assert!(feed.starts_with("7:redo:"));
        assert!(gc(&saved, 8).is_err());
        assert_eq!(status(&saved)["resolved_tso"], 97);
        assert_eq!(status(&saved)["rows_copied"], 5);
        assert_eq!(status(&saved)["tables"][0]["table"], "db.new");
        assert!(drain(
            &Location::file(&root).unwrap(),
            "controller/feed/generation",
            "mysql://root@127.0.0.1:1",
            false,
            None,
        )
        .await
        .is_err());
        drop(writer);
        // No SQL session can have run against an unpublished initial snapshot.
        drain(
            &Location::file(&root).unwrap(),
            "controller/feed/generation",
            "mysql://root@127.0.0.1:1",
            true,
            None,
        )
        .await
        .unwrap();
        std::fs::remove_dir_all(root).unwrap();
    }
