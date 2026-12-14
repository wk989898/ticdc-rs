    use super::*;
    use object_store::memory::InMemory;
    use std::fs;

    #[tokio::test]
    async fn object_cleanup_preserves_cutoff_sibling_and_undated_objects() {
        let store = Arc::new(InMemory::new());
        let paths = [
            "data/t/2020-01-01/old.csv",
            "data/t/2020-01-02/boundary.csv",
            "data/metadata",
            "data-sibling/t/2020-01-01/keep.csv",
        ];
        for path in paths {
            store.put(&Path::from(path), vec![1].into()).await.unwrap();
        }
        let removed = remove_expired(
            &Backend::Object(store.clone()),
            "data",
            "2020-01-02",
            Arc::new(AtomicBool::new(false)),
        )
        .await
        .unwrap();
        assert_eq!(removed, 1);
        assert!(store.head(&Path::from(paths[0])).await.is_err());
        for path in &paths[1..] {
            assert!(store.head(&Path::from(*path)).await.is_ok());
        }
    }

    #[tokio::test]
    async fn scheduler_follows_checkpoint_retries_backend_errors_and_stops_on_drop() {
        let directory =
            std::env::temp_dir().join(format!("ticdc-cleanup-{}", uuid::Uuid::new_v4()));
        let store = super::super::file::Store::open(&format!("file://{}", directory.display()))
            .await
            .unwrap();
        let folder = directory.join("test/table/2020-01-01");
        fs::create_dir_all(&folder).unwrap();
        let data = folder.join("old.csv");
        fs::write(&data, "retained").unwrap();
        let tso = |day| {
            (chrono::NaiveDate::from_ymd_opt(2020, 1, day)
                .unwrap()
                .and_hms_opt(12, 0, 0)
                .unwrap()
                .and_utc()
                .timestamp_millis() as u64)
                << 18
        };
        let published = Arc::new(AtomicU64::new(tso(2)));
        let mut policy = Policy {
            file_expiration_days: 0,
            file_cleanup_cron_spec: "@every 1s".into(),
        };
        for days in [0, -1, 1] {
            policy.file_expiration_days = days;
            let separator = if days == 1 { "month" } else { "day" };
            assert!(start(
                Some(&policy),
                separator,
                Backend::File(store.clone()),
                String::new(),
                published.clone(),
                "disabled".into()
            )
            .unwrap()
            .is_none());
        }
        let service = start(
            Some(&policy),
            "day",
            Backend::File(store),
            String::new(),
            published.clone(),
            "checkpoint".into(),
        )
        .unwrap()
        .unwrap();
        // Even though the wall clock is years later, the checkpoint retains
        // the boundary date. Leave enough time for at least one real tick.
        tokio::time::sleep(Duration::from_millis(1200)).await;
        assert!(data.is_file());
        let lock = directory.join("_ticdc_rs/file.lock");
        let unavailable = directory.join("_ticdc_rs/offline.lock");
        fs::rename(&lock, &unavailable).unwrap();
        published.store(tso(3), Ordering::Release);
        tokio::time::sleep(Duration::from_millis(1200)).await;
        assert!(
            data.is_file(),
            "a failed cleanup must preserve files for retry"
        );
        fs::rename(&unavailable, &lock).unwrap();
        tokio::time::timeout(Duration::from_secs(3), async {
            while data.exists() {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("cleanup must retry the recovered backend");
        drop(service);
        fs::create_dir_all(&folder).unwrap();
        fs::write(&data, "after stop").unwrap();
        tokio::time::sleep(Duration::from_millis(1200)).await;
        assert!(
            data.is_file(),
            "dropping the sink must cancel future cleanup"
        );
        fs::remove_dir_all(directory).unwrap();
    }
