    use super::*;
    struct Directory(PathBuf);
    impl Directory {
        fn new() -> Self {
            Self(std::env::temp_dir().join(format!("ticdc-file-{}", uuid::Uuid::new_v4())))
        }
        fn uri(&self) -> String {
            format!("file://{}", self.0.display())
        }
    }
    impl Drop for Directory {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }
    #[tokio::test]
    async fn independent_local_writers_cannot_both_replace_the_same_version() {
        let directory = Directory::new();
        let first = Store::open(&directory.uri()).await.unwrap();
        let second = Store::open(&directory.uri()).await.unwrap();
        let old = first
            .put("metadata", b"original".to_vec(), PutMode::Create)
            .await
            .unwrap();
        let (a, b) = tokio::join!(
            first.put("metadata", b"first".to_vec(), PutMode::Update(old.clone())),
            second.put("metadata", b"second".to_vec(), PutMode::Update(old.clone()))
        );
        assert_eq!(usize::from(a.is_ok()) + usize::from(b.is_ok()), 1);
        assert!(conflict(
            a.as_ref().err().or_else(|| b.as_ref().err()).unwrap()
        ));
        let reopened = Store::open(&directory.uri()).await.unwrap();
        let (bytes, version) = reopened.get("metadata", 16).await.unwrap().unwrap();
        assert!(bytes == b"first" || bytes == b"second");
        assert_ne!(version, old);
        assert!(conflict(
            &reopened
                .put("metadata", b"late".to_vec(), PutMode::Update(old))
                .await
                .unwrap_err()
        ));
        assert_eq!(
            reopened.get("metadata", 16).await.unwrap().unwrap().0,
            bytes
        );
        assert!(reopened.get("metadata", 1).await.is_err());
    }
    #[tokio::test]
    async fn immutable_local_publication_survives_reopen_without_pending_files() {
        let directory = Directory::new();
        let first = Store::open(&directory.uri()).await.unwrap();
        let second = Store::open(&directory.uri()).await.unwrap();
        let name = "db/table/1/meta/CDC_test.index";
        let (a, b) = tokio::join!(
            first.put(name, b"first\n".to_vec(), PutMode::Create),
            second.put(name, b"second\n".to_vec(), PutMode::Create)
        );
        assert_eq!(usize::from(a.is_ok()) + usize::from(b.is_ok()), 1);
        assert!(conflict(
            a.as_ref().err().or_else(|| b.as_ref().err()).unwrap()
        ));
        let store = Store::open(&directory.uri()).await.unwrap();
        assert!(store.get(name, 32).await.unwrap().is_some());
        let parent = directory.0.join("db/table/1/meta");
        assert_eq!(fs::read_dir(parent).unwrap().count(), 1);
        assert!(store
            .put("../escape", vec![], PutMode::Create)
            .await
            .is_err());
        store.remove(name).await.unwrap();
        assert!(store.get(name, 32).await.unwrap().is_none());
    }
    #[tokio::test]
    async fn cleanup_uses_strict_date_boundary_and_does_not_follow_symlinks() {
        let directory = Directory::new();
        let outside = Directory::new();
        let store = Store::open(&directory.uri()).await.unwrap();
        fs::create_dir_all(&outside.0).unwrap();
        fs::write(outside.0.join("retained"), b"outside").unwrap();
        for name in [
            "db/t/2000-01-01/x.csv",
            "db/t/2000-01-02/keep.csv",
            "metadata",
        ] {
            store.put(name, vec![1], PutMode::Create).await.unwrap();
        }
        std::os::unix::fs::symlink(&outside.0, directory.0.join("db/t/2000-01-01/link")).unwrap();
        let stopped = Arc::new(std::sync::atomic::AtomicBool::new(false));
        assert_eq!(store.expire("2000-01-02".into(), stopped).await.unwrap(), 2);
        assert!(!directory.0.join("db/t/2000-01-01").exists());
        assert!(directory.0.join("db/t/2000-01-02/keep.csv").is_file());
        assert!(directory.0.join("metadata").is_file() && outside.0.join("retained").is_file());
    }
    #[tokio::test]
    async fn cleanup_waiting_for_another_writer_cancels_without_removing_files() {
        let directory = Directory::new();
        let store = Store::open(&directory.uri()).await.unwrap();
        store
            .put("db/t/2000-01-01/x.csv", vec![1], PutMode::Create)
            .await
            .unwrap();
        let held = store.lock().unwrap();
        let stopped = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let task = tokio::spawn({
            let store = store.clone();
            let flag = stopped.clone();
            async move { store.expire("2000-01-02".into(), flag).await }
        });
        tokio::time::sleep(Duration::from_millis(20)).await;
        stopped.store(true, Ordering::Release);
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(1), task)
                .await
                .unwrap()
                .unwrap()
                .unwrap(),
            0
        );
        assert!(directory.0.join("db/t/2000-01-01/x.csv").is_file());
        drop(held);
    }
