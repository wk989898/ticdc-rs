    use super::*;

    #[test]
    fn lock_cutoff_keeps_the_native_physical_time_fence() {
        let resolved = (1000 << 18) | 123;
        assert_eq!(target(resolved, 4999 << 18), None);
        assert_eq!(target(resolved, 5000 << 18), Some(5000 << 18));
        assert_eq!(target(resolved, (9000 << 18) | 99), Some(5000 << 18));
    }
    #[tokio::test]
    async fn lock_tasks_deduplicate_clusters_bound_concurrency_and_release_after_abort() {
        let limit = Arc::new(Limit::default());
        let first = limit.take((1, 10)).unwrap();
        assert!(limit.take((1, 10)).is_none());
        let second = limit.take((2, 10)).unwrap();
        assert!(limit.take((1, 20)).is_none());
        drop(second);
        let task = tokio::spawn(async move {
            let _first = first;
            std::future::pending::<()>().await;
        });
        task.abort();
        let _ = task.await;
        assert_eq!(limit.permits.available_permits(), 2);
        assert!(limit.take((1, 10)).is_none());
        assert!(limit.take((1, 20)).is_some());
    }
