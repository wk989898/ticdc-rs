    use super::*;
    use std::sync::Arc;
    fn row(
        table: i64,
        start: u64,
        commit: u64,
        handle: u64,
        kind: u64,
    ) -> crate::cdcpb::event::Row {
        let mut key = vec![b't'];
        key.extend_from_slice(&((table as u64) ^ (1 << 63)).to_be_bytes());
        key.extend_from_slice(b"_r");
        key.extend_from_slice(&(handle ^ (1 << 63)).to_be_bytes());
        crate::cdcpb::event::Row {
            key,
            start_ts: start,
            commit_ts: commit,
            r#type: crate::cdcpb::event::LogType::Committed as i32,
            op_type: if kind == 0 { 2 } else { 1 },
            value: if kind == 0 { vec![] } else { vec![7; 8192] },
            old_value: if kind == 2 { vec![] } else { vec![8; 8192] },
            ..Default::default()
        }
    }
    #[tokio::test]
    async fn slow_events_group_real_sorter_pages_by_physical_table_start_and_commit() {
        let root = std::env::temp_dir().join(format!("slow-events-{}", uuid::Uuid::new_v4()));
        let mut store = crate::sorter::Store::open(
            &root,
            "event-groups",
            crate::sorter::Spec {
                memory_quota_bytes: 1 << 20,
                disk_quota_bytes: 32 << 20,
            },
            Arc::default(),
        )
        .await
        .unwrap();
        for handle in (1..=72).rev() {
            store
                .received(&row(41, 101, 200, handle, handle % 3))
                .await
                .unwrap();
        }
        for value in [
            row(41, 102, 200, 80, 2),
            row(42, 101, 200, 90, 1),
            row(41, 103, 201, 100, 0),
        ] {
            store.received(&value).await.unwrap();
        }
        let mut seen = Vec::new();
        walk(&mut store, 201, |value| {
            seen.push(value);
            std::future::ready(())
        })
        .await
        .unwrap();
        assert_eq!(
            seen,
            vec![
                Event::Dml {
                    table: 41,
                    start: 101,
                    commit: 200
                },
                Event::Dml {
                    table: 41,
                    start: 102,
                    commit: 200
                },
                Event::Dml {
                    table: 42,
                    start: 101,
                    commit: 200
                },
                Event::Dml {
                    table: 41,
                    start: 103,
                    commit: 201
                }
            ]
        );
        let mut cursor = Vec::new();
        let first = store.batch(200, &cursor, None).await.unwrap();
        assert!(first.len() < 72);
        cursor = first.last().unwrap().key.clone();
        assert!(!store.batch(200, &cursor, None).await.unwrap().is_empty());
        let mut malformed = row(41, 101, 200, 1, 0);
        malformed.key = b"foreign-key".to_vec();
        assert!(Event::row(&malformed).is_err());
        drop(store);
        std::fs::remove_dir_all(root).unwrap();
    }
