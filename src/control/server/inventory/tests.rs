    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[tokio::test]
    async fn inventory_retry_returns_only_the_fresh_revision_after_a_read_race() {
        let calls = AtomicUsize::new(0);
        let current = read(|| async {
            let revision = calls.fetch_add(1, Ordering::SeqCst) + 1;
            if revision < 3 {
                return Err(anyhow::Error::new(Changed("SQL")).context("native tables"));
            }
            Ok(vec![(revision, "current physical dispatcher")])
        })
        .await
        .unwrap();
        assert_eq!(current, vec![(3, "current physical dispatcher")]);
        assert_eq!(calls.load(Ordering::SeqCst), 3);
    }

    #[tokio::test]
    async fn inventory_retry_stops_after_five_revision_races_without_an_inventory() {
        let calls = AtomicUsize::new(0);
        let error = read::<Vec<String>, _, _>(|| async {
            calls.fetch_add(1, Ordering::SeqCst);
            Err(Changed("redo").into())
        })
        .await
        .unwrap_err();
        assert!(error.is::<Changed>());
        assert_eq!(
            error.to_string(),
            "redo dispatcher inventory changed during the read"
        );
        assert_eq!(calls.load(Ordering::SeqCst), 5);
    }

    #[tokio::test]
    async fn inventory_retry_preserves_authority_and_network_errors_immediately() {
        for fenced in [true, false] {
            let calls = AtomicUsize::new(0);
            let error = read::<Vec<String>, _, _>(|| async {
                calls.fetch_add(1, Ordering::SeqCst);
                if fenced {
                    Err(crate::presence::AssignmentChanged.into())
                } else {
                    anyhow::bail!("peer connection failed")
                }
            })
            .await
            .unwrap_err();
            assert_eq!(calls.load(Ordering::SeqCst), 1);
            if fenced {
                assert!(error.is::<crate::presence::AssignmentChanged>());
            } else {
                assert_eq!(error.to_string(), "peer connection failed");
            }
        }
    }
