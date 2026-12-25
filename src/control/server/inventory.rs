//! Retry a complete native inventory only when its revision proof changed.
use anyhow::Result;
use std::{fmt, future::Future, time::Duration};

#[derive(Debug)]
pub(super) struct Changed(pub(super) &'static str);
impl fmt::Display for Changed {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} dispatcher inventory changed during the read", self.0)
    }
}
impl std::error::Error for Changed {}

pub(super) async fn read<T, F, Fut>(mut snapshot: F) -> Result<T>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<T>>,
{
    for attempt in 0..5 {
        match snapshot().await {
            Err(error) if error.is::<Changed>() && attempt < 4 => {
                // Discard every partial observation. The next attempt reloads
                // the layout, parent, actors and final revision comparisons.
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            result => return result,
        }
    }
    unreachable!()
}

#[cfg(test)]
mod tests {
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
}
