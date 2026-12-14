    use super::*;
    use std::{pin::Pin, task::Poll};
    async fn pending<F: Future>(mut future: Pin<&mut F>) {
        std::future::poll_fn(|cx| {
            assert!(future.as_mut().poll(cx).is_pending());
            Poll::Ready(())
        })
        .await
    }
    #[tokio::test]
    async fn overlapping_requests_require_a_probe_started_after_arrival() {
        let probe = Probe::default();
        let calls = AtomicU64::new(0);
        let release = tokio::sync::Notify::new();
        let mut first = Box::pin(probe.run(async {
            calls.fetch_add(1, Ordering::Relaxed);
            release.notified().await;
            Ok(())
        }));
        pending(first.as_mut()).await;
        let mut second = Box::pin(probe.run(async {
            calls.fetch_add(1, Ordering::Relaxed);
            Ok(())
        }));
        let mut third = Box::pin(probe.run(async {
            calls.fetch_add(1, Ordering::Relaxed);
            Ok(())
        }));
        pending(second.as_mut()).await;
        pending(third.as_mut()).await;
        release.notify_one();
        first.await.unwrap();
        second.await.unwrap();
        third.await.unwrap();
        assert_eq!(calls.load(Ordering::Relaxed), 2);
        probe
            .run(async {
                calls.fetch_add(1, Ordering::Relaxed);
                Ok(())
            })
            .await
            .unwrap();
        assert_eq!(
            calls.load(Ordering::Relaxed),
            3,
            "a later serial request needs a fresh check"
        );
    }
    #[tokio::test]
    async fn failed_probe_does_not_authorize_waiting_requests() {
        let probe = Probe::default();
        let release = tokio::sync::Notify::new();
        let mut first = Box::pin(probe.run(async {
            release.notified().await;
            anyhow::bail!("root ended")
        }));
        pending(first.as_mut()).await;
        let calls = AtomicU64::new(0);
        let mut second = Box::pin(probe.run(async {
            calls.fetch_add(1, Ordering::Relaxed);
            anyhow::bail!("root still ended")
        }));
        pending(second.as_mut()).await;
        release.notify_one();
        assert!(first.await.is_err());
        assert!(second.await.is_err());
        assert_eq!(calls.load(Ordering::Relaxed), 1);
    }
    #[tokio::test]
    async fn cancelled_probe_does_not_reuse_an_older_success() {
        let probe = Probe::default();
        probe.run(async { Ok(()) }).await.unwrap();
        let mut cancelled = Box::pin(probe.run(std::future::pending::<Result<()>>()));
        pending(cancelled.as_mut()).await;
        let calls = AtomicU64::new(0);
        let mut next = Box::pin(probe.run(async {
            calls.fetch_add(1, Ordering::Relaxed);
            anyhow::bail!("fresh probe failed")
        }));
        pending(next.as_mut()).await;
        drop(cancelled);
        assert!(next.await.is_err());
        assert_eq!(calls.load(Ordering::Relaxed), 1);
    }
