//! Bound concurrent parts of one S3 log, and finish them before publication.
use anyhow::{ensure, Result};
use object_store::MultipartUpload;
use tokio::task::JoinSet;

pub const PART_SIZE: usize = 5 << 20;

struct Upload {
    writer: Option<Box<dyn MultipartUpload>>,
    parts: JoinSet<object_store::Result<()>>,
}
impl Drop for Upload {
    fn drop(&mut self) {
        if let Some(mut writer) = self.writer.take() {
            let mut parts = std::mem::take(&mut self.parts);
            parts.abort_all();
            // Capture cancellation must not leave detached part requests running.
            // A killed process cannot run Drop; S3 owns such unfinished uploads.
            tokio::spawn(async move {
                parts.shutdown().await;
                if let Err(error) = writer.abort().await {
                    log::warn!("abort unfinished S3 redo upload: {error}");
                }
            });
        }
    }
}
pub async fn write(
    writer: Box<dyn MultipartUpload>,
    bytes: Vec<u8>,
    concurrency: usize,
) -> Result<()> {
    ensure!(
        concurrency > 0,
        "S3 redo upload concurrency must be positive"
    );
    let mut upload = Upload {
        writer: Some(writer),
        parts: JoinSet::new(),
    };
    let result = async {
        for part in bytes.chunks(PART_SIZE) {
            if upload.parts.len() >= concurrency {
                upload.parts.join_next().await.unwrap()??;
            }
            upload.parts.spawn(
                upload
                    .writer
                    .as_mut()
                    .unwrap()
                    .put_part(part.to_vec().into()),
            );
        }
        while let Some(result) = upload.parts.join_next().await {
            result??;
        }
        upload.writer.as_mut().unwrap().complete().await?;
        Ok(())
    }
    .await;
    if result.is_err() {
        upload.parts.shutdown().await;
        if let Err(error) = upload.writer.as_mut().unwrap().abort().await {
            log::warn!("abort failed S3 redo upload: {error}");
        }
    }
    upload.writer.take();
    result
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    };
    #[derive(Debug, Default)]
    struct State {
        active: AtomicUsize,
        peak: AtomicUsize,
        finished: AtomicUsize,
        complete: AtomicUsize,
        abort: AtomicUsize,
    }
    struct Part(Arc<State>);
    impl Drop for Part {
        fn drop(&mut self) {
            self.0.active.fetch_sub(1, Ordering::SeqCst);
        }
    }
    #[derive(Debug)]
    struct Mock {
        state: Arc<State>,
        next: usize,
        fail: bool,
    }
    #[async_trait::async_trait]
    impl MultipartUpload for Mock {
        fn put_part(&mut self, _: object_store::PutPayload) -> object_store::UploadPart {
            let state = self.state.clone();
            let fail = self.fail && self.next == 1;
            self.next += 1;
            Box::pin(async move {
                let active = state.active.fetch_add(1, Ordering::SeqCst) + 1;
                state.peak.fetch_max(active, Ordering::SeqCst);
                let _part = Part(state.clone());
                if fail {
                    return Err(object_store::Error::Generic {
                        store: "test",
                        source: std::io::Error::other("part failed").into(),
                    });
                }
                tokio::time::sleep(std::time::Duration::from_millis(25)).await;
                state.finished.fetch_add(1, Ordering::SeqCst);
                Ok(())
            })
        }
        async fn complete(&mut self) -> object_store::Result<object_store::PutResult> {
            assert_eq!(self.state.active.load(Ordering::SeqCst), 0);
            assert_eq!(self.state.finished.load(Ordering::SeqCst), self.next);
            self.state.complete.fetch_add(1, Ordering::SeqCst);
            Ok(object_store::PutResult {
                e_tag: None,
                version: None,
            })
        }
        async fn abort(&mut self) -> object_store::Result<()> {
            assert_eq!(self.state.active.load(Ordering::SeqCst), 0);
            self.state.abort.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }
    }
    #[tokio::test]
    async fn part_limit_and_completion_barrier() {
        for concurrency in [1, 2, 3] {
            let state = Arc::new(State::default());
            write(
                Box::new(Mock {
                    state: state.clone(),
                    next: 0,
                    fail: false,
                }),
                vec![7; PART_SIZE * 3 + 17],
                concurrency,
            )
            .await
            .unwrap();
            assert_eq!(state.peak.load(Ordering::SeqCst), concurrency);
            assert_eq!(state.finished.load(Ordering::SeqCst), 4);
            assert_eq!(state.complete.load(Ordering::SeqCst), 1);
            assert_eq!(state.abort.load(Ordering::SeqCst), 0);
        }
    }
    #[tokio::test]
    async fn failed_part_aborts_siblings_without_completion() {
        let state = Arc::new(State::default());
        assert!(write(
            Box::new(Mock {
                state: state.clone(),
                next: 0,
                fail: true
            }),
            vec![7; PART_SIZE * 3],
            2
        )
        .await
        .is_err());
        assert_eq!(state.active.load(Ordering::SeqCst), 0);
        assert_eq!(state.abort.load(Ordering::SeqCst), 1);
        assert_eq!(state.complete.load(Ordering::SeqCst), 0);
    }
    #[tokio::test]
    async fn cancellation_drains_parts_then_aborts_upload() {
        let state = Arc::new(State::default());
        let task = tokio::spawn(write(
            Box::new(Mock {
                state: state.clone(),
                next: 0,
                fail: false,
            }),
            vec![7; PART_SIZE * 3],
            2,
        ));
        tokio::time::timeout(std::time::Duration::from_secs(2), async {
            while state.active.load(Ordering::SeqCst) != 2 {
                tokio::task::yield_now().await;
            }
            task.abort();
            assert!(task.await.unwrap_err().is_cancelled());
            while state.abort.load(Ordering::SeqCst) != 1 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert_eq!(state.active.load(Ordering::SeqCst), 0);
        assert_eq!(state.complete.load(Ordering::SeqCst), 0);
    }
}
