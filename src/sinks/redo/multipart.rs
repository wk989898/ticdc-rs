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
#[path = "multipart/tests.rs"]
mod tests;
