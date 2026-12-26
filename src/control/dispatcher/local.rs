//! A loopback request transfers a one-use reader, not a copy of the rows.
//! The authenticated request, predecessor permit and assignment fences still
//! use the regular transport. Dropping an incomplete request revokes the offer.
use super::*;
use crate::{cdcpb::event::Row, pipeline::Pipeline};
use sha2::{Digest, Sha256};
use uuid::Uuid;

const MARKER: &[u8] = b"\0local-reader-v1";
struct Entry {
    header: [u8; 32],
    reader: Pipeline,
}

#[derive(Default, Clone)]
pub(crate) struct Readers(Arc<Mutex<BTreeMap<Uuid, Entry>>>);

pub(super) struct Offer {
    registry: Readers,
    id: Uuid,
}

impl Drop for Offer {
    fn drop(&mut self) {
        self.registry.0.lock().unwrap().remove(&self.id);
    }
}

impl Offer {
    pub(super) fn frame(&self) -> Result<Bytes> {
        encode(&[MARKER, self.id.as_bytes()].concat())
    }
}

impl Readers {
    pub(super) fn offer(&self, header: &[u8], reader: Pipeline) -> Offer {
        let id = Uuid::new_v4();
        self.0.lock().unwrap().insert(
            id,
            Entry {
                header: Sha256::digest(header).into(),
                reader,
            },
        );
        Offer {
            registry: self.clone(),
            id,
        }
    }

    pub(super) fn take(&self, header: &[u8], frame: &[u8]) -> Result<Option<Pipeline>> {
        let Some(raw) = frame.strip_prefix(MARKER) else {
            return Ok(None);
        };
        let id = Uuid::from_slice(raw)?;
        let entry = self
            .0
            .lock()
            .unwrap()
            .remove(&id)
            .context("expired local dispatcher reader")?;
        ensure!(
            entry.header == <[u8; 32]>::from(Sha256::digest(header)),
            "local dispatcher header changed"
        );
        Ok(Some(entry.reader))
    }
}

// One pager for local and remote dispatch. Selection, span boundaries and
// the DDL prefix must match exactly, including an empty resolved interval.
#[derive(Default)]
pub(super) struct Pages {
    window: Option<crate::sorter::ScanWindow>,
}

impl Pages {
    pub(super) async fn next(
        &mut self,
        pipeline: &mut Pipeline,
        header: &Header,
        jobs: &Table,
        control: &Control,
    ) -> Result<Option<Vec<Row>>> {
        let span = match &header.operation {
            Operation::Span { route, .. } => Some(&route.span),
            _ => None,
        };
        let after = if matches!(header.operation, Operation::Transactions { .. }) {
            pipeline.store.check_transaction_reader()?;
            Some(header.checkpoint)
        } else {
            header.after
        };
        let window = self
            .window
            .get_or_insert_with(|| crate::sorter::ScanWindow::new(after, header.ts));
        loop {
            if control.stopped() {
                return Err(crate::worker::Stopped.into());
            }
            let Some(mut rows) = window.next(&mut pipeline.store, span).await? else {
                return Ok(None);
            };
            rows.retain(|r| !r.key.starts_with(&jobs.prefix));
            if !rows.is_empty() {
                for row in &mut rows {
                    row.r#type = crate::cdcpb::event::LogType::Committed as i32;
                }
                return Ok(Some(rows));
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn local_readers_are_bound_to_one_header_and_revoked_on_cancel() -> Result<()> {
        let root = std::env::temp_dir().join(format!("local-reader-{}", Uuid::new_v4()));
        let pipeline =
            Pipeline::new([], 10, "feed", &root, Default::default(), Arc::default()).await?;
        let registry = Readers::default();
        let offer = registry.offer(b"one", pipeline.reader(4096).await?);
        let frame = offer.frame()?.slice(4..);
        assert!(registry.take(b"other", &frame).is_err());
        assert!(registry.take(b"one", &frame).is_err());
        let offer = registry.offer(b"two", pipeline.reader(4096).await?);
        let frame = offer.frame()?.slice(4..);
        assert!(registry.take(b"two", &frame)?.is_some());
        assert!(registry.take(b"two", &frame).is_err());
        let offer = registry.offer(b"three", pipeline.reader(4096).await?);
        let frame = offer.frame()?.slice(4..);
        drop(offer);
        assert!(registry.take(b"three", &frame).is_err());
        assert!(registry.take(b"three", b"ordinary")?.is_none());
        drop(pipeline);
        std::fs::remove_dir_all(root)?;
        Ok(())
    }
}
