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
    after: Vec<u8>,
    spans: std::collections::VecDeque<u64>,
    point: Option<u64>,
    started: bool,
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
        let transaction_order = matches!(header.operation, Operation::Transactions { .. });
        let ts = header.ts;
        let store = &mut pipeline.store;
        if !self.started {
            self.started = true;
            self.point = if transaction_order {
                header
                    .checkpoint
                    .checked_add(1)
                    .filter(|first| *first <= ts)
            } else if let Some(span) = span {
                self.spans = store.span_stamps(header.after, ts, span).await?.into();
                self.spans.pop_front()
            } else if let Some(after) = header.after {
                store.next_stamp(after, ts).await?
            } else {
                store.first(ts).await?
            };
        }
        while let Some(current) = self.point {
            if control.stopped() {
                return Err(crate::worker::Stopped.into());
            }
            let mut rows = if transaction_order {
                let rows = store.transaction_page(current, ts, &self.after).await?;
                self.point = rows.last().map(|r| r.commit_ts);
                if self.point.is_none() {
                    break;
                }
                rows
            } else if let Some(span) = span {
                store.batch_span(current, &self.after, span).await?
            } else {
                store.batch(current, &self.after, None).await?
            };
            if rows.is_empty() {
                self.point = if let Some(span) = span {
                    if self.spans.is_empty() {
                        self.spans = store.span_stamps(Some(current), ts, span).await?.into();
                    }
                    self.spans.pop_front()
                } else {
                    store.next_stamp(current, ts).await?
                };
                self.after.clear();
                continue;
            }
            self.after.clone_from(&rows.last().unwrap().key);
            rows.retain(|r| {
                !r.key.starts_with(&jobs.prefix) && span.is_none_or(|s| s.contains(&r.key))
            });
            if !rows.is_empty() {
                for row in &mut rows {
                    row.r#type = crate::cdcpb::event::LogType::Committed as i32;
                }
                return Ok(Some(rows));
            }
        }
        Ok(None)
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
