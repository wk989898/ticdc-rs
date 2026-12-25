//! The HTTP subscription still carries the ownership checks, sequence numbers
//! and cancellation. A loopback data frame identifies a pinned local interval
//! by its sequence number. No payload or storage key crosses the socket.
use super::*;
use crate::sorter::Interval;
use uuid::Uuid;

pub(super) const HEADER: &str = "x-ticdc-local-reader";

#[derive(Clone, Default)]
pub(crate) struct Registry(Arc<Mutex<BTreeMap<Uuid, (Value, Link)>>>);

pub(super) struct Offer {
    registry: Registry,
    pub id: Uuid,
    pub link: Link,
}

impl Drop for Offer {
    fn drop(&mut self) {
        self.registry.0.lock().unwrap().remove(&self.id);
    }
}

impl Registry {
    pub(super) fn offer(&self, request: &Subscribe) -> Result<Offer> {
        let id = Uuid::new_v4();
        let link = Link::new();
        self.0
            .lock()
            .unwrap()
            .insert(id, (serde_json::to_value(request)?, link.clone()));
        Ok(Offer {
            registry: self.clone(),
            id,
            link,
        })
    }

    pub(super) fn take(&self, request: &Subscribe, token: &str) -> Result<Link> {
        let (expected, link) = self
            .0
            .lock()
            .unwrap()
            .remove(&Uuid::parse_str(token)?)
            .context("expired local source reader")?;
        ensure!(
            request.receiver.as_ref() == Some(&request.capture)
                && expected == serde_json::to_value(request)?,
            "local source subscription changed"
        );
        Ok(link)
    }
}

#[derive(Clone)]
pub(super) struct Link {
    pending: Arc<Mutex<BTreeMap<u64, (Interval, OwnedSemaphorePermit)>>>,
    slots: Arc<Semaphore>,
}

impl Link {
    fn new() -> Self {
        Self {
            pending: Default::default(),
            slots: Arc::new(Semaphore::new(8)),
        }
    }

    pub(super) async fn send(&self, publisher: &mut Publisher, interval: Interval) -> Result<()> {
        let sequence = publisher
            .sequence
            .and_then(|n| n.checked_add(1))
            .context("local source requires sequencing")?;
        let permit = self.slots.clone().acquire_owned().await?;
        self.pending
            .lock()
            .unwrap()
            .insert(sequence, (interval, permit));
        publisher.frame(Event::Entries(Default::default())).await
    }

    pub(super) fn take(&self, sequence: u64) -> Result<Interval> {
        self.pending
            .lock()
            .unwrap()
            .remove(&sequence)
            .map(|(part, _)| part)
            .context("missing local source interval")
    }
}
