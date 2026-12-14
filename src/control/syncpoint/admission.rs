//! Collector admission precedes durable block-event handling.
use super::*;

#[derive(Debug, PartialEq, Eq)]
pub(super) enum Admission {
    Accept,
    Reset(u64),
}

fn reset_point(point: u64, spec: Spec) -> u64 {
    // The writer has completed the source prefix at P before this control
    // event. The native TableProgress checkpoint is immediately before P.
    let mut clock = State::default();
    clock.configure(Some(spec));
    clock.begin(point.saturating_sub(1), false);
    clock.frontier(u64::MAX)
}

fn started(saved: Option<Pending>, point: u64) -> bool {
    saved.is_some_and(|p| p.ts == point && (p.finished || p.sink_started))
}

impl Delivery {
    pub(super) async fn receive(&self, checkpoint: u64) -> Result<Admission> {
        const DROP: &str = "ticdc-rs/collector/InjectDropEvent";
        if !crate::failpoints::active(DROP).await {
            return Ok(Admission::Accept);
        }
        // A restart can revisit a point whose sink write has already begun.
        // Complete that write; OnDrop only applies to queued control events.
        let mut session = crate::sql_control::Session::open(
            self.pool.clone(),
            self.authority.as_ref(),
            &self.feed,
            format!("{}/syncpoint-admission", self.feed),
        )
        .await?;
        let saved = pending(&mut session, &self.feed).await?;
        session.finish().await?;
        if started(saved, self.ts) {
            return Ok(Admission::Accept);
        }
        Ok(retry(&self.feed, checkpoint, self.ts, self.spec, || async {
            crate::failpoints::active(DROP).await
        })
        .await)
    }
}

async fn retry<F, Fut>(
    feed: &str,
    checkpoint: u64,
    point: u64,
    spec: Spec,
    mut drop_next: F,
) -> Admission
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = bool>,
{
    loop {
        let next = reset_point(point, spec);
        log::info!(
            "Drop event; type=SyncPointEvent feed={} commitTs={} checkpoint={checkpoint} resetTs={} nextSyncpoint={next}",
            feed,
            point,
            point.saturating_sub(1),
        );
        // Recreate the local syncpoint producer after the same retry delay as
        // remote collector resets. The caller continues fencing/GC checks.
        tokio::time::sleep(Duration::from_secs(1)).await;
        if next > point {
            return Admission::Reset(next);
        }
        if !drop_next().await {
            return Admission::Accept;
        }
    }
}

#[cfg(test)]
#[path = "admission/tests.rs"]
mod tests;
