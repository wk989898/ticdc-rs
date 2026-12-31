//! Per-range TiKV retry policy, following TiCDC logpuller/region_failure_handler.go.
use crate::cdcpb::ChangeDataRequest;
use crate::compat::collections::BTreeMap;
use anyhow::{Context, Result};
use prost::Message;
use std::time::Duration;
use tokio::time::Instant;

const TTL: Duration = Duration::from_secs(300);

// Wire projection of errorpb.ServerIsBusy. Other error fields remain opaque.
#[derive(prost::Message)]
struct ServerIsBusy {
    #[prost(uint64, tag = "2")]
    backoff_ms: u64,
}

pub(super) fn busy_delay(bytes: &[u8]) -> Result<Duration> {
    let hint = ServerIsBusy::decode(bytes).context("invalid TiKV ServerIsBusy")?;
    Ok(Duration::from_millis(hint.backoff_ms.min(600_000)))
}

#[derive(Default)]
pub(super) struct Retries {
    // The puller owns its subscription. Region ID and epoch can both change
    // while PD still assigns exactly the same logical key range.
    ranges: BTreeMap<(Vec<u8>, Vec<u8>), Attempt>,
    sweep: Option<Instant>,
    pub next: Option<Instant>,
}

struct Attempt {
    count: u32,
    expires: Instant,
}

impl Retries {
    pub fn schedule(
        &mut self,
        req: &ChangeDataRequest,
        now: Instant,
        minimum: Duration,
    ) -> Instant {
        let key = (req.start_key.clone(), req.end_key.clone());
        let attempt = self.ranges.entry(key).or_insert(Attempt {
            count: 0,
            expires: now,
        });
        if attempt.expires <= now {
            attempt.count = 0;
        }
        let limit = (50_000_000u64 << attempt.count.min(6)).min(2_000_000_000);
        let jitter = Duration::from_nanos(rand::random_range(limit / 2..=limit));
        let at = now + jitter.max(minimum);
        attempt.count = (attempt.count + 1).min(32);
        attempt.expires = at + TTL;
        self.sweep.get_or_insert(now + TTL);
        self.wake_at(at);
        at
    }

    pub fn wake_at(&mut self, at: Instant) {
        self.next = Some(self.next.map_or(at, |next| next.min(at)));
    }

    pub fn initialized(&mut self, req: &ChangeDataRequest) {
        if !self.ranges.is_empty() {
            self.ranges
                .remove(&(req.start_key.clone(), req.end_key.clone()));
        }
    }

    pub fn expire(&mut self, now: Instant) {
        if self.sweep.is_some_and(|at| at <= now) {
            self.ranges.retain(|_, attempt| attempt.expires > now);
            self.sweep = (!self.ranges.is_empty()).then_some(now + TTL);
        }
    }
}

// The hint names a peer, never an endpoint. Only use a peer from this
// region's PD epoch and a live stream opened from PD for that store.
#[derive(prost::Message)]
pub(super) struct NotLeader {
    #[prost(uint64, tag = "1")]
    pub region_id: u64,
    #[prost(message, optional, tag = "2")]
    pub leader: Option<crate::metapb::Peer>,
}

#[derive(Default)]
pub(super) struct Route {
    store: u64,
    peers: Vec<crate::metapb::Peer>,
    redirected: bool,
}

impl Route {
    pub fn new(store: u64, peers: Vec<crate::metapb::Peer>) -> Self {
        Self {
            store,
            peers,
            redirected: false,
        }
    }

    pub fn redirect(&mut self, store: u64) {
        self.store = store;
        self.redirected = true;
    }

    pub fn initialized(&mut self) {
        self.redirected = false;
    }
}

impl super::Puller {
    pub(super) fn leader_hint(
        &self,
        region: u64,
        error: &crate::cdcpb::Error,
    ) -> Option<(u64, String)> {
        let hint = NotLeader::decode(error.not_leader.as_deref()?).ok()?;
        let peer = hint.leader?;
        let old = self.subscriptions.get(&region)?;
        if hint.region_id != region
            || error.epoch_not_match.is_some()
            || error.region_not_found.is_some()
            || peer.id == 0
            || peer.store_id == 0
            || old.route.store == 0
            || old.route.store == peer.store_id
            || old.route.redirected
            || old.request.region_epoch.is_none()
            || !old.route.peers.contains(&peer)
        {
            return None;
        }
        let target = self.subscriptions.values().find(|s| {
            s.route.store == peer.store_id
                && !s.route.redirected
                && !s.reload
                && s.retry_at.is_none()
                && s.address != old.address
                && self
                    .stores
                    .get(&s.address)
                    .is_some_and(|stream| !stream.sender.is_closed())
        })?;
        Some((peer.store_id, target.address.clone()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn jitter_grows_by_logical_range_until_initialization_or_expiration() {
        let mut retries = Retries::default();
        let mut now = Instant::now();
        let mut req = ChangeDataRequest {
            start_key: b"a".to_vec(),
            end_key: b"b".to_vec(),
            ..Default::default()
        };
        for cap_ms in [50, 100, 200, 400, 800, 1600, 2000, 2000] {
            req.region_id += 1;
            let at = retries.schedule(&req, now, Duration::ZERO);
            let cap = Duration::from_millis(cap_ms);
            assert!((cap / 2..=cap).contains(&(at - now)));
            now = at;
        }
        let mut peer = req.clone();
        peer.end_key = b"c".to_vec();
        let first = |at: Instant, now| {
            assert!((Duration::from_millis(25)..=Duration::from_millis(50)).contains(&(at - now)));
        };
        first(retries.schedule(&peer, now, Duration::ZERO), now);
        retries.initialized(&peer);
        assert!(retries.schedule(&req, now, Duration::ZERO) >= now + Duration::from_secs(1));
        retries.initialized(&req);
        first(retries.schedule(&req, now, Duration::ZERO), now);
        now += TTL + Duration::from_secs(1);
        first(retries.schedule(&req, now, Duration::ZERO), now);
        retries.expire(now + TTL + Duration::from_secs(1));
        assert!(retries.ranges.is_empty());
    }

    #[test]
    fn busy_hint_is_a_minimum_capped_at_ten_minutes() -> Result<()> {
        // reason = "x", backoff_ms = 300, estimated_wait_ms = 1
        let hint = busy_delay(&[10, 1, b'x', 16, 0xac, 2, 24, 1])?;
        assert_eq!(hint, Duration::from_millis(300));
        assert_eq!(busy_delay(&[])?, Duration::ZERO);
        assert!(busy_delay(&[16]).is_err());
        let huge = ServerIsBusy {
            backoff_ms: u64::MAX,
        }
        .encode_to_vec();
        assert_eq!(busy_delay(&huge)?, Duration::from_secs(600));
        let mut retries = Retries::default();
        let now = Instant::now();
        assert_eq!(retries.schedule(&Default::default(), now, hint), now + hint);
        assert_eq!(retries.next, Some(now + hint));
        retries.expire(now + TTL);
        assert_eq!(retries.ranges.len(), 1);
        Ok(())
    }
}
