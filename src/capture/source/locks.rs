//! Region lock cleanup following native TiCDC's ScanLock / client-go resolver.
//! Transaction status, rather than the caller's scan cutoff, decides whether
//! each lock can be committed, rolled back, or must remain live.
use super::Pd;
use crate::{codec, kvrpcpb as kv, metapb, tikvpb::tikv_client::TikvClient};
use anyhow::{bail, ensure, Context, Result};
use std::{
    collections::{BTreeMap, BTreeSet},
    time::Duration,
};
use tonic::transport::Channel;

const PAGE: usize = 1024;
const MAX_ROUTES: usize = 256;
const WHOLE_REGION_THRESHOLD: u64 = 16;
const MAX_LITE_KEYS: usize = 256;
const MAX_LITE_KEY_BYTES: usize = 16 * 1024;
type RegionRoute = (metapb::Region, metapb::Peer, String);
pub(super) mod background;
mod wire;

#[derive(Default, Debug)]
struct Resolution {
    scanned: u64,
    resolved: u64,
}
fn raw_boundary(encoded: &[u8]) -> Result<Vec<u8>> {
    if encoded.is_empty() {
        return Ok(vec![]);
    }
    let mut bytes = encoded;
    let raw = codec::uncomparable(&mut bytes)?;
    ensure!(bytes.is_empty(), "trailing bytes in PD region boundary");
    Ok(raw)
}
fn context(
    scope: crate::keyspace::Codec,
    region: &metapb::Region,
    peer: metapb::Peer,
) -> Option<kv::Context> {
    let mut context = kv::Context {
        region_id: region.id,
        region_epoch: region.region_epoch,
        peer: Some(peer),
        max_execution_duration_ms: 5000,
        ..Default::default()
    };
    scope.apply_context(&mut context);
    Some(context)
}
fn expired(start: u64, ttl: u64, now: u64) -> bool {
    (start >> 18).saturating_add(ttl) <= now >> 18
}
fn pessimistic(lock: &kv::LockInfo) -> bool {
    matches!(lock.lock_type, 5 | 8)
}

/// A background resolved-ts repair needs only data locks. Shared readers
/// and pure locks can remain live across many repair intervals.
fn blocks_progress(lock: &kv::LockInfo) -> bool {
    !matches!(lock.lock_type, 2 | 5 | 7 | 8)
}

enum ResolveTarget<'a> {
    Scanned { following: &'a [kv::LockInfo] },
    Exact(&'a [u8]),
}

// ResolveLockLite accepts several explicit keys of one final transaction.
// The txn_size hint can be zero even for hundreds of consecutive prewrites.
// Keep the request bounded and rebuild it on every route refresh after a split.
fn classic_lite_keys(
    lock: &kv::LockInfo,
    following: &[kv::LockInfo],
    region_end: &[u8],
) -> Vec<Vec<u8>> {
    let mut keys = vec![lock.key.clone()];
    let ordinary =
        |info: &kv::LockInfo| matches!(info.lock_type, 0 | 1 | 4) && !info.use_async_commit;
    if !ordinary(lock) {
        return keys;
    }
    let mut bytes = lock.key.len();
    for next in following.iter().take(MAX_LITE_KEYS - 1) {
        if next.lock_version != lock.lock_version
            || next.primary_lock != lock.primary_lock
            || next.txn_size >= WHOLE_REGION_THRESHOLD
            || !ordinary(next)
            || next.key <= *keys.last().unwrap()
            || bytes + next.key.len() > MAX_LITE_KEY_BYTES
            || (!region_end.is_empty() && codec::comparable(&next.key).as_slice() >= region_end)
        {
            break;
        }
        bytes += next.key.len();
        keys.push(next.key.clone());
    }
    keys
}

fn progress_cursor(locks: &[kv::LockInfo], end: &[u8]) -> Option<Vec<u8>> {
    if locks.len() < PAGE {
        return None;
    }
    // The scan limit counts holders, not physical keys. A page can end
    // inside a shared key. No further reader at that key blocks resolved-ts.
    let mut next = locks.last()?.key.clone();
    next.push(0);
    (end.is_empty() || next.as_slice() < end).then_some(next)
}
fn flatten(locks: Vec<kv::LockInfo>) -> Result<Vec<kv::LockInfo>> {
    let mut result = vec![];
    for mut lock in locks {
        if !lock.shared_lock_infos.is_empty() {
            result.append(&mut lock.shared_lock_infos);
        } else {
            ensure!(lock.lock_type != 7, "shared lock wrapper has no holders");
            result.push(lock);
        }
    }
    ensure!(
        result.iter().all(|l| !l.is_txn_file),
        "file-based transaction lock resolution is not implemented"
    );
    ensure!(
        result.iter().all(|l| l.lock_type != 7),
        "nested shared lock wrapper"
    );
    Ok(result)
}

struct Resolver {
    pd: Pd,
    clients: BTreeMap<String, TikvClient<Channel>>,
    final_status: BTreeMap<u64, u64>,
    cleaned: BTreeSet<(u64, u64, u64, u64)>,
    clock: Option<(u64, tokio::time::Instant)>,
    routes: BTreeMap<Vec<u8>, RegionRoute>,
}
impl Resolver {
    fn remember_route(&mut self, route: RegionRoute) {
        let region = &route.0;
        // A new merged region must evict overlapping children as well as its
        // old entry; otherwise a later start key can shadow the fresh route.
        self.routes.retain(|_, cached| {
            let other = &cached.0;
            (!region.end_key.is_empty() && other.start_key >= region.end_key)
                || (!other.end_key.is_empty() && region.start_key >= other.end_key)
        });
        if self.routes.len() >= MAX_ROUTES {
            self.routes.clear();
        }
        self.routes.insert(region.start_key.clone(), route);
    }
    fn invalidate_route(&mut self, region: u64) {
        self.routes.retain(|_, cached| cached.0.id != region);
    }
    async fn locate(&mut self, key: &[u8]) -> Result<RegionRoute> {
        let encoded_key = codec::comparable(&self.pd.codec().encode_key(key));
        use std::ops::Bound::{Included, Unbounded};
        if let Some((_, route)) = self
            .routes
            .range::<[u8], _>((Unbounded, Included(encoded_key.as_slice())))
            .next_back()
        {
            if route.0.end_key.is_empty() || encoded_key < route.0.end_key {
                return Ok(route.clone());
            }
        }
        let route = self.pd.locate(encoded_key).await?;
        self.remember_route(route.clone());
        Ok(route)
    }
    async fn client(&mut self, address: &str) -> Result<TikvClient<Channel>> {
        if let Some(client) = self.clients.get(address) {
            return Ok(client.clone());
        }
        let channel = self.pd.tls.channel(&self.pd.tls.uri(address, "")).await?;
        let client = TikvClient::new(channel).max_decoding_message_size(64 << 20);
        self.clients.insert(address.into(), client.clone());
        Ok(client)
    }
    async fn now(&mut self) -> Result<u64> {
        // Native client-go uses its two-second low-resolution oracle for lock
        // cleanup. Reuse only observed PD timestamps; elapsed local time must
        // never manufacture a timestamp that could expire a live primary.
        if let Some((timestamp, _)) = self
            .clock
            .filter(|(_, sampled)| sampled.elapsed() < Duration::from_secs(2))
        {
            return Ok(timestamp);
        }
        let (p, l) = self.pd.tso().await?;
        let timestamp =
            ((p as u64) << 18 | l as u64).max(self.clock.map_or(0, |(previous, _)| previous));
        self.clock = Some((timestamp, tokio::time::Instant::now()));
        Ok(timestamp)
    }
    async fn status(
        &mut self,
        lock: &kv::LockInfo,
        force_sync: bool,
    ) -> Result<kv::CheckTxnStatusResponse> {
        let mut rollback = false;
        loop {
            let now = if lock.lock_ttl == 0 {
                u64::MAX
            } else {
                self.now().await?
            };
            let (region, peer, address) = self.locate(&lock.primary_lock).await?;
            let mut response = self
                .client(&address)
                .await?
                .kv_check_txn_status(kv::CheckTxnStatusRequest {
                    context: context(self.pd.codec(), &region, peer),
                    primary_key: self.pd.codec().encode_key(&lock.primary_lock).into_owned(),
                    lock_ts: lock.lock_version,
                    current_ts: now,
                    rollback_if_not_exist: rollback,
                    force_sync_commit: force_sync,
                    resolving_pessimistic_lock: pessimistic(lock),
                    verify_is_primary: true,
                    ..Default::default()
                })
                .await?
                .into_inner();
            if response.region_error.is_some() {
                self.invalidate_route(region.id);
                tokio::time::sleep(Duration::from_millis(100)).await;
                continue;
            }
            wire::decode_error(self.pd.codec(), &mut response.error)?;
            if let Some(info) = response.lock_info.as_mut() {
                wire::decode_lock(self.pd.codec(), info)?;
            }
            if let Some(error) = &response.error {
                if error.primary_mismatch.is_some() && pessimistic(lock) {
                    return Ok(kv::CheckTxnStatusResponse::default());
                }
                if error.txn_not_found.is_some() {
                    if expired(lock.lock_version, lock.lock_ttl, now) {
                        ensure!(
                            !rollback,
                            "transaction remains missing after rollback request"
                        );
                        rollback = true;
                        continue;
                    }
                    if pessimistic(lock) {
                        return Ok(kv::CheckTxnStatusResponse {
                            lock_ttl: lock.lock_ttl,
                            ..Default::default()
                        });
                    }
                    tokio::time::sleep(Duration::from_millis(100)).await;
                    continue;
                }
                bail!("TiKV transaction status error: {error:?}");
            }
            return Ok(response);
        }
    }
    async fn resolve_keys(
        &mut self,
        lock: &kv::LockInfo,
        target: ResolveTarget<'_>,
        commit: u64,
    ) -> Result<usize> {
        let key = match target {
            ResolveTarget::Exact(key) => key,
            ResolveTarget::Scanned { .. } => &lock.key,
        };
        loop {
            let (region, peer, address) = self.locate(key).await?;
            let epoch = region
                .region_epoch
                .as_ref()
                .context("missing TiKV region epoch")?;
            let identity = (lock.lock_version, region.id, epoch.version, epoch.conf_ver);
            // An empty key list resolves the entire physical Region. A Region
            // can overlap another keyspace, so scoped cleanup stays explicit.
            let scope = self.pd.codec();
            let keys = match target {
                ResolveTarget::Scanned { following } if scope.id().is_none() => {
                    if lock.txn_size >= WHOLE_REGION_THRESHOLD {
                        if self.cleaned.contains(&identity) {
                            return Ok(1);
                        }
                        vec![]
                    } else {
                        classic_lite_keys(lock, following, &region.end_key)
                    }
                }
                _ => vec![scope.encode_key(key).into_owned()],
            };
            let explicit = keys.len();
            let mut response = self
                .client(&address)
                .await?
                .kv_resolve_lock(kv::ResolveLockRequest {
                    context: context(self.pd.codec(), &region, peer),
                    start_version: lock.lock_version,
                    commit_version: commit,
                    keys,
                })
                .await?
                .into_inner();
            if response.region_error.is_some() {
                self.invalidate_route(region.id);
                tokio::time::sleep(Duration::from_millis(100)).await;
                continue;
            }
            wire::decode_error(self.pd.codec(), &mut response.error)?;
            ensure!(
                response.error.is_none(),
                "TiKV resolve lock error: {:?}",
                response.error
            );
            if explicit == 0 {
                self.cleaned.insert(identity);
            }
            return Ok(explicit.max(1));
        }
    }
    async fn rollback_pessimistic(&mut self, lock: &kv::LockInfo) -> Result<()> {
        if lock.key == lock.primary_lock {
            return Ok(());
        }
        loop {
            let (region, peer, address) = self.locate(&lock.key).await?;
            let mut response = self
                .client(&address)
                .await?
                .kv_pessimistic_rollback(kv::PessimisticRollbackRequest {
                    context: context(self.pd.codec(), &region, peer),
                    start_version: lock.lock_version,
                    for_update_ts: if lock.lock_for_update_ts == 0 {
                        u64::MAX
                    } else {
                        lock.lock_for_update_ts
                    },
                    keys: vec![self.pd.codec().encode_key(&lock.key).into_owned()],
                })
                .await?
                .into_inner();
            if response.region_error.is_some() {
                self.invalidate_route(region.id);
                tokio::time::sleep(Duration::from_millis(100)).await;
                continue;
            }
            for error in &mut response.errors {
                wire::decode_key_error(self.pd.codec(), error)?;
            }
            ensure!(
                response.errors.is_empty(),
                "TiKV pessimistic rollback error: {:?}",
                response.errors
            );
            return Ok(());
        }
    }
    // Returns None when TiKV reports a fallback to ordinary two-phase commit.
    async fn recover_async(
        &mut self,
        lock: &kv::LockInfo,
        primary: &kv::LockInfo,
    ) -> Result<Option<(u64, Vec<Vec<u8>>)>> {
        ensure!(
            primary.lock_version == lock.lock_version && !primary.is_txn_file,
            "async primary identity mismatch"
        );
        let mut keys = vec![lock.primary_lock.clone()];
        let mut minimum = primary.min_commit_ts;
        let mut final_commit = None;
        for key in &primary.secondaries {
            let response = loop {
                let (region, peer, address) = self.locate(key).await?;
                let mut response = self
                    .client(&address)
                    .await?
                    .kv_check_secondary_locks(kv::CheckSecondaryLocksRequest {
                        context: context(self.pd.codec(), &region, peer),
                        start_version: lock.lock_version,
                        keys: vec![self.pd.codec().encode_key(key).into_owned()],
                    })
                    .await?
                    .into_inner();
                if response.region_error.is_some() {
                    self.invalidate_route(region.id);
                    tokio::time::sleep(Duration::from_millis(100)).await;
                    continue;
                }
                wire::decode_error(self.pd.codec(), &mut response.error)?;
                for info in &mut response.locks {
                    wire::decode_lock(self.pd.codec(), info)?;
                }
                ensure!(
                    response.error.is_none(),
                    "TiKV secondary status error: {:?}",
                    response.error
                );
                break response;
            };
            ensure!(response.locks.len() <= 1, "unexpected secondary lock count");
            if let Some(secondary) = response.locks.first() {
                ensure!(
                    secondary.lock_version == lock.lock_version
                        && secondary.key == *key
                        && !secondary.is_txn_file,
                    "async secondary identity mismatch"
                );
                if !secondary.use_async_commit {
                    return Ok(None);
                }
                minimum = minimum.max(secondary.min_commit_ts);
                keys.push(key.clone());
            } else {
                if let Some(commit) = final_commit {
                    ensure!(
                        commit == response.commit_ts,
                        "async secondary commit timestamps disagree"
                    );
                }
                final_commit = Some(response.commit_ts);
            }
        }
        let commit = final_commit.unwrap_or(minimum);
        ensure!(
            commit == 0 || commit >= minimum,
            "async commit timestamp precedes min_commit_ts"
        );
        ensure!(
            commit == 0 || commit > lock.lock_version,
            "async commit timestamp precedes transaction"
        );
        Ok(Some((commit, keys)))
    }
    // A live lock consumes one scan entry and resolves zero. Only a final
    // status permits consuming more entries with the same transaction ID.
    async fn resolve(&mut self, lock: &kv::LockInfo, following: &[kv::LockInfo]) -> Result<usize> {
        let target = ResolveTarget::Scanned { following };
        if let Some(commit) = self.final_status.get(&lock.lock_version).copied() {
            return self.resolve_keys(lock, target, commit).await;
        }
        let mut force = false;
        loop {
            let status = self.status(lock, force).await?;
            let now = self.now().await?;
            let async_expired = !force
                && status
                    .lock_info
                    .as_ref()
                    .is_some_and(|primary| primary.use_async_commit)
                && expired(lock.lock_version, status.lock_ttl, now);
            if status.lock_ttl != 0 && !async_expired {
                return Ok(0);
            }
            if async_expired {
                let primary = status.lock_info.as_ref().unwrap();
                let Some((commit, keys)) = self.recover_async(lock, primary).await? else {
                    force = true;
                    continue;
                };
                for key in keys {
                    self.resolve_keys(lock, ResolveTarget::Exact(&key), commit)
                        .await?;
                }
            } else if pessimistic(lock) {
                self.rollback_pessimistic(lock).await?;
            } else {
                let resolved = self
                    .resolve_keys(lock, target, status.commit_version)
                    .await?;
                self.final_status
                    .insert(lock.lock_version, status.commit_version);
                return Ok(resolved);
            }
            return Ok(1);
        }
    }
    async fn scan(&mut self, region_id: u64, cutoff: u64, data_only: bool) -> Result<Resolution> {
        let mut next = None;
        let mut counts = Resolution::default();
        loop {
            let route = self.pd.region_id(region_id).await?;
            self.remember_route(route.clone());
            let (region, peer, address) = route;
            let scope = self.pd.codec();
            let (lower, upper) =
                scope.decode_comparable_bounds(&region.start_key, &region.end_key)?;
            let start = next.clone().unwrap_or(raw_boundary(&lower)?);
            let end = raw_boundary(&upper)?;
            ensure!(
                end.is_empty() || start < end,
                "scan lock cursor passed region end"
            );
            let (wire_start, wire_end) = scope.encode_range(&start, &end);
            let scan_started = std::time::Instant::now();
            let mut response = self
                .client(&address)
                .await?
                .kv_scan_lock(kv::ScanLockRequest {
                    context: context(self.pd.codec(), &region, peer),
                    max_version: cutoff,
                    start_key: wire_start.into_owned(),
                    end_key: wire_end.into_owned(),
                    limit: PAGE as u32,
                })
                .await?
                .into_inner();
            if response.region_error.is_some() {
                self.invalidate_route(region.id);
                next = None;
                tokio::time::sleep(Duration::from_millis(100)).await;
                continue;
            }
            wire::decode_error(scope, &mut response.error)?;
            ensure!(
                response.error.is_none(),
                "TiKV scan lock error: {:?}",
                response.error
            );
            let mut locks = flatten(response.locks)?;
            // Validate the complete page before issuing any mutating request.
            for lock in &mut locks {
                wire::decode_lock(scope, lock)?;
            }
            ensure!(
                locks.iter().all(|lock| lock.lock_version <= cutoff
                    && lock.key >= start
                    && (end.is_empty() || lock.key < end)),
                "TiKV returned a lock outside the scan"
            );
            crate::ticdc_metrics::pipeline::lock_scan(locks.len(), scan_started.elapsed());
            // Bound caches to one page; region epochs keep large-transaction
            // cleanup valid across split or leader changes.
            self.final_status.clear();
            self.cleaned.clear();
            let mut live = false;
            let mut remaining = locks.as_slice();
            while let Some((lock, following)) = remaining.split_first() {
                if data_only && !blocks_progress(lock) {
                    remaining = following;
                    continue;
                }
                let resolve_started = std::time::Instant::now();
                let resolved = self.resolve(lock, following).await?;
                crate::ticdc_metrics::pipeline::lock_resolve(resolved, resolve_started.elapsed());
                let consumed = resolved.max(1);
                remaining = &remaining[consumed..];
                counts.scanned += consumed as u64;
                counts.resolved += resolved as u64;
                live |= resolved == 0;
            }
            if data_only {
                match progress_cursor(&locks, &end) {
                    Some(cursor) => {
                        next = Some(cursor);
                        continue;
                    }
                    None => return Ok(counts),
                }
            }
            if live || locks.len() < PAGE {
                return Ok(counts);
            }
            let last = locks
                .last()
                .context("full scan lock page has no lock")?
                .key
                .clone();
            ensure!(last > start, "scan lock cursor did not advance");
            next = Some(last);
        }
    }
}
pub(crate) async fn resolve(pd: Pd, region: u64, cutoff: u64) -> Result<()> {
    resolve_counted(pd, region, cutoff).await.map(|_| ())
}
async fn resolve_counted(pd: Pd, region: u64, cutoff: u64) -> Result<Resolution> {
    resolve_region(pd, region, cutoff, false).await
}
async fn resolve_region(pd: Pd, region: u64, cutoff: u64, data_only: bool) -> Result<Resolution> {
    let result = tokio::time::timeout(
        Duration::from_secs(60),
        Resolver {
            pd,
            clients: BTreeMap::new(),
            final_status: BTreeMap::new(),
            cleaned: BTreeSet::new(),
            clock: None,
            routes: BTreeMap::new(),
        }
        .scan(region, cutoff, data_only),
    )
    .await
    .context("TiKV lock resolution timed out")
    .and_then(|result| result);
    crate::ticdc_metrics::pipeline::lock_run(result.is_ok());
    result
}

#[cfg(test)]
#[path = "locks/tests.rs"]
mod tests;

#[cfg(test)]
#[path = "locks/clock_test.rs"]
mod clock_test;

#[cfg(test)]
#[path = "locks/route_test.rs"]
mod route_test;

#[cfg(test)]
#[path = "locks/scoped_native_test.rs"]
mod scoped_native_test;
