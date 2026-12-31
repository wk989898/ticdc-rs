//! Region lock cleanup following native TiCDC's ScanLock / TiKV client resolver.
//! Transaction status, rather than the caller's scan cutoff, decides whether
//! each lock can be committed, rolled back, or must remain live.
use super::Pd;
use crate::compat::collections::{BTreeMap, BTreeSet};
use crate::{codec, kvrpcpb as kv, metapb, tikvpb::tikv_client::TikvClient};
use anyhow::{bail, ensure, Context, Result};
use std::time::Duration;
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
    next_key: Option<Vec<u8>>,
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

// The limit counts holders. A page may end inside a shared key, so
// derive the next scan boundary before discarding read-only locks.
fn progress_cursor(
    scope: crate::keyspace::Codec,
    locks: &[kv::LockInfo],
    start: &[u8],
    end: &[u8],
) -> Result<Option<Vec<u8>>> {
    let scanned: usize = locks
        .iter()
        .map(|lock| lock.shared_lock_infos.len().max(1))
        .sum();
    if scanned < PAGE {
        return Ok(None);
    }
    let last = locks.last().context("missing scan tail")?;
    let tail = last.shared_lock_infos.first().unwrap_or(last);
    let mut next = scope.decode_key(&tail.key)?.to_vec();
    ensure!(
        next.as_slice() >= start && (end.is_empty() || next.as_slice() < end),
        "invalid lock page boundary"
    );
    next.push(0);
    Ok((end.is_empty() || next.as_slice() < end).then_some(next))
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
        // Native TiKV client uses its two-second low-resolution oracle for lock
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
    async fn scan(
        &mut self,
        region_id: u64,
        cutoff: u64,
        repair: Option<Vec<u8>>,
    ) -> Result<Resolution> {
        let background = repair.is_some();
        let mut next = repair;
        let mut counts = Resolution::default();
        loop {
            let route = self.pd.region_id(region_id).await?;
            self.remember_route(route.clone());
            let (region, peer, address) = route;
            let scope = self.pd.codec();
            let (lower, upper) =
                scope.decode_comparable_bounds(&region.start_key, &region.end_key)?;
            let lower = raw_boundary(&lower)?;
            let end = raw_boundary(&upper)?;
            let start = next
                .take()
                .filter(|key| key >= &lower && (end.is_empty() || key < &end))
                .unwrap_or(lower);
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
            if background {
                counts.next_key = progress_cursor(scope, &response.locks, &start, &end)?;
                response
                    .locks
                    .retain(|lock| lock.shared_lock_infos.is_empty() && blocks_progress(lock));
            }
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
            // Defer live primary groups for this repair page only. A final
            // transaction can instead consume several consecutive lite keys.
            let mut pending_groups = BTreeSet::new();
            let mut remaining = locks.as_slice();
            while let Some((lock, following)) = remaining.split_first() {
                let resolve_started = std::time::Instant::now();
                let group = (lock.lock_version, lock.primary_lock.as_slice());
                let foldable = background && lock.lock_ttl > 0 && !lock.use_async_commit;
                let resolved = if foldable && pending_groups.contains(&group) {
                    0
                } else {
                    let resolved = self.resolve(lock, following).await?;
                    if foldable && resolved == 0 {
                        pending_groups.insert(group);
                    }
                    resolved
                };
                crate::ticdc_metrics::pipeline::lock_resolve(resolved, resolve_started.elapsed());
                let consumed = resolved.max(1);
                remaining = &remaining[consumed..];
                counts.scanned += consumed as u64;
                counts.resolved += resolved as u64;
                live |= resolved == 0;
            }
            if background || live || locks.len() < PAGE {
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
    resolve_scan(pd, region, cutoff, None).await
}

async fn resolve_scan(
    pd: Pd,
    region: u64,
    cutoff: u64,
    repair: Option<Vec<u8>>,
) -> Result<Resolution> {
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
        .scan(region, cutoff, repair),
    )
    .await
    .context("TiKV lock resolution timed out")
    .and_then(|result| result);
    crate::ticdc_metrics::pipeline::lock_run(result.is_ok());
    result
}

#[cfg(test)]
mod tests {
    use super::*;
    use base64::{engine::general_purpose::STANDARD, Engine};
    use prost::Message;

    fn roundtrip<T: Message + Default>(bytes: &[u8]) {
        let value = T::decode(bytes).unwrap();
        assert_eq!(value.encode_to_vec(), bytes);
    }
    #[test]
    fn native_unsafe_binding_and_lock_protocol_projection() {
        let fixture: serde_json::Value =
            serde_json::from_str(include_str!("../../../tests/fixtures/unsafe-native.json"))
                .unwrap();
        let bindings = fixture["bindings"].as_array().unwrap();
        assert_eq!(bindings.len(), 48);
        for case in bindings {
            let raw = case["input"].as_str().unwrap().as_bytes();
            let actual = if case["kind"] == "resolve" {
                crate::config_binding::bind_unsafe_lock(raw)
            } else {
                crate::config_binding::bind_upstream(raw)
            };
            assert_eq!(actual.is_ok(), case["ok"].as_bool().unwrap(), "{case}");
            if let Ok(value) = actual {
                assert_eq!(value, case["value"], "{case}");
            }
        }
        let cases = fixture["wire"].as_array().unwrap();
        assert_eq!(cases.len(), 60);
        for case in cases {
            let bytes = STANDARD.decode(case["bytes"].as_str().unwrap()).unwrap();
            match case["kind"].as_str().unwrap() {
                "scan_request" => roundtrip::<kv::ScanLockRequest>(&bytes),
                "scan_response" => roundtrip::<kv::ScanLockResponse>(&bytes),
                "status_request" => roundtrip::<kv::CheckTxnStatusRequest>(&bytes),
                "status_response" => roundtrip::<kv::CheckTxnStatusResponse>(&bytes),
                "secondary_request" => roundtrip::<kv::CheckSecondaryLocksRequest>(&bytes),
                "secondary_response" => roundtrip::<kv::CheckSecondaryLocksResponse>(&bytes),
                "resolve_request" => roundtrip::<kv::ResolveLockRequest>(&bytes),
                "resolve_response" => roundtrip::<kv::ResolveLockResponse>(&bytes),
                "pessimistic_request" => roundtrip::<kv::PessimisticRollbackRequest>(&bytes),
                "pessimistic_response" => roundtrip::<kv::PessimisticRollbackResponse>(&bytes),
                "region_id_request" => roundtrip::<crate::pdpb::GetRegionByIdRequest>(&bytes),
                "shared" => {
                    roundtrip::<kv::LockInfo>(&bytes);
                    let wrapper = kv::LockInfo::decode(bytes.as_slice()).unwrap();
                    let expected = wrapper.shared_lock_infos.clone();
                    assert_eq!(flatten(vec![wrapper]).unwrap(), expected);
                }
                other => panic!("unknown native case {other}"),
            }
        }
    }
    #[test]
    fn progress_repair_advances_past_a_truncated_shared_key() {
        let wrapper = kv::LockInfo {
            lock_type: 7,
            shared_lock_infos: (0..PAGE)
                .map(|i| kv::LockInfo {
                    key: b"read".to_vec(),
                    lock_type: 8,
                    lock_version: i as u64 + 1,
                    ..Default::default()
                })
                .collect(),
            ..Default::default()
        };
        let scope = crate::keyspace::Codec::default();
        let wrapped = std::slice::from_ref(&wrapper);
        assert_eq!(
            progress_cursor(scope, wrapped, b"", b"z").unwrap(),
            Some(b"read\0".to_vec())
        );
        assert_eq!(
            progress_cursor(scope, wrapped, b"", b"read\0").unwrap(),
            None
        );
        assert!(progress_cursor(scope, wrapped, b"s", b"").is_err());
        let page = flatten(vec![wrapper]).unwrap();
        assert!(!page.iter().any(blocks_progress));
        assert_eq!(
            progress_cursor(scope, &page[..PAGE - 1], b"", b"").unwrap(),
            None
        );
        for op in [0, 1, 2, 4, 5, 8] {
            assert_eq!(
                blocks_progress(&kv::LockInfo {
                    lock_type: op,
                    ..Default::default()
                }),
                matches!(op, 0 | 1 | 4)
            );
        }
    }

    #[test]
    fn active_locks_expire_at_physical_time_and_shared_holders_keep_their_identity() {
        let start = (1000 << 18) | 123;
        assert!(!expired(start, 100, 1099 << 18));
        assert!(expired(start, 100, 1100 << 18));
        assert!(!expired(start, 0, 999 << 18));
        assert!(expired(start, 0, 1000 << 18));
        assert!(!expired(start, u64::MAX, 2000 << 18));
        assert!(flatten(vec![kv::LockInfo {
            lock_type: 7,
            ..Default::default()
        }])
        .is_err());
        assert!(flatten(vec![kv::LockInfo {
            is_txn_file: true,
            ..Default::default()
        }])
        .is_err());
        assert!(pessimistic(&kv::LockInfo {
            lock_type: 8,
            ..Default::default()
        }));
        assert!(!pessimistic(&kv::LockInfo {
            lock_type: 2,
            ..Default::default()
        }));
    }
}

#[cfg(test)]
mod clock_test {
    use super::*;
    use crate::{pdpb, tikvpb::tikv_server};
    use std::sync::{
        atomic::{AtomicBool, AtomicI64, AtomicU64, AtomicUsize, Ordering},
        Arc, Mutex,
    };
    use tokio_stream::wrappers::{ReceiverStream, TcpListenerStream};
    use tonic::{Request, Response, Status};

    struct State {
        cluster: u64,
        address: String,
        physical: AtomicI64,
        tso_calls: AtomicUsize,
        fail_tso: AtomicBool,
        locks: Vec<kv::LockInfo>,
        status: Mutex<Vec<kv::CheckTxnStatusRequest>>,
        mutations: Mutex<Vec<u64>>,
        change: Option<(usize, i64)>,
    }
    #[derive(Clone)]
    struct Rpc(Arc<State>);
    impl Rpc {
        fn header(&self) -> Option<pdpb::ResponseHeader> {
            Some(pdpb::ResponseHeader {
                cluster_id: self.0.cluster,
                error: None,
            })
        }
        fn region(&self) -> pdpb::GetRegionResponse {
            pdpb::GetRegionResponse {
                header: self.header(),
                region: Some(metapb::Region {
                    id: 1,
                    region_epoch: Some(metapb::RegionEpoch {
                        conf_ver: 1,
                        version: 1,
                    }),
                    ..Default::default()
                }),
                leader: Some(metapb::Peer { id: 1, store_id: 1 }),
            }
        }
    }
    #[tonic::async_trait]
    impl pdpb::pd_server::Pd for Rpc {
        type TsoStream = ReceiverStream<Result<pdpb::TsoResponse, Status>>;
        async fn tso(
            &self,
            request: Request<tonic::Streaming<pdpb::TsoRequest>>,
        ) -> Result<Response<Self::TsoStream>, Status> {
            let request = request.into_inner().message().await?.unwrap();
            assert_eq!(request.header.unwrap().cluster_id, self.0.cluster);
            assert_eq!(request.count, 1);
            self.0.tso_calls.fetch_add(1, Ordering::SeqCst);
            if self.0.fail_tso.load(Ordering::SeqCst) {
                return Err(Status::unavailable("fixture oracle unavailable"));
            }
            let (tx, rx) = tokio::sync::mpsc::channel(1);
            tx.send(Ok(pdpb::TsoResponse {
                header: self.header(),
                count: 1,
                timestamp: Some(pdpb::Timestamp {
                    physical: self.0.physical.load(Ordering::SeqCst),
                    logical: 0,
                    suffix_bits: 0,
                }),
            }))
            .await
            .unwrap();
            Ok(Response::new(ReceiverStream::new(rx)))
        }
        async fn get_members(
            &self,
            _: Request<pdpb::GetMembersRequest>,
        ) -> Result<Response<pdpb::GetMembersResponse>, Status> {
            Ok(Response::new(pdpb::GetMembersResponse {
                members: Vec::new(),
                header: self.header(),
                leader: Some(pdpb::Member {
                    client_urls: vec![format!("http://{}", self.0.address)],
                }),
            }))
        }
        async fn get_region(
            &self,
            _: Request<pdpb::GetRegionRequest>,
        ) -> Result<Response<pdpb::GetRegionResponse>, Status> {
            Ok(Response::new(self.region()))
        }
        async fn get_region_by_id(
            &self,
            request: Request<pdpb::GetRegionByIdRequest>,
        ) -> Result<Response<pdpb::GetRegionResponse>, Status> {
            assert_eq!(request.into_inner().region_id, 1);
            Ok(Response::new(self.region()))
        }
        async fn get_all_stores(
            &self,
            _: tonic::Request<crate::pdpb::GetAllStoresRequest>,
        ) -> std::result::Result<tonic::Response<crate::pdpb::GetAllStoresResponse>, tonic::Status>
        {
            Err(tonic::Status::unimplemented("unused fixture request"))
        }
        async fn get_store(
            &self,
            _: Request<pdpb::GetStoreRequest>,
        ) -> Result<Response<pdpb::GetStoreResponse>, Status> {
            Ok(Response::new(pdpb::GetStoreResponse {
                header: self.header(),
                store: Some(metapb::Store {
                    id: 1,
                    address: self.0.address.clone(),
                    ..Default::default()
                }),
            }))
        }
        async fn get_gc_safe_point(
            &self,
            _: Request<pdpb::GetGcSafePointRequest>,
        ) -> Result<Response<pdpb::GetGcSafePointResponse>, Status> {
            Err(Status::unimplemented("unused fixture request"))
        }
        async fn update_service_gc_safe_point(
            &self,
            _: Request<pdpb::UpdateServiceGcSafePointRequest>,
        ) -> Result<Response<pdpb::UpdateServiceGcSafePointResponse>, Status> {
            Err(Status::unimplemented("unused fixture request"))
        }
    }
    #[tonic::async_trait]
    impl tikv_server::Tikv for Rpc {
        async fn kv_scan(
            &self,
            _: Request<kv::ScanRequest>,
        ) -> Result<Response<kv::ScanResponse>, Status> {
            Err(Status::unimplemented("unused fixture request"))
        }
        async fn kv_scan_lock(
            &self,
            request: Request<kv::ScanLockRequest>,
        ) -> Result<Response<kv::ScanLockResponse>, Status> {
            let req = request.into_inner();
            Ok(Response::new(kv::ScanLockResponse {
                locks: self
                    .0
                    .locks
                    .iter()
                    .filter(|lock| lock.key >= req.start_key)
                    .take(req.limit as usize)
                    .cloned()
                    .collect(),
                ..Default::default()
            }))
        }
        async fn kv_check_txn_status(
            &self,
            request: Request<kv::CheckTxnStatusRequest>,
        ) -> Result<Response<kv::CheckTxnStatusResponse>, Status> {
            let request = request.into_inner();
            let expired_hint = request.primary_key == b"a-expired";
            let call = {
                let mut records = self.0.status.lock().unwrap();
                records.push(request);
                records.len()
            };
            if let Some((_, physical)) = self.0.change.filter(|(at, _)| *at == call) {
                self.0.physical.store(physical, Ordering::SeqCst);
                tokio::time::sleep(Duration::from_millis(2100)).await;
            }
            Ok(Response::new(kv::CheckTxnStatusResponse {
                lock_ttl: if expired_hint { 0 } else { 60_000 },
                ..Default::default()
            }))
        }
        async fn kv_check_secondary_locks(
            &self,
            _: Request<kv::CheckSecondaryLocksRequest>,
        ) -> Result<Response<kv::CheckSecondaryLocksResponse>, Status> {
            Err(Status::unimplemented("unused fixture request"))
        }
        async fn kv_resolve_lock(
            &self,
            request: Request<kv::ResolveLockRequest>,
        ) -> Result<Response<kv::ResolveLockResponse>, Status> {
            self.0
                .mutations
                .lock()
                .unwrap()
                .push(request.into_inner().start_version);
            Ok(Response::new(kv::ResolveLockResponse::default()))
        }
        async fn kv_pessimistic_rollback(
            &self,
            request: Request<kv::PessimisticRollbackRequest>,
        ) -> Result<Response<kv::PessimisticRollbackResponse>, Status> {
            self.0
                .mutations
                .lock()
                .unwrap()
                .push(request.into_inner().start_version);
            Ok(Response::new(kv::PessimisticRollbackResponse::default()))
        }
    }
    struct Fixture {
        state: Arc<State>,
        pd: Pd,
        server: tokio::task::JoinHandle<()>,
    }
    impl Drop for Fixture {
        fn drop(&mut self) {
            self.server.abort();
        }
    }
    impl Fixture {
        async fn new(locks: Vec<kv::LockInfo>, change: Option<(usize, i64)>) -> Self {
            static CLUSTER: AtomicU64 = AtomicU64::new(0x51480000);
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let state = Arc::new(State {
                cluster: CLUSTER.fetch_add(1, Ordering::SeqCst),
                address: listener.local_addr().unwrap().to_string(),
                physical: AtomicI64::new(10_000),
                tso_calls: AtomicUsize::new(0),
                fail_tso: AtomicBool::new(false),
                locks,
                status: Mutex::default(),
                mutations: Mutex::default(),
                change,
            });
            let rpc = Rpc(state.clone());
            let server = tokio::spawn(async move {
                tonic::transport::Server::builder()
                    .add_service(pdpb::pd_server::PdServer::new(rpc.clone()))
                    .add_service(tikv_server::TikvServer::new(rpc))
                    .serve_with_incoming(TcpListenerStream::new(listener))
                    .await
                    .unwrap();
            });
            let pd = Pd::connect(&format!("http://{}", state.address))
                .await
                .unwrap();
            Self { state, pd, server }
        }
        async fn run(&self) -> Resolution {
            resolve_counted(self.pd.clone(), 1, 20_000 << 18)
                .await
                .unwrap()
        }
    }
    fn locks(count: usize, ttl: u64) -> Vec<kv::LockInfo> {
        (0..count)
            .map(|id| kv::LockInfo {
                key: format!("key-{id:04}").into_bytes(),
                primary_lock: b"key-0000".to_vec(),
                lock_version: 9990 << 18,
                lock_ttl: ttl,
                lock_type: 0,
                txn_size: count as u64,
                ..Default::default()
            })
            .collect()
    }
    #[tokio::test]
    async fn background_repair_scans_past_live_data_and_shared_readers() {
        for shared in [false, true] {
            let mut values = locks(PAGE, 60_000);
            if shared {
                for lock in &mut values {
                    lock.shared_lock_infos = vec![lock.clone()];
                    lock.lock_type = 7;
                }
            }
            let mut expired = values[0].clone();
            expired.key = b"z-expired".to_vec();
            expired.lock_type = 0;
            expired.shared_lock_infos.clear();
            expired.primary_lock = b"a-expired".to_vec();
            expired.lock_version -= 1;
            expired.txn_size = 1;
            values.push(expired);
            let fixture = Fixture::new(values, None).await;
            let page = resolve_scan(fixture.pd.clone(), 1, 20_000 << 18, Some(vec![]))
                .await
                .unwrap();
            assert_eq!(page.resolved, 0);
            assert_eq!(
                fixture.state.status.lock().unwrap().len(),
                usize::from(!shared)
            );
            assert_eq!(page.next_key.as_deref(), Some(b"key-1023\0".as_slice()));
            let tail = resolve_scan(fixture.pd.clone(), 1, 20_000 << 18, page.next_key)
                .await
                .unwrap();
            assert_eq!((tail.scanned, tail.resolved, tail.next_key), (1, 1, None));
            assert_eq!(fixture.state.mutations.lock().unwrap().len(), 1);
        }
    }

    #[tokio::test]
    async fn live_lock_page_bounds_tso_requests_and_refreshes_authoritative_time() {
        let fixture = Fixture::new(locks(200, 60_000), Some((100, 13_000))).await;
        let started = tokio::time::Instant::now();
        let result = fixture.run().await;
        let elapsed = started.elapsed();
        assert_eq!((result.scanned, result.resolved), (200, 0));
        assert!(fixture.state.mutations.lock().unwrap().is_empty());
        let calls = fixture.state.tso_calls.load(Ordering::SeqCst);
        let bound = 2 + elapsed.as_secs().div_ceil(2) as usize;
        println!(
            "LOCK_ORACLE_RPC {}",
            serde_json::json!({"locks":200,"tso_calls":calls,"allowed_calls":bound,"elapsed_ms":elapsed.as_millis()})
        );
        assert!(
            calls <= bound,
            "per-lock PD TSO amplification: {calls} requests, bound {bound}"
        );
        assert!(
            calls >= 2,
            "oracle did not refresh after the native interval"
        );
        assert_eq!(
            fixture
                .state
                .status
                .lock()
                .unwrap()
                .last()
                .unwrap()
                .current_ts,
            13_000 << 18
        );
    }
    #[tokio::test]
    async fn renewed_primary_ttl_keeps_expired_scan_hints_live() {
        let fixture = Fixture::new(locks(8, 1), None).await;
        let result = fixture.run().await;
        assert_eq!((result.scanned, result.resolved), (8, 0));
        assert!(fixture.state.mutations.lock().unwrap().is_empty());
    }
    #[tokio::test]
    async fn zero_ttl_force_hint_does_not_poison_the_next_live_transaction_clock() {
        let mut values = locks(2, 60_000);
        values[0].key = b"a-expired".to_vec();
        values[0].primary_lock = values[0].key.clone();
        values[0].lock_ttl = 0;
        values[0].txn_size = 1;
        values[1].key = b"z-live".to_vec();
        values[1].primary_lock = values[1].key.clone();
        values[1].lock_version += 1;
        let fixture = Fixture::new(values.clone(), None).await;
        let result = fixture.run().await;
        assert_eq!((result.scanned, result.resolved), (2, 1));
        let requests = fixture.state.status.lock().unwrap();
        assert_eq!(requests[0].current_ts, u64::MAX);
        assert_eq!(requests[1].current_ts, 10_000 << 18);
        assert!(fixture
            .state
            .mutations
            .lock()
            .unwrap()
            .iter()
            .all(|ts| *ts == values[0].lock_version));
    }
    #[tokio::test]
    async fn failed_initial_oracle_request_never_mutates_locks_and_allows_a_later_retry() {
        let fixture = Fixture::new(locks(2, 60_000), None).await;
        fixture.state.fail_tso.store(true, Ordering::SeqCst);
        assert!(resolve_counted(fixture.pd.clone(), 1, 20_000 << 18)
            .await
            .is_err());
        assert!(fixture.state.status.lock().unwrap().is_empty());
        assert!(fixture.state.mutations.lock().unwrap().is_empty());
        fixture.state.fail_tso.store(false, Ordering::SeqCst);
        let result = fixture.run().await;
        assert_eq!((result.scanned, result.resolved), (2, 0));
    }
    #[tokio::test]
    async fn refreshed_oracle_samples_never_regress_cleanup_request_timestamps() {
        let fixture = Fixture::new(locks(4, 60_000), Some((2, 9999))).await;
        let result = fixture.run().await;
        assert_eq!((result.scanned, result.resolved), (4, 0));
        let requests = fixture.state.status.lock().unwrap();
        assert!(
            requests
                .iter()
                .all(|request| request.current_ts >= 10_000 << 18),
            "lock cleanup clock regressed"
        );
        assert!(fixture.state.tso_calls.load(Ordering::SeqCst) >= 2);
        assert!(fixture.state.mutations.lock().unwrap().is_empty());
    }
}

#[cfg(test)]
mod route_test {
    use super::*;
    use crate::{pdpb, tikvpb::tikv_server};
    use std::sync::{
        atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
        Arc, Mutex,
    };
    use tokio_stream::wrappers::{ReceiverStream, TcpListenerStream};
    use tonic::{Request, Response, Status};

    const START: u64 = 9990 << 18;
    const COMMIT: u64 = 9995 << 18;
    const PRIMARY: &[u8] = b"aaa-primary";
    const FIRST: &[u8] = b"key-0000";
    const SECOND: &[u8] = b"key-0001";
    #[derive(Clone, Copy, PartialEq, Eq)]
    enum Mode {
        Live,
        Commit,
        StatusLeader,
        ResolveSplit,
        LiteRollback,
        LiteSplit,
        LiteMixed,
        PessimisticLeader,
        AsyncSplit,
        AsyncMerge,
        ScanLeader,
    }
    #[derive(Clone, Debug)]
    struct Applied {
        region: u64,
        version: u64,
        store: u64,
        keys: Vec<Vec<u8>>,
        commit: u64,
    }
    struct State {
        corrupt: AtomicUsize,
        codec: crate::keyspace::Codec,
        cluster: u64,
        address: String,
        mode: Mode,
        locks: Vec<kv::LockInfo>,
        lookups: AtomicUsize,
        stores: AtomicUsize,
        by_id: AtomicUsize,
        invalid: AtomicUsize,
        faulted: AtomicBool,
        split: AtomicBool,
        merged: AtomicBool,
        primary_leader: AtomicU64,
        right_leader: AtomicU64,
        statuses: Mutex<Vec<kv::CheckTxnStatusRequest>>,
        scans: Mutex<Vec<u64>>,
        secondaries: Mutex<Vec<Vec<u8>>>,
        applied: Mutex<Vec<Applied>>,
    }
    impl State {
        fn header(&self) -> Option<pdpb::ResponseHeader> {
            Some(pdpb::ResponseHeader {
                cluster_id: self.cluster,
                error: None,
            })
        }
        fn route(&self, key: &[u8]) -> (metapb::Region, metapb::Peer) {
            let (id, start, end, version, leader) = if key < b"h".as_slice() {
                (
                    1,
                    Vec::new(),
                    codec::comparable(b"h"),
                    1,
                    self.primary_leader.load(Ordering::SeqCst),
                )
            } else if self.merged.load(Ordering::SeqCst) {
                (5, codec::comparable(b"h"), Vec::new(), 2, 1)
            } else if self.split.load(Ordering::SeqCst) {
                if key < SECOND {
                    (3, codec::comparable(b"h"), codec::comparable(SECOND), 2, 1)
                } else {
                    (4, codec::comparable(SECOND), Vec::new(), 2, 1)
                }
            } else if self.mode == Mode::AsyncMerge {
                if key < SECOND {
                    (2, codec::comparable(b"h"), codec::comparable(SECOND), 1, 1)
                } else {
                    (3, codec::comparable(SECOND), Vec::new(), 1, 1)
                }
            } else {
                (
                    2,
                    codec::comparable(b"h"),
                    Vec::new(),
                    1,
                    self.right_leader.load(Ordering::SeqCst),
                )
            };
            let (start, end) = self.codec.encode_comparable_range(&start, &end).unwrap();
            (
                metapb::Region {
                    peers: Vec::new(),
                    id,
                    start_key: start,
                    end_key: end,
                    region_epoch: Some(metapb::RegionEpoch {
                        version,
                        conf_ver: 1,
                    }),
                },
                metapb::Peer {
                    id: id * 10 + leader,
                    store_id: leader,
                },
            )
        }
        fn stale(&self, leader: bool) -> Result<kv::RegionError, &'static str> {
            if self.invalid.fetch_add(1, Ordering::SeqCst) >= 8 {
                return Err("stale route was not refreshed");
            }
            Ok(kv::RegionError {
                message: if leader {
                    "not leader"
                } else {
                    "epoch not match"
                }
                .into(),
            })
        }
        fn check(
            &self,
            context: &Option<kv::Context>,
            key: &[u8],
        ) -> Result<Option<kv::RegionError>, &'static str> {
            let context = context.as_ref().ok_or("missing region context")?;
            assert_eq!(context.api_version, self.codec.api_version());
            assert_eq!(context.keyspace_id, self.codec.id().unwrap_or(0));
            let key = self
                .codec
                .decode_key(key)
                .map_err(|_| "foreign request key")?;
            let (region, peer) = self.route(key);
            if context.region_id != region.id || context.region_epoch != region.region_epoch {
                return self.stale(false).map(Some);
            }
            if context.peer != Some(peer) {
                return self.stale(true).map(Some);
            }
            Ok(None)
        }
        fn applied(&self, context: Option<kv::Context>, keys: Vec<Vec<u8>>, commit: u64) {
            let context = context.unwrap();
            self.applied.lock().unwrap().push(Applied {
                region: context.region_id,
                version: context.region_epoch.unwrap().version,
                store: context.peer.unwrap().store_id,
                keys,
                commit,
            });
        }
    }
    #[derive(Clone)]
    struct Rpc(Arc<State>);
    #[tonic::async_trait]
    impl pdpb::pd_server::Pd for Rpc {
        type TsoStream = ReceiverStream<Result<pdpb::TsoResponse, Status>>;
        async fn tso(
            &self,
            request: Request<tonic::Streaming<pdpb::TsoRequest>>,
        ) -> Result<Response<Self::TsoStream>, Status> {
            let request = request.into_inner().message().await?.unwrap();
            assert_eq!(request.header.unwrap().cluster_id, self.0.cluster);
            let (tx, rx) = tokio::sync::mpsc::channel(1);
            tx.send(Ok(pdpb::TsoResponse {
                header: self.0.header(),
                count: 1,
                timestamp: Some(pdpb::Timestamp {
                    physical: 10_000,
                    logical: 0,
                    suffix_bits: 0,
                }),
            }))
            .await
            .unwrap();
            Ok(Response::new(ReceiverStream::new(rx)))
        }
        async fn get_members(
            &self,
            _: Request<pdpb::GetMembersRequest>,
        ) -> Result<Response<pdpb::GetMembersResponse>, Status> {
            Ok(Response::new(pdpb::GetMembersResponse {
                members: Vec::new(),
                header: self.0.header(),
                leader: Some(pdpb::Member {
                    client_urls: vec![format!("http://{}", self.0.address)],
                }),
            }))
        }
        async fn get_region(
            &self,
            request: Request<pdpb::GetRegionRequest>,
        ) -> Result<Response<pdpb::GetRegionResponse>, Status> {
            self.0.lookups.fetch_add(1, Ordering::SeqCst);
            let key = raw_boundary(&request.into_inner().region_key).unwrap();
            let key = self.0.codec.decode_key(&key).unwrap();
            let (region, leader) = self.0.route(key);
            Ok(Response::new(pdpb::GetRegionResponse {
                header: self.0.header(),
                region: Some(region),
                leader: Some(leader),
            }))
        }
        async fn get_region_by_id(
            &self,
            request: Request<pdpb::GetRegionByIdRequest>,
        ) -> Result<Response<pdpb::GetRegionResponse>, Status> {
            self.0.by_id.fetch_add(1, Ordering::SeqCst);
            assert_eq!(request.into_inner().region_id, 2);
            let (region, leader) = self.0.route(FIRST);
            assert_eq!(region.id, 2);
            Ok(Response::new(pdpb::GetRegionResponse {
                header: self.0.header(),
                region: Some(region),
                leader: Some(leader),
            }))
        }
        async fn get_all_stores(
            &self,
            _: tonic::Request<crate::pdpb::GetAllStoresRequest>,
        ) -> std::result::Result<tonic::Response<crate::pdpb::GetAllStoresResponse>, tonic::Status>
        {
            Err(tonic::Status::unimplemented("unused fixture request"))
        }
        async fn get_store(
            &self,
            request: Request<pdpb::GetStoreRequest>,
        ) -> Result<Response<pdpb::GetStoreResponse>, Status> {
            self.0.stores.fetch_add(1, Ordering::SeqCst);
            let id = request.into_inner().store_id;
            assert!([1, 2].contains(&id));
            Ok(Response::new(pdpb::GetStoreResponse {
                header: self.0.header(),
                store: Some(metapb::Store {
                    id,
                    address: self.0.address.clone(),
                    ..Default::default()
                }),
            }))
        }
        async fn get_gc_safe_point(
            &self,
            _: Request<pdpb::GetGcSafePointRequest>,
        ) -> Result<Response<pdpb::GetGcSafePointResponse>, Status> {
            Err(Status::unimplemented("unused"))
        }
        async fn update_service_gc_safe_point(
            &self,
            _: Request<pdpb::UpdateServiceGcSafePointRequest>,
        ) -> Result<Response<pdpb::UpdateServiceGcSafePointResponse>, Status> {
            Err(Status::unimplemented("unused"))
        }
    }
    #[tonic::async_trait]
    impl tikv_server::Tikv for Rpc {
        async fn kv_scan(
            &self,
            _: Request<kv::ScanRequest>,
        ) -> Result<Response<kv::ScanResponse>, Status> {
            Err(Status::unimplemented("unused"))
        }
        async fn kv_scan_lock(
            &self,
            request: Request<kv::ScanLockRequest>,
        ) -> Result<Response<kv::ScanLockResponse>, Status> {
            let r = request.into_inner();
            self.0
                .scans
                .lock()
                .unwrap()
                .push(r.context.as_ref().unwrap().peer.unwrap().store_id);
            if let Some(error) = self
                .0
                .check(&r.context, &self.0.codec.encode_key(FIRST))
                .map_err(Status::failed_precondition)?
            {
                return Ok(Response::new(kv::ScanLockResponse {
                    region_error: Some(error),
                    ..Default::default()
                }));
            }
            if self.0.mode == Mode::ScanLeader && !self.0.faulted.swap(true, Ordering::SeqCst) {
                self.0.right_leader.store(2, Ordering::SeqCst);
                return Ok(Response::new(kv::ScanLockResponse {
                    region_error: Some(self.0.stale(true).map_err(Status::failed_precondition)?),
                    ..Default::default()
                }));
            }
            assert_eq!(r.limit, PAGE as u32);
            let expected = self.0.codec.encode_range(
                b"h",
                if self.0.mode == Mode::AsyncMerge {
                    SECOND
                } else {
                    b""
                },
            );
            assert_eq!(r.start_key, expected.0.as_ref());
            assert_eq!(r.end_key, expected.1.as_ref());
            let mut locks = self.0.locks.clone();
            let foreign = crate::keyspace::Codec::txn(self.0.codec.id().unwrap_or(0) ^ 1).unwrap();
            match self.0.corrupt.load(Ordering::SeqCst) {
                1 => locks.last_mut().unwrap().key = foreign.encode_key(SECOND).into_owned(),
                2 => {
                    locks.last_mut().unwrap().primary_lock =
                        foreign.encode_key(PRIMARY).into_owned()
                }
                3 => {
                    locks.last_mut().unwrap().secondaries =
                        vec![foreign.encode_key(SECOND).into_owned()]
                }
                _ => {}
            }
            Ok(Response::new(kv::ScanLockResponse {
                locks,
                ..Default::default()
            }))
        }
        async fn kv_check_txn_status(
            &self,
            request: Request<kv::CheckTxnStatusRequest>,
        ) -> Result<Response<kv::CheckTxnStatusResponse>, Status> {
            let r = request.into_inner();
            self.0.statuses.lock().unwrap().push(r.clone());
            if let Some(error) = self
                .0
                .check(&r.context, &r.primary_key)
                .map_err(Status::failed_precondition)?
            {
                return Ok(Response::new(kv::CheckTxnStatusResponse {
                    region_error: Some(error),
                    ..Default::default()
                }));
            }
            if self.0.mode == Mode::StatusLeader && !self.0.faulted.swap(true, Ordering::SeqCst) {
                self.0.primary_leader.store(2, Ordering::SeqCst);
                return Ok(Response::new(kv::CheckTxnStatusResponse {
                    region_error: Some(self.0.stale(true).map_err(Status::failed_precondition)?),
                    ..Default::default()
                }));
            }
            let mut response = match self.0.mode {
                Mode::LiteRollback => kv::CheckTxnStatusResponse::default(),
                Mode::LiteMixed if r.lock_ts != START => kv::CheckTxnStatusResponse {
                    lock_ttl: 60_000,
                    ..Default::default()
                },
                Mode::Live | Mode::StatusLeader => kv::CheckTxnStatusResponse {
                    lock_ttl: 60_000,
                    ..Default::default()
                },
                Mode::PessimisticLeader => kv::CheckTxnStatusResponse {
                    error: Some(kv::KeyError {
                        primary_mismatch: Some(Default::default()),
                        ..Default::default()
                    }),
                    ..Default::default()
                },
                Mode::AsyncSplit | Mode::AsyncMerge => kv::CheckTxnStatusResponse {
                    lock_ttl: 1,
                    lock_info: Some(kv::LockInfo {
                        lock_version: START,
                        key: self.0.codec.encode_key(PRIMARY).into_owned(),
                        primary_lock: self.0.codec.encode_key(PRIMARY).into_owned(),
                        use_async_commit: true,
                        min_commit_ts: START + 1,
                        secondaries: [FIRST, SECOND]
                            .map(|key| self.0.codec.encode_key(key).into_owned())
                            .to_vec(),
                        ..Default::default()
                    }),
                    ..Default::default()
                },
                _ => kv::CheckTxnStatusResponse {
                    commit_version: COMMIT,
                    ..Default::default()
                },
            };
            let foreign = crate::keyspace::Codec::txn(self.0.codec.id().unwrap_or(0) ^ 1).unwrap();
            match self.0.corrupt.load(Ordering::SeqCst) {
                4 => {
                    response.lock_info.as_mut().unwrap().secondaries[0] =
                        foreign.encode_key(FIRST).into_owned()
                }
                5 => {
                    response.error = Some(kv::KeyError {
                        txn_not_found: Some(kv::TxnNotFound {
                            start_ts: START,
                            primary_key: foreign.encode_key(PRIMARY).into_owned(),
                        }),
                        ..Default::default()
                    })
                }
                6 => {
                    response.error = Some(kv::KeyError {
                        primary_mismatch: Some(kv::PrimaryMismatch {
                            lock_info: Some(kv::LockInfo {
                                key: foreign.encode_key(PRIMARY).into_owned(),
                                primary_lock: foreign.encode_key(PRIMARY).into_owned(),
                                ..Default::default()
                            }),
                        }),
                        ..Default::default()
                    })
                }
                _ => {}
            }
            Ok(Response::new(response))
        }
        async fn kv_check_secondary_locks(
            &self,
            request: Request<kv::CheckSecondaryLocksRequest>,
        ) -> Result<Response<kv::CheckSecondaryLocksResponse>, Status> {
            let r = request.into_inner();
            assert_eq!(r.keys.len(), 1);
            let key = r.keys[0].clone();
            if let Some(error) = self
                .0
                .check(&r.context, &key)
                .map_err(Status::failed_precondition)?
            {
                return Ok(Response::new(kv::CheckSecondaryLocksResponse {
                    region_error: Some(error),
                    ..Default::default()
                }));
            }
            if self.0.mode == Mode::AsyncSplit && !self.0.faulted.swap(true, Ordering::SeqCst) {
                self.0.split.store(true, Ordering::SeqCst);
                return Ok(Response::new(kv::CheckSecondaryLocksResponse {
                    region_error: Some(self.0.stale(false).map_err(Status::failed_precondition)?),
                    ..Default::default()
                }));
            }
            self.0.secondaries.lock().unwrap().push(key.clone());
            let logical = self.0.codec.decode_key(&key).unwrap();
            if self.0.mode == Mode::AsyncMerge && logical == SECOND {
                self.0.merged.store(true, Ordering::SeqCst);
            }
            Ok(Response::new(kv::CheckSecondaryLocksResponse {
                locks: vec![kv::LockInfo {
                    key,
                    primary_lock: self.0.codec.encode_key(PRIMARY).into_owned(),
                    lock_version: START,
                    use_async_commit: true,
                    min_commit_ts: COMMIT,
                    ..Default::default()
                }],
                ..Default::default()
            }))
        }
        async fn kv_resolve_lock(
            &self,
            request: Request<kv::ResolveLockRequest>,
        ) -> Result<Response<kv::ResolveLockResponse>, Status> {
            let r = request.into_inner();
            let key = r.keys.first().map_or_else(
                || {
                    if r.context.as_ref().unwrap().region_id == 4 {
                        SECOND
                    } else {
                        FIRST
                    }
                },
                Vec::as_slice,
            );
            if let Some(error) = self
                .0
                .check(&r.context, key)
                .map_err(Status::failed_precondition)?
            {
                return Ok(Response::new(kv::ResolveLockResponse {
                    region_error: Some(error),
                    ..Default::default()
                }));
            }
            if matches!(self.0.mode, Mode::ResolveSplit | Mode::LiteSplit)
                && !self.0.faulted.swap(true, Ordering::SeqCst)
            {
                if self.0.mode == Mode::LiteSplit {
                    assert_eq!(r.keys.len(), self.0.locks.len());
                }
                self.0.split.store(true, Ordering::SeqCst);
                return Ok(Response::new(kv::ResolveLockResponse {
                    region_error: Some(self.0.stale(false).map_err(Status::failed_precondition)?),
                    ..Default::default()
                }));
            }
            assert_eq!(r.start_version, START);
            if self.0.mode == Mode::LiteRollback {
                assert_eq!(r.commit_version, 0);
            } else {
                assert_eq!(r.commit_version, COMMIT);
            }
            for key in &r.keys {
                assert!(self.0.check(&r.context, key).unwrap().is_none());
            }
            self.0.applied(r.context, r.keys, r.commit_version);
            Ok(Response::new(kv::ResolveLockResponse::default()))
        }
        async fn kv_pessimistic_rollback(
            &self,
            request: Request<kv::PessimisticRollbackRequest>,
        ) -> Result<Response<kv::PessimisticRollbackResponse>, Status> {
            let r = request.into_inner();
            assert_eq!(r.keys, vec![self.0.codec.encode_key(FIRST).into_owned()]);
            assert_eq!(r.for_update_ts, 123);
            if let Some(error) = self
                .0
                .check(&r.context, &self.0.codec.encode_key(FIRST))
                .map_err(Status::failed_precondition)?
            {
                return Ok(Response::new(kv::PessimisticRollbackResponse {
                    region_error: Some(error),
                    ..Default::default()
                }));
            }
            if !self.0.faulted.swap(true, Ordering::SeqCst) {
                self.0.right_leader.store(2, Ordering::SeqCst);
                return Ok(Response::new(kv::PessimisticRollbackResponse {
                    region_error: Some(self.0.stale(true).map_err(Status::failed_precondition)?),
                    ..Default::default()
                }));
            }
            self.0.applied(r.context, r.keys, 0);
            Ok(Response::new(kv::PessimisticRollbackResponse::default()))
        }
    }
    struct Fixture {
        state: Arc<State>,
        pd: Pd,
        server: tokio::task::JoinHandle<()>,
    }
    impl Drop for Fixture {
        fn drop(&mut self) {
            self.server.abort();
        }
    }
    impl Fixture {
        async fn new(mode: Mode, count: usize) -> Self {
            Self::with_codec(mode, count, crate::keyspace::Codec::default()).await
        }
        async fn with_codec(mode: Mode, count: usize, codec: crate::keyspace::Codec) -> Self {
            static CLUSTER: AtomicU64 = AtomicU64::new(0x51500000);
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let ttl = if matches!(mode, Mode::Live | Mode::StatusLeader) {
                60_000
            } else if matches!(mode, Mode::AsyncSplit | Mode::AsyncMerge) {
                1
            } else {
                0
            };
            let locks = (0..count)
                .map(|id| kv::LockInfo {
                    key: codec
                        .encode_key(format!("key-{id:04}").as_bytes())
                        .into_owned(),
                    primary_lock: codec.encode_key(PRIMARY).into_owned(),
                    lock_version: if mode == Mode::LiteMixed && id == 2 {
                        START + 1
                    } else {
                        START
                    },
                    lock_ttl: ttl,
                    txn_size: match mode {
                        Mode::LiteRollback | Mode::LiteSplit | Mode::LiteMixed => 0,
                        _ => 200,
                    },
                    lock_type: if mode == Mode::PessimisticLeader {
                        5
                    } else {
                        0
                    },
                    lock_for_update_ts: 123,
                    ..Default::default()
                })
                .collect();
            let state = Arc::new(State {
                corrupt: AtomicUsize::new(0),
                codec,
                cluster: CLUSTER.fetch_add(1, Ordering::SeqCst),
                address: listener.local_addr().unwrap().to_string(),
                mode,
                locks,
                lookups: AtomicUsize::new(0),
                stores: AtomicUsize::new(0),
                by_id: AtomicUsize::new(0),
                invalid: AtomicUsize::new(0),
                faulted: AtomicBool::new(false),
                split: AtomicBool::new(false),
                merged: AtomicBool::new(false),
                primary_leader: AtomicU64::new(1),
                right_leader: AtomicU64::new(1),
                statuses: Mutex::default(),
                scans: Mutex::default(),
                secondaries: Mutex::default(),
                applied: Mutex::default(),
            });
            let rpc = Rpc(state.clone());
            let server = tokio::spawn(async move {
                tonic::transport::Server::builder()
                    .add_service(pdpb::pd_server::PdServer::new(rpc.clone()))
                    .add_service(crate::keyspacepb::keyspace_server::KeyspaceServer::new(
                        rpc.clone(),
                    ))
                    .add_service(tikv_server::TikvServer::new(rpc))
                    .serve_with_incoming(TcpListenerStream::new(listener))
                    .await
                    .unwrap();
            });
            let pd = Pd::connect_keyspace(
                &format!("http://{}", state.address),
                Default::default(),
                codec.id().map(|_| "keyspace1"),
            )
            .await
            .unwrap();
            Self { state, pd, server }
        }
        async fn run(&self) -> Resolution {
            tokio::time::timeout(
                Duration::from_secs(15),
                resolve_counted(self.pd.clone(), 2, 20_000 << 18),
            )
            .await
            .expect("route fixture timed out")
            .expect("routing did not recover")
        }
        fn measurements(&self, kind: &str) -> serde_json::Value {
            serde_json::json!({"kind":kind,"locks":self.state.locks.len(),"get_region":self.state.lookups.load(Ordering::SeqCst),"get_store":self.state.stores.load(Ordering::SeqCst),"get_region_by_id":self.state.by_id.load(Ordering::SeqCst),"status_calls":self.state.statuses.lock().unwrap().len(),"applied_calls":self.state.applied.lock().unwrap().len()})
        }
    }
    #[tokio::test]
    async fn live_page_reuses_primary_routes_without_caching_transaction_ttl() {
        let fixture = Fixture::new(Mode::Live, 200).await;
        let result = fixture.run().await;
        assert_eq!((result.scanned, result.resolved), (200, 0));
        assert!(fixture.state.applied.lock().unwrap().is_empty());
        assert_eq!(fixture.state.statuses.lock().unwrap().len(), 200);
        let measurement = fixture.measurements("live");
        println!("LOCK_ROUTE_RPC {measurement}");
        assert!(
            measurement["get_region"].as_u64().unwrap() <= 2
                && measurement["get_store"].as_u64().unwrap() <= 3,
            "per-lock primary route lookup amplification: {measurement}"
        );
    }
    #[tokio::test]
    async fn committed_page_reuses_scan_routes_after_one_region_cleanup() {
        let fixture = Fixture::new(Mode::Commit, 200).await;
        let result = fixture.run().await;
        assert_eq!((result.scanned, result.resolved), (200, 200));
        assert_eq!(fixture.state.applied.lock().unwrap().len(), 1);
        assert_eq!(fixture.state.statuses.lock().unwrap().len(), 1);
        let measurement = fixture.measurements("committed");
        println!("LOCK_ROUTE_RPC {measurement}");
        assert!(
            measurement["get_region"].as_u64().unwrap() <= 2
                && measurement["get_store"].as_u64().unwrap() <= 3,
            "per-lock cleanup route lookup amplification: {measurement}"
        );
    }
    #[tokio::test]
    async fn primary_leader_error_refreshes_the_route_before_retrying_status() {
        let fixture = Fixture::new(Mode::StatusLeader, 1).await;
        let result = fixture.run().await;
        assert_eq!((result.scanned, result.resolved), (1, 0));
        let requests = fixture.state.statuses.lock().unwrap();
        assert_eq!(requests.len(), 2);
        assert_eq!(
            requests[0].context.as_ref().unwrap().peer.unwrap().store_id,
            1
        );
        assert_eq!(
            requests[1].context.as_ref().unwrap().peer.unwrap().store_id,
            2
        );
        assert!(fixture.state.applied.lock().unwrap().is_empty());
    }
    #[tokio::test]
    async fn split_during_whole_region_cleanup_resolves_both_new_epochs() {
        let fixture = Fixture::new(Mode::ResolveSplit, 2).await;
        let result = fixture.run().await;
        assert_eq!((result.scanned, result.resolved), (2, 2));
        let applied = fixture.state.applied.lock().unwrap();
        assert_eq!(applied.len(), 2);
        assert_eq!(
            applied
                .iter()
                .map(|r| (r.region, r.version))
                .collect::<Vec<_>>(),
            vec![(3, 2), (4, 2)]
        );
        assert!(applied
            .iter()
            .all(|r| r.keys.is_empty() && r.commit == COMMIT));
    }
    #[tokio::test]
    async fn expired_prewrite_page_batches_bounded_explicit_rollbacks() {
        let fixture = Fixture::new(Mode::LiteRollback, 1000).await;
        let result = resolve_scan(fixture.pd.clone(), 2, 20_000 << 18, Some(vec![]))
            .await
            .unwrap();
        assert_eq!((result.scanned, result.resolved), (1000, 1000));
        assert_eq!(fixture.state.statuses.lock().unwrap().len(), 1);
        let applied = fixture.state.applied.lock().unwrap();
        assert_eq!(applied.len(), 1000_usize.div_ceil(MAX_LITE_KEYS));
        assert!(applied
            .iter()
            .all(|r| r.commit == 0 && (1..=MAX_LITE_KEYS).contains(&r.keys.len())));
        assert!(applied.iter().flat_map(|r| &r.keys).eq(fixture
            .state
            .locks
            .iter()
            .map(|l| &l.key)));
    }

    #[tokio::test]
    async fn explicit_batches_follow_new_region_boundaries_on_split() {
        let fixture = Fixture::new(Mode::LiteSplit, 4).await;
        let result = fixture.run().await;
        assert_eq!((result.scanned, result.resolved), (4, 4));
        assert_eq!(fixture.state.statuses.lock().unwrap().len(), 1);
        let applied = fixture.state.applied.lock().unwrap();
        assert_eq!(
            applied
                .iter()
                .map(|r| (r.region, r.version, r.keys.len()))
                .collect::<Vec<_>>(),
            [(3, 2, 1), (4, 2, 3)]
        );
        assert!(applied.iter().flat_map(|r| &r.keys).eq(fixture
            .state
            .locks
            .iter()
            .map(|l| &l.key)));
    }

    #[tokio::test]
    async fn explicit_batches_leave_interleaved_live_locks_untouched() {
        let fixture = Fixture::new(Mode::LiteMixed, 5).await;
        let result = fixture.run().await;
        assert_eq!((result.scanned, result.resolved), (5, 4));
        assert_eq!(fixture.state.statuses.lock().unwrap().len(), 2);
        let applied = fixture.state.applied.lock().unwrap();
        assert_eq!(applied.len(), 2);
        for (batch, start) in applied.iter().zip([0, 3]) {
            assert_eq!(batch.commit, COMMIT);
            assert!(batch
                .keys
                .iter()
                .eq(fixture.state.locks[start..start + 2].iter().map(|l| &l.key)));
        }
    }

    #[test]
    fn lite_batches_stop_at_bytes_and_ineligible_locks() {
        let first = kv::LockInfo {
            key: vec![1],
            ..Default::default()
        };
        let second = kv::LockInfo {
            key: vec![2; MAX_LITE_KEY_BYTES - 1],
            ..Default::default()
        };
        let third = kv::LockInfo {
            key: vec![3],
            ..Default::default()
        };
        let keys = classic_lite_keys(&first, &[second.clone(), third.clone()], b"");
        assert_eq!(keys, [first.key.clone(), second.key]);
        for barrier in [
            kv::LockInfo {
                primary_lock: vec![2],
                ..third.clone()
            },
            kv::LockInfo {
                txn_size: WHOLE_REGION_THRESHOLD,
                ..third.clone()
            },
            kv::LockInfo {
                lock_type: 8,
                ..third.clone()
            },
            kv::LockInfo {
                use_async_commit: true,
                ..third.clone()
            },
            first.clone(),
        ] {
            assert_eq!(
                classic_lite_keys(&first, &[barrier], b""),
                std::slice::from_ref(&first.key)
            );
        }
    }

    #[tokio::test]
    async fn pessimistic_rollback_refreshes_the_failed_leader_and_keeps_for_update_ts() {
        let fixture = Fixture::new(Mode::PessimisticLeader, 1).await;
        let result = fixture.run().await;
        assert_eq!((result.scanned, result.resolved), (1, 1));
        let applied = fixture.state.applied.lock().unwrap();
        assert_eq!(applied.len(), 1);
        assert_eq!(applied[0].store, 2);
        assert_eq!(applied[0].keys, vec![FIRST.to_vec()]);
        assert_eq!(applied[0].commit, 0);
    }
    #[tokio::test]
    async fn async_secondary_epoch_error_refreshes_all_exact_key_resolutions() {
        let fixture = Fixture::new(Mode::AsyncSplit, 1).await;
        let result = fixture.run().await;
        assert_eq!((result.scanned, result.resolved), (1, 1));
        assert_eq!(
            *fixture.state.secondaries.lock().unwrap(),
            vec![FIRST.to_vec(), SECOND.to_vec()]
        );
        let applied = fixture.state.applied.lock().unwrap();
        assert_eq!(applied.len(), 3);
        assert_eq!(
            applied
                .iter()
                .map(|r| (r.region, r.version))
                .collect::<Vec<_>>(),
            vec![(1, 1), (3, 2), (4, 2)]
        );
        assert_eq!(
            applied
                .iter()
                .flat_map(|r| r.keys.clone())
                .collect::<Vec<_>>(),
            vec![PRIMARY.to_vec(), FIRST.to_vec(), SECOND.to_vec()]
        );
    }
    #[tokio::test]
    async fn merged_route_evicts_the_overlapping_cached_neighbor() {
        let fixture = Fixture::new(Mode::AsyncMerge, 1).await;
        let result = fixture.run().await;
        assert_eq!((result.scanned, result.resolved), (1, 1));
        let applied = fixture.state.applied.lock().unwrap();
        assert_eq!(applied.len(), 3);
        assert_eq!(
            applied
                .iter()
                .map(|r| (r.region, r.version))
                .collect::<Vec<_>>(),
            vec![(1, 1), (5, 2), (5, 2)]
        );
        assert!(applied
            .iter()
            .all(|r| r.keys.len() == 1 && r.commit == COMMIT));
    }
    #[tokio::test]
    async fn scan_leader_error_does_not_seed_a_stale_cleanup_route() {
        let fixture = Fixture::new(Mode::ScanLeader, 2).await;
        let result = fixture.run().await;
        assert_eq!((result.scanned, result.resolved), (2, 2));
        assert_eq!(*fixture.state.scans.lock().unwrap(), vec![1, 2]);
        let applied = fixture.state.applied.lock().unwrap();
        assert_eq!(applied.len(), 1);
        assert_eq!(applied[0].store, 2);
    }

    #[tonic::async_trait]
    impl crate::keyspacepb::keyspace_server::Keyspace for Rpc {
        async fn load_keyspace(
            &self,
            request: Request<crate::keyspacepb::LoadKeyspaceRequest>,
        ) -> Result<Response<crate::keyspacepb::LoadKeyspaceResponse>, Status> {
            let request = request.into_inner();
            assert_eq!(request.header.unwrap().cluster_id, self.0.cluster);
            Ok(Response::new(crate::keyspacepb::LoadKeyspaceResponse {
                header: self.0.header(),
                keyspace: Some(crate::keyspacepb::KeyspaceMeta {
                    id: self.0.codec.id().unwrap(),
                    name: request.name,
                    ..Default::default()
                }),
            }))
        }
    }

    #[tokio::test]
    async fn scoped_large_transaction_keeps_cleanup_keys_explicit() {
        let codec = crate::keyspace::Codec::txn(1).unwrap();
        let fixture = Fixture::with_codec(Mode::Commit, 200, codec).await;
        let result = fixture.run().await;
        assert_eq!((result.scanned, result.resolved), (200, 200));
        let applied = fixture.state.applied.lock().unwrap();
        assert_eq!(applied.len(), 200);
        for (i, request) in applied.iter().enumerate() {
            assert_eq!(
                request.keys,
                vec![codec
                    .encode_key(format!("key-{i:04}").as_bytes())
                    .into_owned()]
            );
            assert_eq!(request.commit, COMMIT);
        }
        assert_eq!(fixture.state.statuses.lock().unwrap().len(), 1);
        assert_eq!(fixture.state.lookups.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn scoped_leader_and_split_retries_encode_each_request_once() {
        let codec = crate::keyspace::Codec::txn(256).unwrap();
        for mode in [
            Mode::StatusLeader,
            Mode::ResolveSplit,
            Mode::PessimisticLeader,
            Mode::ScanLeader,
        ] {
            let fixture = Fixture::with_codec(mode, 1, codec).await;
            let result = fixture.run().await;
            assert_eq!(result.scanned, 1);
            let applied = fixture.state.applied.lock().unwrap();
            if mode == Mode::StatusLeader {
                assert_eq!(result.resolved, 0);
                assert!(applied.is_empty());
            } else {
                assert_eq!(result.resolved, 1);
                assert_eq!(applied.len(), 1);
                assert_eq!(applied[0].keys, vec![codec.encode_key(FIRST).into_owned()]);
            }
            assert!(fixture.state.faulted.load(Ordering::SeqCst));
        }
    }

    #[tokio::test]
    async fn scoped_async_recovery_decodes_primary_and_secondary_keys() {
        let codec = crate::keyspace::Codec::txn(0xffffff).unwrap();
        for mode in [Mode::AsyncSplit, Mode::AsyncMerge] {
            let fixture = Fixture::with_codec(mode, 1, codec).await;
            let result = fixture.run().await;
            assert_eq!((result.scanned, result.resolved), (1, 1));
            assert_eq!(
                *fixture.state.secondaries.lock().unwrap(),
                [FIRST, SECOND].map(|key| codec.encode_key(key).into_owned())
            );
            let applied = fixture.state.applied.lock().unwrap();
            assert_eq!(
                applied
                    .iter()
                    .flat_map(|r| r.keys.clone())
                    .collect::<Vec<_>>(),
                [PRIMARY, FIRST, SECOND].map(|key| codec.encode_key(key).into_owned())
            );
            assert!(applied.iter().all(|r| r.commit == COMMIT));
        }
    }

    #[tokio::test]
    async fn scoped_foreign_scan_keys_stop_before_any_transaction_mutation() {
        for corrupt in 1..=3 {
            let fixture =
                Fixture::with_codec(Mode::Commit, 2, crate::keyspace::Codec::txn(1).unwrap()).await;
            fixture.state.corrupt.store(corrupt, Ordering::SeqCst);
            let error = resolve_counted(fixture.pd.clone(), 2, 20_000 << 18)
                .await
                .unwrap_err();
            assert!(
                error
                    .to_string()
                    .contains("key does not belong to the keyspace"),
                "{error:#}"
            );
            assert!(fixture.state.statuses.lock().unwrap().is_empty());
            assert!(fixture.state.applied.lock().unwrap().is_empty());
        }
    }

    #[tokio::test]
    async fn scoped_foreign_status_and_error_keys_cannot_trigger_recovery() {
        for (corrupt, mode) in [
            (4, Mode::AsyncSplit),
            (5, Mode::Commit),
            (6, Mode::PessimisticLeader),
        ] {
            let fixture =
                Fixture::with_codec(mode, 1, crate::keyspace::Codec::txn(1).unwrap()).await;
            fixture.state.corrupt.store(corrupt, Ordering::SeqCst);
            let error = resolve_counted(fixture.pd.clone(), 2, 20_000 << 18)
                .await
                .unwrap_err();
            assert!(
                error
                    .to_string()
                    .contains("key does not belong to the keyspace"),
                "{error:#}"
            );
            assert!(fixture.state.secondaries.lock().unwrap().is_empty());
            assert!(fixture.state.applied.lock().unwrap().is_empty());
        }
    }
}

#[cfg(test)]
mod scoped_native_test {
    use super::*;

    #[tokio::test]
    #[ignore = "requires the genuine owned NextGen stack and independently seeded MVCC locks"]
    async fn native_scoped_lock_resolution() {
        let path = std::env::var("TICDC_TEST_NEXTGEN_LOCK_MANIFEST").unwrap();
        let manifest: serde_json::Value =
            serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
        let endpoint = manifest["PD"].as_str().unwrap();
        let pd = Pd::connect_keyspace(endpoint, Default::default(), Some("keyspace1"))
            .await
            .unwrap();
        let result = resolve_counted(
            pd.clone(),
            manifest["Region"].as_u64().unwrap(),
            manifest["Cutoff"].as_u64().unwrap(),
        )
        .await
        .unwrap();
        assert!(result.scanned >= 1036, "{result:?}");
        assert!(result.resolved >= 1034, "{result:?}");
        println!(
            "NEXTGEN_SCOPED_LOCKS keyspace_id={:?} scanned={} resolved={}",
            pd.codec().id(),
            result.scanned,
            result.resolved
        );
    }
}
