//! Native logpuller lock fences and bounded, cancellable background cleanup.
use super::{resolve_scan, Pd};
use crate::compat::collections::{BTreeMap, BTreeSet};
use std::{
    ops::Bound::{Excluded, Included, Unbounded},
    sync::{Arc, Mutex, OnceLock},
    time::Duration,
};
use tokio::{
    sync::{OwnedSemaphorePermit, Semaphore},
    task::JoinSet,
    time::Instant,
};

const TICK: Duration = Duration::from_secs(2);
const FENCE: Duration = Duration::from_secs(4);
const COOLDOWN: Duration = Duration::from_secs(10);
const MAX_REGIONS: usize = 4096;
type Key = (u64, u64); // Source cluster and physical region; classic keyspace0.

struct Limit {
    permits: Arc<Semaphore>,
    regions: Mutex<BTreeMap<Key, (bool, Instant)>>,
}
impl Default for Limit {
    fn default() -> Self {
        Self {
            permits: Arc::new(Semaphore::new(2)),
            regions: Mutex::default(),
        }
    }
}
struct Running {
    limit: Arc<Limit>,
    key: Key,
    more: bool,
    _permit: OwnedSemaphorePermit,
}
impl Drop for Running {
    fn drop(&mut self) {
        let mut regions = self.limit.regions.lock().unwrap();
        if self.more {
            // A full page yields its permit but stays eligible on the next tick.
            regions.remove(&self.key);
        } else {
            regions.insert(self.key, (false, Instant::now() + COOLDOWN));
        }
    }
}
impl Limit {
    fn take(self: &Arc<Self>, key: Key) -> Option<Running> {
        let permit = self.permits.clone().try_acquire_owned().ok()?;
        let now = Instant::now();
        let mut regions = self.regions.lock().unwrap();
        if regions
            .get(&key)
            .is_some_and(|&(pending, until)| pending || now < until)
        {
            return None;
        }
        if regions.len() >= MAX_REGIONS {
            regions.retain(|_, (pending, until)| *pending || now < *until);
            if regions.len() >= MAX_REGIONS {
                return None;
            }
        }
        regions.insert(key, (true, now));
        Some(Running {
            limit: self.clone(),
            key,
            more: false,
            _permit: permit,
        })
    }
}
pub(crate) struct RegionState<'a> {
    pub id: u64,
    pub request: u64,
    pub resolved: u64,
    pub initialized: bool,
    pub start: &'a [u8],
    pub end: &'a [u8],
}
struct Scope {
    initialized: bool,
    coverage: Vec<(Vec<u8>, Vec<u8>)>,
    resolved: u64,
    updated: Instant,
}
impl Scope {
    fn observe(
        &mut self,
        bounds: &(Vec<u8>, Vec<u8>),
        regions: &[RegionState<'_>],
        now: Instant,
    ) -> Option<u64> {
        let mut covered = bounds.0.as_slice();
        let mut complete = true;
        for region in regions {
            complete &= region.start <= covered;
            covered = covered.max(region.end);
            if !self.initialized && region.initialized {
                self.coverage.push((
                    region.start.max(bounds.0.as_slice()).to_vec(),
                    region.end.min(bounds.1.as_slice()).to_vec(),
                ));
            }
        }
        if !self.initialized {
            self.coverage.sort_unstable();
            let mut merged: Vec<(Vec<u8>, Vec<u8>)> = vec![];
            for (start, end) in std::mem::take(&mut self.coverage) {
                if let Some(last) = merged.last_mut().filter(|last| start <= last.1) {
                    if end > last.1 {
                        last.1 = end;
                    }
                } else {
                    merged.push((start, end));
                }
            }
            self.coverage = merged;
            self.initialized = self.coverage.len() == 1
                && self.coverage[0].0 <= bounds.0
                && self.coverage[0].1 >= bounds.1;
            if self.initialized {
                self.coverage.clear();
            }
        }
        if !complete || covered < bounds.1.as_slice() {
            return None;
        }
        let resolved = regions.iter().map(|r| r.resolved).min()?;
        // A source retry must not roll back a frontier already observed for
        // this subscription, just as native span resolvedTs is monotonic.
        if resolved > self.resolved {
            self.resolved = resolved;
            self.updated = now;
        }
        (self.initialized && now.duration_since(self.updated) >= FENCE).then_some(self.resolved)
    }
}
pub(crate) struct Background {
    checked: Instant,
    scopes: BTreeMap<(Vec<u8>, Vec<u8>), Scope>,
    cursor: u64,
    // Continuations are tied to the subscription request. A Region replaced
    // during split/merge must restart from its new lower bound.
    pages: BTreeMap<u64, (u64, Vec<u8>)>,
    tasks: JoinSet<Option<(u64, u64, Vec<u8>)>>,
}
impl Default for Background {
    fn default() -> Self {
        Self {
            checked: Instant::now(),
            scopes: BTreeMap::new(),
            cursor: 0,
            pages: BTreeMap::new(),
            tasks: JoinSet::new(),
        }
    }
}
fn target(resolved: u64, current: u64) -> Option<u64> {
    let fence = (resolved >> 18)
        .checked_add(FENCE.as_millis() as u64)?
        .checked_mul(1 << 18)?;
    (fence > resolved && current >= fence).then_some(fence)
}
impl Background {
    pub(crate) fn poll<'a>(
        &mut self,
        pd: &Pd,
        spans: &[(Vec<u8>, Vec<u8>)],
        regions: impl Iterator<Item = RegionState<'a>>,
    ) {
        let now = Instant::now();
        if now.duration_since(self.checked) < TICK {
            return;
        }
        self.checked = now;
        while let Some(result) = self.tasks.try_join_next() {
            match result {
                Ok(Some((region, request, key))) => {
                    self.pages.insert(region, (request, key));
                }
                Ok(None) => {}
                Err(error) => log::warn!("background lock resolver task: {error}"),
            }
        }
        let mut regions = regions.collect::<Vec<_>>();
        // Active PD subscription intervals are disjoint. Index them once so
        // unrelated physical table spans do not rescan every Region.
        regions.sort_unstable_by(|a, b| a.start.cmp(b.start));
        let wanted = spans.iter().cloned().collect::<BTreeSet<_>>();
        self.scopes.retain(|bounds, _| wanted.contains(bounds));
        let mut eligible = BTreeMap::new();
        for bounds in wanted {
            let first = regions.partition_point(|r| r.end <= bounds.0.as_slice());
            let last = first + regions[first..].partition_point(|r| r.start < bounds.1.as_slice());
            let selected = &regions[first..last];
            let scope = self.scopes.entry(bounds.clone()).or_insert_with(|| Scope {
                initialized: false,
                coverage: vec![],
                resolved: 0,
                updated: now,
            });
            let Some(resolved) = scope.observe(&bounds, selected, now) else {
                continue;
            };
            let Some(cutoff) = target(resolved, u64::MAX) else {
                continue;
            };
            for region in selected
                .iter()
                .filter(|r| r.initialized && r.resolved < cutoff)
            {
                eligible
                    .entry(region.id)
                    .and_modify(|value: &mut (u64, u64)| value.1 = value.1.min(resolved))
                    .or_insert((region.request, resolved));
            }
        }
        self.pages.retain(|region, (request, _)| {
            eligible.get(region).is_some_and(|(id, _)| id == request)
        });
        static LIMIT: OnceLock<Arc<Limit>> = OnceLock::new();
        let limit = LIMIT.get_or_init(|| Arc::new(Limit::default()));
        // Retain the existing per-cluster concurrency, cooldown and fair cursor.
        for (&region, &(request, resolved)) in eligible
            .range((Excluded(self.cursor), Unbounded))
            .chain(eligible.range((Unbounded, Included(self.cursor))))
        {
            let Some(running) = limit.take((pd.cluster_id, region)) else {
                continue;
            };
            let mut pd = pd.clone();
            self.cursor = region;
            let key = self
                .pages
                .remove(&region)
                .map(|(_, key)| key)
                .unwrap_or_default();
            self.tasks.spawn(async move {
                let mut running = running;
                let result=async {
                    let(physical,logical)=pd.tso().await?;
                    let current=(physical as u64)<<18|logical as u64;
                    if let Some(cutoff)=target(resolved,current) {
                        let counts=resolve_scan(pd,region,cutoff,Some(key)).await?;
                        log::info!("background lock resolution completed region={region} request={request} cutoff={cutoff} scanned={} resolved={}",counts.scanned,counts.resolved);
                        return Ok(counts.next_key.map(|key|(region,request,key)));
                    }
                    Ok::<_,anyhow::Error>(None)
                }.await;
                running.more = matches!(result, Ok(Some(_)));
                result.unwrap_or_else(|error| {
                    log::warn!("background lock resolution retry region={region}: {error:#}");
                    None
                })
            });
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lock_cutoff_keeps_the_native_physical_time_fence() {
        let resolved = (1000 << 18) | 123;
        assert_eq!(target(resolved, 4999 << 18), None);
        assert_eq!(target(resolved, 5000 << 18), Some(5000 << 18));
        assert_eq!(target(resolved, (9000 << 18) | 99), Some(5000 << 18));
    }
    #[tokio::test]
    async fn lock_tasks_deduplicate_clusters_bound_concurrency_and_release_after_abort() {
        let limit = Arc::new(Limit::default());
        let mut page = limit.take((1, 10)).unwrap();
        page.more = true;
        drop(page);
        let first = limit.take((1, 10)).unwrap();
        assert!(limit.take((1, 10)).is_none());
        let second = limit.take((2, 10)).unwrap();
        assert!(limit.take((1, 20)).is_none());
        drop(second);
        let task = tokio::spawn(async move {
            let _first = first;
            std::future::pending::<()>().await;
        });
        task.abort();
        let _ = task.await;
        assert_eq!(limit.permits.available_permits(), 2);
        assert!(limit.take((1, 10)).is_none());
        assert!(limit.take((1, 20)).is_some());
    }
}

#[cfg(test)]
mod scope_test {
    use super::*;
    use crate::{codec, kvrpcpb as kv, metapb, pdpb, tikvpb::tikv_server};
    use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
    use tokio_stream::wrappers::{ReceiverStream, TcpListenerStream};
    use tonic::{Request, Response, Status};

    type Bounds = (Vec<u8>, Vec<u8>);

    struct State {
        cluster: u64,
        address: String,
        regions: Mutex<BTreeMap<u64, Bounds>>,
        tso: AtomicUsize,
        scans: Mutex<Vec<(u64, u64)>>,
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
    }
    #[tonic::async_trait]
    impl pdpb::pd_server::Pd for Rpc {
        type TsoStream = ReceiverStream<Result<pdpb::TsoResponse, Status>>;
        async fn tso(
            &self,
            r: Request<tonic::Streaming<pdpb::TsoRequest>>,
        ) -> Result<Response<Self::TsoStream>, Status> {
            let r = r.into_inner().message().await?.unwrap();
            assert_eq!(r.header.unwrap().cluster_id, self.0.cluster);
            self.0.tso.fetch_add(1, Ordering::SeqCst);
            let (tx, rx) = tokio::sync::mpsc::channel(1);
            tx.send(Ok(pdpb::TsoResponse {
                header: self.header(),
                count: 1,
                timestamp: Some(pdpb::Timestamp {
                    physical: 20_000,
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
            Err(Status::unimplemented("unused"))
        }
        async fn get_region_by_id(
            &self,
            r: Request<pdpb::GetRegionByIdRequest>,
        ) -> Result<Response<pdpb::GetRegionResponse>, Status> {
            let id = r.into_inner().region_id;
            let (start, end) = self.0.regions.lock().unwrap()[&id].clone();
            Ok(Response::new(pdpb::GetRegionResponse {
                header: self.header(),
                region: Some(metapb::Region {
                    peers: Vec::new(),
                    id,
                    start_key: start,
                    end_key: end,
                    region_epoch: Some(metapb::RegionEpoch {
                        version: 1,
                        conf_ver: 1,
                    }),
                }),
                leader: Some(metapb::Peer {
                    id: id * 10,
                    store_id: 1,
                }),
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
            r: Request<kv::ScanLockRequest>,
        ) -> Result<Response<kv::ScanLockResponse>, Status> {
            let r = r.into_inner();
            let context = r.context.unwrap();
            assert_eq!(context.peer.unwrap().store_id, 1);
            let bounds = self.0.regions.lock().unwrap()[&context.region_id].clone();
            assert_eq!(codec::comparable(&r.start_key), bounds.0);
            assert_eq!(codec::comparable(&r.end_key), bounds.1);
            self.0
                .scans
                .lock()
                .unwrap()
                .push((context.region_id, r.max_version));
            Ok(Response::new(kv::ScanLockResponse::default()))
        }
        async fn kv_check_txn_status(
            &self,
            _: Request<kv::CheckTxnStatusRequest>,
        ) -> Result<Response<kv::CheckTxnStatusResponse>, Status> {
            Err(Status::unimplemented("no locks in fixture"))
        }
        async fn kv_check_secondary_locks(
            &self,
            _: Request<kv::CheckSecondaryLocksRequest>,
        ) -> Result<Response<kv::CheckSecondaryLocksResponse>, Status> {
            Err(Status::unimplemented("no locks in fixture"))
        }
        async fn kv_resolve_lock(
            &self,
            _: Request<kv::ResolveLockRequest>,
        ) -> Result<Response<kv::ResolveLockResponse>, Status> {
            Err(Status::unimplemented("no locks in fixture"))
        }
        async fn kv_pessimistic_rollback(
            &self,
            _: Request<kv::PessimisticRollbackRequest>,
        ) -> Result<Response<kv::PessimisticRollbackResponse>, Status> {
            Err(Status::unimplemented("no locks in fixture"))
        }
    }
    #[derive(Clone)]
    struct Item {
        id: u64,
        start: Vec<u8>,
        end: Vec<u8>,
        resolved: u64,
        initialized: bool,
    }
    fn item(id: u64, start: &[u8], end: &[u8], physical: u64, initialized: bool) -> Item {
        Item {
            id,
            start: codec::comparable(start),
            end: codec::comparable(end),
            resolved: physical << 18,
            initialized,
        }
    }
    fn span(start: &[u8], end: &[u8]) -> (Vec<u8>, Vec<u8>) {
        (codec::comparable(start), codec::comparable(end))
    }
    struct Fixture {
        state: Arc<State>,
        pd: Pd,
        background: Background,
        spans: Vec<(Vec<u8>, Vec<u8>)>,
        items: Vec<Item>,
        server: tokio::task::JoinHandle<()>,
        _serial: tokio::sync::OwnedMutexGuard<()>,
    }
    impl Drop for Fixture {
        fn drop(&mut self) {
            self.server.abort();
        }
    }
    impl Fixture {
        async fn new(spans: Vec<(Vec<u8>, Vec<u8>)>, items: Vec<Item>) -> Self {
            static SERIAL: OnceLock<Arc<tokio::sync::Mutex<()>>> = OnceLock::new();
            static CLUSTER: AtomicU64 = AtomicU64::new(0x51520000);
            let serial = SERIAL
                .get_or_init(|| Arc::new(tokio::sync::Mutex::new(())))
                .clone()
                .lock_owned()
                .await;
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let state = Arc::new(State {
                cluster: CLUSTER.fetch_add(1, Ordering::SeqCst),
                address: listener.local_addr().unwrap().to_string(),
                regions: Mutex::new(BTreeMap::new()),
                tso: AtomicUsize::new(0),
                scans: Mutex::new(vec![]),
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
            let mut background = Background::default();
            background.checked -= TICK;
            Self {
                state,
                pd,
                background,
                spans,
                items,
                server,
                _serial: serial,
            }
        }
        async fn poll(&mut self) {
            *self.state.regions.lock().unwrap() = self
                .items
                .iter()
                .map(|r| (r.id, (r.start.clone(), r.end.clone())))
                .collect();
            self.background.poll(
                &self.pd,
                &self.spans,
                self.items.iter().map(|r| RegionState {
                    id: r.id,
                    request: r.id * 100,
                    resolved: r.resolved,
                    initialized: r.initialized,
                    start: &r.start,
                    end: &r.end,
                }),
            );
            tokio::time::timeout(Duration::from_secs(5), async {
                while let Some(result) = self.background.tasks.join_next().await {
                    result.unwrap();
                }
            })
            .await
            .expect("bounded cleanup fixture stalled");
        }
        fn assert_scans(&self, name: &str, expected: &[(u64, u64)]) {
            let mut actual = self.state.scans.lock().unwrap().clone();
            actual.sort_unstable();
            let expected = expected
                .iter()
                .map(|&(id, ms)| (id, ms << 18))
                .collect::<Vec<_>>();
            println!(
                "SPAN_LOCK_RPC {}",
                serde_json::json!({"case":name,"scans":actual,"tso_calls":self.state.tso.load(Ordering::SeqCst)})
            );
            assert_eq!(actual, expected, "logical span cleanup boundary: {name}");
            assert_eq!(
                self.state.tso.load(Ordering::SeqCst),
                expected.len(),
                "unnecessary regional oracle query: {name}"
            );
        }
    }
    async fn stale() {
        tokio::time::sleep(FENCE + Duration::from_millis(25)).await;
    }

    #[tokio::test]
    async fn initialization_waits_for_the_whole_logical_span() {
        let mut f = Fixture::new(
            vec![span(b"a", b"z")],
            vec![
                item(1, b"a", b"m", 1000, true),
                item(2, b"m", b"z", 1000, false),
            ],
        )
        .await;
        f.poll().await;
        stale().await;
        f.poll().await;
        f.assert_scans("partly-initialized", &[]);
    }
    #[tokio::test]
    async fn one_span_uses_its_lowest_resolved_and_skips_fast_regions() {
        let mut f = Fixture::new(
            vec![span(b"a", b"z")],
            vec![
                item(1, b"a", b"m", 1000, true),
                item(2, b"m", b"z", 9000, true),
            ],
        )
        .await;
        f.poll().await;
        stale().await;
        f.poll().await;
        f.assert_scans("span-minimum", &[(1, 5000)]);
    }
    #[tokio::test]
    async fn span_progress_restarts_the_stall_wait_for_all_its_regions() {
        let mut f = Fixture::new(
            vec![span(b"a", b"z")],
            vec![
                item(1, b"a", b"m", 1000, true),
                item(2, b"m", b"z", 3000, true),
            ],
        )
        .await;
        f.poll().await;
        stale().await;
        f.items[0].resolved = 2000 << 18;
        f.poll().await;
        f.assert_scans("progressing-span", &[]);
    }
    #[tokio::test]
    async fn initialized_span_history_survives_a_split_with_new_uninitialized_children() {
        let mut f = Fixture::new(
            vec![span(b"a", b"z")],
            vec![
                item(1, b"a", b"g", 1000, true),
                item(4, b"g", b"m", 1000, true),
                item(2, b"m", b"z", 9000, true),
            ],
        )
        .await;
        f.poll().await;
        stale().await;
        f.items[0] = item(3, b"a", b"g", 1000, false);
        f.poll().await;
        f.assert_scans("initialized-before-split", &[(4, 5000)]);
    }
    #[tokio::test]
    async fn distinct_logical_spans_keep_independent_frontiers() {
        let mut f = Fixture::new(
            vec![span(b"a", b"m"), span(b"m", b"z")],
            vec![
                item(1, b"a", b"m", 1000, true),
                item(2, b"m", b"z", 9000, true),
            ],
        )
        .await;
        f.poll().await;
        stale().await;
        f.poll().await;
        f.assert_scans("independent-spans", &[(1, 5000), (2, 13000)]);
    }
    #[tokio::test]
    async fn initialized_coverage_survives_splits_before_the_last_range_finishes() {
        let mut f = Fixture::new(
            vec![span(b"a", b"z")],
            vec![
                item(1, b"a", b"m", 1000, true),
                item(2, b"m", b"z", 1000, false),
            ],
        )
        .await;
        f.poll().await;
        tokio::time::sleep(TICK + Duration::from_millis(25)).await;
        f.items = vec![
            item(3, b"a", b"h", 1000, false),
            item(4, b"h", b"m", 1000, false),
            item(2, b"m", b"z", 1000, true),
        ];
        f.poll().await;
        tokio::time::sleep(TICK + Duration::from_millis(25)).await;
        f.poll().await;
        f.assert_scans("coverage-before-split", &[(2, 5000)]);
    }
}
