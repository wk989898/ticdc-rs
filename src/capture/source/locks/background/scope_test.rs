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
