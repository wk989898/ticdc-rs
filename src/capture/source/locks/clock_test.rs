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
        _: Request<kv::ScanLockRequest>,
    ) -> Result<Response<kv::ScanLockResponse>, Status> {
        Ok(Response::new(kv::ScanLockResponse {
            locks: self.0.locks.clone(),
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
