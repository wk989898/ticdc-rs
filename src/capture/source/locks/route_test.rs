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
            2 => locks.last_mut().unwrap().primary_lock = foreign.encode_key(PRIMARY).into_owned(),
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
    let result = resolve_region(fixture.pd.clone(), 2, 20_000 << 18, true)
        .await
        .unwrap();
    assert_eq!((result.scanned, result.resolved), (1000, 1000));
    assert_eq!(fixture.state.statuses.lock().unwrap().len(), 1);
    let applied = fixture.state.applied.lock().unwrap();
    assert_eq!(applied.len(), 1000_usize.div_ceil(MAX_LITE_KEYS));
    assert!(applied
        .iter()
        .all(|r| r.commit == 0 && (1..=MAX_LITE_KEYS).contains(&r.keys.len())));
    assert!(applied
        .iter()
        .flat_map(|r| &r.keys)
        .eq(fixture.state.locks.iter().map(|l| &l.key)));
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
    assert!(applied
        .iter()
        .flat_map(|r| &r.keys)
        .eq(fixture.state.locks.iter().map(|l| &l.key)));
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
            [first.key.clone()]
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
        let fixture = Fixture::with_codec(mode, 1, crate::keyspace::Codec::txn(1).unwrap()).await;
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
