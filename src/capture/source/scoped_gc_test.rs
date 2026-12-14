use super::*;
use std::sync::{
    atomic::{AtomicU64, AtomicU8, Ordering},
    Mutex,
};
use tokio_stream::wrappers::{ReceiverStream, TcpListenerStream};
use tonic::codegen::{http, Body, BoxFuture, Service, StdError};
use tonic::{Request, Response, Status};

type Points = BTreeMap<(Option<u32>, String), (i64, u64)>;
type Calls = Vec<(String, Option<u32>, i64, u64)>;
struct State {
    cluster: u64,
    address: String,
    points: Mutex<Points>,
    calls: Mutex<Calls>,
    bad: AtomicU8,
    floor_offset: AtomicU64,
    config: Mutex<std::collections::HashMap<String, String>>,
    etcd: Mutex<BTreeMap<Vec<u8>, Vec<u8>>>,
    etcd_calls: Mutex<Vec<Vec<u8>>>,
    metadata_key_override: Mutex<Option<Vec<u8>>>,
}
impl State {
    fn header(&self) -> Option<pdpb::ResponseHeader> {
        Some(pdpb::ResponseHeader {
            cluster_id: self.cluster,
            error: None,
        })
    }
    fn verify<T>(&self, request: &Request<T>) {
        assert_eq!(
            request
                .metadata()
                .get("pd-forwarded-host")
                .unwrap()
                .to_str()
                .unwrap(),
            format!("http://{}", self.address)
        );
    }
    fn id(scope: Option<pdpb::KeyspaceScope>) -> u32 {
        match scope.unwrap().keyspace.unwrap() {
            pdpb::keyspace_scope::Keyspace::KeyspaceId(id) => id,
        }
    }
    fn floor(id: u32) -> u64 {
        match id {
            0 => 60,
            1 => 80,
            _ => 70,
        }
    }
    fn state(
        &self,
        request: Request<pdpb::GetGcStateRequest>,
    ) -> Result<Response<pdpb::GetGcStateResponse>, Box<Status>> {
        self.verify(&request);
        let r = request.into_inner();
        assert_eq!(r.header.unwrap().cluster_id, self.cluster);
        let id = Self::id(r.keyspace_scope);
        let id = if self.bad.load(Ordering::SeqCst) == 4 {
            u32::MAX
        } else {
            id
        };
        self.calls
            .lock()
            .unwrap()
            .push(("state".into(), Some(id), 0, 0));
        let bad = self.bad.load(Ordering::SeqCst);
        match bad {
            5 => return Err(Box::new(Status::unimplemented("owned old PD fixture"))),
            6 => return Err(Box::new(Status::unavailable("owned temporary outage"))),
            7 => {
                return Err(Box::new(Status::permission_denied(
                    "owned permission failure",
                )))
            }
            _ => {}
        }
        let mut header = self.header();
        if bad == 3 {
            header.as_mut().unwrap().cluster_id += 1;
        }
        Ok(Response::new(pdpb::GetGcStateResponse {
            header,
            gc_state: (bad != 2).then(|| pdpb::GcState {
                keyspace_scope: gc::scope(if bad == 1 { id ^ 1 } else { id }),
                is_keyspace_level_gc: bad != 4,
                txn_safe_point: Self::floor(id) + self.floor_offset.load(Ordering::SeqCst),
                gc_safe_point: 0,
                gc_barriers: if r.exclude_gc_barriers {
                    vec![]
                } else {
                    self.points
                        .lock()
                        .unwrap()
                        .iter()
                        .filter(|((scope, _), _)| *scope == Some(id))
                        .map(|((_, service), (ttl, point))| pdpb::GcBarrierInfo {
                            barrier_id: service.clone(),
                            barrier_ts: *point,
                            ttl_seconds: *ttl,
                        })
                        .collect()
                },
            }),
        }))
    }
    fn set(
        &self,
        request: Request<pdpb::SetGcBarrierRequest>,
    ) -> Result<Response<pdpb::SetGcBarrierResponse>, Box<Status>> {
        self.verify(&request);
        let r = request.into_inner();
        assert_eq!(r.header.unwrap().cluster_id, self.cluster);
        let id = Self::id(r.keyspace_scope);
        let id = if self.bad.load(Ordering::SeqCst) == 4 {
            u32::MAX
        } else {
            id
        };
        self.calls
            .lock()
            .unwrap()
            .push(("set".into(), Some(id), r.ttl_seconds, r.barrier_ts));
        if r.barrier_ts < Self::floor(id) {
            return Err(Box::new(Status::failed_precondition(
                "barrier behind txn safepoint",
            )));
        }
        self.points.lock().unwrap().insert(
            (Some(id), r.barrier_id.clone()),
            (r.ttl_seconds, r.barrier_ts),
        );
        Ok(Response::new(pdpb::SetGcBarrierResponse {
            header: self.header(),
            new_barrier_info: Some(pdpb::GcBarrierInfo {
                barrier_id: r.barrier_id,
                barrier_ts: r.barrier_ts,
                ttl_seconds: r.ttl_seconds,
            }),
        }))
    }
    fn delete(
        &self,
        request: Request<pdpb::DeleteGcBarrierRequest>,
    ) -> Result<Response<pdpb::DeleteGcBarrierResponse>, Box<Status>> {
        self.verify(&request);
        let r = request.into_inner();
        assert_eq!(r.header.unwrap().cluster_id, self.cluster);
        let id = Self::id(r.keyspace_scope);
        let id = if self.bad.load(Ordering::SeqCst) == 4 {
            u32::MAX
        } else {
            id
        };
        self.calls
            .lock()
            .unwrap()
            .push(("delete".into(), Some(id), 0, 0));
        let deleted = self
            .points
            .lock()
            .unwrap()
            .remove(&(Some(id), r.barrier_id.clone()));
        Ok(Response::new(pdpb::DeleteGcBarrierResponse {
            header: self.header(),
            deleted_barrier_info: deleted.map(|(ttl, point)| pdpb::GcBarrierInfo {
                barrier_id: r.barrier_id,
                barrier_ts: point,
                ttl_seconds: ttl,
            }),
        }))
    }
    fn legacy(
        &self,
        request: Request<pdpb::UpdateServiceSafePointV2Request>,
    ) -> Result<Response<pdpb::UpdateServiceSafePointV2Response>, Box<Status>> {
        self.verify(&request);
        let r = request.into_inner();
        assert_eq!(r.header.unwrap().cluster_id, self.cluster);
        let pdpb::update_service_safe_point_v2_request::Keyspace::KeyspaceId(id) =
            r.keyspace.unwrap();
        let id = if self.bad.load(Ordering::SeqCst) == 4 {
            u32::MAX
        } else {
            id
        };
        let service = String::from_utf8(r.service_id.clone()).unwrap();
        self.calls
            .lock()
            .unwrap()
            .push(("legacy".into(), Some(id), r.ttl, r.safe_point));
        if r.ttl <= 0 {
            self.points.lock().unwrap().remove(&(Some(id), service));
        } else if r.safe_point >= Self::floor(id) {
            self.points
                .lock()
                .unwrap()
                .insert((Some(id), service), (r.ttl, r.safe_point));
        }
        Ok(Response::new(pdpb::UpdateServiceSafePointV2Response {
            header: self.header(),
            service_id: r.service_id,
            ttl: r.ttl,
            min_safe_point: Self::floor(id),
        }))
    }
}
#[derive(Clone)]
struct Rpc(Arc<State>);
#[tonic::async_trait]
impl pdpb::pd_server::Pd for Rpc {
    type TsoStream = ReceiverStream<Result<pdpb::TsoResponse, Status>>;
    async fn tso(
        &self,
        _: Request<tonic::Streaming<pdpb::TsoRequest>>,
    ) -> Result<Response<Self::TsoStream>, Status> {
        Err(Status::unimplemented("unused"))
    }
    async fn get_members(
        &self,
        _: Request<pdpb::GetMembersRequest>,
    ) -> Result<Response<pdpb::GetMembersResponse>, Status> {
        Ok(Response::new(pdpb::GetMembersResponse {
            members: vec![pdpb::Member {
                client_urls: vec![format!("http://{}", self.0.address)],
            }],
            header: self.0.header(),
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
        _: Request<pdpb::GetRegionByIdRequest>,
    ) -> Result<Response<pdpb::GetRegionResponse>, Status> {
        Err(Status::unimplemented("unused"))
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
        Err(Status::unimplemented("unused"))
    }
    async fn get_gc_safe_point(
        &self,
        _: Request<pdpb::GetGcSafePointRequest>,
    ) -> Result<Response<pdpb::GetGcSafePointResponse>, Status> {
        self.0
            .calls
            .lock()
            .unwrap()
            .push(("classic-read".into(), None, 0, 0));
        Ok(Response::new(pdpb::GetGcSafePointResponse {
            header: self.0.header(),
            safe_point: 0,
        }))
    }
    async fn update_service_gc_safe_point(
        &self,
        request: Request<pdpb::UpdateServiceGcSafePointRequest>,
    ) -> Result<Response<pdpb::UpdateServiceGcSafePointResponse>, Status> {
        let r = request.into_inner();
        let service = String::from_utf8(r.service_id.clone()).unwrap();
        self.0
            .calls
            .lock()
            .unwrap()
            .push(("classic-write".into(), None, r.ttl, r.safe_point));
        if r.ttl == 0 {
            self.0.points.lock().unwrap().remove(&(None, service));
        } else {
            self.0
                .points
                .lock()
                .unwrap()
                .insert((None, service), (r.ttl, r.safe_point));
        }
        Ok(Response::new(pdpb::UpdateServiceGcSafePointResponse {
            header: self.0.header(),
            service_id: r.service_id,
            ttl: r.ttl,
            min_safe_point: 0,
        }))
    }
}
#[tonic::async_trait]
impl crate::keyspacepb::keyspace_server::Keyspace for Rpc {
    async fn load_keyspace(
        &self,
        r: Request<crate::keyspacepb::LoadKeyspaceRequest>,
    ) -> Result<Response<crate::keyspacepb::LoadKeyspaceResponse>, Status> {
        let name = r.into_inner().name;
        let id = match name.as_str() {
            "zero" => 0,
            "keyspace1" => 1,
            "SYSTEM" => 0xfffffe,
            "unavailable" => return Err(Status::unavailable("owned keyspace transport outage")),
            _ => {
                return Ok(Response::new(crate::keyspacepb::LoadKeyspaceResponse {
                    header: Some(pdpb::ResponseHeader {
                        cluster_id: self.0.cluster,
                        error: Some(pdpb::Error {
                            r#type: 9,
                            message: "keyspace not found".into(),
                        }),
                    }),
                    keyspace: None,
                }))
            }
        };
        Ok(Response::new(crate::keyspacepb::LoadKeyspaceResponse {
            header: self.0.header(),
            keyspace: Some(crate::keyspacepb::KeyspaceMeta {
                id,
                name,
                config: self.0.config.lock().unwrap().clone(),
                ..Default::default()
            }),
        }))
    }
}
macro_rules! handler {
    ($name:ident,$request:ident,$response:ident,$method:ident) => {
        struct $name(Arc<State>);
        impl tonic::server::UnaryService<pdpb::$request> for $name {
            type Response = pdpb::$response;
            type Future = BoxFuture<Response<Self::Response>, Status>;
            fn call(&mut self, r: Request<pdpb::$request>) -> Self::Future {
                let state = self.0.clone();
                Box::pin(async move { state.$method(r).map_err(|error| *error) })
            }
        }
    };
}
handler!(Read, GetGcStateRequest, GetGcStateResponse, state);
handler!(Set, SetGcBarrierRequest, SetGcBarrierResponse, set);
handler!(
    Delete,
    DeleteGcBarrierRequest,
    DeleteGcBarrierResponse,
    delete
);
handler!(
    Legacy,
    UpdateServiceSafePointV2Request,
    UpdateServiceSafePointV2Response,
    legacy
);
#[derive(Clone)]
struct Routed {
    old: pdpb::pd_server::PdServer<Rpc>,
    state: Arc<State>,
}
impl tonic::server::NamedService for Routed {
    const NAME: &'static str = "pdpb.PD";
}
impl<B> Service<http::Request<B>> for Routed
where
    B: Body + Send + 'static,
    B::Error: Into<StdError> + Send + 'static,
{
    type Response = http::Response<tonic::body::BoxBody>;
    type Error = std::convert::Infallible;
    type Future = BoxFuture<Self::Response, Self::Error>;
    fn poll_ready(
        &mut self,
        _: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Result<(), Self::Error>> {
        std::task::Poll::Ready(Ok(()))
    }
    fn call(&mut self, request: http::Request<B>) -> Self::Future {
        macro_rules! invoke {
            ($handler:ident) => {{
                let state = self.state.clone();
                Box::pin(async move {
                    let mut grpc = tonic::server::Grpc::new(tonic::codec::ProstCodec::default());
                    Ok(grpc.unary($handler(state), request).await)
                })
            }};
        }
        match request.uri().path() {
            "/pdpb.PD/GetGCState" => invoke!(Read),
            "/pdpb.PD/SetGCBarrier" => invoke!(Set),
            "/pdpb.PD/DeleteGCBarrier" => invoke!(Delete),
            "/pdpb.PD/UpdateServiceSafePointV2" => invoke!(Legacy),
            _ => self.old.call(request),
        }
    }
}
pub(crate) struct Fixture {
    state: Arc<State>,
    server: tokio::task::JoinHandle<()>,
}
impl Drop for Fixture {
    fn drop(&mut self) {
        self.server.abort();
    }
}
impl Fixture {
    pub(crate) fn put_metadata(&self, key: &[u8], value: &[u8]) {
        self.state
            .etcd
            .lock()
            .unwrap()
            .insert(key.to_vec(), value.to_vec());
    }
    pub(crate) fn metadata_requests(&self) -> Vec<Vec<u8>> {
        self.state.etcd_calls.lock().unwrap().clone()
    }
    pub(crate) fn override_metadata_key(&self, key: Option<Vec<u8>>) {
        *self.state.metadata_key_override.lock().unwrap() = key;
    }

    pub(crate) fn url(&self) -> String {
        format!("http://{}", self.state.address)
    }
    pub(crate) fn protected_points(&self) -> Vec<(Option<u32>, String, u64)> {
        self.state
            .points
            .lock()
            .unwrap()
            .iter()
            .map(|((scope, service), (_, point))| (*scope, service.clone(), *point))
            .collect()
    }

    pub(crate) async fn new() -> Self {
        static CLUSTER: AtomicU64 = AtomicU64::new(0x20500000);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let state = Arc::new(State {
            cluster: CLUSTER.fetch_add(1, Ordering::SeqCst),
            address: listener.local_addr().unwrap().to_string(),
            points: Mutex::default(),
            calls: Mutex::default(),
            bad: AtomicU8::new(0),
            floor_offset: AtomicU64::new(0),
            config: Mutex::default(),
            etcd: Mutex::default(),
            etcd_calls: Mutex::default(),
            metadata_key_override: Mutex::default(),
        });
        let rpc = Rpc(state.clone());
        let routed = Routed {
            old: pdpb::pd_server::PdServer::new(rpc.clone()),
            state: state.clone(),
        };
        let server = tokio::spawn(async move {
            tonic::transport::Server::builder()
                .add_service(routed)
                .add_service(crate::etcdserverpb::kv_server::KvServer::new(rpc.clone()))
                .add_service(crate::keyspacepb::keyspace_server::KeyspaceServer::new(rpc))
                .serve_with_incoming(TcpListenerStream::new(listener))
                .await
                .unwrap()
        });
        Self { state, server }
    }
    async fn pd(&self, name: &str, legacy: bool) -> Pd {
        Pd::connect_scoped(
            &format!("http://{}", self.state.address),
            Default::default(),
            Some(name),
            legacy,
        )
        .await
        .unwrap()
    }
}

#[tokio::test]
async fn scoped_gc_protect_and_release_never_touch_the_classic_scope() {
    let fixture = Fixture::new().await;
    for legacy in [false, true] {
        for (name, id) in [("zero", 0), ("keyspace1", 1), ("SYSTEM", 0xfffffe)] {
            let mut pd = fixture.pd(name, legacy).await;
            pd.protect("same", 100).await.unwrap();
            assert_eq!(
                fixture
                    .state
                    .points
                    .lock()
                    .unwrap()
                    .get(&(Some(id), format!("ticdc-rs:keyspace:{id}:same")))
                    .copied(),
                Some((3600, 99))
            );
            assert_eq!(pd.safe_point().await.unwrap(), State::floor(id));
            pd.release("same").await.unwrap();
            assert!(!fixture
                .state
                .points
                .lock()
                .unwrap()
                .contains_key(&(Some(id), format!("ticdc-rs:keyspace:{id}:same"))));
        }
    }
    let calls = fixture.state.calls.lock().unwrap();
    assert!(calls.iter().all(|(_, id, _, _)| id.is_some()));
    assert!(calls
        .iter()
        .any(|(method, _, ttl, _)| method == "legacy" && *ttl == -1));
    assert!(calls
        .iter()
        .filter(|(method, _, ttl, _)| method == "legacy" && *ttl == 1)
        .all(|(_, _, _, point)| *point == 0));
}

#[tokio::test]
async fn scoped_gc_txn_floor_rejects_admission_and_runtime_even_before_physical_gc() {
    let fixture = Fixture::new().await;
    for legacy in [false, true] {
        for runtime in [false, true] {
            let pd = fixture.pd("keyspace1", legacy).await;
            let mut pd = if runtime { pd.for_runtime() } else { pd };
            let error = pd
                .protect("expired", 80)
                .await
                .expect_err("txn floor must reject the stale checkpoint while physical GC is zero");
            if runtime {
                assert!(error.is::<crate::catalog::SnapshotLostByGc>(), "{error:#}");
            } else {
                assert!(error.is::<BeforeGc>(), "{error:#}");
            }
        }
    }
}

#[tokio::test]
async fn scoped_gc_missing_foreign_and_wrong_cluster_states_fail_closed() {
    let fixture = Fixture::new().await;
    for bad in [1, 2, 3] {
        fixture.state.bad.store(bad, Ordering::SeqCst);
        let mut pd = fixture.pd("keyspace1", false).await;
        let error = pd
            .safe_point()
            .await
            .expect_err("invalid GC state must never become a zero floor");
        assert!(
            error.to_string().contains(match bad {
                1 => "another keyspace",
                2 => "missing PD GC state",
                _ => "cluster mismatch",
            }),
            "{error:#}"
        );
        assert!(fixture.state.points.lock().unwrap().is_empty());
    }
}

#[tokio::test]
async fn scoped_gc_shared_pd_scope_keeps_lease_identities_separate() {
    // A PD reply can explicitly normalize a non-independent keyspace to the
    // shared NullKeyspace. Lease IDs must remain scoped even in that case.
    let fixture = Fixture::new().await;
    fixture.state.bad.store(4, Ordering::SeqCst);
    let mut a = fixture.pd("keyspace1", false).await;
    let mut b = fixture.pd("SYSTEM", false).await;
    a.protect("same", 100).await.unwrap();
    b.protect("same", 100).await.unwrap();
    {
        let points = fixture.state.points.lock().unwrap();
        assert_eq!(points.len(), 2);
        assert!(points.keys().all(|(scope, _)| *scope == Some(u32::MAX)));
    }
    a.release("same").await.unwrap();
    assert_eq!(fixture.state.points.lock().unwrap().len(), 1);
    assert!(fixture
        .state
        .points
        .lock()
        .unwrap()
        .contains_key(&(Some(u32::MAX), "ticdc-rs:keyspace:16777214:same".into())));
    b.release("same").await.unwrap();
    assert!(fixture.state.points.lock().unwrap().is_empty());
}

#[tokio::test]
async fn scoped_gc_checkpoint_one_after_txn_floor_is_valid() {
    let fixture = Fixture::new().await;
    for legacy in [false, true] {
        let mut pd = fixture.pd("keyspace1", legacy).await;
        pd.protect("edge", State::floor(1) + 1).await.unwrap();
        assert_eq!(
            fixture
                .state
                .points
                .lock()
                .unwrap()
                .get(&(Some(1), "ticdc-rs:keyspace:1:edge".into()))
                .map(|(_, point)| *point),
            Some(State::floor(1))
        );
        pd.release("edge").await.unwrap();
    }
}

#[tokio::test]
#[ignore = "requires the genuine owned NextGen PD/CSE/TiDB stack"]
async fn native_scoped_gc_barriers_legacy_and_aggregate_ownership() {
    let result=tokio::time::timeout(Duration::from_secs(60),async {
        let endpoint=std::env::var("TICDC_TEST_NEXTGEN_PD").unwrap();
        let mut user=Pd::connect_scoped(&endpoint,Default::default(),Some("keyspace1"),false).await.unwrap();
        let mut system=Pd::connect_scoped(&endpoint,Default::default(),Some("SYSTEM"),false).await.unwrap();
        let now=user.tso().await.unwrap();let checkpoint=(now.0 as u64)<<18|now.1 as u64;
        let tag=format!("native-gc-x205-{}",uuid::Uuid::new_v4());
        let mut cases=0;
        for legacy in [false,true] {
            user.gc_legacy=legacy;system.gc_legacy=legacy;
            user.protect(&tag,checkpoint).await.unwrap();system.protect(&tag,checkpoint).await.unwrap();
            let user_id=user.codec().id().unwrap();let system_id=system.codec().id().unwrap();
            let user_service=format!("ticdc-rs:keyspace:{user_id}:{tag}");let system_service=format!("ticdc-rs:keyspace:{system_id}:{tag}");
            let us=user.gc_client.state(user.cluster_id,user_id,true).await.unwrap();let ss=system.gc_client.state(system.cluster_id,system_id,true).await.unwrap();
            assert!(us.txn_safe_point>us.gc_safe_point&&ss.txn_safe_point>ss.gc_safe_point);
            assert_eq!(user.safe_point().await.unwrap(),us.txn_safe_point);assert_eq!(system.safe_point().await.unwrap(),ss.txn_safe_point);
            assert!(us.gc_barriers.iter().any(|b|b.barrier_id==user_service&&b.barrier_ts==checkpoint-1));assert!(ss.gc_barriers.iter().any(|b|b.barrier_id==system_service&&b.barrier_ts==checkpoint-1));
            user.release(&tag).await.unwrap();let ss=system.gc_client.state(system.cluster_id,system_id,true).await.unwrap();assert!(ss.gc_barriers.iter().any(|b|b.barrier_id==system_service));
            let us=user.gc_client.state(user.cluster_id,user_id,true).await.unwrap();assert!(!us.gc_barriers.iter().any(|b|b.barrier_id==user_service));
            system.release(&tag).await.unwrap();
            for runtime in [false,true] {
                let mut old=if runtime{user.clone().for_runtime()}else{user.clone()};
                let error=old.protect(&format!("{tag}-old"),us.txn_safe_point).await.expect_err("transaction floor protects snapshots before physical GC");
                if runtime{assert!(error.is::<crate::catalog::SnapshotLostByGc>(),"{error:#}");}else{assert!(error.is::<BeforeGc>(),"{error:#}");}
                old.release(&format!("{tag}-old")).await.unwrap();
            }
            cases+=1;
        }
        user.gc_legacy=false;system.gc_legacy=false;
        let (failed,_)=tokio::sync::watch::channel(false);let mut presence=crate::presence::Presence::register(&endpoint,&tag,"127.0.0.1:1",failed).await.unwrap();assert!(presence.try_lead().await.unwrap());let owner=presence.authority().unwrap();
        let mut manifest=owner.checkpoint_store("native-gc-owner");manifest.commit(b"verified committed revision".to_vec()).await.unwrap();let revision=manifest.revision();assert!(revision>0);
        let mut user=user.with_gc_scope(Some(&owner),Some(revision)).unwrap();let mut system=system.with_gc_scope(Some(&owner),Some(revision)).unwrap();
        let mut ua=gc_compat::Aggregate::new(&user).unwrap();let mut sa=gc_compat::Aggregate::new(&system).unwrap();
        ua.publish(&mut user,checkpoint,1).await.unwrap();sa.publish(&mut system,checkpoint,1).await.unwrap();
        let base=gc_compat::service(&owner.cdc_cluster,owner.etcd_cluster);let uid=user.codec().id().unwrap();let sid=system.codec().id().unwrap();
        let user_service=format!("{base}:keyspace:{uid}");let system_service=format!("{base}:keyspace:{sid}");
        let us=user.gc_client.state(user.cluster_id,uid,true).await.unwrap();let ss=system.gc_client.state(system.cluster_id,sid,true).await.unwrap();
        assert!(us.gc_barriers.iter().any(|b|b.barrier_id==user_service));assert!(ss.gc_barriers.iter().any(|b|b.barrier_id==system_service));
        ua.clear(&mut user).await.unwrap();let ss=system.gc_client.state(system.cluster_id,sid,true).await.unwrap();assert!(ss.gc_barriers.iter().any(|b|b.barrier_id==system_service));sa.clear(&mut system).await.unwrap();
        // Re-create an old fenced feed lease in both namespaces. A new user
        // lease may retire only the user's old revision, retaining SYSTEM.
        let mut old_user=user.clone().with_gc_scope(Some(&owner),Some(revision)).unwrap();let mut old_system=system.clone().with_gc_scope(Some(&owner),Some(revision)).unwrap();
        let mut manifest=owner.checkpoint_store("native-gc-owner");manifest.load().await.unwrap();manifest.commit(b"second committed revision".to_vec()).await.unwrap();let next=manifest.revision();assert!(next>revision);
        old_user.protect(&tag,checkpoint).await.unwrap();old_system.protect(&tag,checkpoint).await.unwrap();
        let mut current=user.clone().with_gc_scope(Some(&owner),Some(next)).unwrap();current.protect(&tag,checkpoint).await.unwrap();
        let old_user_id=old_user.gc_scope.as_ref().unwrap().fence.service(&format!("keyspace:{uid}:{tag}"));let old_system_id=old_system.gc_scope.as_ref().unwrap().fence.service(&format!("keyspace:{sid}:{tag}"));
        let us=user.gc_client.state(user.cluster_id,uid,true).await.unwrap();let ss=system.gc_client.state(system.cluster_id,sid,true).await.unwrap();assert!(!us.gc_barriers.iter().any(|b|b.barrier_id==old_user_id));assert!(ss.gc_barriers.iter().any(|b|b.barrier_id==old_system_id));
        current.release(&tag).await.unwrap();old_system.release(&tag).await.unwrap();presence.close().await;
        println!("NEXTGEN_SCOPED_GC user_id={uid} system_id={sid} checkpoint={checkpoint} modes={cases} txn_floor_checked=true aggregate_scope_checked=true old_fence_cleanup_isolated=true");
    }).await;
    result.unwrap();
}

#[tonic::async_trait]
impl crate::etcdserverpb::kv_server::Kv for Rpc {
    async fn txn(
        &self,
        _: Request<crate::etcdserverpb::TxnRequest>,
    ) -> Result<Response<crate::etcdserverpb::TxnResponse>, Status> {
        Err(Status::unimplemented("read-only visibility fixture"))
    }
    async fn range(
        &self,
        r: Request<crate::etcdserverpb::RangeRequest>,
    ) -> Result<Response<crate::etcdserverpb::RangeResponse>, Status> {
        let key = r.into_inner().key;
        self.0.etcd_calls.lock().unwrap().push(key.clone());
        let value = self.0.etcd.lock().unwrap().get(&key).cloned();
        Ok(Response::new(crate::etcdserverpb::RangeResponse {
            header: None,
            kvs: value
                .into_iter()
                .map(|value| crate::mvccpb::KeyValue {
                    key: self
                        .0
                        .metadata_key_override
                        .lock()
                        .unwrap()
                        .clone()
                        .unwrap_or_else(|| key.clone()),
                    value,
                    lease: 123,
                    ..Default::default()
                })
                .collect(),
        }))
    }
}

#[tokio::test]
async fn scoped_visibility_initializes_and_shares_only_the_same_binding() {
    let fixture = Fixture::new().await;
    let user = fixture.pd("keyspace1", false).await;
    let same = fixture.pd("keyspace1", false).await;
    let system = fixture.pd("SYSTEM", false).await;
    let zero = fixture.pd("zero", false).await;
    let classic = Pd::connect(&format!("http://{}", fixture.state.address))
        .await
        .unwrap();
    assert!(fixture.state.calls.lock().unwrap().is_empty());
    let mut tasks = tokio::task::JoinSet::new();
    for _ in 0..8 {
        let pd = user.clone();
        tasks.spawn(async move { pd.open_metadata_visibility().await.unwrap() });
    }
    let cache = tasks.join_next().await.unwrap().unwrap();
    while let Some(other) = tasks.join_next().await {
        assert!(Arc::ptr_eq(&cache, &other.unwrap()));
    }
    assert!(matches!(
        cache.check(79),
        Err(crate::metadata_visibility::VisibilityError::TooEarly { point: 80, .. })
    ));
    assert!(cache.check(80).is_ok());
    assert!(Arc::ptr_eq(
        &cache,
        &same.open_metadata_visibility().await.unwrap()
    ));
    let system_cache = system.open_metadata_visibility().await.unwrap();
    let zero_cache = zero.open_metadata_visibility().await.unwrap();
    let classic_cache = classic.open_metadata_visibility().await.unwrap();
    assert!(!Arc::ptr_eq(&cache, &system_cache));
    assert!(!Arc::ptr_eq(&zero_cache, &classic_cache));
    assert!(system_cache.check(70).is_ok() && system_cache.check(69).is_err());
    assert!(zero_cache.check(60).is_ok() && zero_cache.check(59).is_err());
    assert!(classic_cache.check(0).is_ok());
    crate::metadata::Snapshot::open(user.clone(), 79)
        .await
        .unwrap();
    assert_eq!(
        fixture
            .state
            .calls
            .lock()
            .unwrap()
            .iter()
            .filter(|c| c.0 == "state")
            .count(),
        3
    );
    let mut rebound = user.clone();
    rebound.load_keyspace("SYSTEM").await.unwrap();
    assert!(Arc::ptr_eq(
        &system_cache,
        &rebound.open_metadata_visibility().await.unwrap()
    ));
    assert!(Arc::ptr_eq(
        &cache,
        &user.open_metadata_visibility().await.unwrap()
    ));
    assert!(fixture.state.etcd_calls.lock().unwrap().is_empty());
}

#[tokio::test]
async fn scoped_visibility_initial_errors_fail_closed_without_etcd_fallback() {
    for bad in [1, 2, 3, 6, 7] {
        let fixture = Fixture::new().await;
        let pd = fixture.pd("keyspace1", false).await;
        fixture.state.bad.store(bad, Ordering::SeqCst);
        assert!(
            crate::metadata::Snapshot::open(pd.clone(), 100)
                .await
                .is_err(),
            "bad state {bad} must prevent opening storage"
        );
        assert!(fixture.state.etcd_calls.lock().unwrap().is_empty());
        fixture.state.bad.store(0, Ordering::SeqCst);
        let cache = pd.open_metadata_visibility().await.unwrap();
        assert!(cache.check(79).is_err());
        assert!(cache.check(80).is_ok());
    }
}

fn visibility_path(id: u32) -> Vec<u8> {
    format!("/keyspaces/tidb/{id}/tidb/store/gcworker/saved_safe_point").into_bytes()
}

#[tokio::test]
async fn scoped_visibility_unimplemented_fallback_is_scoped_sticky_and_strict() {
    let fixture = Fixture::new().await;
    fixture.state.bad.store(5, Ordering::SeqCst);
    fixture
        .state
        .config
        .lock()
        .unwrap()
        .insert("gc_management_type".into(), "keyspace_level".into());
    fixture
        .state
        .etcd
        .lock()
        .unwrap()
        .insert(visibility_path(1), b"80".to_vec());
    fixture
        .state
        .etcd
        .lock()
        .unwrap()
        .insert(visibility_path(0), b"60".to_vec());
    fixture.state.etcd.lock().unwrap().insert(
        b"/tidb/store/gcworker/saved_safe_point".to_vec(),
        b"40".to_vec(),
    );
    let pd = fixture.pd("keyspace1", true).await;
    let cache = pd.open_metadata_visibility().await.unwrap();
    assert!(cache.check(79).is_err() && cache.check(80).is_ok());
    assert_eq!(
        *fixture.state.etcd_calls.lock().unwrap(),
        vec![visibility_path(1)]
    );
    let calls = fixture.state.calls.lock().unwrap().len();
    fixture.state.bad.store(0, Ordering::SeqCst);
    fixture
        .state
        .etcd
        .lock()
        .unwrap()
        .insert(visibility_path(1), b"81".to_vec());
    cache.refresh().await.unwrap();
    assert!(cache.check(80).is_err() && cache.check(81).is_ok());
    assert_eq!(fixture.state.calls.lock().unwrap().len(), calls);
    fixture
        .state
        .etcd
        .lock()
        .unwrap()
        .insert(visibility_path(1), b"+82".to_vec());
    assert!(cache.refresh().await.is_err());
    assert!(cache.check(80).is_err() && cache.check(81).is_ok());
    fixture
        .state
        .etcd
        .lock()
        .unwrap()
        .remove(&visibility_path(1));
    cache.refresh().await.unwrap();
    assert!(cache.check(0).is_ok());
    fixture.state.bad.store(5, Ordering::SeqCst);
    let zero = fixture
        .pd("zero", false)
        .await
        .open_metadata_visibility()
        .await
        .unwrap();
    assert!(zero.check(59).is_err() && zero.check(60).is_ok());
    fixture
        .state
        .config
        .lock()
        .unwrap()
        .insert("gc_management_type".into(), "unified".into());
    fixture
        .state
        .config
        .lock()
        .unwrap()
        .insert("safe_point_version".into(), "v2".into());
    let unified = fixture
        .pd("keyspace1", false)
        .await
        .open_metadata_visibility()
        .await
        .unwrap();
    assert!(!Arc::ptr_eq(&cache, &unified));
    assert!(unified.check(39).is_err() && unified.check(40).is_ok());
    assert_eq!(
        fixture.state.etcd_calls.lock().unwrap().last().unwrap(),
        b"/tidb/store/gcworker/saved_safe_point"
    );
    fixture
        .state
        .config
        .lock()
        .unwrap()
        .remove("gc_management_type");
    let legacy = fixture
        .pd("zero", false)
        .await
        .open_metadata_visibility()
        .await
        .unwrap();
    assert!(legacy.check(59).is_err() && legacy.check(60).is_ok());
}

#[tokio::test]
async fn scoped_visibility_compatibility_uses_the_authoritative_metadata_group() {
    let fixture = Fixture::new().await;
    let group = Fixture::new().await;
    fixture.state.bad.store(5, Ordering::SeqCst);
    {
        let mut config = fixture.state.config.lock().unwrap();
        config.insert("gc_management_type".into(), "keyspace_level".into());
        config.insert("meta_service_group_id".into(), "group-a".into());
        config.insert(
            "meta_service_group_addrs".into(),
            format!(" , http://{} , ", group.state.address),
        );
    }
    fixture
        .state
        .etcd
        .lock()
        .unwrap()
        .insert(visibility_path(1), b"1".to_vec());
    group
        .state
        .etcd
        .lock()
        .unwrap()
        .insert(visibility_path(1), b"80".to_vec());
    let cache = fixture
        .pd("keyspace1", false)
        .await
        .open_metadata_visibility()
        .await
        .unwrap();
    assert!(cache.check(79).is_err() && cache.check(80).is_ok());
    assert!(fixture.state.etcd_calls.lock().unwrap().is_empty());
    assert_eq!(
        *group.state.etcd_calls.lock().unwrap(),
        vec![visibility_path(1)]
    );
}

#[tokio::test]
async fn scoped_visibility_refresh_retains_a_trusted_point_after_failure() {
    let fixture = Fixture::new().await;
    let cache = fixture
        .pd("keyspace1", false)
        .await
        .open_metadata_visibility()
        .await
        .unwrap();
    assert!(cache.check(79).is_err());
    fixture.state.floor_offset.store(10, Ordering::SeqCst);
    cache.refresh().await.unwrap();
    assert!(cache.check(89).is_err() && cache.check(90).is_ok());
    for bad in [6, 1, 2, 3] {
        fixture.state.bad.store(bad, Ordering::SeqCst);
        assert!(cache.refresh().await.is_err());
        assert!(cache.check(89).is_err() && cache.check(90).is_ok());
    }
    fixture.state.bad.store(0, Ordering::SeqCst);
    fixture.state.floor_offset.store(20, Ordering::SeqCst);
    cache.refresh().await.unwrap();
    assert!(cache.check(99).is_err() && cache.check(100).is_ok());
    assert!(fixture.state.etcd_calls.lock().unwrap().is_empty());
}

#[tokio::test]
#[ignore = "requires genuine NextGen PD/TiKV/TiDB services"]
async fn native_scoped_metadata_visibility_uses_transaction_floors() {
    let endpoint = std::env::var("TICDC_TEST_NEXTGEN_PD").unwrap();
    let mut caches = Vec::new();
    let mut floors = Vec::new();
    for name in ["keyspace1", "SYSTEM"] {
        let mut pd = Pd::connect_keyspace(&endpoint, Default::default(), Some(name))
            .await
            .unwrap();
        let id = pd.codec().id().unwrap();
        let service = format!("ticdc-rs-x206-visibility-{id}-{}", std::process::id());
        let mut floor = 0;
        for _ in 0..5 {
            let state = pd.gc_client.state(pd.cluster_id, id, false).await.unwrap();
            assert!(state.txn_safe_point > state.gc_safe_point);
            floor = state.txn_safe_point;
            if pd
                .gc_client
                .set(pd.cluster_id, id, &service, 60, floor)
                .await
                .is_ok()
            {
                break;
            }
        }
        assert!(floor > 0);
        let state = pd.gc_client.state(pd.cluster_id, id, true).await.unwrap();
        assert!(state
            .gc_barriers
            .iter()
            .any(|b| b.barrier_id == service && b.barrier_ts == floor));
        let cache = pd.open_metadata_visibility().await.unwrap();
        assert!(
            matches!(cache.check(floor-1),Err(crate::metadata_visibility::VisibilityError::TooEarly{point,..}) if point==floor)
        );
        assert!(cache.check(floor).is_ok());
        let mut old = crate::metadata::Snapshot::open(pd.clone(), floor - 1)
            .await
            .unwrap();
        let error = tokio::time::timeout(Duration::from_secs(5), old.hash(b"DBs"))
            .await
            .unwrap()
            .unwrap_err();
        assert!(
            error
                .downcast_ref::<crate::metadata_visibility::VisibilityError>()
                .is_some(),
            "{error:#}"
        );
        let mut current = crate::metadata::Snapshot::open(pd.clone(), floor)
            .await
            .unwrap();
        let floor_databases = tokio::time::timeout(Duration::from_secs(5), current.hash(b"DBs"))
            .await
            .unwrap()
            .unwrap();
        // The initial floor may precede bootstrap. Equality must permit the
        // read, including its then-empty catalog. Independently prove that
        // current metadata reads actually deliver nonempty database rows.
        let now = pd.tso().await.unwrap();
        let read_ts = (now.0 as u64) << 18 | now.1 as u64;
        assert!(read_ts > floor);
        let mut readable = crate::metadata::Snapshot::open(pd.clone(), read_ts)
            .await
            .unwrap();
        let databases = tokio::time::timeout(Duration::from_secs(5), readable.hash(b"DBs"))
            .await
            .unwrap()
            .unwrap();
        assert!(!databases.is_empty());
        assert!(Arc::ptr_eq(
            &cache,
            &pd.open_metadata_visibility().await.unwrap()
        ));
        cache.refresh().await.unwrap();
        assert!(cache.check(floor - 1).is_err() && cache.check(floor).is_ok());
        pd.gc_client
            .delete(pd.cluster_id, id, &service)
            .await
            .unwrap();
        println!("NEXTGEN_SCOPED_VISIBILITY keyspace={} id={} txn_floor={} physical_gc={} databases={} initial_load=true old_snapshot_rejected=true equality_accepted=true read_ts={} floor_databases={}",name,id,floor,state.gc_safe_point,databases.len(),read_ts,floor_databases.len());
        caches.push(cache);
        floors.push(floor);
    }
    assert!(!Arc::ptr_eq(&caches[0], &caches[1]));
    println!(
        "NEXTGEN_SCOPED_VISIBILITY_ISOLATION scopes=2 cache_isolated=true txn_floors={floors:?}"
    );
}

#[tokio::test]
async fn scoped_runtime_config_uses_persisted_identity_before_any_gc_write() {
    let fixture = Fixture::new().await;
    for (name, id) in [("zero", 0), ("keyspace1", 1), ("SYSTEM", 0xfffffe)] {
        let mut config = crate::worker::Config::from_env().unwrap();
        config.pd = fixture.url();
        config.keyspace = Some(super::KeyspaceIdentity {
            name: name.into(),
            id,
        });
        let pd = config.source_pd().await.unwrap();
        assert_eq!(pd.codec().id(), Some(id));
        let mut stale = config.clone();
        stale.keyspace.as_mut().unwrap().id = id ^ 1;
        assert!(stale.source_pd().await.is_err());
        assert!(fixture.protected_points().is_empty());
    }
}
