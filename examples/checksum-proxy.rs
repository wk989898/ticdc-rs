//! Integration-only PD/CDC relay. Corrupt real TiKV responses, without changing
//! source storage or adding fault switches to the replication binary.
use anyhow::{ensure, Result};
use axum::response::IntoResponse;
use base64::{engine::general_purpose::STANDARD, Engine};
use crc::{Crc, CRC_32_ISO_HDLC};
use serde::Deserialize;
use std::{
    fs::File,
    io::Write,
    path::PathBuf,
    pin::Pin,
    sync::{Arc, Mutex},
};
use tokio::sync::mpsc;
use tokio_stream::{wrappers::ReceiverStream, Stream};
use tonic::{
    transport::{Channel, Server},
    Request, Response, Status,
};
pub mod metapb {
    tonic::include_proto!("metapb");
}
pub mod pdpb {
    tonic::include_proto!("pdpb");
}
pub mod cdcpb {
    tonic::include_proto!("cdcpb");
}
pub mod mvccpb {
    tonic::include_proto!("mvccpb");
}
pub mod etcdserverpb {
    tonic::include_proto!("etcdserverpb");
}
pub mod kvrpcpb {
    tonic::include_proto!("kvrpcpb");
}
pub mod tikvpb {
    tonic::include_proto!("tikvpb");
}
#[derive(Clone)]
struct Relay {
    pd: pdpb::pd_client::PdClient<Channel>,
    metadata: etcdserverpb::kv_client::KvClient<Channel>,
    leases: etcdserverpb::lease_client::LeaseClient<Channel>,
    kv: cdcpb::change_data_client::ChangeDataClient<Channel>,
    scan: tikvpb::tikv_client::TikvClient<Channel>,
    address: String,
    rule: PathBuf,
    evidence: Arc<Mutex<File>>,
}
#[tonic::async_trait]
impl tikvpb::tikv_server::Tikv for Relay {
    async fn kv_scan_lock(
        &self,
        r: Request<kvrpcpb::ScanLockRequest>,
    ) -> Result<Response<kvrpcpb::ScanLockResponse>, Status> {
        self.scan.clone().kv_scan_lock(r).await
    }
    async fn kv_check_txn_status(
        &self,
        r: Request<kvrpcpb::CheckTxnStatusRequest>,
    ) -> Result<Response<kvrpcpb::CheckTxnStatusResponse>, Status> {
        self.scan.clone().kv_check_txn_status(r).await
    }
    async fn kv_check_secondary_locks(
        &self,
        r: Request<kvrpcpb::CheckSecondaryLocksRequest>,
    ) -> Result<Response<kvrpcpb::CheckSecondaryLocksResponse>, Status> {
        self.scan.clone().kv_check_secondary_locks(r).await
    }
    async fn kv_resolve_lock(
        &self,
        r: Request<kvrpcpb::ResolveLockRequest>,
    ) -> Result<Response<kvrpcpb::ResolveLockResponse>, Status> {
        self.scan.clone().kv_resolve_lock(r).await
    }
    async fn kv_pessimistic_rollback(
        &self,
        r: Request<kvrpcpb::PessimisticRollbackRequest>,
    ) -> Result<Response<kvrpcpb::PessimisticRollbackResponse>, Status> {
        self.scan.clone().kv_pessimistic_rollback(r).await
    }
    async fn kv_scan(
        &self,
        request: Request<kvrpcpb::ScanRequest>,
    ) -> Result<Response<kvrpcpb::ScanResponse>, Status> {
        let scan = request.get_ref();
        self.record(
            serde_json::json!({"kind":"metadata_scan","version":scan.version,
            "region_id":scan.context.as_ref().map(|context|context.region_id),
            "start_key_bytes":scan.start_key.len(),"end_key_bytes":scan.end_key.len()}),
        )
        .map_err(|error| Status::internal(error.to_string()))?;
        self.scan.clone().kv_scan(request).await
    }
}
fn forward<T: Send + 'static>(request: Request<tonic::Streaming<T>>) -> Request<ReceiverStream<T>> {
    let (metadata, extensions, mut stream) = request.into_parts();
    let (send, receive) = mpsc::channel(8);
    tokio::spawn(async move {
        while let Ok(Some(value)) = stream.message().await {
            if send.send(value).await.is_err() {
                break;
            }
        }
    });
    Request::from_parts(metadata, extensions, ReceiverStream::new(receive))
}
#[tonic::async_trait]
impl etcdserverpb::kv_server::Kv for Relay {
    async fn range(
        &self,
        request: Request<etcdserverpb::RangeRequest>,
    ) -> Result<Response<etcdserverpb::RangeResponse>, Status> {
        self.metadata.clone().range(request).await
    }
    async fn txn(
        &self,
        request: Request<etcdserverpb::TxnRequest>,
    ) -> Result<Response<etcdserverpb::TxnResponse>, Status> {
        self.metadata.clone().txn(request).await
    }
}
#[tonic::async_trait]
impl etcdserverpb::lease_server::Lease for Relay {
    type LeaseKeepAliveStream = tonic::Streaming<etcdserverpb::LeaseKeepAliveResponse>;
    async fn lease_grant(
        &self,
        request: Request<etcdserverpb::LeaseGrantRequest>,
    ) -> Result<Response<etcdserverpb::LeaseGrantResponse>, Status> {
        self.leases.clone().lease_grant(request).await
    }
    async fn lease_revoke(
        &self,
        request: Request<etcdserverpb::LeaseRevokeRequest>,
    ) -> Result<Response<etcdserverpb::LeaseRevokeResponse>, Status> {
        self.leases.clone().lease_revoke(request).await
    }
    async fn lease_time_to_live(
        &self,
        request: Request<etcdserverpb::LeaseTimeToLiveRequest>,
    ) -> Result<Response<etcdserverpb::LeaseTimeToLiveResponse>, Status> {
        self.leases.clone().lease_time_to_live(request).await
    }
    async fn lease_keep_alive(
        &self,
        request: Request<tonic::Streaming<etcdserverpb::LeaseKeepAliveRequest>>,
    ) -> Result<Response<Self::LeaseKeepAliveStream>, Status> {
        self.leases.clone().lease_keep_alive(forward(request)).await
    }
}
#[derive(Deserialize)]
struct Rule {
    enabled: bool,
    table_id: i64,
    field: String,
    mode: String,
    #[serde(default)]
    legacy_crc: u32,
    #[serde(default)]
    extra: Option<u32>,
}
impl Relay {
    fn record(&self, value: serde_json::Value) -> Result<()> {
        let mut file = self
            .evidence
            .lock()
            .map_err(|_| anyhow::anyhow!("evidence lock"))?;
        writeln!(file, "{value}")?;
        Ok(())
    }
    fn mutate(&self, event: &mut cdcpb::ChangeDataEvent) -> Result<()> {
        let rule: Rule = serde_json::from_slice(&std::fs::read(&self.rule)?)?;
        if !rule.enabled {
            return Ok(());
        }
        for event in &mut event.events {
            let Some(cdcpb::event::Event::Entries(entries)) = &mut event.event else {
                continue;
            };
            for row in &mut entries.entries {
                if row.key.len() < 19 || row.key[0] != b't' || &row.key[9..11] != b"_r" {
                    continue;
                }
                let id = (u64::from_be_bytes(row.key[1..9].try_into().unwrap()) ^ (1 << 63)) as i64;
                if id != rule.table_id {
                    continue;
                }
                if row.commit_ts > 0 {
                    self.record(serde_json::json!({"kind":"commit","key":STANDARD.encode(&row.key),"start_ts":row.start_ts,"commit_ts":row.commit_ts}))?;
                }
                let bytes = match rule.field.as_str() {
                    "value" => &mut row.value,
                    "old_value" => &mut row.old_value,
                    _ => anyhow::bail!("invalid fault field"),
                };
                if bytes.is_empty() {
                    continue;
                }
                if bytes.len() < 11
                    || bytes[0] != 128
                    || bytes[1] & 2 == 0
                    || bytes[bytes.len() - 5] != 2
                {
                    anyhow::bail!("fixture requires v2 checksum");
                }
                let original = bytes.clone();
                let end = bytes.len() - 5;
                match rule.mode.as_str() {
                    "corrupt" => {
                        *bytes.last_mut().unwrap() ^= 1;
                    }
                    "v1" => {
                        bytes.truncate(end);
                        bytes.push(1);
                        let crc = Crc::<u32>::new(&CRC_32_ISO_HDLC);
                        let mut digest = crc.digest();
                        digest.update(bytes);
                        digest.update(&row.key);
                        bytes.extend_from_slice(&digest.finalize().to_le_bytes());
                    }
                    "v0" => {
                        bytes.truncate(end);
                        bytes.push(if rule.extra.is_some() { 8 } else { 0 });
                        bytes.extend_from_slice(&rule.legacy_crc.to_le_bytes());
                        if let Some(extra) = rule.extra {
                            bytes.extend_from_slice(&extra.to_le_bytes());
                        }
                    }
                    _ => anyhow::bail!("invalid fault mode"),
                }
                self.record(serde_json::json!({"kind":"mutation","key":STANDARD.encode(&row.key),"start_ts":row.start_ts,"commit_ts":row.commit_ts,"field":rule.field,"mode":rule.mode,"original":STANDARD.encode(original),"modified":STANDARD.encode(bytes)}))?;
            }
        }
        Ok(())
    }
}
#[tonic::async_trait]
impl pdpb::pd_server::Pd for Relay {
    async fn get_region_by_id(
        &self,
        r: Request<pdpb::GetRegionByIdRequest>,
    ) -> Result<Response<pdpb::GetRegionResponse>, Status> {
        self.pd.clone().get_region_by_id(r).await
    }
    type TsoStream = tonic::Streaming<pdpb::TsoResponse>;
    async fn tso(
        &self,
        request: Request<tonic::Streaming<pdpb::TsoRequest>>,
    ) -> Result<Response<Self::TsoStream>, Status> {
        self.pd.clone().tso(forward(request)).await
    }
    async fn get_members(
        &self,
        r: Request<pdpb::GetMembersRequest>,
    ) -> Result<Response<pdpb::GetMembersResponse>, Status> {
        self.pd.clone().get_members(r).await
    }
    async fn get_region(
        &self,
        r: Request<pdpb::GetRegionRequest>,
    ) -> Result<Response<pdpb::GetRegionResponse>, Status> {
        self.pd.clone().get_region(r).await
    }
    async fn get_all_stores(
        &self,
        r: Request<pdpb::GetAllStoresRequest>,
    ) -> Result<Response<pdpb::GetAllStoresResponse>, Status> {
        self.pd.clone().get_all_stores(r).await
    }
    async fn get_store(
        &self,
        r: Request<pdpb::GetStoreRequest>,
    ) -> Result<Response<pdpb::GetStoreResponse>, Status> {
        let mut response = self.pd.clone().get_store(r).await?;
        if let Some(store) = &mut response.get_mut().store {
            store.address = self.address.clone();
        }
        Ok(response)
    }
    async fn get_gc_safe_point(
        &self,
        r: Request<pdpb::GetGcSafePointRequest>,
    ) -> Result<Response<pdpb::GetGcSafePointResponse>, Status> {
        self.pd.clone().get_gc_safe_point(r).await
    }
    async fn update_service_gc_safe_point(
        &self,
        r: Request<pdpb::UpdateServiceGcSafePointRequest>,
    ) -> Result<Response<pdpb::UpdateServiceGcSafePointResponse>, Status> {
        self.pd.clone().update_service_gc_safe_point(r).await
    }
}
type Events = Pin<Box<dyn Stream<Item = Result<cdcpb::ChangeDataEvent, Status>> + Send>>;
impl Relay {
    async fn feed(
        &self,
        request: Request<tonic::Streaming<cdcpb::ChangeDataRequest>>,
        v2: bool,
    ) -> Result<Response<Events>, Status> {
        let (metadata, extensions, mut input) = request.into_parts();
        let (send, receive) = mpsc::channel(8);
        let relay = self.clone();
        let requests = tokio::spawn(async move {
            while let Ok(Some(request)) = input.message().await {
                if relay.record(serde_json::json!({"kind":"request","v2":v2,"request_id":request.request_id,"region_id":request.region_id,"checkpoint_ts":request.checkpoint_ts,"extra_op":request.extra_op})).is_err() {break;}
                if send.send(request).await.is_err() {
                    break;
                }
            }
        });
        let request = Request::from_parts(metadata, extensions, ReceiverStream::new(receive));
        let mut client = self.kv.clone();
        let mut upstream = if v2 {
            client.event_feed_v2(request).await?
        } else {
            client.event_feed(request).await?
        }
        .into_inner();
        let relay = self.clone();
        let (send, receive) = mpsc::channel(8);
        tokio::spawn(async move {
            loop {
                let result = tokio::select! {
                    _=send.closed()=>break,
                    result=upstream.message()=>result,
                };
                let result = match result {
                    Ok(Some(mut event)) => relay
                        .mutate(&mut event)
                        .map(|()| event)
                        .map_err(|e| Status::data_loss(e.to_string())),
                    Ok(None) => break,
                    Err(error) => Err(error),
                };
                let failed = result.is_err();
                if send.send(result).await.is_err() || failed {
                    break;
                }
            }
            requests.abort();
        });
        Ok(Response::new(Box::pin(ReceiverStream::new(receive))))
    }
}
#[tonic::async_trait]
impl cdcpb::change_data_server::ChangeData for Relay {
    type EventFeedStream = Events;
    type EventFeedV2Stream = Events;
    async fn event_feed(
        &self,
        request: Request<tonic::Streaming<cdcpb::ChangeDataRequest>>,
    ) -> Result<Response<Events>, Status> {
        self.feed(request, false).await
    }
    async fn event_feed_v2(
        &self,
        request: Request<tonic::Streaming<cdcpb::ChangeDataRequest>>,
    ) -> Result<Response<Events>, Status> {
        self.feed(request, true).await
    }
}
async fn pd_http(
    endpoint: String,
    request: axum::extract::Request,
) -> Result<axum::response::Response> {
    let (mut parts, body) = request.into_parts();
    let url = format!("{}{}", endpoint.trim_end_matches('/'), parts.uri);
    for header in ["host", "connection", "transfer-encoding", "content-length"] {
        parts.headers.remove(header);
    }
    let response = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .timeout(std::time::Duration::from_secs(5))
        .build()?
        .request(parts.method, url)
        .headers(parts.headers)
        .body(axum::body::to_bytes(body, 1 << 20).await?)
        .send()
        .await?;
    let status = response.status();
    let mut headers = response.headers().clone();
    for header in ["connection", "transfer-encoding", "content-length"] {
        headers.remove(header);
    }
    let mut result = axum::response::Response::new(axum::body::Body::from(response.bytes().await?));
    *result.status_mut() = status;
    *result.headers_mut() = headers;
    Ok(result)
}
#[tokio::main]
async fn main() -> Result<()> {
    let args = std::env::args().skip(1).collect::<Vec<_>>();
    ensure!(
        args.len() == 5,
        "usage: checksum-proxy PD_URL TIKV_URL LISTEN RULE_JSON EVIDENCE_JSONL"
    );
    let channel = Channel::from_shared(args[0].clone())?.connect().await?;
    let store = Channel::from_shared(args[1].clone())?.connect().await?;
    let relay = Relay {
        pd: pdpb::pd_client::PdClient::new(channel.clone()),
        metadata: etcdserverpb::kv_client::KvClient::new(channel.clone()),
        leases: etcdserverpb::lease_client::LeaseClient::new(channel),
        kv: cdcpb::change_data_client::ChangeDataClient::new(store.clone())
            .max_decoding_message_size(256 << 20),
        scan: tikvpb::tikv_client::TikvClient::new(store).max_decoding_message_size(256 << 20),
        address: args[2].clone(),
        rule: args[3].clone().into(),
        evidence: Arc::new(Mutex::new(File::create(&args[4])?)),
    };
    let stop = async {
        let mut term =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()).unwrap();
        tokio::select! {_=term.recv()=>{},_=tokio::signal::ctrl_c()=>{}}
    };
    let routes = tonic::service::Routes::new(pdpb::pd_server::PdServer::new(relay.clone()))
        .add_service(etcdserverpb::kv_server::KvServer::new(relay.clone()))
        .add_service(etcdserverpb::lease_server::LeaseServer::new(relay.clone()))
        .add_service(
            tikvpb::tikv_server::TikvServer::new(relay.clone())
                .max_decoding_message_size(256 << 20)
                .max_encoding_message_size(256 << 20),
        )
        .add_service(
            cdcpb::change_data_server::ChangeDataServer::new(relay)
                .max_decoding_message_size(256 << 20)
                .max_encoding_message_size(256 << 20),
        )
        .into_axum_router();
    let pd = args[0].clone();
    let routes = routes.route(
        "/pd/*path",
        axum::routing::any(move |request| {
            let endpoint = pd.clone();
            async move {
                match pd_http(endpoint, request).await {
                    Ok(response) => response,
                    Err(error) => {
                        (axum::http::StatusCode::BAD_GATEWAY, error.to_string()).into_response()
                    }
                }
            }
        }),
    );
    let server = Server::builder()
        .accept_http1(true)
        .add_routes(routes.into())
        .serve(args[2].parse()?);
    tokio::select! {result=server=>result?,_=stop=>{}}
    Ok(())
}
