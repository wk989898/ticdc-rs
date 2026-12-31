//! Read TiDB's transactional metadata at one TSO, independently of SQL schema
//! caches. Key layout: TiDB 8b857efa, pkg/meta and pkg/structure (Apache-2.0).
use crate::compat::collections::BTreeMap;
use crate::{codec, kvrpcpb, source::Pd, tikvpb::tikv_client::TikvClient};
use anyhow::{bail, ensure, Context, Result};
use std::time::Duration;
use tonic::transport::Channel;

pub(crate) struct Snapshot {
    pd: Pd,
    pub ts: u64,
    codec: crate::keyspace::Codec,
    clients: BTreeMap<String, TikvClient<Channel>>,
    visibility: std::sync::Arc<crate::metadata_visibility::Cache>,
    record_client: Option<tikv_client::TransactionClient>,
}

pub(crate) fn hash_prefix(key: &[u8]) -> Vec<u8> {
    let mut prefix = vec![b'm'];
    prefix.extend(codec::comparable(key));
    prefix.extend(u64::from(b'h').to_be_bytes());
    prefix
}

fn prefix_end(prefix: &[u8]) -> Vec<u8> {
    let mut result = prefix.to_vec();
    while result.last() == Some(&255) {
        result.pop();
    }
    *result
        .last_mut()
        .expect("metadata prefixes have a finite end") += 1;
    result
}

impl Snapshot {
    pub async fn open(pd: Pd, requested: u64) -> Result<Self> {
        let codec = pd.codec();
        Self::with_codec(pd, requested, codec).await
    }

    pub(crate) async fn with_codec(
        pd: Pd,
        requested: u64,
        codec: crate::keyspace::Codec,
    ) -> Result<Self> {
        // A zero TSO is the empty pre-bootstrap snapshot, not "now". The v2
        // table API passes start_ts through, including future / MaxUint64
        // snapshots, which TiKV can read without a PD oracle upper-bound check.
        let ts = requested;
        let visibility = pd.open_metadata_visibility().await?;
        Ok(Self {
            pd,
            ts,
            codec,
            clients: BTreeMap::new(),
            visibility,
            record_client: None,
        })
    }

    /// The caller bounds the entire operation with a deadline. A Region change
    /// or a live transactional lock restarts this page without publishing rows.
    async fn page(&mut self, start: &[u8], end: &[u8]) -> Result<(Vec<kvrpcpb::KvPair>, Vec<u8>)> {
        self.page_inner(start, end, false).await
    }

    pub(crate) async fn record_page(
        &mut self,
        start: &[u8],
        end: &[u8],
    ) -> Result<(Vec<kvrpcpb::KvPair>, Vec<u8>)> {
        ensure!(
            self.pd.codec() == self.codec,
            "snapshot record keyspace differs from source PD"
        );
        if self.codec.id().is_none() && !self.pd.tls.active() {
            return self.sdk_record_page(start, end).await;
        }
        self.page_inner(start, end, true).await
    }

    async fn sdk_record_page(
        &mut self,
        start: &[u8],
        end: &[u8],
    ) -> Result<(Vec<kvrpcpb::KvPair>, Vec<u8>)> {
        use tikv_client::TimestampExt;

        // Restrict each scan to one Region so a large table does not make the
        // SDK collect a page from every Region concurrently. Start from the
        // PD endpoint whose cluster identity has already been checked.
        let (region, _, _) = self.locate_page(start).await;
        let mut region_end = region.end_key.as_slice();
        let limit = if region_end.is_empty() {
            end.to_vec()
        } else {
            let key = codec::uncomparable(&mut region_end)?;
            ensure!(
                region_end.is_empty(),
                "trailing bytes in PD Region boundary"
            );
            key.min(end.to_vec())
        };
        ensure!(
            start < limit.as_slice(),
            "record snapshot Region did not advance"
        );
        if self.record_client.is_none() {
            let endpoint = self.pd.connections.verified_url().await?;
            let config = tikv_client::Config::default()
                .with_timeout(Duration::from_secs(5))
                .with_grpc_max_decoding_message_size(64 << 20);
            let client = tikv_client::TransactionClient::new_with_config(vec![endpoint], config)
                .await
                .context("connect TiKV snapshot client")?;
            self.record_client = Some(client);
        }
        let mut client = self.record_client.as_ref().unwrap().snapshot(
            tikv_client::Timestamp::from_version(self.ts),
            tikv_client::TransactionOptions::new_optimistic(),
        );
        let mut page_size = 128;
        loop {
            match client.scan(start.to_vec()..limit.clone(), page_size).await {
                Ok(rows) => {
                    self.visibility.check(self.ts)?;
                    let pairs = rows
                        .map(|tikv_client::KvPair(key, value)| kvrpcpb::KvPair {
                            key: key.into(),
                            value,
                            ..Default::default()
                        })
                        .collect::<Vec<_>>();
                    ensure!(
                        pairs
                            .iter()
                            .all(|pair| (start..limit.as_slice()).contains(&pair.key.as_slice()))
                            && pairs.windows(2).all(|window| window[0].key < window[1].key),
                        "TiKV snapshot returned out-of-range or unordered records"
                    );
                    return Ok((pairs, limit));
                }
                Err(error) if sdk_scan_too_large(&error) && page_size > 1 => {
                    page_size /= 2;
                }
                Err(error) => return Err(error).context("read TiKV record snapshot"),
            }
        }
    }

    async fn locate_page(
        &mut self,
        start: &[u8],
    ) -> (crate::metapb::Region, crate::metapb::Peer, String) {
        let encoded = codec::comparable(start);
        loop {
            match self.pd.locate(encoded.clone()).await {
                Ok(located) => return located,
                Err(error) => {
                    log::debug!("metadata region lookup retry: {error:#}");
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
            }
        }
    }

    async fn page_inner(
        &mut self,
        start: &[u8],
        end: &[u8],
        resolve_locks: bool,
    ) -> Result<(Vec<kvrpcpb::KvPair>, Vec<u8>)> {
        let (wire_start, wire_end) = self.codec.encode_range(start, end);
        let mut page_limit = 128;
        loop {
            let (region, peer, address) = self.locate_page(&wire_start).await;
            let mut region_end = region.end_key.as_slice();
            let wire_limit = if region_end.is_empty() {
                wire_end.to_vec()
            } else {
                let decoded = codec::uncomparable(&mut region_end)?;
                ensure!(
                    region_end.is_empty(),
                    "trailing bytes in PD Region boundary"
                );
                decoded.min(wire_end.to_vec())
            };
            ensure!(
                wire_start.as_ref() < wire_limit.as_slice(),
                "metadata Region did not advance"
            );
            if !self.clients.contains_key(&address) {
                let channel = self.pd.tls.channel(&self.pd.tls.uri(&address, "")).await;
                match channel {
                    Ok(channel) => {
                        self.clients.insert(
                            address.clone(),
                            TikvClient::new(channel).max_decoding_message_size(64 << 20),
                        );
                    }
                    Err(error) => {
                        log::debug!("metadata TiKV connection retry: {error}");
                        tokio::time::sleep(Duration::from_millis(100)).await;
                        continue;
                    }
                }
            }
            let request = kvrpcpb::ScanRequest {
                context: Some(kvrpcpb::Context {
                    region_id: region.id,
                    region_epoch: region.region_epoch,
                    peer: Some(peer),
                    not_fill_cache: true,
                    max_execution_duration_ms: 5000,
                    api_version: self.codec.api_version(),
                    keyspace_id: self.codec.id().unwrap_or(0),
                }),
                start_key: wire_start.to_vec(),
                end_key: wire_limit.clone(),
                limit: page_limit,
                version: self.ts,
            };
            let response = self
                .clients
                .get_mut(&address)
                .unwrap()
                .kv_scan(request)
                .await;
            let mut response = match response {
                Ok(response) => response.into_inner(),
                Err(error) => {
                    if resolve_locks && error.code() == tonic::Code::ResourceExhausted {
                        if page_limit > 1 {
                            page_limit /= 2;
                            continue;
                        }
                        return Err(error).context("snapshot record exceeds TiKV response limit");
                    }
                    self.clients.remove(&address);
                    log::debug!("metadata scan transport retry: {error}");
                    tokio::time::sleep(Duration::from_millis(100)).await;
                    continue;
                }
            };
            if let Some(error) = response.region_error {
                log::debug!("metadata scan Region retry: {error:?}");
                tokio::time::sleep(Duration::from_millis(100)).await;
                continue;
            }
            // Native scanner checks cached visibility after a successful
            // Region response, before examining locks or publishing rows.
            self.visibility.check(self.ts)?;
            let errors = response
                .error
                .iter()
                .chain(response.pairs.iter().filter_map(|p| p.error.as_ref()));
            let mut locked = false;
            for error in errors {
                if error.locked.is_some() {
                    locked = true;
                } else {
                    bail!("metadata scan key error: {error:?}");
                }
            }
            if locked {
                if resolve_locks {
                    crate::source::locks::resolve(self.pd.clone(), region.id, self.ts).await?;
                    continue;
                }
                // Never bypass a lock or attempt an unqualified rollback. A
                // stalled transaction fails at the request deadline.
                tokio::time::sleep(Duration::from_millis(100)).await;
                continue;
            }
            let mut previous: Option<&[u8]> = None;
            for pair in &response.pairs {
                ensure!(
                    pair.key.as_slice() >= wire_start.as_ref() && pair.key < wire_limit,
                    "TiKV returned metadata outside the requested range"
                );
                ensure!(
                    previous.is_none_or(|p| p < pair.key.as_slice()),
                    "TiKV returned unordered metadata"
                );
                previous = Some(&pair.key);
            }
            let limit = if self.codec.id().is_some() {
                for pair in &mut response.pairs {
                    pair.key = self.codec.decode_key(&pair.key)?.to_vec();
                }
                self.codec.decode_key(&wire_limit)?.to_vec()
            } else {
                wire_limit
            };
            return Ok((response.pairs, limit));
        }
    }

    pub async fn hash(&mut self, key: &[u8]) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
        let prefix = hash_prefix(key);
        let end = prefix_end(&prefix);
        let mut cursor = prefix.clone();
        let mut result = Vec::new();
        while cursor < end {
            let (pairs, limit) = self.page(&cursor, &end).await?;
            if let Some(last) = pairs.last() {
                cursor = last.key.clone();
                cursor.push(0); // TiKV's lexicographic Key::Next.
            } else {
                cursor = limit;
            }
            for pair in pairs {
                let mut suffix = pair
                    .key
                    .strip_prefix(prefix.as_slice())
                    .context("wrong metadata hash prefix")?;
                let field = codec::uncomparable(&mut suffix)?;
                ensure!(suffix.is_empty(), "trailing bytes in metadata hash field");
                result.push((field, pair.value));
            }
        }
        Ok(result)
    }
}

fn sdk_scan_too_large(error: &tikv_client::Error) -> bool {
    match error {
        tikv_client::Error::GrpcAPI(status) => {
            status.code() as i32 == tonic::Code::ResourceExhausted as i32
        }
        tikv_client::Error::MultipleKeyErrors(errors)
        | tikv_client::Error::ExtractedErrors(errors) => errors.iter().any(sdk_scan_too_large),
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{metapb, pdpb, tikvpb};
    use std::{
        pin::Pin,
        sync::{
            atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
            Arc,
        },
    };
    use tokio::{net::TcpListener, sync::mpsc, task::JoinHandle};
    use tokio_stream::{wrappers::ReceiverStream, Stream};
    use tonic::{transport::Server, Request, Response, Status};

    #[derive(Clone)]
    struct Node {
        address: String,
        cluster: u64,
        pairs: Arc<Vec<kvrpcpb::KvPair>>,
        split: Vec<u8>,
        calls: Arc<AtomicUsize>,
        gc: Arc<AtomicU64>,
        published: Arc<AtomicU64>,
        unknown_error: bool,
        expected_codec: crate::keyspace::Codec,
        scan_gate: Option<Arc<(tokio::sync::Notify, tokio::sync::Notify)>>,
        record_resolution: Arc<AtomicBool>,
        record_limit: Arc<AtomicUsize>,
        scan_lock_calls: Arc<AtomicUsize>,
    }
    struct Running {
        node: Node,
        tasks: Vec<JoinHandle<()>>,
    }
    impl Drop for Running {
        fn drop(&mut self) {
            for task in &self.tasks {
                task.abort();
            }
        }
    }
    impl Node {
        fn header(&self) -> Option<pdpb::ResponseHeader> {
            Some(pdpb::ResponseHeader {
                cluster_id: self.cluster,
                error: None,
            })
        }
    }
    #[tonic::async_trait]
    impl crate::etcdserverpb::kv_server::Kv for Node {
        async fn txn(
            &self,
            _: tonic::Request<crate::etcdserverpb::TxnRequest>,
        ) -> std::result::Result<tonic::Response<crate::etcdserverpb::TxnResponse>, tonic::Status>
        {
            Err(tonic::Status::unimplemented("read-only fixture"))
        }

        async fn range(
            &self,
            request: Request<crate::etcdserverpb::RangeRequest>,
        ) -> std::result::Result<Response<crate::etcdserverpb::RangeResponse>, Status> {
            let key = request.into_inner().key;
            assert_eq!(key, b"/tidb/store/gcworker/saved_safe_point");
            Ok(Response::new(crate::etcdserverpb::RangeResponse {
                header: None,
                kvs: vec![crate::mvccpb::KeyValue {
                    key,
                    value: self
                        .published
                        .load(Ordering::SeqCst)
                        .to_string()
                        .into_bytes(),
                    ..Default::default()
                }],
            }))
        }
    }
    #[tonic::async_trait]
    impl pdpb::pd_server::Pd for Node {
        type TsoStream =
            Pin<Box<dyn Stream<Item = std::result::Result<pdpb::TsoResponse, Status>> + Send>>;
        async fn tso(
            &self,
            request: Request<tonic::Streaming<pdpb::TsoRequest>>,
        ) -> std::result::Result<Response<Self::TsoStream>, Status> {
            assert_eq!(
                request.metadata().get("pd-forwarded-host").unwrap(),
                "http://pd-leader:2379"
            );
            let request = request.into_inner().message().await?.unwrap();
            assert_eq!(request.count, 1);
            assert_eq!(request.header.unwrap().cluster_id, self.cluster);
            Ok(Response::new(Box::pin(tokio_stream::iter([Ok(
                pdpb::TsoResponse {
                    header: self.header(),
                    count: 1,
                    timestamp: Some(pdpb::Timestamp {
                        physical: 1,
                        logical: 0,
                        suffix_bits: 0,
                    }),
                },
            )]))))
        }
        async fn get_members(
            &self,
            _: Request<pdpb::GetMembersRequest>,
        ) -> std::result::Result<Response<pdpb::GetMembersResponse>, Status> {
            Ok(Response::new(pdpb::GetMembersResponse {
                members: Vec::new(),
                header: self.header(),
                leader: Some(pdpb::Member {
                    client_urls: vec!["http://pd-leader:2379".into()],
                }),
            }))
        }
        async fn get_region(
            &self,
            request: Request<pdpb::GetRegionRequest>,
        ) -> std::result::Result<Response<pdpb::GetRegionResponse>, Status> {
            let encoded = codec::comparable(&self.split);
            let first = request.into_inner().region_key < encoded;
            Ok(Response::new(pdpb::GetRegionResponse {
                header: self.header(),
                leader: Some(metapb::Peer { id: 1, store_id: 1 }),
                region: Some(metapb::Region {
                    peers: Vec::new(),
                    id: if first { 1 } else { 2 },
                    start_key: if first { vec![] } else { encoded.clone() },
                    end_key: if first { encoded } else { vec![] },
                    region_epoch: Some(metapb::RegionEpoch {
                        conf_ver: 1,
                        version: 3,
                    }),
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
        ) -> std::result::Result<Response<pdpb::GetStoreResponse>, Status> {
            Ok(Response::new(pdpb::GetStoreResponse {
                header: self.header(),
                store: Some(metapb::Store {
                    id: 1,
                    address: self.address.clone(),
                    ..Default::default()
                }),
            }))
        }
        async fn get_region_by_id(
            &self,
            request: tonic::Request<crate::pdpb::GetRegionByIdRequest>,
        ) -> Result<tonic::Response<crate::pdpb::GetRegionResponse>, tonic::Status> {
            if self.record_resolution.load(Ordering::SeqCst) {
                let id = request.into_inner().region_id;
                let encoded = codec::comparable(&self.split);
                return Ok(Response::new(pdpb::GetRegionResponse {
                    header: self.header(),
                    leader: Some(metapb::Peer { id: 1, store_id: 1 }),
                    region: Some(metapb::Region {
                        peers: Vec::new(),
                        id,
                        start_key: if id == 1 { vec![] } else { encoded.clone() },
                        end_key: if id == 1 { encoded } else { vec![] },
                        region_epoch: Some(metapb::RegionEpoch {
                            conf_ver: 1,
                            version: 3,
                        }),
                    }),
                }));
            }
            Err(tonic::Status::unimplemented(
                "fixture does not resolve locks",
            ))
        }
        async fn get_gc_safe_point(
            &self,
            _: Request<pdpb::GetGcSafePointRequest>,
        ) -> std::result::Result<Response<pdpb::GetGcSafePointResponse>, Status> {
            Ok(Response::new(pdpb::GetGcSafePointResponse {
                header: self.header(),
                safe_point: self.gc.load(Ordering::SeqCst),
            }))
        }
        async fn update_service_gc_safe_point(
            &self,
            _: Request<pdpb::UpdateServiceGcSafePointRequest>,
        ) -> std::result::Result<Response<pdpb::UpdateServiceGcSafePointResponse>, Status> {
            Err(Status::unimplemented(
                "snapshot reader must not create a GC lease",
            ))
        }
    }
    #[tonic::async_trait]
    impl tikvpb::tikv_server::Tikv for Node {
        async fn kv_scan_lock(
            &self,
            request: Request<kvrpcpb::ScanLockRequest>,
        ) -> Result<Response<kvrpcpb::ScanLockResponse>, Status> {
            if self.record_resolution.load(Ordering::SeqCst) {
                let request = request.into_inner();
                assert_eq!(request.max_version, 42);
                assert_eq!(
                    request.context.unwrap().api_version,
                    self.expected_codec.api_version()
                );
                self.scan_lock_calls.fetch_add(1, Ordering::SeqCst);
                return Ok(Response::new(kvrpcpb::ScanLockResponse::default()));
            }
            Err(Status::unimplemented(
                "snapshot fixture must not resolve locks",
            ))
        }
        async fn kv_check_txn_status(
            &self,
            _: Request<kvrpcpb::CheckTxnStatusRequest>,
        ) -> Result<Response<kvrpcpb::CheckTxnStatusResponse>, Status> {
            Err(Status::unimplemented(
                "snapshot fixture must not resolve locks",
            ))
        }
        async fn kv_check_secondary_locks(
            &self,
            _: Request<kvrpcpb::CheckSecondaryLocksRequest>,
        ) -> Result<Response<kvrpcpb::CheckSecondaryLocksResponse>, Status> {
            Err(Status::unimplemented(
                "snapshot fixture must not resolve locks",
            ))
        }
        async fn kv_resolve_lock(
            &self,
            _: Request<kvrpcpb::ResolveLockRequest>,
        ) -> Result<Response<kvrpcpb::ResolveLockResponse>, Status> {
            Err(Status::unimplemented(
                "snapshot fixture must not resolve locks",
            ))
        }
        async fn kv_pessimistic_rollback(
            &self,
            _: Request<kvrpcpb::PessimisticRollbackRequest>,
        ) -> Result<Response<kvrpcpb::PessimisticRollbackResponse>, Status> {
            Err(Status::unimplemented(
                "snapshot fixture must not resolve locks",
            ))
        }
        async fn kv_scan(
            &self,
            request: Request<kvrpcpb::ScanRequest>,
        ) -> std::result::Result<Response<kvrpcpb::ScanResponse>, Status> {
            let request = request.into_inner();
            assert!(matches!(request.version, 41 | 42));
            let byte_limit = self.record_limit.load(Ordering::SeqCst);
            if byte_limit > 0 {
                if request.limit as usize > byte_limit {
                    return Err(Status::resource_exhausted("record page byte limit"));
                }
            } else {
                assert_eq!(request.limit, 128);
            }
            let context = request.context.unwrap();
            assert_eq!(context.region_epoch.unwrap().version, 3);
            assert_eq!(context.peer.unwrap().store_id, 1);
            assert!(context.not_fill_cache);
            assert_eq!(context.api_version, self.expected_codec.api_version());
            assert_eq!(context.keyspace_id, self.expected_codec.id().unwrap_or(0));
            let mut response = kvrpcpb::ScanResponse::default();
            let call = self.calls.fetch_add(1, Ordering::SeqCst);
            if call == 3 {
                if let Some(gate) = &self.scan_gate {
                    gate.0.notify_one();
                    gate.1.notified().await;
                }
            }
            if self.unknown_error {
                use prost::Message;
                let error = kvrpcpb::KeyError::decode(&b"\x22\x00"[..]).unwrap();
                response.pairs.push(kvrpcpb::KvPair {
                    error: Some(error),
                    ..Default::default()
                });
            } else if call == 0 {
                response.region_error = Some(kvrpcpb::RegionError {
                    message: "epoch changed".into(),
                });
            } else if call == 1 {
                response.pairs.push(self.pairs[0].clone());
                response.pairs.push(kvrpcpb::KvPair {
                    error: Some(kvrpcpb::KeyError {
                        locked: Some(kvrpcpb::LockInfo {
                            lock_version: 30,
                            lock_ttl: 100,
                            ..Default::default()
                        }),
                        ..Default::default()
                    }),
                    ..Default::default()
                });
            } else {
                assert!(request.start_key < request.end_key);
                assert_eq!(
                    context.region_id,
                    if request.start_key < self.split { 1 } else { 2 }
                );
                response.pairs = self
                    .pairs
                    .iter()
                    .filter(|p| p.key >= request.start_key && p.key < request.end_key)
                    .take(request.limit as usize)
                    .cloned()
                    .collect();
            }
            Ok(Response::new(response))
        }
    }
    async fn server(unknown_error: bool) -> Running {
        server_gated(unknown_error, None).await
    }
    async fn server_gated(
        unknown_error: bool,
        scan_gate: Option<Arc<(tokio::sync::Notify, tokio::sync::Notify)>>,
    ) -> Running {
        server_codec(unknown_error, scan_gate, crate::keyspace::Codec::default()).await
    }
    async fn server_codec(
        unknown_error: bool,
        scan_gate: Option<Arc<(tokio::sync::Notify, tokio::sync::Notify)>>,
        expected_codec: crate::keyspace::Codec,
    ) -> Running {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap().to_string();
        let prefix = hash_prefix(b"DBs");
        let pairs = (0..270)
            .map(|i| {
                let mut key = prefix.clone();
                key.extend(codec::comparable(format!("DB:{i:03}").as_bytes()));
                kvrpcpb::KvPair {
                    key: expected_codec.encode_key(&key).into_owned(),
                    value: format!("value-{i}").into_bytes(),
                    error: None,
                }
            })
            .collect::<Vec<_>>();
        let split = pairs[100].key.clone();
        let node = Node {
            address,
            cluster: listener.local_addr().unwrap().port() as u64,
            pairs: Arc::new(pairs),
            split,
            calls: Arc::new(AtomicUsize::new(0)),
            record_resolution: Arc::new(AtomicBool::new(false)),
            record_limit: Arc::new(AtomicUsize::new(0)),
            scan_lock_calls: Arc::new(AtomicUsize::new(0)),
            gc: Arc::new(AtomicU64::new(0)),
            published: Arc::new(AtomicU64::new(0)),
            unknown_error,
            expected_codec,
            scan_gate,
        };
        let (sender, receiver) = mpsc::channel(8);
        let accept = tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                if sender.send(Ok::<_, std::io::Error>(stream)).await.is_err() {
                    break;
                }
            }
        });
        let service = node.clone();
        let rpc = tokio::spawn(async move {
            Server::builder()
                .add_service(pdpb::pd_server::PdServer::new(service.clone()))
                .add_service(crate::etcdserverpb::kv_server::KvServer::new(
                    service.clone(),
                ))
                .add_service(tikvpb::tikv_server::TikvServer::new(service))
                .serve_with_incoming(ReceiverStream::new(receiver))
                .await
                .unwrap();
        });
        Running {
            node,
            tasks: vec![accept, rpc],
        }
    }
    #[tokio::test]
    async fn snapshot_pages_retry_regions_and_locks_without_skipping_or_exposing_rows() {
        let server = server(false).await;
        let pd = Pd::connect(&format!("http://{}", server.node.address))
            .await
            .unwrap();
        let mut snapshot = Snapshot::open(pd.clone(), 42).await.unwrap();
        let pairs = tokio::time::timeout(Duration::from_secs(5), snapshot.hash(b"DBs"))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(pairs.len(), 270);
        for (i, (field, value)) in pairs.into_iter().enumerate() {
            assert_eq!(field, format!("DB:{i:03}").as_bytes());
            assert_eq!(value, format!("value-{i}").as_bytes());
        }
        server.node.published.store(43, Ordering::SeqCst);
        pd.metadata_visibility().refresh().await.unwrap();
        assert!(snapshot
            .hash(b"DBs")
            .await
            .unwrap_err()
            .to_string()
            .contains("garbage collected"));
        assert!(server.node.calls.load(Ordering::SeqCst) >= 6);
    }
    #[tokio::test]
    async fn record_snapshot_pages_adapt_size_resolve_locks_and_keep_every_key_once() {
        let server = server(false).await;
        server.node.record_resolution.store(true, Ordering::SeqCst);
        server.node.record_limit.store(32, Ordering::SeqCst);
        let pd = Pd::connect(&format!("http://{}", server.node.address))
            .await
            .unwrap();
        let mut snapshot = Snapshot::open(pd.clone(), 42).await.unwrap();
        let prefix = hash_prefix(b"DBs");
        let end = prefix_end(&prefix);
        let mut next = prefix;
        let mut rows = vec![];
        while next < end {
            let (page, limit) = tokio::time::timeout(
                Duration::from_secs(5),
                snapshot.page_inner(&next, &end, true),
            )
            .await
            .unwrap()
            .unwrap();
            if let Some(last) = page.last() {
                next = last.key.clone();
                next.push(0);
            } else {
                next = limit;
            }
            rows.extend(page);
        }
        assert_eq!(rows.len(), 270);
        assert_eq!(server.node.scan_lock_calls.load(Ordering::SeqCst), 1);
        for (actual, expected) in rows.iter().zip(server.node.pairs.iter()) {
            assert_eq!(
                (&actual.key, &actual.value),
                (&expected.key, &expected.value)
            );
        }
        server.node.published.store(43, Ordering::SeqCst);
        pd.metadata_visibility().refresh().await.unwrap();
        assert!(snapshot
            .page_inner(&hash_prefix(b"DBs"), &end, true)
            .await
            .unwrap_err()
            .to_string()
            .contains("garbage collected"));
    }

    #[tokio::test]
    async fn record_snapshot_rejects_a_codec_unbound_to_its_source_before_io() {
        let server = server(false).await;
        let pd = Pd::connect(&format!("http://{}", server.node.address))
            .await
            .unwrap();
        let mut snapshot = Snapshot::with_codec(pd, 42, crate::keyspace::Codec::txn(7).unwrap())
            .await
            .unwrap();
        let prefix = hash_prefix(b"DBs");
        assert!(snapshot
            .record_page(&prefix, &prefix_end(&prefix))
            .await
            .unwrap_err()
            .to_string()
            .contains("keyspace differs"));
        assert_eq!(server.node.calls.load(Ordering::SeqCst), 0);
    }
    #[tokio::test]
    async fn unknown_key_error_presence_is_not_mistaken_for_an_empty_success() {
        let server = server(true).await;
        let pd = Pd::connect(&format!("http://{}", server.node.address))
            .await
            .unwrap();
        let mut snapshot = Snapshot::open(pd, 42).await.unwrap();
        assert!(snapshot
            .hash(b"DBs")
            .await
            .unwrap_err()
            .to_string()
            .contains("key error"));
    }
    #[tokio::test]
    async fn cached_visibility_rejection_precedes_scan_key_errors() {
        let server = server(true).await;
        let pd = Pd::connect(&format!("http://{}", server.node.address))
            .await
            .unwrap();
        server.node.published.store(43, Ordering::SeqCst);
        pd.metadata_visibility().refresh().await.unwrap();
        let mut snapshot = Snapshot::open(pd, 42).await.unwrap();
        let error = snapshot.hash(b"DBs").await.unwrap_err().to_string();
        assert!(error.contains("garbage collected"), "{error}");
        assert!(!error.contains("key error"));
        assert_eq!(server.node.calls.load(Ordering::SeqCst), 1);
    }
    #[tokio::test]
    async fn publication_during_an_inflight_scan_rejects_the_whole_catalog() {
        let gate = Arc::new((tokio::sync::Notify::new(), tokio::sync::Notify::new()));
        let server = server_gated(false, Some(gate.clone())).await;
        let pd = Pd::connect(&format!("http://{}", server.node.address))
            .await
            .unwrap();
        let mut snapshot = Snapshot::open(pd.clone(), 42).await.unwrap();
        let reading = tokio::spawn(async move { snapshot.hash(b"DBs").await });
        tokio::time::timeout(Duration::from_secs(5), gate.0.notified())
            .await
            .unwrap();
        assert_eq!(server.node.calls.load(Ordering::SeqCst), 4);
        server.node.published.store(43, Ordering::SeqCst);
        pd.metadata_visibility().refresh().await.unwrap();
        gate.1.notify_one();
        let error = tokio::time::timeout(Duration::from_secs(5), reading)
            .await
            .unwrap()
            .unwrap()
            .unwrap_err();
        assert!(error.to_string().contains("garbage collected"), "{error:#}");
    }
    #[tokio::test]
    async fn snapshot_visibility_uses_shared_saved_point_after_scan_not_pd_global_at_open() {
        let server = server(false).await;
        let pd = Pd::connect(&format!("http://{}", server.node.address))
            .await
            .unwrap();
        Snapshot::open(pd.clone(), 0).await.unwrap();
        server.node.gc.store(100, Ordering::SeqCst);
        server.node.published.store(42, Ordering::SeqCst);
        // Construction performs no visibility check or metadata scan.
        let mut old = Snapshot::open(pd.clone(), 41).await.unwrap();
        assert_eq!(server.node.calls.load(Ordering::SeqCst), 0);
        pd.metadata_visibility().refresh().await.unwrap();
        let mut equal = Snapshot::open(pd.clone(), 42).await.unwrap();
        assert_eq!(equal.hash(b"DBs").await.unwrap().len(), 270);
        assert!(old
            .hash(b"DBs")
            .await
            .unwrap_err()
            .to_string()
            .contains("garbage collected"));
        assert_eq!(Snapshot::open(pd, u64::MAX).await.unwrap().ts, u64::MAX);
        assert!(server.node.calls.load(Ordering::SeqCst) > 0);
    }
    #[tokio::test]
    async fn keyspace_metadata_pages_retry_regions_and_locks_without_losing_prefixes() {
        for id in [0, 1, 0xfffffe, 0xffffff] {
            let codec = crate::keyspace::Codec::txn(id).unwrap();
            let server = server_codec(false, None, codec).await;
            let pd = Pd::connect(&format!("http://{}", server.node.address))
                .await
                .unwrap();
            let mut snapshot = Snapshot::with_codec(pd, 42, codec).await.unwrap();
            let pairs = tokio::time::timeout(Duration::from_secs(3), snapshot.hash(b"DBs"))
                .await
                .unwrap()
                .unwrap();
            assert_eq!(pairs.len(), 270);
            for (i, (field, value)) in pairs.into_iter().enumerate() {
                assert_eq!(field, format!("DB:{i:03}").as_bytes());
                assert_eq!(value, format!("value-{i}").as_bytes());
            }
            assert!(server.node.calls.load(Ordering::SeqCst) >= 6);
        }
    }

    #[tokio::test]
    #[ignore = "requires the genuine owned NextGen PD/CSE/TiDB stack"]
    async fn native_keyspace_metadata_mvcc_and_system_isolation() {
        use sqlx::{Connection, Executor};
        let endpoint = std::env::var("TICDC_TEST_NEXTGEN_PD").unwrap();
        let upstream = std::env::var("TICDC_TEST_NEXTGEN_SQL").unwrap();
        let mut pd = Pd::connect(&endpoint).await.unwrap();
        let http = reqwest::Client::new();
        let mut sql = sqlx::MySqlConnection::connect(&upstream).await.unwrap();
        let version: String = sqlx::query_scalar("SELECT tidb_version()")
            .fetch_one(&mut sql)
            .await
            .unwrap();
        assert!(version.contains("Kernel Type: Next Generation"));
        sql.execute("CREATE DATABASE x201_keyspace_probe")
            .await
            .unwrap();
        sql.execute("CREATE TABLE x201_keyspace_probe.t (id INT PRIMARY KEY, v VARCHAR(16))")
            .await
            .unwrap();
        let now = pd.tso().await.unwrap();
        let before = (now.0 as u64) << 18 | now.1 as u64;
        sql.execute("ALTER TABLE x201_keyspace_probe.t ADD COLUMN c INT DEFAULT 7")
            .await
            .unwrap();
        let now = pd.tso().await.unwrap();
        let after = (now.0 as u64) << 18 | now.1 as u64;
        assert!(after > before);
        let mut codecs = Vec::new();
        for name in ["keyspace1", "SYSTEM"] {
            let meta: serde_json::Value = http
                .get(format!("{endpoint}/pd/api/v2/keyspaces/{name}"))
                .send()
                .await
                .unwrap()
                .error_for_status()
                .unwrap()
                .json()
                .await
                .unwrap();
            assert_eq!(meta["name"], name);
            assert_eq!(meta["state"], "ENABLED");
            codecs.push(crate::keyspace::Codec::txn(meta["id"].as_u64().unwrap() as u32).unwrap());
        }
        assert_ne!(codecs[0].id(), codecs[1].id());
        let mut user = Snapshot::with_codec(pd.clone(), before, codecs[0])
            .await
            .unwrap();
        let databases = user.hash(b"DBs").await.unwrap();
        let decode = |value: &[u8]| serde_json::from_slice::<serde_json::Value>(value).unwrap();
        let db = databases
            .iter()
            .map(|(_, v)| decode(v))
            .find(|v| v["db_name"]["L"] == "x201_keyspace_probe")
            .unwrap();
        let hash = format!("DB:{}", db["id"].as_i64().unwrap());
        let old = user.hash(hash.as_bytes()).await.unwrap();
        let table = old
            .iter()
            .filter(|(k, _)| k.starts_with(b"Table:"))
            .map(|(_, v)| decode(v))
            .find(|v| v["name"]["L"] == "t")
            .unwrap();
        assert_eq!(table["cols"].as_array().unwrap().len(), 2);
        let mut user_after = Snapshot::with_codec(pd.clone(), after, codecs[0])
            .await
            .unwrap();
        let new = user_after.hash(hash.as_bytes()).await.unwrap();
        let changed = new
            .iter()
            .filter(|(k, _)| k.starts_with(b"Table:"))
            .map(|(_, v)| decode(v))
            .find(|v| v["name"]["L"] == "t")
            .unwrap();
        assert_eq!(table["id"], changed["id"]);
        assert_eq!(changed["cols"].as_array().unwrap().len(), 3);
        let mut system = Snapshot::with_codec(pd, after, codecs[1]).await.unwrap();
        let system_dbs = system.hash(b"DBs").await.unwrap();
        assert!(!system_dbs.is_empty());
        assert!(system_dbs
            .iter()
            .all(|(_, v)| decode(v)["db_name"]["L"] != "x201_keyspace_probe"));
        println!("NEXTGEN_METADATA_MVCC_ISOLATION user_id={:?} system_id={:?} before={} after={} table_id={} user_databases={} system_databases={}",codecs[0].id(),codecs[1].id(),before,after,table["id"],databases.len(),system_dbs.len());
    }
}
