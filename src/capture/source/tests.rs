    #[path = "tests/cached_ddl_pump_test.rs"]
    mod cached_ddl_pump_test;
    #[path = "tests/scoped_source_test.rs"]
    mod scoped_source_test;
    #[path = "tests/whole_layout_growth_test.rs"]
    mod whole_layout_growth_test;
    use super::*;
    use crate::cdcpb::event::{Entries, LogType, Row};

    fn raw_area_flow() -> Flow {
        Flow {
            readers: None,
            scheduling: Default::default(),
            collector: None,
            limit: Arc::new(Semaphore::new(10)),
            bytes: 10,
            stats: Arc::default(),
            raw_pause: Arc::default(),
        }
    }
    #[test]
    fn raw_area_thresholds_match_native_puller_feedback() {
        let samples: Vec<serde_json::Value> =
            serde_json::from_str(include_str!("../../../tests/fixtures/puller-area-native.json"))
                .unwrap();
        assert_eq!(samples.len(), 90);
        for sample in samples {
            assert_eq!(
                raw_area_feedback(
                    sample["paused"].as_bool().unwrap(),
                    sample["pending"].as_u64().unwrap(),
                    sample["budget"].as_u64().unwrap().try_into().unwrap(),
                ),
                (
                    sample["pause"].as_bool().unwrap(),
                    sample["resume"].as_bool().unwrap()
                ),
                "{sample}"
            );
        }
    }
    #[tokio::test]
    async fn raw_area_hysteresis_blocks_every_store_until_strictly_below_half() {
        let flow = raw_area_flow();
        let first = flow.raw_charge(5, std::future::ready(false)).await.unwrap();
        let second = flow.raw_charge(3, std::future::ready(false)).await.unwrap();
        assert_eq!(*flow.raw_pause.lock().await, Some(6));
        let peer = flow.clone();
        let next = peer.raw_charge(1, std::future::ready(false));
        tokio::pin!(next);
        assert!(tokio::time::timeout(Duration::from_millis(30), &mut next)
            .await
            .is_err());
        drop(second);
        // Exactly 50% is still paused; the waiter does not consume a byte charge.
        assert!(tokio::time::timeout(Duration::from_millis(30), &mut next)
            .await
            .is_err());
        assert_eq!(flow.stats.queued_bytes.load(Ordering::Relaxed), 5);
        drop(first);
        let admitted = tokio::time::timeout(Duration::from_secs(1), next)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(flow.stats.queued_bytes.load(Ordering::Relaxed), 1);
        assert_eq!(flow.limit.available_permits(), 9);
        drop(admitted);
        assert_eq!(flow.stats.queued_bytes.load(Ordering::Relaxed), 0);
    }
    #[tokio::test]
    async fn raw_area_injected_pause_requires_a_real_pending_size_decrease() {
        let flow = raw_area_flow();
        let held = flow.raw_charge(3, std::future::ready(true)).await.unwrap();
        assert_eq!(*flow.raw_pause.lock().await, Some(8));
        let next = flow.raw_charge(1, std::future::ready(false));
        tokio::pin!(next);
        assert!(tokio::time::timeout(Duration::from_millis(30), &mut next)
            .await
            .is_err());
        assert_eq!(flow.stats.queued_bytes.load(Ordering::Relaxed), 3);
        drop(held);
        let admitted = tokio::time::timeout(Duration::from_secs(1), next)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(flow.limit.available_permits(), 9);
        drop(admitted);
    }
    #[tokio::test]
    async fn raw_area_cancel_restores_probe_and_injection_permits_and_accounting() {
        let flow = raw_area_flow();
        let held = flow.raw_charge(8, std::future::ready(false)).await.unwrap();
        let peer = flow.clone();
        let mut wait =
            tokio::spawn(async move { peer.raw_charge(1, std::future::ready(false)).await });
        assert!(tokio::time::timeout(Duration::from_millis(30), &mut wait)
            .await
            .is_err());
        wait.abort();
        assert!(matches!(wait.await, Err(error) if error.is_cancelled()));
        assert_eq!(flow.limit.available_permits(), 2);
        assert_eq!(flow.stats.queued_bytes.load(Ordering::Relaxed), 8);
        drop(held);
        let started = Arc::new(tokio::sync::Notify::new());
        let notify = started.clone();
        let peer = flow.clone();
        let wait = tokio::spawn(async move {
            peer.raw_charge(2, async {
                notify.notify_one();
                std::future::pending::<bool>().await
            })
            .await
        });
        tokio::time::timeout(Duration::from_secs(1), started.notified())
            .await
            .unwrap();
        assert_eq!(flow.stats.queued_bytes.load(Ordering::Relaxed), 2);
        wait.abort();
        assert!(matches!(wait.await, Err(error) if error.is_cancelled()));
        assert_eq!(flow.limit.available_permits(), 10);
        assert_eq!(flow.stats.queued_bytes.load(Ordering::Relaxed), 0);
        let next = flow.raw_charge(1, std::future::ready(false)).await.unwrap();
        assert_eq!(flow.limit.available_permits(), 9);
        drop(next);
    }
    #[tokio::test]
    async fn raw_area_oversized_frame_is_exclusive_and_allows_progress_after_release() {
        let flow = raw_area_flow();
        let held = flow
            .raw_charge(20, std::future::ready(false))
            .await
            .unwrap();
        assert_eq!(flow.stats.queued_bytes.load(Ordering::Relaxed), 20);
        assert_eq!(flow.limit.available_permits(), 0);
        let next = flow.raw_charge(1, std::future::ready(false));
        tokio::pin!(next);
        assert!(tokio::time::timeout(Duration::from_millis(30), &mut next)
            .await
            .is_err());
        drop(held);
        let admitted = tokio::time::timeout(Duration::from_secs(1), next)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(flow.stats.queued_bytes.load(Ordering::Relaxed), 1);
        assert_eq!(flow.limit.available_permits(), 9);
        drop(admitted);
    }

    type Frames = mpsc::Receiver<Result<cdcpb::ChangeDataEvent, tonic::Status>>;
    #[derive(Clone, Default)]
    struct PdState {
        topology: Arc<tokio::sync::Mutex<Vec<Subscription>>>,
        unavailable: Arc<std::sync::atomic::AtomicBool>,
        leader: Arc<std::sync::Mutex<String>>,
        forwarded: Arc<std::sync::Mutex<Vec<String>>>,
        lookup_gate: Arc<tokio::sync::Mutex<Option<Arc<tokio::sync::Notify>>>>,
        lookup_calls: Arc<std::sync::atomic::AtomicUsize>,
        member_calls: Arc<std::sync::atomic::AtomicUsize>,
        gc_actual: Arc<std::sync::atomic::AtomicU64>,
        gc_service_actual: Arc<std::sync::atomic::AtomicU64>,
        gc_points: Arc<std::sync::Mutex<Vec<u64>>>,
    }
    fn pd_header() -> Option<pdpb::ResponseHeader> {
        Some(pdpb::ResponseHeader {
            cluster_id: 42,
            error: None,
        })
    }
    #[derive(Clone)]
    struct Rpc {
        requests: mpsc::Sender<cdcpb::ChangeDataRequest>,
        responses: Arc<tokio::sync::Mutex<VecDeque<Frames>>>,
        pd: PdState,
        closed: Arc<std::sync::atomic::AtomicUsize>,
    }
    #[tonic::async_trait]
    impl pdpb::pd_server::Pd for Rpc {
        type TsoStream = ReceiverStream<Result<pdpb::TsoResponse, tonic::Status>>;
        async fn tso(
            &self,
            request: tonic::Request<tonic::Streaming<pdpb::TsoRequest>>,
        ) -> Result<tonic::Response<Self::TsoStream>, tonic::Status> {
            let forwarded = request
                .metadata()
                .get("pd-forwarded-host")
                .unwrap()
                .to_str()
                .unwrap()
                .to_owned();
            assert_eq!(forwarded, *self.pd.leader.lock().unwrap());
            self.pd.forwarded.lock().unwrap().push(forwarded);
            let mut requests = request.into_inner();
            let request = requests.message().await?.unwrap();
            assert_eq!(request.header.unwrap().cluster_id, 42);
            assert_eq!(request.count, 1);
            let (tx, rx) = mpsc::channel(1);
            let response = pdpb::TsoResponse {
                header: pd_header(),
                count: 1,
                timestamp: Some(pdpb::Timestamp {
                    physical: 1,
                    logical: 2,
                    suffix_bits: 0,
                }),
            };
            tokio::spawn(async move {
                // PD followers dispatch TSO asynchronously. A client half-close
                // can finish the RPC before that dispatch returns its response.
                tokio::select! {
                    _ = requests.message() => {},
                    _ = tokio::time::sleep(Duration::from_millis(20)) => {
                        let _ = tx.send(Ok(response)).await;
                    },
                }
            });
            Ok(tonic::Response::new(ReceiverStream::new(rx)))
        }
        async fn get_members(
            &self,
            _: tonic::Request<pdpb::GetMembersRequest>,
        ) -> Result<tonic::Response<pdpb::GetMembersResponse>, tonic::Status> {
            self.pd.member_calls.fetch_add(1, Ordering::SeqCst);
            if self.pd.unavailable.load(Ordering::SeqCst) {
                return Err(tonic::Status::unavailable("PD unavailable"));
            }
            Ok(tonic::Response::new(pdpb::GetMembersResponse {
                members: Vec::new(),
                header: pd_header(),
                leader: Some(pdpb::Member {
                    client_urls: vec![self.pd.leader.lock().unwrap().clone()],
                }),
            }))
        }
        async fn get_region(
            &self,
            request: tonic::Request<pdpb::GetRegionRequest>,
        ) -> Result<tonic::Response<pdpb::GetRegionResponse>, tonic::Status> {
            self.pd.lookup_calls.fetch_add(1, Ordering::SeqCst);
            if self.pd.unavailable.load(Ordering::SeqCst) {
                return Err(tonic::Status::unavailable("PD unavailable"));
            }
            let gate = self.pd.lookup_gate.lock().await.clone();
            if let Some(gate) = gate {
                gate.notified().await;
            }
            let request = request.into_inner();
            assert_eq!(request.header.unwrap().cluster_id, 42);
            let topology = self.pd.topology.lock().await;
            let region = topology
                .iter()
                .find(|s| {
                    s.region.start_key <= request.region_key
                        && (s.region.end_key.is_empty() || request.region_key < s.region.end_key)
                })
                .ok_or_else(|| tonic::Status::not_found("region"))?;
            Ok(tonic::Response::new(pdpb::GetRegionResponse {
                header: pd_header(),
                region: Some(region.region.clone()),
                leader: Some(metapb::Peer {
                    id: region.region.id,
                    store_id: region.region.id,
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
            request: tonic::Request<pdpb::GetStoreRequest>,
        ) -> Result<tonic::Response<pdpb::GetStoreResponse>, tonic::Status> {
            let id = request.into_inner().store_id;
            let topology = self.pd.topology.lock().await;
            let store = topology
                .iter()
                .find(|s| s.region.id == id)
                .ok_or_else(|| tonic::Status::not_found("store"))?;
            Ok(tonic::Response::new(pdpb::GetStoreResponse {
                header: pd_header(),
                store: Some(metapb::Store {
                    id,
                    address: store.address.clone(),
                    ..Default::default()
                }),
            }))
        }
        async fn get_region_by_id(
            &self,
            _: tonic::Request<crate::pdpb::GetRegionByIdRequest>,
        ) -> Result<tonic::Response<crate::pdpb::GetRegionResponse>, tonic::Status> {
            Err(tonic::Status::unimplemented(
                "fixture does not resolve locks",
            ))
        }
        async fn get_gc_safe_point(
            &self,
            request: tonic::Request<pdpb::GetGcSafePointRequest>,
        ) -> Result<tonic::Response<pdpb::GetGcSafePointResponse>, tonic::Status> {
            if !self.gc_forwarded(request.metadata()) {
                return Err(tonic::Status::unavailable("not leader"));
            }
            assert_eq!(request.into_inner().header.unwrap().cluster_id, 42);
            Ok(tonic::Response::new(pdpb::GetGcSafePointResponse {
                header: pd_header(),
                safe_point: self.pd.gc_actual.load(Ordering::SeqCst).max(1),
            }))
        }
        async fn update_service_gc_safe_point(
            &self,
            request: tonic::Request<pdpb::UpdateServiceGcSafePointRequest>,
        ) -> Result<tonic::Response<pdpb::UpdateServiceGcSafePointResponse>, tonic::Status>
        {
            if !self.gc_forwarded(request.metadata()) {
                return Err(tonic::Status::unavailable("not leader"));
            }
            let request = request.into_inner();
            assert_eq!(request.header.unwrap().cluster_id, 42);
            self.pd.gc_points.lock().unwrap().push(request.safe_point);
            Ok(tonic::Response::new(
                pdpb::UpdateServiceGcSafePointResponse {
                    header: pd_header(),
                    min_safe_point: request
                        .safe_point
                        .max(self.pd.gc_service_actual.load(Ordering::SeqCst)),
                    ..Default::default()
                },
            ))
        }
    }
    impl Rpc {
        fn gc_forwarded(&self, metadata: &tonic::metadata::MetadataMap) -> bool {
            let forwarded = metadata
                .get("pd-forwarded-host")
                .and_then(|v| v.to_str().ok());
            let leader = self.pd.leader.lock().unwrap();
            if forwarded != Some(leader.as_str()) {
                return false;
            }
            self.pd.forwarded.lock().unwrap().push(leader.clone());
            true
        }
    }
    #[tonic::async_trait]
    impl cdcpb::change_data_server::ChangeData for Rpc {
        type EventFeedStream = ReceiverStream<Result<cdcpb::ChangeDataEvent, tonic::Status>>;
        type EventFeedV2Stream = Self::EventFeedStream;
        async fn event_feed(
            &self,
            _: tonic::Request<tonic::Streaming<cdcpb::ChangeDataRequest>>,
        ) -> Result<tonic::Response<Self::EventFeedStream>, tonic::Status> {
            Err(tonic::Status::unimplemented("test requires EventFeedV2"))
        }
        async fn event_feed_v2(
            &self,
            request: tonic::Request<tonic::Streaming<cdcpb::ChangeDataRequest>>,
        ) -> Result<tonic::Response<Self::EventFeedV2Stream>, tonic::Status> {
            assert_eq!(
                request.metadata().get("features").unwrap(),
                "stream-multiplexing"
            );
            let mut stream = request.into_inner();
            let requests = self.requests.clone();
            let closed = self.closed.clone();
            tokio::spawn(async move {
                while let Ok(Some(request)) = stream.message().await {
                    if requests.send(request).await.is_err() {
                        break;
                    }
                }
                closed.fetch_add(1, Ordering::SeqCst);
            });
            Ok(tonic::Response::new(ReceiverStream::new(
                self.responses
                    .lock()
                    .await
                    .pop_front()
                    .ok_or_else(|| tonic::Status::unavailable("no fixture stream"))?,
            )))
        }
    }
    pub(crate) struct Wire {
        pub(crate) address: String,
        requests: mpsc::Receiver<cdcpb::ChangeDataRequest>,
        responses: mpsc::Sender<Result<cdcpb::ChangeDataEvent, tonic::Status>>,
        response_streams: Arc<tokio::sync::Mutex<VecDeque<Frames>>>,
        pd: PdState,
        closed: Arc<std::sync::atomic::AtomicUsize>,
        _tasks: JoinSet<()>,
    }
    impl Wire {
        async fn request(&mut self) -> cdcpb::ChangeDataRequest {
            tokio::time::timeout(Duration::from_secs(5), self.requests.recv())
                .await
                .unwrap()
                .unwrap()
        }
        async fn reconnect(
            &mut self,
        ) -> mpsc::Sender<Result<cdcpb::ChangeDataEvent, tonic::Status>> {
            let (tx, rx) = mpsc::channel(8);
            self.response_streams.lock().await.push_back(rx);
            std::mem::replace(&mut self.responses, tx)
        }
    }
    pub(crate) async fn wire() -> Wire {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap().to_string();
        let (accepted, incoming) = mpsc::channel(8);
        let (requests, requests_rx) = mpsc::channel(8);
        let (responses, responses_rx) = mpsc::channel(8);
        let response_streams = Arc::new(tokio::sync::Mutex::new(VecDeque::from([responses_rx])));
        let pd = PdState::default();
        let closed = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        *pd.leader.lock().unwrap() = "http://pd-leader:2379".into();
        let mut tasks = JoinSet::new();
        let streams = response_streams.clone();
        let rpc = Rpc {
            requests,
            responses: streams,
            pd: pd.clone(),
            closed: closed.clone(),
        };
        tasks.spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                // serve_with_incoming leaves TCP_NODELAY to the caller.
                stream.set_nodelay(true).unwrap();
                if accepted
                    .send(Ok::<_, std::io::Error>(stream))
                    .await
                    .is_err()
                {
                    break;
                }
            }
        });
        tasks.spawn(async move {
            tonic::transport::Server::builder()
                .add_service(pdpb::pd_server::PdServer::new(rpc.clone()))
                .add_service(crate::keyspacepb::keyspace_server::KeyspaceServer::new(
                    rpc.clone(),
                ))
                .add_service(
                    cdcpb::change_data_server::ChangeDataServer::new(rpc)
                        .max_encoding_message_size(1 << 28),
                )
                .serve_with_incoming(ReceiverStream::new(incoming))
                .await
                .unwrap();
        });
        Wire {
            address,
            requests: requests_rx,
            responses,
            response_streams,
            pd,
            closed,
            _tasks: tasks,
        }
    }
    #[tokio::test]
    async fn configured_request_queue_preserves_pending_registrations() {
        const NAME: &str =
            "source::tests::configured_request_queue_preserves_pending_registrations";
        const CHILD: &str = "TICDC_TEST_REQUEST_QUEUE_SIZE";
        let Ok(value) = std::env::var(CHILD) else {
            // The native option is process-local. Isolate each startup value
            // from the other tests instead of mutating a shared configuration.
            for value in ["32", "1", "0", "-7", "3"] {
                let output = tokio::task::spawn_blocking(move || {
                    std::process::Command::new(std::env::current_exe().unwrap())
                        .args([NAME, "--exact", "--nocapture", "--test-threads=1"])
                        .env(CHILD, value)
                        .output()
                        .unwrap()
                })
                .await
                .unwrap();
                assert!(
                    output.status.success(),
                    "queue={value}: {} {}",
                    String::from_utf8_lossy(&output.stdout),
                    String::from_utf8_lossy(&output.stderr)
                );
                assert!(String::from_utf8_lossy(&output.stdout)
                    .contains("test result: ok. 1 passed; 0 failed;"));
            }
            return;
        };
        let file =
            std::env::temp_dir().join(format!("puller-options-{}.toml", uuid::Uuid::new_v4()));
        std::fs::write(
            &file,
            format!("[debug.puller]\npending-region-request-queue-size={value}\n"),
        )
        .unwrap();
        let options = crate::server_options::Options::parse(&[
            "--config".into(),
            file.to_string_lossy().into_owned(),
        ])
        .unwrap()
        .unwrap();
        std::fs::remove_file(file).unwrap();
        options.puller.install().unwrap();
        let capacity = value.parse::<i64>().unwrap().max(1) as usize;
        let mut wire = wire().await;
        let _first_responses = wire.reconnect().await;
        let (mut puller, _sender, root) = isolated().await;
        let (mut peer, _peer_sender, peer_root) = isolated().await;
        for id in 1..=4 {
            puller
                .queue_request(
                    &wire.address,
                    cdcpb::ChangeDataRequest {
                        region_id: id,
                        request_id: id,
                        ..Default::default()
                    },
                )
                .unwrap();
            peer.queue_request(
                &wire.address,
                cdcpb::ChangeDataRequest {
                    region_id: id + 100,
                    request_id: id + 100,
                    ..Default::default()
                },
            )
            .unwrap();
        }
        puller.pump_requests();
        peer.pump_requests();
        let store = &puller.stores[&wire.address];
        let peer_store = &peer.stores[&wire.address];
        let budget = store.budget.clone();
        assert!(Arc::ptr_eq(&budget, &peer_store.budget));
        assert_eq!(store.sender.max_capacity(), capacity);
        assert_eq!(
            store
                .pending
                .iter()
                .map(|request| request.region_id)
                .collect::<Vec<_>>(),
            ((capacity.min(4) + 1) as u64..=4).collect::<Vec<_>>()
        );
        assert_eq!(
            peer_store.pending.len(),
            4 - capacity.saturating_sub(4).min(4)
        );
        assert_eq!(budget.available_permits(), capacity.saturating_sub(8));
        let mut first = Vec::new();
        let mut second = Vec::new();
        for _ in 0..8 {
            let request = wire.request().await;
            assert_eq!(request.region_id, request.request_id);
            if request.region_id < 100 {
                first.push(request.region_id);
            } else {
                second.push(request.region_id);
            }
            puller.pump_requests();
            peer.pump_requests();
        }
        assert_eq!(first, vec![1, 2, 3, 4]);
        assert_eq!(second, vec![101, 102, 103, 104]);
        assert_eq!(budget.available_permits(), capacity);
        assert!(puller.stores[&wire.address].pending.is_empty());
        assert!(peer.stores[&wire.address].pending.is_empty());
        drop(puller);
        drop(peer);
        drop(wire);
        std::fs::remove_dir_all(root).unwrap();
        std::fs::remove_dir_all(peer_root).unwrap();
    }
    #[tokio::test]
    async fn cancelling_request_stream_releases_queued_store_budget_before_body_drop() {
        let budget = Arc::new(Semaphore::new(2));
        let (sender, receiver) = mpsc::channel(2);
        for id in 1..=2 {
            sender
                .try_send(StoreRequest {
                    request: cdcpb::ChangeDataRequest {
                        region_id: id,
                        ..Default::default()
                    },
                    _queued: budget.clone().try_acquire_owned().unwrap(),
                })
                .unwrap();
        }
        assert_eq!(budget.available_permits(), 0);
        let (close, cancelled) = tokio::sync::oneshot::channel();
        let mut body = Requests {
            receiver: Some(receiver),
            cancelled,
        };
        close.send(()).unwrap();
        assert!(tokio_stream::StreamExt::next(&mut body).await.is_none());
        assert!(body.receiver.is_none());
        assert!(tokio_stream::StreamExt::next(&mut body).await.is_none());
        assert_eq!(budget.available_permits(), 2);
        assert!(sender.is_closed());
    }
    #[tokio::test]
    async fn closed_request_channel_schedules_retry_before_inbound_failure() {
        let (mut puller, _sender, root) = with_regions(&[1]).await;
        let address = "127.0.0.1:20160";
        let subscription = puller.subscriptions.get_mut(&1).unwrap();
        subscription.address = address.into();
        subscription.request.request_id = 1;
        puller.last_request_id = 1;
        let (requests, receiver) = mpsc::channel(1);
        let task = puller._tasks.spawn(std::future::pending());
        puller.stores.insert(
            address.into(),
            StoreConnection {
                sender: requests,
                budget: Arc::new(Semaphore::new(1)),
                pending: VecDeque::new(),
                generation: 1,
                task,
            },
        );
        drop(receiver);

        puller.retry_due().await.unwrap();

        assert!(!puller.stores.contains_key(address));
        let subscription = &puller.subscriptions[&1];
        assert_eq!(subscription.request.request_id, 2);
        assert!(subscription.reload);
        assert!(subscription.retry_at.is_some());
        drop(puller);
        std::fs::remove_dir_all(root).unwrap();
    }

    async fn frontier(puller: &mut Puller, control: &mut crate::worker::Control, expected: u64) {
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if puller.next(control).await.unwrap() == Some(expected) {
                    break;
                }
            }
        })
        .await
        .unwrap();
    }
    fn entries(region: u64, request: u64, rows: Vec<Row>) -> cdcpb::Event {
        cdcpb::Event {
            region_id: region,
            request_id: request,
            event: Some(Event::Entries(Entries { entries: rows })),
        }
    }
    fn initialized() -> Row {
        Row {
            r#type: LogType::Initialized as i32,
            ..Default::default()
        }
    }
    fn committed(key: &[u8], ts: u64, value: &[u8]) -> Row {
        Row {
            r#type: LogType::Committed as i32,
            op_type: 1,
            start_ts: ts - 1,
            commit_ts: ts,
            key: key.to_vec(),
            value: value.to_vec(),
            ..Default::default()
        }
    }
    fn resolved(region: u64, request: u64, ts: u64) -> cdcpb::Event {
        cdcpb::Event {
            region_id: region,
            request_id: request,
            event: Some(Event::ResolvedTs(ts)),
        }
    }

    fn discovered(id: u64, start: &[u8], end: &[u8], wire: &Wire) -> Subscription {
        Subscription {
            region: metapb::Region {
                id,
                start_key: start.to_vec(),
                end_key: end.to_vec(),
                region_epoch: Some(metapb::RegionEpoch {
                    conf_ver: 1,
                    version: 2,
                }),
            },
            address: wire.address.clone(),
            start: start.to_vec(),
            end: end.to_vec(),
        }
    }
    async fn attach(puller: &mut Puller, wire: &mut Wire, id: u64, start: &[u8], end: &[u8]) {
        let subscription = puller.subscriptions.get_mut(&id).unwrap();
        subscription.address = wire.address.clone();
        subscription.request = cdcpb::ChangeDataRequest {
            region_id: id,
            request_id: id,
            checkpoint_ts: 10,
            region_epoch: Some(metapb::RegionEpoch {
                conf_ver: 1,
                version: 1,
            }),
            start_key: start.to_vec(),
            end_key: end.to_vec(),
            ..puller.template.clone()
        };
        let request = subscription.request.clone();
        puller.queue_request(&wire.address, request).unwrap();
        puller.pump_requests();
        assert_eq!(wire.request().await.region_id, id);
    }
    async fn send(wire: &Wire, events: Vec<cdcpb::Event>) {
        wire.responses
            .send(Ok(cdcpb::ChangeDataEvent {
                events,
                resolved_ts: None,
            }))
            .await
            .unwrap();
    }
    fn region_error(id: u64, request_id: u64, error: cdcpb::Error) -> cdcpb::Event {
        cdcpb::Event {
            region_id: id,
            request_id,
            event: Some(Event::Error(error)),
        }
    }
    async fn registration(
        wire: &mut Wire,
        puller: &mut Puller,
        control: &mut crate::worker::Control,
    ) -> cdcpb::ChangeDataRequest {
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                while let Ok(request) = wire.requests.try_recv() {
                    if request.register.is_some() {
                        return request;
                    }
                    assert!(request.deregister.is_some());
                }
                puller.next(control).await.unwrap();
            }
        })
        .await
        .unwrap()
    }

    #[tokio::test]
    async fn a_blocked_parallel_child_never_renews_its_obsolete_root_gc_point() {
        let wire = wire().await;
        let mut pd = Pd::connect(&format!("http://{}", wire.address))
            .await
            .unwrap();
        let (_parent_stop, mut parent) = crate::worker::Control::new(String::new());
        let (_child_stop, mut child) = crate::worker::Control::new(String::new());
        child.sql_writer.child = true;
        // The child still holds its launch-time root while the coordinator
        // has committed an earlier prefix and GC has progressed past it.
        tokio::time::sleep(Duration::from_millis(10_010)).await;
        parent.maintain(&mut pd, "parallel-gc", 40).await.unwrap();
        wire.pd.gc_actual.store(35, Ordering::SeqCst);
        child.maintain(&mut pd, "parallel-gc", 10).await.unwrap();
        assert_eq!(*wire.pd.gc_points.lock().unwrap(), [39]);
    }

    #[tokio::test]
    async fn tso_refreshes_the_forwarded_leader_without_bypassing_the_configured_endpoint() {
        let wire = wire().await;
        let mut pd = Pd::connect(&format!("http://{}", wire.address))
            .await
            .unwrap();
        assert_eq!(pd.tso().await.unwrap(), (1, 2));
        *wire.pd.leader.lock().unwrap() = "http://next-pd-leader:2379".into();
        assert_eq!(pd.tso().await.unwrap(), (1, 2));
        assert_eq!(
            *wire.pd.forwarded.lock().unwrap(),
            ["http://pd-leader:2379", "http://next-pd-leader:2379"]
        );
    }

    #[tokio::test]
    async fn span_lookups_are_bounded_and_coalesce_a_shared_region() {
        let wire = wire().await;
        *wire.pd.topology.lock().await = vec![discovered(1, b"r000", b"r040", &wire)];
        let gate = Arc::new(tokio::sync::Notify::new());
        *wire.pd.lookup_gate.lock().await = Some(gate.clone());
        let mut pd = Pd::connect(&format!("http://{}", wire.address))
            .await
            .unwrap();
        let spans = (0..40)
            .map(|i| {
                (
                    format!("r{i:03}").into_bytes(),
                    format!("r{:03}", i + 1).into_bytes(),
                )
            })
            .collect::<Vec<_>>();
        let lookup = tokio::spawn(async move { pd.regions_for_spans(&spans).await });
        tokio::time::timeout(Duration::from_secs(5), async {
            while wire.pd.lookup_calls.load(Ordering::SeqCst) < 16 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        tokio::time::sleep(Duration::from_millis(10)).await;
        assert_eq!(wire.pd.lookup_calls.load(Ordering::SeqCst), 16);
        *wire.pd.lookup_gate.lock().await = None;
        tokio::time::timeout(Duration::from_secs(5), async {
            while !lookup.is_finished() {
                gate.notify_waiters();
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .unwrap();
        let regions = lookup.await.unwrap().unwrap();
        assert_eq!(wire.pd.lookup_calls.load(Ordering::SeqCst), 40);
        assert_eq!(regions.len(), 1);
        assert_eq!(regions[0].start, b"r000");
        assert_eq!(regions[0].end, b"r040");
    }

    fn extension_table(id: i64) -> Table {
        let job: serde_json::Value =
            serde_json::from_str(include_str!("../../../tests/fixtures/add-column-job.json")).unwrap();
        let mut info = job["binlog"]["TableInfo"].clone();
        info["id"] = id.into();
        Table::from_value(&info, "test", &format!("t{id}")).unwrap()
    }

    #[test]
    fn subscription_identity_follows_physical_keys_and_old_value_interests() {
        let table = extension_table(1);
        let mut renamed = table.clone();
        renamed.db = "renamed_db".into();
        renamed.name = "renamed_table".into();
        renamed.qualified = "`renamed_db`.`renamed_table`".into();
        renamed.fingerprint.push_str("changed columns");
        assert!(same_subscriptions(std::slice::from_ref(&table), &[renamed]));
        for change in 0..5 {
            let mut changed = table.clone();
            match change {
                0 => changed.id += 1,
                1 => changed.physical.push(2),
                2 => changed.filtered_data = !changed.filtered_data,
                3 => changed.deferred_validation = !changed.deferred_validation,
                _ => changed.integer = !changed.integer,
            }
            assert!(!same_subscriptions(
                std::slice::from_ref(&table),
                &[changed]
            ));
        }
        assert!(!same_subscriptions(&[table], &[]));
        assert!(same_subscriptions(&[], &[]));
    }

    #[tokio::test]
    async fn logical_spans_in_one_region_keep_independent_rows_frontiers_and_retry_bounds() {
        let mut wire = wire().await;
        let mut pd = Pd::connect(&format!("http://{}", wire.address))
            .await
            .unwrap();
        let table = extension_table(1);
        let key = |n| [table.prefix.clone(), vec![n]].concat();
        let (start, end) = table.spans().remove(0);
        let middle = crate::codec::comparable(&key(5));
        let left_span = Span {
            table_id: 1,
            start: start.clone(),
            end: middle.clone(),
        };
        let right_span = Span {
            table_id: 1,
            start: middle.clone(),
            end: end.clone(),
        };
        *wire.pd.topology.lock().await = vec![discovered(7, &start, &end, &wire)];
        let root = std::env::temp_dir().join(format!("cdc-logical-{}", uuid::Uuid::new_v4()));
        let (_left_stop, mut left_control) = crate::worker::Control::new(String::new());
        let (_right_stop, mut right_control) = crate::worker::Control::new(String::new());
        left_control.sorter_dir = root.join("left");
        right_control.sorter_dir = root.join("right");
        // A pending acknowledged prefix is ahead of the root. Both children
        // must subscribe from it, including after physical topology changes.
        left_control.recovery.positions.entry(1).or_default().ts = 20;
        right_control.recovery = left_control.recovery.clone();
        let mut left = Puller::connect_selection(
            &mut pd,
            &[&table],
            10,
            true,
            "logical",
            &left_control,
            Some(left_span.clone()),
        )
        .await
        .unwrap();
        let first = wire.request().await;
        assert_eq!((first.region_id, first.checkpoint_ts), (7, 20));
        assert_eq!((&first.start_key, &first.end_key), (&start, &middle));
        let left_sender = wire.reconnect().await;
        let mut right = Puller::connect_selection(
            &mut pd,
            &[&table],
            10,
            true,
            "logical",
            &right_control,
            Some(right_span.clone()),
        )
        .await
        .unwrap();
        let second = wire.request().await;
        assert_eq!((second.region_id, second.checkpoint_ts), (7, 20));
        assert_eq!((&second.start_key, &second.end_key), (&middle, &end));
        assert!(!left.can_extend() && !right.can_prefetch());
        let message = |events| cdcpb::ChangeDataEvent {
            events,
            resolved_ts: None,
        };
        left_sender
            .send(Ok(message(vec![
                entries(
                    7,
                    first.request_id,
                    vec![
                        committed(&key(1), 25, b"left"),
                        committed(&key(5), 25, b"outside-left"),
                        initialized(),
                    ],
                ),
                resolved(7, first.request_id, 40),
            ])))
            .await
            .unwrap();
        send(
            &wire,
            vec![
                entries(
                    7,
                    second.request_id,
                    vec![
                        committed(&key(1), 25, b"outside-right"),
                        committed(&key(5), 25, b"right"),
                        initialized(),
                    ],
                ),
                resolved(7, second.request_id, 30),
            ],
        )
        .await;
        frontier(&mut left, &mut left_control, 40).await;
        frontier(&mut right, &mut right_control, 30).await;
        let rows = left.pipeline.store.batch(25, &[], None).await.unwrap();
        assert_eq!(
            rows.iter().map(|r| &r.key).collect::<Vec<_>>(),
            vec![&key(1)]
        );
        let rows = right.pipeline.store.batch(25, &[], None).await.unwrap();
        assert_eq!(
            rows.iter().map(|r| &r.key).collect::<Vec<_>>(),
            vec![&key(5)]
        );
        left.pipeline.acknowledge(35).await.unwrap();
        assert_eq!(right.pipeline.checkpoint, 10);
        assert!(left
            .pipeline
            .store
            .batch(25, &[], None)
            .await
            .unwrap()
            .is_empty());
        assert_eq!(
            right
                .pipeline
                .store
                .batch(25, &[], None)
                .await
                .unwrap()
                .len(),
            1
        );

        // PD now returns a replacement region covering both logical spans.
        // Refreshing only the left stream must retain its logical upper bound
        // and leave the right stream's request, frontier and rows untouched.
        *wire.pd.topology.lock().await = vec![discovered(8, &start, &end, &wire)];
        left_sender
            .send(Ok(message(vec![region_error(
                7,
                first.request_id,
                cdcpb::Error {
                    epoch_not_match: Some(vec![]),
                    ..Default::default()
                },
            )])))
            .await
            .unwrap();
        let replacement = registration(&mut wire, &mut left, &mut left_control).await;
        assert_eq!((replacement.region_id, replacement.checkpoint_ts), (8, 40));
        assert_eq!(
            (&replacement.start_key, &replacement.end_key),
            (&start, &middle)
        );
        assert_eq!(right.subscriptions[&7].request, second);
        assert_eq!(right.pipeline.frontier(), 30);
        left_sender
            .send(Ok(message(vec![
                entries(
                    8,
                    replacement.request_id,
                    vec![
                        committed(&key(2), 45, b"after-refresh"),
                        committed(&key(5), 45, b"still-outside"),
                        initialized(),
                    ],
                ),
                resolved(8, replacement.request_id, 50),
            ])))
            .await
            .unwrap();
        frontier(&mut left, &mut left_control, 50).await;
        assert_eq!(
            left.pipeline.store.batch(45, &[], None).await.unwrap()[0].key,
            key(2)
        );
        assert_eq!(
            left.pipeline
                .store
                .batch(45, &[], None)
                .await
                .unwrap()
                .len(),
            1
        );
        drop(left);
        // Dropping one logical owner must not close its sibling's stream.
        send(&wire, vec![resolved(7, second.request_id, 55)]).await;
        frontier(&mut right, &mut right_control, 55).await;
        drop(right);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[tokio::test]
    async fn adding_a_disjoint_table_retains_rows_2pc_and_the_old_subscription() {
        let mut wire = wire().await;
        let (mut puller, _sender, root) = with_regions(&[1]).await;
        puller.pd = Pd::connect(&format!("http://{}", wire.address))
            .await
            .unwrap();
        let old = extension_table(1);
        let new = extension_table(2);
        let a = old.spans().remove(0);
        let b = new.spans().remove(0);
        *wire.pd.topology.lock().await = vec![
            discovered(1, &a.0, &a.1, &wire),
            discovered(2, &b.0, &b.1, &wire),
        ];
        let (_stop, mut control) = crate::worker::Control::new(String::new());
        control.table_replicating_ts.insert(1, 123);
        control.recovery.positions.entry(2).or_default().ts = 40;
        puller.set_tables(&[&old], 10, &control);
        puller.last_request_id = 1;
        attach(&mut puller, &mut wire, 1, &a.0, &a.1).await;
        let mut pending_key = old.prefix.clone();
        pending_key.push(1);
        let mut retained_key = old.prefix.clone();
        retained_key.push(2);
        let mut new_key = new.prefix.clone();
        new_key.push(1);
        let prewrite = Row {
            r#type: LogType::Prewrite as i32,
            op_type: 1,
            start_ts: 65,
            key: pending_key.clone(),
            value: b"old-2pc".to_vec(),
            ..Default::default()
        };
        send(
            &wire,
            vec![
                entries(
                    1,
                    1,
                    vec![
                        prewrite,
                        committed(&retained_key, 31, b"retained"),
                        initialized(),
                    ],
                ),
                resolved(1, 1, 60),
            ],
        )
        .await;
        frontier(&mut puller, &mut control, 60).await;
        puller.pipeline.acknowledge(20).await.unwrap();
        assert!(puller
            .extend(&[&old, &new], 20, &[], &mut control)
            .await
            .unwrap());
        let request = wire.request().await;
        assert_eq!((request.region_id, request.checkpoint_ts), (2, 40));
        assert_eq!(puller.subscriptions[&1].request.request_id, 1);
        assert_eq!(puller.pipeline.region_resolved(1).unwrap(), 60);
        assert_eq!(puller.pipeline.frontier(), 20);
        assert_eq!(puller.pipeline.checkpoint, 20);
        assert_eq!(control.table_replicating_ts[&1], 123);
        assert!(control.table_replicating_ts.contains_key(&2));
        assert_eq!(wire.closed.load(Ordering::SeqCst), 0);
        send(
            &wire,
            vec![
                entries(
                    1,
                    1,
                    vec![Row {
                        r#type: LogType::Commit as i32,
                        start_ts: 65,
                        commit_ts: 75,
                        key: pending_key,
                        ..Default::default()
                    }],
                ),
                entries(
                    2,
                    request.request_id,
                    vec![
                        Row {
                            r#type: LogType::Commit as i32,
                            start_ts: 44,
                            commit_ts: 45,
                            key: new_key.clone(),
                            ..Default::default()
                        },
                        Row {
                            r#type: LogType::Prewrite as i32,
                            op_type: 1,
                            start_ts: 44,
                            key: new_key,
                            value: b"new-2pc".to_vec(),
                            ..Default::default()
                        },
                        initialized(),
                    ],
                ),
                resolved(1, 1, 90),
                resolved(2, request.request_id, 90),
            ],
        )
        .await;
        frontier(&mut puller, &mut control, 90).await;
        for (ts, value) in [
            (31, b"retained".as_slice()),
            (45, b"new-2pc".as_slice()),
            (75, b"old-2pc".as_slice()),
        ] {
            let rows = puller.pipeline.store.batch(ts, &[], None).await.unwrap();
            assert_eq!(rows.len(), 1);
            assert_eq!(rows[0].value, value);
        }
        assert!(!puller.extend(&[&new], 20, &[], &mut control).await.unwrap());
        puller.pipeline.acknowledge(90).await.unwrap();
        drop(puller);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[tokio::test]
    async fn future_create_ranges_hold_the_birth_barrier_and_activate_without_resubscribing() {
        let mut wire = wire().await;
        let (mut puller, _sender, root) = with_regions(&[1]).await;
        puller.pd = Pd::connect(&format!("http://{}", wire.address))
            .await
            .unwrap();
        let old = extension_table(1);
        let new = extension_table(2);
        let future = extension_table(3);
        let a = old.spans().remove(0);
        let b = new.spans().remove(0);
        let c = future.spans().remove(0);
        *wire.pd.topology.lock().await = vec![
            discovered(1, &a.0, &a.1, &wire),
            discovered(2, &b.0, &b.1, &wire),
            discovered(3, &c.0, &c.1, &wire),
        ];
        let (_stop, mut control) = crate::worker::Control::new(String::new());
        puller.set_tables(&[&old], 10, &control);
        puller.last_request_id = 1;
        attach(&mut puller, &mut wire, 1, &a.0, &a.1).await;
        send(
            &wire,
            vec![entries(1, 1, vec![initialized()]), resolved(1, 1, 90)],
        )
        .await;
        frontier(&mut puller, &mut control, 90).await;
        puller.pipeline.acknowledge(20).await.unwrap();
        assert!(puller
            .extend(&[&old, &new], 20, &[(future.clone(), 70)], &mut control)
            .await
            .unwrap());
        let r2 = wire.request().await;
        let r3 = wire.request().await;
        assert_eq!((r2.region_id, r2.checkpoint_ts), (2, 20));
        assert_eq!((r3.region_id, r3.checkpoint_ts), (3, 70));
        assert_eq!(puller.pipeline.frontier(), 20);
        assert!(!control.table_replicating_ts.contains_key(&3));
        assert!(!puller.can_prefetch());
        let mut key = future.prefix.clone();
        key.push(1);
        send(
            &wire,
            vec![
                entries(2, r2.request_id, vec![initialized()]),
                resolved(2, r2.request_id, 90),
                entries(3, r3.request_id, vec![committed(&key, 85, b"future-row")]),
            ],
        )
        .await;
        frontier(&mut puller, &mut control, 70).await;
        assert_eq!(puller.pipeline.region_resolved(3).unwrap(), 70);
        assert!(puller.pipeline.store.first(70).await.unwrap().is_none());
        puller.pipeline.acknowledge(70).await.unwrap();
        assert!(puller
            .extend(&[&old, &new, &future], 70, &[], &mut control)
            .await
            .unwrap());
        assert!(puller.future.is_empty());
        assert!(puller.can_prefetch());
        assert!(control.table_replicating_ts.contains_key(&3));
        assert_eq!(puller.subscriptions[&3].request.request_id, r3.request_id);
        assert!(wire.requests.try_recv().is_err());
        assert_eq!(puller.pipeline.frontier(), 70);
        send(
            &wire,
            vec![
                entries(3, r3.request_id, vec![initialized()]),
                resolved(3, r3.request_id, 90),
            ],
        )
        .await;
        frontier(&mut puller, &mut control, 90).await;
        let rows = puller.pipeline.store.batch(85, &[], None).await.unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].value, b"future-row");
        assert_eq!(wire.closed.load(Ordering::SeqCst), 0);
        drop(puller);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[tokio::test]
    async fn adding_a_table_in_an_active_region_leaves_the_puller_unchanged() {
        let mut wire = wire().await;
        let (mut puller, _sender, root) = with_regions(&[1]).await;
        puller.pd = Pd::connect(&format!("http://{}", wire.address))
            .await
            .unwrap();
        let old = extension_table(1);
        let new = extension_table(2);
        let a = old.spans().remove(0);
        let b = new.spans().remove(0);
        *wire.pd.topology.lock().await = vec![discovered(1, &a.0, &b.1, &wire)];
        let (_stop, mut control) = crate::worker::Control::new(String::new());
        puller.set_tables(&[&old], 10, &control);
        attach(&mut puller, &mut wire, 1, &a.0, &a.1).await;
        assert!(!puller
            .extend(&[&old, &new], 10, &[], &mut control)
            .await
            .unwrap());
        assert_eq!(puller.spans, vec![a]);
        assert_eq!(puller.subscriptions.len(), 1);
        assert_eq!(puller.pipeline.checkpoint, 10);
        assert!(!control.table_replicating_ts.contains_key(&2));
        assert!(wire.requests.try_recv().is_err());
        drop(puller);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[tokio::test]
    async fn range_lookup_rejects_an_overlapping_snapshot_during_split_or_merge() {
        let wire = wire().await;
        *wire.pd.topology.lock().await = vec![
            discovered(1, b"r0", b"r9", &wire),
            discovered(2, b"r5", b"rz", &wire),
        ];
        let mut pd = Pd::connect(&format!("http://{}", wire.address))
            .await
            .unwrap();
        let error = pd
            .regions_for_spans(&[(b"r0".to_vec(), b"rz".to_vec())])
            .await
            .unwrap_err();
        assert!(error.to_string().contains("overlapping regions"));
    }

    #[tokio::test]
    async fn gc_registration_reads_and_release_forward_to_the_current_leader() {
        let wire = wire().await;
        let mut pd = Pd::connect(&format!("http://{}", wire.address))
            .await
            .unwrap();
        pd.protect("unit", 10).await.unwrap();
        *wire.pd.leader.lock().unwrap() = "http://next-pd-leader:2379".into();
        pd.release("unit").await.unwrap();
        assert_eq!(
            *wire.pd.forwarded.lock().unwrap(),
            [
                "http://pd-leader:2379",
                "http://pd-leader:2379",
                "http://next-pd-leader:2379"
            ]
        );
    }

    #[tokio::test]
    async fn gc_admission_rejects_service_or_actual_points_at_the_checkpoint_after_registration() {
        let wire = wire().await;
        let mut pd = Pd::connect(&format!("http://{}", wire.address))
            .await
            .unwrap();
        for runtime in [false, true] {
            if runtime {
                pd = pd.for_runtime();
            }
            for service in [true, false] {
                wire.pd.gc_service_actual.store(0, Ordering::SeqCst);
                wire.pd.gc_actual.store(0, Ordering::SeqCst);
                for floor in [9, 10, 11] {
                    if service {
                        wire.pd.gc_service_actual.store(floor, Ordering::SeqCst);
                    } else {
                        wire.pd.gc_actual.store(floor, Ordering::SeqCst);
                    }
                    let result = pd.protect("boundary", 10).await;
                    if floor < 10 {
                        result.unwrap();
                    } else {
                        let error = result.unwrap_err();
                        if runtime {
                            assert!(error.is::<crate::catalog::SnapshotLostByGc>());
                        } else {
                            assert!(error.is::<BeforeGc>());
                        }
                    }
                }
            }
        }
        assert_eq!(*wire.pd.gc_points.lock().unwrap(), [9; 12]);
    }

    #[tokio::test]
    async fn split_and_merge_preserve_overlap_frontiers_committed_rows_and_disjoint_2pc() {
        let mut wire = wire().await;
        let (mut puller, _sender, root) = with_regions(&[1, 2]).await;
        puller.pd = Pd::connect(&format!("http://{}", wire.address))
            .await
            .unwrap();
        puller.spans = vec![(b"r0".to_vec(), b"rz".to_vec())];
        puller.template.extra_op = 1;
        attach(&mut puller, &mut wire, 1, b"r0", b"r9").await;
        attach(&mut puller, &mut wire, 2, b"r9", b"rz").await;
        let peer_prewrite = Row {
            r#type: LogType::Prewrite as i32,
            op_type: 1,
            start_ts: 31,
            key: b"r9-peer".to_vec(),
            value: b"healthy-2pc".to_vec(),
            ..Default::default()
        };
        send(
            &wire,
            vec![
                entries(
                    1,
                    1,
                    vec![committed(b"r1-retained", 22, b"retained"), initialized()],
                ),
                entries(2, 2, vec![peer_prewrite, initialized()]),
                resolved(1, 1, 25),
                resolved(2, 2, 30),
            ],
        )
        .await;
        let (_stop, mut control) = crate::worker::Control::new(String::new());
        frontier(&mut puller, &mut control, 25).await;

        *wire.pd.topology.lock().await = vec![
            discovered(1, b"r0", b"r5", &wire),
            discovered(3, b"r5", b"r9", &wire),
            discovered(2, b"r9", b"rz", &wire),
        ];
        let previous_members = wire.pd.member_calls.load(Ordering::SeqCst);
        wire.pd.unavailable.store(true, Ordering::SeqCst);
        send(
            &wire,
            vec![
                region_error(
                    1,
                    1,
                    cdcpb::Error {
                        epoch_not_match: Some(vec![]),
                        ..Default::default()
                    },
                ),
                entries(1, 1, vec![committed(b"r1-stale", 47, b"must-ignore")]),
            ],
        )
        .await;
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                puller.next(&mut control).await.unwrap();
                if wire.pd.member_calls.load(Ordering::SeqCst) > previous_members
                    && puller.refresh_tasks.is_empty()
                {
                    break;
                }
            }
        })
        .await
        .unwrap();
        assert!(puller.subscriptions[&1].reload);
        send(
            &wire,
            vec![
                entries(
                    2,
                    2,
                    vec![Row {
                        r#type: LogType::Commit as i32,
                        start_ts: 31,
                        commit_ts: 35,
                        key: b"r9-peer".to_vec(),
                        ..Default::default()
                    }],
                ),
                resolved(2, 2, 60),
            ],
        )
        .await;
        tokio::time::timeout(Duration::from_secs(5), async {
            while puller
                .pipeline
                .store
                .batch(35, &[], None)
                .await
                .unwrap()
                .is_empty()
            {
                puller.next(&mut control).await.unwrap();
            }
        })
        .await
        .unwrap();
        assert_eq!(puller.pipeline.frontier(), 25);
        wire.pd.unavailable.store(false, Ordering::SeqCst);
        let first = registration(&mut wire, &mut puller, &mut control).await;
        let second = registration(&mut wire, &mut puller, &mut control).await;
        assert_eq!((first.region_id, second.region_id), (1, 3));
        assert_eq!((first.checkpoint_ts, second.checkpoint_ts), (25, 25));
        assert_eq!(first.region_epoch.as_ref().unwrap().version, 2);
        assert_eq!((first.extra_op, second.extra_op), (1, 1));
        assert_eq!(puller.subscriptions[&2].request.request_id, 2);
        send(
            &wire,
            vec![
                entries(
                    1,
                    first.request_id,
                    vec![committed(b"r1-new", 45, b"new"), initialized()],
                ),
                resolved(1, first.request_id, 50),
            ],
        )
        .await;
        // The other split child has not initialized, so its inherited frontier
        // still prevents half a transaction from escaping.
        frontier(&mut puller, &mut control, 25).await;
        send(
            &wire,
            vec![
                entries(3, second.request_id, vec![initialized()]),
                resolved(3, second.request_id, 40),
            ],
        )
        .await;
        frontier(&mut puller, &mut control, 40).await;

        *wire.pd.topology.lock().await = vec![
            discovered(4, b"r0", b"r9", &wire),
            discovered(2, b"r9", b"rz", &wire),
        ];
        send(
            &wire,
            vec![
                region_error(
                    3,
                    second.request_id,
                    cdcpb::Error {
                        region_not_found: Some(vec![]),
                        ..Default::default()
                    },
                ),
                entries(
                    2,
                    2,
                    vec![Row {
                        r#type: LogType::Prewrite as i32,
                        op_type: 1,
                        start_ts: 61,
                        key: b"r9-next".to_vec(),
                        value: b"survives-merge".to_vec(),
                        ..Default::default()
                    }],
                ),
            ],
        )
        .await;
        let merged = registration(&mut wire, &mut puller, &mut control).await;
        assert_eq!(merged.region_id, 4);
        assert_eq!(merged.checkpoint_ts, 40); // min(left=50, right=40)
        assert_eq!(
            (merged.start_key.as_slice(), merged.end_key.as_slice()),
            (b"r0".as_slice(), b"r9".as_slice())
        );
        assert_eq!(
            puller.subscriptions.keys().copied().collect::<Vec<_>>(),
            [2, 4]
        );
        assert!(puller.pipeline.region_resolved(1).is_err());
        send(
            &wire,
            vec![
                region_error(
                    1,
                    first.request_id,
                    cdcpb::Error {
                        compatibility: Some(vec![]),
                        ..Default::default()
                    },
                ),
                entries(
                    3,
                    second.request_id,
                    vec![committed(b"r6-stale", 47, b"must-ignore")],
                ),
                entries(
                    4,
                    merged.request_id,
                    vec![committed(b"r1-new", 45, b"new"), initialized()],
                ),
                entries(
                    2,
                    2,
                    vec![Row {
                        r#type: LogType::Commit as i32,
                        start_ts: 61,
                        commit_ts: 65,
                        key: b"r9-next".to_vec(),
                        ..Default::default()
                    }],
                ),
                resolved(4, merged.request_id, 70),
                resolved(2, 2, 70),
            ],
        )
        .await;
        frontier(&mut puller, &mut control, 70).await;
        for (ts, value) in [
            (22, b"retained".as_slice()),
            (35, b"healthy-2pc".as_slice()),
            (45, b"new".as_slice()),
            (65, b"survives-merge".as_slice()),
        ] {
            let rows = puller.pipeline.store.batch(ts, &[], None).await.unwrap();
            assert_eq!(rows.len(), 1);
            assert_eq!(rows[0].value, value);
        }
        assert!(puller
            .pipeline
            .store
            .batch(47, &[], None)
            .await
            .unwrap()
            .is_empty());
        assert!(wire.requests.try_recv().is_err());
        drop(puller);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[tokio::test]
    async fn reconnect_and_leader_move_preserve_peers_and_ignore_retired_connections() {
        let mut healthy = wire().await;
        let mut affected = wire().await;
        let (mut puller, sender, root) = with_regions(&[1, 2]).await;
        puller.pd = Pd::connect(&format!("http://{}", healthy.address))
            .await
            .unwrap();
        puller.spans = vec![(b"r0".to_vec(), b"rz".to_vec())];
        attach(&mut puller, &mut healthy, 1, b"r0", b"r9").await;
        attach(&mut puller, &mut affected, 2, b"r9", b"rz").await;
        *healthy.pd.topology.lock().await = vec![
            discovered(1, b"r0", b"r9", &healthy),
            discovered(2, b"r9", b"rz", &affected),
        ];
        send(
            &healthy,
            vec![
                entries(
                    1,
                    1,
                    vec![
                        initialized(),
                        Row {
                            r#type: LogType::Prewrite as i32,
                            op_type: 1,
                            start_ts: 31,
                            key: b"r1-peer".to_vec(),
                            value: b"uninterrupted".to_vec(),
                            ..Default::default()
                        },
                    ],
                ),
                resolved(1, 1, 30),
            ],
        )
        .await;
        send(
            &affected,
            vec![
                entries(
                    2,
                    2,
                    vec![committed(b"r9-retained", 22, b"retained"), initialized()],
                ),
                resolved(2, 2, 25),
            ],
        )
        .await;
        let (_stop, mut control) = crate::worker::Control::new(String::new());
        frontier(&mut puller, &mut control, 25).await;
        let healthy_generation = puller.stores[&healthy.address].generation;
        let old_generation = puller.stores[&affected.address].generation;
        let gate = Arc::new(tokio::sync::Notify::new());
        *healthy.pd.lookup_gate.lock().await = Some(gate.clone());
        let old = affected.reconnect().await;
        old.send(Err(tonic::Status::unavailable("connection reset")))
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(5), async {
            while healthy.pd.lookup_calls.load(Ordering::SeqCst) == 0 {
                puller.next(&mut control).await.unwrap();
            }
        })
        .await
        .unwrap();
        send(
            &healthy,
            vec![
                entries(
                    1,
                    1,
                    vec![Row {
                        r#type: LogType::Commit as i32,
                        start_ts: 31,
                        commit_ts: 35,
                        key: b"r1-peer".to_vec(),
                        ..Default::default()
                    }],
                ),
                resolved(1, 1, 70),
            ],
        )
        .await;
        tokio::time::timeout(Duration::from_secs(5), async {
            while puller
                .pipeline
                .store
                .batch(35, &[], None)
                .await
                .unwrap()
                .is_empty()
            {
                puller.next(&mut control).await.unwrap();
            }
        })
        .await
        .unwrap();
        assert_eq!(puller.refresh_tasks.len(), 1); // PD lookup remains blocked.
        assert_eq!(
            puller.stores[&healthy.address].generation,
            healthy_generation
        );
        assert!(healthy.requests.try_recv().is_err());
        *healthy.pd.lookup_gate.lock().await = None;
        gate.notify_waiters();
        let retry = registration(&mut affected, &mut puller, &mut control).await;
        assert_eq!(retry.region_id, 2);
        assert_eq!(retry.checkpoint_ts, 25);
        let new_generation = puller.stores[&affected.address].generation;
        assert!(new_generation > old_generation);
        sender
            .send(Err(StoreFailure {
                address: affected.address.clone(),
                generation: old_generation,
                error: anyhow::anyhow!("delayed failure from retired stream"),
            }
            .into()))
            .await
            .unwrap();
        send(
            &affected,
            vec![
                entries(2, 2, vec![committed(b"r9-stale", 45, b"must-ignore")]),
                entries(2, retry.request_id, vec![initialized()]),
                resolved(2, retry.request_id, 70),
            ],
        )
        .await;
        frontier(&mut puller, &mut control, 70).await;
        assert_eq!(puller.stores[&affected.address].generation, new_generation);
        assert_eq!(
            puller.pipeline.store.batch(22, &[], None).await.unwrap()[0].value,
            b"retained"
        );
        assert_eq!(
            puller.pipeline.store.batch(35, &[], None).await.unwrap()[0].value,
            b"uninterrupted"
        );
        assert!(puller
            .pipeline
            .store
            .batch(45, &[], None)
            .await
            .unwrap()
            .is_empty());
        assert!(healthy.requests.try_recv().is_err());
        assert!(affected.requests.try_recv().is_err());
        assert!(puller
            .subscriptions
            .values()
            .all(|s| !s.reload && s.retry_at.is_none()));

        // Move region 2 onto the already healthy connection. Only its old
        // request is retired; region 1 keeps its in-flight half of a transaction.
        *healthy.pd.topology.lock().await = vec![
            discovered(1, b"r0", b"r9", &healthy),
            discovered(2, b"r9", b"rz", &healthy),
        ];
        send(
            &healthy,
            vec![entries(
                1,
                1,
                vec![Row {
                    r#type: LogType::Prewrite as i32,
                    op_type: 1,
                    start_ts: 71,
                    key: b"r1-move".to_vec(),
                    value: b"peer-half".to_vec(),
                    ..Default::default()
                }],
            )],
        )
        .await;
        send(
            &affected,
            vec![region_error(
                2,
                retry.request_id,
                cdcpb::Error {
                    not_leader: Some(vec![]),
                    ..Default::default()
                },
            )],
        )
        .await;
        let moved = registration(&mut healthy, &mut puller, &mut control).await;
        assert_eq!((moved.region_id, moved.checkpoint_ts), (2, 70));
        assert_eq!(puller.stores.len(), 1);
        assert_eq!(
            puller.stores[&healthy.address].generation,
            healthy_generation
        );
        assert_eq!(puller.subscriptions[&1].request.request_id, 1);
        send(
            &healthy,
            vec![
                entries(2, retry.request_id, vec![initialized()]),
                entries(
                    2,
                    moved.request_id,
                    vec![committed(b"r9-move", 75, b"moved-half"), initialized()],
                ),
                entries(
                    1,
                    1,
                    vec![Row {
                        r#type: LogType::Commit as i32,
                        start_ts: 71,
                        commit_ts: 75,
                        key: b"r1-move".to_vec(),
                        ..Default::default()
                    }],
                ),
                resolved(1, 1, 90),
                resolved(2, moved.request_id, 90),
            ],
        )
        .await;
        frontier(&mut puller, &mut control, 90).await;
        let transaction = puller.pipeline.store.batch(75, &[], None).await.unwrap();
        assert_eq!(transaction.len(), 2);
        assert_eq!(transaction[0].value, b"peer-half");
        assert_eq!(transaction[1].value, b"moved-half");
        assert!(healthy.requests.try_recv().is_err());
        drop(puller);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[tokio::test]
    async fn forced_reconnect_closes_the_wire_even_while_an_oversized_frame_owns_the_queue_budget()
    {
        let mut wire = wire().await;
        let (requests, requests_rx) = mpsc::channel(1);
        requests
            .send(cdcpb::ChangeDataRequest {
                region_id: 1,
                request_id: 1,
                ..Default::default()
            })
            .await
            .unwrap();
        let stats = Arc::new(crate::sorter::Stats::default());
        let limit = Arc::new(Semaphore::new(1 << 20));
        let raw_pause = Arc::new(tokio::sync::Mutex::new(None));
        let flow = Flow {
            readers: None,
            scheduling: Default::default(),
            collector: None,
            raw_pause: raw_pause.clone(),
            limit: limit.clone(),
            bytes: 1 << 20,
            stats: stats.clone(),
        };
        let (sender, mut receiver) = mpsc::channel(1);
        let (reconnect, reconnect_requested) = tokio::sync::oneshot::channel();
        let address = wire.address.clone();
        let receive = tokio::spawn(async move {
            receive_with_reconnect(
                address,
                requests_rx,
                sender,
                flow,
                Default::default(),
                async { Some(async move { reconnect_requested.await.unwrap() }) },
            )
            .await
        });
        assert_eq!(wire.request().await.request_id, 1);
        let frame = cdcpb::ChangeDataEvent {
            events: vec![entries(
                1,
                1,
                vec![committed(b"r-row", 20, &vec![0x5a; 2 << 20])],
            )],
            resolved_ts: None,
        };
        wire.responses.send(Ok(frame.clone())).await.unwrap();
        let held = tokio::time::timeout(Duration::from_secs(5), receiver.recv())
            .await
            .expect("timed out waiting for the first oversized frame")
            .expect("CDC receiver closed before admitting the first oversized frame")
            .unwrap();
        assert_eq!(limit.available_permits(), 0);
        let charged = stats.queued_bytes.load(Ordering::Relaxed);
        wire.responses.send(Ok(frame)).await.unwrap();
        // Admission holds this lock while the second frame waits for permits.
        tokio::time::timeout(Duration::from_secs(5), async {
            while raw_pause.try_lock().is_ok() {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .expect("the second oversized frame did not reach queue admission");
        reconnect.send(()).unwrap();
        let error = tokio::time::timeout(Duration::from_secs(5), receive)
            .await
            .unwrap()
            .unwrap()
            .unwrap_err();
        assert!(error.to_string().contains("inject force reconnect"));
        tokio::time::timeout(Duration::from_secs(5), async {
            while wire.closed.load(Ordering::SeqCst) == 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert_eq!(stats.queued_bytes.load(Ordering::Relaxed), charged);
        assert!(receiver.try_recv().is_err());
        drop(held);
        assert_eq!(limit.available_permits(), 1 << 20);
        assert_eq!(stats.queued_bytes.load(Ordering::Relaxed), 0);
        drop(requests);
    }

    #[tokio::test]
    async fn v2_transport_receives_a_frame_larger_than_64_mib_with_bounded_queue_charging() {
        let mut wire = wire().await;
        let (requests, requests_rx) = mpsc::channel(1);
        requests
            .send(cdcpb::ChangeDataRequest {
                region_id: 1,
                request_id: 1,
                ..Default::default()
            })
            .await
            .unwrap();
        let stats = Arc::new(crate::sorter::Stats::default());
        let limit = Arc::new(Semaphore::new(1 << 20));
        let flow = Flow {
            readers: None,
            scheduling: Default::default(),
            collector: None,
            raw_pause: Arc::default(),
            limit: limit.clone(),
            bytes: 1 << 20,
            stats: stats.clone(),
        };
        let (responses, mut responses_rx) = mpsc::channel(1);
        let receive = tokio::spawn(receive(
            wire.address.clone(),
            requests_rx,
            responses,
            flow,
            Default::default(),
        ));
        assert_eq!(wire.request().await.region_id, 1);
        let size = 65 << 20;
        let row = Row {
            value: vec![0x5a; size],
            ..Default::default()
        };
        wire.responses
            .send(Ok(cdcpb::ChangeDataEvent {
                events: vec![entries(1, 1, vec![row])],
                resolved_ts: None,
            }))
            .await
            .unwrap();
        // Let the transport report its own 30-second read timeout first.
        let received =
            match tokio::time::timeout(Duration::from_secs(35), responses_rx.recv()).await {
                Ok(Some(received)) => received.unwrap(),
                Ok(None) => panic!(
                    "CDC receiver exited before delivering the 65 MiB frame: {:?}",
                    receive.await
                ),
                Err(_) => panic!("timed out waiting for the 65 MiB frame"),
            };
        let Some(Event::Entries(rows)) = &received.message.events[0].event else {
            panic!("missing rows")
        };
        assert_eq!(rows.entries[0].value.len(), size);
        assert_eq!(rows.entries[0].value[0], 0x5a);
        assert!(stats.queued_bytes.load(Ordering::Relaxed) >= size as u64);
        assert_eq!(limit.available_permits(), 0);
        drop(received);
        assert_eq!(stats.queued_bytes.load(Ordering::Relaxed), 0);
        assert_eq!(limit.available_permits(), 1 << 20);
    }

    #[tokio::test]
    async fn direct_collector_drop_retires_only_affected_request_and_replays_all_data_paths() {
        for mode in 0..3 {
            let (mut puller, _sender, root) = with_regions(&[1, 2]).await;
            for id in [1, 2] {
                puller
                    .subscriptions
                    .get_mut(&id)
                    .unwrap()
                    .request
                    .request_id = id;
            }
            let (_stop, control) = crate::worker::Control::new(String::new());
            let peer_prewrite = Row {
                r#type: LogType::Prewrite as i32,
                op_type: 1,
                start_ts: 31,
                key: b"r-peer-inflight".to_vec(),
                value: b"peer-value".to_vec(),
                old_value: b"peer-old".to_vec(),
                ..Default::default()
            };
            let mut affected = vec![committed(b"r-retained", 22, b"retained")];
            if mode != 2 {
                affected.push(initialized());
            }
            puller
                .collect_message(
                    cdcpb::ChangeDataEvent {
                        events: vec![
                            entries(
                                1,
                                1,
                                vec![
                                    initialized(),
                                    committed(b"r-peer", 20, b"healthy"),
                                    peer_prewrite,
                                ],
                            ),
                            entries(2, 2, affected),
                            resolved(1, 1, 30),
                            resolved(2, 2, 25),
                        ],
                        resolved_ts: None,
                    },
                    &control,
                    || std::future::ready(true),
                )
                .await
                .unwrap();
            let mut dropped = if mode == 0 {
                vec![committed(b"r-dropped", 40, b"recovered")]
            } else {
                let prewrite = Row {
                    r#type: LogType::Prewrite as i32,
                    op_type: 1,
                    start_ts: 32,
                    key: b"r-dropped".to_vec(),
                    value: b"recovered".to_vec(),
                    ..Default::default()
                };
                let commit = Row {
                    r#type: LogType::Commit as i32,
                    start_ts: 32,
                    commit_ts: 40,
                    key: b"r-dropped".to_vec(),
                    ..Default::default()
                };
                if mode == 1 {
                    vec![prewrite, commit]
                } else {
                    vec![commit, prewrite, initialized()]
                }
            };
            dropped.push(committed(b"r-stale-tail", 45, b"must-ignore"));
            let calls = std::cell::Cell::new(0);
            puller
                .collect_message(
                    cdcpb::ChangeDataEvent {
                        events: vec![
                            entries(2, 2, dropped),
                            entries(2, 2, vec![committed(b"r-stale-event", 46, b"must-ignore")]),
                            cdcpb::Event {
                                region_id: 2,
                                request_id: 2,
                                event: Some(Event::Error(cdcpb::Error {
                                    compatibility: Some(vec![]),
                                    ..Default::default()
                                })),
                            },
                            entries(
                                1,
                                1,
                                vec![Row {
                                    r#type: LogType::Commit as i32,
                                    start_ts: 31,
                                    commit_ts: 35,
                                    key: b"r-peer-inflight".to_vec(),
                                    ..Default::default()
                                }],
                            ),
                            resolved(1, 1, 45),
                        ],
                        resolved_ts: Some(cdcpb::ResolvedTs {
                            regions: vec![2],
                            ts: 100,
                            request_id: 2,
                        }),
                    },
                    &control,
                    || {
                        calls.set(calls.get() + 1);
                        std::future::ready(calls.get() != 1)
                    },
                )
                .await
                .unwrap();
            let resume = if mode == 2 { 10 } else { 25 };
            assert_eq!(calls.get(), 2);
            assert_eq!(puller.subscriptions[&2].request.request_id, 3);
            assert_eq!(puller.subscriptions[&2].request.checkpoint_ts, resume);
            assert!(puller.subscriptions[&2].retry_at.is_some());
            assert_eq!(puller.subscriptions[&1].request.request_id, 1);
            assert!(puller.subscriptions[&1].retry_at.is_none());
            assert_eq!(puller.pipeline.frontier(), resume);
            assert_eq!(puller.pipeline.checkpoint, 10);
            assert_eq!(
                puller
                    .pipeline
                    .store
                    .stats
                    .pending_rows
                    .load(Ordering::Relaxed),
                3
            );
            let peer = puller.pipeline.store.batch(35, &[], None).await.unwrap();
            assert_eq!(peer[0].value, b"peer-value");
            assert_eq!(peer[0].old_value, b"peer-old");
            puller
                .collect_message(
                    cdcpb::ChangeDataEvent {
                        events: vec![
                            entries(
                                2,
                                3,
                                vec![
                                    committed(b"r-retained", 22, b"retained"),
                                    committed(b"r-dropped", 40, b"recovered"),
                                    initialized(),
                                ],
                            ),
                            resolved(2, 3, 40),
                        ],
                        resolved_ts: None,
                    },
                    &control,
                    || std::future::ready(true),
                )
                .await
                .unwrap();
            assert_eq!(puller.pipeline.frontier(), 40);
            assert_eq!(puller.pipeline.checkpoint, 10);
            assert_eq!(
                puller
                    .pipeline
                    .store
                    .stats
                    .pending_rows
                    .load(Ordering::Relaxed),
                4
            );
            assert_eq!(
                puller.pipeline.store.batch(40, &[], None).await.unwrap()[0].value,
                b"recovered"
            );
            assert!(puller
                .pipeline
                .store
                .batch(45, &[], None)
                .await
                .unwrap()
                .is_empty());
            assert!(puller
                .pipeline
                .store
                .batch(46, &[], None)
                .await
                .unwrap()
                .is_empty());
            drop(puller);
            std::fs::remove_dir_all(root).unwrap();
        }
    }

    #[tokio::test]
    async fn event_service_raw_producer_does_not_apply_collector_drop() {
        let (mut puller, _sender, root) = isolated().await;
        let (_stop, mut control) = crate::worker::Control::new(String::new());
        control.source_collector = false;
        puller
            .collect_message(
                cdcpb::ChangeDataEvent {
                    events: vec![
                        entries(
                            1,
                            0,
                            vec![committed(b"r-data", 20, b"value"), initialized()],
                        ),
                        resolved(1, 0, 30),
                    ],
                    resolved_ts: None,
                },
                &control,
                || -> std::future::Ready<bool> {
                    panic!("raw producer invoked collector admission")
                },
            )
            .await
            .unwrap();
        assert_eq!(puller.pipeline.frontier(), 30);
        assert_eq!(puller.subscriptions[&1].request.request_id, 0);
        assert_eq!(
            puller
                .pipeline
                .store
                .batch(20, &[], None)
                .await
                .unwrap()
                .len(),
            1
        );
        drop(puller);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[tokio::test]
    async fn remote_collector_rows_are_not_dropped_again_in_the_local_pipeline() {
        let (mut puller, _sender, root) = isolated().await;
        puller.source_ranges.insert(
            Span {
                table_id: 7,
                start: b"r".to_vec(),
                end: b"s".to_vec(),
            },
            1,
        );
        let (_stop, control) = crate::worker::Control::new(String::new());
        puller
            .collect_message(
                cdcpb::ChangeDataEvent {
                    events: vec![
                        entries(
                            1,
                            0,
                            vec![committed(b"r-data", 20, b"value"), initialized()],
                        ),
                        resolved(1, 0, 30),
                    ],
                    resolved_ts: None,
                },
                &control,
                || -> std::future::Ready<bool> { panic!("remote row reached a second collector") },
            )
            .await
            .unwrap();
        assert_eq!(puller.pipeline.frontier(), 30);
        assert_eq!(puller.subscriptions[&1].request.request_id, 0);
        assert_eq!(
            puller
                .pipeline
                .store
                .batch(20, &[], None)
                .await
                .unwrap()
                .len(),
            1
        );
        drop(puller);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[tokio::test]
    async fn region_retry_preserves_peer_2pc_and_pending_rows_and_fences_old_request_ids() {
        for was_initialized in [false, true] {
            let mut wire = wire().await;
            let (mut puller, _old_sender, root) = with_regions(&[1, 2]).await;
            for id in [1, 2] {
                let subscription = puller.subscriptions.get_mut(&id).unwrap();
                subscription.request.request_id = id;
                subscription.request.register = Some(cdcpb::change_data_request::Register {});
                subscription.address = wire.address.clone();
                let request = subscription.request.clone();
                puller.queue_request(&wire.address, request).unwrap();
            }
            puller.pump_requests();
            assert_eq!(wire.request().await.region_id, 1);
            assert_eq!(wire.request().await.region_id, 2);
            let (_stop, mut control) = crate::worker::Control::new(String::new());
            let peer_prewrite = Row {
                r#type: LogType::Prewrite as i32,
                op_type: 1,
                start_ts: 31,
                key: b"r-peer-inflight".to_vec(),
                value: b"peer-value".to_vec(),
                ..Default::default()
            };
            let mut affected_rows = vec![committed(b"r-retained", 22, b"retained")];
            if was_initialized {
                affected_rows.push(initialized());
            }
            affected_rows.push(Row {
                r#type: LogType::Prewrite as i32,
                op_type: 1,
                start_ts: 25,
                key: b"r-replayed".to_vec(),
                value: b"old-generation".to_vec(),
                ..Default::default()
            });
            if !was_initialized {
                // A commit buffered before INITIALIZED must be discarded on retry.
                affected_rows.push(Row {
                    r#type: LogType::Commit as i32,
                    start_ts: 26,
                    commit_ts: 27,
                    key: b"r-unmatched-old-commit".to_vec(),
                    ..Default::default()
                });
                affected_rows.push(Row {
                    r#type: LogType::Rollback as i32,
                    start_ts: 25,
                    key: b"r-replayed".to_vec(),
                    ..Default::default()
                });
            }
            wire.responses
                .send(Ok(cdcpb::ChangeDataEvent {
                    events: vec![
                        entries(
                            1,
                            1,
                            vec![
                                initialized(),
                                committed(b"r-peer", 20, b"healthy"),
                                peer_prewrite,
                            ],
                        ),
                        entries(2, 2, affected_rows),
                        resolved(1, 1, 30),
                        resolved(2, 2, 25),
                    ],
                    resolved_ts: None,
                }))
                .await
                .unwrap();
            let resume = if was_initialized { 25 } else { 10 };
            frontier(&mut puller, &mut control, resume).await;
            let error = if was_initialized {
                cdcpb::Error {
                    congested: Some(vec![]),
                    ..Default::default()
                }
            } else {
                cdcpb::Error {
                    server_is_busy: Some(vec![]),
                    ..Default::default()
                }
            };
            wire.responses
                .send(Ok(cdcpb::ChangeDataEvent {
                    events: vec![
                        cdcpb::Event {
                            region_id: 2,
                            request_id: 2,
                            event: Some(Event::Error(error)),
                        },
                        entries(2, 2, vec![committed(b"r-stale", 45, b"must-ignore")]),
                        entries(
                            1,
                            1,
                            vec![Row {
                                r#type: LogType::Commit as i32,
                                start_ts: 31,
                                commit_ts: 35,
                                key: b"r-peer-inflight".to_vec(),
                                ..Default::default()
                            }],
                        ),
                    ],
                    resolved_ts: Some(cdcpb::ResolvedTs {
                        regions: vec![2],
                        ts: 100,
                        request_id: 2,
                    }),
                }))
                .await
                .unwrap();
            let retry = tokio::time::timeout(Duration::from_secs(5), async {
                loop {
                    puller.next(&mut control).await.unwrap();
                    if let Ok(request) = wire.requests.try_recv() {
                        if request.register.is_some() {
                            break request;
                        }
                        assert_eq!(request.request_id, 2);
                        assert!(request.deregister.is_some());
                    }
                }
            })
            .await
            .unwrap();
            assert_eq!(retry.region_id, 2);
            assert_eq!(retry.checkpoint_ts, resume);
            assert_eq!(retry.request_id, 3);
            assert_eq!(puller.pipeline.frontier(), resume);
            assert_eq!(
                puller
                    .pipeline
                    .store
                    .stats
                    .pending_rows
                    .load(Ordering::Relaxed),
                3
            );
            wire.responses
                .send(Ok(cdcpb::ChangeDataEvent {
                    events: vec![
                        // Delayed old INITIALIZED/error/rows/resolved must all be ignored.
                        entries(2, 2, vec![initialized()]),
                        cdcpb::Event {
                            region_id: 2,
                            request_id: 2,
                            event: Some(Event::Error(cdcpb::Error {
                                compatibility: Some(vec![]),
                                ..Default::default()
                            })),
                        },
                        entries(
                            2,
                            3,
                            vec![
                                committed(b"r-retained", 22, b"retained"),
                                committed(b"r-replayed", 40, b"new-generation"),
                                initialized(),
                            ],
                        ),
                    ],
                    resolved_ts: Some(cdcpb::ResolvedTs {
                        regions: vec![2],
                        ts: 50,
                        request_id: 3,
                    }),
                }))
                .await
                .unwrap();
            frontier(&mut puller, &mut control, 30).await;
            wire.responses
                .send(Ok(cdcpb::ChangeDataEvent {
                    events: vec![resolved(1, 1, 50)],
                    resolved_ts: None,
                }))
                .await
                .unwrap();
            frontier(&mut puller, &mut control, 50).await;
            for (ts, expected) in [
                (20, b"healthy".as_slice()),
                (22, b"retained".as_slice()),
                (35, b"peer-value".as_slice()),
                (40, b"new-generation".as_slice()),
            ] {
                let rows = puller.pipeline.store.batch(ts, &[], None).await.unwrap();
                assert_eq!(rows.len(), 1);
                assert_eq!(rows[0].value, expected);
            }
            assert!(puller
                .pipeline
                .store
                .batch(45, &[], None)
                .await
                .unwrap()
                .is_empty());
            assert_eq!(
                puller
                    .pipeline
                    .store
                    .stats
                    .pending_rows
                    .load(Ordering::Relaxed),
                4
            );
            assert!(wire.requests.try_recv().is_err());
            drop(puller);
            std::fs::remove_dir_all(root).unwrap();
        }
    }

    #[tokio::test]
    async fn a_current_request_protocol_error_still_fails_the_subscription() {
        let (mut puller, sender, root) = isolated().await;
        let permit = Arc::new(Semaphore::new(1)).acquire_owned().await.unwrap();
        puller
            .pipeline
            .store
            .stats
            .queued_bytes
            .store(1, Ordering::Relaxed);
        sender
            .send(Ok(Received {
                interval: None,
                delivery: None,
                _batch_charges: Vec::new(),
                message: cdcpb::ChangeDataEvent {
                    events: vec![cdcpb::Event {
                        region_id: 1,
                        request_id: 0,
                        event: Some(Event::Error(cdcpb::Error {
                            compatibility: Some(vec![]),
                            congested: Some(vec![]),
                            ..Default::default()
                        })),
                    }],
                    resolved_ts: None,
                },
                _charge: Charge {
                    _permit: permit,
                    bytes: 1,
                    stats: puller.pipeline.store.stats.clone(),
                },
            }))
            .await
            .unwrap();
        let (_stop, mut control) = crate::worker::Control::new(String::new());
        let error = loop {
            if let Err(error) = puller.next(&mut control).await {
                break error;
            }
        };
        assert!(error.to_string().contains("TiKV region 1"));
        assert_eq!(puller.subscriptions[&1].request.request_id, 0);
        drop(puller);
        std::fs::remove_dir_all(root).unwrap();
    }

    async fn isolated() -> (Puller, mpsc::Sender<Result<Received>>, std::path::PathBuf) {
        with_regions(&[1]).await
    }
    async fn with_regions(
        ids: &[u64],
    ) -> (Puller, mpsc::Sender<Result<Received>>, std::path::PathBuf) {
        with_regions_at(ids, 10, None).await
    }
    async fn with_regions_at(
        ids: &[u64],
        checkpoint: u64,
        feed: Option<&str>,
    ) -> (Puller, mpsc::Sender<Result<Received>>, std::path::PathBuf) {
        let id = uuid::Uuid::new_v4().simple().to_string();
        let root = std::env::temp_dir().join(format!("cdc-frame-{id}"));
        let pipeline = Pipeline::new(
            ids.iter().copied(),
            checkpoint,
            feed.unwrap_or(&id),
            &root,
            Default::default(),
            Arc::default(),
        )
        .await
        .unwrap();
        let (sender, receiver) = mpsc::channel(8);
        let flow = Flow {
            readers: None,
            scheduling: Default::default(),
            collector: None,
            raw_pause: Arc::default(),
            limit: Arc::new(Semaphore::new(1 << 20)),
            bytes: 1 << 20,
            stats: pipeline.store.stats.clone(),
        };
        let channel = Endpoint::from_static("http://127.0.0.1:1").connect_lazy();
        let pd = Pd {
            tls: Default::default(),
            gc_client: gc::Client::new(channel.clone()),
            gc_legacy: false,
            client: PdClient::new(channel.clone()),
            keyspace_client: crate::keyspacepb::keyspace_client::KeyspaceClient::new(
                channel.clone(),
            ),
            keyspace: None,
            cluster_id: 42,
            metadata_store: crate::metadata_visibility::Store::shared(42, channel),
            connections: endpoints::Connections::unconnected_test(42, "http://127.0.0.1:1"),
            url: "http://127.0.0.1:1".into(),
            gc_scope: None,
            runtime_gc: false,
            gc_ttl: gc_compat::TTL,
            gc_cleaned: BTreeMap::new(),
            gc_metric_owner: None,
        };
        let puller = Puller {
            collector: None,
            source_ranges: SourceRanges::default(),
            cached_through: 0,
            retired_span_through: 0,
            coverage: resume::Coverage::default(),
            user_tables: false,
            observed: false,
            starts: Vec::new(),
            future: Vec::new(),
            pipeline,
            pd,
            receiver,
            sender: sender.clone(),
            flow,
            _tasks: JoinSet::new(),
            refresh_tasks: JoinSet::new(),
            prefixes: RecordPrefixes {
                width: 1,
                keys: [b"r".to_vec()].into(),
            },
            lock_resolver: locks::background::Background::default(),
            data_prefixes: Vec::new(),
            storage_window: None,
            spans: vec![(b"r".to_vec(), b"s".to_vec())],
            span: None,
            tick: tokio::time::interval_at(
                tokio::time::Instant::now() + Duration::from_millis(1),
                Duration::from_millis(1),
            ),
            subscriptions: ids
                .iter()
                .map(|id| {
                    (
                        *id,
                        ActiveSubscription {
                            request: cdcpb::ChangeDataRequest {
                                region_id: *id,
                                checkpoint_ts: checkpoint,
                                ..Default::default()
                            },
                            address: String::new(),
                            retry_at: None,
                            reload: false,
                        },
                    )
                })
                .collect(),
            last_request_id: ids.iter().copied().max().unwrap_or(0),
            stores: BTreeMap::new(),
            template: cdcpb::ChangeDataRequest {
                register: Some(cdcpb::change_data_request::Register {}),
                ..Default::default()
            },
            last_store_generation: 0,
            members: None,
            metrics_subscription: None,
        };
        (puller, sender, root)
    }

    #[tokio::test]
    async fn independently_resolved_source_ranges_require_complete_geometry() {
        let (mut puller, _sender, root) = with_regions(&[1, 2, 3]).await;
        let span = |start, end| Span {
            table_id: 7,
            start: vec![start],
            end: vec![end],
        };
        puller.source_ranges = [
            (span(1, 3), 1),
            (span(3, 5), 2),
            (
                Span {
                    table_id: 8,
                    ..span(1, 5)
                },
                3,
            ),
        ].into_iter().collect();
        for id in [1, 2, 3] {
            puller
                .pipeline
                .push(
                    id,
                    Row {
                        r#type: LogType::Initialized as i32,
                        ..Default::default()
                    },
                )
                .await
                .unwrap();
        }
        puller.pipeline.resolve(&[1], 80);
        puller.pipeline.resolve(&[2], 30);
        puller.pipeline.resolve(&[3], 20);
        assert_eq!(puller.pipeline.frontier(), 20);
        assert_eq!(puller.span_frontier(&span(1, 3)).unwrap(), 80);
        assert_eq!(puller.span_frontier(&span(3, 5)).unwrap(), 30);
        assert_eq!(puller.span_frontier(&span(1, 5)).unwrap(), 30);
        assert!(puller.span_frontier(&span(0, 5)).is_err());
        assert!(puller.span_frontier(&span(1, 6)).is_err());
        assert!(puller.acknowledge_span(&span(1, 3), 81).await.is_err());
        puller.acknowledge_span(&span(1, 3), 80).await.unwrap();
        assert_eq!(puller.pipeline.checkpoint, 10);
        // The earlier outer subscription still overlaps the request after
        // the nested range ends. It must continue to limit the frontier.
        puller.source_ranges.insert(span(0, 6), 3);
        assert_eq!(puller.span_frontier(&span(5, 6)).unwrap(), 20);
        drop(puller);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[tokio::test]
    async fn target_waits_for_every_region_and_includes_only_transactions_through_the_boundary() {
        let (mut puller, _sender, root) = with_regions(&[1, 2]).await;
        let (_stop, mut control) = crate::worker::Control::new(String::new());
        control.target_ts = 20;
        puller.pipeline.store.begin().await.unwrap();
        puller
            .pipeline
            .push(
                1,
                Row {
                    r#type: LogType::Initialized as i32,
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        for ts in [19, 20, 21] {
            puller
                .pipeline
                .push(
                    1,
                    Row {
                        r#type: LogType::Committed as i32,
                        op_type: 1,
                        start_ts: 11,
                        commit_ts: ts,
                        key: vec![b'r', ts as u8],
                        value: vec![1],
                        ..Default::default()
                    },
                )
                .await
                .unwrap();
        }
        puller.pipeline.resolve(&[1, 2], 30);
        puller.pipeline.store.finish().await.unwrap();
        assert_eq!(puller.next(&mut control).await.unwrap(), Some(10));
        assert!(control.check_finished(10).is_ok());
        puller.pipeline.store.begin().await.unwrap();
        puller
            .pipeline
            .push(
                2,
                Row {
                    r#type: LogType::Initialized as i32,
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        puller.pipeline.resolve(&[2], 30);
        puller.pipeline.store.finish().await.unwrap();
        assert_eq!(puller.next(&mut control).await.unwrap(), Some(20));
        for ts in [19, 20] {
            assert_eq!(puller.pipeline.store.first(20).await.unwrap(), Some(ts));
            assert_eq!(
                puller
                    .pipeline
                    .store
                    .batch(ts, &[], None)
                    .await
                    .unwrap()
                    .len(),
                1
            );
            puller.pipeline.acknowledge(ts).await.unwrap();
        }
        assert!(control
            .check_finished(20)
            .unwrap_err()
            .is::<crate::worker::Finished>());
        assert_eq!(puller.pipeline.store.first(20).await.unwrap(), None);
        assert_eq!(puller.pipeline.store.first(30).await.unwrap(), Some(21));
        drop(puller);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[tokio::test]
    async fn ordered_delivery_wakes_only_for_complete_commits_but_publishes_idle_ranges() {
        for producer in [true, false] {
            let (mut puller, sender, root) = with_regions(&[1, 2]).await;
            puller.tick.reset_after(Duration::from_secs(60));
            let (_stop, mut control) = crate::worker::Control::new(String::new());
            control.ordered_transactions = true;
            control.source_collector = !producer;
            // At 15 there is no ready row. The remote producer must still
            // unblock its peers. The maintainer should wait for both ranges.
            for events in [
                vec![
                    entries(1, 0, vec![initialized(), committed(b"ra", 20, b"a")]),
                    entries(2, 0, vec![initialized()]),
                    resolved(1, 0, 30),
                    resolved(2, 0, 15),
                ],
                vec![
                    entries(2, 0, vec![committed(b"rb", 20, b"b")]),
                    resolved(2, 0, 25),
                ],
            ] {
                sender
                    .send(Ok(Received {
                        interval: None,
                        delivery: None,
                        _batch_charges: Vec::new(),
                        message: cdcpb::ChangeDataEvent {
                            events,
                            resolved_ts: None,
                        },
                        _charge: puller
                            .flow
                            .raw_charge(1, std::future::ready(false))
                            .await
                            .unwrap(),
                    }))
                    .await
                    .unwrap();
            }
            let next = tokio::time::timeout(Duration::from_secs(3), puller.next(&mut control))
                .await
                .expect("ordered progress cannot depend on a maintenance tick")
                .unwrap();
            if producer {
                assert_eq!(next, Some(15));
                puller.pipeline.acknowledge(15).await.unwrap();
                frontier(&mut puller, &mut control, 25).await;
            } else {
                assert_eq!(next, Some(25));
            }
            let rows = puller.pipeline.store.batch(20, &[], None).await.unwrap();
            assert_eq!(rows.len(), 2);
            assert_eq!(puller.flow.stats.queued_bytes.load(Ordering::Relaxed), 0);
            drop(puller);
            std::fs::remove_dir_all(root).unwrap();
        }
    }

    #[tokio::test]
    async fn idle_frontier_returns_without_cancelling_a_sorter_operation() {
        let (mut puller, _sender, root) = isolated().await;
        let (_stop, mut control) = crate::worker::Control::new("mysql://root@127.0.0.1:1".into());
        let result = tokio::time::timeout(Duration::from_secs(2), puller.next(&mut control))
            .await
            .expect("idle polling must yield so callers can renew GC protection");
        assert_eq!(result.unwrap(), Some(10));
        puller.pipeline.store.begin().await.unwrap();
        puller.pipeline.store.finish().await.unwrap();
        drop(puller);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[tokio::test]
    async fn a_due_idle_tick_yields_only_after_the_complete_received_frame_commits() {
        let (mut puller, sender, root) = isolated().await;
        let stats = puller.pipeline.store.stats.clone();
        let mut rows = vec![Row {
            r#type: LogType::Initialized as i32,
            ..Default::default()
        }];
        for id in 0..1024u64 {
            let mut key = b"r".to_vec();
            key.extend_from_slice(&id.to_be_bytes());
            rows.push(Row {
                r#type: LogType::Committed as i32,
                op_type: 1,
                start_ts: 11,
                commit_ts: 20,
                key,
                value: vec![1],
                ..Default::default()
            });
        }
        let permit = Arc::new(Semaphore::new(1)).acquire_owned().await.unwrap();
        stats.queued_bytes.store(1, Ordering::Relaxed);
        sender
            .send(Ok(Received {
                interval: None,
                delivery: None,
                _batch_charges: Vec::new(),
                message: cdcpb::ChangeDataEvent {
                    events: vec![cdcpb::Event {
                        region_id: 1,
                        event: Some(Event::Entries(Entries { entries: rows })),
                        ..Default::default()
                    }],
                    resolved_ts: Some(cdcpb::ResolvedTs {
                        regions: vec![1],
                        ts: 30,
                        ..Default::default()
                    }),
                },
                _charge: Charge {
                    _permit: permit,
                    bytes: 1,
                    stats: stats.clone(),
                },
            }))
            .await
            .unwrap();
        let (_stop, mut control) = crate::worker::Control::new("mysql://root@127.0.0.1:1".into());
        // The 1 ms tick must leave the frame intact until its sorter batch commits.
        loop {
            if puller.next(&mut control).await.unwrap() == Some(30) {
                break;
            }
        }
        assert_eq!(stats.pending_rows.load(Ordering::Relaxed), 1024);
        assert_eq!(stats.queued_bytes.load(Ordering::Relaxed), 0);
        assert_eq!(puller.pipeline.frontier(), 30);
        puller.pipeline.store.begin().await.unwrap();
        puller.pipeline.store.finish().await.unwrap();
        puller.pipeline.acknowledge(30).await.unwrap();
        assert_eq!(puller.next(&mut control).await.unwrap(), Some(30));
        drop(sender);
        drop(puller);
        std::fs::remove_dir_all(root).unwrap();
    }
    #[tokio::test]
    async fn a_sink_completion_yields_only_after_the_complete_received_frame_commits() {
        let (mut puller, sender, root) = isolated().await;
        let stats = puller.pipeline.store.stats.clone();
        let mut rows = vec![Row {
            r#type: LogType::Initialized as i32,
            ..Default::default()
        }];
        for id in 0..1024u64 {
            let mut key = b"r".to_vec();
            key.extend_from_slice(&id.to_be_bytes());
            rows.push(Row {
                r#type: LogType::Committed as i32,
                op_type: 1,
                start_ts: 11,
                commit_ts: 20,
                key,
                value: vec![1],
                ..Default::default()
            });
        }
        let permit = Arc::new(Semaphore::new(1)).acquire_owned().await.unwrap();
        stats.queued_bytes.store(1, Ordering::Relaxed);
        sender
            .send(Ok(Received {
                interval: None,
                delivery: None,
                _batch_charges: Vec::new(),
                message: cdcpb::ChangeDataEvent {
                    events: vec![cdcpb::Event {
                        region_id: 1,
                        event: Some(Event::Entries(Entries { entries: rows })),
                        ..Default::default()
                    }],
                    resolved_ts: Some(cdcpb::ResolvedTs {
                        regions: vec![1],
                        ts: 30,
                        ..Default::default()
                    }),
                },
                _charge: Charge {
                    _permit: permit,
                    bytes: 1,
                    stats: stats.clone(),
                },
            }))
            .await
            .unwrap();
        let (_stop, mut control) = crate::worker::Control::new("mysql://root@127.0.0.1:1".into());
        puller.tick = tokio::time::interval_at(
            tokio::time::Instant::now() + Duration::from_secs(60),
            Duration::from_secs(60),
        );
        // The wake becomes ready on its second poll: after receiving the
        // frame, while the caller may still be waiting on the sorter batch.
        let mut polled = false;
        let wake = std::future::poll_fn(|cx| {
            if polled {
                std::task::Poll::Ready(())
            } else {
                polled = true;
                cx.waker().wake_by_ref();
                std::task::Poll::Pending
            }
        });
        let frontier = tokio::time::timeout(
            Duration::from_secs(5),
            puller.next_or_wake(&mut control, wake),
        )
        .await
        .expect("sink completion must not wait for the 60 second idle tick")
        .unwrap();
        assert_eq!(frontier, Some(30));
        assert_eq!(stats.pending_rows.load(Ordering::Relaxed), 1024);
        assert_eq!(stats.queued_bytes.load(Ordering::Relaxed), 0);
        assert_eq!(puller.pipeline.frontier(), 30);
        puller.pipeline.store.begin().await.unwrap();
        puller.pipeline.store.finish().await.unwrap();
        puller.pipeline.acknowledge(30).await.unwrap();
        assert_eq!(
            puller
                .next_or_wake(&mut control, std::future::ready(()))
                .await
                .unwrap(),
            Some(30)
        );
        drop(sender);
        drop(puller);
        std::fs::remove_dir_all(root).unwrap();
    }
    #[tokio::test]
    async fn sink_completion_wakes_an_idle_source_without_losing_a_cancelled_join() {
        let (mut puller, _sender, root) = isolated().await;
        let (_stop, mut control) = crate::worker::Control::new(String::new());
        let (send, receive) = tokio::sync::oneshot::channel();
        let mut tasks = JoinSet::new();
        tasks.spawn(async move { receive.await.unwrap() });
        let mut completed = None;
        puller.tick = tokio::time::interval(Duration::from_secs(60));
        assert_eq!(
            puller
                .next_or_wake(&mut control, async {
                    completed = tasks.join_next().await;
                })
                .await
                .unwrap(),
            Some(10),
        );
        assert!(completed.is_none());
        assert_eq!(tasks.len(), 1);
        send.send(42).unwrap();
        let frontier = tokio::time::timeout(
            Duration::from_secs(2),
            puller.next_or_wake(&mut control, async {
                completed = tasks.join_next().await;
            }),
        )
        .await
        .expect("completed writer must wake before the next 60 second tick")
        .unwrap();
        assert_eq!(frontier, Some(10));
        assert_eq!(completed.unwrap().unwrap(), 42);
        assert!(tasks.is_empty());
        puller.pipeline.store.begin().await.unwrap();
        puller.pipeline.store.finish().await.unwrap();
        drop(puller);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[tokio::test]
    async fn ordinary_parallel_input_observes_completed_writers_before_the_source_tick() {
        let (mut puller, _sender, root) = isolated().await;
        let (_stop, mut control) = crate::worker::Control::new(String::new());
        let (send, receive) = tokio::sync::oneshot::channel();
        let mut tasks = JoinSet::new();
        tasks.spawn(async move {
            receive.await.unwrap();
            Ok((vec![20, 30], 7))
        });
        let mut completed = None;
        puller.tick = tokio::time::interval(Duration::from_secs(60));
        assert_eq!(
            crate::sql_parallel::receive(&mut puller, &mut control, &mut tasks, &mut completed, false)
                .await
                .unwrap(),
            Some(10)
        );
        assert!(completed.is_none());
        assert_eq!(tasks.len(), 1);
        send.send(()).unwrap();
        assert_eq!(
            tokio::time::timeout(
                Duration::from_secs(2),
                crate::sql_parallel::receive(
                    &mut puller,
                    &mut control,
                    &mut tasks,
                    &mut completed,
                    false,
                ),
            )
            .await
            .expect("ordinary parallel writer must wake before the 60 second source tick")
            .unwrap(),
            Some(10)
        );
        assert_eq!(
            completed.take().unwrap().unwrap().unwrap(),
            (vec![20, 30], 7)
        );
        assert!(tasks.is_empty());
        assert!(tokio::time::timeout(
            Duration::from_millis(20),
            crate::sql_parallel::receive(
                &mut puller,
                &mut control,
                &mut tasks,
                &mut completed,
                false,
            ),
        )
        .await
        .is_err(), "an empty writer set must not spin an idle source");
        assert_eq!(
            tokio::time::timeout(
                Duration::from_secs(2),
                crate::sql_parallel::receive(
                    &mut puller, &mut control, &mut tasks, &mut completed, true,
                ),
            )
            .await
            .expect("resolved backlog must wake before the source tick")
            .unwrap(),
            Some(10),
        );
        puller.pipeline.store.begin().await.unwrap();
        puller.pipeline.store.finish().await.unwrap();
        drop(puller);
        std::fs::remove_dir_all(root).unwrap();
    }
    #[tokio::test]
    async fn storage_windows_retain_rows_until_timer_quota_or_ddl_without_delaying_cancellation() {
        let (mut puller, _sender, root) = isolated().await;
        let (stop, mut control) = crate::worker::Control::new(String::new());
        let mut prefix = vec![b't'];
        prefix.extend_from_slice(&(1u64 ^ (1 << 63)).to_be_bytes());
        prefix.extend_from_slice(b"_r");
        puller.data_prefixes = vec![prefix.clone()];
        puller.storage_window = Some(crate::storage::Window::new(Duration::from_secs(60), 1024));
        let mut key = prefix;
        key.extend_from_slice(&1u64.to_be_bytes());
        puller.pipeline.store.begin().await.unwrap();
        puller.pipeline.push(1, initialized()).await.unwrap();
        puller
            .pipeline
            .push(1, committed(&key, 20, b"value"))
            .await
            .unwrap();
        puller.pipeline.resolve(&[1], 30);
        puller.pipeline.store.finish().await.unwrap();
        assert_eq!(puller.next(&mut control).await.unwrap(), Some(10));
        assert_eq!(puller.pipeline.store.first(30).await.unwrap(), Some(20));
        puller.storage_window = Some(crate::storage::Window::new(Duration::from_secs(60), 1));
        assert_eq!(puller.next(&mut control).await.unwrap(), Some(30));
        assert_eq!(puller.pipeline.checkpoint, 10);
        puller.storage_window = Some(crate::storage::Window::new(
            Duration::from_millis(100),
            1024,
        ));
        puller.tick = tokio::time::interval_at(
            tokio::time::Instant::now() + Duration::from_secs(60),
            Duration::from_secs(60),
        );
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(1), puller.next(&mut control))
                .await
                .unwrap()
                .unwrap(),
            Some(30)
        );
        assert_eq!(puller.pipeline.checkpoint, 10);
        puller.pipeline.acknowledge(30).await.unwrap();
        puller.storage_window = Some(crate::storage::Window::new(Duration::from_secs(60), 1024));
        puller.tick = tokio::time::interval(Duration::from_millis(1));
        let mut ddl = vec![b't'];
        ddl.extend_from_slice(&(999u64 ^ (1 << 63)).to_be_bytes());
        ddl.extend_from_slice(b"_r");
        ddl.extend_from_slice(&1u64.to_be_bytes());
        puller.pipeline.store.begin().await.unwrap();
        puller
            .pipeline
            .push(1, committed(&ddl, 40, b"ddl"))
            .await
            .unwrap();
        puller.pipeline.resolve(&[1], 50);
        puller.pipeline.store.finish().await.unwrap();
        assert_eq!(puller.next(&mut control).await.unwrap(), Some(50));
        assert_eq!(puller.pipeline.checkpoint, 30);
        // A new feed can initially subscribe only to mysql.tidb_ddl_job.
        // Its first CREATE must bypass the DML timer too.
        puller.data_prefixes.clear();
        assert_eq!(puller.next(&mut control).await.unwrap(), Some(50));
        stop.send(true).unwrap();
        assert_eq!(puller.next(&mut control).await.unwrap(), None);
        assert_eq!(puller.pipeline.store.first(50).await.unwrap(), Some(40));
        drop(puller);
        std::fs::remove_dir_all(root).unwrap();
    }
