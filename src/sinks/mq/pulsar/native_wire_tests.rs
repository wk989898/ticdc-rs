//! An owned loopback Pulsar peer exercises actual SDK frames and receipt timers.
use super::*;
use ::pulsar::message::proto::{self, base_command::Type, BaseCommand};
use prost::Message as ProstMessage;
use std::sync::atomic::{AtomicUsize, Ordering};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
    sync::watch,
};

trait Stream: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send {}
impl<T: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send> Stream for T {}
type Writer = Box<dyn tokio::io::AsyncWrite + Unpin + Send>;

pub(super) struct Peer {
    pub(super) uri: String,
    stop: watch::Sender<bool>,
    task: tokio::task::JoinHandle<()>,
    sends: Arc<AtomicUsize>,
    frames: Arc<Mutex<Vec<Vec<u8>>>>,
    pub(super) authentication: Arc<Mutex<Vec<(String, Vec<u8>)>>>,
}

async fn reply(writer: &Arc<Mutex<Writer>>, command: BaseCommand) {
    let bytes = command.encode_to_vec();
    let mut frame = Vec::with_capacity(bytes.len() + 8);
    frame.extend_from_slice(&((bytes.len() + 4) as u32).to_be_bytes());
    frame.extend_from_slice(&(bytes.len() as u32).to_be_bytes());
    frame.extend_from_slice(&bytes);
    let _ = writer.lock().await.write_all(&frame).await;
}

impl Peer {
    pub(super) async fn start(delay: Duration, drop_first_send: bool) -> Self {
        Self::start_tls(delay, drop_first_send, None).await
    }

    pub(super) async fn start_tls(
        delay: Duration,
        drop_first_send: bool,
        tls: Option<tokio_rustls::TlsAcceptor>,
    ) -> Self {
        Self::start_timing(delay, drop_first_send, tls, Duration::ZERO).await
    }

    pub(super) async fn start_timing(
        delay: Duration,
        drop_first_send: bool,
        tls: Option<tokio_rustls::TlsAcceptor>,
        handshake_delay: Duration,
    ) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let uri = format!(
            "{}://{}",
            if tls.is_some() {
                "pulsar+ssl"
            } else {
                "pulsar"
            },
            listener.local_addr().unwrap()
        );
        let (stop, mut stopped) = watch::channel(false);
        let sends = Arc::new(AtomicUsize::new(0));
        let frames = Arc::new(Mutex::new(Vec::new()));
        let authentication = Arc::new(Mutex::new(Vec::new()));
        let captured_auth = authentication.clone();
        let (url, count, captured) = (uri.clone(), sends.clone(), frames.clone());
        let task = tokio::spawn(async move {
            loop {
                let stream = tokio::select! {
                    _ = stopped.changed() => break,
                    stream = listener.accept() => stream.unwrap().0,
                };
                let stream: Box<dyn Stream> = match &tls {
                    Some(tls) => match tls.accept(stream).await {
                        Ok(stream) => Box::new(stream),
                        Err(_) => continue,
                    },
                    None => Box::new(stream),
                };
                let (mut reader, writer) = tokio::io::split(stream);
                let writer: Arc<Mutex<Writer>> = Arc::new(Mutex::new(Box::new(writer)));
                let captured_auth = captured_auth.clone();
                let (url, count, captured) = (url.clone(), count.clone(), captured.clone());
                let mut connection_stop = stopped.clone();
                tokio::spawn(async move {
                    loop {
                        let length = tokio::select! {
                            _ = connection_stop.changed() => break,
                            length = reader.read_u32() => match length { Ok(value) => value as usize, Err(_) => break },
                        };
                        assert!((4..=16 * 1024 * 1024).contains(&length));
                        let mut frame = vec![0; length];
                        reader.read_exact(&mut frame).await.unwrap();
                        let size = u32::from_be_bytes(frame[..4].try_into().unwrap()) as usize;
                        assert!(size <= frame.len() - 4);
                        let command = BaseCommand::decode(&frame[4..4 + size]).unwrap();
                        let response = match Type::try_from(command.r#type).unwrap() {
                            Type::Connect => {
                                let connect = command.connect.unwrap();
                                captured_auth.lock().await.push((connect.auth_method_name.unwrap_or_default(), connect.auth_data.unwrap_or_default()));
                                tokio::time::sleep(handshake_delay).await;
                                BaseCommand { r#type: Type::Connected as i32,
                                    connected: Some(proto::CommandConnected { server_version: "owned-fixture".into(),
                                        protocol_version: Some(21), max_message_size: Some(5 * 1024 * 1024), ..Default::default() }), ..Default::default() }
                            },
                            Type::PartitionedMetadata => BaseCommand { r#type: Type::PartitionedMetadataResponse as i32,
                                partition_metadata_response: Some(proto::CommandPartitionedTopicMetadataResponse {
                                    request_id: command.partition_metadata.unwrap().request_id, partitions: Some(0),
                                    response: Some(proto::command_partitioned_topic_metadata_response::LookupType::Success as i32), ..Default::default() }), ..Default::default() },
                            Type::Lookup => BaseCommand { r#type: Type::LookupResponse as i32,
                                lookup_topic_response: Some(proto::CommandLookupTopicResponse {
                                    request_id: command.lookup_topic.unwrap().request_id, broker_service_url: Some(url.clone()),
                                    response: Some(proto::command_lookup_topic_response::LookupType::Connect as i32), authoritative: Some(true), ..Default::default() }), ..Default::default() },
                            Type::Producer => {
                                let producer = command.producer.unwrap();
                                BaseCommand { r#type: Type::ProducerSuccess as i32,
                                    producer_success: Some(proto::CommandProducerSuccess { request_id: producer.request_id,
                                        producer_name: producer.producer_name.unwrap_or_else(|| "owned-producer".into()), producer_ready: Some(true), ..Default::default() }), ..Default::default() }
                            }
                            Type::Send => {
                                let send = command.send.unwrap();
                                captured.lock().await.push(frame[4 + size..].to_vec());
                                let index = count.fetch_add(1, Ordering::SeqCst);
                                if drop_first_send && index == 0 { break; }
                                let writer = writer.clone();
                                let mut receipt_stop = connection_stop.clone();
                                tokio::spawn(async move {
                                    tokio::select! { _ = receipt_stop.changed() => return, _ = tokio::time::sleep(delay) => {} }
                                    reply(&writer, BaseCommand { r#type: Type::SendReceipt as i32,
                                        send_receipt: Some(proto::CommandSendReceipt { producer_id: send.producer_id,
                                            sequence_id: send.sequence_id, message_id: Some(proto::MessageIdData {
                                                ledger_id: 1, entry_id: index as u64, ..Default::default() }), ..Default::default() }), ..Default::default() }).await;
                                });
                                continue;
                            }
                            Type::CloseProducer => BaseCommand { r#type: Type::Success as i32,
                                success: Some(proto::CommandSuccess { request_id: command.close_producer.unwrap().request_id, ..Default::default() }), ..Default::default() },
                            Type::Ping => BaseCommand { r#type: Type::Pong as i32, pong: Some(proto::CommandPong {}), ..Default::default() },
                            other => panic!("unexpected owned peer request {other:?}"),
                        };
                        reply(&writer, response).await;
                    }
                });
            }
        });
        Self {
            uri,
            stop,
            task,
            sends,
            frames,
            authentication,
        }
    }

    async fn producer(
        &self,
        operation: Duration,
        options: ProducerOptions,
    ) -> Producer<TokioExecutor> {
        let client: Client<_> = Client::builder(&self.uri, TokioExecutor)
            .with_connection_retry_options(ConnectionRetryOptions {
                max_retries: 1,
                connection_timeout: Duration::ZERO,
                ..Default::default()
            })
            .with_operation_retry_options(OperationRetryOptions {
                operation_timeout: operation,
                max_retries: Some(0),
                retry_delay: Duration::from_millis(10),
            })
            .build()
            .await
            .unwrap();
        client
            .producer()
            .with_topic("persistent://public/default/native-options")
            .with_options(options)
            .build()
            .await
            .unwrap()
    }
}

impl Drop for Peer {
    fn drop(&mut self) {
        let _ = self.stop.send(true);
        self.task.abort();
    }
}

#[tokio::test]
async fn native_pulsar_receipt_queue_enqueues_a_full_batch_before_confirmation() {
    let peer = Peer::start(Duration::from_millis(100), false).await;
    let mut spec = Spec::parse(&format!("{}/native-options", peer.uri), vec![]).unwrap();
    let options = native_options::Options {
        batching_max_messages: 16,
        batching_max_publish_delay_ns: 1_000_000_000,
        ..Default::default()
    };
    let mut producer = peer
        .producer(options.operation_timeout(), options.producer_options())
        .await;
    spec.native_options = Some(options);
    let acknowledged = Arc::new(std::sync::Mutex::new(Vec::new()));
    let mut queue = receipts::Queue::default();
    for index in 0..16 {
        queue.reserve(1).await.unwrap();
        let confirmed = acknowledged.clone();
        let message = crate::message::Message {
            value: vec![index],
            ..Default::default()
        }
        .with_callback(move || confirmed.lock().unwrap().push(index));
        let receipt = spec
            .enqueue(
                &mut producer,
                ::pulsar::producer::Message {
                    payload: message.value.clone(),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        queue.push(message, "native-options", spec.confirm(receipt));
    }
    assert!(acknowledged.lock().unwrap().is_empty());
    tokio::time::timeout(Duration::from_secs(3), queue.finish())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(*acknowledged.lock().unwrap(), (0..16).collect::<Vec<_>>());
    assert_eq!(peer.sends.load(Ordering::SeqCst), 1);
    producer.close().await.unwrap();
}

#[tokio::test]
async fn native_publish_accepts_receipt_after_operation_timeout() {
    let peer = Peer::start(Duration::from_millis(1500), false).await;
    let mut spec = Spec::parse(&format!("{}/native-options", peer.uri), vec![]).unwrap();
    let options = native_options::Options::from_config(
        &serde_json::json!({"operation-timeout":1,"send-timeout":3}),
    )
    .unwrap();
    let mut producer = peer
        .producer(options.operation_timeout(), options.producer_options())
        .await;
    spec.native_options = Some(options);
    tokio::time::timeout(
        Duration::from_secs(4),
        spec.publish(
            &mut producer,
            ::pulsar::producer::Message {
                payload: b"after-operation-deadline".to_vec(),
                ..Default::default()
            },
        ),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(peer.sends.load(Ordering::SeqCst), 1);
    producer.close().await.unwrap();
}

#[tokio::test]
async fn native_send_expiry_is_shorter_than_operation_timeout() {
    let peer = Peer::start(Duration::from_millis(500), false).await;
    let mut producer = peer
        .producer(
            Duration::from_secs(2),
            ProducerOptions {
                send_timeout: Some(Duration::from_millis(100)),
                ..Default::default()
            },
        )
        .await;
    let start = std::time::Instant::now();
    let result = tokio::time::timeout(Duration::from_millis(800), async {
        producer.send_non_blocking("expire").await?.await
    })
    .await
    .unwrap();
    assert!(result.is_err());
    assert!(start.elapsed() < Duration::from_millis(450));
    producer.close().await.unwrap();
}

#[tokio::test]
async fn disabled_send_expiry_does_not_inherit_operation_timeout() {
    let peer = Peer::start(Duration::from_millis(250), false).await;
    let mut producer = peer
        .producer(
            Duration::from_millis(80),
            ProducerOptions {
                send_timeout: Some(Duration::ZERO),
                ..Default::default()
            },
        )
        .await;
    tokio::time::timeout(Duration::from_secs(2), async {
        producer.send_non_blocking("unbounded").await?.await
    })
    .await
    .unwrap()
    .unwrap();
    producer.close().await.unwrap();
}

#[tokio::test]
async fn native_batch_delay_precedes_the_message_acknowledgement_deadline() {
    let peer = Peer::start(Duration::from_millis(40), false).await;
    let mut producer = peer
        .producer(
            Duration::from_millis(20),
            ProducerOptions {
                batching_enabled: Some(true),
                batch_size: Some(2),
                batch_timeout: Some(Duration::from_millis(180)),
                send_timeout: Some(Duration::from_millis(100)),
                ..Default::default()
            },
        )
        .await;
    let start = std::time::Instant::now();
    tokio::time::timeout(Duration::from_secs(2), async {
        producer.send_non_blocking("batch").await?.await
    })
    .await
    .unwrap()
    .unwrap();
    assert!(start.elapsed() >= Duration::from_millis(180));
    let frames = peer.frames.lock().await;
    assert_eq!(&frames[0][..2], &[0x0e, 0x01]);
    let size = u32::from_be_bytes(frames[0][6..10].try_into().unwrap()) as usize;
    let metadata = proto::MessageMetadata::decode(&frames[0][10..10 + size]).unwrap();
    assert_eq!(metadata.num_messages_in_batch, Some(1));
    drop(frames);
    producer.close().await.unwrap();
}

#[tokio::test]
async fn native_producer_recreation_restarts_the_configured_send_deadline() {
    let peer = Peer::start(Duration::from_millis(450), true).await;
    let mut producer = peer
        .producer(
            Duration::from_millis(40),
            ProducerOptions {
                send_timeout: Some(Duration::from_millis(500)),
                ..Default::default()
            },
        )
        .await;
    let start = std::time::Instant::now();
    let result = tokio::time::timeout(Duration::from_secs(2), async {
        producer.send_non_blocking("resend").await?.await
    })
    .await
    .unwrap();
    result.unwrap();
    assert!(start.elapsed() > Duration::from_millis(500));
    assert!(peer.sends.load(Ordering::SeqCst) >= 2);
    producer.close().await.unwrap();
}

#[tokio::test]
async fn native_compression_encoders_emit_interoperable_wire_payloads() {
    let payload = b"native payload with repetitive repetitive repetitive text";
    for (name, code) in [("lz4", 1), ("zlib", 2), ("zstd", 3)] {
        let peer = Peer::start(Duration::ZERO, false).await;
        let options = native_options::Options::from_config(
            &serde_json::json!({"compression-type":name,"batching-max-messages":1}),
        )
        .unwrap();
        let mut sdk = options.producer_options();
        sdk.batching_enabled = Some(false);
        let mut producer = peer.producer(Duration::from_secs(1), sdk).await;
        producer
            .send_non_blocking(payload.as_slice())
            .await
            .unwrap()
            .await
            .unwrap();
        let frames = peer.frames.lock().await;
        let bytes = &frames[0];
        assert_eq!(&bytes[..2], &[0x0e, 0x01]);
        let size = u32::from_be_bytes(bytes[6..10].try_into().unwrap()) as usize;
        let metadata = proto::MessageMetadata::decode(&bytes[10..10 + size]).unwrap();
        assert_eq!(metadata.compression, Some(code));
        assert_eq!(metadata.uncompressed_size, Some(payload.len() as u32));
        let compressed = &bytes[10 + size..];
        let decoded = match name {
            "lz4" => lz4_flex::block::decompress(compressed, payload.len()).unwrap(),
            "zlib" => {
                use std::io::Read;
                let mut out = Vec::new();
                flate2::read::ZlibDecoder::new(compressed)
                    .read_to_end(&mut out)
                    .unwrap();
                out
            }
            "zstd" => zstd::stream::decode_all(compressed).unwrap(),
            _ => unreachable!(),
        };
        assert_eq!(decoded, payload);
        drop(frames);
        producer.close().await.unwrap();
    }
}

// Explicit differential probe: the normal suite does not require a Go toolchain or binary.
#[tokio::test]
#[ignore = "requires the retained pinned Go SDK producer reference binary"]
async fn native_original_go_sdk_matches_message_deadline_boundaries() {
    let program = std::env::var_os("TICDC_PINNED_GO_PULSAR_PRODUCER")
        .expect("set TICDC_PINNED_GO_PULSAR_PRODUCER to the retained reference binary");
    for (name, operation, send, batch, delay, drop_first, success, minimum) in [
        (
            "receipt_after_operation",
            "1s",
            "3s",
            false,
            1500,
            false,
            true,
            1400,
        ),
        ("send_expiry", "2s", "100ms", false, 500, false, false, 80),
        (
            "expiry_disabled",
            "80ms",
            "-1s",
            false,
            250,
            false,
            true,
            200,
        ),
        (
            "batch_precedes_expiry",
            "20ms",
            "100ms",
            true,
            40,
            false,
            true,
            180,
        ),
        (
            "resend_restarts_expiry",
            "1s",
            "500ms",
            false,
            450,
            true,
            true,
            500,
        ),
    ] {
        let peer = Peer::start(Duration::from_millis(delay), drop_first).await;
        let output = tokio::time::timeout(
            Duration::from_secs(8),
            tokio::process::Command::new(&program)
                .args([
                    "-url",
                    &peer.uri,
                    "-operation-timeout",
                    operation,
                    "-send-timeout",
                    send,
                    if batch { "-batch=true" } else { "-batch=false" },
                    "-batch-delay",
                    "180ms",
                ])
                .kill_on_drop(true)
                .output(),
        )
        .await
        .unwrap()
        .unwrap();
        assert!(
            output.status.success(),
            "{name}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        let result: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
        println!("ORIGINAL_GO_PRODUCER {name} {result}");
        assert_eq!(result["success"], success, "{name}: {result}");
        assert!(
            result["elapsed_ns"].as_u64().unwrap() >= minimum * 1_000_000,
            "{name}: {result}"
        );
        assert!(peer.sends.load(Ordering::SeqCst) >= if drop_first { 2 } else { 1 });
    }
    // Exercise the same delayed broker with the pinned SDK and the native client.
    for (name, connection, operation, connection_ns, operation_ns, handshake_ms) in [
        ("plain_zero", "0", "1s", 0, 1_000_000_000, 10),
        (
            "plain_negative",
            "-1s",
            "1s",
            -1_000_000_000,
            1_000_000_000,
            10,
        ),
        (
            "dial_budget_excludes_protocol",
            "50ms",
            "1s",
            50_000_000,
            1_000_000_000,
            250,
        ),
        (
            "rpc_budget_excludes_protocol",
            "1s",
            "50ms",
            1_000_000_000,
            50_000_000,
            250,
        ),
    ] {
        let peer = Peer::start_timing(
            Duration::ZERO,
            false,
            None,
            Duration::from_millis(handshake_ms),
        )
        .await;
        let topic = "persistent://public/default/native-options";
        let output = tokio::time::timeout(
            Duration::from_secs(8),
            tokio::process::Command::new(&program)
                .args([
                    "-url",
                    &peer.uri,
                    "-topic",
                    topic,
                    "-partitions-only",
                    "-connection-timeout",
                    connection,
                    "-operation-timeout",
                    operation,
                ])
                .kill_on_drop(true)
                .output(),
        )
        .await
        .unwrap()
        .unwrap();
        assert!(
            output.status.success(),
            "{name}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        let go: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
        assert_eq!(go["success"], true, "{name}: {go}");
        assert_eq!(go["partitions"].as_array().unwrap().len(), 1);
        assert!(
            go["elapsed_ns"].as_u64().unwrap() >= handshake_ms * 1_000_000,
            "{name}: {go}"
        );
        let mut spec =
            Spec::parse_native(&format!("{}/{topic}", peer.uri), &serde_json::json!({})).unwrap();
        let options = spec.native_options.as_mut().unwrap();
        options.connection_timeout_ns = connection_ns;
        options.operation_timeout_ns = operation_ns;
        let started = std::time::Instant::now();
        let rust = tokio::time::timeout(Duration::from_secs(2), async {
            let client = spec.client().await?;
            spec.operation(client.lookup_partitioned_topic_number(&spec.topic))
                .await
        })
        .await
        .unwrap()
        .unwrap();
        let elapsed = started.elapsed();
        assert_eq!(rust, 0);
        assert!(elapsed >= Duration::from_millis(handshake_ms));
        println!(
            "ORIGINAL_GO_TIMEOUT {}",
            serde_json::json!({
                "case":name,"go":go,"rust_partitions":rust,"rust_elapsed_ns":elapsed.as_nanos(),
                "handshake_delay_ms":handshake_ms,"connection_timeout_ns":connection_ns,"operation_timeout_ns":operation_ns
            })
        );
    }
}

#[tokio::test]
async fn native_plain_dial_and_protocol_handshake_budgets_are_independent() {
    for (connection_ns, operation_ns, handshake_ms) in [
        (-1_000_000_000, 1_000_000_000, 10),
        (50_000_000, 1_000_000_000, 250),
        (1_000_000_000, 50_000_000, 250),
    ] {
        let peer = Peer::start_timing(
            Duration::ZERO,
            false,
            None,
            Duration::from_millis(handshake_ms),
        )
        .await;
        let mut spec = Spec::parse_native(
            &format!("{}/native-options", peer.uri),
            &serde_json::json!({}),
        )
        .unwrap();
        let options = spec.native_options.as_mut().unwrap();
        options.connection_timeout_ns = connection_ns;
        options.operation_timeout_ns = operation_ns;
        let started = std::time::Instant::now();
        let client = tokio::time::timeout(Duration::from_secs(2), spec.client())
            .await
            .unwrap()
            .unwrap();
        assert!(started.elapsed() >= Duration::from_millis(handshake_ms));
        assert_eq!(
            client
                .lookup_partitioned_topic_number(&spec.topic)
                .await
                .unwrap(),
            0
        );
    }
}

#[tokio::test]
async fn legacy_connection_timeout_still_covers_the_complete_handshake() {
    let peer = Peer::start_timing(Duration::ZERO, false, None, Duration::from_millis(250)).await;
    let result = tokio::time::timeout(
        Duration::from_secs(1),
        Client::builder(&peer.uri, TokioExecutor)
            .with_connection_retry_options(ConnectionRetryOptions {
                max_retries: 0,
                connection_timeout: Duration::from_millis(50),
                ..Default::default()
            })
            .build(),
    )
    .await
    .unwrap();
    assert!(result.is_err());
}

#[tokio::test]
async fn native_protocol_handshake_has_its_own_explicit_timeout() {
    let peer = Peer::start_timing(Duration::ZERO, false, None, Duration::from_millis(250)).await;
    let result = tokio::time::timeout(
        Duration::from_secs(1),
        Client::builder(&peer.uri, TokioExecutor)
            .with_connection_retry_options(ConnectionRetryOptions {
                max_retries: 0,
                connection_timeout: Duration::from_secs(1),
                protocol_handshake_timeout: Some(Duration::from_millis(50)),
                ..Default::default()
            })
            .build(),
    )
    .await
    .unwrap();
    assert!(result.is_err());
}
