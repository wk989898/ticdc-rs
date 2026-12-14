use super::*;
use serde_json::{json, Value};
use std::sync::{atomic::AtomicUsize, Mutex as StdMutex};
use tokio::{net::TcpListener, sync::oneshot, task::JoinHandle};

fn fixture() -> Value {
    serde_json::from_str(include_str!(
        "../../../../tests/fixtures/kafka-producer-retry-native.json"
    ))
    .unwrap()
}

fn packet(value: &str) -> Message {
    Message {
        key: b"retry-key".to_vec(),
        value: value.as_bytes().to_vec(),
        claim: None,
        tombstone: false,
        ..Default::default()
    }
}

#[test]
fn original_max_retry_table_matches_pinned_go_root() {
    let original: Value = serde_json::from_str(include_str!(
        "../../../../tests/fixtures/original-kafka-max-retry-table.json"
    ))
    .unwrap();
    let rows = original["rows"].as_array().unwrap();
    assert_eq!(rows.len(), 4);
    for (index, row) in rows.iter().enumerate() {
        let uri = row["sinkURI"].as_str().unwrap();
        let parsed = crate::go_uri::Uri::parse(uri);
        assert!(parsed.is_ok(), "{row}: {parsed:?}");
        let spec = Spec::parse_native(uri, &json!({"sink": {"protocol":"open-protocol"}}));
        assert!(spec.is_ok(), "{row}: {spec:?}");
        let client = Client::new(&spec.unwrap(), "2.6.0");
        assert!(client.is_ok(), "{row}");
        let budget = client.unwrap().producer_max_retry;
        assert_eq!(budget, row["expected"].as_u64().unwrap(), "{row}");
        println!(
            "ORIGINAL_KAFKA_MAX_RETRY {}",
            json!({"index":index, "input":row, "actual":budget})
        );
    }
}

#[test]
fn producer_uri_boundaries_and_error_order_match_actual_go() {
    let data = fixture();
    let rows: Vec<_> = data["rows"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|row| row["kind"] == "uri")
        .collect();
    assert_eq!(rows.len(), 30);
    for row in rows {
        let uri = format!(
            "kafka://127.0.0.1:9092/events?{}",
            row["query"].as_str().unwrap()
        );
        let result = Spec::parse_native(&uri, &json!({"sink":{"protocol":"open-protocol"}}));
        let error = result
            .as_ref()
            .err()
            .map(ToString::to_string)
            .unwrap_or_default();
        let budget = result
            .as_ref()
            .ok()
            .map(|spec| spec.max_retry.unwrap_or(crate::kafka::retry::DEFAULT));
        assert_eq!(
            result.is_ok(),
            row["error_nil"].as_bool().unwrap(),
            "{row}: {error}"
        );
        assert_eq!(error, row["error"].as_str().unwrap(), "{row}");
        assert_eq!(json!(budget), row["producer_retry_max"], "{row}");
        println!(
            "KAFKA_RETRY_URI {}",
            json!({"index":row["index"], "query":row["query"], "error":error, "error_nil":result.is_ok(), "producer_retry_max":budget})
        );
    }
}

#[derive(Clone, Debug)]
struct Produce {
    partition: i32,
    value: String,
}

struct Broker {
    address: std::net::SocketAddr,
    observed: Arc<StdMutex<Vec<Produce>>>,
    metadata_requests: Arc<AtomicUsize>,
    first: oneshot::Receiver<()>,
    stop: oneshot::Sender<()>,
    task: JoinHandle<()>,
}

impl Broker {
    async fn start(failures: usize, code: i16, disconnect: bool) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let samples: Vec<Value> = serde_json::from_str(include_str!(
            "../../../../tests/fixtures/kafka-version-native.json"
        ))
        .unwrap();
        let sample = samples
            .into_iter()
            .find(|row| row["raw"] == "0.9.0.1")
            .unwrap();
        let hex = |s: &str| -> Vec<u8> {
            (0..s.len())
                .step_by(2)
                .map(|i| u8::from_str_radix(&s[i..i + 2], 16).unwrap())
                .collect()
        };
        let mut metadata = hex(sample["requests"]["metadata_events"]["response"]
            .as_str()
            .unwrap());
        let offsets: Vec<_> = metadata
            .windows(4)
            .enumerate()
            .filter_map(|(i, b)| (b == 9092i32.to_be_bytes()).then_some(i))
            .collect();
        assert_eq!(offsets.len(), 1);
        metadata[offsets[0]..offsets[0] + 4]
            .copy_from_slice(&i32::from(address.port()).to_be_bytes());
        let response = hex(sample["requests"]["produce"]["response"].as_str().unwrap());
        let observed = Arc::new(StdMutex::new(Vec::new()));
        let history = observed.clone();
        let metadata_requests = Arc::new(AtomicUsize::new(0));
        let metadata_count = metadata_requests.clone();
        let (stop, mut stopped) = oneshot::channel();
        let (first_tx, first) = oneshot::channel();
        let task = tokio::spawn(async move {
            let mut first_tx = Some(first_tx);
            loop {
                let mut stream = tokio::select! {
                    _ = &mut stopped => return,
                    socket = listener.accept() => socket.unwrap().0,
                };
                loop {
                    let request = tokio::select! {
                        _ = &mut stopped => return,
                        request = async {
                            let length = stream.read_i32().await?;
                            assert!((8..=65536).contains(&length));
                            let mut bytes = vec![0; length as usize];
                            stream.read_exact(&mut bytes).await?;
                            Ok::<_,std::io::Error>(bytes)
                        } => match request { Ok(bytes) => bytes, Err(_) => break },
                    };
                    assert_eq!(i16::from_be_bytes(request[2..4].try_into().unwrap()), 0);
                    let api = i16::from_be_bytes(request[..2].try_into().unwrap());
                    let mut reply = if api == 3 {
                        metadata_count.fetch_add(1, Ordering::Relaxed);
                        metadata.clone()
                    } else {
                        assert_eq!(api, 0);
                        let mut input = Decoder {
                            data: &request[8..],
                            flexible: false,
                        };
                        input.string().unwrap(); // client ID
                        assert_eq!(input.i16().unwrap(), -1);
                        input.i32().unwrap();
                        assert_eq!(input.array().unwrap(), 1);
                        assert_eq!(input.string().unwrap(), "events");
                        assert_eq!(input.array().unwrap(), 1);
                        let partition = input.i32().unwrap();
                        let length = input.i32().unwrap() as usize;
                        let mut record = Decoder {
                            data: input.take(length).unwrap(),
                            flexible: false,
                        };
                        record.i64().unwrap();
                        record.i32().unwrap();
                        record.i32().unwrap(); // CRC
                        assert_eq!(record.i8().unwrap(), 0);
                        assert_eq!(record.i8().unwrap(), 0);
                        let key_size = record.i32().unwrap() as usize;
                        assert_eq!(record.take(key_size).unwrap(), b"retry-key");
                        let value_size = record.i32().unwrap() as usize;
                        let value =
                            String::from_utf8(record.take(value_size).unwrap().to_vec()).unwrap();
                        record.done().unwrap();
                        input.done().unwrap();
                        let attempt = {
                            let mut rows = history.lock().unwrap();
                            rows.push(Produce {
                                partition,
                                value: value.clone(),
                            });
                            rows.iter().filter(|row| row.value == value).count()
                        };
                        let rejected =
                            (value == "retry-value" || value == "first") && attempt <= failures;
                        if rejected && disconnect {
                            if let Some(sender) = first_tx.take() {
                                let _ = sender.send(());
                            }
                            break;
                        }
                        let mut reply = response.clone();
                        reply[20..24].copy_from_slice(&partition.to_be_bytes());
                        reply[24..26]
                            .copy_from_slice(&(if rejected { code } else { 0 }).to_be_bytes());
                        reply
                    };
                    reply[..4].copy_from_slice(&request[4..8]);
                    stream.write_i32(reply.len() as i32).await.unwrap();
                    stream.write_all(&reply).await.unwrap();
                    if api == 0 {
                        if let Some(sender) = first_tx.take() {
                            let _ = sender.send(());
                        }
                    }
                }
            }
        });
        Self {
            address,
            observed,
            metadata_requests,
            first,
            stop,
            task,
        }
    }

    async fn finish(self) -> Vec<Produce> {
        let _ = self.stop.send(());
        tokio::time::timeout(Duration::from_secs(2), self.task)
            .await
            .unwrap()
            .unwrap();
        Arc::try_unwrap(self.observed)
            .unwrap()
            .into_inner()
            .unwrap()
    }

    fn client(&self, query: &str) -> Client {
        let spec = Spec::parse(
            &format!(
                "kafka://{}/events?kafka-version=0.9.0.1{query}",
                self.address
            ),
            vec![],
        )
        .unwrap();
        Client::new(&spec, "0.9.0.1").unwrap()
    }
}

#[tokio::test]
async fn checked_topic_metadata_is_reused_until_produce_requires_a_retry() {
    let broker = Broker::start(1, 6, false).await;
    let client = broker.client("&max-retry=1");
    let metadata = client.metadata(Some("events")).await.unwrap();
    for value in ["first-ok", "second-ok", "retry-value"] {
        client
            .send_with_metadata(
                "events",
                1,
                &packet(value),
                &metadata.cluster,
                metadata.count("events").unwrap(),
                Some(&metadata),
            )
            .await
            .unwrap();
        let count = if value == "retry-value" { 2 } else { 1 };
        assert_eq!(broker.metadata_requests.load(Ordering::Relaxed), count);
    }
    assert_eq!(broker.finish().await.len(), 4);
}

#[tokio::test]
async fn no_ack_refresh_rejects_expanded_topic_before_produce() {
    let broker = Broker::start(0, 0, false).await;
    let client = broker.client("&required-acks=0");
    let metadata = client.metadata(Some("events")).await.unwrap();
    let actual = metadata.count("events").unwrap().unwrap();
    assert!(actual > 1);
    let error = client
        .send_with_metadata(
            "events",
            0,
            &packet("routed-before-expansion"),
            &metadata.cluster,
            Some(actual - 1),
            Some(&metadata),
        )
        .await
        .unwrap_err();
    assert!(error.is::<Fatal>(), "{error:#}");
    assert!(error.to_string().contains("changed partition count"));
    assert_eq!(broker.metadata_requests.load(Ordering::Relaxed), 2);
    assert!(broker.finish().await.is_empty());
}

#[tokio::test]
async fn producer_broker_errors_and_retry_budgets_match_actual_sarama_requests() {
    let data = fixture();
    let rows: Vec<_> = data["rows"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|row| row["kind"] == "network")
        .collect();
    assert_eq!(rows.len(), 16);
    let mut total = 0;
    for row in rows {
        let broker = Broker::start(
            row["injected_failures"].as_u64().unwrap() as usize,
            row["injected_code"].as_i64().unwrap() as i16,
            false,
        )
        .await;
        let client = broker.client(row["query"].as_str().unwrap());
        assert_eq!(client.producer_max_retry, row["budget"].as_u64().unwrap());
        // Kafka 0.9 has no broker-provided cluster ID; this is its stable fallback.
        let cluster = client.metadata(Some("events")).await.unwrap().cluster;
        let result = tokio::time::timeout(
            Duration::from_secs(4),
            client.send("events", 1, &packet("retry-value"), &cluster),
        )
        .await
        .unwrap();
        let code = result
            .as_ref()
            .err()
            .map(|e| match e.downcast_ref::<KafkaError>() {
                Some(KafkaError::MetadataFetch(code)) => *code as i32,
                _ => panic!("unexpected error: {e:#}"),
            })
            .unwrap_or(0);
        let history = broker.finish().await;
        assert_eq!(
            result.is_ok(),
            row["success"].as_bool().unwrap(),
            "{row}: {result:?}"
        );
        assert_eq!(code, row["error_code"].as_i64().unwrap() as i32, "{row}");
        assert_eq!(
            history.len(),
            row["attempts"].as_u64().unwrap() as usize,
            "{row}"
        );
        assert!(history
            .iter()
            .all(|p| p.partition == 1 && p.value == "retry-value"));
        total += history.len();
        println!(
            "KAFKA_RETRY_NETWORK {}",
            json!({"index":row["index"],"input":row,"attempts":history.len(),"success":result.is_ok(),"error_code":code})
        );
    }
    assert_eq!(total, 50);
}

#[tokio::test]
async fn producer_lost_ack_retries_match_actual_sarama_disconnects() {
    let data = fixture();
    let rows: Vec<_> = data["rows"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|row| row["kind"] == "disconnect")
        .collect();
    assert_eq!(rows.len(), 4);
    let mut total = 0;
    for row in rows {
        let broker = Broker::start(
            row["lost_successful_responses"].as_u64().unwrap() as usize,
            0,
            true,
        )
        .await;
        let client = broker.client(row["query"].as_str().unwrap());
        assert_eq!(client.producer_max_retry, row["budget"].as_u64().unwrap());
        let cluster = client.metadata(Some("events")).await.unwrap().cluster;
        let result = tokio::time::timeout(
            Duration::from_secs(4),
            client.send("events", 1, &packet("retry-value"), &cluster),
        )
        .await
        .unwrap();
        let history = broker.finish().await;
        assert_eq!(
            result.is_ok(),
            row["success"].as_bool().unwrap(),
            "{row}: {result:?}"
        );
        assert_eq!(
            history.len(),
            row["attempts"].as_u64().unwrap() as usize,
            "{row}"
        );
        assert!(history
            .iter()
            .all(|p| p.partition == 1 && p.value == "retry-value"));
        total += history.len();
        println!(
            "KAFKA_RETRY_DISCONNECT {}",
            json!({"index":row["index"],"input":row,"attempts":history.len(),"success":result.is_ok()})
        );
    }
    assert_eq!(total, 13);
}

#[tokio::test]
async fn same_partition_waits_for_retries_while_other_partition_progresses() {
    let mut broker = Broker::start(2, 6, false).await;
    let client = Arc::new(broker.client("&max-retry=2"));
    let cluster = client.metadata(Some("events")).await.unwrap().cluster;
    let send = |partition, value| {
        let client = client.clone();
        let cluster = cluster.clone();
        tokio::spawn(async move {
            client
                .send("events", partition, &packet(value), &cluster)
                .await
        })
    };
    let first = send(1, "first");
    tokio::time::timeout(Duration::from_secs(2), &mut broker.first)
        .await
        .unwrap()
        .unwrap();
    let second = send(1, "second");
    let other = send(2, "other");
    tokio::time::timeout(Duration::from_secs(2), async {
        first.await.unwrap().unwrap();
        second.await.unwrap().unwrap();
        other.await.unwrap().unwrap();
    })
    .await
    .unwrap();
    let history = broker.finish().await;
    let same: Vec<_> = history
        .iter()
        .filter(|p| p.partition == 1)
        .map(|p| p.value.as_str())
        .collect();
    assert_eq!(same, ["first", "first", "first", "second"]);
    assert_eq!(history.iter().filter(|p| p.partition == 2).count(), 1);
    assert!(
        history.iter().position(|p| p.value == "other").unwrap()
            < history.iter().rposition(|p| p.value == "first").unwrap(),
        "{history:?}"
    );
}

#[tokio::test]
async fn cancelling_a_retry_releases_partition_without_replaying_cancelled_record() {
    let mut broker = Broker::start(8, 6, false).await;
    let client = Arc::new(broker.client("&max-retry=7"));
    let cluster = client.metadata(Some("events")).await.unwrap().cluster;
    let writer = client.clone();
    let expected = cluster.clone();
    let first =
        tokio::spawn(async move { writer.send("events", 1, &packet("first"), &expected).await });
    tokio::time::timeout(Duration::from_secs(2), &mut broker.first)
        .await
        .unwrap()
        .unwrap();
    first.abort();
    assert!(first.await.unwrap_err().is_cancelled());
    tokio::time::timeout(
        Duration::from_secs(2),
        client.send("events", 1, &packet("second"), &cluster),
    )
    .await
    .unwrap()
    .unwrap();
    let history = broker.finish().await;
    assert_eq!(
        history.iter().map(|p| p.value.as_str()).collect::<Vec<_>>(),
        ["first", "second"]
    );
}
