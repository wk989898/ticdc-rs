use super::*;
use serde_json::{json, Value};
use std::sync::Mutex as StdMutex;
use tokio::{net::TcpListener, sync::oneshot, task::JoinHandle};

fn packet() -> Message {
    Message {
        key: vec![],
        value: b"acks-witness".to_vec(),
        claim: None,
        tombstone: false,
        ..Default::default()
    }
}

#[derive(Clone, Debug)]
struct Produce {
    partition: i32,
    acks: i16,
    value: String,
}

struct Broker {
    address: std::net::SocketAddr,
    connections: Arc<AtomicI32>,
    observed: Arc<StdMutex<Vec<Produce>>>,
    stop: oneshot::Sender<()>,
    task: JoinHandle<()>,
}

impl Broker {
    async fn start(failures: usize, code: i16, required_acks: i16) -> Self {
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
        let connections = Arc::new(AtomicI32::new(0));
        let connected = connections.clone();
        let (stop, mut stopped) = oneshot::channel();
        let task = tokio::spawn(async move {
            loop {
                let mut stream = tokio::select! {
                    _ = &mut stopped => return,
                    socket = listener.accept() => socket.unwrap().0,
                };
                connected.fetch_add(1, Ordering::SeqCst);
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
                        metadata.clone()
                    } else {
                        assert_eq!(api, 0);
                        let mut input = Decoder {
                            data: &request[8..],
                            flexible: false,
                        };
                        input.string().unwrap(); // client ID
                        let acks = input.i16().unwrap();
                        assert_eq!(acks, required_acks);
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
                        // The actual Go producer leaves Key nil. Kafka encodes
                        // a null key as -1, rather than an empty byte string.
                        assert_eq!(record.i32().unwrap(), -1);
                        let value_size = record.i32().unwrap() as usize;
                        let value =
                            String::from_utf8(record.take(value_size).unwrap().to_vec()).unwrap();
                        record.done().unwrap();
                        input.done().unwrap();
                        let attempt = {
                            let mut rows = history.lock().unwrap();
                            rows.push(Produce {
                                partition,
                                acks,
                                value: value.clone(),
                            });
                            rows.iter().filter(|row| row.value == value).count()
                        };
                        if acks == 0 {
                            continue;
                        }
                        let rejected = attempt <= failures;
                        let mut reply = response.clone();
                        reply[20..24].copy_from_slice(&partition.to_be_bytes());
                        reply[24..26]
                            .copy_from_slice(&(if rejected { code } else { 0 }).to_be_bytes());
                        reply
                    };
                    reply[..4].copy_from_slice(&request[4..8]);
                    stream.write_i32(reply.len() as i32).await.unwrap();
                    stream.write_all(&reply).await.unwrap();
                }
            }
        });
        Self {
            address,
            connections,
            observed,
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
async fn acknowledged_and_no_response_produce_match_actual_sarama() {
    let fixture: Value = serde_json::from_str(include_str!(
        "../../../../tests/fixtures/kafka-required-acks-native.json"
    ))
    .unwrap();
    let rows: Vec<_> = fixture["rows"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|row| row["kind"] == "network")
        .collect();
    assert_eq!(rows.len(), 8);
    let mut total = 0;
    let mut no_response = 0;
    for row in rows {
        let acks = row["acks"].as_i64().unwrap() as i16;
        let broker = Broker::start(
            row["failures"].as_u64().unwrap() as usize,
            row["injected_code"].as_i64().unwrap() as i16,
            acks,
        )
        .await;
        let client = broker.client(row["query"].as_str().unwrap());
        assert_eq!(client.required_acks, acks);
        assert_eq!(client.producer_max_retry, row["budget"].as_u64().unwrap());
        let cluster = client.metadata(Some("events")).await.unwrap().cluster;
        let mut successes = 0;
        for _ in 0..row["messages"].as_u64().unwrap() {
            let result = tokio::time::timeout(
                Duration::from_secs(2),
                client.send("events", 0, &packet(), &cluster),
            )
            .await
            .unwrap();
            assert_eq!(
                result.is_ok(),
                row["success"].as_bool().unwrap(),
                "{row}: {result:?}"
            );
            if result.is_ok() {
                successes += 1;
            } else {
                let error = result.unwrap_err();
                let Some(KafkaError::MetadataFetch(code)) = error.downcast_ref::<KafkaError>()
                else {
                    panic!("unexpected producer error: {error:#}")
                };
                assert_eq!(*code as i32, row["injected_code"].as_i64().unwrap() as i32);
            }
        }
        // This reply also fences the no-response writes, and detects a stale
        // response or lost socket after two consecutive zero-ack records.
        let after = tokio::time::timeout(Duration::from_secs(2), client.metadata(Some("events")))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(after.cluster, cluster);
        assert_eq!(broker.connections.load(Ordering::SeqCst), 1);
        let history = broker.finish().await;
        assert_eq!(history.len(), row["attempts"].as_u64().unwrap() as usize);
        assert_eq!(successes, row["successes"].as_u64().unwrap());
        assert!(history
            .iter()
            .all(|p| p.partition == 0 && p.acks == acks && p.value == "acks-witness"));
        let nil_responses = if acks == 0 { history.len() } else { 0 };
        assert_eq!(
            nil_responses,
            row["nil_responses"].as_u64().unwrap() as usize
        );
        total += history.len();
        no_response += nil_responses;
        println!(
            "KAFKA_REQUIRED_ACKS_NETWORK {}",
            json!({"index":row["index"],"input":row,"attempts":history.len(),"successes":successes,"success":successes==row["messages"].as_u64().unwrap(),"nil_responses":nil_responses,"connections":1})
        );
    }
    assert_eq!(total, 12);
    assert_eq!(no_response, 4);
}

#[tokio::test]
async fn new_topic_replication_guard_obeys_acks_and_creation_boundaries() {
    // Existing topics, disabled auto-create, and local/no-response producers do
    // not query min ISR. Query failure/missing values preserve Go's fallback.
    for (
        index,
        (exists, auto, acks, raw, query_error, expected_error, expected_lookups, expected_creates),
    ) in [
        (
            false,
            true,
            -1,
            Some("2"),
            false,
            Some("CDC:ErrKafkaInvalidConfig"),
            1,
            0,
        ),
        (true, true, -1, Some("2"), false, None, 0, 0),
        (
            false,
            false,
            -1,
            Some("2"),
            false,
            Some("auto-create-topic=false"),
            0,
            0,
        ),
        (false, true, 0, Some("2"), false, None, 0, 1),
        (false, true, 1, Some("2"), false, None, 0, 1),
        (false, true, -1, None, false, None, 1, 1),
        (false, true, -1, Some("2"), true, None, 1, 1),
        (
            false,
            true,
            -1,
            Some("bad"),
            false,
            Some("CDC:ErrKafkaAdminAPI"),
            1,
            0,
        ),
        (false, true, -1, Some("1"), false, None, 1, 1),
    ]
    .into_iter()
    .enumerate()
    {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let requests = Arc::new(StdMutex::new(Vec::new()));
        let history = requests.clone();
        let (stop, mut stopped) = oneshot::channel();
        let task = tokio::spawn(async move {
            let mut present = exists;
            loop {
                let mut stream = tokio::select! {_=&mut stopped=>return, socket=listener.accept()=>socket.unwrap().0};
                loop {
                    let request = tokio::select! {
                        _=&mut stopped=>return,
                        request=async {
                            let length=stream.read_i32().await?;
                            assert!((8..=65536).contains(&length));
                            let mut request=vec![0;length as usize];stream.read_exact(&mut request).await?;
                            Ok::<_,std::io::Error>(request)
                        }=>match request {Ok(request)=>request,Err(_)=>break}
                    };
                    let mut input = Decoder {
                        data: &request,
                        flexible: false,
                    };
                    let api = input.i16().unwrap();
                    let version = input.i16().unwrap();
                    let correlation = input.i32().unwrap();
                    input.string().unwrap();
                    let mut reply = Encoder::default();
                    reply.i32(correlation);
                    match api {
                        18 => {
                            assert_eq!(version, 0);
                            reply.i16(0);
                            reply.i32(7);
                            for (key, max) in
                                [(0, 0), (1, 0), (2, 0), (3, 1), (18, 0), (19, 1), (32, 0)]
                            {
                                reply.i16(key);
                                reply.i16(0);
                                reply.i16(max);
                            }
                        }
                        3 => {
                            assert_eq!(version, 1);
                            reply.i32(1);
                            reply.i32(1);
                            reply.string("127.0.0.1", false).unwrap();
                            reply.i32(i32::from(address.port()));
                            reply.i16(-1);
                            reply.i32(1);
                            reply.i32(1);
                            reply.i16(if present { 0 } else { 3 });
                            reply.string("events", false).unwrap();
                            reply.i8(0);
                            reply.i32(if present { 1 } else { 0 });
                            if present {
                                reply.i16(0);
                                reply.i32(0);
                                reply.i32(1);
                                reply.i32(1);
                                reply.i32(1);
                                reply.i32(1);
                                reply.i32(1);
                            }
                        }
                        32 => {
                            assert_eq!(version, 0);
                            assert_eq!(input.array().unwrap(), 1);
                            let kind = input.i8().unwrap();
                            let resource = input.string().unwrap();
                            assert_eq!(input.array().unwrap(), 1);
                            let name = input.string().unwrap();
                            input.done().unwrap();
                            history.lock().unwrap().push(name.clone());
                            let minimum = name == "min.insync.replicas";
                            if minimum {
                                assert_eq!(kind, 4);
                                assert_eq!(resource, "1");
                            }
                            reply.i32(0);
                            reply.i32(1);
                            reply.i16(if minimum && query_error { 31 } else { 0 });
                            reply.i16(-1);
                            reply.i8(kind);
                            reply.string(&resource, false).unwrap();
                            let value = if minimum { raw } else { Some("1048588") };
                            reply.i32(if value.is_some() { 1 } else { 0 });
                            if let Some(value) = value {
                                reply.string(&name, false).unwrap();
                                reply.string(value, false).unwrap();
                                reply.i8(0);
                                reply.i8(0);
                                reply.i8(0);
                            }
                        }
                        19 => {
                            assert_eq!(version, 1);
                            assert_eq!(input.array().unwrap(), 1);
                            assert_eq!(input.string().unwrap(), "events");
                            assert_eq!(input.i32().unwrap(), 1);
                            assert_eq!(input.i16().unwrap(), 1);
                            assert_eq!(input.array().unwrap(), 0);
                            assert_eq!(input.array().unwrap(), 0);
                            assert_eq!(input.i32().unwrap(), 5000);
                            assert_eq!(input.i8().unwrap(), 0);
                            input.done().unwrap();
                            history.lock().unwrap().push("create".into());
                            present = true;
                            reply.i32(1);
                            reply.string("events", false).unwrap();
                            reply.i16(0);
                            reply.i16(-1);
                        }
                        _ => panic!("unexpected API {api}"),
                    }
                    stream.write_i32(reply.0.len() as i32).await.unwrap();
                    stream.write_all(&reply.0).await.unwrap();
                }
            }
        });
        let spec=Spec::parse(&format!("kafka://{address}/events?kafka-version=0.10.2.1&partition-num=1&auto-create-topic={auto}&required-acks={acks}"),vec![]).unwrap();
        let result = tokio::time::timeout(
            Duration::from_secs(3),
            crate::kafka::probe_native_options(&spec),
        )
        .await
        .unwrap();
        match expected_error {
            Some(message) => assert!(format!("{:#}", result.unwrap_err()).contains(message)),
            None => result.unwrap(),
        }
        let _ = stop.send(());
        task.await.unwrap();
        let history = requests.lock().unwrap();
        assert_eq!(
            history
                .iter()
                .filter(|key| key.as_str() == "min.insync.replicas")
                .count(),
            expected_lookups
        );
        assert_eq!(
            history
                .iter()
                .filter(|key| key.as_str() == "create")
                .count(),
            expected_creates
        );
        if expected_lookups == 1 && expected_creates == 1 {
            assert!(
                history
                    .iter()
                    .position(|key| key == "min.insync.replicas")
                    .unwrap()
                    < history.iter().position(|key| key == "create").unwrap()
            );
        }
        println!(
            "KAFKA_REPLICATION_ADMISSION {}",
            json!({"index":index,"exists":exists,"auto_create":auto,"acks":acks,"lookup_count":expected_lookups,"create_count":expected_creates,"requests":*history})
        );
    }
}
