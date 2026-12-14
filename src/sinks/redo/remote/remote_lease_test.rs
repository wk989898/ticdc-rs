use super::*;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt};

struct State {
    root: Root,
    version: usize,
    gets: usize,
    puts: usize,
    versions: Vec<String>,
    local_deadline: Option<Arc<AtomicU64>>,
}

#[tokio::test]
async fn lease_transport_failures_preserve_only_the_last_confirmed_validity() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let states = Arc::new(std::sync::Mutex::new(BTreeMap::<String, State>::new()));
    let server_states = states.clone();
    let (stop, mut stopped) = tokio::sync::oneshot::channel::<()>();
    let server = tokio::spawn(async move {
        let mut tasks = tokio::task::JoinSet::new();
        loop {
            let (stream, _) = tokio::select! {
                _ = &mut stopped => break,
                value = listener.accept() => value.unwrap(),
            };
            let states = server_states.clone();
            tasks.spawn(async move {
                let mut stream = tokio::io::BufReader::new(stream);
                let mut line = String::new();
                stream.read_line(&mut line).await.unwrap();
                let first: Vec<_> = line.split_whitespace().collect();
                let (method, path) = (first[0].to_owned(), first[1].to_owned());
                let label = path.strip_prefix("/bucket/").unwrap()
                    .strip_suffix("/_ticdc_rs/control.json").unwrap().to_owned();
                let mut headers = BTreeMap::new();
                loop {
                    let mut line = String::new();
                    stream.read_line(&mut line).await.unwrap();
                    if line == "\r\n" { break; }
                    let (key, value) = line.split_once(':').unwrap();
                    headers.insert(key.to_ascii_lowercase(), value.trim().to_owned());
                }
                let size = headers.get("content-length").map_or(0, |s| s.parse().unwrap());
                let mut body = vec![0; size];
                stream.read_exact(&mut body).await.unwrap();
                let (status, bytes, version, lost) = {
                    let mut states = states.lock().unwrap();
                    let state = states.get_mut(&label).unwrap();
                    if method == "GET" {
                        state.gets += 1;
                        (200, serde_json::to_vec(&state.root).unwrap(), state.version, false)
                    } else {
                        assert_eq!(method, "PUT");
                        state.puts += 1;
                        let expected = format!("\"v{}\"", state.version);
                        let supplied = headers.get("if-match").unwrap().clone();
                        state.versions.push(supplied.clone());
                        if label.ends_with("forbidden") {
                            (403, b"<Error><Code>AccessDenied</Code></Error>".to_vec(), state.version, false)
                        } else if supplied != expected {
                            (412, b"<Error><Code>PreconditionFailed</Code></Error>".to_vec(), state.version, false)
                        } else {
                            state.root = serde_json::from_slice(&body).unwrap();
                            state.version += 1;
                            if label.ends_with("late") {
                                state.local_deadline.as_ref().unwrap().store(now().unwrap() - 1, Ordering::Release);
                            }
                            // Commit the renewal, then lose its ACK. Recovery
                            // must reload this new version before another CAS.
                            (200, Vec::new(), state.version, label.ends_with("recover") && state.puts == 1)
                        }
                    }
                };
                if lost { return; }
                let response = format!("HTTP/1.1 {status} Test\r\nETag: \"v{version}\"\r\nLast-Modified: Sun, 01 Nov 2026 00:00:00 GMT\r\nContent-Length: {}\r\nConnection: close\r\n\r\n", bytes.len());
                stream.get_mut().write_all(response.as_bytes()).await.unwrap();
                stream.get_mut().write_all(&bytes).await.unwrap();
            });
        }
        tasks.abort_all();
        while let Some(result) = tasks.join_next().await {
            if let Err(error) = result {
                assert!(error.is_cancelled(), "{error}");
            }
        }
    });
    let initial = now().unwrap() + TTL;
    let mut leases = Vec::new();
    for writer in [true, false] {
        for mode in ["recover", "forbidden", "fenced", "expired", "late"] {
            let label = format!("{}-{mode}", if writer { "writer" } else { "reader" });
            let mut root = Root::empty();
            if writer {
                root.owner = Some(Owner {
                    token: if mode == "fenced" {
                        "replacement"
                    } else {
                        "held"
                    }
                    .into(),
                    expires: initial,
                });
            } else if mode != "fenced" {
                root.readers.insert(
                    "held".into(),
                    ReadPin {
                        expires: initial,
                        owner: None,
                    },
                );
            }
            states.lock().unwrap().insert(
                label.clone(),
                State {
                    root,
                    version: 0,
                    gets: 0,
                    puts: 0,
                    versions: Vec::new(),
                    local_deadline: None,
                },
            );
            let store = object_store::aws::AmazonS3Builder::new()
                .with_bucket_name("bucket")
                .with_access_key_id("test")
                .with_secret_access_key("test")
                .with_region("us-east-1")
                .with_endpoint(&endpoint)
                .with_allow_http(true)
                .with_virtual_hosted_style_request(false)
                .with_conditional_put(object_store::aws::S3ConditionalPut::ETagMatch)
                .with_retry(object_store::RetryConfig {
                    max_retries: 0,
                    ..Default::default()
                })
                .build()
                .unwrap();
            let mut client = probe_test_client(Arc::new(store));
            client.prefix = label.clone();
            let deadline = match mode {
                "expired" => now().unwrap() - 1,
                _ => initial,
            };
            let lease = Lease::new(Arc::new(client), "held".into(), writer, deadline);
            if mode == "late" {
                states
                    .lock()
                    .unwrap()
                    .get_mut(&label)
                    .unwrap()
                    .local_deadline = Some(lease.expires.clone());
            }
            leases.push((label, lease));
        }
    }
    tokio::time::timeout(Duration::from_secs(16), async {
        loop {
            let complete = {
                let states = states.lock().unwrap();
                leases.iter().all(|(label, lease)| {
                    if label.ends_with("recover") {
                        states[label].puts >= 1
                    } else if label.ends_with("expired") || label.ends_with("late") {
                        true
                    } else {
                        !lease.healthy.load(Ordering::Acquire)
                    }
                })
            };
            if complete {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    tokio::time::sleep(Duration::from_millis(100)).await;
    for (label, lease) in &leases {
        if label.ends_with("recover") {
            assert!(
                lease.check().is_ok(),
                "transport failure must not revoke a still-confirmed lease: {label}"
            );
            assert_eq!(
                lease.expires.load(Ordering::Acquire),
                initial,
                "a lost ACK cannot extend local validity"
            );
        } else if !label.ends_with("late") {
            assert!(lease.check().is_err(), "{label}");
        }
    }
    tokio::time::timeout(Duration::from_secs(15), async {
        while leases
            .iter()
            .filter(|(label, _)| label.ends_with("recover"))
            .any(|(_, lease)| lease.expires.load(Ordering::Acquire) <= initial)
        {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    for (label, lease) in &mut leases {
        let states = states.lock().unwrap();
        let state = &states[label];
        if label.ends_with("recover") {
            lease.check().unwrap();
            assert!(state.gets >= 2);
            assert_eq!(state.versions, ["\"v0\"", "\"v1\""]);
        } else if label.ends_with("forbidden") {
            assert_eq!(state.puts, 1, "authentication failures stay terminal");
        } else if label.ends_with("expired") {
            assert_eq!(
                (state.gets, state.puts),
                (0, 0),
                "expired local leases cannot revive"
            );
        } else if label.ends_with("late") {
            assert!(!lease.healthy.load(Ordering::Acquire));
            assert!(
                lease.check().is_err(),
                "late ACK cannot revive expired local validity"
            );
            assert_eq!(state.puts, 1);
        } else {
            assert_eq!(state.puts, 0, "replacement ownership stays fenced");
        }
        lease.task.abort();
        lease.closed = true;
    }
    stop.send(()).unwrap();
    server.await.unwrap();
}

#[derive(Default)]
struct ControlConnectionState {
    roots: BTreeMap<String, Root>,
    versions: BTreeMap<String, u64>,
    blocked_reused_puts: usize,
    accepted_puts: usize,
}

#[tokio::test]
async fn control_renewals_do_not_reuse_a_stalled_data_connection_or_replay_a_cas() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let states = Arc::new(std::sync::Mutex::new(ControlConnectionState::default()));
    for writer in [true, false] {
        let name = if writer { "writer" } else { "reader" };
        let mut root = Root::empty();
        if writer {
            root.owner = Some(Owner {
                token: "held".into(),
                expires: now().unwrap() + TTL - 5,
            });
        } else {
            root.readers.insert(
                "held".into(),
                ReadPin {
                    owner: None,
                    expires: now().unwrap() + TTL - 5,
                },
            );
        }
        // Match the roughly97KiB control payload from the stopped Native case.
        root.deletes = (0..1000)
            .map(|id| format!("ticdc-rs_{id:084}.log"))
            .collect();
        let bytes = serde_json::to_vec(&root).unwrap();
        assert!((90 << 10..128 << 10).contains(&bytes.len()));
        assert!(root.valid());
        let mut state = states.lock().unwrap();
        state.roots.insert(name.into(), root);
        state.versions.insert(name.into(), 0);
    }
    let server_states = states.clone();
    let (stop, mut stopped) = tokio::sync::oneshot::channel::<()>();
    let server = tokio::spawn(async move {
        let mut tasks = tokio::task::JoinSet::new();
        loop {
            let (stream, _) = tokio::select! {
                _ = &mut stopped => break,
                value = listener.accept() => value.unwrap(),
            };
            let states = server_states.clone();
            tasks.spawn(async move {
                let mut stream = tokio::io::BufReader::new(stream);
                let mut served_get = false;
                loop {
                    let mut first = String::new();
                    if stream.read_line(&mut first).await.unwrap() == 0 { return; }
                    let fields: Vec<_> = first.split_whitespace().collect();
                    let (method, path) = (fields[0].to_owned(), fields[1].to_owned());
                    let mut headers = BTreeMap::new();
                    loop {
                        let mut line = String::new();
                        stream.read_line(&mut line).await.unwrap();
                        if line == "\r\n" { break; }
                        let (key,value) = line.split_once(':').unwrap();
                        headers.insert(key.to_ascii_lowercase(),value.trim().to_owned());
                    }
                    assert!(!headers.contains_key("transfer-encoding"), "fixture expects a sized JSON body");
                    let size: usize = headers.get("content-length").map_or(0, |size| size.parse().unwrap());
                    let mut body = vec![0; size];
                    stream.read_exact(&mut body).await.unwrap();
                    if method == "HEAD" {
                        assert_eq!(path, "/bucket");
                        stream.get_mut().write_all(b"HTTP/1.1 200 OK\r\nx-amz-bucket-region: us-east-1\r\nContent-Length: 0\r\nConnection: close\r\n\r\n").await.unwrap();
                        return;
                    }
                    let name = path.strip_prefix("/bucket/").unwrap().strip_suffix("/_ticdc_rs/control.json").unwrap();
                    if method == "PUT" && served_get {
                        states.lock().unwrap().blocked_reused_puts += 1;
                        // Keep the reused connection open without an ACK. A
                        // separate control connection remains fully available.
                        std::future::pending::<()>().await;
                    }
                    let (status, bytes, version) = {
                        let mut state = states.lock().unwrap();
                        let version = state.versions[name];
                        if method == "GET" {
                            served_get = true;
                            (200, serde_json::to_vec(&state.roots[name]).unwrap(), version)
                        } else {
                            assert_eq!(method,"PUT");
                            assert_eq!(headers["if-match"],format!("\"v{version}\""));
                            state.roots.insert(name.into(),serde_json::from_slice(&body).unwrap());
                            state.versions.insert(name.into(),version+1);
                            state.accepted_puts += 1;
                            (200, Vec::new(), version+1)
                        }
                    };
                    let header = format!("HTTP/1.1 {status} Test\r\nETag: \"v{version}\"\r\nLast-Modified: Sun, 01 Nov 2026 00:00:00 GMT\r\nContent-Length: {}\r\nConnection: keep-alive\r\n\r\n",bytes.len());
                    stream.get_mut().write_all(header.as_bytes()).await.unwrap();
                    stream.get_mut().write_all(&bytes).await.unwrap();
                }
            });
        }
        tasks.abort_all();
        while let Some(result) = tasks.join_next().await {
            if let Err(error) = result {
                assert!(error.is_cancelled(), "{error}");
            }
        }
    });
    let mut results = Vec::new();
    for writer in [true, false] {
        let name = if writer { "writer" } else { "reader" };
        let uri = format!("s3://bucket/{name}?endpoint={endpoint}&force-path-style=true&access-key=test&secret-access-key=test");
        let client = Client::open(&uri).await.unwrap();
        results.push((
            name,
            tokio::time::timeout(Duration::from_secs(2), client.renew("held", writer)).await,
        ));
    }
    stop.send(()).unwrap();
    server.await.unwrap();
    {
        let state = states.lock().unwrap();
        println!(
            "CONTROL_RENEWAL_TRANSPORT {}",
            serde_json::json!({
                "blocked_reused_puts":state.blocked_reused_puts,"accepted_puts":state.accepted_puts
            })
        );
    }
    for (name, result) in results {
        assert!(matches!(result,Ok(Ok(_))),"{name}: control renewal stalled on a reused connection instead of obtaining a fresh conditional ACK: {result:?}");
    }
    let state = states.lock().unwrap();
    assert_eq!(state.blocked_reused_puts, 0);
    assert_eq!(
        state.accepted_puts, 2,
        "one acknowledged CAS per role; no hidden SDK replay"
    );
}
