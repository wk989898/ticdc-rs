use super::*;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

#[tokio::test]
async fn capability_probe_recovers_when_reused_connections_are_reset() {
    use tokio::io::AsyncBufReadExt;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let saved = Arc::new(std::sync::Mutex::new(BTreeMap::<String, u8>::new()));
    let requests = Arc::new(std::sync::Mutex::new(Vec::new()));
    let (stop, mut stopped) = tokio::sync::oneshot::channel::<()>();
    let (server_saved, server_requests) = (saved.clone(), requests.clone());
    let server = tokio::spawn(async move {
        let mut connections = tokio::task::JoinSet::new();
        loop {
            let (stream, _) = tokio::select! {
                _ = &mut stopped => break,
                value = listener.accept() => value.unwrap(),
            };
            let (saved, requests) = (server_saved.clone(), server_requests.clone());
            connections.spawn(async move {
                let mut stream = tokio::io::BufReader::new(stream);
                let mut calls = 0;
                loop {
                    let mut line = String::new();
                    if stream.read_line(&mut line).await.unwrap() == 0 {
                        return;
                    }
                    let first: Vec<_> = line.split_whitespace().collect();
                    let (method, path) = (first[0].to_owned(), first[1].to_owned());
                    let mut headers = BTreeMap::new();
                    loop {
                        let mut line = String::new();
                        stream.read_line(&mut line).await.unwrap();
                        if line == "\r\n" {
                            break;
                        }
                        let (key, value) = line.split_once(':').unwrap();
                        headers.insert(key.to_ascii_lowercase(), value.trim().to_owned());
                    }
                    let size = headers
                        .get("content-length")
                        .map_or(0, |value| value.parse::<usize>().unwrap());
                    let mut body = vec![0; size];
                    stream.read_exact(&mut body).await.unwrap();
                    calls += 1;
                    requests.lock().unwrap().push((method.clone(), path.clone(), calls));
                    // A gateway may close a pooled connection after an earlier
                    // response. Reset only reused connections, without ACKing
                    // or applying their new conditional request.
                    if calls > 1 {
                        return;
                    }
                    let mut status = 200;
                    let mut etag = String::new();
                    if method == "HEAD" {
                        assert_eq!(path, "/bucket");
                    } else {
                        assert!(path.starts_with("/bucket/_ticdc_rs/probe/"), "{path}");
                        let mut saved = saved.lock().unwrap();
                        if method == "DELETE" {
                            saved.remove(&path);
                            status = 204;
                        } else {
                            assert_eq!(method, "PUT");
                            if (headers.contains_key("if-none-match") && saved.contains_key(&path))
                                || headers.get("if-match").is_some_and(|tag| {
                                    saved.get(&path).map(|n| format!("\"etag-{n}\""))
                                        != Some(tag.clone())
                                })
                            {
                                status = 412;
                            } else {
                                saved.insert(path.clone(), body[0]);
                                etag = format!("ETag: \"etag-{}\"\r\n", body[0]);
                            }
                        }
                    }
                    let body = if status == 412 {
                        "<Error><Code>PreconditionFailed</Code><Message>probe test</Message></Error>"
                    } else {
                        ""
                    };
                    let response = format!("HTTP/1.1 {status} Test\r\n{etag}x-amz-bucket-region: us-east-1\r\nContent-Type: application/xml\r\nContent-Length: {}\r\nConnection: keep-alive\r\n\r\n{body}", body.len());
                    stream.get_mut().write_all(response.as_bytes()).await.unwrap();
                }
            });
        }
        connections.abort_all();
        while let Some(result) = connections.join_next().await {
            if let Err(error) = result {
                assert!(error.is_cancelled(), "{error}");
            }
        }
    });
    let uri = format!("s3://bucket?endpoint={endpoint}&region=us-east-1&force-path-style=true&allow-http=true&access-key=test&secret-access-key=test");
    let client = Client::open(&uri).await.unwrap();
    let result = tokio::time::timeout(Duration::from_secs(10), client.probe())
        .await
        .unwrap();
    if result.is_ok() {
        client.probe().await.unwrap();
    }
    stop.send(()).unwrap();
    server.await.unwrap();
    assert!(
        result.is_ok(),
        "reused connections must not exhaust all private attempts: {result:?}"
    );
    assert!(client.probed.load(Ordering::Acquire));
    assert!(saved.lock().unwrap().is_empty());
    let requests = requests.lock().unwrap();
    assert_eq!(requests.len(), 6, "{requests:?}");
    assert!(
        requests.iter().all(|(_, _, calls)| *calls == 1),
        "{requests:?}"
    );
}

#[tokio::test]
async fn capability_probe_restarts_uncertain_requests_with_fresh_private_objects() {
    for (fault, success, calls, objects) in [
        ("none", true, 5, 1),
        ("create-response", true, 7, 2),
        ("duplicate-response", true, 8, 2),
        ("update-response", true, 9, 2),
        ("stale-response", true, 10, 2),
        ("persistent-reset", false, 6, 3),
        ("broken-create", false, 2, 1),
        ("broken-etag", false, 4, 1),
        ("forbidden", false, 1, 1),
        ("unauthorized", false, 1, 1),
    ] {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let (stop, mut stopped) = tokio::sync::oneshot::channel::<()>();
        let server = tokio::spawn(async move {
            let mut saved = BTreeMap::<String, u8>::new();
            let mut requests = Vec::new();
            let mut dropped = false;
            loop {
                let (mut stream, _) = tokio::select! {
                    _ = &mut stopped => break,
                    value = listener.accept() => value.unwrap(),
                };
                let mut request = Vec::new();
                let header_end = loop {
                    let mut bytes = [0; 2048];
                    let size = stream.read(&mut bytes).await.unwrap();
                    assert!(size > 0);
                    request.extend_from_slice(&bytes[..size]);
                    if let Some(end) = request.windows(4).position(|s| s == b"\r\n\r\n") {
                        break end + 4;
                    }
                };
                let header = String::from_utf8(request[..header_end].to_vec()).unwrap();
                let mut lines = header.lines();
                let first = lines.next().unwrap().split_whitespace().collect::<Vec<_>>();
                let (method, path) = (first[0].to_owned(), first[1].to_owned());
                assert!(path.starts_with("/bucket/_ticdc_rs/probe/"), "{path}");
                let headers: BTreeMap<_, _> = lines
                    .filter_map(|line| line.split_once(':'))
                    .map(|(key, value)| (key.to_ascii_lowercase(), value.trim().to_owned()))
                    .collect();
                let length = headers
                    .get("content-length")
                    .map_or(0, |n| n.parse::<usize>().unwrap());
                while request.len() < header_end + length {
                    let mut bytes = [0; 2048];
                    let size = stream.read(&mut bytes).await.unwrap();
                    assert!(size > 0);
                    request.extend_from_slice(&bytes[..size]);
                }
                let value = request.get(header_end).copied().unwrap_or(0);
                requests.push((method.clone(), path.clone(), value));
                let mut status = 200;
                let mut etag = String::new();
                if fault == "forbidden" {
                    status = 403;
                } else if fault == "unauthorized" {
                    status = 401;
                } else if method == "DELETE" {
                    saved.remove(&path);
                    status = 204;
                } else {
                    assert_eq!(method, "PUT");
                    if (headers.contains_key("if-none-match")
                        && saved.contains_key(&path)
                        && fault != "broken-create")
                        || (headers.get("if-match").is_some_and(|tag| {
                            saved.get(&path).map(|n| format!("\"etag-{n}\"")) != Some(tag.clone())
                        }) && fault != "broken-etag")
                    {
                        status = 412;
                    } else {
                        saved.insert(path.clone(), value);
                        etag = format!("ETag: \"etag-{value}\"\r\n");
                    }
                    // Model the server performing the conditional operation,
                    // then losing its response. Retrying that same write can
                    // produce a different conditional result.
                    if fault == "persistent-reset"
                        || (!dropped
                            && matches!(
                                (fault, value),
                                ("create-response", 1)
                                    | ("duplicate-response", 2)
                                    | ("update-response", 3)
                                    | ("stale-response", 4)
                            ))
                    {
                        dropped = true;
                        continue;
                    }
                }
                let code = match status {
                    412 => "PreconditionFailed",
                    403 => "AccessDenied",
                    401 => "Unauthorized",
                    _ => "",
                };
                let body = if code.is_empty() {
                    String::new()
                } else {
                    format!("<Error><Code>{code}</Code><Message>probe test</Message></Error>")
                };
                let response = format!("HTTP/1.1 {status} Test\r\n{etag}Content-Type: application/xml\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len());
                stream.write_all(response.as_bytes()).await.unwrap();
            }
            (requests, saved)
        });
        let store = object_store::aws::AmazonS3Builder::new()
            .with_bucket_name("bucket")
            .with_access_key_id("test")
            .with_secret_access_key("test")
            .with_region("us-east-1")
            .with_endpoint(endpoint)
            .with_allow_http(true)
            .with_virtual_hosted_style_request(false)
            .with_conditional_put(object_store::aws::S3ConditionalPut::ETagMatch)
            .with_retry(object_store::RetryConfig {
                max_retries: 0,
                ..Default::default()
            })
            .build()
            .unwrap();
        let client = probe_test_client(Arc::new(store));
        let result = client.probe().await;
        if success && result.is_ok() {
            client.probe().await.unwrap(); // Success is cached, without another probe.
        }
        stop.send(()).unwrap();
        let (requests, saved) = server.await.unwrap();
        assert_eq!(
            result.is_ok(),
            success,
            "capability probe must restart an uncertain private attempt: {fault}: {result:?}"
        );
        assert_eq!(client.probed.load(Ordering::Acquire), success);
        assert_eq!(requests.len(), calls, "{fault}: {requests:?}");
        let paths: BTreeSet<_> = requests.iter().map(|(_, path, _)| path).collect();
        assert_eq!(
            paths.len(),
            objects,
            "each uncertain attempt needs a fresh UUID: {fault}: {requests:?}"
        );
        if success || fault == "persistent-reset" {
            assert!(
                saved.is_empty(),
                "private probe objects must be cleaned up: {fault}"
            );
        }
    }
}
