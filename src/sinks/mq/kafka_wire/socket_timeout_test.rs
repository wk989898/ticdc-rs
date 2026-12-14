use super::*;

fn options(read: i64, write: i64, dial: i64) -> Spec {
    let mut spec = Spec::parse("kafka://127.0.0.1:1/topic", vec![]).unwrap();
    spec.timeouts = Some(crate::kafka::timeouts::Spec {
        dial_timeout: dial,
        read_timeout: read,
        write_timeout: write,
    });
    spec
}

fn timed_out(error: &anyhow::Error) {
    assert!(matches!(
        error.downcast_ref::<KafkaError>(),
        Some(KafkaError::MetadataFetch(
            RDKafkaErrorCode::OperationTimedOut
        ))
    ));
}

#[tokio::test]
async fn native_read_deadline_discards_partial_frames_and_connections() {
    for partial_body in [false, true] {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap().to_string();
        let (release, hold) = tokio::sync::oneshot::channel::<()>();
        let server = tokio::spawn(async move {
            let (mut first, _) = listener.accept().await.unwrap();
            let length = first.read_i32().await.unwrap();
            let mut request = vec![0; length as usize];
            first.read_exact(&mut request).await.unwrap();
            first
                .write_all(&(if partial_body { 8i32 } else { 4i32 }).to_be_bytes())
                .await
                .unwrap();
            if partial_body {
                first.write_all(&request[4..8]).await.unwrap();
                first.write_all(&[0, 1]).await.unwrap();
            } else {
                first.write_all(&request[4..6]).await.unwrap();
            }
            // Keep the first response incomplete until the client has timed out
            // and completed a new request on another connection.
            let first = tokio::spawn(async move {
                let _ = hold.await;
                drop(first);
            });
            let (mut second, _) = listener.accept().await.unwrap();
            let length = second.read_i32().await.unwrap();
            let mut request = vec![0; length as usize];
            second.read_exact(&mut request).await.unwrap();
            second.write_all(&4i32.to_be_bytes()).await.unwrap();
            second.write_all(&request[4..8]).await.unwrap();
            first.await.unwrap();
        });
        let mut client =
            Client::new(&options(30_000_000, 1_000_000_000, 1_000_000_000), "2.4.1").unwrap();
        let error = tokio::time::timeout(
            Duration::from_secs(2),
            client.request(&address, 3, 0, vec![], Duration::from_secs(99)),
        )
        .await
        .unwrap()
        .unwrap_err();
        timed_out(&error);
        assert!(client.connections.lock().await.is_empty());
        client.socket_timeouts.as_mut().unwrap().read_timeout = 1_000_000_000;
        let reply = tokio::time::timeout(
            Duration::from_secs(2),
            client.request(&address, 3, 0, vec![], Duration::from_secs(99)),
        )
        .await
        .unwrap()
        .unwrap();
        assert!(reply.is_empty());
        release.send(()).unwrap();
        server.await.unwrap();
    }
}

#[tokio::test]
async fn native_write_deadline_is_separate_from_the_read_deadline() {
    let client = Client::new(&options(10_000_000_000, 30_000_000, 1_000_000_000), "2.4.1").unwrap();
    let (stream, peer) = tokio::io::duplex(32);
    client.connections.lock().await.insert(
        "owned-duplex".into(),
        sasl::Connection::new(Box::new(stream)),
    );
    // Capacity guarantees this actual request write cannot complete while the
    // peer remains unread. No large allocation or OS buffer assumption is used.
    let error = tokio::time::timeout(
        Duration::from_secs(2),
        client.request("owned-duplex", 3, 0, vec![0; 256], Duration::from_secs(99)),
    )
    .await
    .unwrap()
    .unwrap_err();
    timed_out(&error);
    assert!(client.connections.lock().await.is_empty());
    drop(peer);
}

#[tokio::test]
async fn waiting_for_one_broker_response_does_not_block_another_broker() {
    use std::sync::Arc;

    let client = Arc::new(
        Client::new(
            &options(10_000_000_000, 1_000_000_000, 1_000_000_000),
            "2.4.1",
        )
        .unwrap(),
    );
    let (slow, mut slow_peer) = tokio::io::duplex(256);
    let (fast, mut fast_peer) = tokio::io::duplex(256);
    {
        let mut connections = client.connections.lock().await;
        connections.insert("slow".into(), sasl::Connection::new(Box::new(slow)));
        connections.insert("fast".into(), sasl::Connection::new(Box::new(fast)));
    }
    let slow_client = client.clone();
    let slow = tokio::spawn(async move {
        slow_client
            .request("slow", 3, 0, vec![], Duration::from_secs(5))
            .await
    });
    let count = slow_peer.read_i32().await.unwrap();
    let mut request = vec![0; count as usize];
    slow_peer.read_exact(&mut request).await.unwrap();
    let fast_reply = tokio::spawn(async move {
        let count = fast_peer.read_i32().await.unwrap();
        let mut request = vec![0; count as usize];
        fast_peer.read_exact(&mut request).await.unwrap();
        fast_peer.write_i32(4).await.unwrap();
        fast_peer.write_all(&request[4..8]).await.unwrap();
    });
    tokio::time::timeout(
        Duration::from_secs(2),
        client.request("fast", 3, 0, vec![], Duration::from_secs(5)),
    )
    .await
    .expect("the slow broker must not hold the fast broker's connection slot")
    .unwrap();
    assert!(!slow.is_finished());
    slow_peer.write_i32(4).await.unwrap();
    slow_peer.write_all(&request[4..8]).await.unwrap();
    slow.await.unwrap().unwrap();
    fast_reply.await.unwrap();
}

#[tokio::test]
async fn native_tls_handshake_uses_the_read_deadline() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap().to_string();
    let (release, hold) = tokio::sync::oneshot::channel::<()>();
    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let _ = hold.await;
        drop(stream);
    });
    let mut spec = Spec::parse(
        &format!("kafka://{address}/topic?enable-tls=true&insecure-skip-verify=true"),
        vec![],
    )
    .unwrap();
    assert!(spec.tls.is_some());
    spec.timeouts = Some(crate::kafka::timeouts::Spec {
        dial_timeout: 10_000_000_000,
        read_timeout: 30_000_000,
        write_timeout: 10_000_000_000,
    });
    let client = Client::new(&spec, "2.4.1").unwrap();
    let error = tokio::time::timeout(
        Duration::from_secs(2),
        client.request(&address, 3, 0, vec![], Duration::from_secs(99)),
    )
    .await
    .unwrap()
    .unwrap_err();
    timed_out(&error);
    assert!(client.connections.lock().await.is_empty());
    release.send(()).unwrap();
    server.await.unwrap();
}

#[tokio::test]
async fn native_read_timeout_restarts_between_response_header_and_body() {
    for version in [0, 9] {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap().to_string();
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let size = stream.read_i32().await.unwrap();
            let mut request = vec![0; size as usize];
            stream.read_exact(&mut request).await.unwrap();
            if version == 0 {
                tokio::time::sleep(Duration::from_millis(90)).await;
            }
            stream
                .write_all(&(if version == 0 { 5i32 } else { 6i32 }).to_be_bytes())
                .await
                .unwrap();
            stream.write_all(&request[4..8]).await.unwrap();
            if version == 9 {
                // A flexible header is incomplete until its tagged-field count.
                // Starting the body clock after only eight bytes would time out.
                tokio::time::sleep(Duration::from_millis(90)).await;
                stream.write_all(&[0]).await.unwrap();
            }
            tokio::time::sleep(Duration::from_millis(90)).await;
            stream.write_all(&[0x55]).await.unwrap();
        });
        let client =
            Client::new(&options(150_000_000, 1_000_000_000, 1_000_000_000), "2.4.1").unwrap();
        let reply = tokio::time::timeout(
            Duration::from_secs(2),
            client.request(&address, 3, version, vec![], Duration::from_secs(99)),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(reply, [0x55]);
        server.await.unwrap();
    }
}

#[tokio::test]
async fn native_tls_handshake_may_outlive_the_tcp_dial_timeout() {
    let fixture: serde_json::Value =
        serde_json::from_str(include_str!("../../../../tests/fixtures/tls-native.json")).unwrap();
    let server = &fixture["identities"]["server"];
    let certificates = crate::tls::certificates(server["cert"].as_str().unwrap().as_bytes());
    let key = rustls_pemfile::private_key(&mut std::io::Cursor::new(
        server["key"].as_str().unwrap().as_bytes(),
    ))
    .unwrap()
    .unwrap();
    let config = rustls::ServerConfig::builder_with_provider(std::sync::Arc::new(
        rustls::crypto::ring::default_provider(),
    ))
    .with_safe_default_protocol_versions()
    .unwrap()
    .with_no_client_auth()
    .with_single_cert(certificates, key)
    .unwrap();
    let acceptor = tokio_rustls::TlsAcceptor::from(std::sync::Arc::new(config));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap().to_string();
    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        tokio::time::sleep(Duration::from_millis(120)).await;
        let mut stream = acceptor.accept(stream).await.unwrap();
        let size = stream.read_i32().await.unwrap();
        let mut request = vec![0; size as usize];
        stream.read_exact(&mut request).await.unwrap();
        stream.write_all(&4i32.to_be_bytes()).await.unwrap();
        stream.write_all(&request[4..8]).await.unwrap();
        stream.flush().await.unwrap();
    });
    let mut spec = Spec::parse(
        &format!("kafka://{address}/topic?enable-tls=true&insecure-skip-verify=true"),
        vec![],
    )
    .unwrap();
    assert!(spec.tls.is_some());
    spec.timeouts = Some(crate::kafka::timeouts::Spec {
        dial_timeout: 30_000_000,
        read_timeout: 1_000_000_000,
        write_timeout: 1_000_000_000,
    });
    let client = Client::new(&spec, "2.4.1").unwrap();
    let reply = tokio::time::timeout(
        Duration::from_secs(2),
        client.request(&address, 3, 0, vec![], Duration::from_secs(99)),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(reply.is_empty());
    server.await.unwrap();
}
