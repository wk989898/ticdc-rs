use super::*;
use tokio::net::{TcpListener, TcpStream};

async fn packet(stream: &mut TcpStream, api: i16, version: i16) -> (i32, Vec<u8>) {
    let length = stream.read_i32().await.unwrap();
    assert!((10..4096).contains(&length));
    let mut packet = vec![0; length as usize];
    stream.read_exact(&mut packet).await.unwrap();
    let mut input = Decoder {
        data: &packet,
        flexible: false,
    };
    assert_eq!((input.i16().unwrap(), input.i16().unwrap()), (api, version));
    let correlation = input.i32().unwrap();
    assert_eq!(input.string().unwrap(), "ticdc-rs");
    (correlation, input.data.to_vec())
}
async fn response(stream: &mut TcpStream, correlation: i32, body: &[u8]) {
    stream.write_i32((body.len() + 4) as i32).await.unwrap();
    stream.write_i32(correlation).await.unwrap();
    stream.write_all(body).await.unwrap();
}
async fn handshake(stream: &mut TcpStream, mechanism: &str) {
    let (correlation, body) = packet(stream, 17, 1).await;
    let mut input = Decoder {
        data: &body,
        flexible: false,
    };
    assert_eq!(input.string().unwrap(), mechanism);
    input.done().unwrap();
    let mut out = Encoder::default();
    out.i16(0);
    out.i32(1);
    out.string(mechanism, false).unwrap();
    response(stream, correlation, &out.0).await;
}
async fn token(
    stream: &mut TcpStream,
    version: i16,
    expected: &[u8],
    code: i16,
    challenge: &[u8],
    lifetime: i64,
) {
    let (correlation, body) = packet(stream, 36, version).await;
    let mut input = Decoder {
        data: &body,
        flexible: false,
    };
    let length = input.i32().unwrap() as usize;
    assert_eq!(input.take(length).unwrap(), expected);
    input.done().unwrap();
    let mut out = Encoder::default();
    out.i16(code);
    out.i16(-1);
    out.bytes(challenge).unwrap();
    if version > 0 {
        out.i64(lifetime);
    }
    response(stream, correlation, &out.0).await;
}
fn client(address: std::net::SocketAddr, version: &str) -> Client {
    let spec=Spec::parse(&format!("kafka://{address}/events?sasl-mechanism=plain&sasl-user=u%E2%82&sasl-password=p&kafka-version={version}"),vec![]).unwrap();
    Client::new(&spec, version).unwrap()
}
#[tokio::test]
async fn plain_authenticates_before_requests_reuses_sessions_and_reauthenticates_after_lifetime() {
    for (version, auth_version) in [("2.1.0", 0), ("2.6.0", 1)] {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            handshake(&mut stream, "PLAIN").await;
            token(&mut stream, auth_version, b"\0u\xe2\x82\0p", 0, b"", 200).await;
            for _ in 0..2 {
                let (correlation, body) = packet(&mut stream, 42, 0).await;
                assert_eq!(body, b"request");
                response(&mut stream, correlation, b"ok").await;
            }
            if auth_version > 0 {
                handshake(&mut stream, "PLAIN").await;
                token(&mut stream, auth_version, b"\0u\xe2\x82\0p", 0, b"", 0).await;
            }
            let (correlation, _) = packet(&mut stream, 42, 0).await;
            response(&mut stream, correlation, b"ok").await;
        });
        let client = client(address, version);
        for _ in 0..2 {
            assert_eq!(
                client
                    .request(
                        &address.to_string(),
                        42,
                        0,
                        b"request".to_vec(),
                        Duration::from_secs(1)
                    )
                    .await
                    .unwrap(),
                b"ok"
            );
        }
        tokio::time::sleep(Duration::from_millis(220)).await;
        assert_eq!(
            client
                .request(
                    &address.to_string(),
                    42,
                    0,
                    b"request".to_vec(),
                    Duration::from_secs(1)
                )
                .await
                .unwrap(),
            b"ok"
        );
        server.await.unwrap();
    }
}
#[tokio::test]
async fn cancelled_and_rejected_authentication_drop_the_connection_before_retry() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let (seen, wait) = tokio::sync::oneshot::channel();
    let server = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        packet(&mut stream, 17, 1).await;
        seen.send(()).unwrap();
        assert_eq!(stream.read(&mut [0; 1]).await.unwrap(), 0);
        let (mut stream, _) = listener.accept().await.unwrap();
        handshake(&mut stream, "PLAIN").await;
        token(&mut stream, 1, b"\0u\xe2\x82\0p", 58, b"", 0).await;
        assert_eq!(stream.read(&mut [0; 1]).await.unwrap(), 0);
        let (mut stream, _) = listener.accept().await.unwrap();
        handshake(&mut stream, "PLAIN").await;
        token(&mut stream, 1, b"\0u\xe2\x82\0p", 0, b"", 0).await;
        let (correlation, _) = packet(&mut stream, 42, 0).await;
        response(&mut stream, correlation, b"ok").await;
    });
    let client = client(address, "2.6.0");
    let address = address.to_string();
    {
        let request = client.request(&address, 42, 0, vec![], Duration::from_secs(1));
        tokio::pin!(request);
        tokio::select! { result=&mut request => panic!("authentication unexpectedly finished: {result:?}"), _=wait=>{} }
    }
    let error = client
        .request(&address, 42, 0, vec![], Duration::from_secs(1))
        .await
        .unwrap_err();
    assert!(error.downcast_ref::<KafkaError>().is_some_and(
        |error| error.rdkafka_error_code() == Some(RDKafkaErrorCode::SaslAuthenticationFailed)
    ));
    assert_eq!(
        client
            .request(&address, 42, 0, vec![], Duration::from_secs(1))
            .await
            .unwrap(),
        b"ok"
    );
    server.await.unwrap();
}

#[tokio::test]
async fn oauth_challenge_aborts_with_the_native_bytes_and_reconnect_reuses_the_token() {
    use axum::{routing::post, Router};
    use std::sync::atomic::{AtomicUsize, Ordering as AtomicOrdering};
    let calls = Arc::new(AtomicUsize::new(0));
    let counter = calls.clone();
    let http = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let token_url = format!("http://{}/token", http.local_addr().unwrap());
    let app = Router::new().route(
        "/token",
        post(move || {
            let counter = counter.clone();
            async move {
                counter.fetch_add(1, AtomicOrdering::SeqCst);
                axum::Json(serde_json::json!({"access_token":"fixture-token","expires_in":3600}))
            }
        }),
    );
    let http_server = tokio::spawn(async move { axum::serve(http, app).await.unwrap() });
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        handshake(&mut stream, "OAUTHBEARER").await;
        token(
            &mut stream,
            1,
            b"n,,\x01auth=Bearer fixture-token\x01\x01",
            0,
            b"{}",
            0,
        )
        .await;
        token(&mut stream, 1, br"\x01", 58, b"", 0).await;
        assert_eq!(stream.read(&mut [0; 1]).await.unwrap(), 0);
        let (mut stream, _) = listener.accept().await.unwrap();
        handshake(&mut stream, "OAUTHBEARER").await;
        token(
            &mut stream,
            1,
            b"n,,\x01auth=Bearer fixture-token\x01\x01",
            0,
            b"",
            0,
        )
        .await;
        let (correlation, _) = packet(&mut stream, 42, 0).await;
        response(&mut stream, correlation, b"ok").await;
    });
    let mut spec = Spec::parse(&format!("kafka://{address}/events"), vec![]).unwrap();
    spec.sasl = Some(crate::kafka::sasl::Options {
        mechanism: "OAUTHBEARER".into(),
        oauth: crate::kafka::sasl::Oauth {
            client_id: crate::kafka::sasl::Bytes(b"id".to_vec()),
            client_secret: crate::kafka::sasl::Bytes(b"secret".to_vec()),
            token_url,
            ..Default::default()
        },
        ..Default::default()
    });
    let client = Client::new(&spec, "2.6.0").unwrap();
    let address = address.to_string();
    assert!(client
        .request(&address, 42, 0, vec![], Duration::from_secs(2))
        .await
        .is_err());
    assert_eq!(
        client
            .request(&address, 42, 0, vec![], Duration::from_secs(2))
            .await
            .unwrap(),
        b"ok"
    );
    assert_eq!(calls.load(AtomicOrdering::SeqCst), 1);
    server.await.unwrap();
    http_server.abort();
    let _ = http_server.await;
}

#[tokio::test]
async fn scram_both_hashes_verify_the_server_before_releasing_application_requests() {
    use aws_lc_rs::{digest, hmac};
    use base64::{engine::general_purpose::STANDARD, Engine};
    for (mechanism,client_key,server_key,algorithm,digest_algorithm) in [
        ("SCRAM-SHA-256","1jYDfdnO1919qBlADcisMR4mjHekG4V92OMBvAOlgZM=","elQh4wT48epeZpwXBxlihIdim+BEkjp3sUAFd/ICyyI=",hmac::HMAC_SHA256,&digest::SHA256),
        ("SCRAM-SHA-512","wbdp2Buk0RqexYUBvtoc7HvUC8GfCqYeprwuvV5bI2/d2THmGZG/vt+rc9A5cE/FivRGfW5Tkc31z4rJsaV8BQ==","oghwiUlz2cdgskC3qVBg8eY1ErXyG4HxXs/plsFjtkjRr0Ey6qLmOz6JtGuxWSvu5fU2wuEAWVRSHPNyeBmWKQ==",hmac::HMAC_SHA512,&digest::SHA512),
    ] {
        let listener=TcpListener::bind("127.0.0.1:0").await.unwrap();let address=listener.local_addr().unwrap();
        let server=tokio::spawn(async move {
            let (mut stream,_)=listener.accept().await.unwrap();handshake(&mut stream,mechanism).await;
            let (correlation,body)=packet(&mut stream,36,1).await;
            let mut input=Decoder {data:&body,flexible:false};let n=input.i32().unwrap() as usize;
            let first=String::from_utf8(input.take(n).unwrap().to_vec()).unwrap();input.done().unwrap();
            let nonce=first.strip_prefix("n,,n=user,r=").unwrap();assert_eq!(STANDARD.decode(nonce).unwrap().len(),24);
            let server_first=format!("r={nonce}server,s=c2FsdA==,i=4096");
            let mut out=Encoder::default();out.i16(0);out.i16(-1);out.bytes(server_first.as_bytes()).unwrap();out.i64(0);response(&mut stream,correlation,&out.0).await;
            let without_proof=format!("c=biws,r={nonce}server");
            let message=format!("{},{server_first},{without_proof}",first.strip_prefix("n,,").unwrap());
            let client_key=STANDARD.decode(client_key).unwrap();let stored=digest::digest(digest_algorithm,&client_key);
            let signature=hmac::sign(&hmac::Key::new(algorithm,stored.as_ref()),message.as_bytes());
            let proof=client_key.iter().zip(signature.as_ref()).map(|(a,b)|a^b).collect::<Vec<_>>();
            let expected=format!("{without_proof},p={}",STANDARD.encode(proof));
            let signature=hmac::sign(&hmac::Key::new(algorithm,&STANDARD.decode(server_key).unwrap()),message.as_bytes());
            let final_message=format!("v={}",STANDARD.encode(signature));
            token(&mut stream,1,expected.as_bytes(),0,final_message.as_bytes(),0).await;
            let (correlation,_)=packet(&mut stream,42,0).await;response(&mut stream,correlation,b"ok").await;
        });
        let spec=Spec::parse(&format!("kafka://{address}/events?sasl-mechanism={mechanism}&sasl-user=user&sasl-password=pencil"),vec![]).unwrap();
        let client=Client::new(&spec,"2.6.0").unwrap();
        assert_eq!(client.request(&address.to_string(),42,0,vec![],Duration::from_secs(2)).await.unwrap(),b"ok");
        server.await.unwrap();
    }
}
