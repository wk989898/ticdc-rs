use super::*;

#[tokio::test]
async fn configured_client_id_is_written_on_every_wire_request_and_reconnect() {
    for version in [None, Some("0.9.0.1")] {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let peer = tokio::spawn(async move {
            for _ in 0..2 {
                let (mut stream, _) = listener.accept().await.unwrap();
                for api in [18, 3, 32, 19, 0] {
                    let length = stream.read_i32().await.unwrap();
                    assert!((10..1024).contains(&length));
                    let mut bytes = vec![0; length as usize];
                    stream.read_exact(&mut bytes).await.unwrap();
                    assert_eq!(i16::from_be_bytes(bytes[..2].try_into().unwrap()), api);
                    let size = i16::from_be_bytes(bytes[8..10].try_into().unwrap()) as usize;
                    assert_eq!(&bytes[10..10 + size], b"wire.Client-ID_1");
                    stream.write_i32(4).await.unwrap();
                    stream.write_all(&bytes[4..8]).await.unwrap();
                }
            }
        });
        let spec = Spec::parse(
            &format!("kafka://{address}/events?kafka-client-id=wire.Client-ID_1"),
            vec![],
        )
        .unwrap();
        let client = match version {
            Some(version) => Client::new(&spec, version),
            None => Client::automatic(&spec),
        }
        .unwrap();
        for _ in 0..2 {
            for api in [18, 3, 32, 19, 0] {
                assert!(client
                    .request(&address.to_string(), api, 0, vec![], Duration::from_secs(2))
                    .await
                    .unwrap()
                    .is_empty());
            }
            client.connections.lock().await.clear();
        }
        peer.await.unwrap();
    }
}
