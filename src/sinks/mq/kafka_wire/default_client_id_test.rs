use super::*;

#[tokio::test]
async fn default_client_id_wire_headers_follow_reconnect_and_the_current_capture() {
    for version in [None, Some("0.9.0.1")] {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let peer = tokio::spawn(async move {
            let mut observed = vec![];
            for _ in 0..3 {
                let (mut stream, _) = listener.accept().await.unwrap();
                for api in [18, 3, 32, 19, 0] {
                    let length = stream.read_i32().await.unwrap();
                    assert!((10..1024).contains(&length));
                    let mut bytes = vec![0; length as usize];
                    stream.read_exact(&mut bytes).await.unwrap();
                    assert_eq!(i16::from_be_bytes(bytes[..2].try_into().unwrap()), api);
                    let size = i16::from_be_bytes(bytes[8..10].try_into().unwrap()) as usize;
                    observed.push(String::from_utf8(bytes[10..10 + size].to_vec()).unwrap());
                    stream.write_i32(4).await.unwrap();
                    stream.write_all(&bytes[4..8]).await.unwrap();
                }
            }
            observed
        });
        let raw = Spec::parse(&format!("kafka://{address}/events"), vec![]).unwrap();
        let saved = serde_json::to_value(&raw).unwrap();
        let identity = crate::kafka::client_id::Identity::native("orders-1");
        for (capture, rounds) in [("capture-a:8300", 2), ("capture-b:8301", 1)] {
            let restored: Spec = serde_json::from_value(saved.clone()).unwrap();
            let spec = restored.for_capture(capture, Some(&identity)).unwrap();
            let client = match version {
                Some(version) => Client::new(&spec, version),
                None => Client::automatic(&spec),
            }
            .unwrap();
            for _ in 0..rounds {
                for api in [18, 3, 32, 19, 0] {
                    assert!(client
                        .request(&address.to_string(), api, 0, vec![], Duration::from_secs(2))
                        .await
                        .unwrap()
                        .is_empty());
                }
                client.connections.lock().await.clear();
            }
        }
        let expected = [
            "TiCDC_producer_capture-a_8300_default_orders-1",
            "TiCDC_producer_capture-a_8300_default_orders-1",
            "TiCDC_producer_capture-b_8301_default_orders-1",
        ]
        .into_iter()
        .flat_map(|id| std::iter::repeat_n(id.to_owned(), 5))
        .collect::<Vec<_>>();
        assert_eq!(
            peer.await.unwrap(),
            expected,
            "native generated identity on every wire request"
        );
    }
}
