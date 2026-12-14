    use super::*;
    async fn request_headers(stream: &mut BufReader<TcpStream>) -> String {
        let mut headers = String::new();
        loop {
            let mut line = String::new();
            assert!(stream.read_line(&mut line).await.unwrap() > 0);
            headers.push_str(&line);
            assert!(headers.len() <= 4096);
            if line == "\r\n" {
                return headers;
            }
        }
    }
    #[test]
    fn proxy_selection_matches_sixty_native_go_environments() {
        let fixture: serde_json::Value =
            serde_json::from_str(include_str!("../../../../tests/fixtures/grpc-proxy-native.json"))
                .unwrap();
        let cases = fixture["cases"].as_array().unwrap();
        assert_eq!(cases.len(), 60);
        for case in cases {
            let env = case["env"].as_object().unwrap();
            let get = |upper: &str, lower: &str| {
                [upper, lower]
                    .into_iter()
                    .filter_map(|key| env.get(key).and_then(|v| v.as_str()))
                    .find(|v| !v.is_empty())
                    .unwrap_or("")
            };
            let proxy = select(
                get("HTTPS_PROXY", "https_proxy"),
                get("NO_PROXY", "no_proxy"),
                case["authority"].as_str().unwrap(),
            );
            assert_eq!(
                proxy.is_some(),
                !case["proxy"].is_null(),
                "{}",
                case["name"]
            );
            if let Some(proxy) = proxy {
                assert_eq!(
                    proxy.0.host,
                    case["proxy"]["authority"].as_str().unwrap().as_bytes(),
                    "{}",
                    case["name"]
                );
                assert_eq!(
                    proxy.auth().unwrap_or_default(),
                    case["proxy"]["auth"].as_str().unwrap(),
                    "{}",
                    case["name"]
                );
            }
        }
    }
    #[tokio::test]
    async fn connect_authenticates_and_retains_coalesced_tunnel_bytes() {
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let address = listener.local_addr().unwrap();
            let server = tokio::spawn(async move {
                let (socket, _) = listener.accept().await.unwrap();
                let mut stream = BufReader::new(socket);
                let headers = request_headers(&mut stream).await;
                assert!(headers.starts_with("CONNECT pd.invalid:2379 HTTP/1.1\r\n"));
                assert!(headers.contains("Proxy-Authorization: Basic dTpw\r\n"));
                stream
                    .write_all(
                        b"HTTP/1.1 200 Connection Established\r\nX-Proxy: local\r\n\r\nh2data",
                    )
                    .await
                    .unwrap();
            });
            let mut stream = dial(
                "pd.invalid:2379",
                80,
                select(&format!("http://u:p@{address}"), "", "pd.invalid:2379"),
            )
            .await
            .unwrap();
            let mut bytes = [0; 6];
            stream.read_exact(&mut bytes).await.unwrap();
            assert_eq!(&bytes, b"h2data");
            server.await.unwrap();
        })
        .await
        .expect("CONNECT test timed out");
    }
    #[tokio::test]
    async fn connect_rejects_denial_and_unbounded_headers() {
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            for response in [
                b"HTTP/1.1 407 Proxy Authentication Required\r\n\r\n".to_vec(),
                [b"HTTP/1.1 200 OK\r\n".as_slice(), &vec![b'x'; 40000]].concat(),
            ] {
                let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
                let address = listener.local_addr().unwrap();
                let server = tokio::spawn(async move {
                    let (socket, _) = listener.accept().await.unwrap();
                    let mut stream = BufReader::new(socket);
                    request_headers(&mut stream).await;
                    let _ = stream.write_all(&response).await;
                });
                let result = dial(
                    "pd.invalid:2379",
                    80,
                    select(&format!("http://{address}"), "", "pd.invalid:2379"),
                )
                .await;
                assert!(result.is_err());
                server.await.unwrap();
            }
        })
        .await
        .expect("CONNECT rejection test timed out");
    }
