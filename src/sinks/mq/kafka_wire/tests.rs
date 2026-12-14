    use super::*;
    use serde_json::Value;
    fn hex(raw: &str) -> Vec<u8> {
        (0..raw.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(&raw[i..i + 2], 16).unwrap())
            .collect()
    }
    fn cases() -> Vec<Value> {
        serde_json::from_str(include_str!("../../../../tests/fixtures/kafka-version-native.json")).unwrap()
    }
    async fn read_request(stream: &mut TcpStream) -> Vec<u8> {
        let length = stream.read_i32().await.unwrap();
        let mut request = vec![0; length as usize];
        stream.read_exact(&mut request).await.unwrap();
        request
    }
    async fn api_reply(stream: &mut TcpStream, min: i16, max: i16) {
        let request = read_request(stream).await;
        assert_eq!(&request[..4], &[0, 18, 0, 0]);
        let mut response = Encoder::default();
        response.0.extend(&request[4..8]);
        response.i16(0);
        response.i32(3);
        for (key, low, high) in [(0, 0, 7), (3, min, max), (19, 0, 3)] {
            response.i16(key);
            response.i16(low);
            response.i16(high);
        }
        stream.write_i32(response.0.len() as i32).await.unwrap();
        stream.write_all(&response.0).await.unwrap();
    }
    fn body(raw: &[u8], flexible: bool, request: bool) -> &[u8] {
        let mut input = Decoder {
            data: raw,
            flexible: false,
        };
        if request {
            input.i16().unwrap();
            input.i16().unwrap();
        }
        input.i32().unwrap();
        if request {
            assert_eq!(input.string().unwrap(), "ticdc-rs");
        }
        input.flexible = flexible;
        input.tags().unwrap();
        input.data
    }
    #[test]
    fn native_version_selection_requests_message_crcs_and_responses_match() {
        let spec = Spec::parse("kafka://localhost/events?partition-num=3", vec![]).unwrap();
        let packet = Message {
            key: vec![0, 1, 255],
            value: vec![0, 4, 1, 7],
            claim: None,
            tombstone: false,
            ..Default::default()
        };
        let samples = cases();
        assert_eq!(samples.len(), 62);
        for sample in samples {
            let raw = sample["raw"].as_str().unwrap();
            let parsed = Version::parse(raw);
            assert_eq!(parsed.is_ok(), sample["valid"] == true, "{raw}");
            let Ok(version) = parsed else { continue };
            assert_eq!(
                version.metadata(),
                sample["metadata"].as_i64().unwrap() as i16,
                "{raw}"
            );
            assert_eq!(
                version.produce(),
                sample["produce"].as_i64().unwrap() as i16,
                "{raw}"
            );
            assert_eq!(
                version.create(),
                sample["create"].as_i64().unwrap() as i16,
                "{raw}"
            );
            let Some(requests) = sample["requests"].as_object() else {
                continue;
            };
            for (name, exchange) in requests {
                let request = hex(exchange["request"].as_str().unwrap());
                let response = hex(exchange["response"].as_str().unwrap());
                let flexible = name.starts_with("metadata") && version.metadata() >= 9;
                let native = body(&request, flexible, true);
                let response = body(&response, flexible, false);
                let ours = match name.as_str() {
                    "produce" => {
                        produce_response(response, version.produce(), "events", 1).unwrap();
                        produce_request(
                            version.produce(),
                            "events",
                            1,
                            &packet,
                            1767225600000,
                            10000,
                            crate::kafka::acks::ALL,
                            Compression::None,
                        )
                        .unwrap()
                    }
                    "create" => {
                        create_response(response, version.create(), "events").unwrap();
                        create_request(version.create(), "events", &spec).unwrap()
                    }
                    _ => {
                        let metadata = metadata_response(response, version.metadata()).unwrap();
                        assert_eq!(metadata.count("events").unwrap(), Some(3));
                        assert_eq!(metadata.count("missing").unwrap(), None);
                        if version.metadata() >= 2 {
                            assert_eq!(metadata.cluster, "fixture-cluster");
                        }
                        metadata_request(
                            version.metadata(),
                            if name == "metadata_events" {
                                Some("events")
                            } else {
                                None
                            },
                        )
                        .unwrap()
                    }
                };
                assert_eq!(ours, native, "{raw} {name}");
            }
        }
    }
    #[test]
    fn malformed_and_wrong_destination_responses_cannot_acknowledge_records() {
        let sample = cases().into_iter().find(|s| s["raw"] == "2.4.1").unwrap();
        for name in ["metadata_events", "produce", "create"] {
            let response = hex(sample["requests"][name]["response"].as_str().unwrap());
            let response = body(&response, name.starts_with("metadata"), false);
            let decode = |bytes: &[u8]| match name {
                "produce" => produce_response(bytes, 7, "events", 1),
                "create" => create_response(bytes, 3, "events"),
                _ => metadata_response(bytes, 9).map(|_| ()),
            };
            for end in 0..response.len() {
                assert!(decode(&response[..end]).is_err(), "{name} {end}");
            }
            let mut extra = response.to_vec();
            extra.push(0);
            assert!(decode(&extra).is_err());
        }
        let response = hex(sample["requests"]["produce"]["response"].as_str().unwrap());
        let response = body(&response, false, false);
        assert!(produce_response(response, 7, "other", 1).is_err());
        assert!(produce_response(response, 7, "events", 2).is_err());
        let mut no_offset = response.to_vec();
        no_offset[22..30].copy_from_slice(&(-1i64).to_be_bytes());
        assert!(produce_response(&no_offset, 7, "events", 1).is_err());
        let mut failed = response.to_vec();
        failed[20..22].copy_from_slice(&7i16.to_be_bytes());
        assert!(crate::kafka::unavailable(
            &produce_response(&failed, 7, "events", 1).unwrap_err()
        ));
    }
    #[tokio::test]
    async fn wire_uses_the_pinned_version_reuses_connections_and_fails_over_bootstrap() {
        let sample = cases().into_iter().find(|s| s["raw"] == "2.4.1").unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            api_reply(&mut stream, 0, 9).await;
            for name in ["metadata_", "metadata_events"] {
                let length = stream.read_i32().await.unwrap();
                let mut request = vec![0; length as usize];
                stream.read_exact(&mut request).await.unwrap();
                assert_eq!(i16::from_be_bytes(request[0..2].try_into().unwrap()), 3);
                assert_eq!(i16::from_be_bytes(request[2..4].try_into().unwrap()), 9);
                let expected = hex(sample["requests"][name]["request"].as_str().unwrap());
                assert_eq!(body(&request, true, true), body(&expected, true, true));
                let mut response = hex(sample["requests"][name]["response"].as_str().unwrap());
                response[..4].copy_from_slice(&request[4..8]);
                stream.write_i32(response.len() as i32).await.unwrap();
                stream.write_all(&response).await.unwrap();
            }
        });
        let spec = Spec::parse(
            &format!("kafka://127.0.0.1:1,{address}/events?kafka-version=2.4.1"),
            vec![],
        )
        .unwrap();
        let client = Client::new(&spec, "2.4.1").unwrap();
        for topic in [None, Some("events")] {
            let meta = client.metadata(topic).await.unwrap();
            assert_eq!(meta.cluster, "fixture-cluster");
        }
        tokio::time::timeout(Duration::from_secs(2), server)
            .await
            .unwrap()
            .unwrap();
    }
    #[tokio::test]
    async fn explicit_produce_rejections_refresh_metadata_without_replaying_other_records() {
        for codes in [vec![6i16, 5, 3, 0], vec![29], vec![7, 0], vec![6; 6]] {
            let sample = cases().into_iter().find(|s| s["raw"] == "2.4.1").unwrap();
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let address = listener.local_addr().unwrap();
            let expected = codes.clone();
            let server = tokio::spawn(async move {
                let (mut stream, _) = listener.accept().await.unwrap();
                api_reply(&mut stream, 0, 9).await;
                for code in &codes {
                    let request = read_request(&mut stream).await;
                    assert_eq!(i16::from_be_bytes(request[..2].try_into().unwrap()), 3);
                    let mut metadata = hex(sample["requests"]["metadata_events"]["response"]
                        .as_str()
                        .unwrap());
                    metadata[..4].copy_from_slice(&request[4..8]);
                    let port = 9092i32.to_be_bytes();
                    let offsets = metadata
                        .windows(4)
                        .enumerate()
                        .filter_map(|(i, bytes)| (bytes == port).then_some(i))
                        .collect::<Vec<_>>();
                    assert_eq!(offsets.len(), 1);
                    metadata[offsets[0]..offsets[0] + 4]
                        .copy_from_slice(&i32::from(address.port()).to_be_bytes());
                    stream.write_i32(metadata.len() as i32).await.unwrap();
                    stream.write_all(&metadata).await.unwrap();
                    let request = read_request(&mut stream).await;
                    assert_eq!(i16::from_be_bytes(request[..2].try_into().unwrap()), 0);
                    assert!(request.windows(9).any(|bytes| bytes == b"retry-key"));
                    assert!(request.windows(11).any(|bytes| bytes == b"retry-value"));
                    let mut response =
                        hex(sample["requests"]["produce"]["response"].as_str().unwrap());
                    response[..4].copy_from_slice(&request[4..8]);
                    // The native fixture includes a four-byte correlation header.
                    response[24..26].copy_from_slice(&code.to_be_bytes());
                    stream.write_i32(response.len() as i32).await.unwrap();
                    stream.write_all(&response).await.unwrap();
                }
                codes.len()
            });
            let spec = Spec::parse(&format!("kafka://{address}/events"), vec![]).unwrap();
            let client = Client::new(&spec, "2.4.1").unwrap();
            let packet = Message {
                key: b"retry-key".to_vec(),
                value: b"retry-value".to_vec(),
                claim: None,
                tombstone: false,
                ..Default::default()
            };
            let result = client.send("events", 1, &packet, "fixture-cluster").await;
            assert_eq!(result.is_ok(), expected.last() == Some(&0));
            assert_eq!(
                tokio::time::timeout(Duration::from_secs(3), server)
                    .await
                    .unwrap()
                    .unwrap(),
                expected.len()
            );
        }
    }
    #[tokio::test]
    async fn advertised_api_ranges_are_capped_by_the_pin_and_incompatible_minima_are_refused() {
        for incompatible in [false, true] {
            let sample = cases().into_iter().find(|s| s["raw"] == "2.1.0").unwrap();
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let address = listener.local_addr().unwrap();
            let server = tokio::spawn(async move {
                let (mut stream, _) = listener.accept().await.unwrap();
                api_reply(
                    &mut stream,
                    if incompatible { 10 } else { 0 },
                    if incompatible { 12 } else { 7 },
                )
                .await;
                if !incompatible {
                    let request = read_request(&mut stream).await;
                    assert_eq!(&request[..4], &[0, 3, 0, 7]);
                    let mut response = hex(sample["requests"]["metadata_events"]["response"]
                        .as_str()
                        .unwrap());
                    response[..4].copy_from_slice(&request[4..8]);
                    stream.write_i32(response.len() as i32).await.unwrap();
                    stream.write_all(&response).await.unwrap();
                }
            });
            let spec = Spec::parse(&format!("kafka://{address}/events"), vec![]).unwrap();
            let client = Client::new(&spec, "2.4.1").unwrap();
            let result = client.metadata(Some("events")).await;
            if incompatible {
                assert!(!crate::kafka::unavailable(&result.err().unwrap()));
            } else {
                assert_eq!(result.unwrap().cluster, "fixture-cluster");
            }
            server.await.unwrap();
        }
    }
    #[tokio::test]
    async fn a_well_formed_startup_metadata_response_without_brokers_is_retryable() {
        let sample = cases().into_iter().find(|s| s["raw"] == "2.4.1").unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            api_reply(&mut stream, 0, 9).await;
            let first = read_request(&mut stream).await;
            let mut empty = Encoder::default();
            empty.0.extend(&first[4..8]);
            empty.i8(0);
            empty.i32(0);
            empty.array(0, true).unwrap();
            empty.string("fixture-cluster", true).unwrap();
            empty.i32(-1);
            empty.array(0, true).unwrap();
            empty.i32(0);
            empty.i8(0);
            stream.write_i32(empty.0.len() as i32).await.unwrap();
            stream.write_all(&empty.0).await.unwrap();
            let second = read_request(&mut stream).await;
            let mut response = hex(sample["requests"]["metadata_events"]["response"]
                .as_str()
                .unwrap());
            response[..4].copy_from_slice(&second[4..8]);
            stream.write_i32(response.len() as i32).await.unwrap();
            stream.write_all(&response).await.unwrap();
        });
        let spec = Spec::parse(&format!("kafka://{address}/events"), vec![]).unwrap();
        let client = Client::new(&spec, "2.4.1").unwrap();
        let error = client.metadata(Some("events")).await.err().unwrap();
        assert!(crate::kafka::unavailable(&error));
        assert!(!error.is::<Fatal>());
        assert_eq!(
            client.metadata(Some("events")).await.unwrap().cluster,
            "fixture-cluster"
        );
        server.await.unwrap();
    }
    #[tokio::test]
    async fn correlation_failures_and_timeouts_discard_inflight_connections() {
        for wrong_correlation in [true, false] {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let address = listener.local_addr().unwrap();
            let server = tokio::spawn(async move {
                let (mut stream, _) = listener.accept().await.unwrap();
                let length = stream.read_i32().await.unwrap();
                let mut request = vec![0; length as usize];
                stream.read_exact(&mut request).await.unwrap();
                if wrong_correlation {
                    stream.write_i32(4).await.unwrap();
                    stream.write_i32(123456).await.unwrap();
                } else {
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
            });
            let spec = Spec::parse(&format!("kafka://{address}/events"), vec![]).unwrap();
            let client = Client::new(&spec, "2.0.0").unwrap();
            let result = client
                .request(
                    &address.to_string(),
                    3,
                    6,
                    metadata_request(6, None).unwrap(),
                    Duration::from_millis(50),
                )
                .await;
            assert!(result.is_err());
            assert!(client.connections.lock().await.is_empty());
            if !wrong_correlation {
                assert!(crate::kafka::unavailable(&result.unwrap_err()));
            }
            server.await.unwrap();
        }
    }
    #[test]
    fn native_describe_configs_requests_responses_and_truncation() {
        let cases: serde_json::Value = serde_json::from_str(include_str!(
            "../../../../tests/fixtures/kafka-config-wire-native.json"
        ))
        .unwrap();
        assert_eq!(cases.as_array().unwrap().len(), 24);
        for case in cases.as_array().unwrap() {
            let version = case["version"].as_i64().unwrap() as i16;
            let kind = case["kind"].as_i64().unwrap() as i8;
            let resource = case["name"].as_str().unwrap();
            let name = case["key"].as_str().unwrap();
            let request = hex(case["request"].as_str().unwrap());
            assert_eq!(
                config_request(version, kind, resource, name).unwrap(),
                body(&request, false, true)
            );
            let response = hex(case["response"].as_str().unwrap());
            let bytes = body(&response, false, false);
            let result = config_response(bytes, version, kind, resource, name);
            if case["code"] != 0 {
                assert!(result.is_err());
                continue;
            }
            assert_eq!(
                result.unwrap(),
                if case["missing"] == true {
                    None
                } else {
                    Some("11534336".into())
                }
            );
            for end in 0..bytes.len() {
                assert!(
                    config_response(&bytes[..end], version, kind, resource, name).is_err(),
                    "v{version} truncation {end}"
                );
            }
            let mut extra = bytes.to_vec();
            extra.push(0);
            assert!(config_response(&extra, version, kind, resource, name).is_err());
            assert!(config_response(bytes, version, kind, "mismatched", name).is_err());
        }
        for (raw, expected) in [
            ("0.8.2.0", 0),
            ("0.11.0.0", 0),
            ("1.0.0", 0),
            ("1.1.0", 1),
            ("2.0.0", 2),
            ("3.4.0", 2),
        ] {
            assert_eq!(Version::parse(raw).unwrap().describe_configs(), expected);
        }
    }
