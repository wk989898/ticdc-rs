//! Native Sarama version detection; automatic mode remains automatic in bindings.
use super::*;
use rand::seq::SliceRandom;

pub(super) struct Selection {
    pub(super) version: Version,
    pub(super) fallback: bool,
}

impl Version {
    fn detected(maximum: i16) -> Self {
        for (minimum, version) in [
            (10, [2, 8, 0, 0]),
            (9, [2, 4, 0, 0]),
            (8, [2, 3, 0, 0]),
            (7, [2, 1, 0, 0]),
            (6, [2, 0, 0, 0]),
            (5, [1, 0, 0, 0]),
            (3, [0, 11, 0, 0]),
            (2, [0, 10, 1, 0]),
            (1, [0, 10, 0, 0]),
            (0, [0, 8, 2, 0]),
        ] {
            if maximum >= minimum {
                return Self(version);
            }
        }
        Self([2, 0, 0, 0])
    }
}

impl Client {
    pub(super) async fn selected_version(&self) -> Version {
        if let Some(version) = self.version {
            return version;
        }
        self.detected.get_or_init(|| async {
            let mut addresses = self.seeds.clone();
            addresses.shuffle(&mut rand::rng());
            for address in addresses {
                match self.api_versions(&address).await {
                    Ok(versions) => {
                        if let Some(maximum) = versions.native_max {
                            let version = Version::detected(maximum);
                            log::info!("Kafka automatic version {:?}: metadata={} produce={} create-topics={}",version.0,version.metadata(),version.produce(),version.create());
                            return Selection { version, fallback: false };
                        }
                        log::warn!("Kafka automatic version response has fewer than four API entries");
                    }
                    Err(error) => log::warn!("Kafka automatic version detection failed: {error:#}"),
                }
            }
            log::warn!("Kafka automatic version detection exhausted brokers; using native 2.0.0 fallback");
            Selection { version: Version([2, 0, 0, 0]), fallback: true }
        }).await.version
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::Value;

    fn cases() -> Vec<Value> {
        let fixture: Value = serde_json::from_str(include_str!(
            "../../../../tests/fixtures/kafka-auto-native.json"
        ))
        .unwrap();
        fixture["cases"].as_array().unwrap().clone()
    }
    fn bytes(raw: &str) -> Vec<u8> {
        raw.as_bytes()
            .chunks_exact(2)
            .map(|b| u8::from_str_radix(std::str::from_utf8(b).unwrap(), 16).unwrap())
            .collect()
    }
    #[tokio::test]
    async fn failed_detection_still_sends_native_fallback_metadata_on_the_next_connection() {
        let fixture: Vec<Value> = serde_json::from_str(include_str!(
            "../../../../tests/fixtures/kafka-version-native.json"
        ))
        .unwrap();
        let sample = fixture.iter().find(|v| v["raw"] == "2.0.0").unwrap();
        let mut response = bytes(
            sample["requests"]["metadata_"]["response"]
                .as_str()
                .unwrap(),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let offsets = response
            .windows(4)
            .enumerate()
            .filter_map(|(i, v)| (v == 9092i32.to_be_bytes()).then_some(i))
            .collect::<Vec<_>>();
        assert_eq!(offsets.len(), 1);
        response[offsets[0]..offsets[0] + 4]
            .copy_from_slice(&i32::from(address.port()).to_be_bytes());
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let n = stream.read_i32().await.unwrap();
            let mut request = vec![0; n as usize];
            stream.read_exact(&mut request).await.unwrap();
            assert_eq!(&request[..4], &[0, 18, 0, 0]);
            // A dropped detection connection returns an error to native TiCDC,
            // which then configures the next client with the 2.0 fallback.
            drop(stream);
            let (mut stream, _) = listener.accept().await.unwrap();
            for _ in 0..2 {
                let n = stream.read_i32().await.unwrap();
                let mut request = vec![0; n as usize];
                stream.read_exact(&mut request).await.unwrap();
                assert_eq!(&request[..4], &[0, 3, 0, 6]);
                let mut response = response.clone();
                response[..4].copy_from_slice(&request[4..8]);
                stream.write_i32(response.len() as i32).await.unwrap();
                stream.write_all(&response).await.unwrap();
            }
        });
        let spec = Spec::parse(&format!("kafka://{address}/events"), vec![]).unwrap();
        let client = Client::automatic(&spec).unwrap();
        for _ in 0..2 {
            assert_eq!(
                client.metadata(None).await.unwrap().cluster,
                "fixture-cluster"
            );
        }
        server.await.unwrap();
    }
    #[tokio::test]
    async fn automatic_and_assigned_versions_match_executed_native_frames_and_fallback() {
        let cases = cases();
        assert_eq!(cases.len(), 57);
        for case in cases {
            let server = if case["fallback"] == true {
                None
            } else {
                let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
                let address = listener.local_addr().unwrap();
                let response = bytes(case["response"].as_str().unwrap());
                let expected = bytes(case["request"].as_str().unwrap());
                let task = tokio::spawn(async move {
                    let (mut socket, _) = listener.accept().await.unwrap();
                    let length = socket.read_i32().await.unwrap();
                    let mut request = vec![0; length as usize];
                    socket.read_exact(&mut request).await.unwrap();
                    assert_eq!(&request[..4], &expected[..4]);
                    assert_eq!(&request[8..], &expected[8..]);
                    let mut response = response;
                    response[..4].copy_from_slice(&request[4..8]);
                    socket.write_i32(response.len() as i32).await.unwrap();
                    socket.write_all(&response).await.unwrap();
                });
                Some((address, task))
            };
            let address = server
                .as_ref()
                .map_or("127.0.0.1:1".into(), |(address, _)| address.to_string());
            let spec = Spec::parse(&format!("kafka://{address}/events"), vec![]).unwrap();
            let client = Client::automatic(&spec).unwrap();
            let detected = client.selected_version().await;
            assert_eq!(
                detected,
                Version::parse(case["detected"].as_str().unwrap()).unwrap(),
                "{case}"
            );
            // Detection is cached for this client, independently of connections.
            assert_eq!(client.selected_version().await, detected);
            let assigned = case["assigned"].as_str().unwrap();
            let selected = if assigned.is_empty() {
                detected
            } else {
                Client::new(&spec, assigned)
                    .unwrap()
                    .selected_version()
                    .await
            };
            assert_eq!(
                selected,
                Version::parse(case["selected"].as_str().unwrap()).unwrap(),
                "{case}"
            );
            assert_eq!(
                i64::from(selected.metadata()),
                case["metadata"].as_i64().unwrap()
            );
            if let Some((_, task)) = server {
                task.await.unwrap();
            }
        }
    }
}
