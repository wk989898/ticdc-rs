use super::*;
use serde_json::{json, Value};

#[tokio::test]
async fn original_select_kafka_version_assertions_match_pinned_go() {
    let fixture: Value = serde_json::from_str(include_str!(
        "../../../../tests/fixtures/kafka-string-options-native.json"
    ))
    .unwrap();
    let rows: Vec<_> = fixture["rows"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|row| row["kind"] == "selection")
        .collect();
    assert_eq!(rows.len(), 5);
    let automatic: Value =
        serde_json::from_str(include_str!("../../../../tests/fixtures/kafka-auto-native.json")).unwrap();
    for row in rows {
        let assigned = row["assigned"].as_str().unwrap();
        let server = if assigned.is_empty() && row["detected"] == "2.4.0" {
            let frame = automatic["cases"]
                .as_array()
                .unwrap()
                .iter()
                .find(|case| {
                    case["detected"] == "2.4.0"
                        && case["assigned"] == ""
                        && case["fallback"] != true
                })
                .unwrap();
            let bytes = |raw: &str| {
                raw.as_bytes()
                    .chunks_exact(2)
                    .map(|pair| u8::from_str_radix(std::str::from_utf8(pair).unwrap(), 16).unwrap())
                    .collect::<Vec<_>>()
            };
            let mut response = bytes(frame["response"].as_str().unwrap());
            let expected = bytes(frame["request"].as_str().unwrap());
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let address = listener.local_addr().unwrap();
            let task = tokio::spawn(async move {
                let (mut socket, _) = listener.accept().await.unwrap();
                let length = socket.read_i32().await.unwrap();
                let mut request = vec![0; length as usize];
                socket.read_exact(&mut request).await.unwrap();
                assert_eq!(&request[..4], &expected[..4]);
                assert_eq!(&request[8..], &expected[8..]);
                response[..4].copy_from_slice(&request[4..8]);
                socket.write_i32(response.len() as i32).await.unwrap();
                socket.write_all(&response).await.unwrap();
            });
            Some((address, task))
        } else {
            None
        };
        let address = server
            .as_ref()
            .map_or("127.0.0.1:1".into(), |(address, _)| address.to_string());
        let spec = Spec::parse(&format!("kafka://{address}/events"), vec![]).unwrap();
        let client = if assigned.is_empty() {
            Client::automatic(&spec)
        } else {
            Client::new(&spec, assigned)
        };
        let error = client
            .as_ref()
            .err()
            .map(ToString::to_string)
            .unwrap_or_default();
        assert_eq!(
            client.is_ok(),
            row["error_nil"].as_bool().unwrap(),
            "{row}: {error}"
        );
        assert_eq!(error, row["error"], "{row}");
        let selected = if let Ok(client) = client {
            let selected = client.selected_version().await;
            assert_eq!(
                selected,
                Version::parse(row["selected"].as_str().unwrap()).unwrap(),
                "{row}"
            );
            Some(selected.0)
        } else {
            assert!(client.err().unwrap().is::<crate::kafka::retry::Error>());
            None
        };
        if let Some((_, task)) = server {
            task.await.unwrap();
        }
        println!(
            "KAFKA_VERSION_SELECTION {}",
            json!({"index":row["index"],"error":error,"selected":selected})
        );
    }
}
