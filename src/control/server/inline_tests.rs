#[cfg(test)]
#[tokio::test]
async fn debug_failpoint_api_matches_the_pinned_go_http_and_runtime_contract() {
    let fixture: Value =
        serde_json::from_str(include_str!("../../../tests/fixtures/failpoint-api-native.json")).unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let (stop, stopped) = tokio::sync::oneshot::channel();
    let server = tokio::spawn(async move {
        axum::serve(listener, failpoint_router())
            .with_graceful_shutdown(async {
                let _ = stopped.await;
            })
            .await
            .unwrap();
    });
    let client = reqwest::Client::new();
    let steps = fixture["steps"].as_array().unwrap();
    assert_eq!(steps.len(), 51);
    for step in steps {
        let method = step["method"].as_str().unwrap();
        if method == "EVAL" {
            let value = crate::failpoints::value(step["name"].as_str().unwrap()).await;
            if cfg!(feature = "failpoints") {
                let active = step["active"].as_bool().unwrap_or(false);
                assert_eq!(value.is_some(), active, "{step}");
                if let Some(value) = value {
                    assert_eq!(value, step["value"], "{step}");
                }
            } else {
                assert!(value.is_none());
            }
            continue;
        }
        let response = client
            .request(
                reqwest::Method::from_bytes(method.as_bytes()).unwrap(),
                format!("http://{address}{}", step["path"].as_str().unwrap()),
            )
            .header("Content-Type", "application/json")
            .body(step["body"].as_str().unwrap_or_default().to_owned())
            .send()
            .await
            .unwrap();
        assert_eq!(
            response.status().as_u16() as u64,
            step["status"].as_u64().unwrap(),
            "{step}"
        );
        let actual: Value = response.json().await.unwrap();
        if step["status"].as_u64().unwrap() < 400 {
            assert_eq!(actual, step["response"], "{step}");
        } else {
            // Go's JSON/parser diagnostics differ from serde's. Preserve the
            // HTTP/RFC classification and provide an error instead of panicking.
            assert!(!actual["error_msg"].as_str().unwrap().is_empty());
            if let Some(code) = step["response"]["error_code"].as_str() {
                assert_eq!(actual["error_code"], code, "{step}");
            }
        }
    }
    stop.send(()).unwrap();
    server.await.unwrap();
}
