#[cfg(test)]
#[tokio::test]
async fn native_kafka_timeout_errors_keep_the_go_rfc_and_http_classification() {
    let mut options = crate::kafka::timeouts::Spec::default();
    let uri = crate::go_uri::Uri::parse("kafka://host/topic?dial-timeout=0s").unwrap();
    let error = anyhow::Error::new(options.apply(&uri, None).unwrap_err());
    let response = PreflightError::new(native_sink_error_code(&error), error).into_response();
    assert_eq!(response.status(), StatusCode::INTERNAL_SERVER_ERROR);
    let bytes = axum::body::to_bytes(response.into_body(), 4096)
        .await
        .unwrap();
    let body: Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(body["error_code"], "CDC:ErrKafkaInvalidConfig");
    assert_eq!(
        body["error_msg"],
        "[CDC:ErrKafkaInvalidConfig]dial-timeout must be greater than zero"
    );
    let error = anyhow::Error::new(options.apply(&uri, None).unwrap_err());
    let response = native_runtime_guard_error(error).into_response();
    assert_eq!(response.status(), StatusCode::INTERNAL_SERVER_ERROR);
    let bytes = axum::body::to_bytes(response.into_body(), 4096)
        .await
        .unwrap();
    let body: Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(body["error_code"], "CDC:ErrKafkaInvalidConfig");
}

#[cfg(test)]
#[tokio::test]
async fn native_kafka_retry_errors_keep_the_go_rfc_and_http_classification() {
    let fixture: Value = serde_json::from_str(include_str!(
        "../../../tests/fixtures/kafka-producer-retry-native.json"
    ))
    .unwrap();
    let mut compared = 0;
    for row in fixture["rows"].as_array().unwrap().iter().filter(|row| {
        row["kind"] == "uri"
            && row["error_nil"] == false
            && row["query"] != "kafka-client-id=bad%2Fid"
    }) {
        let uri = crate::go_uri::Uri::parse(&format!(
            "kafka://host/topic?{}",
            row["query"].as_str().unwrap()
        ))
        .unwrap();
        for update in [false, true] {
            let error = anyhow::Error::new(crate::kafka::retry::configured(&uri).unwrap_err());
            let response = if update {
                native_runtime_guard_error(error).into_response()
            } else {
                PreflightError::new(native_sink_error_code(&error), error).into_response()
            };
            assert_eq!(
                response.status(),
                StatusCode::INTERNAL_SERVER_ERROR,
                "{row}"
            );
            let bytes = axum::body::to_bytes(response.into_body(), 4096)
                .await
                .unwrap();
            let body: Value = serde_json::from_slice(&bytes).unwrap();
            assert_eq!(body["error_code"], row["error_code"], "{row}");
            assert_eq!(body["error_msg"], row["error"], "{row}");
        }
        compared += 1;
    }
    assert_eq!(compared, 16);
    let response =
        native_runtime_guard_error(anyhow::anyhow!("unsupported setting")).into_response();
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    let bytes = axum::body::to_bytes(response.into_body(), 4096)
        .await
        .unwrap();
    let body: Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(body["error_code"], "CDC:ErrRustUnsupportedFeature");
}

#[cfg(test)]
#[tokio::test]
async fn native_required_acks_errors_keep_actual_go_http_code_and_message() {
    let fixture: Value = serde_json::from_str(include_str!(
        "../../../tests/fixtures/kafka-required-acks-native.json"
    ))
    .unwrap();
    let rows: Vec<_> = fixture["rows"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|row| {
            row["kind"] == "config"
                && row["error_nil"] == false
                && !row["query"].as_str().unwrap().contains("kafka-client-id")
        })
        .collect();
    assert_eq!(rows.len(), 75);
    for row in rows {
        for update in [false, true] {
            let uri = format!(
                "kafka://127.0.0.1:9092/events?kafka-version=0.9.0.1&{}",
                row["query"].as_str().unwrap()
            );
            let replica = json!({"sink":{"protocol":"open-protocol","kafka_config":{"required_acks":row["file_before"]}}});
            let error = crate::kafka::Spec::parse_native(&uri, &replica).unwrap_err();
            let response = if update {
                native_runtime_guard_error(error).into_response()
            } else {
                PreflightError::new(native_sink_error_code(&error), error).into_response()
            };
            assert_eq!(
                response.status(),
                StatusCode::INTERNAL_SERVER_ERROR,
                "{row}"
            );
            let bytes = axum::body::to_bytes(response.into_body(), 4096)
                .await
                .unwrap();
            let body: Value = serde_json::from_slice(&bytes).unwrap();
            assert_eq!(body["error_code"], row["error_code"], "{row}");
            assert_eq!(body["error_msg"], row["error"], "{row}");
        }
    }
}
