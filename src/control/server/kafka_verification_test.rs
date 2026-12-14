use super::*;

#[tokio::test]
async fn native_sink_verification_wrappers_match_pinned_go() {
    let rows: Value = serde_json::from_str(include_str!(
        "../../../tests/fixtures/original-kafka-api-error-boundaries.json"
    ))
    .unwrap();
    let rows = rows.as_array().unwrap();
    assert_eq!(rows.len(), 2);
    let uri = "kafka://127.0.0.1:9092/events?partition-num=3&required-acks=1";
    for (index, endpoint) in ["raw-options", "create", "update", "runtime-guard"]
        .into_iter()
        .enumerate()
    {
        let error: anyhow::Error = crate::kafka::topic_dimensions::selected(Some(3), 2)
            .unwrap_err()
            .into();
        let response = match endpoint {
            "raw-options" => native_runtime_guard_error(error).into_response(),
            "create" => native_sink_verification_error(uri, error).into_response(),
            "update" => native_mq_sink_verification_error(uri, error).into_response(),
            _ => native_mq_runtime_guard_error(uri, error).into_response(),
        };
        let expected = &rows[usize::from(index != 0)];
        assert_eq!(
            response.status().as_u16(),
            expected["status"].as_u64().unwrap() as u16
        );
        let body: Value = serde_json::from_slice(
            &axum::body::to_bytes(response.into_body(), 4096)
                .await
                .unwrap(),
        )
        .unwrap();
        assert_eq!(body, expected["body"], "{endpoint}");
        println!(
            "KAFKA_API_SINK_VERIFICATION {}",
            json!({"endpoint":endpoint,"status":expected["status"],"body":body})
        );
    }

    let masking: Value = serde_json::from_str(include_str!(
        "../../../tests/fixtures/full-uri-masking-native.json"
    ))
    .unwrap();
    for case in masking["original_for_error"].as_array().unwrap() {
        let uri = case["uri"].as_str().unwrap();
        let expected = case["masked"].as_str().unwrap();
        let error: anyhow::Error = crate::kafka::topic_dimensions::selected(Some(3), 2)
            .unwrap_err()
            .into();
        assert_eq!(
            native_kafka_verification_message(uri, &error),
            format!("[CDC:ErrSinkURIInvalid]sink uri invalid '{expected}': {error}")
        );
    }
    let unsupported =
        native_mq_runtime_guard_error(uri, anyhow::anyhow!("unsupported setting")).into_response();
    assert_eq!(unsupported.status(), StatusCode::BAD_REQUEST);
    let body: Value = serde_json::from_slice(
        &axum::body::to_bytes(unsupported.into_body(), 4096)
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(body["error_code"], "CDC:ErrRustUnsupportedFeature");
}
