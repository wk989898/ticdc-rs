//! Preserve complete original state and optional collector-field assertions.
use super::*;

fn original_rows(root: &str) -> Vec<Value> {
    let data: Value = serde_json::from_str(include_str!(
        "../../../tests/fixtures/original-config-assertion-operands.json"
    ))
    .unwrap();
    assert_eq!(data["commit"], "07713a9579ca948514e5e208cb8aa81a2afc6790");
    data["observations"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|row| row["root"] == root)
        .cloned()
        .collect()
}

#[test]
fn pinned_go_feed_states_keep_every_original_resumability_decision() {
    let rows = original_rows("TestFeedStateIsResumable");
    let cases = [
        ("stopped", true),
        ("failed", true),
        ("finished", true),
        ("normal", false),
        ("warning", false),
        ("pending", false),
        ("removed", false),
        ("", false),
    ];
    assert_eq!(rows.len(), cases.len());
    for (index, ((state, expected), row)) in cases.into_iter().zip(rows).enumerate() {
        assert_eq!(row["sequence"], index + 1);
        assert_eq!(row["helper"], "Equal");
        let args = row["arguments"].as_array().unwrap();
        assert_eq!(args.len(), 2);
        for argument in args {
            assert_eq!(argument["type"], "bool");
            assert_eq!(argument["value"], expected);
        }
        assert_eq!(native_state_is_resumable(state), expected, "{state:?}");
    }
}

#[test]
fn pinned_go_changefeed_collector_projection_retains_nil_zero_and_values() {
    let rows = original_rows("TestChangeFeedInfoToChangefeedConfigBatchFields");
    assert_eq!(rows.len(), 6);
    for (index, (count, bytes)) in [
        (None, None),
        (Some(0_u32), Some(0_u64)),
        (Some(123), Some(456)),
    ]
    .into_iter()
    .enumerate()
    {
        let replica = json!({"event_collector_batch_count":count,
            "event_collector_batch_bytes":bytes});
        let projected = crate::source::collector_batch::Spec::from_replica(&replica).unwrap();
        let actual_count = projected.and_then(|spec| spec.count);
        let actual_bytes = projected.and_then(|spec| spec.bytes);
        assert_eq!(actual_count, count);
        assert_eq!(actual_bytes, bytes);
        for (offset, actual) in [json!(actual_count), json!(actual_bytes)]
            .into_iter()
            .enumerate()
        {
            let row = &rows[index * 2 + offset];
            assert_eq!(row["sequence"], index * 2 + offset + 1);
            assert_eq!(row["helper"], "Equal");
            let args = row["arguments"].as_array().unwrap();
            assert_eq!(args.len(), 2);
            for argument in args {
                assert_eq!(argument["type"], "*int");
                assert_eq!(argument["value"], actual);
            }
        }
    }
}

#[tokio::test]
async fn pinned_go_http_status_preserves_all_normalized_and_wrapped_error_cases() {
    use axum::response::IntoResponse;
    let rows: Value = serde_json::from_str(include_str!(
        "../../../tests/fixtures/go-native-http-classification.json"
    ))
    .unwrap();
    let rows = rows.as_array().unwrap();
    assert_eq!(rows.len(), 744);
    for row in rows {
        let expected_body = json!({"error_code":row["code"],"error_msg":row["message"]});
        let response = PreflightError::new(
            row["code"].as_str().unwrap(),
            row["message"].as_str().unwrap(),
        )
        .into_response();
        assert_eq!(
            u64::from(response.status().as_u16()),
            row["status"].as_u64().unwrap(),
            "{} / {}",
            row["name"],
            row["variant"]
        );
        let bytes = axum::body::to_bytes(response.into_body(), 1 << 20)
            .await
            .unwrap();
        let body: Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(body, expected_body);
    }
}
