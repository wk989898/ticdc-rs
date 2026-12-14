use super::*;
use serde_json::json;

#[test]
fn original_apply_tls_assertions_match_pinned_go() {
    let fixture: Value = serde_json::from_str(include_str!(
        "../../../../../tests/fixtures/original-kafka-tls-options-native.json"
    ))
    .unwrap();
    let rows = fixture["rows"].as_array().unwrap();
    assert_eq!(rows.len(), 5);
    for row in rows {
        let uri = row["uri"].as_str().unwrap();
        assert!(crate::go_uri::Uri::parse(uri).is_ok());
        let result = Spec::parse(uri, None);
        let error = result
            .as_ref()
            .err()
            .map(ToString::to_string)
            .unwrap_or_default();
        assert_eq!(
            result.is_ok(),
            row["error_nil"].as_bool().unwrap(),
            "{row}: {error}"
        );
        assert_eq!(error, row["error"], "{row}");
        let enabled = result
            .as_ref()
            .ok()
            .and_then(Option::as_ref)
            .is_some_and(|tls| tls.enabled);
        assert_eq!(json!(enabled), row["enabled"], "{row}");
        if let Ok(tls) = result {
            let tls = tls.unwrap_or_default();
            assert_eq!(json!(tls.insecure), row["insecure"], "{row}");
            assert_eq!(json!(tls.ca), row["ca"], "{row}");
            assert_eq!(json!(tls.cert), row["cert"], "{row}");
            assert_eq!(json!(tls.key), row["key"], "{row}");
        }
        println!(
            "ORIGINAL_KAFKA_TLS_OPTIONS {}",
            json!({"index":row["index"],"uri":uri,"error":error,"enabled":enabled})
        );
    }
}
