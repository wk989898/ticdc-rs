use super::*;
use std::sync::Mutex;

async fn record(
    axum::extract::State(records): axum::extract::State<Arc<Mutex<Vec<serde_json::Value>>>>,
    request: axum::extract::Request,
) -> impl axum::response::IntoResponse {
    let (parts, body) = request.into_parts();
    let bytes = axum::body::to_bytes(body, 1 << 20).await.unwrap();
    let url = reqwest::Url::parse(&format!("http://wire{}", parts.uri)).unwrap();
    let selectors: Vec<String> = url
        .query_pairs()
        .filter(|(key, _)| key == "keyspace")
        .map(|(_, value)| value.into_owned())
        .collect();
    let body: Value = if bytes.is_empty() {
        Value::Null
    } else {
        serde_json::from_slice(&bytes).unwrap()
    };
    records.lock().unwrap().push(json!({
        "path":url.path(),"selectors":selectors,"body":body
    }));
    if url.path() == "/api/v2/tso" {
        return (
            axum::http::StatusCode::OK,
            axum::Json(json!({"timestamp":1710000000000i64,"logic_time":0})),
        );
    }
    if url.path() == "/api/v2/verify_table" {
        return (
            axum::http::StatusCode::OK,
            axum::Json(json!({"ineligible_tables":[],"eligible_tables":[],"all_tables":[]})),
        );
    }
    (
        axum::http::StatusCode::BAD_REQUEST,
        axum::Json(json!({"error_code":"CDC:ErrAPIInvalidParam","error_msg":"wire-probe-only"})),
    )
}

#[tokio::test]
async fn actual_cli_keyspace_defaults_match_native_requests_and_preserve_rust_extensions() {
    let fixture: Value = serde_json::from_str(include_str!(
        "../../../tests/fixtures/cli-keyspace-native.json"
    ))
    .unwrap();
    assert_eq!(fixture["native_case_count"], 14);
    let cases = fixture["cases"].as_array().unwrap();
    assert_eq!(cases.len(), 16);
    let records: Arc<Mutex<Vec<Value>>> = Arc::default();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let app = axum::Router::new()
        .fallback(record)
        .with_state(records.clone());
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let server = tokio::spawn(async move {
        axum::serve(listener, app)
            .with_graceful_shutdown(async {
                let _ = stopped.await;
            })
            .await
            .unwrap();
    });
    let mut differences = Vec::new();
    for case in cases {
        let args: Vec<String> = case["args"]
            .as_array()
            .unwrap()
            .iter()
            .map(|v| {
                if v == "@server" {
                    endpoint.clone()
                } else {
                    v.as_str().unwrap().into()
                }
            })
            .collect();
        let result = super::command(&args).await;
        let observed = std::mem::take(&mut *records.lock().unwrap());
        let native_create = case["action"] == "create" && case["rust_extension"] != true;
        let expected_requests = if native_create { 3 } else { 1 };
        if result.is_ok() || observed.len() != expected_requests {
            differences.push(json!({"case":case["label"],"error":result.err().map(|e|e.to_string()),"observed":observed}));
            continue;
        }
        if native_create {
            assert_eq!(observed[0]["path"], "/api/v2/tso");
            assert_eq!(observed[0]["selectors"], json!([]));
            assert_eq!(observed[1]["path"], "/api/v2/verify_table");
            assert_eq!(observed[1]["selectors"], json!([case["expected_selector"]]));
        }
        let request = observed.last().unwrap();
        let prefix = if case["rust_extension"] == true {
            "/api/rust/"
        } else {
            "/api/v2/"
        };
        let correct = request["path"].as_str().unwrap().starts_with(prefix)
            && request["selectors"] == json!([case["expected_selector"]]);
        let body = &request["body"];
        let body_correct = if case["action"] == "create" {
            if case["rust_extension"] == true {
                body.get("keyspace").is_none()
            } else {
                body.get("keyspace") == Some(&case["expected_selector"])
            }
        } else {
            true
        };
        if !correct || !body_correct {
            differences.push(json!({"case":case["label"],"expected_selector":case["expected_selector"],"observed":request}));
        }
    }
    stop.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(5), server)
        .await
        .unwrap()
        .unwrap();
    assert!(
        differences.is_empty(),
        "{}",
        serde_json::to_string_pretty(&differences).unwrap()
    );
}
