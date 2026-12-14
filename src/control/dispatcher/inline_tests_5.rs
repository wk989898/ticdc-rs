#[cfg(test)]
#[tokio::test]
async fn remote_split_ddl_error_keeps_terminal_code_after_http_json() {
    async fn fail() -> Response {
        failure_response(
            anyhow::Error::new(crate::span_sink::NotSplittable("`db`.`table`".into()))
                .context("dispatcher DDL execution"),
        )
    }
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let (stop, stopped) = tokio::sync::oneshot::channel();
    let server = tokio::spawn(async move {
        axum::serve(
            listener,
            axum::Router::new()
                .route("/rows", axum::routing::post(fail))
                .route("/ddl", axum::routing::post(fail)),
        )
        .with_graceful_shutdown(async {
            let _ = stopped.await;
        })
        .await
        .unwrap();
    });
    let client = reqwest::Client::new();
    for path in ["rows", "ddl"] {
        let response = client
            .post(format!("http://{address}/{path}"))
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), reqwest::StatusCode::SERVICE_UNAVAILABLE);
        let value: Value = response.json().await.unwrap();
        assert_eq!(value["fatal"], true);
        assert_eq!(value["code"], "CDC:ErrChangefeedUnretryable");
        let error = remote_error(&value).context("maintainer received dispatcher failure");
        assert!(crate::retry::terminal(&error));
        assert_eq!(
            crate::server::running_error_code(&error),
            "CDC:ErrChangefeedUnretryable"
        );
        assert!(format!("{error:#}").contains("[CDC:ErrTableAfterNotSplitable]"));
        assert!(format!("{error:#}").contains("`db`.`table`"));
        let next = failure_value(&error);
        assert_eq!(next["fatal"], true);
        assert_eq!(next["code"], value["code"]);
    }
    let legacy = remote_error(&json!({"fatal":true,"error":"legacy terminal error"}));
    assert!(legacy.is::<crate::ddl::Fatal>() && crate::retry::terminal(&legacy));
    let transient = remote_error(&failure_value(&anyhow::anyhow!(
        "temporary source connection failure"
    )));
    assert!(!crate::retry::terminal(&transient));
    stop.send(()).unwrap();
    server.await.unwrap();
}
