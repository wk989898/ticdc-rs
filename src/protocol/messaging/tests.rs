    use super::*;
    #[tokio::test]
    async fn local_delivery_does_not_consume_a_remote_loss_injection() {
        for (local, remote) in [("a", "a"), ("", "a"), ("a", "")] {
            assert!(
                !dropped_with(local, remote, "event", "test", async {
                    panic!("local delivery consumed remote injection")
                })
                .await
            );
        }
        assert!(dropped_with("a", "b", "event", "test", async { true }).await);
        assert!(!dropped_with("a", "b", "command", "test", async { false }).await);
    }

    #[tokio::test]
    async fn missing_acknowledgement_times_out_and_cancellation_releases_its_body() {
        use axum::{routing::get, Router};
        use std::sync::{Arc, Mutex};
        let (sender, receiver) =
            tokio::sync::mpsc::channel::<Result<axum::body::Bytes, std::io::Error>>(1);
        let receiver = Arc::new(Mutex::new(Some(receiver)));
        let app =
            Router::new().route(
                "/",
                get(move || {
                    let receiver = receiver.lock().unwrap().take().unwrap();
                    async move {
                        Body::from_stream(tokio_stream::wrappers::ReceiverStream::new(receiver))
                    }
                }),
            );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        let response = tokio::time::timeout(
            Duration::from_secs(5),
            reqwest::get(format!("http://{address}/")),
        )
        .await
        .unwrap()
        .unwrap();
        let error = Reply::read(response).await.err().unwrap();
        assert!(error.is::<LostReply>(), "{error:#}");
        tokio::time::timeout(Duration::from_secs(2), sender.closed())
            .await
            .unwrap();
        server.abort();
        let _ = server.await;
    }

    #[tokio::test]
    async fn small_write_ack_waits_expire_after_headers_without_limiting_a_slow_handler() {
        use axum::{routing::get, Json, Router};
        let app = Router::new()
            .route(
                "/missing",
                get(|| async {
                    Body::from_stream(tokio_stream::pending::<
                        Result<axum::body::Bytes, std::io::Error>,
                    >())
                }),
            )
            .route(
                "/slow",
                get(|| async {
                    tokio::time::sleep(Duration::from_millis(650)).await;
                    Json(serde_json::json!({"committed":true}))
                }),
            );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        for redo in [false, true] {
            let response = reqwest::get(format!("http://{address}/missing"))
                .await
                .unwrap();
            let started = std::time::Instant::now();
            let reply = if redo {
                Reply::read_redo(response).await
            } else {
                Reply::read_small(response).await
            };
            let error = reply.err().unwrap();
            assert!(error.is::<LostReply>());
            assert!(started.elapsed() < if redo { SMALL_ACK_WAIT } else { ACK_WAIT });
            let started = std::time::Instant::now();
            let response = reqwest::get(format!("http://{address}/slow"))
                .await
                .unwrap();
            assert!(started.elapsed() >= Duration::from_millis(650));
            let reply = if redo {
                Reply::read_redo(response).await
            } else {
                Reply::read_small(response).await
            };
            assert_eq!(
                reply.unwrap().json::<serde_json::Value>().unwrap()["committed"],
                true
            );
        }
        server.abort();
        let _ = server.await;
    }

    #[tokio::test]
    async fn acknowledgement_deadline_does_not_limit_the_sql_handler_before_headers() {
        use axum::{routing::get, Json, Router};
        let app = Router::new().route(
            "/",
            get(|| async {
                tokio::time::sleep(ACK_WAIT + Duration::from_millis(20)).await;
                Json(serde_json::json!({"committed":true}))
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        let started = std::time::Instant::now();
        let response = reqwest::get(format!("http://{address}/")).await.unwrap();
        assert!(started.elapsed() >= ACK_WAIT);
        let reply = Reply::read(response).await.unwrap();
        assert_eq!(
            reply.json::<serde_json::Value>().unwrap()["committed"],
            true
        );
        server.abort();
        let _ = server.await;
    }
