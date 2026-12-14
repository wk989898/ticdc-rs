    use super::*;
    #[tokio::test]
    async fn probe_cleanup_recovers_lost_delete_ack_and_bounds_service_retries() {
        use std::sync::{
            atomic::{AtomicUsize, Ordering},
            Arc,
        };
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        for (replies, expected_calls, success) in [
            (vec![0_u16, 404], 2, true),
            (vec![503, 204], 2, true),
            (vec![503], 3, false),
            (vec![403], 1, false),
            (vec![401], 1, false),
        ] {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let endpoint = format!("http://{}", listener.local_addr().unwrap());
            let calls = Arc::new(AtomicUsize::new(0));
            let seen = calls.clone();
            let (stop, mut stopped) = tokio::sync::oneshot::channel::<()>();
            let server = tokio::spawn(async move {
                loop {
                    let (mut stream, _) = tokio::select! {
                        _ = &mut stopped => break,
                        result = listener.accept() => result.unwrap(),
                    };
                    let mut request = Vec::new();
                    loop {
                        let mut bytes = [0; 1024];
                        let size = stream.read(&mut bytes).await.unwrap();
                        if size == 0 {
                            break;
                        }
                        request.extend_from_slice(&bytes[..size]);
                        if request.windows(4).any(|w| w == b"\r\n\r\n") {
                            break;
                        }
                    }
                    assert!(
                        request.starts_with(b"DELETE /bucket/probe "),
                        "{}",
                        String::from_utf8_lossy(&request)
                    );
                    let call = seen.fetch_add(1, Ordering::SeqCst);
                    let status = replies[call.min(replies.len() - 1)];
                    if status == 0 {
                        // The object was removed, but the response was lost.
                        // The next request returns NoSuchKey.
                        continue;
                    }
                    let code = match status {
                        404 => "NoSuchKey",
                        503 => "SlowDown",
                        403 => "AccessDenied",
                        401 => "Unauthorized",
                        _ => "",
                    };
                    let body = if status == 204 {
                        String::new()
                    } else {
                        format!("<Error><Code>{code}</Code><Message>probe test</Message></Error>")
                    };
                    let response = format!("HTTP/1.1 {status} Test\r\nContent-Type: application/xml\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len());
                    stream.write_all(response.as_bytes()).await.unwrap();
                }
            });
            let store = AmazonS3Builder::new()
                .with_bucket_name("bucket")
                .with_access_key_id("test")
                .with_secret_access_key("test")
                .with_region("us-east-1")
                .with_endpoint(endpoint)
                .with_allow_http(true)
                .with_virtual_hosted_style_request(false)
                .with_retry(RetryConfig {
                    max_retries: 0,
                    ..Default::default()
                })
                .build()
                .unwrap();
            let result = remove_probe(&store, &object_store::path::Path::from("probe")).await;
            stop.send(()).unwrap();
            server.await.unwrap();
            assert_eq!(result.is_ok(), success, "{result:?}");
            assert_eq!(calls.load(Ordering::SeqCst), expected_calls);
        }
    }
    #[test]
    fn native_archive_identity_ignores_credentials_and_option_spelling() {
        let a = Config::parse("s3://bucket/a?endpoint=http://127.0.0.1:9000&access-key=one&secret-access-key=first&region=us-east-1").unwrap();
        let b = Config::parse("s3://bucket/a?ENDPOINT=http://127.0.0.1:9000/&ACCESS_KEY=two&SECRET_ACCESS_KEY=second&REGION=us-west-2&unused=ignored").unwrap();
        assert_eq!(a.identity().unwrap(), b.identity().unwrap());
        let other = Config::parse("s3://bucket/b?endpoint=http://127.0.0.1:9000").unwrap();
        assert_ne!(a.identity().unwrap(), other.identity().unwrap());
    }
    #[test]
    fn unsupported_execution_options_do_not_silently_change_storage() {
        for uri in [
            "s3://bucket/a/../b",
            "s3://bucket/a//b",
            "s3://bucket/x?acl=private",
            "s3://bucket/x?sse=unknown",
            "s3://bucket/x?sse-kms-key-id=key",
        ] {
            assert!(Config::parse(uri).unwrap().supported().is_err(), "{uri}");
        }
        Config::parse(
            "s3://bucket/x?role-arn=arn:aws:iam::123456789012:role/rust-reference-fixture",
        )
        .unwrap()
        .supported()
        .unwrap();
        Config::parse(
            "s3://bucket/path+name?sse=aws:kms&sse-kms-key-id=key&storage-class=STANDARD_IA",
        )
        .unwrap()
        .supported()
        .unwrap();
    }
    #[test]
    fn upstream_backend_uri_projection() {
        let cases: serde_json::Value =
            serde_json::from_str(include_str!("../../../../tests/fixtures/s3-uri-native.json")).unwrap();
        for case in cases.as_array().unwrap() {
            let actual = Config::parse(case["uri"].as_str().unwrap());
            if let Some(value) = case.get("value") {
                assert_eq!(
                    serde_json::to_value(actual.unwrap()).unwrap(),
                    *value,
                    "{}",
                    case["uri"]
                );
            } else {
                assert!(actual.is_err(), "{}", case["uri"]);
            }
        }
    }
