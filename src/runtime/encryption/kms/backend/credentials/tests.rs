use super::*;
use axum::{body::Bytes, http::StatusCode, routing::post, Router};
use base64::{engine::general_purpose::STANDARD, Engine};
use std::sync::atomic::AtomicUsize;

struct Fixture {
    endpoint: String,
    requests: Arc<AtomicUsize>,
    entered: Arc<tokio::sync::Notify>,
    release: Arc<tokio::sync::Notify>,
    server: tokio::task::JoinHandle<()>,
}

impl Drop for Fixture {
    fn drop(&mut self) {
        self.server.abort();
    }
}

impl Fixture {
    async fn start(block_refresh: bool) -> Self {
        let requests = Arc::new(AtomicUsize::new(0));
        let entered = Arc::new(tokio::sync::Notify::new());
        let release = Arc::new(tokio::sync::Notify::new());
        let (count, started, proceed) = (requests.clone(), entered.clone(), release.clone());
        let app = Router::new().route(
            "/",
            post(move |headers: HeaderMap, body: Bytes| {
                let (count, started, proceed) = (count.clone(), started.clone(), proceed.clone());
                async move {
                    assert_eq!(
                        headers["authorization"],
                        format!("Basic {}", STANDARD.encode("fixture-client:fixture-secret"))
                    );
                    assert_eq!(headers["content-type"], "application/x-www-form-urlencoded");
                    let attempt = count.fetch_add(1, Ordering::SeqCst);
                    let token = if attempt == 0 { "initial" } else { "rotated" };
                    assert_eq!(
                        body.as_ref(),
                        format!("grant_type=refresh_token&refresh_token={token}%2B%2F+token").as_bytes()
                    );
                    if attempt == 0 {
                        (
                            StatusCode::OK,
                            [("content-type", "application/json")],
                            r#"{"access_token":"token-one","expires_in":120,"refresh_token":"rotated+/ token"}"#.to_owned(),
                        )
                    } else {
                        started.notify_one();
                        if block_refresh {
                            proceed.notified().await;
                        }
                        (
                            StatusCode::INTERNAL_SERVER_ERROR,
                            [("content-type", "application/json")],
                            r#"{"error":"temporarily_unavailable"}"#.to_owned(),
                        )
                    }
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}/", listener.local_addr().unwrap());
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        Self {
            endpoint,
            requests,
            entered,
            release,
            server,
        }
    }

    fn authentication(&self) -> Authentication {
        Authentication::new(&GcpKmsConfig {
            credentials_json: serde_json::json!({
                "type":"external_account_authorized_user",
                "client_id":"fixture-client",
                "client_secret":"fixture-secret",
                "refresh_token":"initial+/ token",
                "token_url":self.endpoint,
                "quota_project_id":"fixture-project"
            })
            .to_string(),
            ..Default::default()
        })
        .unwrap()
    }
}

fn token(headers: &HeaderMap) {
    assert_eq!(headers["authorization"], "Bearer token-one");
    assert!(headers["authorization"].is_sensitive());
    assert_eq!(headers["x-goog-user-project"], "fixture-quota");
}

async fn background_finished(auth: &Authentication) {
    let Authentication::ExternalUser(user) = auth else {
        panic!("wrong credential dispatcher")
    };
    tokio::time::timeout(Duration::from_secs(5), async {
        while user.refreshing.load(Ordering::Acquire) {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .unwrap();
}

fn run(name: &str, operation: impl std::future::Future<Output = ()>) {
    let test = format!("{}::{name}", module_path!().split_once("::").unwrap().1);
    if std::env::var("TICDC_GCP_AUTH_CACHE_TEST").ok().as_deref() != Some(test.as_str()) {
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", test.as_str(), "--nocapture", "--test-threads=1"])
            .env("TICDC_GCP_AUTH_CACHE_TEST", &test)
            .env("GOOGLE_CLOUD_QUOTA_PROJECT", "fixture-quota")
            .env("HTTP_PROXY", "")
            .env("HTTPS_PROXY", "")
            .env("ALL_PROXY", "")
            .env("http_proxy", "")
            .env("https_proxy", "")
            .env("all_proxy", "")
            .env("NO_PROXY", "127.0.0.1,localhost")
            .env("no_proxy", "127.0.0.1,localhost")
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "stdout={}\nstderr={}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        return;
    }

    let _ = rustls::crypto::ring::default_provider().install_default();
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap()
        .block_on(operation);
}

#[test]
fn valid_cached_token_is_available_during_background_refresh() {
    run(
        "valid_cached_token_is_available_during_background_refresh",
        async {
            let fixture = Fixture::start(true).await;
            let auth = fixture.authentication();
            token(&auth.headers().await.unwrap());
            assert_eq!(fixture.requests.load(Ordering::SeqCst), 1);
            token(&auth.headers().await.unwrap());
            tokio::time::timeout(Duration::from_secs(5), fixture.entered.notified())
                .await
                .unwrap();
            let result = tokio::time::timeout(Duration::from_millis(500), auth.headers()).await;
            fixture.release.notify_one();
            background_finished(&auth).await;
            assert!(
                result.is_ok(),
                "valid cached token blocked on background refresh"
            );
            token(&result.unwrap().unwrap());
            assert_eq!(fixture.requests.load(Ordering::SeqCst), 2);
        },
    );
}

#[test]
fn failed_background_refresh_waits_until_token_expiry_before_retrying() {
    run(
        "failed_background_refresh_waits_until_token_expiry_before_retrying",
        async {
            let fixture = Fixture::start(false).await;
            let auth = fixture.authentication();
            token(&auth.headers().await.unwrap());
            token(&auth.headers().await.unwrap());
            background_finished(&auth).await;
            assert_eq!(fixture.requests.load(Ordering::SeqCst), 2);
            for _ in 0..4 {
                token(&auth.headers().await.unwrap());
                background_finished(&auth).await;
            }
            assert_eq!(
                fixture.requests.load(Ordering::SeqCst),
                2,
                "failed background refresh was retried while cached token remained valid"
            );
            let Authentication::ExternalUser(user) = &auth else {
                unreachable!()
            };
            user.state.lock().await.expiry = tokio::time::Instant::now() - Duration::from_secs(1);
            assert!(auth.headers().await.is_err());
            assert_eq!(fixture.requests.load(Ordering::SeqCst), 3);
        },
    );
}
