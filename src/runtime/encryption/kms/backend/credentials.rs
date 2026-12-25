//! Google ADC and the credential file variants accepted by the pinned SDK.
use super::*;
use axum::http::{Extensions, HeaderMap, HeaderValue};
use google_cloud_auth::credentials::{self, CacheableResource, Credentials};
use serde_json::Value;
use std::{
    path::PathBuf,
    sync::atomic::{AtomicBool, Ordering},
};

const SCOPES: [&str; 2] = [
    "https://www.googleapis.com/auth/cloud-platform",
    "https://www.googleapis.com/auth/cloudkms",
];

pub(super) enum Authentication {
    Sdk(Credentials),
    ExternalUser(Arc<ExternalUser>),
}
impl Authentication {
    pub(super) fn new(config: &GcpKmsConfig) -> Result<Self> {
        let json = if !config.credentials_file.is_empty() {
            Some(serde_json::from_slice(&std::fs::read(
                &config.credentials_file,
            )?)?)
        } else if !config.credentials_json.is_empty() {
            Some(serde_json::from_str(&config.credentials_json)?)
        } else {
            adc_json()?
        };
        let project = std::env::var("GOOGLE_CLOUD_QUOTA_PROJECT")
            .ok()
            .filter(|s| !s.is_empty());
        let sdk = match json {
            None => {
                let mut builder = credentials::mds::Builder::default().with_scopes(SCOPES);
                if let Some(project) = project {
                    builder = builder.with_quota_project_id(project);
                }
                builder.build()?
            }
            Some(json) => match json
                .get("type")
                .and_then(Value::as_str)
                .context("credentials: missing credential type")?
            {
                "service_account" => {
                    let mut builder = credentials::service_account::Builder::new(json)
                        .with_access_specifier(
                            credentials::service_account::AccessSpecifier::from_scopes(SCOPES),
                        );
                    if let Some(project) = project {
                        builder = builder.with_quota_project_id(project);
                    }
                    builder.build()?
                }
                "authorized_user" => {
                    let mut builder =
                        credentials::user_account::Builder::new(json).with_scopes(SCOPES);
                    if let Some(project) = project {
                        builder = builder.with_quota_project_id(project);
                    }
                    builder.build()?
                }
                "external_account" => {
                    let mut builder =
                        credentials::external_account::Builder::new(json).with_scopes(SCOPES);
                    if let Some(project) = project {
                        builder = builder.with_quota_project_id(project);
                    }
                    builder.build()?
                }
                "impersonated_service_account" => {
                    let mut builder =
                        credentials::impersonated::Builder::new(json).with_scopes(SCOPES);
                    if let Some(project) = project {
                        builder = builder.with_quota_project_id(project);
                    }
                    builder.build()?
                }
                "gdch_service_account" => {
                    let mut builder =
                        credentials::gdch::Builder::new("https://cloudkms.googleapis.com/", json);
                    if let Some(project) = project {
                        builder = builder.with_quota_project_id(project);
                    }
                    builder.build()?
                }
                "external_account_authorized_user" => {
                    return Ok(Self::ExternalUser(Arc::new(ExternalUser::new(
                        json, project,
                    )?)))
                }
                other => bail!("credentials: unsupported filetype {other:?}"),
            },
        };
        Ok(Self::Sdk(sdk))
    }
    pub(super) async fn headers(&self) -> Result<HeaderMap> {
        match self {
            Self::Sdk(sdk) => match sdk.headers(Extensions::new()).await? {
                CacheableResource::New { data, .. } => Ok(data),
                CacheableResource::NotModified => {
                    bail!("credentials returned unchanged headers without a cache validator")
                }
            },
            Self::ExternalUser(user) => user.headers().await,
        }
    }
}

fn adc_json() -> Result<Option<Value>> {
    if let Some(path) = std::env::var_os("GOOGLE_APPLICATION_CREDENTIALS").filter(|p| !p.is_empty())
    {
        return Ok(Some(serde_json::from_slice(&std::fs::read(path)?)?));
    }
    #[cfg(windows)]
    let path = std::env::var_os("APPDATA")
        .map(|p| PathBuf::from(p).join("gcloud/application_default_credentials.json"));
    #[cfg(not(windows))]
    let path = std::env::var_os("HOME")
        .map(|p| PathBuf::from(p).join(".config/gcloud/application_default_credentials.json"));
    if let Some(path) = path {
        // The upstream detector ignores errors reading the well-known file, but
        // propagates malformed JSON once a file was successfully read.
        if let Ok(bytes) = std::fs::read(path) {
            return Ok(Some(serde_json::from_slice(&bytes)?));
        }
    }
    Ok(None)
}

#[derive(Clone)]
struct TokenState {
    refresh_token: String,
    access_token: String,
    expiry: tokio::time::Instant,
}
pub(super) struct ExternalUser {
    client: reqwest::Client,
    client_id: String,
    client_secret: String,
    token_url: String,
    project: Option<String>,
    state: tokio::sync::Mutex<TokenState>,
    refreshing: AtomicBool,
    refresh_gate: tokio::sync::Mutex<()>,
    refresh_failed: AtomicBool,
}
impl ExternalUser {
    fn new(json: Value, project: Option<String>) -> Result<Self> {
        let field = |name| {
            json.get(name)
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
                .map(str::to_owned)
                .context("credentials: invalid external_account_authorized_user configuration")
        };
        Ok(Self {
            client: reqwest::Client::new(),
            client_id: field("client_id")?,
            client_secret: field("client_secret")?,
            token_url: field("token_url")?,
            project: project.or_else(|| {
                json.get("quota_project_id")
                    .and_then(Value::as_str)
                    .map(str::to_owned)
            }),
            state: tokio::sync::Mutex::new(TokenState {
                refresh_token: field("refresh_token")?,
                access_token: String::new(),
                expiry: tokio::time::Instant::now(),
            }),
            refreshing: AtomicBool::new(false),
            refresh_gate: tokio::sync::Mutex::new(()),
            refresh_failed: AtomicBool::new(false),
        })
    }
    async fn refresh(&self, state: &mut TokenState) -> Result<()> {
        let form = format!(
            "grant_type=refresh_token&refresh_token={}",
            routing_parameter(&state.refresh_token).trim_start_matches("name=")
        );
        let response = self
            .client
            .post(&self.token_url)
            .basic_auth(&self.client_id, Some(&self.client_secret))
            .header("content-type", "application/x-www-form-urlencoded")
            .body(form)
            .send()
            .await?;
        let status = response.status();
        let body = response.bytes().await?;
        anyhow::ensure!(
            status.is_success(),
            "credentials: token refresh failed status={status}: {}",
            String::from_utf8_lossy(&body)
        );
        #[derive(serde::Deserialize)]
        struct Response {
            access_token: Option<String>,
            expires_in: Option<i64>,
            refresh_token: Option<String>,
        }
        let json: Response = serde_json::from_slice(&body)?;
        let seconds = json.expires_in.unwrap_or(0);
        anyhow::ensure!(
            seconds >= 0,
            "credentials: invalid expiry from security token service"
        );
        state.access_token = json.access_token.unwrap_or_default();
        state.expiry = tokio::time::Instant::now()
            .checked_add(Duration::from_secs(seconds as u64))
            .unwrap_or_else(tokio::time::Instant::now);
        if let Some(token) = json.refresh_token.filter(|s| !s.is_empty()) {
            state.refresh_token = token;
        }
        Ok(())
    }
    fn make_headers(&self, token: &str) -> Result<HeaderMap> {
        let mut headers = HeaderMap::new();
        let mut bearer = HeaderValue::from_str(&format!("Bearer {token}"))?;
        bearer.set_sensitive(true);
        headers.insert("authorization", bearer);
        if let Some(project) = &self.project {
            headers.insert("x-goog-user-project", HeaderValue::from_str(project)?);
        }
        Ok(headers)
    }
    async fn refresh_background(self: Arc<Self>) {
        struct Reset<'a>(&'a AtomicBool);
        impl Drop for Reset<'_> {
            fn drop(&mut self) {
                self.0.store(false, Ordering::Release);
            }
        }
        let _reset = Reset(&self.refreshing);
        let _refresh = self.refresh_gate.lock().await;
        let mut next = self.state.lock().await.clone();
        let remaining = next
            .expiry
            .saturating_duration_since(tokio::time::Instant::now());
        if self.refresh_failed.load(Ordering::Acquire)
            || !next.access_token.is_empty() && remaining >= Duration::from_secs(225)
        {
            return;
        }
        match tokio::time::timeout(Duration::from_secs(60), self.refresh(&mut next)).await {
            Ok(Ok(())) => {
                *self.state.lock().await = next;
                self.refresh_failed.store(false, Ordering::Release);
            }
            Ok(Err(error)) => {
                self.refresh_failed.store(true, Ordering::Release);
                log::debug!("external authorized-user token refresh failed: {error}");
            }
            Err(error) => {
                self.refresh_failed.store(true, Ordering::Release);
                log::debug!("external authorized-user token refresh timed out: {error}");
            }
        }
    }

    async fn headers(self: &Arc<Self>) -> Result<HeaderMap> {
        let snapshot = self.state.lock().await.clone();
        let remaining = snapshot
            .expiry
            .saturating_duration_since(tokio::time::Instant::now());
        if !snapshot.access_token.is_empty() && remaining >= Duration::from_secs(225) {
            return self.make_headers(&snapshot.access_token);
        }
        if !snapshot.access_token.is_empty() && !remaining.is_zero() {
            let headers = self.make_headers(&snapshot.access_token);
            if !self.refresh_failed.load(Ordering::Acquire)
                && self
                    .refreshing
                    .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
                    .is_ok()
            {
                tokio::spawn(self.clone().refresh_background());
            }
            return headers;
        }

        // Only callers without a usable token wait for the refresh gate.
        // The state mutex never spans the token endpoint request.
        let _refresh = self.refresh_gate.lock().await;
        let mut next = self.state.lock().await.clone();
        if !next.access_token.is_empty() && next.expiry > tokio::time::Instant::now() {
            return self.make_headers(&next.access_token);
        }
        self.refresh_failed.store(false, Ordering::Release);
        self.refresh(&mut next).await?;
        let headers = self.make_headers(&next.access_token);
        *self.state.lock().await = next;
        headers
    }
}

#[cfg(test)]
mod tests {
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
                user.state.lock().await.expiry =
                    tokio::time::Instant::now() - Duration::from_secs(1);
                assert!(auth.headers().await.is_err());
                assert_eq!(fixture.requests.load(Ordering::SeqCst), 3);
            },
        );
    }
}
