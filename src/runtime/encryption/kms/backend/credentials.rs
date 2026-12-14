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
        // The Go detector ignores errors reading the well-known file, but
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
#[path = "credentials/tests.rs"]
mod tests;
