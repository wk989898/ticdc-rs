//! Pulsar client-credentials authentication with an in-memory token cache.

use ::pulsar::{authentication::Authentication, error::AuthenticationError};
use anyhow::{ensure, Context, Result};
use reqwest::{Client, Response, Url};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{
    path::PathBuf,
    time::{Duration, Instant},
};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Spec {
    issuer: String,
    credentials: String,
    client_id: String,
    audience: String,
    scope: String,
}

#[derive(Deserialize)]
struct Discovery {
    issuer: String,
    token_endpoint: String,
}

#[derive(Deserialize)]
struct Credentials {
    client_id: String,
    client_secret: String,
}

#[derive(Deserialize)]
struct TokenResponse {
    access_token: String,
    expires_in: Option<u64>,
    token_type: String,
}

struct Token {
    access_token: Vec<u8>,
    refresh_at: Instant,
}

struct Provider {
    spec: Spec,
    issuer: Url,
    credentials: PathBuf,
    client: Client,
    token_endpoint: Option<Url>,
    token: Option<Token>,
}

fn network_url(value: &str) -> Result<Url> {
    let url = Url::parse(value).context("invalid Pulsar OAuth2 URL")?;
    ensure!(
        matches!(url.scheme(), "http" | "https")
            && url.host_str().is_some()
            && url.username().is_empty()
            && url.password().is_none()
            && url.fragment().is_none(),
        "invalid Pulsar OAuth2 endpoint"
    );
    Ok(url)
}

impl Spec {
    pub(super) fn from_replica(config: &Value) -> Result<Option<Self>> {
        let oauth = &config["oauth2"];
        if oauth.is_null() {
            return Ok(None);
        }
        ensure!(
            oauth
                .as_object()
                .is_some_and(|fields| fields.keys().all(|key| matches!(
                    key.as_str(),
                    "oauth2-issuer-url"
                        | "oauth2-private-key"
                        | "oauth2-client-id"
                        | "oauth2-audience"
                        | "oauth2-scope"
                ))),
            "unsupported Pulsar OAuth2 configuration"
        );
        let required = |key: &str| {
            oauth[key]
                .as_str()
                .filter(|value| !value.is_empty())
                .map(str::to_owned)
                .with_context(|| format!("Pulsar OAuth2 requires {key}"))
        };
        let spec = Self {
            issuer: required("oauth2-issuer-url")?,
            credentials: required("oauth2-private-key")?,
            client_id: required("oauth2-client-id")?,
            audience: required("oauth2-audience")?,
            scope: oauth["oauth2-scope"].as_str().unwrap_or_default().into(),
        };
        spec.validate()?;
        Ok(Some(spec))
    }

    fn issuer_url(&self) -> Result<Url> {
        let issuer = network_url(&self.issuer)?;
        ensure!(
            issuer.query().is_none(),
            "Pulsar OAuth2 issuer cannot have a query"
        );
        Ok(issuer)
    }

    fn credentials_path(&self) -> Result<PathBuf> {
        if self.credentials.starts_with("file:") {
            return Url::parse(&self.credentials)?
                .to_file_path()
                .map_err(|_| anyhow::anyhow!("invalid Pulsar OAuth2 credentials file URI"));
        }
        ensure!(
            !self.credentials.is_empty() && !self.credentials.contains("://"),
            "Pulsar OAuth2 credentials must be a local file"
        );
        Ok(PathBuf::from(&self.credentials))
    }

    pub(super) fn validate(&self) -> Result<()> {
        self.issuer_url()?;
        self.credentials_path()?;
        ensure!(
            !self.client_id.is_empty() && !self.audience.is_empty(),
            "Pulsar OAuth2 client ID and audience are required"
        );
        Ok(())
    }

    pub(super) fn provider(&self, timeout: Duration) -> Result<Box<dyn Authentication>> {
        self.validate()?;
        Ok(Box::new(Provider {
            spec: self.clone(),
            issuer: self.issuer_url()?,
            credentials: self.credentials_path()?,
            client: Client::builder()
                .timeout(timeout)
                .redirect(reqwest::redirect::Policy::none())
                .build()?,
            token_endpoint: None,
            token: None,
        }))
    }
}

fn invalid(message: impl Into<String>) -> AuthenticationError {
    AuthenticationError::Custom(message.into())
}

fn response(result: reqwest::Result<Response>) -> Result<Response, AuthenticationError> {
    let response = result.map_err(|error| {
        AuthenticationError::Retriable(format!(
            "Pulsar OAuth2 request failed: {}",
            error.without_url()
        ))
    })?;
    let status = response.status();
    if status.is_success() {
        return Ok(response);
    }
    let message = format!("Pulsar OAuth2 server returned HTTP {status}");
    if status.is_server_error() || status.as_u16() == 429 {
        Err(AuthenticationError::Retriable(message))
    } else {
        Err(invalid(message))
    }
}

impl Provider {
    async fn discover(&self) -> Result<Url, AuthenticationError> {
        let mut metadata = self.issuer.clone();
        metadata
            .path_segments_mut()
            .map_err(|_| invalid("invalid Pulsar OAuth2 issuer path"))?
            .pop_if_empty()
            .extend([".well-known", "openid-configuration"]);
        let discovered: Discovery = response(self.client.get(metadata).send().await)?
            .json()
            .await
            .map_err(|_| invalid("invalid Pulsar OAuth2 discovery document"))?;
        let issuer = network_url(&discovered.issuer).map_err(|error| invalid(error.to_string()))?;
        if issuer != self.issuer {
            return Err(invalid(
                "Pulsar OAuth2 discovery issuer differs from the configured issuer",
            ));
        }
        let endpoint =
            network_url(&discovered.token_endpoint).map_err(|error| invalid(error.to_string()))?;
        if endpoint.scheme() == "http" && endpoint.origin() != self.issuer.origin() {
            return Err(invalid(
                "Pulsar OAuth2 token endpoint requires HTTPS or the same HTTP origin",
            ));
        }
        Ok(endpoint)
    }

    async fn refresh(&mut self) -> Result<Token, AuthenticationError> {
        if self.token_endpoint.is_none() {
            self.token_endpoint = Some(self.discover().await?);
        }
        let endpoint = self.token_endpoint.as_ref().unwrap();
        let bytes = tokio::fs::read(&self.credentials)
            .await
            .map_err(|error| invalid(format!("read Pulsar OAuth2 credentials: {error}")))?;
        let credentials: Credentials = serde_json::from_slice(&bytes)
            .map_err(|_| invalid("invalid Pulsar OAuth2 credentials file"))?;
        if credentials.client_id != self.spec.client_id || credentials.client_secret.is_empty() {
            return Err(invalid(
                "Pulsar OAuth2 credentials do not match the configured client ID",
            ));
        }
        let mut form = vec![
            ("grant_type", "client_credentials"),
            ("client_id", credentials.client_id.as_str()),
            ("client_secret", credentials.client_secret.as_str()),
            ("audience", self.spec.audience.as_str()),
        ];
        if !self.spec.scope.is_empty() {
            form.push(("scope", self.spec.scope.as_str()));
        }
        let token: TokenResponse =
            response(self.client.post(endpoint.clone()).form(&form).send().await)?
                .json()
                .await
                .map_err(|_| invalid("invalid Pulsar OAuth2 token response"))?;
        if token.access_token.is_empty() || !token.token_type.eq_ignore_ascii_case("bearer") {
            return Err(invalid(
                "Pulsar OAuth2 response must contain a bearer token",
            ));
        }
        let now = Instant::now();
        let ttl = token.expires_in.unwrap_or(0);
        let refresh_at = now
            .checked_add(Duration::from_secs(ttl - ttl / 10))
            .unwrap_or(now);
        Ok(Token {
            access_token: token.access_token.into_bytes(),
            refresh_at,
        })
    }
}

#[async_trait::async_trait]
impl Authentication for Provider {
    fn auth_method_name(&self) -> String {
        "token".into()
    }

    async fn initialize(&mut self) -> Result<(), AuthenticationError> {
        Ok(())
    }

    async fn auth_data(&mut self) -> Result<Vec<u8>, AuthenticationError> {
        if let Some(token) = &self.token {
            if Instant::now() < token.refresh_at {
                return Ok(token.access_token.clone());
            }
        }
        let token = self.refresh().await?;
        let data = token.access_token.clone();
        self.token = Some(token);
        Ok(data)
    }
}

#[cfg(test)]
#[path = "oauth/tests.rs"]
mod tests;
