//! Client-credentials tokens are cached per sink, never per broker connection.
use super::Oauth;
use crate::compat::collections::BTreeMap;
use anyhow::{ensure, Context, Result};
use base64::{engine::general_purpose::STANDARD, Engine};
use serde_json::Value;
use std::{error::Error, fmt, time::Duration};
use tokio::{sync::Mutex, time::Instant};

#[derive(Debug)]
pub(crate) struct EscapeError;
impl fmt::Display for EscapeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("invalid URL escape")
    }
}
impl Error for EscapeError {}

fn validate_url(url: &str) -> Result<()> {
    // Both the endpoint and its query string are private. Keep the error
    // category without retaining the input in the error chain.
    const INVALID: &str =
        "[CDC:ErrKafkaInvalidConfig]kafka config invalid: invalid OAuth2 token URL";
    if let Err(error) = crate::compat::uri::Uri::parse(url) {
        if error.to_string() == "invalid URL escape" {
            return Err(anyhow::Error::new(EscapeError).context(INVALID));
        }
        anyhow::bail!(INVALID);
    }
    Ok(())
}

/// TiCDC's QueryEscape operates on bytes and leaves '~' unescaped.
fn escape(value: &[u8]) -> String {
    let mut result = String::new();
    for byte in value {
        match byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                result.push(*byte as char)
            }
            b' ' => result.push('+'),
            _ => {
                use fmt::Write;
                write!(result, "%{byte:02X}").unwrap();
            }
        }
    }
    result
}
fn encode(values: &BTreeMap<&str, Vec<u8>>) -> String {
    values
        .iter()
        .map(|(key, value)| format!("{}={}", escape(key.as_bytes()), escape(value)))
        .collect::<Vec<_>>()
        .join("&")
}
struct Token {
    access: String,
    expiry: Option<Instant>,
}
#[derive(Default)]
struct State {
    token: Option<Token>,
    form_auth: Option<bool>,
}
pub(crate) struct Provider {
    config: Oauth,
    client: reqwest::Client,
    state: Mutex<State>,
}
impl Provider {
    pub(crate) fn new(config: Oauth) -> Result<Self> {
        validate_url(&config.token_url)?;
        let client = reqwest::Client::builder()
            .timeout(Duration::from_secs(30))
            .build()?;
        Ok(Self {
            config,
            client,
            state: Mutex::default(),
        })
    }
    pub(crate) async fn token(&self) -> Result<String> {
        let mut state = self.state.lock().await;
        if let Some(token) = &state.token {
            if !token.access.is_empty()
                && token
                    .expiry
                    .is_none_or(|expiry| expiry > Instant::now() + Duration::from_secs(10))
            {
                return Ok(token.access.clone());
            }
        }
        let form = state.form_auth.unwrap_or(false);
        let first = self.fetch(form).await;
        let (token, form) = if first.is_err() && state.form_auth.is_none() {
            (self.fetch(true).await?, true)
        } else {
            (first?, form)
        };
        state.form_auth = Some(form);
        let access = token.access.clone();
        state.token = Some(token);
        Ok(access)
    }
    async fn fetch(&self, form: bool) -> Result<Token> {
        let config = &self.config;
        let mut values = BTreeMap::from([(
            "grant_type",
            if config.grant_type.is_empty() {
                b"client_credentials".to_vec()
            } else {
                config.grant_type.as_bytes().to_vec()
            },
        )]);
        if let Some(scopes) = &config.scopes {
            if !scopes.is_empty() {
                values.insert("scope", scopes.join(" ").into_bytes());
            }
        }
        if !config.audience.is_empty() {
            values.insert("audience", config.audience.as_bytes().to_vec());
        }
        let mut request = self.client.post(&config.token_url).header(
            reqwest::header::CONTENT_TYPE,
            "application/x-www-form-urlencoded",
        );
        if form {
            if !config.client_id.is_empty() {
                values.insert("client_id", config.client_id.0.clone());
            }
            if !config.client_secret.is_empty() {
                values.insert("client_secret", config.client_secret.0.clone());
            }
        } else {
            let auth = format!(
                "{}:{}",
                escape(&config.client_id.0),
                escape(&config.client_secret.0)
            );
            request = request.header(
                reqwest::header::AUTHORIZATION,
                format!("Basic {}", STANDARD.encode(auth)),
            );
        }
        let mut response = request
            .body(encode(&values))
            .send()
            .await
            .map_err(reqwest::Error::without_url)?;
        let status = response.status();
        // OAuth servers may echo client credentials even in error codes,
        // descriptions or non-JSON response bodies.
        ensure!(
            status.is_success(),
            "oauth2: token endpoint returned HTTP {}",
            status.as_u16()
        );
        let is_form = response
            .headers()
            .get(reqwest::header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .is_some_and(|v| {
                matches!(
                    v.split(';').next().unwrap_or_default().trim(),
                    "application/x-www-form-urlencoded" | "text/plain"
                )
            });
        let mut bytes = Vec::new();
        while let Some(chunk) = response
            .chunk()
            .await
            .map_err(reqwest::Error::without_url)?
        {
            let remaining = (1 << 20) - bytes.len();
            bytes.extend_from_slice(&chunk[..chunk.len().min(remaining)]);
            if bytes.len() == 1 << 20 {
                break;
            }
        }
        let value = if is_form {
            let uri = crate::compat::uri::Uri::parse(&format!(
                "http://token/?{}",
                String::from_utf8_lossy(&bytes)
            ))
            .map_err(|_| anyhow::anyhow!("oauth2: invalid form response"))?;
            Value::Object(
                uri.query
                    .iter()
                    .map(|(key, values)| {
                        (
                            super::super::string_options::json_string(key),
                            Value::String(super::super::string_options::json_string(&values[0])),
                        )
                    })
                    .collect(),
            )
        } else {
            serde_json::from_slice::<Value>(&bytes).context("oauth2: cannot parse json")?
        };
        if value
            .get("error")
            .and_then(Value::as_str)
            .is_some_and(|v| !v.is_empty())
        {
            anyhow::bail!("oauth2: token endpoint rejected request");
        }
        let access = value
            .get("access_token")
            .and_then(Value::as_str)
            .unwrap_or_default();
        ensure!(
            !access.is_empty(),
            "oauth2: server response missing access_token"
        );
        let expires = match value.get("expires_in").filter(|v| !v.is_null()) {
            None => 0,
            Some(value) => {
                let parsed = value
                    .as_i64()
                    .or_else(|| value.as_str().and_then(|s| s.parse::<i64>().ok()));
                if is_form {
                    parsed.unwrap_or_default()
                } else {
                    parsed
                        .context("oauth2: cannot parse json: invalid expires_in")?
                        .min(i32::MAX as i64) as i32 as i64
                }
            }
        };
        let now = Instant::now();
        let expiry = match expires {
            0 => None,
            v if v < 0 => Some(now),
            v => now.checked_add(Duration::from_secs(v as u64)),
        };
        Ok(Token {
            access: access.into(),
            expiry,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn token_errors_do_not_echo_the_endpoint_or_its_response() {
        use axum::{http::StatusCode, routing::post, Router};

        for status in [StatusCode::UNAUTHORIZED, StatusCode::OK] {
            let app = Router::new().route(
                "/token",
                post(move || async move {
                    (
                        status,
                        axum::Json(serde_json::json!({
                            "error":"private-error", "error_description":"private-response"
                        })),
                    )
                }),
            );
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let address = listener.local_addr().unwrap();
            let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
            let provider = Provider::new(Oauth {
                token_url: format!("http://{address}/token?user=private-query"),
                ..Default::default()
            })
            .unwrap();
            let error = provider.token().await.unwrap_err();
            server.abort();
            assert!(!format!("{error:#}").contains("private-"));
            let expected = if status.is_success() {
                "rejected"
            } else {
                "401"
            };
            assert!(error.to_string().contains(expected), "{error:#}");
        }
        let error = validate_url("http://localhost/%XX?x=private-query").unwrap_err();
        assert!(!format!("{error:#}").contains("private-"));
        assert!(error.chain().any(|cause| cause.is::<EscapeError>()));
    }
}
