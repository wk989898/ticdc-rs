//! Client-credentials tokens are cached per sink, never per broker connection.
use super::Oauth;
use anyhow::{ensure, Context, Result};
use base64::{engine::general_purpose::STANDARD, Engine};
use serde_json::Value;
use std::{collections::BTreeMap, error::Error, fmt, time::Duration};
use tokio::{sync::Mutex, time::Instant};

#[derive(Debug)]
pub(crate) struct EscapeError(String);
impl fmt::Display for EscapeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "invalid URL escape {}",
            crate::replica_validation::go_quote::quote_bytes(self.0.as_bytes())
        )
    }
}
impl Error for EscapeError {}
#[derive(Debug)]
struct ParseError {
    url: String,
    source: Box<dyn Error + Send + Sync>,
}
impl fmt::Display for ParseError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "parse {}: {}",
            crate::replica_validation::go_quote::quote_bytes(self.url.as_bytes()),
            self.source
        )
    }
}
impl Error for ParseError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        Some(self.source.as_ref())
    }
}
#[derive(Debug)]
struct ConfigError(ParseError);
impl fmt::Display for ConfigError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "[CDC:ErrKafkaInvalidConfig]kafka config invalid: {}",
            self.0
        )
    }
}
impl Error for ConfigError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        Some(&self.0)
    }
}
fn validate_url(url: &str) -> Result<()> {
    if let Err(error) = crate::go_uri::Uri::parse(url) {
        let source: Box<dyn Error + Send + Sync> = if error.to_string() == "invalid URL escape" {
            let bytes = url.as_bytes();
            let index = bytes
                .iter()
                .enumerate()
                .find(|(i, byte)| {
                    **byte == b'%'
                        && (bytes.get(i + 1).is_none_or(|v| !v.is_ascii_hexdigit())
                            || bytes.get(i + 2).is_none_or(|v| !v.is_ascii_hexdigit()))
                })
                .map(|(i, _)| i)
                .unwrap_or(0);
            Box::new(EscapeError(super::super::string_options::json_string(
                &bytes[index..bytes.len().min(index + 3)],
            )))
        } else {
            Box::new(error)
        };
        let parsed = anyhow::Error::new(ConfigError(ParseError {
            url: url.into(),
            source,
        }));
        return Err(parsed);
    }
    Ok(())
}

/// Go's QueryEscape operates on bytes and leaves '~' unescaped.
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
        let mut response = request.body(encode(&values)).send().await?;
        let status = response.status();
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
        while let Some(chunk) = response.chunk().await? {
            let remaining = (1 << 20) - bytes.len();
            bytes.extend_from_slice(&chunk[..chunk.len().min(remaining)]);
            if bytes.len() == 1 << 20 {
                break;
            }
        }
        let parsed = if is_form {
            let uri = crate::go_uri::Uri::parse(&format!(
                "http://token/?{}",
                String::from_utf8_lossy(&bytes)
            ))?;
            Ok(Value::Object(
                uri.query
                    .iter()
                    .map(|(key, values)| {
                        (
                            super::super::string_options::json_string(key),
                            Value::String(super::super::string_options::json_string(&values[0])),
                        )
                    })
                    .collect(),
            ))
        } else {
            serde_json::from_slice::<Value>(&bytes).context("oauth2: cannot parse json")
        };
        if !status.is_success() {
            let detail = parsed.ok();
            return Err(retrieve_error(status, &bytes, detail.as_ref()));
        }
        let value = parsed?;
        if value
            .get("error")
            .and_then(Value::as_str)
            .is_some_and(|v| !v.is_empty())
        {
            return Err(retrieve_error(status, &bytes, Some(&value)));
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
fn retrieve_error(
    status: reqwest::StatusCode,
    body: &[u8],
    value: Option<&Value>,
) -> anyhow::Error {
    if let Some(code) = value
        .and_then(|v| v.get("error"))
        .and_then(Value::as_str)
        .filter(|v| !v.is_empty())
    {
        let quote = |s: &str| crate::replica_validation::go_quote::quote_bytes(s.as_bytes());
        let mut message = format!("oauth2: {}", quote(code));
        for field in ["error_description", "error_uri"] {
            if let Some(text) = value
                .and_then(|v| v.get(field))
                .and_then(Value::as_str)
                .filter(|v| !v.is_empty())
            {
                message.push(' ');
                message.push_str(&quote(text));
            }
        }
        anyhow::anyhow!(message)
    } else {
        anyhow::anyhow!(
            "oauth2: cannot fetch token: {status}\nResponse: {}",
            super::super::string_options::json_string(body)
        )
    }
}
