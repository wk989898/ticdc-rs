//! Native Pulsar authentication and broker TLS settings.

use ::pulsar::{
    authentication::{basic::BasicAuthentication, Authentication},
    error::AuthenticationError,
};
use anyhow::{ensure, Context, Result};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{fs, path::PathBuf, sync::Arc};

pub(crate) const KEYS: [&str; 9] = [
    "tls_trust_certs_file_path",
    "auth_tls_certificate_path",
    "auth_tls_private_key_path",
    "tls_certificate_file",
    "tls_key_file_path",
    "token_from_file",
    "authentication_token",
    "basic_user_name",
    "basic_password",
];

fn text<'a>(config: &'a Value, key: &str) -> Result<Option<&'a str>> {
    config
        .get(key)
        .or_else(|| config.get(key.replace('_', "-")))
        .filter(|value| !value.is_null())
        .map(|value| {
            value
                .as_str()
                .with_context(|| format!("Pulsar {key} must be a string"))
        })
        .transpose()
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "method", rename_all = "snake_case", deny_unknown_fields)]
pub(super) enum InlineAuth {
    Token { token: String },
    Basic { username: String, password: String },
}

impl std::fmt::Debug for InlineAuth {
    fn fmt(&self, output: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        output.write_str(match self {
            Self::Token { .. } => "InlineAuth::Token",
            Self::Basic { .. } => "InlineAuth::Basic",
        })
    }
}

impl InlineAuth {
    pub(super) fn validate(&self) -> Result<()> {
        match self {
            Self::Token { token } => ensure!(!token.is_empty(), "Pulsar token is empty"),
            Self::Basic { username, password } => ensure!(
                !username.is_empty() && !password.is_empty(),
                "Pulsar Basic authentication requires a nonempty user and password"
            ),
        }
        Ok(())
    }

    pub(super) fn provider(&self) -> Box<dyn Authentication> {
        match self {
            Self::Token { token } => Box::new(::pulsar::Authentication {
                name: "token".into(),
                data: token.as_bytes().to_vec(),
            }),
            Self::Basic { username, password } => BasicAuthentication::new(username, password),
        }
    }
}

pub(super) fn native_auth(config: &Value) -> Result<(Option<InlineAuth>, Option<TokenFile>)> {
    if let Some(token) = text(config, "authentication_token")? {
        return Ok((
            Some(InlineAuth::Token {
                token: token.into(),
            }),
            None,
        ));
    }
    if let Some(path) = text(config, "token_from_file")? {
        return Ok((None, Some(TokenFile(path.into()))));
    }
    let basic = text(config, "basic_user_name")?
        .zip(text(config, "basic_password")?)
        .map(|(username, password)| InlineAuth::Basic {
            username: username.into(),
            password: password.into(),
        });
    Ok((basic, None))
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(transparent)]
pub(super) struct TokenFile(PathBuf);

impl TokenFile {
    pub(super) fn validate(&self) -> Result<()> {
        ensure!(
            !self.0.as_os_str().is_empty() && !self.0.as_os_str().as_encoded_bytes().contains(&0),
            "invalid Pulsar token-from-file path"
        );
        Ok(())
    }
}

#[async_trait::async_trait]
impl Authentication for TokenFile {
    fn auth_method_name(&self) -> String {
        "token".into()
    }

    async fn initialize(&mut self) -> Result<(), AuthenticationError> {
        self.auth_data().await?;
        Ok(())
    }

    async fn auth_data(&mut self) -> Result<Vec<u8>, AuthenticationError> {
        let bytes = tokio::fs::read(&self.0).await.map_err(|error| {
            AuthenticationError::Custom(format!("read Pulsar token file: {error}"))
        })?;
        // Match pulsar-client-go: trim spaces and line feeds without changing opaque token bytes.
        let non_padding = |byte: &u8| !matches!(*byte, b' ' | b'\n');
        let Some(first) = bytes.iter().position(non_padding) else {
            return Err(AuthenticationError::Custom(
                "empty Pulsar token file".into(),
            ));
        };
        let last = bytes.iter().rposition(non_padding).unwrap();
        Ok(bytes[first..=last].to_vec())
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Spec {
    ca: String,
    certificate: String,
    key: String,
    pub(super) authenticate: bool,
}

impl Spec {
    pub(super) fn from_config(config: &Value, use_auth_identity: bool) -> Result<Option<Self>> {
        let path =
            |key: &str| Ok::<String, anyhow::Error>(text(config, key)?.unwrap_or_default().into());
        let ca = path("tls_trust_certs_file_path")?;
        let (auth_certificate, auth_key) = if use_auth_identity {
            (
                path("auth_tls_certificate_path")?,
                path("auth_tls_private_key_path")?,
            )
        } else {
            (String::new(), String::new())
        };
        let mut certificate = path("tls_certificate_file")?;
        let mut key = path("tls_key_file_path")?;
        ensure!(
            auth_certificate.is_empty() == auth_key.is_empty(),
            "Pulsar TLS authentication requires both the certificate and key"
        );
        ensure!(
            certificate.is_empty() == key.is_empty(),
            "Pulsar TLS client identity requires both the certificate and key"
        );
        let authenticate = !auth_certificate.is_empty();
        if certificate.is_empty() {
            certificate = auth_certificate;
            key = auth_key;
        }
        if ca.is_empty() && certificate.is_empty() {
            return Ok(None);
        }
        let spec = Self {
            ca,
            certificate,
            key,
            authenticate,
        };
        spec.validate()?;
        Ok(Some(spec))
    }

    pub(super) fn validate(&self) -> Result<()> {
        ensure!(
            self.certificate.is_empty() == self.key.is_empty(),
            "Pulsar TLS client identity requires both the certificate and key"
        );
        ensure!(
            !self.authenticate || (!self.ca.is_empty() && !self.certificate.is_empty()),
            "Pulsar TLS authentication requires a trust certificate and a client identity"
        );
        Ok(())
    }

    pub(super) fn client_config(&self) -> Result<rustls::ClientConfig> {
        self.validate()?;
        let mut roots = rustls::RootCertStore::empty();
        if self.ca.is_empty() {
            for cert in rustls_native_certs::load_native_certs().certs {
                let _ = roots.add(cert);
            }
        } else {
            let pem = fs::read(&self.ca).context("read Pulsar TLS trust file")?;
            for cert in crate::tls::certificates(&pem) {
                roots
                    .add(cert)
                    .context("invalid Pulsar TLS trust certificate")?;
            }
        }
        ensure!(!roots.is_empty(), "no trust certificates for Pulsar TLS");
        Ok(rustls::ClientConfig::builder_with_provider(Arc::new(
            rustls::crypto::ring::default_provider(),
        ))
        .with_safe_default_protocol_versions()?
        .with_root_certificates(roots)
        .with_client_cert_resolver(
            crate::tls::client_identity(&self.certificate, &self.key)
                .context("load Pulsar TLS client identity")?,
        ))
    }
}

#[cfg(test)]
#[path = "security/tests.rs"]
mod tests;
