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
mod tests {
    use super::*;
    use serde_json::json;
    use std::time::Duration;

    struct TokenDirectory(PathBuf);

    impl Drop for TokenDirectory {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    #[test]
    #[ignore = "requires the native Pulsar mTLS fixture's generated certificates"]
    fn legacy_pulsar_client_certificate_requires_matching_key() -> Result<()> {
        use x509_cert::der::Decode;

        let directory = PathBuf::from(std::env::var("PULSAR_LEGACY_TLS_FIXTURE")?);
        let path = |name| directory.join(name).to_string_lossy().into_owned();
        let certificate = path("broker_client.cert.pem");
        let client_key = path("broker_client.key-pk8.pem");
        let different_key = path("server.key-pk8.pem");
        let [leaf]: [rustls::pki_types::CertificateDer<'static>; 1] =
            crate::tls::certificates(&fs::read(&certificate)?)
                .try_into()
                .unwrap();
        assert_eq!(
            x509_cert::Certificate::from_der(leaf.as_ref())?
                .tbs_certificate
                .version,
            x509_cert::Version::V1
        );
        let loaded = crate::tls::load_client_identity(&certificate, &client_key)?;
        assert_eq!(loaded.end_entity_cert()?, &leaf);
        let error = crate::tls::load_client_identity(&certificate, &different_key).unwrap_err();
        assert!(error
            .to_string()
            .contains("TLS private key does not match client certificate"));
        Ok(())
    }

    #[tokio::test]
    async fn native_pulsar_token_and_basic_auth_follow_configured_priority() -> Result<()> {
        let uri = "pulsar://localhost/events?protocol=canal-json";
        let cases = [
            (
                "authentication-token='inline-fixture-token'\ntoken-from-file=''\n\
                 basic-user-name='unused'\nbasic-password=''\nauth-tls-certificate-path='/unused'",
                "token",
                b"inline-fixture-token".as_slice(),
            ),
            (
                "basic-user-name='fixture-user'\nbasic-password='basic-fixture-password'",
                "basic",
                b"fixture-user:basic-fixture-password".as_slice(),
            ),
        ];
        for (settings, method, expected) in cases {
            let toml = format!("[sink.pulsar-config]\n{settings}\n");
            let replica = crate::native_toml::replica(&toml)?;
            let prepared = crate::replica_validation::prepare(
                &json!({"sink_uri":uri,"replica_config":replica}),
                |_| async { Ok(()) },
            )
            .await?;
            crate::native_create::runtime_guard(&prepared.replica, uri).await?;
            let crate::mq::Spec::Pulsar(spec) = crate::mq::Spec::native(uri, &prepared.replica)?
            else {
                unreachable!()
            };
            let persisted = serde_json::to_value(spec)?;
            let reopened: crate::pulsar::Spec = serde_json::from_value(persisted)?;
            let mut auth = reopened.authentication(Duration::from_secs(2))?.unwrap();
            assert_eq!(auth.auth_method_name(), method);
            auth.initialize().await?;
            assert_eq!(auth.auth_data().await?, expected);
            let trace = format!("{reopened:?}");
            assert!(!trace.contains("inline-fixture-token"));
            assert!(!trace.contains("basic-fixture-password"));
        }
        Ok(())
    }

    #[tokio::test]
    async fn native_pulsar_token_file_reloads_credentials_for_challenges() -> Result<()> {
        let directory = TokenDirectory(
            std::env::temp_dir().join(format!("pulsar-token-{}", uuid::Uuid::new_v4())),
        );
        fs::create_dir(&directory.0)?;
        let token = directory.0.join("pulsar.jwt");
        fs::write(&token, b" \ninitial-fixture-token\n ")?;
        let toml = format!(
            "[sink.pulsar-config]\n\
             token-from-file='{}'\n\
             [sink.pulsar-config.oauth2]\n\
             oauth2-issuer-url='http://localhost:9931'\n\
             oauth2-audience='unused'\n\
             oauth2-client-id='unused'\n\
             oauth2-private-key='/unused/credentials.json'\n",
            token.display()
        );
        let uri = "pulsar://localhost/events?protocol=canal-json";
        let replica = crate::native_toml::replica(&toml)?;
        let prepared = crate::replica_validation::prepare(
            &json!({"sink_uri":uri,"replica_config":replica}),
            |_| async { Ok(()) },
        )
        .await?;
        crate::native_create::runtime_guard(&prepared.replica, uri).await?;
        let crate::mq::Spec::Pulsar(spec) = crate::mq::Spec::native(uri, &prepared.replica)? else {
            unreachable!()
        };
        let binding = serde_json::to_value(spec)?;
        assert_eq!(binding["token_file"].as_str(), token.to_str());
        assert!(!binding.to_string().contains("initial-fixture-token"));
        let spec: crate::pulsar::Spec = serde_json::from_value(binding)?;
        let mut auth = spec.authentication(Duration::from_secs(2))?.unwrap();
        assert_eq!(auth.auth_method_name(), "token");
        auth.initialize().await?;
        assert_eq!(auth.auth_data().await?, b"initial-fixture-token");

        let next = directory.0.join("rotated.jwt");
        fs::write(&next, b"\nrotated-fixture-token ")?;
        fs::rename(next, &token)?;
        assert_eq!(auth.auth_data().await?, b"rotated-fixture-token");
        fs::write(&token, b" \n")?;
        assert!(matches!(
            auth.auth_data().await,
            Err(AuthenticationError::Custom(_))
        ));
        let legacy = crate::pulsar::Spec::parse(uri, vec![])?;
        assert!(serde_json::to_value(legacy)?.get("token_file").is_none());
        Ok(())
    }
}
