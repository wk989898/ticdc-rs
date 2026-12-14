//! Native MySQL sink TLS: explicit CA roots and request-time client identity.
use anyhow::{ensure, Context, Result};
use rustls::{client::ResolvesClientCert, sign::CertifiedKey, SignatureScheme};
use serde_json::Value;
use sqlx::mysql::{MySqlConnectOptions, MySqlRustlsPolicy, MySqlRustlsSession};
use std::{
    fs,
    sync::{Arc, Mutex},
};

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct Spec {
    pub ca: String,
    pub cert: String,
    pub key: String,
}

impl Spec {
    fn merged(raw: &crate::go_uri::Uri, replica: &Value) -> Result<Self> {
        let field = |name: &str, json: &str| -> Result<String> {
            let value = raw.get(name);
            if value.is_empty() {
                Ok(replica["sink"]["mysql_config"][json]
                    .as_str()
                    .unwrap_or_default()
                    .into())
            } else {
                Ok(std::str::from_utf8(value)?.into())
            }
        };
        Ok(Self {
            ca: field("ssl-ca", "ssl_ca")?,
            cert: field("ssl-cert", "ssl_cert")?,
            key: field("ssl-key", "ssl_key")?,
        })
    }

    fn projected(uri: &str) -> Result<Self> {
        Self::merged(&crate::go_uri::Uri::parse(uri)?, &Value::Null)
    }

    fn policy(&self) -> Result<Arc<Policy>> {
        let data = fs::read(&self.ca).context("read SQL sink TLS CA")?;
        let mut roots = rustls::RootCertStore::empty();
        // Go AppendCertsFromPEM accepts the usable certificates in a bundle.
        for cert in crate::tls::certificates(&data) {
            let _ = roots.add(cert);
        }
        ensure!(
            !roots.is_empty(),
            "failed to append SQL sink CA certificates"
        );
        Ok(Arc::new(Policy {
            roots: Arc::new(roots),
            cert: self.cert.clone(),
            key: self.key.clone(),
        }))
    }
}

pub(crate) fn project(
    url: &mut reqwest::Url,
    raw: &crate::go_uri::Uri,
    replica: &Value,
) -> Result<()> {
    let spec = Spec::merged(raw, replica)?;
    // Native admission loads the CA. Client key pairs are loaded only if a
    // server requests a client certificate during a physical TLS handshake.
    if !spec.ca.is_empty() {
        spec.policy()?;
    }
    let pairs = url
        .query_pairs()
        .filter(|(k, _)| !matches!(k.as_ref(), "ssl-ca" | "ssl-cert" | "ssl-key" | "ssl-mode"))
        .map(|(k, v)| (k.into_owned(), v.into_owned()))
        .collect::<Vec<_>>();
    url.set_query(None);
    url.query_pairs_mut().extend_pairs(pairs);
    if spec.ca.is_empty() {
        url.query_pairs_mut().append_pair("ssl-mode", "disabled");
    } else {
        url.query_pairs_mut()
            .append_pair("ssl-mode", "verify_identity")
            .append_pair("ssl-ca", &spec.ca);
        for (name, value) in [("ssl-cert", spec.cert), ("ssl-key", spec.key)] {
            if !value.is_empty() {
                url.query_pairs_mut().append_pair(name, &value);
            }
        }
    }
    Ok(())
}

pub(crate) fn options(uri: &str, options: MySqlConnectOptions) -> Result<MySqlConnectOptions> {
    let spec = Spec::projected(uri)?;
    if spec.ca.is_empty() {
        return Ok(options);
    }
    Ok(options.ssl_rustls_policy(spec.policy()?))
}

pub(crate) fn with_roots(
    roots: Arc<rustls::RootCertStore>,
    cert: &str,
    key: &str,
) -> Arc<dyn MySqlRustlsPolicy> {
    Arc::new(Policy {
        roots,
        cert: cert.into(),
        key: key.into(),
    })
}

#[derive(Debug)]
struct Policy {
    roots: Arc<rustls::RootCertStore>,
    cert: String,
    key: String,
}

#[derive(Debug)]
struct Identity {
    cert: String,
    key: String,
    error: Arc<Mutex<Option<String>>>,
}

impl ResolvesClientCert for Identity {
    fn resolve(&self, _: &[&[u8]], _: &[SignatureScheme]) -> Option<Arc<CertifiedKey>> {
        if !self.has_certs() {
            return None;
        }
        match crate::tls::load_client_identity(&self.cert, &self.key) {
            Ok(key) => Some(key),
            Err(error) => {
                *self.error.lock().unwrap() = Some(format!("SQL TLS client identity: {error:#}"));
                None
            }
        }
    }
    fn has_certs(&self) -> bool {
        !self.cert.is_empty() && !self.key.is_empty()
    }
}

struct Session {
    config: Arc<rustls::ClientConfig>,
    error: Arc<Mutex<Option<String>>>,
}

impl MySqlRustlsPolicy for Policy {
    fn prepare(&self) -> sqlx::Result<Box<dyn MySqlRustlsSession>> {
        let error = Arc::new(Mutex::new(None));
        let mut config = rustls::ClientConfig::builder_with_provider(Arc::new(
            rustls::crypto::ring::default_provider(),
        ))
        .with_safe_default_protocol_versions()
        .map_err(|e| sqlx::Error::Tls(e.into()))?
        .with_root_certificates(self.roots.clone())
        .with_client_cert_resolver(Arc::new(Identity {
            cert: self.cert.clone(),
            key: self.key.clone(),
            error: error.clone(),
        }));
        config.resumption = rustls::client::Resumption::disabled();
        config.alpn_protocols = vec![b"h2".to_vec(), b"http/1.1".to_vec()];
        Ok(Box::new(Session {
            config: Arc::new(config),
            error,
        }))
    }
}

impl MySqlRustlsSession for Session {
    fn config(&self) -> Arc<rustls::ClientConfig> {
        self.config.clone()
    }
    fn check(&self) -> sqlx::Result<()> {
        // Rustls represents an unavailable identity as None. Reject its
        // recorded load failure even when the server permits anonymous TLS,
        // matching Go GetClientCertificate's error result before MySQL auth.
        match self.error.lock().unwrap().take() {
            Some(error) => Err(sqlx::Error::Tls(error.into())),
            None => Ok(()),
        }
    }
}

#[cfg(test)]
#[path = "sql_tls/mysql_tests.rs"]
mod mysql_tests;
