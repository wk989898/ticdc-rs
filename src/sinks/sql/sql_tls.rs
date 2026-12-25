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
    fn merged(raw: &crate::compat::uri::Uri, replica: &Value) -> Result<Self> {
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
        Self::merged(&crate::compat::uri::Uri::parse(uri)?, &Value::Null)
    }

    fn policy(&self) -> Result<Arc<Policy>> {
        let data = fs::read(&self.ca).context("read SQL sink TLS CA")?;
        let mut roots = rustls::RootCertStore::empty();
        // Load every usable certificate in the PEM bundle.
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
    raw: &crate::compat::uri::Uri,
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
        // matching the client certificate failure before MySQL authentication.
        match self.error.lock().unwrap().take() {
            Some(error) => Err(sqlx::Error::Tls(error.into())),
            None => Ok(()),
        }
    }
}

#[cfg(test)]
mod mysql_tests {
    use serde_json::{json, Value};
    use sqlx::{ConnectOptions, Connection, Row};

    #[tokio::test]
    #[ignore = "requires an owned MySQL TLS server, reference observations and a TLS fixture controller"]
    async fn real_mysql_tls_matches_native_configuration_and_identity_rotation() {
        let plan: Value =
            serde_json::from_slice(&std::fs::read(std::env::var("SQL_TLS_PLAN").unwrap()).unwrap())
                .unwrap();
        let expected: Value = serde_json::from_slice(
            &std::fs::read(std::env::var("SQL_TLS_NATIVE").unwrap()).unwrap(),
        )
        .unwrap();
        let proof = std::path::PathBuf::from(std::env::var("SQL_TLS_PROOF").unwrap());
        let client = reqwest::Client::builder()
            .timeout(std::time::Duration::from_secs(10))
            .build()
            .unwrap();
        let mut rows = Vec::new();
        let mut retained = None;
        assert_eq!(
            plan["cases"].as_array().unwrap().len(),
            expected["results"].as_array().unwrap().len()
        );
        for (case, native) in plan["cases"]
            .as_array()
            .unwrap()
            .iter()
            .zip(expected["results"].as_array().unwrap())
        {
            assert_eq!(case["name"], native["name"]);
            client
                .post(plan["control"].as_str().unwrap())
                .json(&json!({"server":case["server"],"identity":case["identity"]}))
                .send()
                .await
                .unwrap()
                .error_for_status()
                .unwrap();
            let uri = case["uri"].as_str().unwrap();
            let retained_case = case["retain_options"].as_bool().unwrap_or(false);
            let source_case = case["source_options"].as_bool().unwrap_or(false);
            let mut result = async {
                let projected = crate::sql_sink::connection_uri(uri)?;
                if retained_case {
                    if retained.is_none() {
                        let raw = crate::sql_sink::driver_uri(&projected)?;
                        let options = crate::sql_tls::options(&projected, raw.parse()?)?;
                        retained = Some(options);
                    }
                    return Ok::<_, anyhow::Error>(retained.as_ref().unwrap().connect().await?);
                }
                if source_case {
                    let parsed = crate::compat::uri::Uri::parse(uri)?;
                    let tls = crate::tls::Transport::new(
                        crate::tls::Spec {
                            ca: std::str::from_utf8(parsed.get("ssl-ca"))?.into(),
                            cert: String::new(),
                            key: String::new(),
                            ..Default::default()
                        },
                        false,
                    )?;
                    return Ok(tls
                        .sql_options(&crate::sql_sink::driver_uri(&projected)?)?
                        .connect()
                        .await?);
                }
                Ok(crate::sql_sink::connect(&projected).await?)
            }
            .await;
            let mut record =
                json!({"name":case["name"],"ok":result.is_ok(),"native_ok":native["ok"]});
            assert_eq!(
                result.is_ok(),
                native["ok"].as_bool().unwrap(),
                "{}: {:?}",
                case["name"],
                result.as_ref().err()
            );
            if let Ok(conn) = &mut result {
                let cipher = sqlx::query("SHOW SESSION STATUS LIKE 'Ssl_cipher'")
                    .fetch_one(&mut *conn)
                    .await
                    .unwrap()
                    .get::<String, _>(1);
                let version = sqlx::query("SHOW SESSION STATUS LIKE 'Ssl_version'")
                    .fetch_one(&mut *conn)
                    .await
                    .unwrap()
                    .get::<String, _>(1);
                record["cipher"] = json!(cipher);
                record["version"] = json!(version);
                assert_eq!(
                    cipher.is_empty(),
                    native["cipher"].as_str().unwrap().is_empty(),
                    "{}",
                    case["name"]
                );
                if !cipher.is_empty() {
                    assert!(matches!(version.as_str(), "TLSv1.2" | "TLSv1.3"));
                }
                if case["dml"].as_bool().unwrap_or(false) {
                    for query in [
                        "CREATE DATABASE mysql_tls_rust",
                        "CREATE TABLE mysql_tls_rust.probe(id BIGINT PRIMARY KEY,v VARCHAR(100))",
                        "INSERT INTO mysql_tls_rust.probe VALUES (1,'encrypted')",
                        "UPDATE mysql_tls_rust.probe SET v='committed' WHERE id=1",
                    ] {
                        sqlx::query(query).execute(&mut *conn).await.unwrap();
                    }
                    let value: String =
                        sqlx::query_scalar("SELECT v FROM mysql_tls_rust.probe WHERE id=1")
                            .fetch_one(&mut *conn)
                            .await
                            .unwrap();
                    assert_eq!(value, "committed");
                    assert_eq!(native["dml_verified"], true);
                    record["dml_verified"] = json!(true);
                }
            }
            if let Err(error) = &result {
                let message = format!("{error:#}");
                if case["tls_error"].as_bool().unwrap_or(false) {
                    assert!(
                        message.to_lowercase().contains("certificate"),
                        "{}: {message}",
                        case["name"]
                    );
                }
                if let Some(number) = native["mysql_error"].as_u64() {
                    let error = error
                        .downcast_ref::<sqlx::Error>()
                        .and_then(sqlx::Error::as_database_error)
                        .and_then(|e| e.try_downcast_ref::<sqlx::mysql::MySqlDatabaseError>())
                        .unwrap();
                    assert_eq!(u64::from(error.number()), number);
                    record["mysql_error"] = json!(error.number());
                }
                record["error"] = json!(message);
            }
            rows.push(record);
            std::fs::write(
                &proof,
                serde_json::to_vec_pretty(&json!({"completed":false,"cases":rows})).unwrap(),
            )
            .unwrap();

            if let Ok(conn) = result {
                conn.close().await.unwrap();
            }
        }
        std::fs::write(&proof, serde_json::to_vec_pretty(&json!({"completed":true,"cases":rows,"real_mysql":true,"native_go_reference":true})).unwrap()).unwrap();
    }
}
