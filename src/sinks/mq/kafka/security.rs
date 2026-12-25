//! Sink-scoped Kafka TLS. Source/capture credentials are never consulted.
mod handshake_io;
use anyhow::{bail, ensure, Context, Result};
use rustls::{
    client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier},
    pki_types::{CertificateDer, ServerName, UnixTime},
    DigitallySignedStruct, SignatureScheme,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{fs, sync::Arc};
use tokio::io::{AsyncRead, AsyncWrite};

pub(crate) const KEYS: [&str; 5] = ["enable-tls", "ca", "cert", "key", "insecure-skip-verify"];
#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Spec {
    pub enabled: bool,
    pub ca: String,
    pub cert: String,
    pub key: String,
    pub insecure: bool,
}
fn boolean(value: &str) -> Result<bool> {
    match value {
        "1" | "t" | "T" | "TRUE" | "true" | "True" => Ok(true),
        "" | "0" | "f" | "F" | "FALSE" | "false" | "False" => Ok(false),
        _ => bail!("invalid Kafka TLS boolean {value}"),
    }
}
impl Spec {
    pub(crate) fn parse(uri: &str, configured: Option<&Value>) -> Result<Option<Self>> {
        let uri = crate::go_uri::Uri::parse(uri)?;
        let text = |key: &str| -> Result<Option<String>> {
            if let Some(value) = uri
                .query
                .get(key.as_bytes())
                .and_then(|values| values.first())
            {
                let value = std::str::from_utf8(value)?.to_owned();
                // Native mergo.WithOverride does not replace a configured
                // pointed-to value with a zero URI value, including false.
                let zero = if matches!(key, "enable-tls" | "insecure-skip-verify") {
                    !boolean(&value)?
                } else {
                    value.is_empty()
                };
                if !zero
                    || configured
                        .and_then(|v| v.get(key.replace('-', "_")))
                        .is_none_or(Value::is_null)
                {
                    return Ok(Some(value));
                }
            }
            let Some(value) = configured
                .and_then(|v| v.get(key.replace('-', "_")))
                .filter(|v| !v.is_null())
            else {
                return Ok(None);
            };
            Ok(Some(
                if matches!(key, "enable-tls" | "insecure-skip-verify") {
                    value
                        .as_bool()
                        .context("Kafka TLS config must be a boolean")?
                        .to_string()
                } else {
                    value
                        .as_str()
                        .context("Kafka TLS path must be a string")?
                        .to_owned()
                },
            ))
        };
        let ca = text("ca")?.unwrap_or_default();
        let cert = text("cert")?.unwrap_or_default();
        let key = text("key")?.unwrap_or_default();
        let enable = text("enable-tls")?.map(|v| boolean(&v)).transpose()?;
        let insecure = text("insecure-skip-verify")?
            .map(|v| boolean(&v))
            .transpose()?
            .unwrap_or(false);
        let supplied = [&ca, &cert, &key]
            .into_iter()
            .filter(|s| !s.is_empty())
            .count();
        ensure!(
            supplied == 0 || supplied == 3,
            "[CDC:ErrKafkaInvalidConfig]ca, cert and key files should all be supplied"
        );
        let enabled = enable.unwrap_or(supplied == 3);
        ensure!(enabled||supplied==0,"[CDC:ErrKafkaInvalidConfig]credential files are supplied, but 'enable-tls' is set to false");
        Ok(enabled.then_some(Self {
            enabled,
            ca,
            cert,
            key,
            insecure,
        }))
    }
    pub(crate) fn validate(&self) -> Result<()> {
        let supplied = [&self.ca, &self.cert, &self.key]
            .into_iter()
            .filter(|s| !s.is_empty())
            .count();
        ensure!(
            self.enabled && (supplied == 0 || supplied == 3),
            "invalid persisted Kafka TLS configuration"
        );
        Ok(())
    }
    fn client_config(&self) -> Result<rustls::ClientConfig> {
        self.validate()?;
        let provider = Arc::new(rustls::crypto::ring::default_provider());
        let mut roots = rustls::RootCertStore::empty();
        if !self.ca.is_empty() {
            for cert in crate::tls::certificates(&fs::read(&self.ca).context("read Kafka TLS CA")?)
            {
                let _ = roots.add(cert);
            }
            ensure!(
                !roots.is_empty(),
                "failed to append Kafka TLS CA certificates"
            );
        } else if !self.insecure {
            for cert in rustls_native_certs::load_native_certs().certs {
                let _ = roots.add(cert);
            }
            ensure!(!roots.is_empty(), "no system trust roots for Kafka TLS");
        }
        let builder = rustls::ClientConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()?;
        let builder = if self.insecure {
            builder
                .dangerous()
                .with_custom_certificate_verifier(Arc::new(ExplicitInsecure))
        } else {
            builder.with_root_certificates(roots)
        };
        let mut config =
            builder.with_client_cert_resolver(crate::tls::client_identity(&self.cert, &self.key)?);
        config.resumption = rustls::client::Resumption::disabled();
        Ok(config)
    }
}
#[derive(Debug)]
struct ExplicitInsecure;
impl ServerCertVerifier for ExplicitInsecure {
    fn verify_server_cert(
        &self,
        _: &CertificateDer<'_>,
        _: &[CertificateDer<'_>],
        _: &ServerName<'_>,
        _: &[u8],
        _: UnixTime,
    ) -> std::result::Result<ServerCertVerified, rustls::Error> {
        Ok(ServerCertVerified::assertion())
    }
    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        signature: &DigitallySignedStruct,
    ) -> std::result::Result<HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls12_signature(
            message,
            cert,
            signature,
            &rustls::crypto::ring::default_provider().signature_verification_algorithms,
        )
    }
    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        signature: &DigitallySignedStruct,
    ) -> std::result::Result<HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls13_signature(
            message,
            cert,
            signature,
            &rustls::crypto::ring::default_provider().signature_verification_algorithms,
        )
    }
    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        rustls::crypto::ring::default_provider()
            .signature_verification_algorithms
            .supported_schemes()
    }
}
pub(crate) trait Stream: AsyncRead + AsyncWrite + Unpin + Send {}
impl<T: AsyncRead + AsyncWrite + Unpin + Send> Stream for T {}
pub(crate) type Connection = Box<dyn Stream>;
#[derive(Clone, Default)]
pub(crate) struct Transport(Option<Arc<rustls::ClientConfig>>);
impl Transport {
    pub(crate) fn new(spec: Option<&Spec>) -> Result<Self> {
        Ok(Self(
            spec.map(Spec::client_config).transpose()?.map(Arc::new),
        ))
    }
    /// Sarama limits TCP establishment with DialTimeout. Its lazy TLS first
    /// write arms independent read/write socket deadlines, not the dial clock.
    pub(crate) async fn connect_native(
        &self,
        address: &str,
        timeouts: crate::kafka::timeouts::Spec,
    ) -> Result<(Connection, Option<tokio::time::Instant>)> {
        let stream = tokio::time::timeout(timeouts.dial(), tokio::net::TcpStream::connect(address))
            .await
            .map_err(|_| {
                std::io::Error::new(
                    std::io::ErrorKind::TimedOut,
                    "Kafka TCP dial deadline elapsed",
                )
            })??;
        stream.set_nodelay(true)?;
        let Some(config) = &self.0 else {
            return Ok((Box::new(stream), None));
        };
        let (host, _) = address
            .rsplit_once(':')
            .context("missing Kafka broker port")?;
        let name = ServerName::try_from(
            host.trim_start_matches('[')
                .trim_end_matches(']')
                .to_owned(),
        )?;
        let started = tokio::time::Instant::now();
        let write_deadline = started + timeouts.write();
        let stream =
            handshake_io::HandshakeIo::new(stream, started + timeouts.read(), write_deadline);
        let mut stream = tokio_rustls::TlsConnector::from(config.clone())
            .connect(name, stream)
            .await?;
        stream.get_mut().0.disarm();
        // The first application write shares the original TLS write deadline.
        Ok((Box::new(stream), Some(write_deadline)))
    }
    pub(crate) async fn connect(&self, address: &str) -> Result<Connection> {
        let stream = tokio::net::TcpStream::connect(address).await?;
        stream.set_nodelay(true)?;
        match &self.0 {
            None => Ok(Box::new(stream)),
            Some(config) => {
                let (host, _) = address
                    .rsplit_once(':')
                    .context("missing Kafka broker port")?;
                let name = ServerName::try_from(
                    host.trim_start_matches('[')
                        .trim_end_matches(']')
                        .to_owned(),
                )?;
                Ok(Box::new(
                    tokio_rustls::TlsConnector::from(config.clone())
                        .connect(name, stream)
                        .await?,
                ))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn native_tls_option_merge_and_validation() {
        let fixture: Value = serde_json::from_str(include_str!(
            "../../../../tests/fixtures/kafka-tls-native.json"
        ))
        .unwrap();
        let cases = fixture["cases"].as_array().unwrap();
        assert_eq!(cases.len(), 1644);
        for case in cases {
            let result = Spec::parse(case["uri"].as_str().unwrap(), Some(&case["config"]));
            assert_eq!(result.is_ok(), case["ok"].as_bool().unwrap(), "{case}");
            if let Ok(value) = result {
                assert_eq!(
                    serde_json::to_value(value.unwrap_or_default()).unwrap(),
                    case["value"],
                    "{case}"
                );
            }
        }
    }
}

#[cfg(test)]
mod original_options_test {
    use super::*;
    use serde_json::json;

    #[test]
    fn original_apply_tls_assertions_match_pinned_go() {
        let fixture: Value = serde_json::from_str(include_str!(
            "../../../../tests/fixtures/original-kafka-tls-options-native.json"
        ))
        .unwrap();
        let rows = fixture["rows"].as_array().unwrap();
        assert_eq!(rows.len(), 5);
        for row in rows {
            let uri = row["uri"].as_str().unwrap();
            assert!(crate::go_uri::Uri::parse(uri).is_ok());
            let result = Spec::parse(uri, None);
            let error = result
                .as_ref()
                .err()
                .map(ToString::to_string)
                .unwrap_or_default();
            assert_eq!(
                result.is_ok(),
                row["error_nil"].as_bool().unwrap(),
                "{row}: {error}"
            );
            assert_eq!(error, row["error"], "{row}");
            let enabled = result
                .as_ref()
                .ok()
                .and_then(Option::as_ref)
                .is_some_and(|tls| tls.enabled);
            assert_eq!(json!(enabled), row["enabled"], "{row}");
            if let Ok(tls) = result {
                let tls = tls.unwrap_or_default();
                assert_eq!(json!(tls.insecure), row["insecure"], "{row}");
                assert_eq!(json!(tls.ca), row["ca"], "{row}");
                assert_eq!(json!(tls.cert), row["cert"], "{row}");
                assert_eq!(json!(tls.key), row["key"], "{row}");
            }
            println!(
                "ORIGINAL_KAFKA_TLS_OPTIONS {}",
                json!({"index":row["index"],"uri":uri,"error":error,"enabled":enabled})
            );
        }
    }
}
