//! Scoped TLS credentials for source and capture transports. Sink connections
//! retain their own credentials and certificate policy.
use crate::compat::collections::BTreeMap;
use anyhow::{bail, ensure, Context, Result};
use rustls::{
    client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier},
    pki_types::{CertificateDer, ServerName, UnixTime},
    server::danger::{ClientCertVerified, ClientCertVerifier},
    DigitallySignedStruct, DistinguishedName, SignatureScheme,
};
use std::{fs, io::Cursor, sync::Arc, time::Duration};
use tonic::transport::{Channel, Endpoint, Uri};
use x509_cert::der::{self, Decode, Encode, Tagged};

pub(crate) trait GrpcIo:
    tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send
{
}
impl<T: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send> GrpcIo for T {}
pub(crate) type GrpcStream = hyper_util::rt::TokioIo<Box<dyn GrpcIo>>;

pub(crate) mod proxy;
mod server;
pub(crate) use server::serve;

#[derive(Clone, Default, Debug)]
pub(crate) struct Spec {
    pub ca: String,
    pub cert: String,
    pub key: String,
    pub allowed: Vec<String>,
    pub mtls: bool,
}
impl Spec {
    pub fn enabled(&self) -> bool {
        !self.ca.is_empty() && !self.cert.is_empty() && !self.key.is_empty()
    }
    pub fn cli(options: &mut BTreeMap<String, String>) -> Self {
        Self {
            ca: options
                .remove("--ca")
                .unwrap_or_else(|| std::env::var("TICDC_RS_CA_PATH").unwrap_or_default()),
            cert: options
                .remove("--cert")
                .unwrap_or_else(|| std::env::var("TICDC_RS_CERT_PATH").unwrap_or_default()),
            key: options
                .remove("--key")
                .unwrap_or_else(|| std::env::var("TICDC_RS_KEY_PATH").unwrap_or_default()),
            ..Default::default()
        }
    }
}
pub(crate) fn certificates(pem: &[u8]) -> Vec<CertificateDer<'static>> {
    rustls_pemfile::certs(&mut Cursor::new(pem))
        .filter_map(std::result::Result::ok)
        .collect()
}
pub(crate) fn common_name(der: &[u8]) -> Result<String> {
    let cert = x509_cert::Certificate::from_der(der).context("invalid X509 certificate")?;
    let mut name = String::new();
    for rdn in cert.tbs_certificate.subject.0 {
        for attribute in rdn.0.iter() {
            if attribute.oid != der::asn1::ObjectIdentifier::new_unwrap("2.5.4.3") {
                continue;
            }
            let raw = attribute.value.value();
            name = match attribute.value.tag() {
                der::Tag::Utf8String
                | der::Tag::PrintableString
                | der::Tag::Ia5String
                | der::Tag::NumericString => std::str::from_utf8(raw)?.to_owned(),
                der::Tag::TeletexString => raw.iter().map(|b| char::from(*b)).collect(),
                der::Tag::BmpString => {
                    ensure!(raw.len() % 2 == 0, "invalid BMP common name");
                    String::from_utf16(
                        &raw.chunks_exact(2)
                            .map(|c| u16::from_be_bytes([c[0], c[1]]))
                            .collect::<Vec<_>>(),
                    )?
                }
                _ => bail!("unsupported X509 common-name string type"),
            };
        }
    }
    Ok(name)
}
fn provider() -> Arc<rustls::crypto::CryptoProvider> {
    Arc::new(rustls::crypto::ring::default_provider())
}

#[derive(Debug)]
struct Identity {
    cert: String,
    key: String,
}
impl Identity {
    fn load(&self, client: bool) -> Result<Arc<rustls::sign::CertifiedKey>> {
        let certs = certificates(&fs::read(&self.cert).context("read TLS identity certificate")?);
        ensure!(!certs.is_empty(), "TLS identity has no certificate");
        let key = rustls_pemfile::private_key(&mut Cursor::new(
            fs::read(&self.key).context("read TLS private key")?,
        ))?
        .context("TLS identity has no private key")?;
        let key = provider().key_provider.load_private_key(key)?;
        let identity = rustls::sign::CertifiedKey::new(certs, key);
        match identity.keys_match() {
            Ok(()) | Err(rustls::Error::InconsistentKeys(rustls::InconsistentKeys::Unknown)) => {}
            Err(rustls::Error::InvalidCertificate(rustls::CertificateError::Other(ref error)))
                if client
                    && matches!(
                        error.0.downcast_ref::<webpki::Error>(),
                        Some(webpki::Error::UnsupportedCertVersion)
                    ) =>
            {
                // A local client identity can carry a v1 or v2 certificate. The
                // peer still verifies its chain and the handshake signature.
                let leaf = x509_cert::Certificate::from_der(identity.end_entity_cert()?.as_ref())?;
                ensure!(
                    matches!(
                        leaf.tbs_certificate.version,
                        x509_cert::Version::V1 | x509_cert::Version::V2
                    ),
                    "invalid legacy TLS client certificate version"
                );
                let public = identity
                    .key
                    .public_key()
                    .context("TLS key has no public key")?;
                ensure!(
                    leaf.tbs_certificate
                        .subject_public_key_info
                        .to_der()?
                        .as_slice()
                        == public.as_ref(),
                    "TLS private key does not match client certificate"
                );
            }
            Err(error) => return Err(error.into()),
        }
        Ok(Arc::new(identity))
    }
}
impl rustls::client::ResolvesClientCert for Identity {
    fn resolve(
        &self,
        _: &[&[u8]],
        _: &[SignatureScheme],
    ) -> Option<Arc<rustls::sign::CertifiedKey>> {
        match self.load(true) {
            Ok(key) => Some(key),
            Err(error) => {
                log::warn!("TLS client identity unavailable: {error}");
                None
            }
        }
    }
    fn has_certs(&self) -> bool {
        !self.cert.is_empty() && !self.key.is_empty()
    }
}
impl rustls::server::ResolvesServerCert for Identity {
    fn resolve(
        &self,
        _: rustls::server::ClientHello<'_>,
    ) -> Option<Arc<rustls::sign::CertifiedKey>> {
        match self.load(false) {
            Ok(key) => Some(key),
            Err(error) => {
                log::warn!("TLS server identity unavailable: {error}");
                None
            }
        }
    }
}

pub(crate) fn load_client_identity(
    cert: &str,
    key: &str,
) -> Result<Arc<rustls::sign::CertifiedKey>> {
    Identity {
        cert: cert.into(),
        key: key.into(),
    }
    .load(true)
}

pub(crate) fn client_identity(
    cert: &str,
    key: &str,
) -> Result<Arc<dyn rustls::client::ResolvesClientCert>> {
    let identity = Arc::new(Identity {
        cert: cert.into(),
        key: key.into(),
    });
    if !cert.is_empty() && !key.is_empty() {
        identity.load(true)?;
    }
    Ok(identity)
}

#[derive(Debug)]
struct Names {
    allowed: Vec<String>,
    roots: Arc<rustls::RootCertStore>,
    root_names: BTreeMap<(Vec<u8>, Vec<u8>), String>,
}
impl Names {
    fn verify(
        &self,
        leaf: &CertificateDer<'_>,
        intermediates: &[CertificateDer<'_>],
        now: UnixTime,
        client: bool,
    ) -> std::result::Result<(), rustls::Error> {
        if self.allowed.is_empty() {
            return Ok(());
        }
        let cert = webpki::EndEntityCert::try_from(leaf).map_err(|_| {
            rustls::Error::InvalidCertificate(rustls::CertificateError::BadEncoding)
        })?;
        let check = |path: &webpki::VerifiedPath<'_>| {
            let mut names = vec![common_name(path.end_entity().der().as_ref()).ok()];
            names.extend(
                path.intermediate_certificates()
                    .map(|c| common_name(c.der().as_ref()).ok()),
            );
            let anchor = path.anchor();
            names.push(
                self.root_names
                    .get(&(
                        anchor.subject.as_ref().to_vec(),
                        anchor.subject_public_key_info.as_ref().to_vec(),
                    ))
                    .cloned(),
            );
            if names.iter().flatten().any(|cn| self.allowed.contains(cn)) {
                Ok(())
            } else {
                Err(webpki::Error::UnknownIssuer)
            }
        };
        cert.verify_for_usage(
            provider().signature_verification_algorithms.all,
            &self.roots.roots,
            intermediates,
            now,
            if client {
                webpki::KeyUsage::client_auth()
            } else {
                webpki::KeyUsage::server_auth()
            },
            None,
            Some(&check),
        )
        .map_err(|_| rustls::Error::General("certificate common name is not allowed".into()))?;
        Ok(())
    }
}
#[derive(Debug)]
struct ClientVerifier {
    inner: Arc<dyn ClientCertVerifier>,
    names: Arc<Names>,
}
impl ClientCertVerifier for ClientVerifier {
    fn root_hint_subjects(&self) -> &[DistinguishedName] {
        self.inner.root_hint_subjects()
    }
    fn verify_client_cert(
        &self,
        leaf: &CertificateDer<'_>,
        intermediates: &[CertificateDer<'_>],
        now: UnixTime,
    ) -> std::result::Result<ClientCertVerified, rustls::Error> {
        let verified = self.inner.verify_client_cert(leaf, intermediates, now)?;
        self.names.verify(leaf, intermediates, now, true)?;
        Ok(verified)
    }
    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        signature: &DigitallySignedStruct,
    ) -> std::result::Result<HandshakeSignatureValid, rustls::Error> {
        self.inner.verify_tls12_signature(message, cert, signature)
    }
    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        signature: &DigitallySignedStruct,
    ) -> std::result::Result<HandshakeSignatureValid, rustls::Error> {
        self.inner.verify_tls13_signature(message, cert, signature)
    }
    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.inner.supported_verify_schemes()
    }
}
#[derive(Debug)]
struct ServerVerifier {
    inner: Arc<dyn ServerCertVerifier>,
    names: Arc<Names>,
}
impl ServerCertVerifier for ServerVerifier {
    fn verify_server_cert(
        &self,
        leaf: &CertificateDer<'_>,
        intermediates: &[CertificateDer<'_>],
        name: &ServerName<'_>,
        ocsp: &[u8],
        now: UnixTime,
    ) -> std::result::Result<ServerCertVerified, rustls::Error> {
        let verified = self
            .inner
            .verify_server_cert(leaf, intermediates, name, ocsp, now)?;
        self.names.verify(leaf, intermediates, now, false)?;
        Ok(verified)
    }
    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        signature: &DigitallySignedStruct,
    ) -> std::result::Result<HandshakeSignatureValid, rustls::Error> {
        self.inner.verify_tls12_signature(message, cert, signature)
    }
    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        signature: &DigitallySignedStruct,
    ) -> std::result::Result<HandshakeSignatureValid, rustls::Error> {
        self.inner.verify_tls13_signature(message, cert, signature)
    }
    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.inner.supported_verify_schemes()
    }
}

#[derive(Clone, Default)]
pub(crate) struct Transport(Option<Arc<Material>>);
struct Material {
    spec: Spec,
    names: Arc<Names>,
    client: rustls::ClientConfig,
    grpc: Arc<rustls::ClientConfig>,
    identity: Arc<Identity>,
}
impl Transport {
    pub fn new(mut spec: Spec, server: bool) -> Result<Self> {
        if spec.ca.is_empty() {
            return Ok(Self::default());
        }
        let ca = fs::read(&spec.ca).context("read TLS CA")?;
        let mut roots = rustls::RootCertStore::empty();
        let mut root_names = BTreeMap::new();
        for cert in certificates(&ca) {
            if roots.add(cert.clone()).is_err() {
                continue;
            }
            let anchor = roots.roots.last().unwrap();
            root_names.insert(
                (
                    anchor.subject.as_ref().to_vec(),
                    anchor.subject_public_key_info.as_ref().to_vec(),
                ),
                common_name(cert.as_ref())?,
            );
        }
        ensure!(!roots.is_empty(), "failed to append CA certificates");
        let identity = Arc::new(Identity {
            cert: spec.cert.clone(),
            key: spec.key.clone(),
        });
        if !spec.cert.is_empty() && !spec.key.is_empty() {
            identity.load(false)?;
        }
        if server && !spec.allowed.is_empty() && !spec.cert.is_empty() {
            let leaf = certificates(&fs::read(&spec.cert)?)
                .into_iter()
                .next()
                .context("missing server certificate")?;
            let own = common_name(leaf.as_ref())?;
            if !own.is_empty() {
                spec.allowed.push(own);
            }
        }
        let names = Arc::new(Names {
            allowed: spec.allowed.iter().map(|s| s.trim().to_owned()).collect(),
            roots: Arc::new(roots),
            root_names,
        });
        let inner = rustls::client::WebPkiServerVerifier::builder_with_provider(
            names.roots.clone(),
            provider(),
        )
        .build()?;
        let mut client = rustls::ClientConfig::builder_with_provider(provider())
            .with_safe_default_protocol_versions()?
            .dangerous()
            .with_custom_certificate_verifier(Arc::new(ServerVerifier {
                inner,
                names: names.clone(),
            }))
            .with_client_cert_resolver(identity.clone());
        client.resumption = rustls::client::Resumption::disabled();
        // Native gRPC uses ToTLSConfig without the HTTP CN allowlist. Both
        // transports retain normal chain, EKU, time and hostname verification.
        let mut grpc = rustls::ClientConfig::builder_with_provider(provider())
            .with_safe_default_protocol_versions()?
            .with_root_certificates(names.roots.clone())
            .with_client_cert_resolver(identity.clone());
        grpc.resumption = rustls::client::Resumption::disabled();
        grpc.alpn_protocols = vec![b"h2".to_vec()];
        Ok(Self(Some(Arc::new(Material {
            spec,
            names,
            client,
            grpc: Arc::new(grpc),
            identity,
        }))))
    }
    pub fn active(&self) -> bool {
        self.0.is_some()
    }
    // Credential.IsTLSEnabled in the native CLI requires all three paths.
    // A CA-only transport remains active without satisfying that CLI predicate.
    pub fn cli_tls_enabled(&self) -> bool {
        self.0
            .as_ref()
            .is_some_and(|material| !material.spec.cert.is_empty() && !material.spec.key.is_empty())
    }
    pub fn scheme(&self) -> &'static str {
        if self.active() {
            "https"
        } else {
            "http"
        }
    }
    pub fn uri(&self, address: &str, path: &str) -> String {
        if address.starts_with("http://") || address.starts_with("https://") {
            format!("{}{path}", address.trim_end_matches('/'))
        } else {
            format!("{}://{address}{path}", self.scheme())
        }
    }
    pub fn http(&self) -> reqwest::ClientBuilder {
        let builder = reqwest::Client::builder();
        match &self.0 {
            Some(material) => builder.use_preconfigured_tls(material.client.clone()),
            None => builder,
        }
    }
    pub fn grpc_endpoint(&self, url: &str) -> Result<Endpoint> {
        if self.active() {
            let mut uri = reqwest::Url::parse(url)?;
            ensure!(uri.scheme() == "https", "TLS gRPC endpoint requires https");
            // The connector owns TLS so it can reload client certificates on
            // reconnect. Preserve the secure origin in HTTP/2 pseudoheaders.
            uri.set_scheme("http")
                .map_err(|_| anyhow::anyhow!("invalid gRPC scheme"))?;
            Ok(Endpoint::from_shared(uri.to_string())?.origin(url.parse()?))
        } else {
            Ok(Endpoint::from_shared(url.to_owned())?)
        }
    }
    pub async fn connect_endpoint(&self, endpoint: Endpoint) -> Result<Channel> {
        let transport = self.clone();
        Ok(endpoint
            .connect_with_connector(tower::service_fn(move |uri: Uri| {
                let transport = transport.clone();
                async move { transport.grpc_stream(&uri).await }
            }))
            .await?)
    }
    pub(crate) async fn grpc_stream(&self, uri: &Uri) -> Result<GrpcStream> {
        let config = self.0.as_ref().map(|material| material.grpc.clone());
        let socket = proxy::connect(uri, config.is_some()).await?;
        let stream: Box<dyn GrpcIo> = if let Some(config) = config {
            let host = uri
                .host()
                .context("missing gRPC TLS host")?
                .trim_start_matches('[')
                .trim_end_matches(']');
            let name = ServerName::try_from(host.to_owned())?;
            let stream = tokio_rustls::TlsConnector::from(config)
                .connect(name, socket)
                .await?;
            ensure!(
                stream.get_ref().1.alpn_protocol() == Some(b"h2"),
                "gRPC peer did not negotiate HTTP/2"
            );
            Box::new(stream)
        } else {
            Box::new(socket)
        };
        Ok(hyper_util::rt::TokioIo::new(stream))
    }
    pub async fn channel(&self, url: &str) -> Result<Channel> {
        self.connect_endpoint(
            self.grpc_endpoint(url)?
                .connect_timeout(Duration::from_secs(5))
                .timeout(Duration::from_secs(5)),
        )
        .await
    }
    pub fn sql_options(&self, uri: &str) -> Result<sqlx::mysql::MySqlConnectOptions> {
        let mut options = uri.parse::<sqlx::mysql::MySqlConnectOptions>()?;
        if let Some(material) = &self.0 {
            options = options.ssl_rustls_policy(crate::sql_tls::with_roots(
                material.names.roots.clone(),
                &material.spec.cert,
                &material.spec.key,
            ));
        }
        Ok(options)
    }
    pub fn server_config(&self) -> Result<Option<Arc<rustls::ServerConfig>>> {
        let Some(material) = &self.0 else {
            return Ok(None);
        };
        let builder = rustls::ServerConfig::builder_with_provider(provider())
            .with_safe_default_protocol_versions()?;
        let builder = if material.spec.mtls || !material.names.allowed.is_empty() {
            let inner = rustls::server::WebPkiClientVerifier::builder_with_provider(
                material.names.roots.clone(),
                provider(),
            )
            .build()?;
            builder.with_client_cert_verifier(Arc::new(ClientVerifier {
                inner,
                names: material.names.clone(),
            }))
        } else {
            builder.with_no_client_auth()
        };
        let mut config = builder.with_cert_resolver(material.identity.clone());
        config.alpn_protocols = vec![b"h2".to_vec(), b"http/1.1".to_vec()];
        Ok(Some(Arc::new(config)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::Value;
    use tokio::sync::oneshot;

    struct Fixture {
        root: std::path::PathBuf,
        value: Value,
    }
    impl Fixture {
        fn new() -> Self {
            let root = std::env::temp_dir().join(format!("ticdc-tls-{}", uuid::Uuid::new_v4()));
            fs::create_dir(&root).unwrap();
            let value: Value =
                serde_json::from_str(include_str!("../../../tests/fixtures/tls-native.json"))
                    .unwrap();
            for (name, id) in value["identities"].as_object().unwrap() {
                fs::write(
                    root.join(format!("{name}.pem")),
                    id["cert"].as_str().unwrap(),
                )
                .unwrap();
                fs::write(
                    root.join(format!("{name}-key.pem")),
                    id["key"].as_str().unwrap(),
                )
                .unwrap();
            }
            Self { root, value }
        }
        fn path(&self, name: &str) -> String {
            self.root.join(name).to_string_lossy().into_owned()
        }
        fn policy(&self, value: &Value) -> Spec {
            let ca = value["ca"].as_str().unwrap();
            let id = value["identity"].as_str().unwrap();
            Spec {
                ca: if ca.is_empty() {
                    String::new()
                } else {
                    self.path(&format!("{ca}.pem"))
                },
                cert: if id.is_empty() {
                    String::new()
                } else {
                    self.path(&format!("{id}.pem"))
                },
                key: if id.is_empty() {
                    String::new()
                } else {
                    self.path(&format!("{id}-key.pem"))
                },
                allowed: value["allowed"].as_array().map_or_else(Vec::new, |v| {
                    v.iter().map(|v| v.as_str().unwrap().to_owned()).collect()
                }),
                mtls: value["mtls"].as_bool().unwrap(),
            }
        }
    }
    impl Drop for Fixture {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.root);
        }
    }
    async fn server(
        transport: &Transport,
    ) -> (
        std::net::SocketAddr,
        oneshot::Sender<()>,
        tokio::task::JoinHandle<()>,
    ) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let (stop, stopped) = oneshot::channel();
        let tls = transport.server_config().unwrap();
        let task = tokio::spawn(async move {
            serve(
                listener,
                axum::Router::new().route("/", axum::routing::get(|| async { "ok" })),
                tls,
                async {
                    let _ = stopped.await;
                },
            )
            .await
            .unwrap();
        });
        (address, stop, task)
    }
    #[tokio::test]
    async fn native_tls_handshakes_enforce_verified_chain_cn_eku_expiry_and_hostname() {
        let fixture = Fixture::new();
        let cases = fixture.value["cases"].as_array().unwrap();
        assert_eq!(cases.len(), 73);
        for case in cases {
            // Native oracle calls ToTLSConfigWithVerify directly, without the
            // server constructor's separate AddSelfCommonName step.
            let inbound = Transport::new(fixture.policy(&case["server"]), false).unwrap();
            let outbound = Transport::new(fixture.policy(&case["client"]), false).unwrap();
            let (address, stop, task) = server(&inbound).await;
            let host = case["host"].as_str().unwrap();
            let client = outbound
                .http()
                .resolve(host, address)
                .pool_max_idle_per_host(0)
                .timeout(Duration::from_secs(2))
                .build()
                .unwrap();
            let result = client
                .get(format!("https://{host}:{}/", address.port()))
                .send()
                .await;
            let accepted = match result {
                Ok(response) => {
                    response.status().is_success()
                        && response.text().await.unwrap_or_default() == "ok"
                }
                Err(_) => false,
            };
            drop(client);
            let _ = stop.send(());
            task.await.unwrap();
            assert_eq!(accepted, case["ok"].as_bool().unwrap(), "{}", case["name"]);
        }
    }
    #[tokio::test]
    async fn identities_reload_on_new_http_handshakes_and_self_cn_allows_peers() {
        let fixture = Fixture::new();
        let server_policy =
            serde_json::json!({"ca":"root","identity":"server","allowed":["client"],"mtls":false});
        let server_transport = Transport::new(fixture.policy(&server_policy), true).unwrap();
        let (address, stop, task) = server(&server_transport).await;
        // Own CN is appended to both inbound and outbound HTTP policy, as native
        // NewServer does; the same capture credentials can call another capture.
        let peer = server_transport
            .http()
            .pool_max_idle_per_host(0)
            .timeout(Duration::from_secs(2))
            .build()
            .unwrap();
        let url = format!("https://{address}/");
        assert!(peer.get(&url).send().await.unwrap().status().is_success());
        let policy = serde_json::json!({"ca":"root","identity":"client","allowed":[],"mtls":false});
        let client = Transport::new(fixture.policy(&policy), false)
            .unwrap()
            .http()
            .pool_max_idle_per_host(0)
            .timeout(Duration::from_secs(2))
            .build()
            .unwrap();
        assert!(client.get(&url).send().await.is_ok());
        fs::copy(fixture.path("unknown.pem"), fixture.path("client.pem")).unwrap();
        fs::copy(
            fixture.path("unknown-key.pem"),
            fixture.path("client-key.pem"),
        )
        .unwrap();
        assert!(client.get(&url).send().await.is_err());
        fs::write(
            fixture.path("client.pem"),
            fixture.value["identities"]["client"]["cert"]
                .as_str()
                .unwrap(),
        )
        .unwrap();
        fs::write(
            fixture.path("client-key.pem"),
            fixture.value["identities"]["client"]["key"]
                .as_str()
                .unwrap(),
        )
        .unwrap();
        assert!(client.get(&url).send().await.is_ok());
        fs::write(fixture.path("server-key.pem"), "invalid private key").unwrap();
        assert!(client.get(&url).send().await.is_err());
        fs::write(
            fixture.path("server-key.pem"),
            fixture.value["identities"]["server"]["key"]
                .as_str()
                .unwrap(),
        )
        .unwrap();
        assert!(client.get(&url).send().await.is_ok());
        drop(client);
        drop(peer);
        let _ = stop.send(());
        task.await.unwrap();
    }
    #[test]
    fn ca_loading_and_transport_scope() {
        let fixture = Fixture::new();
        let empty = Transport::new(
            Spec {
                cert: "missing".into(),
                key: "missing".into(),
                ..Default::default()
            },
            false,
        )
        .unwrap();
        assert!(!empty.active());
        assert_eq!(empty.uri("127.0.0.1:1", "/x"), "http://127.0.0.1:1/x");
        fs::write(fixture.path("invalid.pem"), "not a certificate").unwrap();
        assert!(Transport::new(
            Spec {
                ca: fixture.path("invalid.pem"),
                ..Default::default()
            },
            false
        )
        .is_err());
        let ca_only = Transport::new(
            Spec {
                ca: fixture.path("root.pem"),
                ..Default::default()
            },
            false,
        )
        .unwrap();
        assert!(ca_only.active());
        assert_eq!(ca_only.uri("127.0.0.1:1", "/x"), "https://127.0.0.1:1/x");
        assert_eq!(
            Transport::default().uri("127.0.0.1:1", "/x"),
            "http://127.0.0.1:1/x"
        );
    }

    #[tokio::test]
    async fn grpc_keeps_secure_origin_and_reloads_identity_without_http_cn_policy() {
        use prost::Message;
        let fixture = Fixture::new();
        let inbound = Transport::new(
        fixture.policy(
            &serde_json::json!({"ca":"root","identity":"server","allowed":["client"],"mtls":true}),
        ),
        false,
    )
    .unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let response = crate::pdpb::GetMembersResponse {
            members: Vec::new(),
            header: Some(crate::pdpb::ResponseHeader {
                cluster_id: 42,
                error: None,
            }),
            leader: None,
        };
        let data = response.encode_to_vec();
        let mut frame = vec![0];
        frame.extend((data.len() as u32).to_be_bytes());
        frame.extend(data);
        let router = axum::Router::new().route(
            "/pdpb.PD/GetMembers",
            axum::routing::post(move |request: axum::extract::Request| {
                let frame = frame.clone();
                async move {
                    assert_eq!(request.uri().scheme_str(), Some("https"));
                    (
                        [("content-type", "application/grpc"), ("grpc-status", "0")],
                        frame,
                    )
                }
            }),
        );
        let (stop, stopped) = oneshot::channel();
        let config = inbound.server_config().unwrap();
        let task = tokio::spawn(async move {
            serve(listener, router, config, async {
                let _ = stopped.await;
            })
            .await
            .unwrap();
        });
        let mut policy=fixture.policy(&serde_json::json!({"ca":"root","identity":"client","allowed":["wrong-http-cn"],"mtls":false}));
        let outbound = Transport::new(policy.clone(), false).unwrap();
        let url = format!("https://{address}");
        async fn request(tls: &Transport, url: &str) -> Result<u64> {
            let channel = tls.channel(url).await?;
            Ok(crate::pdpb::pd_client::PdClient::new(channel)
                .get_members(crate::pdpb::GetMembersRequest::default())
                .await?
                .into_inner()
                .header
                .unwrap()
                .cluster_id)
        }
        assert_eq!(request(&outbound, &url).await.unwrap(), 42);
        fs::copy(fixture.path("unknown.pem"), fixture.path("client.pem")).unwrap();
        fs::copy(
            fixture.path("unknown-key.pem"),
            fixture.path("client-key.pem"),
        )
        .unwrap();
        assert!(request(&outbound, &url).await.is_err());
        fs::write(
            fixture.path("client.pem"),
            fixture.value["identities"]["client"]["cert"]
                .as_str()
                .unwrap(),
        )
        .unwrap();
        fs::write(
            fixture.path("client-key.pem"),
            fixture.value["identities"]["client"]["key"]
                .as_str()
                .unwrap(),
        )
        .unwrap();
        assert_eq!(request(&outbound, &url).await.unwrap(), 42);
        policy.ca = fixture.path("foreign.pem");
        assert!(request(&Transport::new(policy, false).unwrap(), &url)
            .await
            .is_err());
        assert!(
            request(&outbound, &format!("https://localhost:{}", address.port()))
                .await
                .is_err()
        );
        let _ = stop.send(());
        task.await.unwrap();
    }
}
