//! Actual AWS SDK and canonical GCP gRPC transports; neither selects the mock.
use super::*;
use crate::google_kms::{
    key_management_service_client::KeyManagementServiceClient, DecryptRequest,
};
use anyhow::{bail, Context};
use aws_sdk_kms::{
    config::{Credentials, Region},
    primitives::Blob,
};
use std::time::Duration;
use tokio::sync::watch;
use tonic::{
    transport::{Channel, Uri},
    Code, Request, Status,
};

mod credentials;
use credentials::Authentication;

pub(super) struct AwsFactory;
struct Aws {
    client: aws_sdk_kms::Client,
}
#[async_trait::async_trait]
impl AwsDecryptorFactory for AwsFactory {
    async fn create(&self, config: AwsKmsConfig) -> Result<Arc<dyn AwsDecryptor>> {
        let region = Region::new(config.region);
        let mut builder =
            aws_config::defaults(aws_config::BehaviorVersion::latest()).region(region.clone());
        if !config.profile.is_empty() {
            let provider = aws_config::profile::ProfileFileCredentialsProvider::builder()
                .configure(
                    &aws_config::provider_config::ProviderConfig::default()
                        .with_region(Some(region)),
                )
                .profile_name(config.profile.clone())
                .build();
            builder = builder
                .profile_name(config.profile)
                .credentials_provider(provider);
        }
        if !config.access_key.is_empty() {
            builder = builder.credentials_provider(Credentials::new(
                config.access_key,
                config.secret_access_key,
                (!config.session_token.is_empty()).then_some(config.session_token),
                None,
                "ticdc-kms",
            ));
        }
        if !config.endpoint.is_empty() {
            builder = builder.endpoint_url(normalize_aws_endpoint(&config.endpoint));
        }
        Ok(Arc::new(Aws {
            client: aws_sdk_kms::Client::new(&builder.load().await),
        }))
    }
}
#[async_trait::async_trait]
impl AwsDecryptor for Aws {
    async fn decrypt(&self, key_id: &str, ciphertext: &[u8]) -> Result<Vec<u8>> {
        let mut request = self.client.decrypt().ciphertext_blob(Blob::new(ciphertext));
        if !key_id.is_empty() {
            request = request.key_id(key_id);
        }
        Ok(request
            .send()
            .await?
            .plaintext
            .map(|p| p.into_inner())
            .unwrap_or_default())
    }
}

fn normalize_aws_endpoint(endpoint: &str) -> String {
    let endpoint = endpoint.trim();
    if endpoint.is_empty() || endpoint.contains("://") {
        endpoint.into()
    } else {
        format!("https://{endpoint}")
    }
}
fn normalize_gcp_endpoint(endpoint: &str) -> Vec<u8> {
    let endpoint = endpoint.trim();
    if endpoint.contains("://") {
        if let Ok(parsed) = crate::compat::uri::Uri::parse(endpoint) {
            if !parsed.host.is_empty() {
                return parsed.host;
            }
        }
    }
    endpoint.as_bytes().to_vec()
}

pub(super) struct GcpFactory;
struct Gcp {
    channel: Mutex<Option<Channel>>,
    authentication: Authentication,
    closed: watch::Sender<bool>,
}
#[async_trait::async_trait]
impl GcpDecryptorFactory for GcpFactory {
    async fn create(&self, config: GcpKmsConfig) -> Result<Arc<dyn GcpDecryptor>> {
        // Keep an already selected process provider; install ring only when
        // the application has not selected one.
        let _ = rustls::crypto::ring::default_provider().install_default();
        let authentication = Authentication::new(&config)?;
        let host = if config.endpoint.is_empty() {
            "cloudkms.googleapis.com:443".into()
        } else {
            String::from_utf8(normalize_gcp_endpoint(&config.endpoint))
                .context("GCP endpoint host is not UTF-8")?
        };
        let uri: Uri = format!("https://{host}").parse()?;
        let mut roots = rustls::RootCertStore::empty();
        roots.add_parsable_certificates(rustls_native_certs::load_native_certs().certs);
        let mut tls = rustls::ClientConfig::builder_with_provider(Arc::new(
            rustls::crypto::ring::default_provider(),
        ))
        .with_safe_default_protocol_versions()?
        .with_root_certificates(roots)
        .with_no_client_auth();
        tls.alpn_protocols = vec![b"h2".to_vec()];
        let tls = Arc::new(tls);
        let endpoint =
            tonic::transport::Endpoint::from_shared(format!("http://{host}"))?.origin(uri);
        let channel =
            endpoint.connect_with_connector_lazy(tower::service_fn(move |uri: Uri| {
                let tls = tls.clone();
                async move {
                    let socket = crate::tls::proxy::connect(&uri, true).await?;
                    let host = uri
                        .host()
                        .context("missing GCP KMS host")?
                        .trim_start_matches('[')
                        .trim_end_matches(']');
                    let name = rustls::pki_types::ServerName::try_from(host.to_owned())?;
                    let stream = tokio_rustls::TlsConnector::from(tls)
                        .connect(name, socket)
                        .await?;
                    anyhow::ensure!(
                        stream.get_ref().1.alpn_protocol() == Some(b"h2"),
                        "GCP KMS peer did not negotiate HTTP/2"
                    );
                    Ok::<_, anyhow::Error>(hyper_util::rt::TokioIo::new(stream))
                }
            }));
        let (closed, _) = watch::channel(false);
        Ok(Arc::new(Gcp {
            channel: Mutex::new(Some(channel)),
            authentication,
            closed,
        }))
    }
}

fn routing_parameter(key_id: &str) -> String {
    let mut encoded = String::from("name=");
    const HEX: &[u8] = b"0123456789ABCDEF";
    for b in key_id.bytes() {
        if b.is_ascii_alphanumeric() || b"-_.~".contains(&b) {
            encoded.push(b as char);
        } else if b == b' ' {
            encoded.push('+');
        } else {
            encoded.push('%');
            encoded.push(HEX[(b >> 4) as usize] as char);
            encoded.push(HEX[(b & 15) as usize] as char);
        }
    }
    encoded
}
async fn closed(receiver: &mut watch::Receiver<bool>) {
    while !*receiver.borrow_and_update() {
        if receiver.changed().await.is_err() {
            break;
        }
    }
}
#[async_trait::async_trait]
impl GcpDecryptor for Gcp {
    async fn decrypt(&self, key_id: &str, ciphertext: &[u8]) -> Result<Vec<u8>> {
        let channel = self
            .channel
            .lock()
            .unwrap()
            .clone()
            .ok_or_else(|| Status::cancelled("grpc: the client connection is closing"))?;
        let mut stopped = self.closed.subscribe();
        let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
        let operation = async {
            let mut delay = Duration::from_millis(100);
            loop {
                let mut request = Request::new(DecryptRequest {
                    name: key_id.into(),
                    ciphertext: ciphertext.to_vec(),
                });
                *request.metadata_mut() = tonic::metadata::MetadataMap::from_headers(
                    self.authentication.headers().await?,
                );
                request
                    .metadata_mut()
                    .insert("x-goog-request-params", routing_parameter(key_id).parse()?);
                request
                    .metadata_mut()
                    .insert("x-goog-api-client", "gl-rust gapic/ticdc-rs".parse()?);
                request
                    .set_timeout(deadline.saturating_duration_since(tokio::time::Instant::now()));
                let result = KeyManagementServiceClient::new(channel.clone())
                    .max_decoding_message_size(i32::MAX as usize)
                    .max_encoding_message_size(i32::MAX as usize)
                    .decrypt(request)
                    .await;
                match result {
                    Ok(response) => return Ok(response.into_inner().plaintext),
                    Err(status)
                        if matches!(status.code(), Code::Unavailable | Code::DeadlineExceeded) =>
                    {
                        let nanos = rand::random_range(1..=delay.as_nanos() as u64);
                        tokio::time::sleep(Duration::from_nanos(nanos)).await;
                        delay = Duration::from_nanos(
                            ((delay.as_nanos() as f64 * 1.3) as u64).min(60_000_000_000),
                        );
                    }
                    Err(error) => return Err(error.into()),
                }
            }
        };
        tokio::select! {biased;
            _=closed(&mut stopped)=>bail!(Status::cancelled("grpc: the client connection is closing")),
            result=tokio::time::timeout_at(deadline, operation)=>result.map_err(|_| Status::deadline_exceeded("context deadline exceeded"))?,
        }
    }
    fn close(&self) -> Result<()> {
        self.closed.send_replace(true);
        self.channel.lock().unwrap().take();
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        encryption::KmsConfig,
        google_kms::{
            self,
            key_management_service_server::{KeyManagementService, KeyManagementServiceServer},
        },
    };
    use axum::{
        body::Bytes,
        http::{HeaderMap, StatusCode},
        routing::post,
        Router,
    };
    use base64::{
        engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD},
        Engine,
    };
    use sha2::{Digest, Sha256};
    use std::{
        path::{Path, PathBuf},
        process::Command,
        sync::atomic::{AtomicUsize, Ordering},
    };
    use tonic::{
        transport::{Identity, Server, ServerTlsConfig},
        Response,
    };

    struct Directory(PathBuf);
    impl Directory {
        fn new() -> Self {
            let p = std::env::temp_dir().join(format!(
                "kms-wire-{}-{}",
                std::process::id(),
                rand::random::<u64>()
            ));
            std::fs::create_dir(&p).unwrap();
            Self(p)
        }
    }
    impl Drop for Directory {
        fn drop(&mut self) {
            std::fs::remove_dir_all(&self.0).unwrap();
        }
    }

    #[test]
    fn endpoint_normalization_and_routing_keep_bytes_and_cache_inputs() {
        for (input, aws, gcp) in [
            ("", "", ""),
            ("  host:443\n", "https://host:443", "host:443"),
            (
                "https://User:pass@Host:443/path?x=1",
                "https://User:pass@Host:443/path?x=1",
                "Host:443",
            ),
            (
                "http://127.0.0.1:1234/",
                "http://127.0.0.1:1234/",
                "127.0.0.1:1234",
            ),
            ("https://[::1]:443/p", "https://[::1]:443/p", "[::1]:443"),
            ("https:///no-host", "https:///no-host", "https:///no-host"),
        ] {
            assert_eq!(normalize_aws_endpoint(input), aws);
            assert_eq!(normalize_gcp_endpoint(input), gcp.as_bytes());
        }
        assert_eq!(normalize_gcp_endpoint("https://%FF/"), [255]);
        assert_eq!(
            routing_parameter("projects/p/cryptoKeys/k-_~ a+b"),
            "name=projects%2Fp%2FcryptoKeys%2Fk-_~+a%2Bb"
        );
    }

    #[test]
    fn native_aws_and_gcp_clients_use_real_local_authenticated_transports() {
        if let Some(path) = std::env::var_os("TICDC_KMS_WIRE_CHILD") {
            let directory = PathBuf::from(path);
            tokio::runtime::Runtime::new().unwrap().block_on(async {
                aws_wire().await;
                gcp_wire(&directory).await;
            });
            return;
        }
        let directory = Directory::new();
        let config = directory.0.join("aws-config");
        let credentials = directory.0.join("aws-credentials");
        std::fs::write(&config, "[profile kms-fixture]\nregion=profile-region\n").unwrap();
        std::fs::write(&credentials, "[kms-fixture]\naws_access_key_id=profile-key\naws_secret_access_key=profile-secret\naws_session_token=profile-token\n").unwrap();
        let certificates = Path::new(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/integration_tests/_certificates"
        ));
        let output = Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "encryption::kms::backend::tests::native_aws_and_gcp_clients_use_real_local_authenticated_transports", "--nocapture", "--test-threads=1"])
        .env("TICDC_KMS_WIRE_CHILD", &directory.0)
        .env("SSL_CERT_FILE", certificates.join("ca.pem")).env("SSL_CERT_DIR", &directory.0)
        .env("AWS_CONFIG_FILE", config).env("AWS_SHARED_CREDENTIALS_FILE", credentials)
        .env("AWS_ACCESS_KEY_ID", "environment-key").env("AWS_SECRET_ACCESS_KEY", "environment-secret")
        .env("AWS_SESSION_TOKEN", "environment-token").env("AWS_EC2_METADATA_DISABLED", "true")
        .env("AWS_MAX_ATTEMPTS", "2").env_remove("AWS_PROFILE")
        .env("GOOGLE_CLOUD_QUOTA_PROJECT", "fixture-quota")
        .output().unwrap();
        assert!(
            output.status.success(),
            "stdout={}\nstderr={}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
    }

    fn hex(bytes: impl AsRef<[u8]>) -> String {
        bytes.as_ref().iter().map(|b| format!("{b:02x}")).collect()
    }
    fn hmac(key: &[u8], data: &str) -> Vec<u8> {
        aws_lc_rs::hmac::sign(
            &aws_lc_rs::hmac::Key::new(aws_lc_rs::hmac::HMAC_SHA256, key),
            data.as_bytes(),
        )
        .as_ref()
        .to_vec()
    }
    fn sigv4(headers: &HeaderMap, bytes: &[u8]) -> String {
        let auth = headers["authorization"]
            .to_str()
            .unwrap()
            .strip_prefix("AWS4-HMAC-SHA256 ")
            .unwrap();
        let fields: HashMap<_, _> = auth
            .split(',')
            .map(|s| s.trim().split_once('=').unwrap())
            .collect();
        let (key, scope) = fields["Credential"].split_once('/').unwrap();
        let (secret, token) = match key {
            "static-key" => ("static-secret", "static-token"),
            "profile-key" => ("profile-secret", "profile-token"),
            _ => panic!("explicit credentials/profile lost precedence: {key}"),
        };
        assert_eq!(headers["x-amz-security-token"], token);
        assert!(scope.ends_with("/fixture-region/kms/aws4_request"));
        assert_eq!(headers["x-amz-target"], "TrentService.Decrypt");
        assert_eq!(headers["content-type"], "application/x-amz-json-1.1");
        let signed = fields["SignedHeaders"];
        for required in ["host", "x-amz-date", "x-amz-target", "x-amz-security-token"] {
            assert!(signed.split(';').any(|s| s == required));
        }
        let canonical_headers = signed
            .split(';')
            .map(|name| {
                let value = headers
                    .get(name)
                    .unwrap()
                    .to_str()
                    .unwrap()
                    .split_whitespace()
                    .collect::<Vec<_>>()
                    .join(" ");
                format!("{name}:{value}\n")
            })
            .collect::<String>();
        let canonical = format!(
            "POST\n/\n\n{canonical_headers}\n{signed}\n{}",
            hex(Sha256::digest(bytes))
        );
        let date = headers["x-amz-date"].to_str().unwrap();
        let string_to_sign = format!(
            "AWS4-HMAC-SHA256\n{date}\n{scope}\n{}",
            hex(Sha256::digest(canonical.as_bytes()))
        );
        let key_date = hmac(format!("AWS4{secret}").as_bytes(), &date[..8]);
        let key_region = hmac(&key_date, "fixture-region");
        let key_service = hmac(&key_region, "kms");
        let signing = hmac(&key_service, "aws4_request");
        assert_eq!(fields["Signature"], hex(hmac(&signing, &string_to_sign)));
        key.into()
    }

    async fn aws_wire() {
        let records = Arc::new(Mutex::new(Vec::new()));
        let attempts = Arc::new(AtomicUsize::new(0));
        let (saved, calls) = (records.clone(), attempts.clone());
        let app = Router::new().route(
            "/",
            post(move |headers: HeaderMap, bytes: Bytes| {
                let saved = saved.clone();
                let calls = calls.clone();
                async move {
                    let key = sigv4(&headers, &bytes);
                    let body: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
                    assert_eq!(body["CiphertextBlob"], STANDARD.encode([1, 2, 3]));
                    saved.lock().unwrap().push((key, body));
                    let first = calls.fetch_add(1, Ordering::SeqCst) == 0;
                    if first {
                        (
                            StatusCode::INTERNAL_SERVER_ERROR,
                            [("content-type", "application/x-amz-json-1.1")],
                            r#"{"__type":"KMSInternalException","message":"retry fixture"}"#
                                .to_owned(),
                        )
                    } else {
                        (
                            StatusCode::OK,
                            [("content-type", "application/x-amz-json-1.1")],
                            format!("{{\"Plaintext\":\"{}\"}}", STANDARD.encode([9, 8, 7])),
                        )
                    }
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        for profile in [false, true] {
            let aws = if profile {
                AwsKmsConfig {
                    profile: "kms-fixture".into(),
                    ..Default::default()
                }
            } else {
                AwsKmsConfig {
                    access_key: "static-key".into(),
                    secret_access_key: "static-secret".into(),
                    session_token: "static-token".into(),
                    ..Default::default()
                }
            };
            let cfg = Config {
                kms: Some(KmsConfig {
                    aws: Some(aws),
                    gcp: None,
                }),
                ..Default::default()
            };
            let client = Client::new(Some(cfg)).unwrap();
            for id in ["key-1", ""] {
                let result = tokio::time::timeout(
                    Duration::from_secs(15),
                    client.decrypt_master_key(
                        &[1, 2, 3],
                        id,
                        "aws-kms",
                        "fixture-region",
                        &endpoint,
                    ),
                )
                .await
                .unwrap()
                .unwrap();
                assert_eq!(result, [9, 8, 7]);
            }
        }
        let rows = records.lock().unwrap();
        assert_eq!(rows.len(), 5);
        assert_eq!(
            rows.iter().map(|r| r.0.as_str()).collect::<Vec<_>>(),
            [
                "static-key",
                "static-key",
                "static-key",
                "profile-key",
                "profile-key"
            ]
        );
        assert!(rows[2].1.get("KeyId").is_none() && rows[4].1.get("KeyId").is_none());
        assert_eq!(rows[0].1["KeyId"], "key-1");
        drop(rows);
        server.abort();
    }

    struct Rpc {
        public_key: Vec<u8>,
        requests: Arc<AtomicUsize>,
        entered: Arc<tokio::sync::Notify>,
    }
    #[tonic::async_trait]
    impl KeyManagementService for Rpc {
        async fn decrypt(
            &self,
            request: Request<google_kms::DecryptRequest>,
        ) -> std::result::Result<Response<google_kms::DecryptResponse>, Status> {
            let name = request.get_ref().name.clone();
            assert_eq!(request.get_ref().ciphertext, [4, 5, 6]);
            assert_eq!(
                request
                    .metadata()
                    .get("x-goog-request-params")
                    .unwrap()
                    .to_str()
                    .unwrap(),
                routing_parameter(&name)
            );
            assert_eq!(
                request
                    .metadata()
                    .get("x-goog-user-project")
                    .unwrap()
                    .to_str()
                    .unwrap(),
                "fixture-quota"
            );
            let token = request
                .metadata()
                .get("authorization")
                .unwrap()
                .to_str()
                .unwrap()
                .strip_prefix("Bearer ")
                .unwrap();
            let pieces: Vec<_> = token.split('.').collect();
            assert_eq!(pieces.len(), 3);
            let claims: serde_json::Value =
                serde_json::from_slice(&URL_SAFE_NO_PAD.decode(pieces[1]).unwrap()).unwrap();
            assert_eq!(claims["iss"], "fixture@kms.test");
            assert_eq!(
            claims["scope"],
            "https://www.googleapis.com/auth/cloud-platform https://www.googleapis.com/auth/cloudkms"
        );
            aws_lc_rs::signature::UnparsedPublicKey::new(
                &aws_lc_rs::signature::RSA_PKCS1_2048_8192_SHA256,
                &self.public_key,
            )
            .verify(
                format!("{}.{}", pieces[0], pieces[1]).as_bytes(),
                &URL_SAFE_NO_PAD.decode(pieces[2]).unwrap(),
            )
            .unwrap();
            let attempt = self.requests.fetch_add(1, Ordering::SeqCst);
            if attempt == 0 {
                return Err(Status::unavailable("retry fixture"));
            }
            if name == "missing" {
                return Err(Status::not_found("missing fixture"));
            }
            if name == "block" {
                self.entered.notify_one();
                std::future::pending::<()>().await;
            }
            Ok(Response::new(google_kms::DecryptResponse {
                plaintext: vec![6, 5, 4],
            }))
        }
    }

    async fn gcp_wire(directory: &Path) {
        let _ = rustls::crypto::ring::default_provider().install_default();
        let certs = Path::new(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/integration_tests/_certificates"
        ));
        let key_path = certs.join("client-key.pem");
        let private = directory.join("google-private.pem");
        let public = directory.join("google-public.der");
        let output = Command::new("openssl")
            .args(["pkcs8", "-topk8", "-nocrypt", "-in"])
            .arg(&key_path)
            .arg("-out")
            .arg(&private)
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let output = Command::new("openssl")
            .args(["rsa", "-in"])
            .arg(&key_path)
            .args(["-RSAPublicKey_out", "-outform", "DER", "-out"])
            .arg(&public)
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let auth = serde_json::json!({"type":"service_account", "client_email":"fixture@kms.test", "private_key_id":"fixture-key", "private_key":std::fs::read_to_string(&private).unwrap(), "project_id":"fixture-project"});
        let requests = Arc::new(AtomicUsize::new(0));
        let entered = Arc::new(tokio::sync::Notify::new());
        let rpc = Rpc {
            public_key: std::fs::read(public).unwrap(),
            requests: requests.clone(),
            entered: entered.clone(),
        };
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let identity = Identity::from_pem(
            std::fs::read(certs.join("server.pem")).unwrap(),
            std::fs::read(certs.join("server-key.pem")).unwrap(),
        );
        let server = tokio::spawn(async move {
            Server::builder()
                .tls_config(ServerTlsConfig::new().identity(identity))
                .unwrap()
                .add_service(KeyManagementServiceServer::new(rpc))
                .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener))
                .await
                .unwrap();
        });
        let cfg = GcpKmsConfig {
            credentials_json: auth.to_string(),
            endpoint: endpoint.clone(),
            ..Default::default()
        };
        let client = Client::new(Some(Config {
            kms: Some(KmsConfig {
                aws: None,
                gcp: Some(cfg.clone()),
            }),
            ..Default::default()
        }))
        .unwrap();
        let name = "projects/p/locations/l/keyRings/r/cryptoKeys/key-name_1";
        assert_eq!(
            tokio::time::timeout(
                Duration::from_secs(10),
                client.decrypt_master_key(&[4, 5, 6], name, "gcp-kms", "ignored", "ignored")
            )
            .await
            .unwrap()
            .unwrap(),
            [6, 5, 4]
        );
        assert_eq!(requests.load(Ordering::SeqCst), 2);
        let error = client
            .decrypt_master_key(&[4, 5, 6], "missing", "gcp", "", "")
            .await
            .unwrap_err();
        assert_eq!(
            error.downcast_ref::<Error>().unwrap().native_code(),
            "CDC:ErrDecodeFailed"
        );
        assert!(error.chain().any(|e| e
            .downcast_ref::<Status>()
            .is_some_and(|s| s.code() == Code::NotFound)));
        assert_eq!(requests.load(Ordering::SeqCst), 3);
        client.close();
        let native = GcpFactory.create(cfg).await.unwrap();
        let running = native.clone();
        let call = tokio::spawn(async move { running.decrypt("block", &[4, 5, 6]).await });
        tokio::time::timeout(Duration::from_secs(10), entered.notified())
            .await
            .unwrap();
        native.close().unwrap();
        let error = tokio::time::timeout(Duration::from_secs(3), call)
            .await
            .unwrap()
            .unwrap()
            .unwrap_err();
        assert_eq!(
            error.downcast_ref::<Status>().unwrap().code(),
            Code::Cancelled
        );
        assert!(native.decrypt("block", &[4, 5, 6]).await.is_err());
        server.abort();
    }
}
