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
        if let Ok(parsed) = crate::go_uri::Uri::parse(endpoint) {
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
#[path = "backend/tests.rs"]
mod tests;
