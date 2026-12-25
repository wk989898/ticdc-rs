//! The pinned KMS client contract, with real SDK authentication and transports.
use super::{AwsKmsConfig, Config, GcpKmsConfig};
use anyhow::Result;
use std::{
    collections::HashMap,
    fmt,
    sync::{Arc, Mutex},
};

mod backend;
mod mock;
pub use mock::MockKmsClient;

#[derive(Debug)]
pub struct Error {
    code: &'static str,
    operation: &'static str,
    detail: String,
    source: Option<anyhow::Error>,
}
impl Error {
    fn configuration(detail: impl Into<String>) -> Self {
        Self {
            code: "CDC:ErrEncryptionFailed",
            operation: "encryption failed",
            detail: detail.into(),
            source: None,
        }
    }
    fn decode(detail: impl Into<String>) -> Self {
        Self {
            code: "CDC:ErrDecodeFailed",
            operation: "decode failed",
            detail: detail.into(),
            source: None,
        }
    }
    fn caused(code: &'static str, operation: &'static str, source: anyhow::Error) -> Self {
        Self {
            code,
            operation,
            detail: source.to_string(),
            source: Some(source),
        }
    }
    fn decoding(source: anyhow::Error) -> anyhow::Error {
        Self::caused("CDC:ErrDecodeFailed", "decode failed", source).into()
    }
    pub fn native_code(&self) -> &'static str {
        self.code
    }
}
impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "[{}]{}: {}", self.code, self.operation, self.detail)
    }
}
impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        self.source.as_ref().map(|e| e.as_ref())
    }
}

#[async_trait::async_trait]
pub trait KmsClient: Send + Sync {
    async fn decrypt_master_key(
        &self,
        ciphertext: &[u8],
        key_id: &str,
        vendor: &str,
        region: &str,
        endpoint: &str,
    ) -> Result<Vec<u8>>;
}
#[async_trait::async_trait]
pub trait AwsDecryptor: Send + Sync {
    async fn decrypt(&self, key_id: &str, ciphertext: &[u8]) -> Result<Vec<u8>>;
}
#[async_trait::async_trait]
pub trait GcpDecryptor: Send + Sync {
    async fn decrypt(&self, key_id: &str, ciphertext: &[u8]) -> Result<Vec<u8>>;
    fn close(&self) -> Result<()>;
}
#[async_trait::async_trait]
pub trait AwsDecryptorFactory: Send + Sync {
    async fn create(&self, config: AwsKmsConfig) -> Result<Arc<dyn AwsDecryptor>>;
}
#[async_trait::async_trait]
pub trait GcpDecryptorFactory: Send + Sync {
    async fn create(&self, config: GcpKmsConfig) -> Result<Arc<dyn GcpDecryptor>>;
}

pub struct Client {
    config: Option<Config>,
    aws_factory: Option<Arc<dyn AwsDecryptorFactory>>,
    gcp_factory: Option<Arc<dyn GcpDecryptorFactory>>,
    aws_clients: Mutex<HashMap<(String, String), Arc<dyn AwsDecryptor>>>,
    gcp_clients: Mutex<HashMap<String, Arc<dyn GcpDecryptor>>>,
}

impl Client {
    pub fn new(config: Option<Config>) -> Result<Self> {
        Self::with_factories(
            config,
            Some(Arc::new(backend::AwsFactory)),
            Some(Arc::new(backend::GcpFactory)),
        )
    }
    pub fn with_factories(
        config: Option<Config>,
        aws_factory: Option<Arc<dyn AwsDecryptorFactory>>,
        gcp_factory: Option<Arc<dyn GcpDecryptorFactory>>,
    ) -> Result<Self> {
        if let Some(kms) = config.as_ref().and_then(|c| c.kms.as_ref()) {
            if let Some(aws) = &kms.aws {
                if !aws.access_key.is_empty()
                    || !aws.secret_access_key.is_empty()
                    || !aws.session_token.is_empty()
                {
                    if aws.access_key.is_empty() || aws.secret_access_key.is_empty() {
                        return Err(Error::configuration(
                            "aws kms access-key and secret-access-key must be set together",
                        )
                        .into());
                    }
                    if !aws.profile.is_empty() {
                        return Err(Error::configuration(
                            "aws kms profile and static credentials are mutually exclusive",
                        )
                        .into());
                    }
                }
            }
            if let Some(gcp) = &kms.gcp {
                if !gcp.credentials_file.is_empty() && !gcp.credentials_json.is_empty() {
                    return Err(Error::configuration(
                        "gcp kms credentials-file and credentials-json are mutually exclusive",
                    )
                    .into());
                }
            }
        }
        Ok(Self {
            config,
            aws_factory,
            gcp_factory,
            aws_clients: Mutex::default(),
            gcp_clients: Mutex::default(),
        })
    }
    fn resolve_aws(&self, region: &str, endpoint: &str) -> AwsKmsConfig {
        let mut resolved = self
            .config
            .as_ref()
            .and_then(|c| c.kms.as_ref())
            .and_then(|c| c.aws.clone())
            .unwrap_or_default();
        if resolved.region.is_empty() {
            resolved.region = region.into();
        }
        if resolved.endpoint.is_empty() {
            resolved.endpoint = endpoint.into();
        }
        resolved
    }
    fn resolve_gcp(&self, endpoint: &str) -> GcpKmsConfig {
        let mut resolved = self
            .config
            .as_ref()
            .and_then(|c| c.kms.as_ref())
            .and_then(|c| c.gcp.clone())
            .unwrap_or_default();
        if resolved.endpoint.is_empty() {
            resolved.endpoint = endpoint.into();
        }
        resolved
    }
    async fn aws(&self, config: AwsKmsConfig) -> Result<Arc<dyn AwsDecryptor>> {
        let Some(factory) = &self.aws_factory else {
            log::warn!("aws kms decryptor factory is nil");
            return Err(Error::configuration("aws kms decryptor factory is nil").into());
        };
        let key = (config.region.clone(), config.endpoint.clone());
        if let Some(client) = self.aws_clients.lock().unwrap().get(&key) {
            return Ok(client.clone());
        }
        let client = factory.create(config.clone()).await.map_err(|e| {
            log::warn!("failed to initialize aws kms decryptor region={} endpoint={} hasProfile={} hasStaticCredentials={}: {e:#}",
                config.region, config.endpoint, !config.profile.is_empty(), !config.access_key.is_empty());
            e
        })?;
        let mut clients = self.aws_clients.lock().unwrap();
        Ok(clients.entry(key).or_insert(client).clone())
    }
    async fn gcp(&self, config: GcpKmsConfig) -> Result<Arc<dyn GcpDecryptor>> {
        let Some(factory) = &self.gcp_factory else {
            log::warn!("gcp kms decryptor factory is nil");
            return Err(Error::configuration("gcp kms decryptor factory is nil").into());
        };
        let key = config.endpoint.clone();
        if let Some(client) = self.gcp_clients.lock().unwrap().get(&key) {
            return Ok(client.clone());
        }
        let client = factory.create(config.clone()).await.map_err(|e| {
            log::warn!("failed to initialize gcp kms decryptor endpoint={} hasCredentialsFile={} hasCredentialsJSON={}: {e:#}",
                config.endpoint, !config.credentials_file.is_empty(), !config.credentials_json.is_empty());
            e
        })?;
        let mut clients = self.gcp_clients.lock().unwrap();
        if let Some(existing) = clients.get(&key) {
            let _ = client.close();
            return Ok(existing.clone());
        }
        clients.insert(key, client.clone());
        Ok(client)
    }
    pub fn close(&self) {
        let mut clients = self.gcp_clients.lock().unwrap();
        for client in clients.values() {
            let _ = client.close();
        }
        clients.clear();
    }
}

#[async_trait::async_trait]
impl KmsClient for Client {
    async fn decrypt_master_key(
        &self,
        ciphertext: &[u8],
        key_id: &str,
        vendor: &str,
        region: &str,
        endpoint: &str,
    ) -> Result<Vec<u8>> {
        let normalized = vendor.trim().to_lowercase();
        let normalized = match normalized.as_str() {
            "aws-kms" => "aws",
            "gcp-kms" => "gcp",
            other => other,
        };
        let result = match normalized {
            "aws" => {
                let config = self.resolve_aws(region, endpoint);
                if config.region.is_empty() {
                    log::warn!(
                        "aws kms region is empty vendor={vendor} keyID={key_id} endpoint={}",
                        config.endpoint
                    );
                    return Err(Error::decode("aws kms region is empty").into());
                }
                match self.aws(config).await {
                    Ok(client) => client.decrypt(key_id, ciphertext).await,
                    Err(error) => Err(error),
                }
            }
            "gcp" => match self.gcp(self.resolve_gcp(endpoint)).await {
                Ok(client) => client.decrypt(key_id, ciphertext).await,
                Err(error) => Err(error),
            },
            _ => {
                log::warn!("unsupported KMS vendor vendor={vendor} normalizedVendor={normalized} keyID={key_id}");
                return Err(Error::decode(format!("unsupported KMS vendor: {vendor}")).into());
            }
        };
        result.map_err(|error| {
            log::warn!(
                "failed to decrypt master key via {normalized} kms keyID={key_id}: {error:#}"
            );
            Error::decoding(error)
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::encryption::KmsConfig;
    use std::sync::atomic::{AtomicUsize, Ordering};

    struct Fake {
        calls: Mutex<Vec<(String, Vec<u8>)>>,
        plaintext: Vec<u8>,
        closes: AtomicUsize,
    }
    impl Fake {
        fn new(plaintext: &[u8]) -> Arc<Self> {
            Arc::new(Self {
                calls: Mutex::default(),
                plaintext: plaintext.into(),
                closes: AtomicUsize::new(0),
            })
        }
        fn record(&self, id: &str, bytes: &[u8]) -> Vec<u8> {
            self.calls.lock().unwrap().push((id.into(), bytes.into()));
            self.plaintext.clone()
        }
    }
    #[async_trait::async_trait]
    impl AwsDecryptor for Fake {
        async fn decrypt(&self, id: &str, bytes: &[u8]) -> Result<Vec<u8>> {
            Ok(self.record(id, bytes))
        }
    }
    #[async_trait::async_trait]
    impl GcpDecryptor for Fake {
        async fn decrypt(&self, id: &str, bytes: &[u8]) -> Result<Vec<u8>> {
            Ok(self.record(id, bytes))
        }
        fn close(&self) -> Result<()> {
            self.closes.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }
    }
    struct AwsFn<F>(F);
    #[async_trait::async_trait]
    impl<F: Fn(AwsKmsConfig) -> Result<Arc<dyn AwsDecryptor>> + Send + Sync> AwsDecryptorFactory
        for AwsFn<F>
    {
        async fn create(&self, c: AwsKmsConfig) -> Result<Arc<dyn AwsDecryptor>> {
            (self.0)(c)
        }
    }
    struct GcpFn<F>(F);
    #[async_trait::async_trait]
    impl<F: Fn(GcpKmsConfig) -> Result<Arc<dyn GcpDecryptor>> + Send + Sync> GcpDecryptorFactory
        for GcpFn<F>
    {
        async fn create(&self, c: GcpKmsConfig) -> Result<Arc<dyn GcpDecryptor>> {
            (self.0)(c)
        }
    }
    fn config(aws: Option<AwsKmsConfig>, gcp: Option<GcpKmsConfig>) -> Config {
        Config {
            kms: Some(KmsConfig { aws, gcp }),
            ..Default::default()
        }
    }

    #[tokio::test]
    async fn original_kms_aws_uses_resolved_region_endpoint_and_caches_client() {
        let region = "us-west-2";
        let endpoint = "https://kms.us-west-2.amazonaws.com";
        let id = "arn:aws:kms:us-west-2:123456789012:key/abcd";
        let ciphertext = [1, 2, 3];
        let plaintext = [9, 8, 7];
        let fake = Fake::new(&plaintext);
        let calls = Arc::new(AtomicUsize::new(0));
        let (saved, count) = (fake.clone(), calls.clone());
        let factory = AwsFn(move |c: AwsKmsConfig| {
            count.fetch_add(1, Ordering::SeqCst);
            assert_eq!(c.region, region);
            assert_eq!(c.endpoint, endpoint);
            Ok(saved.clone() as Arc<dyn AwsDecryptor>)
        });
        let client = Client::with_factories(
            Some(Config {
                kms: None,
                ..Default::default()
            }),
            Some(Arc::new(factory)),
            None,
        )
        .unwrap();
        for _ in 0..2 {
            assert_eq!(
                client
                    .decrypt_master_key(&ciphertext, id, "aws-kms", region, endpoint)
                    .await
                    .unwrap(),
                plaintext
            );
            assert_eq!(
                fake.calls.lock().unwrap().last().unwrap(),
                &(id.into(), ciphertext.into())
            );
        }
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn original_kms_gcp_uses_resolved_endpoint_and_caches_client() {
        let endpoint = "cloudkms.googleapis.com:443";
        let id = "projects/p/locations/l/keyRings/r/cryptoKeys/k";
        let ciphertext = [4, 5, 6];
        let plaintext = [6, 5, 4];
        let fake = Fake::new(&plaintext);
        let calls = Arc::new(AtomicUsize::new(0));
        let (saved, count) = (fake.clone(), calls.clone());
        let factory = GcpFn(move |c: GcpKmsConfig| {
            count.fetch_add(1, Ordering::SeqCst);
            assert_eq!(c.endpoint, endpoint);
            Ok(saved.clone() as Arc<dyn GcpDecryptor>)
        });
        let client = Client::with_factories(
            Some(Config {
                kms: None,
                ..Default::default()
            }),
            None,
            Some(Arc::new(factory)),
        )
        .unwrap();
        for _ in 0..2 {
            assert_eq!(
                client
                    .decrypt_master_key(&ciphertext, id, "gcp-kms", "", endpoint)
                    .await
                    .unwrap(),
                plaintext
            );
            assert_eq!(
                fake.calls.lock().unwrap().last().unwrap(),
                &(id.into(), ciphertext.into())
            );
        }
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn original_kms_unknown_vendor_returns_error() {
        let client = Client::new(Some(Config {
            kms: None,
            ..Default::default()
        }))
        .unwrap();
        assert!(client
            .decrypt_master_key(&[1], "kid", "unknown", "r", "e")
            .await
            .is_err());
    }

    #[tokio::test]
    async fn original_kms_aws_config_overrides_region_endpoint_and_profile() {
        let cfg = config(
            Some(AwsKmsConfig {
                region: "override-region".into(),
                endpoint: "https://override.endpoint".into(),
                profile: "test-profile".into(),
                ..Default::default()
            }),
            Some(GcpKmsConfig::default()),
        );
        let factory = AwsFn(|c: AwsKmsConfig| {
            assert_eq!(c.region, "override-region");
            assert_eq!(c.endpoint, "https://override.endpoint");
            assert_eq!(c.profile, "test-profile");
            Ok(Fake::new(&[1]) as Arc<dyn AwsDecryptor>)
        });
        let client = Client::with_factories(Some(cfg), Some(Arc::new(factory)), None).unwrap();
        client
            .decrypt_master_key(&[1], "kid", "aws-kms", "meta-region", "meta-endpoint")
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn original_kms_gcp_config_overrides_endpoint_and_credentials() {
        let cfg = config(
            Some(AwsKmsConfig::default()),
            Some(GcpKmsConfig {
                endpoint: "override.gcp.endpoint:443".into(),
                credentials_file: "/tmp/creds.json".into(),
                credentials_json: String::new(),
            }),
        );
        let factory = GcpFn(|c: GcpKmsConfig| {
            assert_eq!(c.endpoint, "override.gcp.endpoint:443");
            assert_eq!(c.credentials_file, "/tmp/creds.json");
            assert_eq!(c.credentials_json, "");
            Ok(Fake::new(&[1]) as Arc<dyn GcpDecryptor>)
        });
        let client = Client::with_factories(Some(cfg), None, Some(Arc::new(factory))).unwrap();
        client
            .decrypt_master_key(&[1], "kid", "gcp-kms", "", "meta-endpoint")
            .await
            .unwrap();
    }

    #[test]
    fn original_new_client_validates_aws_static_credentials() {
        let cfg = config(
            Some(AwsKmsConfig {
                access_key: "ak".into(),
                ..Default::default()
            }),
            Some(GcpKmsConfig::default()),
        );
        assert!(Client::new(Some(cfg)).is_err());
    }

    #[test]
    fn original_new_client_validates_gcp_credentials_exclusive() {
        let cfg = config(
            Some(AwsKmsConfig::default()),
            Some(GcpKmsConfig {
                credentials_file: "/tmp/a.json".into(),
                credentials_json: "{}".into(),
                ..Default::default()
            }),
        );
        assert!(Client::new(Some(cfg)).is_err());
    }

    fn nil_factory_warning(gcp: bool) {
        let suffix = if gcp {
            "original_get_gcp_decryptor_nil_factory_logs_warn"
        } else {
            "original_get_aws_decryptor_nil_factory_logs_warn"
        };
        if std::env::var("TICDC_KMS_LOG_CHILD").ok().as_deref() != Some(suffix) {
            let result = std::process::Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    &format!("encryption::kms::tests::{suffix}"),
                    "--nocapture",
                    "--test-threads=1",
                ])
                .env("TICDC_KMS_LOG_CHILD", suffix)
                .output()
                .unwrap();
            assert!(
                result.status.success(),
                "{}",
                String::from_utf8_lossy(&result.stderr)
            );
            return;
        }
        struct Logger;
        static LOGS: Mutex<Vec<(log::Level, String)>> = Mutex::new(Vec::new());
        static LOGGER: Logger = Logger;
        impl log::Log for Logger {
            fn enabled(&self, _: &log::Metadata<'_>) -> bool {
                true
            }
            fn log(&self, r: &log::Record<'_>) {
                LOGS.lock().unwrap().push((r.level(), r.args().to_string()));
            }
            fn flush(&self) {}
        }
        log::set_logger(&LOGGER).unwrap();
        log::set_max_level(log::LevelFilter::Debug);
        let client = Client::with_factories(None, None, None).unwrap();
        tokio::runtime::Runtime::new().unwrap().block_on(async {
            if gcp {
                assert!(client.gcp(GcpKmsConfig::default()).await.is_err());
            } else {
                assert!(client.aws(AwsKmsConfig::default()).await.is_err());
            }
        });
        let expected = if gcp {
            "gcp kms decryptor factory is nil"
        } else {
            "aws kms decryptor factory is nil"
        };
        let logs = LOGS.lock().unwrap();
        let matches: Vec<_> = logs.iter().filter(|(_, text)| text == expected).collect();
        assert!(!matches.is_empty());
        assert!(matches.iter().all(|(level, _)| *level == log::Level::Warn));
    }
    #[test]
    fn original_get_aws_decryptor_nil_factory_logs_warn() {
        nil_factory_warning(false);
    }
    #[test]
    fn original_get_gcp_decryptor_nil_factory_logs_warn() {
        nil_factory_warning(true);
    }

    #[tokio::test]
    async fn cache_keys_keep_raw_endpoints_and_close_only_gcp_clients() {
        let aws_count = Arc::new(AtomicUsize::new(0));
        let gcp_count = Arc::new(AtomicUsize::new(0));
        let gcps = Arc::new(Mutex::new(Vec::new()));
        let count = aws_count.clone();
        let aws = AwsFn(move |_: AwsKmsConfig| {
            count.fetch_add(1, Ordering::SeqCst);
            Ok(Fake::new(&[1]) as Arc<dyn AwsDecryptor>)
        });
        let (count, saved) = (gcp_count.clone(), gcps.clone());
        let gcp = GcpFn(move |_: GcpKmsConfig| {
            count.fetch_add(1, Ordering::SeqCst);
            let d = Fake::new(&[2]);
            saved.lock().unwrap().push(d.clone());
            Ok(d as Arc<dyn GcpDecryptor>)
        });
        let client =
            Client::with_factories(None, Some(Arc::new(aws)), Some(Arc::new(gcp))).unwrap();
        for endpoint in ["host:443", "https://host:443"] {
            for vendor in [" AWS-KMS ", "aws"] {
                client
                    .decrypt_master_key(&[], "k", vendor, "r", endpoint)
                    .await
                    .unwrap();
            }
            for vendor in [" GCP ", "gcp-kms"] {
                client
                    .decrypt_master_key(&[], "k", vendor, "", endpoint)
                    .await
                    .unwrap();
            }
        }
        assert_eq!(aws_count.load(Ordering::SeqCst), 2);
        assert_eq!(gcp_count.load(Ordering::SeqCst), 2);
        client.close();
        client.close();
        assert!(gcps
            .lock()
            .unwrap()
            .iter()
            .all(|c| c.closes.load(Ordering::SeqCst) == 1));
        client
            .decrypt_master_key(&[], "k", "aws", "r", "host:443")
            .await
            .unwrap();
        client
            .decrypt_master_key(&[], "k", "gcp", "", "host:443")
            .await
            .unwrap();
        assert_eq!(aws_count.load(Ordering::SeqCst), 2);
        assert_eq!(gcp_count.load(Ordering::SeqCst), 3);
    }

    #[tokio::test]
    async fn concurrent_gcp_initialization_closes_only_discarded_duplicate() {
        struct Race {
            barrier: tokio::sync::Barrier,
            clients: Mutex<Vec<Arc<Fake>>>,
        }
        #[async_trait::async_trait]
        impl GcpDecryptorFactory for Race {
            async fn create(&self, _: GcpKmsConfig) -> Result<Arc<dyn GcpDecryptor>> {
                let client = Fake::new(&[1]);
                self.clients.lock().unwrap().push(client.clone());
                self.barrier.wait().await;
                Ok(client)
            }
        }
        let factory = Arc::new(Race {
            barrier: tokio::sync::Barrier::new(2),
            clients: Mutex::default(),
        });
        let client = Client::with_factories(None, None, Some(factory.clone())).unwrap();
        let (a, b) = tokio::join!(
            client.gcp(GcpKmsConfig::default()),
            client.gcp(GcpKmsConfig::default())
        );
        assert!(Arc::ptr_eq(&a.unwrap(), &b.unwrap()));
        assert_eq!(
            factory
                .clients
                .lock()
                .unwrap()
                .iter()
                .map(|c| c.closes.load(Ordering::SeqCst))
                .sum::<usize>(),
            1
        );
        client.close();
        assert!(factory
            .clients
            .lock()
            .unwrap()
            .iter()
            .all(|c| c.closes.load(Ordering::SeqCst) == 1));
    }

    #[tokio::test]
    async fn factory_errors_keep_sources_and_are_not_cached() {
        let count = Arc::new(AtomicUsize::new(0));
        let calls = count.clone();
        let factory = AwsFn(move |_: AwsKmsConfig| {
            calls.fetch_add(1, Ordering::SeqCst);
            Err(
                std::io::Error::new(std::io::ErrorKind::ConnectionRefused, "fixture refused")
                    .into(),
            )
        });
        let client = Client::with_factories(None, Some(Arc::new(factory)), None).unwrap();
        for _ in 0..2 {
            let error = client
                .decrypt_master_key(&[], "k", "aws", "region", "endpoint")
                .await
                .unwrap_err();
            assert_eq!(
                error.downcast_ref::<Error>().unwrap().native_code(),
                "CDC:ErrDecodeFailed"
            );
            assert!(error
                .chain()
                .any(|e| e.downcast_ref::<std::io::Error>().is_some()));
        }
        assert_eq!(count.load(Ordering::SeqCst), 2);
        let error = client
            .decrypt_master_key(&[], "k", "aws", "", "endpoint")
            .await
            .unwrap_err();
        assert_eq!(
            error.to_string(),
            "[CDC:ErrDecodeFailed]decode failed: aws kms region is empty"
        );
        assert_eq!(count.load(Ordering::SeqCst), 2);
    }

    #[test]
    fn credential_validation_covers_all_static_and_profile_combinations() {
        for bits in 0..16 {
            let field = |mask| {
                if bits & mask != 0 {
                    "fixture-value".into()
                } else {
                    String::new()
                }
            };
            let c = AwsKmsConfig {
                access_key: field(1),
                secret_access_key: field(2),
                session_token: field(4),
                profile: field(8),
                ..Default::default()
            };
            let expected = if bits & 7 != 0 && bits & 3 != 3 {
                Some("aws kms access-key and secret-access-key must be set together")
            } else if bits & 7 != 0 && bits & 8 != 0 {
                Some("aws kms profile and static credentials are mutually exclusive")
            } else {
                None
            };
            let result = Client::new(Some(config(Some(c), None)));
            if let Some(message) = expected {
                let error = result.err().unwrap();
                assert_eq!(
                    error.downcast_ref::<Error>().unwrap().native_code(),
                    "CDC:ErrEncryptionFailed"
                );
                assert!(error.to_string().ends_with(message));
            } else {
                assert!(result.is_ok());
            }
        }
        for c in [
            None,
            Some(Config {
                kms: None,
                ..Default::default()
            }),
            Some(config(None, None)),
        ] {
            assert!(Client::new(c).is_ok());
        }
    }

    #[tokio::test]
    async fn mock_roundtrips_empty_and_binary_keys_and_rejects_short_ciphertexts() {
        let client = MockKmsClient::new();
        for input in [vec![], vec![0, 255, 0, 128], (0..=255).collect()] {
            let ciphertext = client.encrypt_master_key(&input).unwrap();
            assert_eq!(ciphertext.len(), input.len() + 16);
            assert_eq!(
                client
                    .decrypt_master_key(&ciphertext, "ignored", "ignored", "", "")
                    .await
                    .unwrap(),
                input
            );
        }
        for length in 0..16 {
            let error = client
                .decrypt_master_key(&vec![0; length], "", "", "", "")
                .await
                .unwrap_err();
            assert_eq!(
                error.to_string(),
                "[CDC:ErrDecodeFailed]decode failed: ciphertext too short"
            );
        }
    }
}
