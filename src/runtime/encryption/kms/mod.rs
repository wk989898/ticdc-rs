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
mod tests;
