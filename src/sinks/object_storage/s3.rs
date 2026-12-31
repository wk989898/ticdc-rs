//! Shared S3 URI validation and credential-provider/client defaults.
use anyhow::{ensure, Context, Result};
use object_store::{
    aws::{AmazonS3Builder, S3ConditionalPut},
    path::Path as ObjectPath,
    ClientOptions, RetryConfig,
};
use std::time::Duration;
pub(crate) fn native_option(key: &str) -> bool {
    matches!(
        key,
        "provider"
            | "access-key"
            | "secret-access-key"
            | "session-token"
            | "role-arn"
            | "external-id"
            | "storage-class"
            | "sse"
            | "sse-kms-key-id"
            | "use-accelerate-endpoint"
            | "acl"
    )
}

pub(crate) fn validate(uri: &str) -> Result<()> {
    Config::parse(uri)?;
    Ok(())
}
#[derive(Debug)]
struct Config {
    bucket: String,
    prefix: String,
    endpoint: Option<String>,
    region: Option<String>,
    allow_http: bool,
    path_style: bool,
    native_options: bool,
}
impl Config {
    fn parse(uri: &str) -> Result<Self> {
        let url = reqwest::Url::parse(uri)?;
        ensure!(
            url.scheme() == "s3"
                && url.username().is_empty()
                && url.password().is_none()
                && url.fragment().is_none()
                && url.port().is_none(),
            "S3 URI requires s3:// without credentials or fragment"
        );
        let bucket = url
            .host_str()
            .filter(|s| !s.is_empty())
            .context("S3 bucket is required")?
            .to_string();
        let prefix = ObjectPath::from_url_path(url.path())?.to_string();
        let mut config = Self {
            bucket,
            prefix,
            endpoint: None,
            region: None,
            allow_http: false,
            path_style: true,
            native_options: false,
        };
        let mut http = false;
        let mut seen = std::collections::HashSet::new();
        for (key, value) in url.query_pairs() {
            ensure!(seen.insert(key.to_string()), "duplicate S3 option {key}");
            match key.as_ref() {
                "endpoint" => {
                    let endpoint = reqwest::Url::parse(&value)?;
                    ensure!(
                        matches!(endpoint.scheme(), "http" | "https")
                            && endpoint.username().is_empty()
                            && endpoint.password().is_none()
                            && endpoint.query().is_none()
                            && endpoint.fragment().is_none(),
                        "invalid S3 endpoint"
                    );
                    http = endpoint.scheme() == "http";
                    config.endpoint = Some(value.to_string());
                }
                "region" => config.region = Some(value.to_string()),
                "allow-http" => config.allow_http = value.parse()?,
                "force-path-style" => config.path_style = value.parse()?,
                key if native_option(key) => config.native_options = true,
                _ => anyhow::bail!("unsupported S3 option {key}"),
            }
        }
        ensure!(
            config.allow_http || !http,
            "HTTP S3 endpoints require allow-http=true"
        );
        if config.native_options {
            crate::s3_native::validate(uri)?;
        }
        Ok(config)
    }
}

pub(crate) async fn builder(
    uri: &str,
) -> Result<(AmazonS3Builder, String, object_store::Attributes)> {
    let config = Config::parse(uri)?;
    let mut attributes = object_store::Attributes::new();
    if config.native_options {
        let (builder, native) = crate::s3_native::builder_with_http(uri, config.allow_http).await?;
        if !native.storage_class.is_empty() {
            attributes.insert(
                object_store::Attribute::StorageClass,
                native.storage_class.into(),
            );
        }
        return Ok((builder, native.prefix, attributes));
    }
    let mut builder = AmazonS3Builder::from_env()
        .with_bucket_name(config.bucket)
        .with_allow_http(config.allow_http)
        .with_virtual_hosted_style_request(!config.path_style)
        .with_conditional_put(S3ConditionalPut::ETagMatch)
        .with_client_options(
            ClientOptions::new()
                .with_allow_http(config.allow_http)
                .with_timeout(Duration::from_secs(15)),
        )
        .with_retry(RetryConfig {
            max_retries: 2,
            retry_timeout: Duration::from_secs(20),
            ..Default::default()
        });
    if let Some(endpoint) = config.endpoint {
        builder = builder.with_endpoint(endpoint);
    }
    if let Some(region) = config.region {
        builder = builder.with_region(region);
    }
    Ok((builder, config.prefix, attributes))
}
