//! TiDB BR S3 URI extraction used by native redo. Keep the original URI for
//! archive identity; backend options follow ParseBackend, rather than URL forms.
use crate::{filter::go_lowercase, go_uri::Uri};
use anyhow::{ensure, Context, Result};
use axum::http::{Method, Request};
use object_store::{
    aws::{AmazonS3Builder, AwsAuthorizer, S3ConditionalPut},
    client::HttpRequestBody,
    ClientOptions, RetryConfig,
};
use serde::Serialize;
use std::{collections::BTreeMap, time::Duration};

#[path = "role.rs"]
mod role;
pub(crate) use role::credentials as role_credentials;

#[derive(Default, Serialize)]
pub(crate) struct Config {
    pub bucket: String,
    pub prefix: String,
    endpoint: String,
    region: String,
    provider: String,
    path_style: bool,
    access_key: String,
    secret_access_key: String,
    session_token: String,
    pub storage_class: String,
    sse: String,
    sse_kms_key_id: String,
    acl: String,
    role_arn: String,
    external_id: String,
}
impl Config {
    pub(crate) fn identity(&self) -> Result<Vec<u8>> {
        Ok(serde_json::to_vec(&(
            "s3",
            &self.endpoint,
            &self.bucket,
            &self.prefix,
        ))?)
    }
    pub fn parse(raw: &str) -> Result<Self> {
        // BR ParseRawURL preserves '+', including in query values.
        let uri = Uri::parse(&raw.replace('+', "%2B"))?;
        ensure!(
            uri.scheme == "s3" && !uri.host.is_empty(),
            "S3 bucket is required"
        );
        let mut options = BTreeMap::new();
        for (key, values) in &uri.query {
            let Ok(key) = std::str::from_utf8(key) else {
                continue;
            };
            let key = go_lowercase(&key.replace('_', "-")).into_owned();
            if !matches!(
                key.as_str(),
                "endpoint"
                    | "region"
                    | "provider"
                    | "force-path-style"
                    | "use-accelerate-endpoint"
                    | "access-key"
                    | "secret-access-key"
                    | "session-token"
                    | "storage-class"
                    | "sse"
                    | "sse-kms-key-id"
                    | "acl"
                    | "role-arn"
                    | "external-id"
            ) {
                continue;
            }
            if let Some(value) = values.first() {
                let value =
                    if matches!(key.as_str(), "force-path-style" | "use-accelerate-endpoint") {
                        String::from_utf8_lossy(value).into_owned()
                    } else {
                        String::from_utf8(value.clone())?
                    };
                options.insert(key, value);
            }
        }
        let take = |key: &str| options.get(key).cloned().unwrap_or_default();
        let boolean = |key: &str, default| match options.get(key).map(String::as_str) {
            Some("1" | "t" | "T" | "TRUE" | "true" | "True") => true,
            Some("0" | "f" | "F" | "FALSE" | "false" | "False") => false,
            _ => default,
        };
        let provider = take("provider");
        let path_style = boolean("force-path-style", true)
            && !matches!(provider.as_str(), "alibaba" | "netease")
            && !boolean("use-accelerate-endpoint", false);
        let endpoint = take("endpoint");
        let config = Self {
            bucket: String::from_utf8(uri.host)?,
            prefix: String::from_utf8(uri.path)?.trim_matches('/').into(),
            endpoint: endpoint.strip_suffix('/').unwrap_or(&endpoint).into(),
            region: take("region"),
            provider,
            path_style,
            access_key: take("access-key"),
            secret_access_key: take("secret-access-key"),
            session_token: take("session-token"),
            storage_class: take("storage-class"),
            sse: take("sse"),
            sse_kms_key_id: take("sse-kms-key-id"),
            acl: take("acl"),
            role_arn: take("role-arn"),
            external_id: take("external-id"),
        };
        if !config.endpoint.is_empty() {
            let endpoint = Uri::parse(&config.endpoint)?;
            ensure!(
                !endpoint.scheme.is_empty() && !endpoint.host.is_empty(),
                "invalid S3 endpoint"
            );
        }
        ensure!(
            config.access_key.is_empty() == config.secret_access_key.is_empty(),
            "S3 credentials must be supplied together"
        );
        Ok(config)
    }
    pub fn supported(&self) -> Result<()> {
        // object_store escapes or normalizes noncanonical segments. Reject
        // them rather than redirecting a BR prefix to a different object key.
        let path = object_store::path::Path::parse(&self.prefix)?;
        ensure!(
            path.as_ref() == self.prefix,
            "noncanonical S3 prefix is not yet supported"
        );
        ensure!(
            self.acl.is_empty(),
            "explicit S3 ACL is not yet implemented"
        );
        ensure!(
            matches!(self.sse.as_str(), "" | "AES256" | "aws:kms"),
            "unsupported S3 server-side encryption"
        );
        ensure!(
            self.sse_kms_key_id.is_empty() || self.sse == "aws:kms",
            "S3 KMS key requires sse=aws:kms"
        );
        Ok(())
    }
}

pub(crate) fn validate(raw: &str) -> Result<()> {
    Config::parse(raw)?.supported()
}

pub(crate) async fn builder(raw: &str) -> Result<(AmazonS3Builder, Config)> {
    let config = Config::parse(raw)?;
    config.supported()?;
    let mut builder = if config.access_key.is_empty() {
        AmazonS3Builder::from_env()
    } else {
        // A URI credential pair is a complete provider. Do not inherit an
        // unrelated AWS_SESSION_TOKEN or web-identity configuration.
        AmazonS3Builder::new()
            .with_access_key_id(&config.access_key)
            .with_secret_access_key(&config.secret_access_key)
    };
    if !config.access_key.is_empty() && !config.session_token.is_empty() {
        builder = builder.with_token(&config.session_token);
    }
    if let Some(credentials) = role_credentials(
        &config.role_arn,
        &config.external_id,
        !config.access_key.is_empty(),
        if config.region.is_empty() {
            "us-east-1"
        } else {
            &config.region
        },
    )
    .await
    {
        builder = builder.with_credentials(credentials);
    }
    builder = builder
        .with_bucket_name(&config.bucket)
        .with_region(if config.region.is_empty() {
            "us-east-1"
        } else {
            &config.region
        })
        .with_allow_http(true)
        .with_virtual_hosted_style_request(!config.path_style)
        .with_conditional_put(S3ConditionalPut::ETagMatch)
        .with_client_options(
            ClientOptions::new()
                .with_allow_http(true)
                .with_timeout(Duration::from_secs(15)),
        )
        .with_retry(RetryConfig {
            max_retries: 2,
            retry_timeout: Duration::from_secs(20),
            ..Default::default()
        });
    if !config.endpoint.is_empty() {
        builder = builder.with_endpoint(&config.endpoint);
    }
    if !config.sse.is_empty() {
        builder = builder.with_config("aws_server_side_encryption".parse()?, &config.sse);
    }
    if !config.sse_kms_key_id.is_empty() {
        builder = builder.with_config("aws_sse_kms_key_id".parse()?, &config.sse_kms_key_id);
    }
    if matches!(config.provider.as_str(), "" | "aws") {
        let store = builder.clone().build()?;
        let credentials = store.credentials().get_credential().await?;
        let mut endpoint = reqwest::Url::parse(if config.endpoint.is_empty() {
            "https://s3.amazonaws.com"
        } else {
            &config.endpoint
        })?;
        if config.path_style {
            endpoint
                .path_segments_mut()
                .map_err(|_| anyhow::anyhow!("invalid S3 endpoint"))?
                .pop_if_empty()
                .push(&config.bucket);
        } else {
            endpoint.set_host(Some(&format!(
                "{}.{}",
                config.bucket,
                endpoint.host_str().context("S3 endpoint host")?
            )))?;
        }
        let mut request = Request::builder()
            .method(Method::HEAD)
            .uri(endpoint.as_str())
            .body(HttpRequestBody::empty())?;
        let initial = if config.region.is_empty() {
            "us-east-1"
        } else {
            &config.region
        };
        AwsAuthorizer::new(&credentials, "s3", initial).authorize(&mut request, None);
        let response = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .timeout(Duration::from_secs(15))
            .build()?
            .request(Method::HEAD, endpoint)
            .headers(request.headers().clone())
            .send()
            .await?;
        let region = response
            .headers()
            .get("x-amz-bucket-region")
            .map(|v| v.to_str())
            .transpose()?
            .filter(|s| !s.is_empty());
        ensure!(
            response.status().is_success() || region.is_some(),
            "S3 bucket region discovery failed: {}",
            response.status()
        );
        let detected = region.unwrap_or("us-east-1");
        ensure!(
            config.region.is_empty() || config.region == detected,
            "S3 bucket and configured region differ"
        );
        builder = builder.with_region(detected);
    }
    Ok((builder, config))
}

/// Cleanup is idempotent; retry only transport/service failures for this
/// private probe object. Conditional publication writes keep their original
/// no-retry behavior, and permission failures still fail the probe immediately.
pub(crate) async fn remove_probe(
    store: &dyn object_store::ObjectStore,
    path: &object_store::path::Path,
) -> object_store::Result<()> {
    let mut retries = 0;
    loop {
        match store.delete(path).await {
            Ok(()) | Err(object_store::Error::NotFound { .. }) => return Ok(()),
            Err(object_store::Error::Generic { .. }) if retries < 2 => {
                retries += 1;
                tokio::time::sleep(Duration::from_millis(50 * retries)).await;
            }
            Err(error) => return Err(error),
        }
    }
}

#[cfg(test)]
mod tests;
