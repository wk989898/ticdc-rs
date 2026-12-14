//! Resolve role credentials independently of the S3 service endpoint.
use aws_config::{sts::AssumeRoleProvider, BehaviorVersion, SdkConfig};
use aws_sdk_glue::config::{timeout::TimeoutConfig, ProvideCredentials, Region};
use object_store::{aws::AwsCredential, CredentialProvider};
use std::{fmt, sync::Arc, time::Duration};

/// Both callers validate URI credential pairs before reaching this function.
/// The pinned Go S3-specific credential option takes precedence over RoleARN.
pub(crate) async fn credentials(
    role_arn: &str,
    external_id: &str,
    uri_key_pair: bool,
    region: &str,
) -> Option<Arc<dyn CredentialProvider<Credential = AwsCredential>>> {
    if role_arn.is_empty() || uri_key_pair {
        return None;
    }
    let sdk = aws_config::defaults(BehaviorVersion::latest())
        .region(Region::new(region.to_owned()))
        .timeout_config(
            TimeoutConfig::builder()
                .connect_timeout(Duration::from_secs(3))
                .operation_attempt_timeout(Duration::from_secs(5))
                .operation_timeout(Duration::from_secs(15))
                .build(),
        )
        .load()
        .await;
    Some(Arc::new(
        RoleCredentials::with_sdk(role_arn, external_id, &sdk).await,
    ))
}

struct RoleCredentials {
    provider: AssumeRoleProvider,
}

impl RoleCredentials {
    async fn with_sdk(role_arn: &str, external_id: &str, sdk: &SdkConfig) -> Self {
        let mut builder = AssumeRoleProvider::builder(role_arn).configure(sdk);
        if !external_id.is_empty() {
            builder = builder.external_id(external_id);
        }
        Self {
            provider: builder.build().await,
        }
    }
}

impl fmt::Debug for RoleCredentials {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("S3RoleCredentials")
    }
}

#[async_trait::async_trait]
impl CredentialProvider for RoleCredentials {
    type Credential = AwsCredential;

    async fn get_credential(&self) -> object_store::Result<Arc<AwsCredential>> {
        // Resolve on each signing request, as the pinned Go provider does.
        // No static snapshot or stale credential fallback survives a denial.
        let credential = self.provider.provide_credentials().await.map_err(|error| {
            object_store::Error::Generic {
                store: "S3",
                source: Box::new(error),
            }
        })?;
        Ok(Arc::new(AwsCredential {
            key_id: credential.access_key_id().into(),
            secret_key: credential.secret_access_key().into(),
            token: credential.session_token().map(str::to_owned),
        }))
    }
}

#[cfg(test)]
#[path = "role/tests.rs"]
mod tests;
