use anyhow::{bail, Context, Result};
use std::fmt;
use toml_edit::TableLike;

fn field_name(name: &str) -> String {
    // These are the two non-ASCII simple-fold members of ASCII letter classes.
    name.chars()
        .map(|c| match c {
            '\u{212a}' => 'k',
            '\u{017f}' => 's',
            _ => c.to_ascii_lowercase(),
        })
        .collect()
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Config {
    pub enable_encryption: bool,
    pub meta_refresh_interval: i64,
    pub meta_cache_ttl: i64,
    pub allow_degrade_on_error: bool,
    pub kms: Option<KmsConfig>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct KmsConfig {
    pub aws: Option<AwsKmsConfig>,
    pub gcp: Option<GcpKmsConfig>,
}

#[derive(Clone, Default, PartialEq, Eq)]
pub struct AwsKmsConfig {
    pub region: String,
    pub endpoint: String,
    pub profile: String,
    pub access_key: String,
    pub secret_access_key: String,
    pub session_token: String,
}

#[derive(Clone, Default, PartialEq, Eq)]
pub struct GcpKmsConfig {
    pub endpoint: String,
    pub credentials_file: String,
    pub credentials_json: String,
}

impl fmt::Debug for AwsKmsConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AwsKmsConfig")
            .field("region", &self.region)
            .field("endpoint", &self.endpoint)
            .field("profile", &self.profile)
            .field("access_key_present", &!self.access_key.is_empty())
            .field(
                "secret_access_key_present",
                &!self.secret_access_key.is_empty(),
            )
            .field("session_token_present", &!self.session_token.is_empty())
            .finish()
    }
}

impl fmt::Debug for GcpKmsConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("GcpKmsConfig")
            .field("endpoint", &self.endpoint)
            .field(
                "credentials_file_present",
                &!self.credentials_file.is_empty(),
            )
            .field(
                "credentials_json_present",
                &!self.credentials_json.is_empty(),
            )
            .finish()
    }
}

impl Default for Config {
    fn default() -> Self {
        Self {
            enable_encryption: false,
            meta_refresh_interval: 3_600_000_000_000,
            meta_cache_ttl: 3_600_000_000_000,
            allow_degrade_on_error: true,
            kms: Some(KmsConfig {
                aws: Some(AwsKmsConfig::default()),
                gcp: Some(GcpKmsConfig::default()),
            }),
        }
    }
}

impl Config {
    pub fn normalize(config: &mut Option<Self>) {
        config.get_or_insert_with(Self::default);
    }

    pub(crate) fn apply_toml(&mut self, table: &dyn TableLike) -> Result<()> {
        for (name, value) in table.iter() {
            match field_name(name).as_str() {
                "enable-encryption" => {
                    self.enable_encryption = value
                        .as_bool()
                        .context("enable-encryption must be a boolean")?;
                }
                "meta-refresh-interval" | "meta-cache-ttl" => {
                    let duration = crate::config_binding::parse_duration(
                        value
                            .as_str()
                            .context("encryption duration must be a string")?,
                    )
                    .map_err(anyhow::Error::msg)?;
                    if field_name(name) == "meta-refresh-interval" {
                        self.meta_refresh_interval = duration;
                    } else {
                        self.meta_cache_ttl = duration;
                    }
                }
                "allow-degrade-on-error" => {
                    self.allow_degrade_on_error = value
                        .as_bool()
                        .context("allow-degrade-on-error must be a boolean")?;
                }
                "kms" => self.kms.get_or_insert_with(Default::default).apply_toml(
                    value
                        .as_table_like()
                        .context("encryption kms must be a table")?,
                )?,
                _ => bail!("unsupported server config field encryption.{name}"),
            }
        }
        Ok(())
    }
}

impl KmsConfig {
    fn apply_toml(&mut self, table: &dyn TableLike) -> Result<()> {
        for (name, value) in table.iter() {
            let fields = value
                .as_table_like()
                .context("encryption KMS provider must be a table")?;
            match field_name(name).as_str() {
                "aws" => {
                    let config = self.aws.get_or_insert_with(Default::default);
                    for (field, value) in fields.iter() {
                        let target = match field_name(field).as_str() {
                            "region" => &mut config.region,
                            "endpoint" => &mut config.endpoint,
                            "profile" => &mut config.profile,
                            "access-key" => &mut config.access_key,
                            "secret-access-key" => &mut config.secret_access_key,
                            "session-token" => &mut config.session_token,
                            _ => {
                                bail!("unsupported server config field encryption.kms.aws.{field}")
                            }
                        };
                        *target = value
                            .as_str()
                            .context("AWS KMS config value must be a string")?
                            .into();
                    }
                }
                "gcp" => {
                    let config = self.gcp.get_or_insert_with(Default::default);
                    for (field, value) in fields.iter() {
                        let target = match field_name(field).as_str() {
                            "endpoint" => &mut config.endpoint,
                            "credentials-file" => &mut config.credentials_file,
                            "credentials-json" => &mut config.credentials_json,
                            _ => {
                                bail!("unsupported server config field encryption.kms.gcp.{field}")
                            }
                        };
                        *target = value
                            .as_str()
                            .context("GCP KMS config value must be a string")?
                            .into();
                    }
                }
                _ => bail!("unsupported server config field encryption.kms.{name}"),
            }
        }
        Ok(())
    }
}
