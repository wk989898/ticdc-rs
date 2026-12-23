//! AWS Glue registry operations use the official SDK credential chain, request
//! signing, endpoint resolution and retries. Only the Avro registry policy and
//! TiCDC's UUID envelope are implemented here.
use super::registry::error;
use anyhow::{ensure, Result};
use aws_config::BehaviorVersion;
use aws_sdk_glue::{
    config::{Credentials, Region},
    types::{Compatibility, DataFormat, RegistryId, SchemaId, SchemaVersionNumber},
    Client,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{collections::HashMap, future::Future, time::Duration};
use uuid::Uuid;

#[derive(Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(default, deny_unknown_fields)]
pub struct Config {
    pub registry_name: String,
    pub region: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub access_key: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub secret_access_key: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub token: String,
}
impl std::fmt::Debug for Config {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("GlueConfig")
            .field("registry_name", &self.registry_name)
            .field("region", &self.region)
            .field(
                "credentials",
                &if self.no_credentials() {
                    "default chain"
                } else {
                    "configured"
                },
            )
            .finish()
    }
}
impl Config {
    pub fn validate(&self) -> Result<()> {
        ensure!(
            !self.registry_name.is_empty(),
            "Glue registry-name is empty"
        );
        ensure!(!self.region.is_empty(), "Glue region is empty");
        ensure!(
            self.access_key.is_empty() || !self.secret_access_key.is_empty(),
            "Glue access-key and secret-access-key must be set together"
        );
        Ok(())
    }
    fn no_credentials(&self) -> bool {
        self.access_key.is_empty() && self.secret_access_key.is_empty() && self.token.is_empty()
    }
}

pub struct Registry {
    client: Client,
    name: String,
    pub(super) cache: tokio::sync::Mutex<HashMap<String, super::registry::Entry>>,
}

#[cfg(test)]
pub(super) fn id_from_header(header: &[u8]) -> Result<Uuid> {
    ensure!(
        header.len() >= 18,
        "[CDC:ErrDecodeFailed]Glue schema header is too short"
    );
    Ok(Uuid::from_slice(&header[2..18])?)
}

async fn call<T, E: std::fmt::Display>(
    operation: &str,
    future: impl Future<Output = std::result::Result<T, E>>,
) -> Result<T> {
    tokio::time::timeout(Duration::from_secs(30), future)
        .await
        .map_err(|_| error(format!("Glue {operation} timed out")))?
        .map_err(|e| error(format!("Glue {operation} failed: {e}")))
}

#[cfg(test)]
#[path = "glue/tests.rs"]
mod tests;

impl Registry {
    pub async fn open(config: &Config) -> Result<Self> {
        config.validate()?;
        let mut loader = aws_config::defaults(BehaviorVersion::latest());
        if !config.no_credentials() {
            loader = loader
                .region(Region::new(config.region.clone()))
                .credentials_provider(Credentials::new(
                    config.access_key.clone(),
                    config.secret_access_key.clone(),
                    (!config.token.is_empty()).then(|| config.token.clone()),
                    None,
                    "ticdc-glue",
                ));
        }
        // As in the reference implementation, the default AWS configuration
        // resolves its own region and refreshes credentials when none are set.
        let sdk = loader.load().await;
        Self::with_client(config.registry_name.clone(), Client::new(&sdk)).await
    }

    pub(super) async fn with_client(name: String, client: Client) -> Result<Self> {
        call(
            "GetRegistry",
            client
                .get_registry()
                .registry_id(RegistryId::builder().registry_name(&name).build())
                .send(),
        )
        .await?;
        Ok(Self {
            client,
            name,
            cache: Default::default(),
        })
    }

    fn schema(&self, subject: &str) -> SchemaId {
        SchemaId::builder()
            .registry_name(&self.name)
            .schema_name(subject)
            .build()
    }

    #[cfg(test)]
    pub(super) async fn register(&self, subject: &str, definition: &Value) -> Result<Uuid> {
        self.register_definition(subject, &serde_json::to_string(definition)?)
            .await
    }

    pub(super) async fn register_definition(
        &self,
        subject: &str,
        definition: &str,
    ) -> Result<Uuid> {
        let lookup = tokio::time::timeout(
            Duration::from_secs(30),
            self.client
                .get_schema_version()
                .schema_id(self.schema(subject))
                .schema_version_number(SchemaVersionNumber::builder().latest_version(true).build())
                .send(),
        )
        .await
        .map_err(|_| error("Glue GetSchemaVersion timed out"))?;
        let exists = match lookup {
            Ok(_) => true,
            Err(e)
                if e.as_service_error()
                    .is_some_and(|e| e.is_entity_not_found_exception()) =>
            {
                false
            }
            Err(e) => return Err(error(format!("Glue GetSchemaVersion failed: {e}"))),
        };
        let id = if exists {
            let result = call(
                "RegisterSchemaVersion",
                self.client
                    .register_schema_version()
                    .schema_id(self.schema(subject))
                    .schema_definition(definition)
                    .send(),
            )
            .await?;
            result.schema_version_id().map(str::to_owned)
        } else {
            let result = call(
                "CreateSchema",
                self.client
                    .create_schema()
                    .registry_id(RegistryId::builder().registry_name(&self.name).build())
                    .schema_name(subject)
                    .data_format(DataFormat::Avro)
                    .compatibility(Compatibility::None)
                    .schema_definition(definition)
                    .send(),
            )
            .await?;
            result.schema_version_id().map(str::to_owned)
        };
        let id = id.ok_or_else(|| error("Glue schema registration returned no version UUID"))?;
        Uuid::parse_str(&id).map_err(|_| {
            anyhow::anyhow!(
                "[CDC:ErrEncodeFailed]Glue schema registration returned an invalid version UUID"
            )
        })
    }

    #[cfg(test)]
    pub(super) async fn cached_or_register(
        &self,
        subject: &str,
        version: u64,
        definition: &Value,
    ) -> Result<Uuid> {
        if let Some(entry) = self
            .cache
            .lock()
            .await
            .get(subject)
            .filter(|e| e.version == version)
            .cloned()
        {
            if let super::SchemaId::Glue(id) = entry.id {
                return Ok(id);
            }
        }
        let codec = std::sync::Arc::new(
            super::Codec::parse(&serde_json::to_string(definition)?).map_err(error)?,
        );
        let id = self.register(subject, definition).await?;
        self.cache.lock().await.insert(
            subject.into(),
            super::registry::Entry {
                version,
                id: super::SchemaId::Glue(id),
                codec,
            },
        );
        Ok(id)
    }

    #[allow(dead_code)]
    pub(super) async fn lookup(&self, id: Uuid) -> Result<Value> {
        serde_json::from_str(&self.lookup_definition(id).await?).map_err(error)
    }

    pub(super) async fn lookup_definition(&self, id: Uuid) -> Result<String> {
        let result = call(
            "GetSchemaVersion",
            self.client
                .get_schema_version()
                .schema_version_id(id.to_string())
                .send(),
        )
        .await?;
        let definition = result
            .schema_definition()
            .ok_or_else(|| error("Glue schema lookup returned no definition"))?;
        Ok(definition.into())
    }
}
