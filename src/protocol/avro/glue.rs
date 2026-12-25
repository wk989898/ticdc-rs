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

#[cfg(test)]
mod tests {
    use super::*;
    use aws_sdk_glue::config::retry::RetryConfig;
    use axum::{
        extract::State,
        http::{HeaderMap, StatusCode},
        routing::post,
        Json, Router,
    };
    use serde_json::json;
    use std::sync::{Arc, Mutex};

    #[derive(Default)]
    struct Observed {
        calls: Vec<(String, Value)>,
        subjects: HashMap<String, (Uuid, Value)>,
        versions: HashMap<Uuid, Value>,
        failed_registry: bool,
        failed_registration: bool,
        invalid_uuid: bool,
    }
    struct Harness {
        state: Arc<Mutex<Observed>>,
        client: Client,
        task: tokio::task::JoinHandle<()>,
    }
    impl Drop for Harness {
        fn drop(&mut self) {
            self.task.abort();
        }
    }
    async fn respond(
        State(state): State<Arc<Mutex<Observed>>>,
        headers: HeaderMap,
        input: axum::body::Bytes,
    ) -> (StatusCode, Json<Value>) {
        let input: Value = serde_json::from_slice(&input).unwrap();
        assert_eq!(headers["content-type"], "application/x-amz-json-1.1");
        assert_eq!(headers["x-amz-security-token"], "fixture-session-token");
        let authorization = headers["authorization"].to_str().unwrap();
        assert!(authorization.starts_with("AWS4-HMAC-SHA256 Credential=fixture-access/"));
        assert!(authorization.contains("/us-west-1/glue/aws4_request"));
        let action = headers["x-amz-target"]
            .to_str()
            .unwrap()
            .strip_prefix("AWSGlue.")
            .unwrap()
            .to_owned();
        let mut state = state.lock().unwrap();
        state.calls.push((action.clone(), input.clone()));
        let fail = || {
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({"__type":"InternalServiceException","Message":"fixture failure"})),
            )
        };
        let body = match action.as_str() {
            "GetRegistry" => {
                assert_eq!(
                    input,
                    json!({"RegistryId":{"RegistryName":"fixture-registry"}})
                );
                if state.failed_registry {
                    return fail();
                }
                json!({"RegistryName":"fixture-registry"})
            }
            "GetSchemaVersion" => {
                let schema = if let Some(id) = input["SchemaVersionId"].as_str() {
                    assert_eq!(input.as_object().unwrap().len(), 1);
                    state.versions.get(&Uuid::parse_str(id).unwrap()).cloned()
                } else {
                    assert_eq!(input["SchemaVersionNumber"], json!({"LatestVersion":true}));
                    assert_eq!(input["SchemaId"]["RegistryName"], "fixture-registry");
                    state
                        .subjects
                        .get(input["SchemaId"]["SchemaName"].as_str().unwrap())
                        .map(|(_, schema)| schema.clone())
                };
                let Some(schema) = schema else {
                    return (
                        StatusCode::BAD_REQUEST,
                        Json(json!({"__type":"EntityNotFoundException","Message":"schema absent"})),
                    );
                };
                json!({"SchemaDefinition":schema.to_string(),"DataFormat":"AVRO","Status":"AVAILABLE"})
            }
            "CreateSchema" | "RegisterSchemaVersion" => {
                if state.failed_registration {
                    return fail();
                }
                let subject = if action == "CreateSchema" {
                    assert_eq!(input["RegistryId"]["RegistryName"], "fixture-registry");
                    assert_eq!(input["DataFormat"], "AVRO");
                    assert_eq!(input["Compatibility"], "NONE");
                    input["SchemaName"].as_str().unwrap()
                } else {
                    assert_eq!(input["SchemaId"]["RegistryName"], "fixture-registry");
                    input["SchemaId"]["SchemaName"].as_str().unwrap()
                }
                .to_owned();
                let definition: Value =
                    serde_json::from_str(input["SchemaDefinition"].as_str().unwrap()).unwrap();
                let id = state
                    .subjects
                    .get(&subject)
                    .filter(|(_, schema)| schema == &definition)
                    .map(|(id, _)| *id)
                    .unwrap_or_else(|| Uuid::from_u128(state.versions.len() as u128 + 1));
                state.subjects.insert(subject, (id, definition.clone()));
                state.versions.insert(id, definition);
                json!({"SchemaVersionId":if state.invalid_uuid { "invalid-version-uuid".into() } else { id.to_string() }})
            }
            _ => panic!("unexpected Glue action {action}"),
        };
        (StatusCode::OK, Json(body))
    }
    impl Harness {
        async fn new() -> Self {
            let state = Arc::new(Mutex::new(Observed::default()));
            let app = Router::new()
                .route("/", post(respond))
                .with_state(state.clone());
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let endpoint = format!("http://{}", listener.local_addr().unwrap());
            let task = tokio::spawn(async move {
                axum::serve(listener, app).await.unwrap();
            });
            let config = aws_sdk_glue::config::Builder::new()
                .behavior_version(BehaviorVersion::latest())
                .region(Region::new("us-west-1"))
                .credentials_provider(Credentials::new(
                    "fixture-access",
                    "fixture-secret",
                    Some("fixture-session-token".into()),
                    None,
                    "fixture",
                ))
                .endpoint_url(endpoint)
                .retry_config(RetryConfig::disabled())
                .build();
            Self {
                state,
                client: Client::from_conf(config),
                task,
            }
        }
        async fn registry(&self) -> Registry {
            Registry::with_client("fixture-registry".into(), self.client.clone())
                .await
                .unwrap()
        }
        fn calls(&self) -> usize {
            self.state.lock().unwrap().calls.len()
        }
    }
    fn schema(name: &str) -> Value {
        json!({"type":"record","name":name,"fields":[{"name":"field1","type":"string"}]})
    }

    #[tokio::test]
    async fn glue_register_reuses_identical_definition_and_versions_changed_schema() {
        let harness = Harness::new().await;
        let registry = harness.registry().await;
        let first = registry
            .register("items-value", &schema("first"))
            .await
            .unwrap();
        assert_eq!(
            first,
            registry
                .register("items-value", &schema("first"))
                .await
                .unwrap()
        );
        assert_ne!(
            first,
            registry
                .register("items-value", &schema("second"))
                .await
                .unwrap()
        );
        let state = harness.state.lock().unwrap();
        assert_eq!(state.versions.len(), 2);
        assert_eq!(
            state
                .calls
                .iter()
                .filter(|(a, _)| a == "CreateSchema")
                .count(),
            1
        );
        assert_eq!(
            state
                .calls
                .iter()
                .filter(|(a, _)| a == "RegisterSchemaVersion")
                .count(),
            2
        );
    }

    #[tokio::test]
    async fn glue_lookup_uses_uuid_and_returns_the_registered_schema() {
        let harness = Harness::new().await;
        let registry = harness.registry().await;
        let expected = schema("lookup");
        let id = registry.register("items-value", &expected).await.unwrap();
        assert_eq!(registry.lookup(id).await.unwrap(), expected);
        let error = registry.lookup(Uuid::nil()).await.unwrap_err();
        assert!(crate::avro::unavailable(&error));
    }

    #[tokio::test]
    async fn glue_table_version_cache_skips_registry_calls_and_refreshes_changed_versions() {
        let harness = Harness::new().await;
        let registry = harness.registry().await;
        let first = registry
            .cached_or_register("items-value", 1, &schema("first"))
            .await
            .unwrap();
        let calls = harness.calls();
        assert_eq!(
            registry
                .cached_or_register("items-value", 1, &schema("ignored-on-cache-hit"))
                .await
                .unwrap(),
            first
        );
        assert_eq!(harness.calls(), calls);
        let next = registry
            .cached_or_register("items-value", 2, &schema("next"))
            .await
            .unwrap();
        assert_ne!(first, next);
        let calls = harness.calls();
        assert_eq!(
            registry
                .cached_or_register("items-value", 2, &schema("next"))
                .await
                .unwrap(),
            next
        );
        assert_eq!(harness.calls(), calls);
    }

    #[tokio::test]
    async fn glue_registry_type_and_initial_registry_check_match_the_reference() {
        let harness = Harness::new().await;
        let registry = crate::avro::Registry::Glue(harness.registry().await);
        assert_eq!(registry.registry_type(), "glue");
        harness.state.lock().unwrap().failed_registry = true;
        let result = Registry::with_client("fixture-registry".into(), harness.client.clone()).await;
        assert!(result.is_err());
        assert!(crate::avro::unavailable(&result.err().unwrap()));
    }

    #[test]
    fn glue_uuid_header_and_short_input_follow_the_original_wire_format() {
        let id = Uuid::parse_str("00010203-0405-0607-0809-0a0b0c0d0e0f").unwrap();
        let expected = vec![3, 0, 0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15];
        assert_eq!(crate::avro::SchemaId::Glue(id).header(), expected);
        assert_eq!(id_from_header(&expected).unwrap(), id);
        let error = id_from_header(&expected[..17]).unwrap_err();
        assert!(error.to_string().contains("CDC:ErrDecodeFailed"));
        assert!(!crate::avro::unavailable(&error));
        assert_eq!(
            crate::avro::SchemaId::Confluent(42).header(),
            vec![0, 0, 0, 0, 42]
        );
    }

    #[tokio::test]
    async fn glue_failed_registration_and_invalid_ids_do_not_poison_the_cache() {
        let harness = Harness::new().await;
        let registry = harness.registry().await;
        harness.state.lock().unwrap().failed_registration = true;
        let error = registry
            .cached_or_register("items-value", 1, &schema("retry"))
            .await
            .unwrap_err();
        assert!(crate::avro::unavailable(&error));
        harness.state.lock().unwrap().failed_registration = false;
        harness.state.lock().unwrap().invalid_uuid = true;
        let error = registry
            .cached_or_register("items-value", 1, &schema("retry"))
            .await
            .unwrap_err();
        assert!(error.to_string().contains("CDC:ErrEncodeFailed"));
        assert!(!crate::avro::unavailable(&error));
        harness.state.lock().unwrap().invalid_uuid = false;
        registry
            .cached_or_register("items-value", 1, &schema("retry"))
            .await
            .unwrap();
        assert_eq!(registry.cache.lock().await.len(), 1);
    }

    #[test]
    fn glue_configuration_preserves_default_credentials_and_redacts_debug_output() {
        let mut config = Config {
            registry_name: "fixture".into(),
            region: "us-west-1".into(),
            ..Default::default()
        };
        config.validate().unwrap();
        assert!(config.no_credentials());
        config.access_key = "fixture-access-key".into();
        assert!(config.validate().is_err());
        config.secret_access_key = "fixture-secret-key".into();
        config.token = "fixture-session-value".into();
        config.validate().unwrap();
        assert!(!config.no_credentials());
        let debug = format!("{config:?}");
        for secret in [&config.access_key, &config.secret_access_key, &config.token] {
            assert!(!debug.contains(secret));
        }
    }

    #[tokio::test]
    async fn glue_encoder_wraps_pinned_go_avro_payloads_with_registered_uuid_headers() {
        use crate::mq::routing_tests::{fixture, table, values, TS};
        use base64::{engine::general_purpose::STANDARD, Engine};
        let harness = Harness::new().await;
        let reference = fixture();
        let table = table(&reference);
        let config = crate::avro::Config {
            glue: Some(Config {
                registry_name: "fixture-registry".into(),
                region: "us-west-1".into(),
                ..Default::default()
            }),
            extension: true,
            watermark: true,
            decimal: "string".into(),
            unsigned: "string".into(),
            ..Default::default()
        };
        config.validate().unwrap();
        let encoder = crate::avro::Encoder {
            cfg: config,
            registry: crate::avro::Registry::Glue(harness.registry().await),
        };
        let (after, before) = values("INSERT");
        let message = encoder
            .row_values(
                "route.SourceDB.items",
                &table,
                TS,
                after.as_deref(),
                before.as_deref(),
                None,
                1024 * 1024,
                None,
            )
            .await
            .unwrap();
        let case = reference["cases"]
            .as_array()
            .unwrap()
            .iter()
            .find(|c| c["protocol"] == "avro" && c["kind"] == "INSERT")
            .unwrap();
        let original_key = STANDARD.decode(case["key"].as_str().unwrap()).unwrap();
        let original_value = STANDARD.decode(case["value"].as_str().unwrap()).unwrap();
        assert_eq!(&message.key[18..], &original_key[5..]);
        assert_eq!(&message.value[18..], &original_value[5..]);
        let state = harness.state.lock().unwrap();
        for (bytes, schema) in [
            (&message.key, &reference["schemas"][0]["schema"]),
            (&message.value, &reference["schemas"][1]["schema"]),
        ] {
            assert_eq!(&bytes[..2], &[3, 0]);
            assert_eq!(
                state.versions.get(&id_from_header(bytes).unwrap()),
                Some(schema)
            );
        }
    }

    #[test]
    fn native_glue_config_projection_and_public_model_preserve_credential_boundaries() {
        let replica = json!({"sink":{"kafka_config":{"glue_schema_registry_config":{
            "registry_name":"fixture","region":"us-west-1","access_key":"fixture-access-key",
            "secret_access_key":"fixture-secret-key","token":"fixture-session-value"
        }}}});
        let mut config = crate::avro::Config::default();
        config.apply_replica(&replica).unwrap();
        assert!(config.registry.is_empty());
        assert_eq!(config.glue.as_ref().unwrap().registry_name, "fixture");
        config.registry = "http://registry:8081".into();
        assert!(config.validate().is_err());
        let feed = crate::native_create::Feed {
            ordered_transactions: false,
            sink_uri: "kafka://localhost/events?protocol=avro".into(),
            downstream: None,
            replica: replica.clone(),
            created_at: "2026-01-01T00:00:00Z".into(),
            gid: crate::native_create::Gid { low: 1, high: 2 },
            epoch: None,
            creator_version: None,
        };
        let public =
            crate::native_create::model(&feed, "fixture", 1, 1, &json!({"state":"stopped"}));
        let masked = &public["config"]["sink"]["kafka_config"]["glue_schema_registry_config"];
        for name in ["access_key", "secret_access_key", "token"] {
            assert!(
                masked.get(name).is_none(),
                "credential exposed in public API: {name}"
            );
        }
        assert_eq!(masked["registry_name"], "fixture");
        assert_eq!(feed.replica, replica);
    }
}
