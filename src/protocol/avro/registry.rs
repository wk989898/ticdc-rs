use super::Codec;
use anyhow::{ensure, Context, Result};
use serde_json::{json, Value};
use std::{collections::HashMap, sync::Arc, time::Duration};

#[derive(Debug)]
pub struct Error(String);
impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "[CDC:ErrAvroSchemaAPIError]{}", self.0)
    }
}
impl std::error::Error for Error {}
pub(super) fn error(e: impl std::fmt::Display) -> anyhow::Error {
    Error(e.to_string()).into()
}

pub(super) async fn http_request(
    client: &reqwest::Client,
    request: reqwest::Request,
) -> Result<reqwest::Response> {
    let budget = request
        .timeout()
        .copied()
        .unwrap_or(Duration::from_secs(30))
        .min(Duration::from_secs(30));
    let deadline = tokio::time::Instant::now() + budget;
    let mut delay = Duration::from_millis(500);
    loop {
        let attempt = request
            .try_clone()
            .context("Avro HTTP request body is not replayable")?;
        let result = tokio::time::timeout_at(deadline, client.execute(attempt)).await;
        match result {
            Ok(Ok(response)) => return Ok(response),
            Err(_) => return Err(error("HTTP request timed out")),
            Ok(Err(cause)) => {
                if tokio::time::Instant::now() + delay >= deadline {
                    return Err(error(cause));
                }
                tokio::time::sleep(delay).await;
                delay = delay.mul_f64(1.5).min(Duration::from_secs(30));
            }
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SchemaId {
    Confluent(i32),
    Glue(uuid::Uuid),
}
impl SchemaId {
    pub fn envelope(&self, value: &[u8]) -> Vec<u8> {
        let mut output = self.header();
        output.extend_from_slice(value);
        output
    }
    pub fn header(&self) -> Vec<u8> {
        match self {
            Self::Confluent(id) => {
                let mut result = crate::message::buffer::take(128);
                result.push(0);
                result.extend(id.to_be_bytes());
                result
            }
            Self::Glue(id) => {
                let mut result = crate::message::buffer::take(128);
                result.extend([3, 0]);
                result.extend(id.as_bytes());
                result
            }
        }
    }
    pub fn from_header(bytes: &[u8], glue: bool) -> Result<(Self, usize)> {
        if glue {
            ensure!(
                bytes.len() >= 18,
                "[CDC:ErrDecodeFailed]Glue schema header is too short"
            );
            Ok((Self::Glue(uuid::Uuid::from_slice(&bytes[2..18])?), 18))
        } else {
            ensure!(
                bytes.len() >= 5,
                "[CDC:ErrDecodeFailed]Confluent schema header is too short"
            );
            Ok((
                Self::Confluent(i32::from_be_bytes(bytes[1..5].try_into()?)),
                5,
            ))
        }
    }
}
#[derive(Clone)]
pub(super) struct Entry {
    pub version: u64,
    pub id: SchemaId,
    pub codec: Arc<Codec>,
}
type Cache = tokio::sync::Mutex<HashMap<String, Entry>>;

fn compact(definition: &str) -> Result<String> {
    let _: Value = serde_json::from_str(definition).map_err(error)?;
    let mut output = Vec::with_capacity(definition.len());
    let (mut quoted, mut escaped) = (false, false);
    for byte in definition.bytes() {
        if quoted {
            output.push(byte);
            if escaped {
                escaped = false;
            } else if byte == b'\\' {
                escaped = true;
            } else if byte == b'"' {
                quoted = false;
            }
        } else if byte == b'"' {
            quoted = true;
            output.push(byte);
        } else if !matches!(byte, b' ' | b'\n' | b'\r' | b'\t') {
            output.push(byte);
        }
    }
    Ok(String::from_utf8(output)?)
}

pub enum Registry {
    Confluent(Confluent),
    Glue(super::glue::Registry),
}
impl Registry {
    pub fn registry_type(&self) -> &'static str {
        match self {
            Self::Confluent(_) => "confluent",
            Self::Glue(_) => "glue",
        }
    }
    fn cache(&self) -> &Cache {
        match self {
            Self::Confluent(registry) => &registry.cache,
            Self::Glue(registry) => &registry.cache,
        }
    }
    pub async fn open(url: &str) -> Result<Self> {
        Ok(Self::Confluent(Confluent::open(url).await?))
    }
    pub async fn from_config(config: &super::Config) -> Result<Self> {
        match &config.glue {
            Some(glue) => Ok(Self::Glue(super::glue::Registry::open(glue).await?)),
            None => Self::open(&config.registry).await,
        }
    }
    pub async fn register_schema(&self, subject: &str, definition: &str) -> Result<SchemaId> {
        match self {
            Self::Confluent(registry) => registry
                .register(subject, definition)
                .await
                .map(SchemaId::Confluent),
            Self::Glue(registry) => registry
                .register_definition(subject, definition)
                .await
                .map(SchemaId::Glue),
        }
    }
    async fn cached(&self, subject: &str, version: u64) -> Option<Entry> {
        self.cache()
            .lock()
            .await
            .get(subject)
            .filter(|e| e.version == version)
            .cloned()
    }
    pub async fn cached_or_register<F>(
        &self,
        subject: &str,
        version: u64,
        generate: F,
    ) -> Result<(Arc<Codec>, SchemaId)>
    where
        F: FnOnce() -> Result<String>,
    {
        if let Some(entry) = self.cached(subject, version).await {
            return Ok((entry.codec, entry.id));
        }
        self.register_and_cache(subject, version, &generate()?)
            .await
    }
    async fn register_and_cache(
        &self,
        subject: &str,
        version: u64,
        definition: &str,
    ) -> Result<(Arc<Codec>, SchemaId)> {
        let codec = Arc::new(Codec::parse(definition).map_err(error)?);
        let id = self.register_schema(subject, codec.text()).await?;
        self.cache().lock().await.insert(
            subject.into(),
            Entry {
                version,
                id: id.clone(),
                codec: codec.clone(),
            },
        );
        Ok((codec, id))
    }
    pub async fn register(&self, subject: &str, version: u64, schema: &Value) -> Result<SchemaId> {
        // Tables sharing a topic can have the same update timestamp (including
        // zero). The envelope ID must describe the actual projected fields.
        if let Some(entry) = self.cached(subject, version).await {
            if entry.codec.schema() == schema {
                return Ok(entry.id);
            }
        }
        Ok(self
            .register_and_cache(subject, version, &serde_json::to_string(schema)?)
            .await?
            .1)
    }
    pub async fn lookup(&self, subject: &str, id: &SchemaId) -> Result<Arc<Codec>> {
        if let Some(entry) = self
            .cache()
            .lock()
            .await
            .get(subject)
            .filter(|e| &e.id == id)
            .cloned()
        {
            return Ok(entry.codec);
        }
        let definition = match (self, id) {
            (Self::Confluent(registry), SchemaId::Confluent(id)) => registry.lookup(*id).await?,
            (Self::Glue(registry), SchemaId::Glue(id)) => registry.lookup_definition(*id).await?,
            _ => return Err(error("schema ID belongs to a different registry type")),
        };
        let codec = Arc::new(Codec::parse(&definition).map_err(error)?);
        self.cache().lock().await.insert(
            subject.into(),
            Entry {
                version: 0,
                id: id.clone(),
                codec: codec.clone(),
            },
        );
        Ok(codec)
    }
    #[cfg(test)]
    pub async fn clear(&self, subject: &str) -> Result<()> {
        // The pinned manager deletes the remote subject without invalidating
        // the local version/codec cache. Glue ClearRegistry is a no-op.
        match self {
            Self::Confluent(registry) => registry.clear(subject).await,
            Self::Glue(_) => Ok(()),
        }
    }
}

pub struct Confluent {
    client: reqwest::Client,
    url: String,
    cache: Cache,
}
impl Confluent {
    pub async fn open(url: &str) -> Result<Self> {
        let client = reqwest::Client::builder()
            .timeout(Duration::from_secs(30))
            .build()?;
        let url = url.trim_end_matches('/').to_owned();
        let response = client
            .get(&url)
            .send()
            .await
            .map_err(|e| error(e.without_url()))?;
        // A failed request can return the same empty object as a healthy registry.
        ensure!(
            response.status() == reqwest::StatusCode::OK,
            Error(format!(
                "schema registry connectivity check returned HTTP {}",
                response.status().as_u16()
            ))
        );
        let body = response.bytes().await.map_err(|e| error(e.without_url()))?;
        ensure!(
            body.as_ref() == b"{}",
            Error("schema registry connectivity check returned invalid response".into())
        );
        Ok(Self {
            client,
            url,
            cache: Default::default(),
        })
    }
    fn subject(subject: &str) -> Result<String> {
        let encoded = reqwest::Url::parse("http://registry/")?
            .query_pairs_mut()
            .append_pair("", subject)
            .finish()
            .query()
            .context("encoded Avro subject")?
            .trim_start_matches('=')
            .into();
        Ok(encoded)
    }
    async fn register(&self, subject: &str, definition: &str) -> Result<i32> {
        let request = self.client.post(format!("{}/subjects/{}/versions", self.url, Self::subject(subject)?))
            .header("Content-Type", "application/vnd.schemaregistry.v1+json")
            .header("Accept", "application/vnd.schemaregistry.v1+json, application/vnd.schemaregistry+json, application/json")
            .json(&json!({"schema":compact(definition)?})).build().map_err(error)?;
        let response = http_request(&self.client, request).await?;
        let status = response.status().as_u16();
        ensure!(
            status == 200,
            Error(format!("register schema failed with status {status}"))
        );
        let value: Value = response.json().await.map_err(error)?;
        value["id"]
            .as_i64()
            .and_then(|n| i32::try_from(n).ok())
            .filter(|n| *n != 0)
            .ok_or_else(|| error("register schema returned invalid id"))
    }
    async fn lookup(&self, id: i32) -> Result<String> {
        let request = self.client.get(format!("{}/schemas/ids/{id}", self.url))
            .header("Accept", "application/vnd.schemaregistry.v1+json, application/vnd.schemaregistry+json, application/json")
            .build().map_err(error)?;
        let response = http_request(&self.client, request).await?;
        let status = response.status().as_u16();
        ensure!(status != 404, Error("Schema not found in Registry".into()));
        ensure!(
            status == 200,
            Error(format!("query schema failed with status {status}"))
        );
        let result: Value = response.json().await.map_err(error)?;
        result["schema"]
            .as_str()
            .map(str::to_owned)
            .ok_or_else(|| error("schema lookup returned no schema"))
    }
    #[cfg(test)]
    async fn clear(&self, subject: &str) -> Result<()> {
        let request = self
            .client
            .delete(format!("{}/subjects/{}", self.url, Self::subject(subject)?))
            .build()
            .map_err(error)?;
        let response = http_request(&self.client, request).await?;
        let status = response.status().as_u16();
        ensure!(
            matches!(status, 200 | 404),
            Error(format!("clear registry failed with status {status}"))
        );
        Ok(())
    }
}
