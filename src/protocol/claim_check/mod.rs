//! Immutable external messages, published before their Kafka references.
mod reader;
use crate::{go_uri::Uri, message::Message};
use anyhow::{ensure, Context, Result};
use base64::{engine::general_purpose::STANDARD, Engine};
use object_store::{
    path::Path as ObjectPath, Attribute, Attributes, ObjectStore, PutMode, PutOptions,
};
pub use reader::Reader;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::{
    collections::BTreeMap,
    ffi::OsString,
    os::unix::ffi::OsStringExt,
    path::{Component, Path, PathBuf},
    sync::Arc,
    time::Duration,
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio_stream::StreamExt;

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Spec {
    pub storage_uri: String,
    pub raw_value: bool,
}
struct Destination {
    base: String,
    path: String,
    scheme: String,
    local: Option<PathBuf>,
    options: BTreeMap<String, String>,
}
fn destination(raw: &str) -> Result<Destination> {
    ensure!(!raw.is_empty(), "claim-check storage URI is empty");
    let uri = Uri::parse(&raw.replace('+', "%2B"))?;
    let options = uri
        .query
        .iter()
        .filter_map(|(key, values)| {
            let key = String::from_utf8(key.clone()).ok()?;
            Some((
                crate::filter::go_lowercase(&key.replace('_', "-")).into_owned(),
                values.first()?.clone(),
            ))
        })
        .map(|(key, value)| Ok((key, String::from_utf8(value)?)))
        .collect::<Result<BTreeMap<_, _>>>()?;
    let path = String::from_utf8(uri.path.clone()).context("claim-check path is not UTF-8")?;
    let bucket = String::from_utf8(uri.host.clone())?;
    let scheme = match uri.scheme.as_str() {
        "" | "local" | "file" => "file",
        "gs" | "gcs" => "gcs",
        "azure" | "azblob" => "azure",
        "s3" => "s3",
        "noop" => "noop",
        other => anyhow::bail!("claim-check storage backend is not implemented: {other}"),
    }
    .to_owned();
    if scheme == "file" {
        let (local, display) = if uri.scheme.is_empty() {
            let mut absolute = std::env::current_dir()?;
            absolute.push(raw);
            let mut clean = PathBuf::new();
            for part in absolute.components() {
                match part {
                    Component::CurDir => {}
                    Component::ParentDir => {
                        clean.pop();
                    }
                    p => clean.push(p.as_os_str()),
                }
            }
            let display = clean.to_string_lossy().into_owned();
            (clean, display)
        } else {
            ensure!(!uri.path.is_empty(), "claim-check file path is empty");
            (PathBuf::from(OsString::from_vec(uri.path)), path)
        };
        return Ok(Destination {
            base: format!("file://{display}"),
            path: String::new(),
            scheme,
            local: Some(local),
            options,
        });
    }
    if scheme == "noop" {
        return Ok(Destination {
            base: "noop:///".into(),
            path: String::new(),
            scheme,
            local: None,
            options,
        });
    }
    ensure!(
        !bucket.is_empty(),
        "claim-check bucket/container is required"
    );
    let prefix = path.trim_matches('/').to_owned();
    ensure!(
        ObjectPath::parse(&prefix)?.as_ref() == prefix,
        "noncanonical claim-check object prefix is not implemented"
    );
    Ok(Destination {
        base: format!("{scheme}://{bucket}/{prefix}"),
        path: prefix,
        scheme,
        local: None,
        options,
    })
}
impl Spec {
    pub fn validate(&self) -> Result<()> {
        let dest = destination(&self.storage_uri)?;
        match dest.scheme.as_str() {
            "s3" => crate::s3_native::validate(&self.storage_uri)?,
            "gcs" => {
                for name in ["endpoint", "predefined-acl"] {
                    ensure!(
                        dest.options.get(name).is_none_or(String::is_empty),
                        "claim-check GCS option is not implemented: {name}"
                    );
                }
            }
            "azure" => {
                for name in ["encryption-key", "encryption-scope"] {
                    ensure!(
                        dest.options.get(name).is_none_or(String::is_empty),
                        "claim-check Azure option is not implemented: {name}"
                    );
                }
                ensure!(
                    std::env::var("AZURE_ENCRYPTION_KEY")
                        .unwrap_or_default()
                        .is_empty(),
                    "claim-check Azure encryption key is not implemented"
                );
            }
            _ => {}
        }
        Ok(())
    }
    pub fn location(&self, name: &str) -> Result<String> {
        ensure!(valid_name(name), "invalid claim-check object name");
        let base = destination(&self.storage_uri)?.base;
        Ok(format!(
            "{}/{name}",
            base.strip_suffix('/').unwrap_or(&base)
        ))
    }
    pub fn prepare(&self, full: &Message) -> Result<Claim> {
        let name = format!("{}.json", uuid::Uuid::new_v4());
        let bytes = if self.raw_value {
            full.value.clone()
        } else {
            serde_json::to_vec(
                &json!({"key":if full.key.is_empty() {Value::Null} else {json!(STANDARD.encode(&full.key))},"value":STANDARD.encode(&full.value)}),
            )?
        };
        Ok(Claim {
            location: self.location(&name)?,
            name,
            bytes,
        })
    }
}
fn valid_name(name: &str) -> bool {
    name.strip_suffix(".json")
        .is_some_and(|s| uuid::Uuid::parse_str(s).is_ok_and(|id| id.hyphenated().to_string() == s))
}
pub struct Claim {
    pub name: String,
    pub location: String,
    pub bytes: Vec<u8>,
}
enum Backend {
    File(PathBuf),
    Object {
        store: Arc<dyn ObjectStore>,
        prefix: String,
        attributes: Attributes,
    },
    Noop,
}
pub struct Publisher {
    spec: Spec,
    backend: Backend,
}
impl Backend {
    async fn open(spec: &Spec) -> Result<Self> {
        spec.validate()?;
        let dest = destination(&spec.storage_uri)?;
        let mut attributes = Attributes::new();
        let options = &dest.options;
        let get = |name: &str| options.get(name).map(String::as_str).unwrap_or("");
        let backend = if let Some(local) = dest.local {
            tokio::fs::create_dir_all(&local).await?;
            ensure!(
                tokio::fs::metadata(&local).await?.is_dir(),
                "claim-check path is not a directory"
            );
            Backend::File(local)
        } else if dest.scheme == "noop" {
            Backend::Noop
        } else {
            let uri = Uri::parse(&spec.storage_uri.replace('+', "%2B"))?;
            let bucket = String::from_utf8(uri.host.clone())?;
            let store: Arc<dyn ObjectStore> = match dest.scheme.as_str() {
                "s3" => {
                    let (builder, config) = crate::s3_native::builder(&spec.storage_uri).await?;
                    if !config.storage_class.is_empty() {
                        attributes.insert(Attribute::StorageClass, config.storage_class.into());
                    }
                    Arc::new(builder.build()?)
                }
                "gcs" => {
                    let file = get("credentials-file");
                    let mut builder = object_store::gcp::GoogleCloudStorageBuilder::from_env()
                        .with_bucket_name(bucket);
                    if !file.is_empty() {
                        let raw = tokio::fs::read_to_string(file).await?;
                        let mut value: Value = serde_json::from_str(&raw)?;
                        if value["type"] == "service_account" {
                            value.as_object_mut().unwrap().remove("disable_oauth");
                            value.as_object_mut().unwrap().remove("gcs_base_url");
                            builder = builder.with_service_account_key(value.to_string());
                        } else {
                            builder = builder.with_application_credentials(file);
                        }
                    }
                    if !get("storage-class").is_empty() {
                        attributes.insert(
                            Attribute::StorageClass,
                            get("storage-class").to_string().into(),
                        );
                    }
                    Arc::new(builder.build()?)
                }
                "azure" => {
                    let account = if get("account-name").is_empty() {
                        std::env::var("AZURE_STORAGE_ACCOUNT").unwrap_or_default()
                    } else {
                        get("account-name").to_string()
                    };
                    let explicit = !get("account-name").is_empty()
                        && (!get("account-key").is_empty() || !get("sas-token").is_empty());
                    let mut builder = (if explicit {
                        object_store::azure::MicrosoftAzureBuilder::new()
                    } else {
                        object_store::azure::MicrosoftAzureBuilder::from_env()
                    })
                    .with_account(&account)
                    .with_container_name(bucket)
                    .with_allow_http(true);
                    let endpoint = get("endpoint");
                    if !endpoint.is_empty() {
                        let mut url = reqwest::Url::parse(endpoint)?;
                        let sas = url.query().unwrap_or_default().to_owned();
                        url.set_query(None);
                        builder = builder.with_endpoint(url.to_string());
                        if !get("account-name").is_empty() && !get("sas-token").is_empty() {
                            builder = builder.with_sas_authorization(
                                reqwest::Url::parse(&format!("http://placeholder/?{sas}"))?
                                    .query_pairs()
                                    .map(|(k, v)| (k.into_owned(), v.into_owned()))
                                    .collect::<Vec<_>>(),
                            );
                        }
                    } else if !get("account-name").is_empty() && !get("sas-token").is_empty() {
                        builder = builder.with_sas_authorization(
                            reqwest::Url::parse(&format!(
                                "http://placeholder/?{}",
                                get("sas-token").trim_start_matches('?')
                            ))?
                            .query_pairs()
                            .map(|(k, v)| (k.into_owned(), v.into_owned()))
                            .collect::<Vec<_>>(),
                        );
                    }
                    if !get("account-key").is_empty() && get("sas-token").is_empty() {
                        builder = builder.with_access_key(get("account-key"));
                    }
                    if !explicit {
                        if let Ok(key) = std::env::var("AZURE_STORAGE_KEY") {
                            builder = builder.with_access_key(key);
                        }
                    }
                    if !get("access-tier").is_empty() {
                        attributes.insert(
                            Attribute::StorageClass,
                            get("access-tier").to_string().into(),
                        );
                    }
                    Arc::new(builder.build()?)
                }
                _ => unreachable!(),
            };
            Backend::Object {
                store,
                prefix: dest.path,
                attributes,
            }
        };
        Ok(backend)
    }
}
impl Publisher {
    pub async fn open(spec: Spec) -> Result<Self> {
        let backend = Backend::open(&spec).await?;
        Ok(Self { spec, backend })
    }
    pub async fn publish(&self, claim: &Claim) -> Result<()> {
        ensure!(
            self.spec.location(&claim.name)? == claim.location,
            "claim-check reference differs from its bound storage"
        );
        crate::failpoints::value("ticdc-rs/claim/BeforePublish").await;
        match &self.backend {
            Backend::File(root) => publish_file(root, claim).await?,
            Backend::Object {
                store,
                prefix,
                attributes,
            } => {
                let path = ObjectPath::parse(if prefix.is_empty() {
                    claim.name.clone()
                } else {
                    format!("{prefix}/{}", claim.name)
                })?;
                let options = PutOptions {
                    mode: PutMode::Create,
                    attributes: attributes.clone(),
                    ..Default::default()
                };
                let result = tokio::time::timeout(
                    Duration::from_secs(30),
                    store.put_opts(&path, claim.bytes.clone().into(), options),
                )
                .await?;
                match result {
                    Ok(_) => {}
                    Err(object_store::Error::AlreadyExists { .. }) => {
                        let saved = store.get(&path).await?.bytes().await?;
                        ensure!(
                            saved.as_ref() == claim.bytes,
                            "immutable claim-check object differs"
                        );
                    }
                    Err(error) => return Err(error.into()),
                }
            }
            Backend::Noop => {}
        }
        crate::failpoints::value("ticdc-rs/claim/AfterPublish").await;
        Ok(())
    }
}
async fn publish_file(root: &Path, claim: &Claim) -> Result<()> {
    let temporary = root.join(format!(".{}.{}.pending", claim.name, uuid::Uuid::new_v4()));
    let result = async {
        let mut file = tokio::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&temporary)
            .await?;
        file.write_all(&claim.bytes).await?;
        file.sync_all().await?;
        drop(file);
        crate::failpoints::value("ticdc-rs/claim/AfterFileSync").await;
        match tokio::fs::hard_link(&temporary, root.join(&claim.name)).await {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {
                ensure!(
                    tokio::fs::read(root.join(&claim.name)).await? == claim.bytes,
                    "immutable claim-check file differs"
                );
            }
            Err(error) => return Err(error.into()),
        }
        tokio::fs::File::open(root).await?.sync_all().await?;
        Ok(())
    }
    .await;
    let _ = tokio::fs::remove_file(&temporary).await;
    result
}

#[cfg(test)]
mod tests;
