//! Immutable external messages, published before their Kafka references.
mod reader;
use crate::compat::collections::BTreeMap;
use crate::{compat::uri::Uri, message::Message};
use anyhow::{ensure, Context, Result};
use base64::{engine::general_purpose::STANDARD, Engine};
use object_store::{
    path::Path as ObjectPath, Attribute, Attributes, ObjectStore, PutMode, PutOptions,
};
pub use reader::Reader;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::{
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
                crate::filter::simple_lowercase(&key.replace('_', "-")).into_owned(),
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
                let get = |name: &str| dest.options.get(name).map_or("", String::as_str);
                crate::gcs::Config::new(get("endpoint"), get("predefined-acl"))?;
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
                    let config = crate::gcs::Config::new(get("endpoint"), get("predefined-acl"))?;
                    let builder = config.builder(&bucket, get("credentials-file")).await?;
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
                        // Azure appends the container as a new path segment. Preserve
                        // an emulator account path without introducing a double slash.
                        builder =
                            builder.with_endpoint(url.as_str().trim_end_matches('/').to_owned());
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
/// Object stores used by both data files and redo archives. Retain the
/// native URI decoding and credential selection used for claim-check.
pub(crate) async fn cloud_store(uri: &str) -> Result<(Arc<dyn ObjectStore>, String, Attributes)> {
    let spec = Spec {
        storage_uri: uri.to_owned(),
        raw_value: true,
    };
    ensure!(
        matches!(destination(uri)?.scheme.as_str(), "gcs" | "azure"),
        "expected GCS or Azure Blob"
    );
    match Backend::open(&spec).await? {
        Backend::Object {
            store,
            prefix,
            attributes,
        } => Ok((store, prefix, attributes)),
        _ => anyhow::bail!("expected an object store"),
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
mod tests {
    use super::*;
    use crate::large_message::{Compression, TooLarge, RECORD_OVERHEAD};
    use std::io::Read;

    fn decode(bytes: &[u8], compression: Compression) -> Value {
        let raw = match compression {
            Compression::None => bytes.to_vec(),
            Compression::Snappy => snap::raw::Decoder::new().decompress_vec(bytes).unwrap(),
            Compression::Lz4 => {
                let mut raw = Vec::new();
                lz4_flex::frame::FrameDecoder::new(bytes)
                    .read_to_end(&mut raw)
                    .unwrap();
                raw
            }
        };
        let mut value: Value = serde_json::from_slice(&raw).unwrap();
        value["ts"] = json!(0);
        if value["_tidb"]["claimCheckLocation"].is_string() {
            value["_tidb"]["claimCheckLocation"] = json!("$CLAIM");
        }
        value
    }
    fn object_value(bytes: &[u8], raw: bool) -> Vec<u8> {
        if raw {
            return bytes.to_vec();
        }
        let value: Value = serde_json::from_slice(bytes).unwrap();
        assert!(value["key"].is_null());
        STANDARD.decode(value["value"].as_str().unwrap()).unwrap()
    }
    fn directory() -> PathBuf {
        let root = std::env::var_os("TMPDIR")
            .map(PathBuf::from)
            .unwrap_or_else(std::env::temp_dir)
            .join(format!("rust-claim-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir(&root).unwrap();
        root
    }
    #[tokio::test]
    async fn objects_raw_values_references_and_error_publication_order() {
        let data: Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/canal-claim-native.json"
        ))
        .unwrap();
        assert_eq!(data["cases"].as_array().unwrap().len(), 324);
        let root = directory();
        for (number, case) in data["cases"].as_array().unwrap().iter().enumerate() {
            let method: Compression = serde_json::from_value(case["compression"].clone()).unwrap();
            let spec = Spec {
                storage_uri: format!("file://{}", root.display()),
                raw_value: case["raw_value"].as_bool().unwrap(),
            };
            let table = crate::codec::Table::from_value_mode(
                &data["tables"][case["mode"].as_str().unwrap()],
                "large",
                "items",
                true,
            )
            .unwrap();
            let config = crate::canal::Config {
                enable_tidb_extension: true,
                large_message: Some(crate::large_message::Spec {
                    compression: method,
                    handle_key_only: false,
                    claim_check: Some(spec.clone()),
                }),
                ..Default::default()
            };
            let limit = case["limit"].as_u64().unwrap() as usize;
            let message = crate::canal::row(
                &table,
                470232271403876354,
                case["after"].as_array().map(Vec::as_slice),
                case["before"].as_array().map(Vec::as_slice),
                &config,
                limit,
            )
            .unwrap();
            assert_eq!(
                message.claim.is_some(),
                case.get("object").is_some(),
                "case {number}"
            );
            if let Some(claim) = &message.claim {
                assert!(valid_name(&claim.name));
                assert_eq!(
                    uuid::Uuid::parse_str(&claim.name[..36])
                        .unwrap()
                        .get_version(),
                    Some(uuid::Version::Random)
                );
                assert_eq!(claim.location, spec.location(&claim.name).unwrap());
                assert_eq!(
                    decode(&object_value(&claim.bytes, spec.raw_value), method),
                    case["full_expected"],
                    "object {number}"
                );
                let native_object = STANDARD.decode(case["object"].as_str().unwrap()).unwrap();
                assert_eq!(
                    decode(&object_value(&native_object, spec.raw_value), method),
                    case["full_expected"]
                );
                let publisher = Publisher::open(spec).await.unwrap();
                publisher.publish(claim).await.unwrap();
                assert_eq!(
                    tokio::fs::read(root.join(&claim.name)).await.unwrap(),
                    claim.bytes
                );
            }
            let checked = crate::canal::check_reference(&message, limit);
            assert_eq!(checked.is_err(), case["error"] == true, "case {number}");
            if let Err(error) = checked {
                assert!(error.is::<TooLarge>());
                assert!(message.claim.is_some());
            } else {
                assert!(message.value.len() + RECORD_OVERHEAD <= limit);
                let mut expected = case["expected"].clone();
                if expected["_tidb"]["claimCheckLocation"].is_string() {
                    expected["_tidb"]["claimCheckLocation"] = json!("$CLAIM");
                }
                assert_eq!(
                    decode(&message.value, method),
                    expected,
                    "reference {number}"
                );
            }
        }
        assert!(!std::fs::read_dir(&root).unwrap().any(|e| e
            .unwrap()
            .file_name()
            .to_string_lossy()
            .ends_with(".pending")));
        std::fs::remove_dir_all(root).unwrap();
    }
    #[test]
    fn native_backend_uri_and_legacy_large_policy_bindings() {
        let data: Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/canal-claim-native.json"
        ))
        .unwrap();
        for case in data["uris"].as_array().unwrap() {
            let spec = Spec {
                storage_uri: case["raw"].as_str().unwrap().into(),
                raw_value: false,
            };
            let expected = case["location"].as_str().unwrap().replace(
                data["cwd"].as_str().unwrap(),
                std::env::current_dir().unwrap().to_str().unwrap(),
            );
            assert_eq!(
                spec.location("11111111-1111-4111-8111-111111111111.json")
                    .unwrap(),
                expected,
                "{case}"
            );
        }
        let legacy = json!({"compression":"snappy","handle_key_only":true});
        let spec: crate::large_message::Spec = serde_json::from_value(legacy.clone()).unwrap();
        assert_eq!(serde_json::to_value(spec).unwrap(), legacy);
    }
    #[tokio::test]
    #[ignore = "requires a disposable S3 bucket via TEST_CLAIM_S3_URI"]
    async fn real_s3_claim_publication_is_conditional_and_preserves_native_bytes() {
        let storage_uri = std::env::var("TEST_CLAIM_S3_URI").unwrap();
        for raw_value in [false, true] {
            let spec = Spec {
                storage_uri: storage_uri.clone(),
                raw_value,
            };
            let publisher = Publisher::open(spec.clone()).await.unwrap();
            let mut claim = spec
                .prepare(&Message {
                    key: Vec::new(),
                    value: b"complete compressed message bytes".to_vec(),
                    claim: None,
                    tombstone: false,
                    ..Default::default()
                })
                .unwrap();
            publisher.publish(&claim).await.unwrap();
            publisher.publish(&claim).await.unwrap();
            let Backend::Object { store, prefix, .. } = &publisher.backend else {
                panic!("not S3")
            };
            let path = ObjectPath::parse(if prefix.is_empty() {
                claim.name.clone()
            } else {
                format!("{prefix}/{}", claim.name)
            })
            .unwrap();
            let stored = store.get(&path).await.unwrap().bytes().await.unwrap();
            assert_eq!(stored.as_ref(), claim.bytes);
            assert!(!claim.location.contains('?'));
            if !raw_value {
                let wrapper: Value = serde_json::from_slice(&stored).unwrap();
                assert!(wrapper["key"].is_null());
                assert_eq!(
                    STANDARD.decode(wrapper["value"].as_str().unwrap()).unwrap(),
                    b"complete compressed message bytes"
                );
            }
            claim.bytes = b"must never replace a published object".to_vec();
            assert!(publisher.publish(&claim).await.is_err());
            assert_eq!(
                store.get(&path).await.unwrap().bytes().await.unwrap(),
                stored
            );
            // Keep these objects in the owned test bucket for independent inspection.
        }
    }
    #[tokio::test]
    async fn publication_is_idempotent_and_never_replaces_an_existing_reference() {
        let root = directory();
        let spec = Spec {
            storage_uri: format!("file://{}", root.display()),
            raw_value: true,
        };
        let publisher = Publisher::open(spec.clone()).await.unwrap();
        let mut claim = spec
            .prepare(&Message {
                key: Vec::new(),
                value: b"complete original message".to_vec(),
                claim: None,
                tombstone: false,
                ..Default::default()
            })
            .unwrap();
        publisher.publish(&claim).await.unwrap();
        publisher.publish(&claim).await.unwrap();
        claim.bytes = b"a different message".to_vec();
        assert!(publisher.publish(&claim).await.is_err());
        assert_eq!(
            std::fs::read(root.join(&claim.name)).unwrap(),
            b"complete original message"
        );
        assert_eq!(std::fs::read_dir(&root).unwrap().count(), 1);
        std::fs::remove_dir_all(root).unwrap();
    }
}
