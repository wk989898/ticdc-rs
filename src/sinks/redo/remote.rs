//! Conditional S3 publication. Only root-reachable index records are committed;
//! native .log files are promoted from private blobs after that publication.
use super::{
    archive::{self, Meta},
    codec, msgpack,
};
use crate::compat::collections::{BTreeMap, BTreeSet};
use anyhow::{ensure, Context, Result};
use object_store::{
    path::Path as ObjectPath, Attribute, Attributes, GetOptions, ObjectMeta, ObjectStore, PutMode,
    PutMultipartOptions, PutOptions, UpdateVersion,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicBool, AtomicU64, Ordering},
        Arc,
    },
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::{sync::Mutex, task::JoinHandle};
use tokio_stream::StreamExt;

const CONTROL: &str = "_ticdc_rs/control.json";
const LIMIT: usize = 64 << 20;
const INDEX_PAGE_BYTES: usize = 4 << 20;
const TTL: u64 = 60;
fn now() -> Result<u64> {
    Ok(SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs())
}
fn hash(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}
fn stage(name: &str) -> String {
    format!("_ticdc_rs/data/{}.bin", hash(name.as_bytes()))
}
// Azure and GCS can list a bare ETag and return the same value in
// quotes in the HTTP response. Keep using the listed tag for If-Match.
// Only strip one balanced pair when checking the downloaded object.
fn opaque_etag(tag: &str) -> Option<&str> {
    let value = tag
        .strip_prefix('"')
        .and_then(|s| s.strip_suffix('"'))
        .unwrap_or(tag);
    (!value.is_empty() && value != "*" && !value.contains('"')).then_some(value)
}

fn valid_name(name: &str) -> bool {
    Path::new(name).file_name().and_then(|n| n.to_str()) == Some(name)
        && name.starts_with("ticdc-rs_")
        && name.ends_with(".log")
}

#[derive(Clone, Debug)]
pub struct Location {
    pub uri: String,
    pub root: PathBuf,
    pub s3: bool,
    client: Arc<tokio::sync::OnceCell<Arc<Client>>>,
    reader_owner: Option<String>,
}
impl Location {
    pub fn with_cache(mut self, directory: &Path) -> Result<Self> {
        if self.s3 {
            let directory = if directory.is_absolute() {
                directory.to_owned()
            } else {
                std::env::current_dir()?.join(directory)
            };
            self.root = directory.join(hash(self.uri.as_bytes()));
        }
        Ok(self)
    }
    /// Native redo CLI storage is a user prefix, which may contain one managed
    /// archive below controller/feed/generation. Never pick one arbitrarily.
    pub async fn resolve(self) -> Result<Self> {
        let mut found = Vec::new();
        if self.s3 {
            let client = self.client().await?;
            if client.root().await?.is_some() {
                return Ok(self);
            }
            let mut native = BTreeSet::new();
            let mut private = false;
            for (name, object) in client.objects().await? {
                private |= name.split('/').any(|p| p == "_ticdc_rs");
                let basename = name.rsplit('/').next().unwrap();
                if basename.ends_with(".meta") && !basename.starts_with("ticdc-rs_") {
                    let parent = object
                        .location
                        .as_ref()
                        .rsplit_once('/')
                        .map_or("", |(parent, _)| parent);
                    native.insert(parent.to_owned());
                }
                if let Some(path) = object
                    .location
                    .as_ref()
                    .strip_suffix("/_ticdc_rs/control.json")
                {
                    let mut uri = reqwest::Url::parse(&self.uri)?;
                    uri.path_segments_mut()
                        .map_err(|_| anyhow::anyhow!("invalid S3 redo URI"))?
                        .clear()
                        .extend(path.split('/'));
                    found.push(Self::parse(uri.as_str())?);
                    ensure!(
                        found.len() <= 1,
                        "redo storage contains multiple archives; select an archive URI"
                    );
                }
            }
            if !native.is_empty() {
                ensure!(
                    found.is_empty() && native.len() == 1,
                    "redo storage contains multiple archives; select an archive URI"
                );
                ensure!(!private, "legacy redo storage contains Rust publication objects; use its valid control manifest");
                let parent = native.into_iter().next().unwrap();
                if parent == client.prefix {
                    return Ok(self);
                }
                let mut uri = reqwest::Url::parse(&self.uri)?;
                uri.path_segments_mut()
                    .map_err(|_| anyhow::anyhow!("invalid S3 redo URI"))?
                    .clear()
                    .extend(parent.split('/'));
                return Self::parse(uri.as_str());
            }
        } else {
            if self.root.join("archive.sqlite").is_file() || super::native::exists(&self.root)? {
                return Ok(self);
            }
            let mut pending = vec![(self.root.clone(), 0)];
            while let Some((directory, depth)) = pending.pop() {
                ensure!(
                    depth <= 16,
                    "redo archive discovery exceeds 16 directory levels"
                );
                for entry in std::fs::read_dir(directory)? {
                    let entry = entry?;
                    if !entry.file_type()?.is_dir() {
                        continue;
                    }
                    let path = entry.path();
                    if path.join("archive.sqlite").is_file() || super::native::exists(&path)? {
                        found.push(self.local_at(&path)?);
                        ensure!(
                            found.len() <= 1,
                            "redo storage contains multiple archives; select an archive URI"
                        );
                    } else {
                        pending.push((path, depth + 1));
                    }
                }
            }
        }
        found
            .pop()
            .context("redo storage contains no initialized archive")
    }
    pub fn parse(uri: &str) -> Result<Self> {
        let url = crate::compat::uri::Uri::parse(&uri.replace('+', "%2B"))?;
        if matches!(url.scheme.as_str(), "file" | "local" | "nfs") {
            return Ok(Self {
                uri: uri.into(),
                root: archive::storage(uri)?,
                s3: false,
                client: Arc::default(),
                reader_owner: None,
            });
        }
        if crate::storage::cloud(uri) {
            crate::claim_check::Spec {
                storage_uri: uri.into(),
                raw_value: true,
            }
            .validate()?;
        } else {
            crate::s3_native::validate(uri)?;
        }
        let cache = std::env::var_os("REDO_CACHE_DIR")
            .map(PathBuf::from)
            .unwrap_or_else(|| PathBuf::from(".ticdc-rs-redo-cache"));
        let root = if cache.is_absolute() {
            cache
        } else {
            std::env::current_dir()?.join(cache)
        }
        .join(hash(uri.as_bytes()));
        Ok(Self {
            uri: uri.into(),
            root,
            s3: true,
            client: Arc::default(),
            reader_owner: None,
        })
    }
    pub fn for_delivery(&self, owner: &str) -> Self {
        let mut location = self.clone();
        location.reader_owner = Some(owner.into());
        location
    }
    pub fn reader_owner(&self) -> Option<&str> {
        self.reader_owner.as_deref()
    }
    pub async fn client(&self) -> Result<Arc<Client>> {
        ensure!(self.s3, "not an S3 archive");
        Ok(self
            .client
            .get_or_try_init(|| Client::open(&self.uri))
            .await?
            .clone())
    }
    pub fn cache_identity(&self) -> String {
        format!("sha256:{}", hash(self.uri.as_bytes()))
    }
    pub fn cache_matches(&self, marker: &str) -> bool {
        marker == self.cache_identity() || marker == self.uri
    }
    pub fn child(&self, parts: &[&str]) -> Result<Self> {
        for part in parts {
            ensure!(
                !part.is_empty() && !part.contains('/') && !matches!(*part, "." | ".."),
                "invalid redo path component"
            );
        }
        if !self.s3 {
            let mut root = self.root.clone();
            for part in parts {
                root.push(part);
            }
            return self.local_at(&root);
        }
        let mut uri = reqwest::Url::parse(&self.uri)?;
        {
            let mut path = uri
                .path_segments_mut()
                .map_err(|_| anyhow::anyhow!("invalid redo URI"))?;
            path.pop_if_empty();
            for part in parts {
                path.push(part);
            }
        }
        Self::parse(uri.as_str())
    }
    fn local_at(&self, path: &Path) -> Result<Self> {
        let uri = reqwest::Url::from_directory_path(path)
            .map_err(|_| anyhow::anyhow!("invalid redo archive directory"))?;
        let scheme = self
            .uri
            .split_once(':')
            .context("missing redo storage scheme")?
            .0;
        Self::parse(&format!("{scheme}:{}", &uri.as_str()["file:".len()..]))
    }
}

#[cfg(test)]
impl Location {
    pub fn file(root: &Path) -> Result<Self> {
        Self::parse(
            reqwest::Url::from_directory_path(root)
                .map_err(|_| anyhow::anyhow!("redo path must be absolute"))?
                .as_str(),
        )
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Segment {
    pub name: String,
    pub size: u64,
    pub sha: String,
    pub min_ts: u64,
    pub max_ts: u64,
    pub first_seq: u64,
    pub last_seq: u64,
}
impl Segment {
    pub fn valid(&self) -> bool {
        valid_name(&self.name)
            && self.size > 0
            && self.size <= super::compression::MAX_ENCODED
            && self.sha.len() == 64
            && self.sha.bytes().all(|c| c.is_ascii_hexdigit())
            && self.min_ts <= self.max_ts
            && self.first_seq > 0
            && self.first_seq <= self.last_seq
            && self.last_seq <= i64::MAX as u64
    }
}
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Pointer {
    key: String,
    sha: String,
}

impl Pointer {
    fn valid(&self) -> bool {
        self.key.starts_with("_ticdc_rs/index/") && !self.key.contains("..")
    }
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Delta {
    previous: Option<Pointer>,
    added: Vec<Segment>,
    removed: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pages: Vec<Pointer>,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Owner {
    token: String,
    expires: u64,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct ReadPin {
    expires: u64,
    owner: Option<String>,
}
#[derive(Debug)]
pub struct Busy;
impl std::fmt::Display for Busy {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("another S3 redo writer holds the archive lease")
    }
}
impl std::error::Error for Busy {}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Root {
    version: u32,
    pub last_seq: u64,
    owner: Option<Owner>,
    readers: BTreeMap<String, ReadPin>,
    pub meta: Option<Meta>,
    pub head: Option<Pointer>,
    depth: u32,
    publication: String,
    promotions: Vec<Segment>,
    deletes: Vec<String>,
    retired: Vec<Pointer>,
    trash: Vec<String>,
}
impl Root {
    fn empty() -> Self {
        Self {
            version: 2,
            last_seq: 0,
            owner: None,
            readers: BTreeMap::new(),
            meta: None,
            head: None,
            depth: 0,
            publication: String::new(),
            promotions: Vec::new(),
            deletes: Vec::new(),
            retired: Vec::new(),
            trash: Vec::new(),
        }
    }
    fn valid(&self) -> bool {
        self.version == 2
            && self.last_seq <= i64::MAX as u64
            && self.meta.as_ref().is_none_or(Meta::valid)
            && self.promotions.iter().all(Segment::valid)
            && self.deletes.iter().all(|s| valid_name(s))
            && self.trash.iter().all(|s| {
                (s.starts_with("_ticdc_rs/index/") || s.starts_with("_ticdc_rs/data/"))
                    && !s.contains("..")
            })
    }
    fn has_readers(&self) -> Result<bool> {
        let time = now()?;
        Ok(self.readers.values().any(|pin| pin.expires > time))
    }
}
pub struct Client {
    store: Arc<dyn ObjectStore>,
    probe_store: Arc<dyn ObjectStore>,
    control_store: Arc<dyn ObjectStore>,
    prefix: String,
    native_identity: Vec<u8>,
    attributes: Attributes,
    mutex: Mutex<()>,
    probed: AtomicBool,
    catalog: Mutex<(Option<Pointer>, BTreeMap<String, Segment>)>,
}
impl std::fmt::Debug for Client {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("S3RedoClient")
            .field("prefix", &self.prefix)
            .finish()
    }
}
impl Client {
    pub async fn open(uri: &str) -> Result<Arc<Self>> {
        if crate::storage::cloud(uri) {
            let (store, prefix, attributes) = crate::claim_check::cloud_store(uri).await?;
            let (control_store, _, _) = crate::claim_check::cloud_store(uri).await?;
            let (probe_store, _, _) = crate::claim_check::cloud_store(uri).await?;
            let url = reqwest::Url::parse(uri)?;
            let option = |key: &str| {
                url.query_pairs()
                    .find(|(k, _)| k == key)
                    .map(|(_, v)| v.into_owned())
            };
            let native_identity = serde_json::to_vec(&(
                url.scheme(),
                url.host_str(),
                &prefix,
                option("account-name"),
                option("endpoint"),
            ))?;
            return Ok(Arc::new(Self {
                store,
                control_store,
                probe_store,
                prefix,
                native_identity,
                attributes,
                mutex: Mutex::new(()),
                probed: AtomicBool::new(false),
                catalog: Mutex::new((None, BTreeMap::new())),
            }));
        }
        let (builder, config) = crate::s3_native::builder(uri).await?;
        let native_identity = config.identity()?;
        let prefix = config.prefix;
        let mut attributes = Attributes::new();
        if !config.storage_class.is_empty() {
            attributes.insert(Attribute::StorageClass, config.storage_class.into());
        }
        Ok(Arc::new(Self {
            // Metadata renewal must not queue behind an idle data connection.
            // Preserve the data client's retry and timeout policy.
            control_store: Arc::new(
                builder
                    .clone()
                    .with_config(
                        object_store::aws::AmazonS3ConfigKey::Client(
                            object_store::ClientConfigKey::PoolMaxIdlePerHost,
                        ),
                        "0",
                    )
                    .build()?,
            ),
            // The capability experiment owns its retry boundary. Repeating
            // one conditional request after losing its response is ambiguous.
            probe_store: Arc::new(
                builder
                    .clone()
                    .with_config(
                        object_store::aws::AmazonS3ConfigKey::Client(
                            object_store::ClientConfigKey::PoolMaxIdlePerHost,
                        ),
                        "0",
                    )
                    .with_retry(object_store::RetryConfig {
                        max_retries: 0,
                        ..Default::default()
                    })
                    .build()?,
            ),
            store: Arc::new(builder.build()?),
            prefix,
            native_identity,
            attributes,
            mutex: Mutex::new(()),
            probed: AtomicBool::new(false),
            catalog: Mutex::new((None, BTreeMap::new())),
        }))
    }
    fn put_options(&self, mode: PutMode) -> PutOptions {
        PutOptions {
            mode,
            attributes: self.attributes.clone(),
            ..Default::default()
        }
    }
    fn path(&self, name: &str) -> ObjectPath {
        ObjectPath::from(if self.prefix.is_empty() {
            name.into()
        } else {
            format!("{}/{name}", self.prefix)
        })
    }
    async fn objects(&self) -> Result<BTreeMap<String, ObjectMeta>> {
        let prefix = self.path("");
        let mut objects = self.store.list(Some(&prefix));
        let mut result = BTreeMap::new();
        while let Some(object) = objects.next().await {
            let object = object?;
            let key = object.location.as_ref();
            let name = if self.prefix.is_empty() {
                Some(key)
            } else {
                key.strip_prefix(&format!("{}/", self.prefix))
            };
            if let Some(name) = name {
                result.insert(name.to_owned(), object);
            }
        }
        Ok(result)
    }
    async fn native_objects(&self) -> Result<BTreeMap<String, ObjectMeta>> {
        let objects = self.objects().await?;
        ensure!(
            objects
                .keys()
                .all(|name| !name.split('/').any(|p| p == "_ticdc_rs")
                    && !name
                        .rsplit('/')
                        .next()
                        .is_some_and(|n| n.starts_with("ticdc-rs_"))),
            "legacy redo storage contains Rust publication objects; use its valid control manifest"
        );
        Ok(objects)
    }
    async fn native_get(&self, object: &ObjectMeta, max: u64) -> Result<object_store::GetResult> {
        ensure!(
            object.size <= max,
            "native S3 redo object exceeds size limit"
        );
        let expected = object
            .e_tag
            .as_deref()
            .and_then(opaque_etag)
            .context("redo storage must return a strong object ETag")?;
        let result = self
            .store
            .get_opts(
                &object.location,
                GetOptions {
                    if_match: object.e_tag.clone(),
                    version: object.version.clone(),
                    ..Default::default()
                },
            )
            .await?;
        ensure!(
            result.meta.size == object.size
                && result.meta.e_tag.as_deref().and_then(opaque_etag) == Some(expected),
            "native redo object changed during download"
        );
        Ok(result)
    }
    pub(super) async fn native_metadata(&self) -> Result<Meta> {
        let mut meta = super::native::Metadata::default();
        for (name, object) in self.native_objects().await? {
            if !name.ends_with(".meta") {
                continue;
            }
            ensure!(!name.contains('/'), "native S3 redo storage contains multiple archive directories; select an exact prefix");
            let mut stream = self.native_get(&object, 65536).await?.into_stream();
            let mut bytes = Vec::new();
            while let Some(chunk) = stream.next().await {
                let chunk = chunk?;
                ensure!(
                    bytes.len() + chunk.len() <= 65536,
                    "oversized native redo metadata"
                );
                bytes.extend_from_slice(&chunk);
            }
            ensure!(
                bytes.len() as u64 == object.size,
                "truncated native S3 redo metadata"
            );
            meta.add(&name, &bytes)?;
        }
        meta.finish(&self.native_identity)
    }
    pub(super) async fn native_logs(
        &self,
        meta: &Meta,
        directory: &Path,
    ) -> Result<Vec<super::native::Log>> {
        use tokio::io::AsyncWriteExt;
        let mut files = Vec::new();
        // List logs after reading the durable meta so a publication cannot
        // refer to objects omitted from an earlier list snapshot.
        for (name, object) in self.native_objects().await? {
            let basename = name
                .rsplit('/')
                .next()
                .context("missing native redo object name")?;
            let Some((kind, temporary)) = super::native::log(basename, meta)? else {
                continue;
            };
            let path = directory.join(format!("native-{}.log", files.len()));
            let mut file = tokio::fs::File::from_std(archive::secure_file(&path)?);
            let mut stream = self
                .native_get(&object, i64::MAX as u64)
                .await?
                .into_stream();
            let mut size = 0_u64;
            while let Some(chunk) = stream.next().await {
                let chunk = chunk?;
                size = size
                    .checked_add(chunk.len() as u64)
                    .context("native S3 redo size overflow")?;
                ensure!(
                    size <= object.size,
                    "native S3 redo object exceeds listed size"
                );
                file.write_all(&chunk).await?;
            }
            file.flush().await?;
            ensure!(size == object.size, "truncated native S3 redo log");
            files.push(super::native::Log {
                path,
                kind,
                temporary,
            });
        }
        Ok(files)
    }
    async fn probe(&self) -> Result<()> {
        if self.probed.load(Ordering::Acquire) {
            return Ok(());
        }
        let mut retries = 0;
        loop {
            let name = self.path(&format!("_ticdc_rs/probe/{}.bin", archive::unique_id()?));
            match self.probe_once(&name).await {
                Err(error)
                    if matches!(
                        error.downcast_ref::<object_store::Error>(),
                        Some(object_store::Error::Generic { .. })
                    ) && error.chain().any(|cause| {
                        cause.downcast_ref::<reqwest::Error>().is_some_and(|error| {
                            error.is_request() || error.is_timeout() || error.is_body()
                        })
                    }) =>
                {
                    // This UUID belongs only to our private experiment. Its
                    // deletion is idempotent even when the PUT response was lost.
                    let _ = crate::s3_native::remove_probe(self.probe_store.as_ref(), &name).await;
                    if retries == 2 {
                        return Err(error);
                    }
                    // Restart only this private capability experiment. A lost
                    // response can change the result of the same conditional
                    // write; the next attempt allocates a fresh object.
                    retries += 1;
                    tokio::time::sleep(Duration::from_millis(50 * retries)).await;
                }
                result => return result,
            }
        }
    }
    async fn probe_once(&self, name: &ObjectPath) -> Result<()> {
        if self.probed.load(Ordering::Acquire) {
            return Ok(());
        }
        let first = self
            .probe_store
            .put_opts(name, vec![1].into(), self.put_options(PutMode::Create))
            .await?;
        match self
            .probe_store
            .put_opts(name, vec![2].into(), self.put_options(PutMode::Create))
            .await
        {
            Err(
                object_store::Error::Precondition { .. }
                | object_store::Error::AlreadyExists { .. },
            ) => {}
            Err(error) => return Err(error.into()),
            Ok(_) => anyhow::bail!("S3 endpoint does not enforce create-if-absent"),
        }
        let version = UpdateVersion {
            e_tag: first.e_tag,
            version: first.version,
        };
        ensure!(version.e_tag.is_some(), "S3 endpoint must return ETags");
        self.probe_store
            .put_opts(
                name,
                vec![3].into(),
                self.put_options(PutMode::Update(version.clone())),
            )
            .await?;
        match self
            .probe_store
            .put_opts(
                name,
                vec![4].into(),
                self.put_options(PutMode::Update(version)),
            )
            .await
        {
            Err(object_store::Error::Precondition { .. }) => {}
            Err(error) => return Err(error.into()),
            Ok(_) => anyhow::bail!("S3 endpoint does not enforce ETag conditional writes"),
        }
        crate::s3_native::remove_probe(self.probe_store.as_ref(), name).await?;
        self.probed.store(true, Ordering::Release);
        Ok(())
    }
    async fn get(&self, name: &str, max: usize) -> Result<Option<(Vec<u8>, UpdateVersion)>> {
        let store = if name == CONTROL {
            &self.control_store
        } else {
            &self.store
        };
        let get = match store.get(&self.path(name)).await {
            Ok(get) => get,
            Err(object_store::Error::NotFound { .. }) => return Ok(None),
            Err(e) => return Err(e.into()),
        };
        ensure!(
            get.meta.size <= max as u64,
            "S3 redo object exceeds size limit"
        );
        let version = UpdateVersion {
            e_tag: get.meta.e_tag.clone(),
            version: get.meta.version.clone(),
        };
        ensure!(
            version.e_tag.is_some(),
            "S3 endpoint must return object ETags"
        );
        let mut stream = get.into_stream();
        let mut data = Vec::new();
        while let Some(chunk) = stream.next().await {
            let chunk = chunk?;
            ensure!(
                data.len() + chunk.len() <= max,
                "S3 redo object exceeds size limit"
            );
            data.extend_from_slice(&chunk);
        }
        Ok(Some((data, version)))
    }
    pub async fn root(&self) -> Result<Option<Root>> {
        Ok(self.load().await?.map(|(root, _)| root))
    }
    async fn load(&self) -> Result<Option<(Root, UpdateVersion)>> {
        let Some((bytes, version)) = self.get(CONTROL, LIMIT).await? else {
            return Ok(None);
        };
        let root: Root = serde_json::from_slice(&bytes)?;
        ensure!(root.valid(), "invalid S3 redo publication state");
        Ok(Some((root, version)))
    }
    async fn cas(&self, root: &Root, previous: Option<UpdateVersion>) -> Result<bool> {
        ensure!(root.valid(), "invalid S3 redo publication state");
        let bytes = serde_json::to_vec(root)?;
        ensure!(bytes.len() <= LIMIT, "S3 redo control exceeds size limit");
        let mode = previous.map(PutMode::Update).unwrap_or(PutMode::Create);
        match self
            .control_store
            .put_opts(&self.path(CONTROL), bytes.into(), self.put_options(mode))
            .await
        {
            Ok(result) => {
                ensure!(
                    result.e_tag.is_some(),
                    "S3 conditional writes require ETags"
                );
                Ok(true)
            }
            Err(
                object_store::Error::Precondition { .. }
                | object_store::Error::AlreadyExists { .. },
            ) => Ok(false),
            Err(error) => Err(error.into()),
        }
    }
    async fn owned(&self, token: &str) -> Result<(Root, UpdateVersion)> {
        let (root, version) = self
            .load()
            .await?
            .context("S3 redo publication disappeared")?;
        let time = now()?;
        ensure!(
            root.owner
                .as_ref()
                .is_some_and(|owner| owner.token == token && owner.expires > time),
            "S3 redo writer was fenced by another session"
        );
        Ok((root, version))
    }
    pub async fn claim(self: &Arc<Self>, cached: Option<&str>) -> Result<Lease> {
        let _guard = self.mutex.lock().await;
        let token = archive::unique_id()?;
        for _ in 0..32 {
            let saved = self.load().await?;
            if saved.is_none() {
                let prefix = self.path("");
                let mut objects = self.store.list(Some(&prefix));
                while let Some(object) = objects.next().await {
                    let object = object?;
                    let key = object.location.as_ref();
                    let relative = if self.prefix.is_empty() {
                        Some(key)
                    } else {
                        key.strip_prefix(&format!("{}/", self.prefix))
                    };
                    if let Some(relative) = relative {
                        ensure!(
                            relative.starts_with("_ticdc_rs/probe/"),
                            "refusing to initialize S3 redo over unrelated objects"
                        );
                    }
                }
            }
            self.probe().await?;
            let (mut root, previous) = saved
                .map(|(r, v)| (r, Some(v)))
                .unwrap_or_else(|| (Root::empty(), None));
            if let Some(owner) = &root.owner {
                if owner.expires > now()? && cached != Some(owner.token.as_str()) {
                    return Err(Busy.into());
                }
                root.readers
                    .retain(|_, pin| pin.owner.as_deref() != Some(owner.token.as_str()));
            }
            root.owner = Some(Owner {
                token: token.clone(),
                expires: now()? + TTL,
            });
            if self.cas(&root, previous).await? {
                let expires = root.owner.as_ref().unwrap().expires;
                return Ok(Lease::new(self.clone(), token, true, expires));
            }
        }
        anyhow::bail!("S3 redo writer claim conflicted repeatedly")
    }
    pub async fn pin(self: &Arc<Self>, owner: Option<&str>) -> Result<(Root, Lease)> {
        self.probe().await?;
        let _guard = self.mutex.lock().await;
        let token = archive::unique_id()?;
        for _ in 0..32 {
            let (mut root, version) = self
                .load()
                .await?
                .context("S3 redo archive is not initialized")?;
            ensure!(
                root.meta.is_some(),
                "S3 redo archive has no published baseline"
            );
            let time = now()?;
            if let Some(owner) = owner {
                ensure!(
                    root.owner
                        .as_ref()
                        .is_some_and(|o| o.token == owner && o.expires > time),
                    "S3 redo delivery owner was fenced"
                );
            }
            root.readers.retain(|_, pin| pin.expires > time);
            root.readers.insert(
                token.clone(),
                ReadPin {
                    expires: now()? + TTL,
                    owner: owner.map(String::from),
                },
            );
            if self.cas(&root, Some(version)).await? {
                let expires = root.readers[&token].expires;
                return Ok((root, Lease::new(self.clone(), token, false, expires)));
            }
        }
        anyhow::bail!("S3 redo reader pin conflicted repeatedly")
    }
    async fn renew(&self, token: &str, writer: bool) -> Result<u64> {
        let _guard = self.mutex.lock().await;
        for _ in 0..32 {
            let (mut root, version) = self.load().await?.context("S3 redo archive disappeared")?;
            let time = now()?;
            if writer {
                let owner = root
                    .owner
                    .as_mut()
                    .filter(|o| o.token == token && o.expires > time)
                    .context("S3 redo writer was fenced")?;
                owner.expires = time + TTL;
            } else {
                let expiry = root
                    .readers
                    .get_mut(token)
                    .filter(|pin| pin.expires > time)
                    .context("S3 redo reader pin expired")?;
                expiry.expires = time + TTL;
            }
            if self.cas(&root, Some(version)).await? {
                return Ok(time + TTL);
            }
        }
        anyhow::bail!("S3 redo lease renewal conflicted repeatedly")
    }
    async fn release(&self, token: &str, writer: bool) -> Result<()> {
        let _guard = self.mutex.lock().await;
        for _ in 0..32 {
            let Some((mut root, version)) = self.load().await? else {
                return Ok(());
            };
            if writer {
                if root.owner.as_ref().is_none_or(|o| o.token != token) {
                    return Ok(());
                }
                root.owner.as_mut().unwrap().expires = 0;
            } else {
                root.readers.remove(token);
            }
            if self.cas(&root, Some(version)).await? {
                return Ok(());
            }
        }
        anyhow::bail!("S3 redo lease release conflicted repeatedly")
    }
    pub async fn catalog(&self, root: &Root) -> Result<BTreeMap<String, Segment>> {
        let mut cached = self.catalog.lock().await;
        if root.head == cached.0 {
            return Ok(cached.1.clone());
        }
        let mut chain = Vec::new();
        let mut next = root.head.clone();
        let mut seen = std::collections::HashSet::new();
        let mut reached_cache = false;
        while let Some(pointer) = next {
            if Some(&pointer) == cached.0.as_ref() {
                reached_cache = true;
                break;
            }
            ensure!(
                seen.insert(pointer.key.clone()) && chain.len() <= 128,
                "invalid S3 redo index chain"
            );
            let delta = self.read_index(&pointer).await?;
            next = delta.previous.clone();
            chain.push(delta);
        }
        let mut files = if reached_cache {
            cached.1.clone()
        } else {
            BTreeMap::new()
        };
        for delta in chain.into_iter().rev() {
            for pointer in delta.pages {
                let page = self.read_index(&pointer).await?;
                ensure!(
                    page.previous.is_none() && page.removed.is_empty() && page.pages.is_empty(),
                    "invalid S3 redo index page"
                );
                for file in page.added {
                    ensure!(
                        files.insert(file.name.clone(), file).is_none(),
                        "duplicate S3 redo catalog entry"
                    );
                }
            }
            for name in delta.removed {
                files.remove(&name);
            }
            for file in delta.added {
                files.insert(file.name.clone(), file);
            }
        }
        if let Some(meta) = &root.meta {
            let prefix = format!("ticdc-rs_default_{}_", meta.id);
            ensure!(
                files.keys().all(|name| name.starts_with(&prefix)),
                "S3 redo catalog belongs to a different archive"
            );
        }
        let mut ordered = files.values().collect::<Vec<_>>();
        ordered.sort_by_key(|file| file.first_seq);
        let mut previous = 0;
        for file in ordered {
            ensure!(
                file.first_seq > previous && file.last_seq <= root.last_seq,
                "overlapping or unpublished S3 redo record sequence"
            );
            previous = file.last_seq;
        }
        *cached = (root.head.clone(), files.clone());
        Ok(files)
    }
    async fn read_index(&self, pointer: &Pointer) -> Result<Delta> {
        ensure!(pointer.valid(), "invalid S3 redo index path");
        let (bytes, _) = self
            .get(&pointer.key, LIMIT)
            .await?
            .context("S3 redo index record is missing")?;
        ensure!(
            hash(&bytes) == pointer.sha,
            "S3 redo index checksum mismatch"
        );
        let delta: Delta = serde_json::from_slice(&bytes)?;
        ensure!(
            delta.added.iter().all(Segment::valid)
                && delta.removed.iter().all(|name| valid_name(name))
                && (delta.pages.is_empty()
                    || (delta.previous.is_none()
                        && delta.added.is_empty()
                        && delta.removed.is_empty()
                        && delta.pages.iter().all(Pointer::valid))),
            "invalid S3 redo segment catalog"
        );
        Ok(delta)
    }

    async fn compact_index(
        &self,
        files: impl IntoIterator<Item = Segment>,
        page_bytes: usize,
    ) -> Result<Pointer> {
        let mut page = Delta {
            previous: None,
            added: Vec::new(),
            removed: Vec::new(),
            pages: Vec::new(),
        };
        let base_bytes = serde_json::to_vec(&page)?.len();
        let mut bytes = base_bytes;
        let mut pages = Vec::new();
        for file in files {
            let size = serde_json::to_vec(&file)?.len();
            if !page.added.is_empty() && bytes + 1 + size > page_bytes {
                pages.push(self.index(&page).await?);
                page.added.clear();
                bytes = base_bytes;
            }
            bytes += size + usize::from(!page.added.is_empty());
            page.added.push(file);
        }
        if !pages.is_empty() {
            pages.push(self.index(&page).await?);
            page.added.clear();
            page.pages = pages;
        }
        self.index(&page).await
    }

    async fn index(&self, delta: &Delta) -> Result<Pointer> {
        let bytes = serde_json::to_vec(delta)?;
        ensure!(bytes.len() <= LIMIT, "S3 redo index exceeds size limit");
        let key = format!("_ticdc_rs/index/{}.json", archive::unique_id()?);
        let sha = hash(&bytes);
        self.store
            .put_opts(
                &self.path(&key),
                bytes.into(),
                self.put_options(PutMode::Create),
            )
            .await?;
        Ok(Pointer { key, sha })
    }
    pub async fn stage(&self, root: &Path, segment: &Segment, concurrency: i64) -> Result<()> {
        ensure!(segment.valid(), "invalid S3 redo upload");
        let path = root.join(&segment.name);
        let data = tokio::task::spawn_blocking(move || std::fs::read(path)).await??;
        ensure!(
            data.len() as u64 == segment.size && hash(&data) == segment.sha,
            "S3 redo upload checksum mismatch"
        );
        let target = self.path(&stage(&segment.name));
        if concurrency > 1 && data.len() > super::multipart::PART_SIZE {
            // Reserve this immutable key before multipart (whose completion
            // overwrites). Other attempts cannot replace the reservation. It
            // stays private until every part and completion have succeeded.
            self.store
                .put_opts(
                    &target,
                    Vec::new().into(),
                    self.put_options(PutMode::Create),
                )
                .await?;
            let upload = self
                .store
                .put_multipart_opts(
                    &target,
                    PutMultipartOptions {
                        attributes: self.attributes.clone(),
                        ..Default::default()
                    },
                )
                .await?;
            return super::multipart::write(upload, data, usize::try_from(concurrency)?).await;
        }
        self.store
            .put_opts(&target, data.into(), self.put_options(PutMode::Create))
            .await?;
        Ok(())
    }
    /// Data blobs and immutable index are uploaded before the conditional root
    /// write. A failed root CAS cannot expose a native .log or resolved point.
    pub async fn publish(
        &self,
        token: &str,
        meta: &Meta,
        added: &[Segment],
        removed: &[String],
        gc: bool,
    ) -> Result<bool> {
        ensure!(
            meta.valid() && added.iter().all(Segment::valid),
            "invalid S3 redo publication"
        );
        let (before, _) = self.owned(token).await?;
        let mut last_seq = before.last_seq;
        for segment in added {
            ensure!(
                segment.first_seq > last_seq,
                "S3 redo record sequence regressed"
            );
            last_seq = segment.last_seq;
        }
        ensure!(
            before.promotions.is_empty(),
            "S3 native promotions must finish before another publication"
        );
        if gc && before.has_readers()? {
            return Ok(false);
        }
        if let Some(previous) = &before.meta {
            ensure!(
                previous.id == meta.id
                    && previous.resolved <= meta.resolved
                    && previous.checkpoint <= meta.checkpoint
                    && previous.floor() <= meta.floor(),
                "S3 redo publication regressed"
            );
        }
        let changed = !added.is_empty() || !removed.is_empty();
        let compacting = changed && before.depth >= 128;
        let head = if compacting {
            let mut files = self.catalog(&before).await?;
            for name in removed {
                files.remove(name);
            }
            for file in added {
                files.insert(file.name.clone(), file.clone());
            }
            Some(
                self.compact_index(files.into_values(), INDEX_PAGE_BYTES)
                    .await?,
            )
        } else if changed {
            Some(
                self.index(&Delta {
                    previous: before.head.clone(),
                    added: added.to_vec(),
                    removed: removed.to_vec(),
                    pages: Vec::new(),
                })
                .await?,
            )
        } else {
            before.head.clone()
        };
        let publication = archive::unique_id()?;
        let _guard = self.mutex.lock().await;
        for _ in 0..32 {
            let (mut root, version) = self.owned(token).await?;
            ensure!(
                root.publication == before.publication,
                "S3 redo publication changed during upload"
            );
            if gc && root.has_readers()? {
                return Ok(false);
            }
            if compacting {
                if let Some(old) = root.head.take() {
                    root.retired.push(old);
                }
                root.depth = 0;
            } else if changed {
                root.depth += 1;
            }
            root.meta = Some(meta.clone());
            root.last_seq = last_seq;
            root.head = head.clone();
            root.publication = publication.clone();
            root.promotions = added.to_vec();
            root.deletes.extend_from_slice(removed);
            root.owner.as_mut().unwrap().expires = now()? + TTL;
            match self.cas(&root, Some(version)).await {
                Ok(true) => return Ok(true),
                Ok(false) => continue,
                Err(error) => {
                    if self
                        .load()
                        .await
                        .ok()
                        .flatten()
                        .is_some_and(|(r, _)| r.publication == publication)
                    {
                        return Ok(true);
                    }
                    return Err(error);
                }
            }
        }
        anyhow::bail!("S3 redo publication conflicted repeatedly")
    }
    async fn native_meta(&self, meta: &Meta) -> Result<()> {
        let name = format!("ticdc-rs_default_{}_meta_{}.meta", meta.id, meta.id);
        let bytes = codec::meta(meta.checkpoint, meta.resolved)?;
        for _ in 0..32 {
            let previous = self.get(&name, 1024).await?;
            if let Some((bytes, _)) = &previous {
                let value = msgpack::decode(bytes)?;
                let cp = value.get("checkpointTs").uint()?;
                let rs = value.get("resolvedTs").uint()?;
                if cp >= meta.checkpoint && rs >= meta.resolved {
                    return Ok(());
                }
                ensure!(
                    cp <= meta.checkpoint && rs <= meta.resolved,
                    "native S3 redo watermarks conflict"
                );
            }
            let mode = previous
                .map(|(_, v)| PutMode::Update(v))
                .unwrap_or(PutMode::Create);
            match self
                .store
                .put_opts(
                    &self.path(&name),
                    bytes.clone().into(),
                    self.put_options(mode),
                )
                .await
            {
                Ok(_) => return Ok(()),
                Err(
                    object_store::Error::Precondition { .. }
                    | object_store::Error::AlreadyExists { .. },
                ) => continue,
                Err(e) => return Err(e.into()),
            }
        }
        anyhow::bail!("native S3 redo meta conflicted repeatedly")
    }
    pub async fn finish(&self, token: &str) -> Result<()> {
        let (root, _) = self.owned(token).await?;
        let cleanup =
            !root.retired.is_empty() || !root.deletes.is_empty() || !root.trash.is_empty();
        for segment in &root.promotions {
            match self
                .store
                .copy(&self.path(&stage(&segment.name)), &self.path(&segment.name))
                .await
            {
                Ok(()) => {}
                Err(object_store::Error::NotFound { .. }) => {
                    let head = self.store.head(&self.path(&segment.name)).await?;
                    ensure!(
                        head.size == segment.size,
                        "promoted S3 redo segment is missing"
                    );
                }
                Err(e) => return Err(e.into()),
            }
        }
        if let Some(meta) = &root.meta {
            self.native_meta(meta).await?;
        }
        if !root.promotions.is_empty() {
            let _guard = self.mutex.lock().await;
            let mut cleared = false;
            for _ in 0..32 {
                let (mut current, version) = self.owned(token).await?;
                ensure!(
                    current.publication == root.publication,
                    "S3 redo publication changed during native promotion"
                );
                current.promotions.clear();
                if self.cas(&current, Some(version)).await? {
                    cleared = true;
                    break;
                }
            }
            ensure!(
                cleared,
                "S3 native promotion completion conflicted repeatedly"
            );
            for segment in root.promotions {
                self.remove(&stage(&segment.name)).await?;
            }
        }
        if cleanup {
            self.cleanup(token).await?;
        }
        Ok(())
    }
    async fn remove(&self, name: &str) -> Result<()> {
        match self.store.delete(&self.path(name)).await {
            Ok(()) | Err(object_store::Error::NotFound { .. }) => Ok(()),
            Err(e) => Err(e.into()),
        }
    }
    pub async fn collect(&self, token: &str) -> Result<()> {
        self.finish(token).await?;
        self.cleanup(token).await
    }
    async fn cleanup(&self, token: &str) -> Result<()> {
        let (mut root, _) = self.owned(token).await?;
        if root.has_readers()? {
            return Ok(());
        }
        // Expand a retired immutable chain before deleting its head. Persist
        // the complete deletion list so an interruption never loses its tail.
        if !root.retired.is_empty() {
            let mut garbage = Vec::new();
            for old in &root.retired {
                let mut next = Some(old.clone());
                let mut count = 0;
                while let Some(pointer) = next {
                    ensure!(count <= 128, "invalid retired S3 redo index chain");
                    count += 1;
                    let delta = self.read_index(&pointer).await?;
                    next = delta.previous;
                    garbage.extend(delta.pages.into_iter().map(|page| page.key));
                    garbage.push(pointer.key);
                }
            }
            let _guard = self.mutex.lock().await;
            let mut committed = false;
            for _ in 0..32 {
                let (mut current, version) = self.owned(token).await?;
                ensure!(
                    current.publication == root.publication,
                    "S3 redo publication changed during GC"
                );
                current.trash.extend(garbage.clone());
                current.retired.clear();
                if self.cas(&current, Some(version)).await? {
                    root = current;
                    committed = true;
                    break;
                }
            }
            ensure!(committed, "S3 redo GC retirement conflicted repeatedly");
        }
        for name in &root.deletes {
            self.remove(name).await?;
            self.remove(&stage(name)).await?;
        }
        for name in &root.trash {
            self.remove(name).await?;
        }
        if !root.deletes.is_empty() || !root.trash.is_empty() {
            let _guard = self.mutex.lock().await;
            for _ in 0..32 {
                let (mut current, version) = self.owned(token).await?;
                ensure!(
                    current.publication == root.publication,
                    "S3 redo publication changed during GC"
                );
                current.deletes.clear();
                current.trash.clear();
                if self.cas(&current, Some(version)).await? {
                    return Ok(());
                }
            }
            anyhow::bail!("S3 redo GC conflicted repeatedly")
        }
        Ok(())
    }
    pub async fn sweep(&self, token: &str) -> Result<()> {
        loop {
            let (root, _) = self.owned(token).await?;
            if root.has_readers()? {
                return Ok(());
            }
            ensure!(
                root.promotions.is_empty() && root.retired.is_empty(),
                "finish pending S3 publication cleanup before sweeping"
            );
            let mut live = std::collections::HashSet::new();
            let mut next = root.head.clone();
            let mut depth = 0;
            while let Some(pointer) = next {
                depth += 1;
                ensure!(
                    live.insert(pointer.key.clone()) && depth <= 129,
                    "invalid S3 index chain during sweep"
                );
                let delta = self.read_index(&pointer).await?;
                live.extend(delta.pages.into_iter().map(|page| page.key));
                next = delta.previous;
            }
            let mut garbage = Vec::new();
            for directory in ["_ticdc_rs/index", "_ticdc_rs/data"] {
                let prefix = self.path(directory);
                let mut list = self.store.list(Some(&prefix));
                while let Some(object) = list.next().await {
                    let object = object?;
                    let key = object.location.as_ref();
                    let relative = if self.prefix.is_empty() {
                        Some(key)
                    } else {
                        key.strip_prefix(&format!("{}/", self.prefix))
                    };
                    if let Some(key) = relative {
                        if !live.contains(key) {
                            garbage.push(key.to_string());
                            if garbage.len() == 256 {
                                break;
                            }
                        }
                    }
                }
                if garbage.len() == 256 {
                    break;
                }
            }
            if garbage.is_empty() {
                return Ok(());
            }
            {
                let _guard = self.mutex.lock().await;
                let mut reserved = false;
                for _ in 0..32 {
                    let (mut current, version) = self.owned(token).await?;
                    ensure!(
                        current.publication == root.publication,
                        "S3 publication changed during sweep"
                    );
                    if current.has_readers()? {
                        return Ok(());
                    }
                    current.trash.extend_from_slice(&garbage);
                    if self.cas(&current, Some(version)).await? {
                        reserved = true;
                        break;
                    }
                }
                ensure!(reserved, "S3 redo sweep conflicted repeatedly");
            }
            self.cleanup(token).await?;
            if garbage.len() < 256 {
                return Ok(());
            }
        }
    }
    pub async fn download(&self, segment: &Segment, root: &Path) -> Result<()> {
        ensure!(segment.valid(), "invalid S3 redo segment");
        let mut data = self
            .get(&segment.name, super::compression::MAX_ENCODED as usize)
            .await?;
        if data.is_none() {
            data = self
                .get(
                    &stage(&segment.name),
                    super::compression::MAX_ENCODED as usize,
                )
                .await?;
            if data.is_none() {
                data = self
                    .get(&segment.name, super::compression::MAX_ENCODED as usize)
                    .await?;
            }
        }
        let (bytes, _) = data.context("published S3 redo segment is missing")?;
        ensure!(
            bytes.len() as u64 == segment.size && hash(&bytes) == segment.sha,
            "S3 redo segment checksum mismatch"
        );
        let root = root.to_path_buf();
        let name = segment.name.clone();
        tokio::task::spawn_blocking(move || -> Result<()> {
            std::fs::create_dir_all(&root)?;
            let temp = root.join(format!("{name}.tmp"));
            let mut options = std::fs::OpenOptions::new();
            options.write(true).create_new(true);
            #[cfg(unix)]
            {
                use std::os::unix::fs::OpenOptionsExt;
                options.mode(0o600);
            }
            use std::io::Write;
            let mut file = options.open(&temp)?;
            file.write_all(&bytes)?;
            file.sync_all()?;
            std::fs::rename(temp, root.join(name))?;
            Ok(())
        })
        .await??;
        Ok(())
    }
}

pub struct Lease {
    pub client: Arc<Client>,
    pub token: String,
    writer: bool,
    healthy: Arc<AtomicBool>,
    expires: Arc<AtomicU64>,
    task: JoinHandle<()>,
    closed: bool,
}
impl Lease {
    fn new(client: Arc<Client>, token: String, writer: bool, deadline: u64) -> Self {
        let healthy = Arc::new(AtomicBool::new(true));
        let expires = Arc::new(AtomicU64::new(deadline));
        let c = client.clone();
        let t = token.clone();
        let h = healthy.clone();
        let e = expires.clone();
        let task = tokio::spawn(async move {
            let mut timer = tokio::time::interval(Duration::from_secs(10));
            timer.tick().await;
            loop {
                timer.tick().await;
                if !h.load(Ordering::Acquire)
                    || !now().is_ok_and(|time| time < e.load(Ordering::Acquire))
                {
                    h.store(false, Ordering::Release);
                    return;
                }
                match c.renew(&t, writer).await {
                    Ok(deadline) if now().is_ok_and(|time| time < e.load(Ordering::Acquire)) => {
                        e.store(deadline, Ordering::Release);
                    }
                    Ok(_) => {
                        h.store(false, Ordering::Release);
                        return;
                    }
                    Err(error)
                        if matches!(
                            error.downcast_ref::<object_store::Error>(),
                            Some(object_store::Error::Generic { .. })
                        ) && error.chain().any(|cause| {
                            cause.downcast_ref::<reqwest::Error>().is_some_and(|error| {
                                error.is_request() || error.is_timeout() || error.is_body()
                            })
                        }) && now().is_ok_and(|time| time < e.load(Ordering::Acquire)) =>
                    {
                        // Reload owner and ETag on the next attempt. Only an
                        // acknowledged CAS advances the local deadline.
                        log::warn!(
                            "S3 redo lease renewal transport retry before expiry: {error:#}"
                        );
                    }
                    Err(error) => {
                        h.store(false, Ordering::Release);
                        log::warn!("S3 redo lease renewal: {error:#}");
                        return;
                    }
                }
            }
        });
        Self {
            client,
            token,
            writer,
            healthy,
            expires,
            task,
            closed: false,
        }
    }
    pub fn check(&self) -> Result<()> {
        ensure!(
            self.healthy.load(Ordering::Acquire) && now()? < self.expires.load(Ordering::Acquire),
            "S3 redo lease expired or renewal failed; reopen the archive"
        );
        Ok(())
    }
    pub async fn close(mut self) -> Result<()> {
        self.task.abort();
        self.client.release(&self.token, self.writer).await?;
        self.closed = true;
        Ok(())
    }
}
impl Drop for Lease {
    fn drop(&mut self) {
        self.task.abort();
        if self.closed {
            return;
        }
        let client = self.client.clone();
        let token = self.token.clone();
        let writer = self.writer;
        if let Ok(runtime) = tokio::runtime::Handle::try_current() {
            runtime.spawn(async move {
                if let Err(error) = client.release(&token, writer).await {
                    log::warn!("S3 redo lease release: {error:#}");
                }
            });
        }
    }
}

#[cfg(test)]
fn probe_test_client(store: Arc<dyn ObjectStore>) -> Client {
    Client {
        probe_store: store.clone(),
        control_store: store.clone(),
        store,
        prefix: String::new(),
        native_identity: Vec::new(),
        attributes: Attributes::new(),
        mutex: Mutex::new(()),
        probed: AtomicBool::new(false),
        catalog: Mutex::new((None, BTreeMap::new())),
    }
}

#[cfg(test)]
mod probe_tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    #[tokio::test]
    async fn capability_probe_recovers_when_reused_connections_are_reset() {
        use tokio::io::AsyncBufReadExt;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let saved = Arc::new(std::sync::Mutex::new(BTreeMap::<String, u8>::new()));
        let requests = Arc::new(std::sync::Mutex::new(Vec::new()));
        let (stop, mut stopped) = tokio::sync::oneshot::channel::<()>();
        let (server_saved, server_requests) = (saved.clone(), requests.clone());
        let server = tokio::spawn(async move {
            let mut connections = tokio::task::JoinSet::new();
            loop {
                let (stream, _) = tokio::select! {
                    _ = &mut stopped => break,
                    value = listener.accept() => value.unwrap(),
                };
                let (saved, requests) = (server_saved.clone(), server_requests.clone());
                connections.spawn(async move {
                let mut stream = tokio::io::BufReader::new(stream);
                let mut calls = 0;
                loop {
                    let mut line = String::new();
                    if stream.read_line(&mut line).await.unwrap() == 0 {
                        return;
                    }
                    let first: Vec<_> = line.split_whitespace().collect();
                    let (method, path) = (first[0].to_owned(), first[1].to_owned());
                    let mut headers = BTreeMap::new();
                    loop {
                        let mut line = String::new();
                        stream.read_line(&mut line).await.unwrap();
                        if line == "\r\n" {
                            break;
                        }
                        let (key, value) = line.split_once(':').unwrap();
                        headers.insert(key.to_ascii_lowercase(), value.trim().to_owned());
                    }
                    let size = headers
                        .get("content-length")
                        .map_or(0, |value| value.parse::<usize>().unwrap());
                    let mut body = vec![0; size];
                    stream.read_exact(&mut body).await.unwrap();
                    calls += 1;
                    requests.lock().unwrap().push((method.clone(), path.clone(), calls));
                    // A gateway may close a pooled connection after an earlier
                    // response. Reset only reused connections, without ACKing
                    // or applying their new conditional request.
                    if calls > 1 {
                        return;
                    }
                    let mut status = 200;
                    let mut etag = String::new();
                    if method == "HEAD" {
                        assert_eq!(path, "/bucket");
                    } else {
                        assert!(path.starts_with("/bucket/_ticdc_rs/probe/"), "{path}");
                        let mut saved = saved.lock().unwrap();
                        if method == "DELETE" {
                            saved.remove(&path);
                            status = 204;
                        } else {
                            assert_eq!(method, "PUT");
                            if (headers.contains_key("if-none-match") && saved.contains_key(&path))
                                || headers.get("if-match").is_some_and(|tag| {
                                    saved.get(&path).map(|n| format!("\"etag-{n}\""))
                                        != Some(tag.clone())
                                })
                            {
                                status = 412;
                            } else {
                                saved.insert(path.clone(), body[0]);
                                etag = format!("ETag: \"etag-{}\"\r\n", body[0]);
                            }
                        }
                    }
                    let body = if status == 412 {
                        "<Error><Code>PreconditionFailed</Code><Message>probe test</Message></Error>"
                    } else {
                        ""
                    };
                    let response = format!("HTTP/1.1 {status} Test\r\n{etag}x-amz-bucket-region: us-east-1\r\nContent-Type: application/xml\r\nContent-Length: {}\r\nConnection: keep-alive\r\n\r\n{body}", body.len());
                    stream.get_mut().write_all(response.as_bytes()).await.unwrap();
                }
            });
            }
            connections.abort_all();
            while let Some(result) = connections.join_next().await {
                if let Err(error) = result {
                    assert!(error.is_cancelled(), "{error}");
                }
            }
        });
        let uri = format!("s3://bucket?endpoint={endpoint}&region=us-east-1&force-path-style=true&allow-http=true&access-key=test&secret-access-key=test");
        let client = Client::open(&uri).await.unwrap();
        let result = tokio::time::timeout(Duration::from_secs(10), client.probe())
            .await
            .unwrap();
        if result.is_ok() {
            client.probe().await.unwrap();
        }
        stop.send(()).unwrap();
        server.await.unwrap();
        assert!(
            result.is_ok(),
            "reused connections must not exhaust all private attempts: {result:?}"
        );
        assert!(client.probed.load(Ordering::Acquire));
        assert!(saved.lock().unwrap().is_empty());
        let requests = requests.lock().unwrap();
        assert_eq!(requests.len(), 6, "{requests:?}");
        assert!(
            requests.iter().all(|(_, _, calls)| *calls == 1),
            "{requests:?}"
        );
    }

    #[tokio::test]
    async fn capability_probe_restarts_uncertain_requests_with_fresh_private_objects() {
        for (fault, success, calls, objects) in [
            ("none", true, 5, 1),
            ("create-response", true, 7, 2),
            ("duplicate-response", true, 8, 2),
            ("update-response", true, 9, 2),
            ("stale-response", true, 10, 2),
            ("persistent-reset", false, 6, 3),
            ("broken-create", false, 2, 1),
            ("broken-etag", false, 4, 1),
            ("forbidden", false, 1, 1),
            ("unauthorized", false, 1, 1),
        ] {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let endpoint = format!("http://{}", listener.local_addr().unwrap());
            let (stop, mut stopped) = tokio::sync::oneshot::channel::<()>();
            let server = tokio::spawn(async move {
                let mut saved = BTreeMap::<String, u8>::new();
                let mut requests = Vec::new();
                let mut dropped = false;
                loop {
                    let (mut stream, _) = tokio::select! {
                        _ = &mut stopped => break,
                        value = listener.accept() => value.unwrap(),
                    };
                    let mut request = Vec::new();
                    let header_end = loop {
                        let mut bytes = [0; 2048];
                        let size = stream.read(&mut bytes).await.unwrap();
                        assert!(size > 0);
                        request.extend_from_slice(&bytes[..size]);
                        if let Some(end) = request.windows(4).position(|s| s == b"\r\n\r\n") {
                            break end + 4;
                        }
                    };
                    let header = String::from_utf8(request[..header_end].to_vec()).unwrap();
                    let mut lines = header.lines();
                    let first = lines.next().unwrap().split_whitespace().collect::<Vec<_>>();
                    let (method, path) = (first[0].to_owned(), first[1].to_owned());
                    assert!(path.starts_with("/bucket/_ticdc_rs/probe/"), "{path}");
                    let headers: BTreeMap<_, _> = lines
                        .filter_map(|line| line.split_once(':'))
                        .map(|(key, value)| (key.to_ascii_lowercase(), value.trim().to_owned()))
                        .collect();
                    let length = headers
                        .get("content-length")
                        .map_or(0, |n| n.parse::<usize>().unwrap());
                    while request.len() < header_end + length {
                        let mut bytes = [0; 2048];
                        let size = stream.read(&mut bytes).await.unwrap();
                        assert!(size > 0);
                        request.extend_from_slice(&bytes[..size]);
                    }
                    let value = request.get(header_end).copied().unwrap_or(0);
                    requests.push((method.clone(), path.clone(), value));
                    let mut status = 200;
                    let mut etag = String::new();
                    if fault == "forbidden" {
                        status = 403;
                    } else if fault == "unauthorized" {
                        status = 401;
                    } else if method == "DELETE" {
                        saved.remove(&path);
                        status = 204;
                    } else {
                        assert_eq!(method, "PUT");
                        if (headers.contains_key("if-none-match")
                            && saved.contains_key(&path)
                            && fault != "broken-create")
                            || (headers.get("if-match").is_some_and(|tag| {
                                saved.get(&path).map(|n| format!("\"etag-{n}\""))
                                    != Some(tag.clone())
                            }) && fault != "broken-etag")
                        {
                            status = 412;
                        } else {
                            saved.insert(path.clone(), value);
                            etag = format!("ETag: \"etag-{value}\"\r\n");
                        }
                        // Model the server performing the conditional operation,
                        // then losing its response. Retrying that same write can
                        // produce a different conditional result.
                        if fault == "persistent-reset"
                            || (!dropped
                                && matches!(
                                    (fault, value),
                                    ("create-response", 1)
                                        | ("duplicate-response", 2)
                                        | ("update-response", 3)
                                        | ("stale-response", 4)
                                ))
                        {
                            dropped = true;
                            continue;
                        }
                    }
                    let code = match status {
                        412 => "PreconditionFailed",
                        403 => "AccessDenied",
                        401 => "Unauthorized",
                        _ => "",
                    };
                    let body = if code.is_empty() {
                        String::new()
                    } else {
                        format!("<Error><Code>{code}</Code><Message>probe test</Message></Error>")
                    };
                    let response = format!("HTTP/1.1 {status} Test\r\n{etag}Content-Type: application/xml\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len());
                    stream.write_all(response.as_bytes()).await.unwrap();
                }
                (requests, saved)
            });
            let store = object_store::aws::AmazonS3Builder::new()
                .with_bucket_name("bucket")
                .with_access_key_id("test")
                .with_secret_access_key("test")
                .with_region("us-east-1")
                .with_endpoint(endpoint)
                .with_allow_http(true)
                .with_virtual_hosted_style_request(false)
                .with_conditional_put(object_store::aws::S3ConditionalPut::ETagMatch)
                .with_retry(object_store::RetryConfig {
                    max_retries: 0,
                    ..Default::default()
                })
                .build()
                .unwrap();
            let client = probe_test_client(Arc::new(store));
            let result = client.probe().await;
            if success && result.is_ok() {
                client.probe().await.unwrap(); // Success is cached, without another probe.
            }
            stop.send(()).unwrap();
            let (requests, saved) = server.await.unwrap();
            assert_eq!(
                result.is_ok(),
                success,
                "capability probe must restart an uncertain private attempt: {fault}: {result:?}"
            );
            assert_eq!(client.probed.load(Ordering::Acquire), success);
            assert_eq!(requests.len(), calls, "{fault}: {requests:?}");
            let paths: BTreeSet<_> = requests.iter().map(|(_, path, _)| path).collect();
            assert_eq!(
                paths.len(),
                objects,
                "each uncertain attempt needs a fresh UUID: {fault}: {requests:?}"
            );
            if success || fault == "persistent-reset" {
                assert!(
                    saved.is_empty(),
                    "private probe objects must be cleaned up: {fault}"
                );
            }
        }
    }
}

#[cfg(test)]
mod lease_tests {
    use super::*;
    use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt};

    struct State {
        root: Root,
        version: usize,
        gets: usize,
        puts: usize,
        versions: Vec<String>,
        local_deadline: Option<Arc<AtomicU64>>,
    }

    #[tokio::test]
    async fn lease_transport_failures_preserve_only_the_last_confirmed_validity() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let states = Arc::new(std::sync::Mutex::new(BTreeMap::<String, State>::new()));
        let server_states = states.clone();
        let (stop, mut stopped) = tokio::sync::oneshot::channel::<()>();
        let server = tokio::spawn(async move {
            let mut tasks = tokio::task::JoinSet::new();
            loop {
                let (stream, _) = tokio::select! {
                    _ = &mut stopped => break,
                    value = listener.accept() => value.unwrap(),
                };
                let states = server_states.clone();
                tasks.spawn(async move {
                let mut stream = tokio::io::BufReader::new(stream);
                let mut line = String::new();
                stream.read_line(&mut line).await.unwrap();
                let first: Vec<_> = line.split_whitespace().collect();
                let (method, path) = (first[0].to_owned(), first[1].to_owned());
                let label = path.strip_prefix("/bucket/").unwrap()
                    .strip_suffix("/_ticdc_rs/control.json").unwrap().to_owned();
                let mut headers = BTreeMap::new();
                loop {
                    let mut line = String::new();
                    stream.read_line(&mut line).await.unwrap();
                    if line == "\r\n" { break; }
                    let (key, value) = line.split_once(':').unwrap();
                    headers.insert(key.to_ascii_lowercase(), value.trim().to_owned());
                }
                let size = headers.get("content-length").map_or(0, |s| s.parse().unwrap());
                let mut body = vec![0; size];
                stream.read_exact(&mut body).await.unwrap();
                let (status, bytes, version, lost) = {
                    let mut states = states.lock().unwrap();
                    let state = states.get_mut(&label).unwrap();
                    if method == "GET" {
                        state.gets += 1;
                        (200, serde_json::to_vec(&state.root).unwrap(), state.version, false)
                    } else {
                        assert_eq!(method, "PUT");
                        state.puts += 1;
                        let expected = format!("\"v{}\"", state.version);
                        let supplied = headers.get("if-match").unwrap().clone();
                        state.versions.push(supplied.clone());
                        if label.ends_with("forbidden") {
                            (403, b"<Error><Code>AccessDenied</Code></Error>".to_vec(), state.version, false)
                        } else if supplied != expected {
                            (412, b"<Error><Code>PreconditionFailed</Code></Error>".to_vec(), state.version, false)
                        } else {
                            state.root = serde_json::from_slice(&body).unwrap();
                            state.version += 1;
                            if label.ends_with("late") {
                                state.local_deadline.as_ref().unwrap().store(now().unwrap() - 1, Ordering::Release);
                            }
                            // Commit the renewal, then lose its ACK. Recovery
                            // must reload this new version before another CAS.
                            (200, Vec::new(), state.version, label.ends_with("recover") && state.puts == 1)
                        }
                    }
                };
                if lost { return; }
                let response = format!("HTTP/1.1 {status} Test\r\nETag: \"v{version}\"\r\nLast-Modified: Sun, 01 Nov 2026 00:00:00 GMT\r\nContent-Length: {}\r\nConnection: close\r\n\r\n", bytes.len());
                stream.get_mut().write_all(response.as_bytes()).await.unwrap();
                stream.get_mut().write_all(&bytes).await.unwrap();
            });
            }
            tasks.abort_all();
            while let Some(result) = tasks.join_next().await {
                if let Err(error) = result {
                    assert!(error.is_cancelled(), "{error}");
                }
            }
        });
        let initial = now().unwrap() + TTL;
        let mut leases = Vec::new();
        for writer in [true, false] {
            for mode in ["recover", "forbidden", "fenced", "expired", "late"] {
                let label = format!("{}-{mode}", if writer { "writer" } else { "reader" });
                let mut root = Root::empty();
                if writer {
                    root.owner = Some(Owner {
                        token: if mode == "fenced" {
                            "replacement"
                        } else {
                            "held"
                        }
                        .into(),
                        expires: initial,
                    });
                } else if mode != "fenced" {
                    root.readers.insert(
                        "held".into(),
                        ReadPin {
                            expires: initial,
                            owner: None,
                        },
                    );
                }
                states.lock().unwrap().insert(
                    label.clone(),
                    State {
                        root,
                        version: 0,
                        gets: 0,
                        puts: 0,
                        versions: Vec::new(),
                        local_deadline: None,
                    },
                );
                let store = object_store::aws::AmazonS3Builder::new()
                    .with_bucket_name("bucket")
                    .with_access_key_id("test")
                    .with_secret_access_key("test")
                    .with_region("us-east-1")
                    .with_endpoint(&endpoint)
                    .with_allow_http(true)
                    .with_virtual_hosted_style_request(false)
                    .with_conditional_put(object_store::aws::S3ConditionalPut::ETagMatch)
                    .with_retry(object_store::RetryConfig {
                        max_retries: 0,
                        ..Default::default()
                    })
                    .build()
                    .unwrap();
                let mut client = probe_test_client(Arc::new(store));
                client.prefix = label.clone();
                let deadline = match mode {
                    "expired" => now().unwrap() - 1,
                    _ => initial,
                };
                let lease = Lease::new(Arc::new(client), "held".into(), writer, deadline);
                if mode == "late" {
                    states
                        .lock()
                        .unwrap()
                        .get_mut(&label)
                        .unwrap()
                        .local_deadline = Some(lease.expires.clone());
                }
                leases.push((label, lease));
            }
        }
        tokio::time::timeout(Duration::from_secs(16), async {
            loop {
                let complete = {
                    let states = states.lock().unwrap();
                    leases.iter().all(|(label, lease)| {
                        if label.ends_with("recover") {
                            states[label].puts >= 1
                        } else if label.ends_with("expired") || label.ends_with("late") {
                            true
                        } else {
                            !lease.healthy.load(Ordering::Acquire)
                        }
                    })
                };
                if complete {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .unwrap();
        tokio::time::sleep(Duration::from_millis(100)).await;
        for (label, lease) in &leases {
            if label.ends_with("recover") {
                assert!(
                    lease.check().is_ok(),
                    "transport failure must not revoke a still-confirmed lease: {label}"
                );
                assert_eq!(
                    lease.expires.load(Ordering::Acquire),
                    initial,
                    "a lost ACK cannot extend local validity"
                );
            } else if !label.ends_with("late") {
                assert!(lease.check().is_err(), "{label}");
            }
        }
        tokio::time::timeout(Duration::from_secs(15), async {
            while leases
                .iter()
                .filter(|(label, _)| label.ends_with("recover"))
                .any(|(_, lease)| lease.expires.load(Ordering::Acquire) <= initial)
            {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .unwrap();
        for (label, lease) in &mut leases {
            let states = states.lock().unwrap();
            let state = &states[label];
            if label.ends_with("recover") {
                lease.check().unwrap();
                assert!(state.gets >= 2);
                assert_eq!(state.versions, ["\"v0\"", "\"v1\""]);
            } else if label.ends_with("forbidden") {
                assert_eq!(state.puts, 1, "authentication failures stay terminal");
            } else if label.ends_with("expired") {
                assert_eq!(
                    (state.gets, state.puts),
                    (0, 0),
                    "expired local leases cannot revive"
                );
            } else if label.ends_with("late") {
                assert!(!lease.healthy.load(Ordering::Acquire));
                assert!(
                    lease.check().is_err(),
                    "late ACK cannot revive expired local validity"
                );
                assert_eq!(state.puts, 1);
            } else {
                assert_eq!(state.puts, 0, "replacement ownership stays fenced");
            }
            lease.task.abort();
            lease.closed = true;
        }
        stop.send(()).unwrap();
        server.await.unwrap();
    }

    #[derive(Default)]
    struct ControlConnectionState {
        roots: BTreeMap<String, Root>,
        versions: BTreeMap<String, u64>,
        blocked_reused_puts: usize,
        accepted_puts: usize,
    }

    #[tokio::test]
    async fn control_renewals_do_not_reuse_a_stalled_data_connection_or_replay_a_cas() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let states = Arc::new(std::sync::Mutex::new(ControlConnectionState::default()));
        for writer in [true, false] {
            let name = if writer { "writer" } else { "reader" };
            let mut root = Root::empty();
            if writer {
                root.owner = Some(Owner {
                    token: "held".into(),
                    expires: now().unwrap() + TTL - 5,
                });
            } else {
                root.readers.insert(
                    "held".into(),
                    ReadPin {
                        owner: None,
                        expires: now().unwrap() + TTL - 5,
                    },
                );
            }
            // Match the roughly97KiB control payload from the stopped Native case.
            root.deletes = (0..1000)
                .map(|id| format!("ticdc-rs_{id:084}.log"))
                .collect();
            let bytes = serde_json::to_vec(&root).unwrap();
            assert!((90 << 10..128 << 10).contains(&bytes.len()));
            assert!(root.valid());
            let mut state = states.lock().unwrap();
            state.roots.insert(name.into(), root);
            state.versions.insert(name.into(), 0);
        }
        let server_states = states.clone();
        let (stop, mut stopped) = tokio::sync::oneshot::channel::<()>();
        let server = tokio::spawn(async move {
            let mut tasks = tokio::task::JoinSet::new();
            loop {
                let (stream, _) = tokio::select! {
                    _ = &mut stopped => break,
                    value = listener.accept() => value.unwrap(),
                };
                let states = server_states.clone();
                tasks.spawn(async move {
                let mut stream = tokio::io::BufReader::new(stream);
                let mut served_get = false;
                loop {
                    let mut first = String::new();
                    if stream.read_line(&mut first).await.unwrap() == 0 { return; }
                    let fields: Vec<_> = first.split_whitespace().collect();
                    let (method, path) = (fields[0].to_owned(), fields[1].to_owned());
                    let mut headers = BTreeMap::new();
                    loop {
                        let mut line = String::new();
                        stream.read_line(&mut line).await.unwrap();
                        if line == "\r\n" { break; }
                        let (key,value) = line.split_once(':').unwrap();
                        headers.insert(key.to_ascii_lowercase(),value.trim().to_owned());
                    }
                    assert!(!headers.contains_key("transfer-encoding"), "fixture expects a sized JSON body");
                    let size: usize = headers.get("content-length").map_or(0, |size| size.parse().unwrap());
                    let mut body = vec![0; size];
                    stream.read_exact(&mut body).await.unwrap();
                    if method == "HEAD" {
                        assert_eq!(path, "/bucket");
                        stream.get_mut().write_all(b"HTTP/1.1 200 OK\r\nx-amz-bucket-region: us-east-1\r\nContent-Length: 0\r\nConnection: close\r\n\r\n").await.unwrap();
                        return;
                    }
                    let name = path.strip_prefix("/bucket/").unwrap().strip_suffix("/_ticdc_rs/control.json").unwrap();
                    if method == "PUT" && served_get {
                        states.lock().unwrap().blocked_reused_puts += 1;
                        // Keep the reused connection open without an ACK. A
                        // separate control connection remains fully available.
                        std::future::pending::<()>().await;
                    }
                    let (status, bytes, version) = {
                        let mut state = states.lock().unwrap();
                        let version = state.versions[name];
                        if method == "GET" {
                            served_get = true;
                            (200, serde_json::to_vec(&state.roots[name]).unwrap(), version)
                        } else {
                            assert_eq!(method,"PUT");
                            assert_eq!(headers["if-match"],format!("\"v{version}\""));
                            state.roots.insert(name.into(),serde_json::from_slice(&body).unwrap());
                            state.versions.insert(name.into(),version+1);
                            state.accepted_puts += 1;
                            (200, Vec::new(), version+1)
                        }
                    };
                    let header = format!("HTTP/1.1 {status} Test\r\nETag: \"v{version}\"\r\nLast-Modified: Sun, 01 Nov 2026 00:00:00 GMT\r\nContent-Length: {}\r\nConnection: keep-alive\r\n\r\n",bytes.len());
                    stream.get_mut().write_all(header.as_bytes()).await.unwrap();
                    stream.get_mut().write_all(&bytes).await.unwrap();
                }
            });
            }
            tasks.abort_all();
            while let Some(result) = tasks.join_next().await {
                if let Err(error) = result {
                    assert!(error.is_cancelled(), "{error}");
                }
            }
        });
        let mut results = Vec::new();
        for writer in [true, false] {
            let name = if writer { "writer" } else { "reader" };
            let uri = format!("s3://bucket/{name}?endpoint={endpoint}&force-path-style=true&access-key=test&secret-access-key=test");
            let client = Client::open(&uri).await.unwrap();
            results.push((
                name,
                tokio::time::timeout(Duration::from_secs(2), client.renew("held", writer)).await,
            ));
        }
        stop.send(()).unwrap();
        server.await.unwrap();
        {
            let state = states.lock().unwrap();
            println!(
                "CONTROL_RENEWAL_TRANSPORT {}",
                serde_json::json!({
                    "blocked_reused_puts":state.blocked_reused_puts,"accepted_puts":state.accepted_puts
                })
            );
        }
        for (name, result) in results {
            assert!(matches!(result,Ok(Ok(_))),"{name}: control renewal stalled on a reused connection instead of obtaining a fresh conditional ACK: {result:?}");
        }
        let state = states.lock().unwrap();
        assert_eq!(state.blocked_reused_puts, 0);
        assert_eq!(
            state.accepted_puts, 2,
            "one acknowledged CAS per role; no hidden SDK replay"
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn list_and_download_etags_only_differ_in_http_quoting() {
        assert_eq!(opaque_etag("0xAa42"), opaque_etag(r#""0xAa42""#));
        assert_ne!(opaque_etag("0xAa42"), opaque_etag(r#""0xaa42""#));
        for malformed in ["", "*", r#"W/"0xAa42""#, r#""abc"#, r#"""abc"""#] {
            assert!(opaque_etag(malformed).is_none(), "{malformed}");
        }
    }

    #[test]
    fn local_aliases_follow_path_bytes_and_child_paths() {
        use std::os::unix::ffi::OsStrExt;
        let cases: serde_json::Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/redo-local-native.json"
        ))
        .unwrap();
        for case in cases.as_array().unwrap() {
            let raw = case["uri"].as_str().unwrap();
            let result = archive::storage(raw);
            if case.get("error").is_some() {
                assert!(result.is_err(), "{raw}");
                continue;
            }
            let root = result.unwrap();
            let hex = root
                .as_os_str()
                .as_bytes()
                .iter()
                .map(|b| format!("{b:02x}"))
                .collect::<String>();
            assert_eq!(hex, case["value"]["root_hex"].as_str().unwrap(), "{raw}");
            let location = Location::parse(raw).unwrap();
            assert!(!location.s3);
            assert_eq!(location.root, root);
            let child = location
                .child(&["controller", "feed", "generation"])
                .unwrap();
            assert_eq!(child.root, root.join("controller/feed/generation"), "{raw}");
            assert_eq!(Location::parse(&child.uri).unwrap().root, child.root);
        }
    }
    #[tokio::test]
    async fn local_aliases_share_capture_locks_and_discover_one_generation() {
        let root =
            std::env::temp_dir().join(format!("ticdc-rs-local-{}", archive::unique_id().unwrap()));
        std::fs::create_dir(&root).unwrap();
        let prefix = reqwest::Url::from_directory_path(&root)
            .unwrap()
            .to_string();
        let uri = |scheme: &str| format!("{scheme}:{}", &prefix["file:".len()..]);
        let child = Location::parse(&uri("nfs"))
            .unwrap()
            .child(&["controller", "feed", "generation"])
            .unwrap();
        let mut writer = archive::Writer::open_location(
            &child,
            Some(Meta::new(10, serde_json::json!({})).unwrap()),
            1 << 20,
        )
        .await
        .unwrap();
        for scheme in ["file", "local", "nfs"] {
            let selected = Location::parse(&uri(scheme))
                .unwrap()
                .resolve()
                .await
                .unwrap();
            assert_eq!(selected.root, child.root);
            assert!(archive::Writer::open_location(&selected, None, 1 << 20)
                .await
                .is_err());
        }
        writer.close().await.unwrap();
        drop(writer);
        let selected = Location::parse(&uri("local"))
            .unwrap()
            .resolve()
            .await
            .unwrap();
        archive::Writer::open_location(&selected, None, 1 << 20)
            .await
            .unwrap()
            .close()
            .await
            .unwrap();
        let second = Location::parse(&uri("file"))
            .unwrap()
            .child(&["second"])
            .unwrap();
        archive::Writer::open_location(
            &second,
            Some(Meta::new(20, serde_json::json!({})).unwrap()),
            1 << 20,
        )
        .await
        .unwrap()
        .close()
        .await
        .unwrap();
        assert!(Location::parse(&uri("nfs"))
            .unwrap()
            .resolve()
            .await
            .is_err());
        std::fs::remove_dir_all(root).unwrap();
    }
    fn client() -> Arc<Client> {
        let store = Arc::new(object_store::memory::InMemory::new());
        Arc::new(Client {
            probe_store: store.clone(),
            control_store: store.clone(),
            store,
            prefix: "test".into(),
            native_identity: b"test-store".to_vec(),
            attributes: Attributes::new(),
            mutex: Mutex::new(()),
            probed: AtomicBool::new(false),
            catalog: Mutex::new((None, BTreeMap::new())),
        })
    }
    #[tokio::test]
    async fn paged_index_supports_cold_reads_sweep_and_retirement() {
        let client = client();
        let writer = client.claim(None).await.unwrap();
        let meta = Meta::new(10, serde_json::json!({})).unwrap();
        let segments = (1..=4)
            .map(|seq| Segment {
                name: format!("ticdc-rs_default_{}_row_{seq}.log", meta.id),
                size: 128,
                sha: "a".repeat(64),
                min_ts: 10,
                max_ts: 10,
                first_seq: seq,
                last_seq: seq,
            })
            .collect::<Vec<_>>();
        let head = client.compact_index(segments.clone(), 300).await.unwrap();
        let pages = client.read_index(&head).await.unwrap().pages;
        assert_eq!(pages.len(), segments.len());
        let (mut root, version) = client.owned(&writer.token).await.unwrap();
        root.head = Some(head.clone());
        root.meta = Some(meta.clone());
        root.last_seq = 4;
        root.depth = 128;
        assert!(client.cas(&root, Some(version)).await.unwrap());
        client.sweep(&writer.token).await.unwrap();
        let catalog = client.catalog(&root).await.unwrap();
        assert_eq!(catalog.into_values().collect::<Vec<_>>(), segments);
        assert!(client
            .publish(
                &writer.token,
                &meta,
                &[],
                &[segments[0].name.clone()],
                false
            )
            .await
            .unwrap());
        client.finish(&writer.token).await.unwrap();
        let root = client.root().await.unwrap().unwrap();
        assert_eq!(client.catalog(&root).await.unwrap().len(), 3);
        for pointer in pages.iter().chain(std::iter::once(&head)) {
            assert!(client.get(&pointer.key, LIMIT).await.unwrap().is_none());
        }
    }
    async fn native_fixture(client: &Client, directory: &str) {
        for (name, bytes) in crate::redo::native::tests::sample_archive() {
            client
                .store
                .put(&client.path(&format!("{directory}{name}")), bytes.into())
                .await
                .unwrap();
        }
    }
    fn native_location(client: Arc<Client>) -> Location {
        let mut location =
            Location::parse("s3://bucket/test?endpoint=http://127.0.0.1:1&region=us-east-1")
                .unwrap();
        location.client = Arc::new(tokio::sync::OnceCell::new_with(Some(client)));
        location.root =
            std::env::temp_dir().join(format!("native-s3-test-{}", archive::unique_id().unwrap()));
        location
    }
    #[tokio::test]
    async fn s3_multi_tso_publication_keeps_aborted_prefix_private_and_publishes_every_commit() {
        let client = client();
        let location = native_location(client.clone());
        let mut writer = archive::Writer::open_location(
            &location,
            Some(Meta::new(10, serde_json::json!({"source_ts":10})).unwrap()),
            1 << 20,
        )
        .await
        .unwrap();
        let record = |ts| {
            codec::Record::ddl(
                "db",
                "items",
                1,
                ts,
                3,
                "CREATE TABLE db.items(id INT)",
                Default::default(),
            )
            .unwrap()
        };
        writer.begin().await.unwrap();
        for ts in [11, 12] {
            writer.append(vec![record(ts)]).await.unwrap();
        }
        assert!(writer.publication_bytes() > 0);
        let committed = client.root().await.unwrap().unwrap();
        assert_eq!(committed.meta.as_ref().unwrap().resolved, 10);
        assert_eq!(committed.meta.as_ref().unwrap().capture["source_ts"], 10);
        assert!(client.catalog(&committed).await.unwrap().is_empty());
        writer.abort().await.unwrap();
        assert_eq!(writer.publication_bytes(), 0);
        let aborted = client.root().await.unwrap().unwrap();
        assert_eq!(aborted.last_seq, committed.last_seq);
        assert_eq!(aborted.meta.as_ref().unwrap().resolved, 10);
        assert!(client.catalog(&aborted).await.unwrap().is_empty());
        writer.begin().await.unwrap();
        for ts in 11..=42 {
            writer.append(vec![record(ts)]).await.unwrap();
        }
        writer
            .commit(serde_json::json!({"source_ts":42}), 42, 10)
            .await
            .unwrap();
        let published = client.root().await.unwrap().unwrap();
        assert_eq!(published.meta.as_ref().unwrap().resolved, 42);
        assert_eq!(published.meta.as_ref().unwrap().capture["source_ts"], 42);
        assert_eq!(client.catalog(&published).await.unwrap().len(), 32);
        let cold = native_location(client.clone());
        let mut reader = archive::Reader::open_location(&cold).await.unwrap();
        let mut after = 10;
        for expected in 11..=42 {
            let ts = reader.first(after, 42).await.unwrap().unwrap();
            assert_eq!(ts, expected);
            let rows = reader.batch(ts, 0, 1 << 20).await.unwrap();
            assert_eq!(rows.len(), 1);
            assert_eq!(rows[0].1.ts().unwrap(), ts);
            after = ts;
        }
        assert_eq!(reader.first(after, 42).await.unwrap(), None);
        reader.close().await.unwrap();
        writer.close().await.unwrap();
        drop(reader);
        drop(writer);
        std::fs::remove_dir_all(location.root).unwrap();
        std::fs::remove_dir_all(cold.root).unwrap();
    }
    #[tokio::test]
    async fn native_s3_cold_reader_indexes_objects_without_publication_writes() {
        let client = client();
        native_fixture(&client, "").await;
        // A similarly named sibling prefix must not be included.
        client
            .store
            .put(&ObjectPath::from("test-other/invalid.meta"), vec![1].into())
            .await
            .unwrap();
        let location = native_location(client.clone()).resolve().await.unwrap();
        let before = client.objects().await.unwrap();
        let meta = archive::read_meta(&location).await.unwrap();
        let mut reader = archive::Reader::open_location(&location).await.unwrap();
        let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM events")
            .fetch_one(&mut reader.db)
            .await
            .unwrap();
        assert_eq!(count, 4);
        let ts = reader
            .first(meta.base, meta.resolved)
            .await
            .unwrap()
            .unwrap();
        let batch = reader.batch(ts, 0, 64 << 20).await.unwrap();
        assert!(!batch.is_empty());
        assert!(batch.iter().all(|(_, r)| r.extension().unwrap().is_none()));
        reader.close().await.unwrap();
        std::fs::remove_dir_all(&location.root).unwrap();
        let cold = native_location(client.clone());
        assert_eq!(archive::read_meta(&cold).await.unwrap().id, meta.id);
        assert_eq!(before, client.objects().await.unwrap());
        assert!(!client.probed.load(Ordering::Acquire));
        assert!(client.root().await.unwrap().is_none());
    }
    #[tokio::test]
    async fn native_s3_lz4_index_reuses_private_decoded_files_during_replay() {
        let client = client();
        native_fixture(&client, "").await;
        for (name, object) in client.objects().await.unwrap() {
            if name.ends_with(".log") {
                let bytes = client
                    .store
                    .get(&object.location)
                    .await
                    .unwrap()
                    .bytes()
                    .await
                    .unwrap();
                let compressed = crate::redo::Compression::Lz4
                    .encode(bytes.to_vec())
                    .unwrap();
                client
                    .store
                    .put(&object.location, compressed.into())
                    .await
                    .unwrap();
            }
        }
        let location = native_location(client);
        let mut reader = archive::Reader::open_location(&location).await.unwrap();
        let meta = reader.meta().await.unwrap();
        let ts = reader
            .first(meta.base, meta.resolved)
            .await
            .unwrap()
            .unwrap();
        assert!(!reader.batch(ts, 0, 64 << 20).await.unwrap().is_empty());
        reader.close().await.unwrap();
        std::fs::remove_dir_all(location.root).unwrap();
    }
    #[tokio::test]
    async fn native_s3_large_plain_and_lz4_segments_are_not_limited_by_rust_publication_size() {
        let mut record = codec::Record::ddl(
            "db",
            "t",
            1,
            20,
            3,
            &format!("CREATE TABLE db.t(id INT) /*{}*/", "x".repeat(1 << 20)),
            Default::default(),
        )
        .unwrap();
        if let msgpack::Value::Map(fields) = &mut record.value {
            fields.retain(|(key, _)| !matches!(key,msgpack::Value::String(s) if s=="_ticdc_rs"));
        }
        let mut bytes = Vec::new();
        for _ in 0..65 {
            codec::write_frame(&mut bytes, &record).unwrap();
        }
        assert!(bytes.len() as u64 > super::super::compression::MAX_DECODED);
        for compressed in [false, true] {
            let client = client();
            let data = if compressed {
                use std::io::Write;
                let mut writer = lz4_flex::frame::FrameEncoder::new(Vec::new());
                writer.write_all(&bytes).unwrap();
                writer.finish().unwrap()
            } else {
                bytes.clone()
            };
            client
                .store
                .put(
                    &client.path("capture_default_large_meta_id.meta"),
                    codec::meta(10, 30).unwrap().into(),
                )
                .await
                .unwrap();
            client
                .store
                .put(
                    &client.path("capture_default_large_ddl_20_id.log"),
                    data.into(),
                )
                .await
                .unwrap();
            let location = native_location(client);
            let mut reader = archive::Reader::open_location(&location).await.unwrap();
            let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM events")
                .fetch_one(&mut reader.db)
                .await
                .unwrap();
            assert_eq!(count, 65);
            let batch = reader.batch(20, 0, 1 << 20).await.unwrap();
            assert_eq!(batch.len(), 1);
            assert!(batch[0].1.extension().unwrap().is_none());
            reader.close().await.unwrap();
            std::fs::remove_dir_all(location.root).unwrap();
        }
    }
    #[tokio::test]
    async fn native_s3_rejects_stale_etags_rust_fragments_and_writer_takeover() {
        let client = client();
        native_fixture(&client, "").await;
        let objects = client.objects().await.unwrap();
        let object = objects
            .iter()
            .find(|(n, _)| n.ends_with(".meta"))
            .unwrap()
            .1;
        client
            .store
            .put(&object.location, vec![0].into())
            .await
            .unwrap();
        assert!(client.native_get(object, 65536).await.is_err());
        native_fixture(&client, "").await;
        assert!(client.claim(None).await.is_err());
        assert!(!client.probed.load(Ordering::Acquire));
        client
            .store
            .put(&client.path("_ticdc_rs/data/orphan.bin"), vec![1].into())
            .await
            .unwrap();
        assert!(client
            .native_metadata()
            .await
            .unwrap_err()
            .to_string()
            .contains("publication"));
        client
            .store
            .put(
                &client.path(CONTROL),
                b"broken control manifest".to_vec().into(),
            )
            .await
            .unwrap();
        let location = native_location(client);
        assert!(archive::read_meta(&location).await.is_err());
    }
    #[tokio::test]
    async fn native_s3_discovers_one_directory_and_rejects_multiple_even_for_one_feed() {
        let client = client();
        native_fixture(&client, "a/").await;
        let one = native_location(client.clone()).resolve().await.unwrap();
        assert!(one.uri.starts_with("s3://bucket/test/a?"));
        native_fixture(&client, "b/").await;
        assert!(native_location(client)
            .resolve()
            .await
            .err()
            .unwrap()
            .to_string()
            .contains("multiple archives"));
    }
    #[test]
    fn locations_use_native_s3_options_and_reject_incomplete_credentials() {
        let uri="s3://bucket/prefix?endpoint=http%3A%2F%2F127.0.0.1%3A19000&allow-http=true&region=us-east-1";
        let location = Location::parse(uri).unwrap();
        assert!(location.s3);
        assert!(location.root.is_absolute());
        let child = location
            .child(&["controller", "feed", "generation"])
            .unwrap();
        assert!(child.uri.contains("/prefix/controller/feed/generation?"));
        for uri in [
            "s3:///prefix",
            "s3://bucket/prefix?access-key=x",
            "s3://bucket/prefix?acl=private",
        ] {
            assert!(Location::parse(uri).is_err(), "{uri}");
        }
        let role = Location::parse(
            "s3://bucket/prefix?role-arn=arn:aws:iam::123456789012:role/rust-reference-fixture",
        )
        .unwrap();
        assert!(role.s3);
        assert!(role
            .child(&["controller", "feed", "generation"])
            .unwrap()
            .uri
            .contains("role-arn="));
    }
    #[test]
    fn cache_bindings_hide_uri_credentials_and_accept_legacy_markers() {
        let uri = "s3://bucket/prefix?access-key=fake-id&secret-access-key=fake-secret";
        let location = Location::parse(uri).unwrap();
        assert!(location.cache_matches(uri));
        let marker = location.cache_identity();
        assert!(marker.starts_with("sha256:"));
        assert!(!marker.contains("fake-id") && !marker.contains("fake-secret"));
        assert!(location.cache_matches(&marker));
        let different = Location::parse("s3://bucket/other").unwrap();
        assert!(!different.cache_matches(&marker));
    }
    #[tokio::test]
    async fn conditional_owner_claims_fence_previous_sessions() {
        let client = client();
        let first = client.claim(None).await.unwrap();
        assert!(client.claim(None).await.is_err());
        let second = client.claim(Some(&first.token)).await.unwrap();
        assert!(client.renew(&first.token, true).await.is_err());
        assert!(client.renew(&second.token, true).await.is_ok());
    }
    #[tokio::test]
    async fn expired_leases_cannot_publish_or_resurrect_after_gc_can_proceed() {
        let client = client();
        let writer = client.claim(None).await.unwrap();
        let meta = Meta::new(10, serde_json::json!({})).unwrap();
        client
            .publish(&writer.token, &meta, &[], &[], false)
            .await
            .unwrap();
        let (_, pin) = client.pin(None).await.unwrap();
        let (mut root, version) = client.load().await.unwrap().unwrap();
        let expired = now().unwrap() - 1;
        root.owner.as_mut().unwrap().expires = expired;
        root.readers.get_mut(&pin.token).unwrap().expires = expired;
        assert!(client.cas(&root, Some(version)).await.unwrap());
        assert!(!root.has_readers().unwrap());
        assert!(client.owned(&writer.token).await.is_err());
        assert!(client.renew(&writer.token, true).await.is_err());
        assert!(client.renew(&pin.token, false).await.is_err());
        assert!(client.pin(Some(&writer.token)).await.is_err());
        // A process can resume before its heartbeat task is scheduled.
        pin.expires.store(expired, Ordering::Release);
        assert!(pin.check().is_err());
        assert!(client.claim(None).await.is_ok());
    }
    #[tokio::test]
    async fn takeover_reclaims_only_the_fenced_writers_delivery_pins() {
        let client = client();
        let first = client.claim(None).await.unwrap();
        let meta = Meta::new(10, serde_json::json!({})).unwrap();
        client
            .publish(&first.token, &meta, &[], &[], false)
            .await
            .unwrap();
        let (_, delivery) = client.pin(Some(&first.token)).await.unwrap();
        let (_, independent) = client.pin(None).await.unwrap();
        let second = client.claim(Some(&first.token)).await.unwrap();
        let root = client.root().await.unwrap().unwrap();
        assert!(!root.readers.contains_key(&delivery.token));
        assert!(root.readers.contains_key(&independent.token));
        assert!(client.pin(Some(&first.token)).await.is_err());
        assert!(client.pin(Some(&second.token)).await.is_ok());
    }
    #[tokio::test]
    async fn only_published_catalogs_are_visible_and_reader_pins_fence_gc() {
        let client = client();
        let writer = client.claim(None).await.unwrap();
        let mut meta = Meta::new(10, serde_json::json!({})).unwrap();
        assert!(client
            .publish(&writer.token, &meta, &[], &[], false)
            .await
            .unwrap());
        client.finish(&writer.token).await.unwrap();
        let (root, pin) = client.pin(None).await.unwrap();
        assert_eq!(root.meta.unwrap().resolved, 10);
        meta.checkpoint = 20;
        meta.resolved = 20;
        meta.retained_from = Some(20);
        assert!(!client
            .publish(&writer.token, &meta, &[], &[], true)
            .await
            .unwrap());
        client.release(&pin.token, false).await.unwrap();
        assert!(client
            .publish(&writer.token, &meta, &[], &[], true)
            .await
            .unwrap());
        client.finish(&writer.token).await.unwrap();
        let root = client.root().await.unwrap().unwrap();
        assert_eq!(root.meta.unwrap().floor(), 20);
    }
    async fn renewal_hold(lease: &Lease, role: &str) {
        if std::env::var("TEST_REDO_RENEWAL_ROLE").ok().as_deref() != Some(role) {
            return;
        }
        let initial = lease.expires.load(Ordering::Acquire);
        tokio::time::timeout(Duration::from_secs(45), async {
            loop {
                lease.check().unwrap();
                if lease.expires.load(Ordering::Acquire) > initial {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        })
        .await
        .unwrap();
    }
    #[tokio::test]
    #[ignore = "requires a disposable S3 bucket via TEST_REDO_S3_URI"]
    async fn real_s3_conditional_publication_native_promotion_and_cold_read() {
        let base = std::env::var("TEST_REDO_S3_URI").unwrap();
        let mut location = Location::parse(&base)
            .unwrap()
            .child(&[&archive::unique_id().unwrap()])
            .unwrap();
        let client = location.client().await.unwrap();
        let writer = client.claim(None).await.unwrap();
        renewal_hold(&writer, "writer").await;
        let mut meta = Meta::new(10, serde_json::json!({})).unwrap();
        client
            .publish(&writer.token, &meta, &[], &[], false)
            .await
            .unwrap();
        client.finish(&writer.token).await.unwrap();
        let record = codec::Record::ddl(
            "db",
            "t",
            1,
            20,
            3,
            &format!(
                "CREATE TABLE db.t(id INT PRIMARY KEY) /*{}*/",
                "x".repeat(super::super::multipart::PART_SIZE * 2)
            ),
            Default::default(),
        )
        .unwrap();
        let mut bytes = Vec::new();
        codec::write_frame(&mut bytes, &record).unwrap();
        let name = format!(
            "ticdc-rs_default_{}_ddl_20_{}.log",
            meta.id,
            archive::unique_id().unwrap()
        );
        let segment = Segment {
            name: name.clone(),
            size: bytes.len() as u64,
            sha: hash(&bytes),
            min_ts: 20,
            max_ts: 20,
            first_seq: 101,
            last_seq: 101,
        };
        let local = std::env::temp_dir().join(format!(
            "ticdc-rs-s3-test-{}",
            archive::unique_id().unwrap()
        ));
        std::fs::create_dir(&local).unwrap();
        std::fs::write(local.join(&name), &bytes).unwrap();
        client.stage(&local, &segment, 2).await.unwrap();
        assert!(client.stage(&local, &segment, 2).await.is_err());
        assert!(client.get(&name, LIMIT).await.unwrap().is_none());
        assert_eq!(
            client.root().await.unwrap().unwrap().meta.unwrap().resolved,
            10
        );
        meta.resolved = 20;
        client
            .publish(
                &writer.token,
                &meta,
                std::slice::from_ref(&segment),
                &[],
                false,
            )
            .await
            .unwrap();
        assert!(client.get(&name, LIMIT).await.unwrap().is_none());
        let (root, pin) = client.pin(None).await.unwrap();
        renewal_hold(&pin, "reader").await;
        assert_eq!(root.meta.as_ref().unwrap().resolved, 20);
        assert_eq!(client.catalog(&root).await.unwrap()[&name], segment);
        let download = local.join("download");
        client.download(&segment, &download).await.unwrap();
        assert_eq!(std::fs::read(download.join(&name)).unwrap(), bytes);
        location.root = local.join("cache");
        for checkpoint in [10, 15] {
            let mut reader = archive::Reader::open_location(&location).await.unwrap();
            assert_eq!(reader.first(checkpoint, 20).await.unwrap(), Some(20));
            assert_eq!(reader.batch(20, 0, 1024).await.unwrap()[0].0, 101);
            reader.close().await.unwrap();
        }
        client.finish(&writer.token).await.unwrap();
        assert!(client.get(&name, LIMIT).await.unwrap().is_some());
        assert!(client.get(&stage(&name), LIMIT).await.unwrap().is_none());
        let independent = Client::open(&location.uri).await.unwrap();
        assert!(independent.claim(None).await.is_err());
        let replacement = independent.claim(Some(&writer.token)).await.unwrap();
        assert!(client.owned(&writer.token).await.is_err());
        meta.checkpoint = 20;
        meta.retained_from = Some(20);
        assert!(!independent
            .publish(
                &replacement.token,
                &meta,
                &[],
                std::slice::from_ref(&name),
                true
            )
            .await
            .unwrap());
        pin.close().await.unwrap();
        assert!(independent
            .publish(
                &replacement.token,
                &meta,
                &[],
                std::slice::from_ref(&name),
                true
            )
            .await
            .unwrap());
        independent.collect(&replacement.token).await.unwrap();
        assert!(independent.get(&name, LIMIT).await.unwrap().is_none());
        assert!(independent
            .catalog(&independent.root().await.unwrap().unwrap())
            .await
            .unwrap()
            .is_empty());
        replacement.close().await.unwrap();
        drop(writer);
        assert_eq!(independent.root().await.unwrap().unwrap().last_seq, 101);
        // Even an entirely pruned catalog keeps the allocation cursor. A cold
        // writer must not reuse a DDL witness/intent identity after GC.
        let mut resumed = archive::Writer::open_location(&location, None, 1 << 20)
            .await
            .unwrap();
        resumed.begin().await.unwrap();
        resumed
            .append(vec![codec::Record::ddl(
                "db",
                "t",
                1,
                30,
                3,
                "CREATE TABLE db.t(id INT PRIMARY KEY)",
                Default::default(),
            )
            .unwrap()])
            .await
            .unwrap();
        resumed.commit(serde_json::json!({}), 30, 20).await.unwrap();
        resumed.close().await.unwrap();
        drop(resumed);
        std::fs::remove_dir_all(&location.root).unwrap();
        let mut reader = archive::Reader::open_location(&location).await.unwrap();
        assert_eq!(reader.first(20, 30).await.unwrap(), Some(30));
        assert_eq!(reader.batch(30, 0, 1024).await.unwrap()[0].0, 102);
        reader.close().await.unwrap();
        std::fs::remove_dir_all(local).unwrap();
    }
}
