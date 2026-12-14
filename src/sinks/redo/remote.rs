//! Conditional S3 publication. Only root-reachable index records are committed;
//! native .log files are promoted from private blobs after that publication.
use super::{
    archive::{self, Meta},
    codec, msgpack,
};
use anyhow::{ensure, Context, Result};
use object_store::{
    path::Path as ObjectPath, Attribute, Attributes, GetOptions, ObjectMeta, ObjectStore, PutMode,
    PutMultipartOptions, PutOptions, UpdateVersion,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, BTreeSet},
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
                ensure!(!private, "native Go redo storage contains Rust publication objects; use its valid control manifest");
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
        let url = crate::go_uri::Uri::parse(&uri.replace('+', "%2B"))?;
        if matches!(url.scheme.as_str(), "file" | "local" | "nfs") {
            return Ok(Self {
                uri: uri.into(),
                root: archive::storage(uri)?,
                s3: false,
                client: Arc::default(),
                reader_owner: None,
            });
        }
        crate::s3_native::validate(uri)?;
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
include!("remote/remote_inline_tests.rs");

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
        ensure!(objects.keys().all(|name| !name.split('/').any(|p| p == "_ticdc_rs")
            && !name.rsplit('/').next().is_some_and(|n| n.starts_with("ticdc-rs_"))),
            "native Go redo storage contains Rust publication objects; use its valid control manifest");
        Ok(objects)
    }
    async fn native_get(&self, object: &ObjectMeta, max: u64) -> Result<object_store::GetResult> {
        ensure!(
            object.size <= max,
            "native S3 redo object exceeds size limit"
        );
        ensure!(
            object.e_tag.is_some(),
            "S3 endpoint must return object ETags"
        );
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
            result.meta.size == object.size && result.meta.e_tag == object.e_tag,
            "native S3 redo object changed during download"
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
        ensure!(hash(&bytes) == pointer.sha, "S3 redo index checksum mismatch");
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
            Some(self.compact_index(files.into_values(), INDEX_PAGE_BYTES).await?)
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
include!("remote/remote_inline_tests_2.rs");

#[cfg(test)]
#[path = "remote/remote_probe_test.rs"]
mod probe_tests;

#[cfg(test)]
#[path = "remote/remote_lease_test.rs"]
mod lease_tests;

#[cfg(test)]
#[path = "remote/tests.rs"]
mod tests;
