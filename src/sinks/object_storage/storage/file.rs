//! Local storage publication uses the same conditional writes as the S3 path.
//! A stable dataset lock covers the condition check and atomic publication.
use super::*;
use std::{
    fs::{self, File, OpenOptions},
    io::{Read, Write},
    path::{Component, Path as FsPath, PathBuf},
};

pub(super) fn location(raw: &str) -> Result<PathBuf> {
    let uri = crate::go_uri::Uri::parse(raw)?;
    ensure!(
        matches!(uri.scheme.as_str(), "file" | "local")
            && uri.user.is_none()
            && uri.query.is_empty()
            && uri.fragment.is_empty(),
        "local storage requires file:///PATH or local:///PATH without backend options"
    );
    use std::os::unix::ffi::OsStringExt;
    let path = PathBuf::from(std::ffi::OsString::from_vec(uri.path));
    ensure!(
        path.is_absolute() && path.parent().is_some(),
        "local storage requires a dedicated absolute directory"
    );
    Ok(path)
}

fn directory(path: &FsPath) -> Result<()> {
    if path.is_dir() {
        return Ok(());
    }
    let parent = path.parent().context("storage directory has no parent")?;
    directory(parent)?;
    match fs::create_dir(path) {
        Ok(()) => {}
        Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists && path.is_dir() => {}
        Err(e) => return Err(e.into()),
    }
    File::open(parent)?.sync_all()?;
    Ok(())
}

#[derive(Clone)]
pub(super) struct Store {
    root: PathBuf,
}
impl Store {
    pub(super) async fn open_group(uri: &str) -> Result<Option<Self>> {
        let root = location(uri)?;
        tokio::task::spawn_blocking(move || {
            if root.join(super::group::PATH).try_exists()? {
                Ok(Some(Self {
                    root: root.canonicalize()?,
                }))
            } else {
                Ok(None)
            }
        })
        .await?
    }

    pub(super) async fn open(uri: &str) -> Result<Self> {
        let root = location(uri)?;
        tokio::task::spawn_blocking(move || {
            directory(&root)?;
            let root = root.canonicalize()?;
            ensure!(
                root.parent().is_some(),
                "local storage requires a dedicated directory"
            );
            // A concurrent opener may observe mkdir before its creator syncs
            // the parent. Persist both directory entries before publishing.
            File::open(root.parent().unwrap())?.sync_all()?;
            directory(&root.join("_ticdc_rs"))?;
            File::open(&root)?.sync_all()?;
            let store = Self { root };
            store.lock()?;
            File::open(store.root.join("_ticdc_rs"))?.sync_all()?;
            Ok(store)
        })
        .await?
    }
    fn path(&self, name: &str) -> Result<PathBuf> {
        let path = FsPath::new(name);
        ensure!(
            !name.is_empty() && path.components().all(|p| matches!(p, Component::Normal(_))),
            "invalid storage object path"
        );
        Ok(self.root.join(path))
    }
    fn lock(&self) -> Result<File> {
        let lock = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(self.root.join("_ticdc_rs/file.lock"))?;
        lock.lock()?;
        Ok(lock)
    }
    fn read(&self, name: &str, limit: usize) -> Result<Option<(Vec<u8>, UpdateVersion)>> {
        let path = self.path(name)?;
        let file = match File::open(&path) {
            Ok(file) => file,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(e) => return Err(e.into()),
        };
        let meta = file.metadata()?;
        ensure!(
            meta.is_file() && meta.len() <= limit as u64,
            "storage object exceeds expected size limit"
        );
        let mut bytes = Vec::new();
        file.take(limit as u64 + 1).read_to_end(&mut bytes)?;
        ensure!(
            bytes.len() <= limit,
            "storage object exceeds expected size limit"
        );
        let version = UpdateVersion {
            e_tag: Some(hash(&bytes)),
            version: None,
        };
        Ok(Some((bytes, version)))
    }
    pub(super) async fn get(
        &self,
        name: &str,
        limit: usize,
    ) -> Result<Option<(Vec<u8>, UpdateVersion)>> {
        let store = self.clone();
        let name = name.to_owned();
        tokio::task::spawn_blocking(move || store.read(&name, limit)).await?
    }
    pub(super) async fn put(
        &self,
        name: &str,
        bytes: Vec<u8>,
        mode: PutMode,
    ) -> Result<UpdateVersion> {
        let store = self.clone();
        let name = name.to_owned();
        tokio::task::spawn_blocking(move || {
            let _lock = store.lock()?;
            let path = store.path(&name)?;
            match &mode {
                PutMode::Create => {
                    if path.try_exists()? {
                        return Err(object_store::Error::AlreadyExists {
                            path: name.clone(),
                            source: "local storage object exists".into(),
                        }
                        .into());
                    }
                }
                PutMode::Update(expected) => {
                    let actual = store.read(&name, 64 << 20)?.map(|v| v.1);
                    if actual.as_ref() != Some(expected) {
                        return Err(object_store::Error::Precondition {
                            path: name.clone(),
                            source: "local storage object changed".into(),
                        }
                        .into());
                    }
                }
                PutMode::Overwrite => {}
            }
            let parent = path.parent().context("storage object has no parent")?;
            directory(parent)?;
            let stage = Pending(parent.join(format!(".ticdc-rs-{}.pending", uuid::Uuid::new_v4())));
            let mut output = OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(&stage.0)?;
            output.write_all(&bytes)?;
            output.sync_all()?;
            drop(output);
            if matches!(mode, PutMode::Create) {
                fs::hard_link(&stage.0, &path).map_err(|e| {
                    if e.kind() == std::io::ErrorKind::AlreadyExists {
                        anyhow::Error::new(object_store::Error::AlreadyExists {
                            path: name,
                            source: e.into(),
                        })
                    } else {
                        e.into()
                    }
                })?;
            } else {
                fs::rename(&stage.0, &path)?;
            }
            drop(stage);
            File::open(parent)?.sync_all()?;
            Ok(UpdateVersion {
                e_tag: Some(hash(&bytes)),
                version: None,
            })
        })
        .await?
    }
    pub(super) async fn remove(&self, name: &str) -> Result<()> {
        let store = self.clone();
        let name = name.to_owned();
        tokio::task::spawn_blocking(move || {
            let _lock = store.lock()?;
            let path = store.path(&name)?;
            fs::remove_file(&path)?;
            File::open(path.parent().unwrap())?.sync_all()?;
            Ok(())
        })
        .await?
    }
    pub(super) async fn expire(
        &self,
        cutoff: String,
        cancelled: Arc<std::sync::atomic::AtomicBool>,
    ) -> Result<usize> {
        let store = self.clone();
        tokio::task::spawn_blocking(move || {
            let lock = OpenOptions::new()
                .read(true)
                .write(true)
                .open(store.root.join("_ticdc_rs/file.lock"))?;
            loop {
                if cancelled.load(Ordering::Acquire) {
                    return Ok(0);
                }
                match lock.try_lock() {
                    Ok(()) => break,
                    Err(std::fs::TryLockError::WouldBlock) => {
                        std::thread::sleep(Duration::from_millis(50))
                    }
                    Err(error) => return Err(error.into()),
                }
            }
            // Keep only the current directory iterators, rather than loading
            // a potentially large prefix into memory. Never follow symlinks.
            let mut directories = vec![(store.root.clone(), fs::read_dir(&store.root)?)];
            let mut removed = 0;
            while let Some((parent, entries)) = directories.last_mut() {
                if cancelled.load(Ordering::Acquire) {
                    break;
                }
                let Some(entry) = entries.next() else {
                    let (path, _) = directories.pop().unwrap();
                    if path != store.root && fs::remove_dir(&path).is_ok() {
                        File::open(path.parent().unwrap())?.sync_all()?;
                    }
                    continue;
                };
                let entry = entry?;
                let path = entry.path();
                let kind = match entry.file_type() {
                    Ok(kind) => kind,
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
                    Err(e) => return Err(e.into()),
                };
                if kind.is_dir() {
                    directories.push((path.clone(), fs::read_dir(path)?));
                } else if super::cleanup::expired(
                    &path.strip_prefix(&store.root)?.to_string_lossy(),
                    &cutoff,
                ) {
                    match fs::remove_file(&path) {
                        Ok(()) => {
                            File::open(parent)?.sync_all()?;
                            removed += 1;
                        }
                        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                        Err(e) => return Err(e.into()),
                    }
                }
            }
            Ok(removed)
        })
        .await?
    }
}
struct Pending(PathBuf);
impl Drop for Pending {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.0);
    }
}

#[cfg(test)]
#[path = "file/tests.rs"]
mod tests;
