//! Process-local immutable value files shared by independent disposable stores.
use super::*;
use std::{
    borrow::Cow,
    collections::{HashMap, VecDeque},
    io::{Read, Write},
    sync::{Mutex, Weak},
};
pub(super) const HEADER: usize = 73;
pub(super) const MIN_FILE: usize = 1 << 20;
pub(super) type Key = [u8; 32];
struct Root {
    path: PathBuf,
    _lock: File,
}
impl Drop for Root {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.path);
    }
}
pub(crate) struct Cache {
    node: Option<Arc<Node>>,
    root: Arc<Root>,
    entries: Mutex<HashMap<Key, Weak<Slot>>>,
    memory_limit: u64,
    resident: Arc<AtomicU64>,
}
enum Content {
    File(PathBuf),
    Resident {
        bytes: Box<[u8]>,
        used: Arc<AtomicU64>,
    },
}
struct Slot {
    key: Key,
    owner: Weak<Cache>,
    value: Mutex<Weak<Blob>>,
}

impl Drop for Slot {
    fn drop(&mut self) {
        if let Some(owner) = self.owner.upgrade() {
            let mut entries = owner.entries.lock().unwrap();
            if entries
                .get(&self.key)
                .is_some_and(|entry| std::ptr::eq(entry.as_ptr(), self))
            {
                entries.remove(&self.key);
            }
        }
    }
}

pub(super) struct Blob {
    node: Option<Arc<Node>>,
    content: Content,
    pub bytes: u64,
    _slot: Arc<Slot>,
    _root: Arc<Root>,
}
impl Drop for Blob {
    fn drop(&mut self) {
        match &mut self.content {
            Content::File(path) => {
                let _ = fs::remove_file(path);
                if let Some(node) = &self.node {
                    node.release_spill(self.bytes);
                }
            }
            Content::Resident { bytes, used } => {
                // Release the allocation before a concurrent producer can
                // consume the returned budget.
                drop(std::mem::take(bytes));
                let previous = used.fetch_sub(self.bytes, Ordering::Relaxed);
                debug_assert!(previous >= self.bytes);
            }
        }
    }
}
impl Blob {
    pub(super) fn disk_bytes(&self) -> u64 {
        match self.content {
            Content::File(_) => self.bytes,
            Content::Resident { .. } => 0,
        }
    }
    fn encoded(&self) -> Result<Cow<'_, [u8]>> {
        match &self.content {
            Content::Resident { bytes, .. } => Ok(Cow::Borrowed(bytes)),
            Content::File(path) => super::storage::blocking(|| {
                let mut file = File::open(path)?;
                let size = file.metadata()?.len();
                ensure!(
                    size <= row_storage::MAX_RAW as u64 + 32,
                    "source payload file exceeds bound"
                );
                let mut bytes = Vec::with_capacity(size as usize);
                std::io::Read::by_ref(&mut file)
                    .take(row_storage::MAX_RAW as u64 + 33)
                    .read_to_end(&mut bytes)?;
                Ok(Cow::Owned(bytes))
            }),
        }
    }
}
impl Cache {
    pub(crate) fn bind_node(&mut self, node: Arc<Node>) {
        self.node = Some(node);
    }
    pub(crate) fn open(root: &Path) -> Result<Arc<Self>> {
        fs::create_dir_all(root)?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(root, fs::Permissions::from_mode(0o700))?;
        }
        let mut options = OpenOptions::new();
        options.read(true).write(true).create(true).truncate(false);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        let lock = options.open(root.join("owner.lock"))?;
        lock.try_lock()
            .context("source payload cache already owned")?;
        // A new server holds its data-directory lock. These private files have
        // no authoritative checkpoint and can be rebuilt from TiKV.
        for entry in fs::read_dir(root)? {
            let entry = entry?;
            if entry.file_name().to_string_lossy().starts_with("session-") {
                ensure!(
                    entry.file_type()?.is_dir(),
                    "invalid private payload session"
                );
                fs::remove_dir_all(entry.path())?;
            }
        }
        let path = root.join(format!(
            "session-{}-{}",
            std::process::id(),
            uuid::Uuid::new_v4()
        ));
        fs::create_dir(&path)?;
        Ok(Arc::new(Self {
            node: None,
            root: Arc::new(Root { path, _lock: lock }),
            entries: Mutex::default(),
            memory_limit: 0,
            resident: Arc::default(),
        }))
    }
    #[cfg(test)]
    pub(crate) fn with_memory(root: &Path, limit: u64) -> Result<Arc<Self>> {
        ensure!(
            limit <= 1 << 40,
            "source payload memory quota must be 0..1 TiB"
        );
        let mut cache = Self::open(root)?;
        Arc::get_mut(&mut cache).unwrap().memory_limit = limit;
        Ok(cache)
    }
    #[cfg(test)]
    pub(super) fn resident_bytes(&self) -> u64 {
        self.resident.load(Ordering::Relaxed)
    }
    pub(super) fn put(self: &Arc<Self>, key: Key, bytes: &[u8]) -> Result<Arc<Blob>> {
        let slot = {
            let mut entries = self.entries.lock().unwrap();
            let entry = entries.entry(key).or_default();
            if let Some(slot) = entry.upgrade() {
                slot
            } else {
                let slot = Arc::new(Slot {
                    key,
                    owner: Arc::downgrade(self),
                    value: Mutex::default(),
                });
                *entry = Arc::downgrade(&slot);
                slot
            }
        };
        // Only producers of the same digest wait for its file to be written.
        let mut value = slot.value.lock().unwrap();
        if let Some(blob) = value.upgrade() {
            return Ok(blob);
        }
        let charge = (bytes.len() as u64).div_ceil(4096) * 4096;
        let resident = self
            .resident
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |used| {
                (charge <= self.memory_limit.saturating_sub(used)).then(|| used + charge)
            })
            .is_ok();
        let (content, allocated) =
            if resident {
                let bytes = bytes.to_vec().into_boxed_slice();
                (
                    Content::Resident {
                        bytes,
                        used: self.resident.clone(),
                    },
                    charge,
                )
            } else {
                // Use a unique file name: an expired owner's destructor must never
                // unlink a newer file with the same digest.
                let path = self
                    .root
                    .path
                    .join(format!("{}.value", uuid::Uuid::new_v4()));
                let mut options = OpenOptions::new();
                options.write(true).create_new(true);
                #[cfg(unix)]
                {
                    use std::os::unix::fs::OpenOptionsExt;
                    options.mode(0o600);
                }
                let result = (|| -> Result<u64> {
                    let mut file = options.open(&path)?;
                    file.write_all(bytes)?;
                    let meta = file.metadata()?;
                    #[cfg(unix)]
                    {
                        use std::os::unix::fs::MetadataExt;
                        Ok(meta.blocks() * 512)
                    }
                    #[cfg(not(unix))]
                    {
                        Ok(meta.len())
                    }
                })();
                let allocated = match result {
                    Ok(v) => v,
                    Err(error) => {
                        let _ = fs::remove_file(&path);
                        return Err(error);
                    }
                };
                let allocated = allocated.max((bytes.len() as u64).div_ceil(4096) * 4096);
                if let Some(node) = &self.node {
                    if let Err(error) = node.charge_spill(allocated) {
                        let _ = fs::remove_file(path);
                        return Err(error);
                    }
                }
                (Content::File(path), allocated)
            };
        let blob = Arc::new(Blob {
            node: self.node.clone(),
            content,
            bytes: allocated,
            _slot: slot.clone(),
            _root: self.root.clone(),
        });
        *value = Arc::downgrade(&blob);
        Ok(blob)
    }
}
#[derive(Default)]
pub(super) struct Pins {
    pub values: HashMap<Key, Arc<Blob>>,
    pub queue: VecDeque<Key>,
    pub bytes: u64,
    pub disk_bytes: u64,
    pub readers: usize,
    pub clear_when_idle: bool,
}
/// Keep immutable values alive across the LSM snapshot's buffered row handoff. The
/// statement can finish before its consumer has decoded the queued reference.
pub(super) struct Reading<'a> {
    pins: &'a Mutex<Pins>,
}
impl<'a> Reading<'a> {
    pub fn new(pins: &'a Mutex<Pins>) -> Self {
        pins.lock().unwrap().readers += 1;
        Self { pins }
    }
}
impl Drop for Reading<'_> {
    fn drop(&mut self) {
        let mut pins = self.pins.lock().unwrap();
        pins.readers -= 1;
        if pins.readers == 0 && pins.clear_when_idle {
            pins.queue.clear();
            pins.bytes = 0;
            pins.disk_bytes = 0;
            pins.clear_when_idle = false;
            let released = std::mem::take(&mut pins.values);
            drop(pins);
            drop(released);
        }
    }
}
// The digest ends here. Retirement can identify the reference without
// copying the rest of the encoded row.
pub(super) const REFERENCE_KEY_END: usize = 9 + 32;
pub(super) fn is_reference(raw: &[u8]) -> bool {
    raw.starts_with(b"\xffSRC\x02")
}
pub(super) fn logical_len(raw: &[u8]) -> Result<usize> {
    if !is_reference(raw) {
        return row_storage::logical_len(raw);
    }
    ensure!(raw.len() >= HEADER, "truncated source payload reference");
    let size = u32::from_le_bytes(raw[5..9].try_into()?) as usize;
    ensure!(
        (row_storage::MIN_RAW..=row_storage::MAX_RAW).contains(&size) && raw.len() < size,
        "invalid source payload reference length"
    );
    let mut checksum = Sha256::new();
    checksum.update(&raw[..41]);
    checksum.update(&raw[HEADER..]);
    ensure!(
        raw[41..HEADER] == checksum.finalize()[..],
        "source payload reference checksum mismatch"
    );
    Ok(size)
}
pub(super) fn key(raw: &[u8]) -> Result<Key> {
    logical_len(raw)?;
    ensure!(is_reference(raw), "source payload reference absent");
    Ok(raw[9..REFERENCE_KEY_END].try_into()?)
}
pub(super) fn decode(raw: &[u8], pins: &Mutex<Pins>) -> Result<EventRow> {
    if !is_reference(raw) {
        return row_storage::decode(raw);
    }
    let size = logical_len(raw)?;
    let key = key(raw)?;
    let blob = pins
        .lock()
        .unwrap()
        .values
        .get(&key)
        .cloned()
        .context("source payload lease missing")?;
    let bytes = blob.encoded()?;
    ensure!(
        bytes.len() <= row_storage::MAX_RAW + 32,
        "source payload file exceeds bound"
    );
    ensure!(
        Key::from(Sha256::digest(&bytes)) == key,
        "source payload checksum mismatch"
    );
    let mut content = row_storage::decode(&bytes)?;
    let value = std::mem::take(&mut content.value);
    let old_value = std::mem::take(&mut content.old_value);
    ensure!(
        content == EventRow::default(),
        "source payload contains row metadata"
    );
    let mut row = EventRow::decode(&raw[HEADER..])?;
    ensure!(
        row.value.is_empty() && row.old_value.is_empty(),
        "source payload reference contains inline values"
    );
    row.value = value;
    row.old_value = old_value;
    ensure!(
        row.encoded_len() == size,
        "source payload logical size mismatch"
    );
    Ok(row)
}
