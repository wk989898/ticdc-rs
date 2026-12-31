//! Ordered key layout and quota accounting for the disposable source sorter.
use super::{failure, timestamp};
use anyhow::Result;
use std::{fs, path::Path};

#[cfg(all(feature = "sorter-lsm", not(feature = "sorter-btree")))]
#[path = "rocksdb.rs"]
mod backend;
#[cfg(feature = "sorter-btree")]
#[path = "btree.rs"]
mod backend;
#[cfg(not(any(feature = "sorter-lsm", feature = "sorter-btree")))]
compile_error!("enable sorter-lsm or sorter-btree to build ticdc-rs");

#[cfg(not(feature = "sorter-btree"))]
mod routing;
#[cfg(not(feature = "sorter-btree"))]
use routing::Routing;
#[cfg(feature = "sorter-btree")]
#[derive(Default)]
struct Routing;

mod database;
pub(crate) use database::Node;
use database::WriteTransaction;
pub(super) use database::{Database, View};
pub(super) type Slice = Box<[u8]>;

fn logical_key<'a>(key: &'a [u8], prefix: &[u8; 8]) -> Result<&'a [u8]> {
    key.strip_prefix(prefix.as_slice())
        .ok_or_else(|| failure("node sorter namespace mismatch"))
}

/// A capture shares its event store across all feeds. Keep its cache independent
/// of changefeed flow control, as in the TiCDC event store.
#[derive(Clone, Copy)]
enum Memory {
    Capture,
    Standalone(u64),
    Schema(u64),
}

impl Memory {
    fn cache_bytes(self) -> usize {
        match self {
            // redb caches entire power-of-two leaf allocations. A 32 KiB
            // value plus its key can occupy a 64 KiB leaf for a prewrite
            // and another for the committed event.
            #[cfg(feature = "sorter-btree")]
            Self::Capture => 128 << 20,
            #[cfg(not(feature = "sorter-btree"))]
            Self::Capture => 1 << 30,
            Self::Standalone(bytes) | Self::Schema(bytes) => {
                usize::try_from(bytes / 4).unwrap_or(usize::MAX)
            }
        }
    }

    #[cfg(not(feature = "sorter-btree"))]
    fn write_buffers(self) -> (usize, i32) {
        match self {
            // Native Pebble splits 1 GiB of 64 MiB memtables across its DBs.
            Self::Capture => (64 << 20, 16 / routing::SHARDS as i32),
            Self::Standalone(bytes) | Self::Schema(bytes) => {
                ((bytes / 8).clamp(256 << 10, 8 << 20) as usize, 2)
            }
        }
    }
}

#[derive(Clone, Copy)]
pub(super) enum Index {
    Prewrite = 1,
    Commit,
    Rollback,
    Scanned,
    Event,
    Delivery,
    Head,
    HeadTime,
}

pub(super) fn key(index: Index, parts: &[&[u8]]) -> Vec<u8> {
    let mut key = Vec::with_capacity(1 + parts.iter().map(|p| p.len()).sum::<usize>());
    key.push(index as u8);
    for part in parts {
        key.extend_from_slice(part);
    }
    key
}

// A namespace byte always leaves a finite successor.
pub(super) fn end(mut prefix: Vec<u8>) -> Vec<u8> {
    while prefix.last() == Some(&255) {
        prefix.pop();
    }
    *prefix.last_mut().expect("index has a finite successor") += 1;
    prefix
}

pub(super) fn time(key: &[u8]) -> Result<u64> {
    timestamp(
        key.get(1..9)
            .ok_or_else(|| failure("truncated sorter timestamp key"))?,
    )
}

#[derive(Clone, Copy, Default)]
pub(super) struct Usage {
    pub(super) live: u64,
    pub(super) written: u64,
    pub(super) rows: u64,
    pub(super) bytes: u64,
}

pub(super) struct Transaction {
    pub(super) recent: super::events::RecentKeys,
    tx: WriteTransaction,
    pub(super) usage: Usage,
}

impl Usage {
    fn cost(key: &[u8], value_len: u64) -> u64 {
        key.len() as u64 + value_len + 32
    }

    fn put(&mut self, key: &[u8], old_len: Option<u64>, new_len: u64, budget: u64) -> Result<()> {
        let old = old_len.map_or(0, |len| Self::cost(key, len));
        let cost = Self::cost(key, new_len);
        let live = self.live.saturating_sub(old).saturating_add(cost);
        if live > budget {
            return Err(failure("database or disk is full (source sorter quota)"));
        }
        self.live = live;
        self.written = self.written.saturating_add(cost);
        Ok(())
    }

    pub(super) fn remove(&mut self, key: &[u8], value_len: u64) {
        self.live = self.live.saturating_sub(Self::cost(key, value_len));
        self.written = self.written.saturating_add(Self::cost(key, 0));
    }
}

// Database I/O can park a worker. Current-thread unit test
// runtimes have no workers to hand off to.
pub(super) fn blocking<T>(operation: impl FnOnce() -> T) -> T {
    if tokio::runtime::Handle::try_current()
        .is_ok_and(|handle| handle.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread)
    {
        tokio::task::block_in_place(operation)
    } else {
        operation()
    }
}

/// Count the actual filesystem blocks allocated to the source cache.
pub(super) fn allocated(path: &Path) -> Result<u64> {
    let mut total = 0;
    for entry in fs::read_dir(path).map_err(failure)? {
        let entry = entry.map_err(failure)?;
        let metadata = match entry.metadata() {
            Ok(metadata) => metadata,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
            Err(error) => return Err(failure(error)),
        };
        if metadata.is_dir() {
            match allocated(&entry.path()) {
                Ok(bytes) => total += bytes,
                Err(error) if !entry.path().exists() => {
                    log::debug!("removed sorter directory: {error}")
                }
                Err(error) => return Err(error),
            }
        } else {
            #[cfg(unix)]
            {
                use std::os::unix::fs::MetadataExt;
                total += metadata.blocks() * 512;
            }
            #[cfg(not(unix))]
            {
                total += metadata.len();
            }
        }
    }
    Ok(total)
}
