//! Read the original Go local redo directory without a Rust publication index.
use super::{archive::Meta, codec, msgpack};
use anyhow::{ensure, Context, Result};
use sha2::{Digest, Sha256};
use std::{
    fs,
    path::{Path, PathBuf},
};

pub(super) struct Log {
    pub path: PathBuf,
    pub kind: u64,
    pub temporary: bool,
}

fn group(prefix: &str) -> Result<String> {
    let (_, name) = prefix
        .split_once('_')
        .context("invalid native redo file name")?;
    Ok(if name.contains('_') {
        name.into()
    } else {
        format!("default_{name}")
    })
}

fn entries(root: &Path) -> Result<Vec<PathBuf>> {
    fn visit(root: &Path, depth: usize, files: &mut Vec<PathBuf>) -> Result<()> {
        ensure!(depth <= 16, "native redo directory exceeds 16 levels");
        for entry in fs::read_dir(root)? {
            let entry = entry?;
            if entry.file_type()?.is_dir() {
                visit(&entry.path(), depth + 1, files)?;
            } else if entry.file_type()?.is_file() {
                files.push(entry.path());
            }
        }
        Ok(())
    }
    let mut files = Vec::new();
    visit(root, 0, &mut files)?;
    files.sort();
    Ok(files)
}

pub(super) fn exists(root: &Path) -> Result<bool> {
    Ok(fs::read_dir(root)?.any(|entry| {
        entry.is_ok_and(|e| {
            e.file_type().is_ok_and(|t| t.is_file())
                && e.path().extension().is_some_and(|x| x == "meta")
        })
    }))
}

#[derive(Default)]
pub(super) struct Metadata {
    identity: Option<String>,
    checkpoint: u64,
    resolved: u64,
}
impl Metadata {
    pub fn add(&mut self, name: &str, bytes: &[u8]) -> Result<()> {
        let prefix = name
            .rsplit_once("_meta_")
            .context("invalid native redo metadata name")?
            .0;
        let current = group(prefix)?;
        ensure!(
            self.identity.as_ref().is_none_or(|id| id == &current),
            "native redo storage contains multiple changefeeds"
        );
        self.identity = Some(current);
        ensure!(bytes.len() <= 65536, "oversized native redo metadata");
        if bytes.is_empty() {
            return Ok(());
        }
        let value = msgpack::decode(bytes)?;
        ensure!(
            value.get("version").is_nil() || value.get("version").uint()? == codec::META_VERSION,
            "unsupported native redo metadata version"
        );
        self.checkpoint = self.checkpoint.max(value.get("checkpointTs").uint()?);
        self.resolved = self.resolved.max(value.get("resolvedTs").uint()?);
        Ok(())
    }
    pub fn finish(self, storage: &[u8]) -> Result<Meta> {
        let identity = self.identity.context("native redo metadata is missing")?;
        let (checkpoint, resolved) = (self.checkpoint, self.resolved);
        ensure!(
            checkpoint > 0 && checkpoint <= resolved,
            "invalid native redo watermarks"
        );
        // Credentials and disposable cache paths must not change remote replay
        // identity. Local archives retain their original absolute-path binding.
        let mut hash = Sha256::new();
        hash.update(storage);
        hash.update([0]);
        hash.update(identity.as_bytes());
        let hex = format!("{:x}", hash.finalize());
        Ok(Meta {
            version: 1,
            id: format!(
                "{}-{}-{}-{}-{}",
                &hex[..8],
                &hex[8..12],
                &hex[12..16],
                &hex[16..20],
                &hex[20..32]
            ),
            base: checkpoint - 1,
            checkpoint,
            resolved,
            retained_from: None,
            capture: serde_json::json!({"native":true,"native_group":identity,"baseline":checkpoint}),
        })
    }
}

pub(super) fn metadata(root: &Path) -> Result<Meta> {
    ensure!(
        !root.join("remote.json").exists(),
        "this is a private S3 cache; use its s3:// archive URI"
    );
    let mut meta = Metadata::default();
    for path in entries(root)? {
        let Some(name) = path.file_name().and_then(|s| s.to_str()) else {
            continue;
        };
        if name.ends_with(".meta") {
            ensure!(
                fs::metadata(&path)?.len() <= 65536,
                "oversized native redo metadata"
            );
            meta.add(name, &fs::read(&path)?)?;
        }
    }
    meta.finish(root.canonicalize()?.as_os_str().as_encoded_bytes())
}

pub(super) fn log(name: &str, meta: &Meta) -> Result<Option<(u64, bool)>> {
    let temporary = name.ends_with(".log.tmp");
    if !name.ends_with(".log") && !temporary {
        return Ok(None);
    }
    let mut parts = name.rsplitn(4, '_');
    let _uuid = parts.next();
    let ts: u64 = parts
        .next()
        .context("missing native redo file timestamp")?
        .parse()?;
    let kind = match parts.next() {
        Some("row") => 1,
        Some("ddl") => 2,
        _ => return Ok(None),
    };
    ensure!(
        group(parts.next().context("missing native redo file identity")?)?
            == meta.capture["native_group"],
        "native redo log belongs to another changefeed"
    );
    Ok(
        (temporary || ts > meta.checkpoint || kind == 2 && ts == meta.checkpoint)
            .then_some((kind, temporary)),
    )
}

pub(super) fn logs(root: &Path, meta: &Meta) -> Result<Vec<Log>> {
    let mut result = Vec::new();
    for path in entries(root)? {
        let Some(name) = path.file_name().and_then(|s| s.to_str()) else {
            continue;
        };
        if let Some((kind, temporary)) = log(name, meta)? {
            result.push(Log {
                path,
                kind,
                temporary,
            });
        }
    }
    Ok(result)
}

pub(super) fn check_snapshot(before: &Meta, after: &Meta) -> Result<()> {
    ensure!(
        before.id == after.id
            && before.checkpoint == after.checkpoint
            && before.resolved == after.resolved,
        "native Go redo metadata changed during snapshot; stop the producer and retry"
    );
    Ok(())
}

#[cfg(test)]
#[path = "native/tests.rs"]
pub(super) mod tests;
