//! Reclaim only private coverage below the authoritative published prefix.
//! The index remains reachable until files and exact metadata retire together.
use super::{
    closing::Closed,
    hash,
    index::{self, Index, Receipt},
    protocol::Fact,
    read, store, Keeper,
};
use crate::compat::collections::BTreeMap;
use crate::{
    presence::Authority,
    redo::{managed, Location, Meta},
};
use anyhow::{ensure, Context, Result};
use serde::{Deserialize, Serialize};
use std::{fs, path::Path};

const MANIFEST: &str = "cleanup.json";
const MAX_MANIFEST: u64 = 2 << 20;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Digest {
    size: u64,
    sha: String,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Marker {
    receipt: Receipt,
    manifest_sha: String,
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Manifest {
    receipt: Receipt,
    files: BTreeMap<String, Digest>,
    pending: BTreeMap<String, Digest>,
}

fn committed(receipt: &Receipt, fact: &Fact, meta: &Meta) -> Result<()> {
    let table = fact.validate(meta)?;
    receipt.scope.validate(&table)?;
    ensure!(
        receipt.fact_key == fact.key()?
            && receipt.fact_revision > 0
            && receipt.scope.owner == fact.owner
            && receipt.scope.archive == fact.archive
            && receipt.scope.after == fact.after
            && receipt.scope.before == fact.drop_ts
            && meta.resolved >= fact.drop_ts,
        "retained coverage is not committed in this archive lifecycle"
    );
    Ok(())
}

fn prepare(location: &Location, receipt: &Receipt, fact: &Fact, meta: &Meta) -> Result<Marker> {
    committed(receipt, fact, meta)?;
    let coverage = receipt.coverage(location, fact, meta)?;
    let table = fact.validate(meta)?;
    let keeper = Keeper::new(&location.root, receipt.scope.clone(), &table)?;
    let mut files = BTreeMap::new();
    let mut pending = BTreeMap::new();
    let certificate = read(&keeper.directory.join("coverage.json"), MAX_MANIFEST)?;
    ensure!(
        hash(&certificate) == receipt.sha,
        "cleanup certificate changed"
    );
    files.insert(
        "coverage.json".into(),
        Digest {
            size: certificate.len() as u64,
            sha: receipt.sha.clone(),
        },
    );
    for reference in coverage.segments {
        let segment = keeper.load(&table, &reference.name, &reference.index_sha)?;
        let index_name = format!("{}.index", reference.name);
        let bytes = read(&keeper.directory.join(&index_name), MAX_MANIFEST)?;
        ensure!(
            hash(&bytes) == reference.index_sha,
            "cleanup frame index changed"
        );
        files.insert(
            index_name,
            Digest {
                size: bytes.len() as u64,
                sha: reference.index_sha,
            },
        );
        let digest = Digest {
            size: segment.written.size,
            sha: segment.written.sha,
        };
        pending.insert(format!("{}.pending", reference.name), digest.clone());
        files.insert(reference.name, digest);
    }
    let manifest = Manifest {
        receipt: receipt.clone(),
        files,
        pending,
    };
    let bytes = serde_json::to_vec(&manifest)?;
    ensure!(
        bytes.len() as u64 <= MAX_MANIFEST,
        "cleanup manifest exceeds limit"
    );
    store(&keeper.directory.join(MANIFEST), &bytes)?;
    fs::File::open(&keeper.directory)?.sync_all()?;
    Ok(Marker {
        receipt: receipt.clone(),
        manifest_sha: hash(&bytes),
    })
}

fn remove_matching(path: &Path, digest: &Digest) -> Result<()> {
    ensure!(
        digest.size <= 64 << 20 && super::digest(&digest.sha),
        "invalid cleanup file digest"
    );
    match fs::symlink_metadata(path) {
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        result => {
            result?;
        }
    }
    let bytes = match read(path, digest.size) {
        Ok(bytes) => bytes,
        Err(error)
            if error
                .downcast_ref::<std::io::Error>()
                .is_some_and(|error| error.kind() == std::io::ErrorKind::NotFound) =>
        {
            return Ok(())
        }
        Err(error) => return Err(error),
    };
    ensure!(
        bytes.len() as u64 == digest.size && hash(&bytes) == digest.sha,
        "private cleanup file changed"
    );
    match fs::remove_file(path) {
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        result => Ok(result?),
    }
}

fn finish_directory(directory: &Path) -> Result<()> {
    match fs::remove_dir(directory) {
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        result => result?,
    }
    fs::File::open(
        directory
            .parent()
            .context("cleanup directory has no parent")?,
    )?
    .sync_all()?;
    Ok(())
}

fn remove_files(location: &Location, marker: &Marker, fact: &Fact, meta: &Meta) -> Result<()> {
    committed(&marker.receipt, fact, meta)?;
    let directory = marker.receipt.scope.directory(&location.root)?;
    match fs::symlink_metadata(&directory) {
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        result => ensure!(result?.is_dir(), "cleanup directory was replaced"),
    }
    Keeper::new(
        &location.root,
        marker.receipt.scope.clone(),
        &fact.validate(meta)?,
    )?;
    let bytes = match read(&directory.join(MANIFEST), MAX_MANIFEST) {
        Ok(bytes) => bytes,
        Err(error)
            if error
                .downcast_ref::<std::io::Error>()
                .is_some_and(|error| error.kind() == std::io::ErrorKind::NotFound) =>
        {
            ensure!(
                fs::read_dir(&directory)?.next().is_none(),
                "cleanup manifest disappeared before its files"
            );
            return finish_directory(&directory);
        }
        Err(error) => return Err(error),
    };
    ensure!(
        super::digest(&marker.manifest_sha) && hash(&bytes) == marker.manifest_sha,
        "cleanup manifest changed"
    );
    let manifest: Manifest = serde_json::from_slice(&bytes)?;
    ensure!(
        manifest.receipt == marker.receipt
            && manifest.files.len() <= 513
            && manifest.pending.len() <= 256,
        "foreign cleanup manifest"
    );
    for (name, digest) in &manifest.files {
        if name == "coverage.json" {
            ensure!(
                digest.sha == marker.receipt.sha,
                "cleanup certificate identity changed"
            );
        } else {
            let native = name.strip_suffix(".index").unwrap_or(name);
            super::segment_stamp(&marker.receipt.scope, native)?;
        }
    }
    for (name, digest) in &manifest.pending {
        let native = name
            .strip_suffix(".pending")
            .context("invalid cleanup pending name")?;
        super::segment_stamp(&marker.receipt.scope, native)?;
        ensure!(
            manifest.files.get(native) == Some(digest),
            "cleanup pending identity changed"
        );
    }
    for entry in fs::read_dir(&directory)? {
        let name = entry?
            .file_name()
            .into_string()
            .map_err(|_| anyhow::anyhow!("non-UTF8 cleanup entry"))?;
        ensure!(
            name == MANIFEST || manifest.files.contains_key(&name),
            "unrecognized file in cleanup directory"
        );
    }
    for (name, digest) in &manifest.pending {
        remove_matching(&location.root.join(name), digest)?;
    }
    fs::File::open(&location.root)?.sync_all()?;
    for (name, digest) in &manifest.files {
        remove_matching(&directory.join(name), digest)?;
    }
    fs::File::open(&directory)?.sync_all()?;
    remove_matching(
        &directory.join(MANIFEST),
        &Digest {
            size: bytes.len() as u64,
            sha: marker.manifest_sha.clone(),
        },
    )?;
    fs::File::open(&directory)?.sync_all()?;
    finish_directory(&directory)
}

pub(crate) async fn run(root: &Authority, location: &Location, meta: &Meta) -> Result<()> {
    if location.s3 || meta.capture["snapshot_done"] != true {
        return Ok(());
    }
    let key = index::key(&super::super::discovery::feed(meta)?);
    let mut initial = root.assignment_store(&key);
    let Some(bytes) = initial.load().await? else {
        return Ok(());
    };
    let index = Index::decode(&bytes)?;
    let Some((slot, receipt)) = index
        .entries
        .into_iter()
        .find(|(_, receipt)| receipt.scope.before <= meta.resolved)
    else {
        return Ok(());
    };
    let owner = super::super::apply::session_feed(meta)?;
    let latest = managed::meta(location, owner)
        .await?
        .context("cleanup archive absent")?;
    let (bytes, fact_revision) = root
        .assignment(&receipt.fact_key)
        .await?
        .context("cleanup source fact absent")?;
    ensure!(
        fact_revision == receipt.fact_revision,
        "cleanup source fact changed"
    );
    let fact: Fact = serde_json::from_slice(&bytes)?;
    committed(&receipt, &fact, &latest)?;
    let marker_key = format!("{key}/cleanup/{slot}");
    let mut marker_store = root.assignment_store(&marker_key);
    let saved = marker_store.load().await?;
    let directory = receipt.scope.directory(&location.root)?;
    let marker = if let Some(bytes) = saved {
        let marker: Marker = serde_json::from_slice(&bytes)?;
        ensure!(
            marker.receipt == receipt && super::digest(&marker.manifest_sha),
            "foreign coverage cleanup marker"
        );
        Some((marker, marker_store.revision()))
    } else if match fs::symlink_metadata(&directory) {
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => false,
        result => {
            result?;
            true
        }
    } {
        let owned_location = location.clone();
        let owned_receipt = receipt.clone();
        let owned_fact = fact.clone();
        let owned_meta = latest.clone();
        let marker = tokio::task::spawn_blocking(move || {
            prepare(&owned_location, &owned_receipt, &owned_fact, &owned_meta)
        })
        .await??;
        let revision = root
            .bind_assignments(&[
                (key.clone(), initial.revision()),
                (receipt.fact_key.clone(), receipt.fact_revision),
                (marker_key.clone(), marker_store.revision()),
            ])
            .await?
            .assign(
                &marker_key,
                serde_json::to_vec(&marker)?,
                &root.local_capture_id,
            )
            .await?
            .epoch;
        Some((marker, revision))
    } else {
        None
    };
    if let Some((marker, marker_revision)) = marker {
        crate::failpoints::value("ticdc-rs/redo-retirement/AfterReclaimMark").await;
        root.bind_assignments(&[
            (key.clone(), initial.revision()),
            (receipt.fact_key.clone(), receipt.fact_revision),
            (marker_key.clone(), marker_revision),
        ])
        .await?
        .check()
        .await?;
        let location = location.clone();
        let fact = fact.clone();
        let latest = latest.clone();
        tokio::task::spawn_blocking(move || remove_files(&location, &marker, &fact, &latest))
            .await??;
    }
    // Reload after file removal: unrelated coverage registration may have
    // advanced this index. Retire only this exact range and exact records.
    let mut final_store = root.assignment_store(&key);
    let bytes = final_store
        .load()
        .await?
        .context("cleanup index disappeared")?;
    let mut index = Index::decode(&bytes)?;
    let Some(current) = index.entries.get(&slot) else {
        return root.check().await;
    };
    ensure!(current == &receipt, "cleanup range was replaced");
    index.entries.remove(&slot);
    let mut records = Vec::new();
    let marker_record = final_store
        .read_record(root.assignment_key(&marker_key))
        .await?;
    if let Some(bytes) = &marker_record.value {
        let marker: Marker = serde_json::from_slice(bytes)?;
        ensure!(
            marker.receipt == receipt && super::digest(&marker.manifest_sha),
            "cleanup marker was replaced"
        );
        records.push((marker_record, None));
    }
    let closed_key = format!("{key}/closed/{slot}");
    let closed_record = final_store
        .read_record(root.assignment_key(&closed_key))
        .await?;
    if let Some(bytes) = &closed_record.value {
        let closed: Closed = serde_json::from_slice(bytes)?;
        ensure!(
            closed.proof.receipt == receipt,
            "cleanup closed receipt changed"
        );
        records.push((closed_record, None));
    }
    if !index
        .entries
        .values()
        .any(|entry| entry.fact_key == receipt.fact_key)
    {
        let fact_record = final_store
            .read_record(root.assignment_key(&receipt.fact_key))
            .await?;
        ensure!(
            fact_record.revision == receipt.fact_revision as i64
                && fact_record
                    .value
                    .as_ref()
                    .map(|bytes| serde_json::from_slice::<Fact>(bytes))
                    .transpose()?
                    .as_ref()
                    == Some(&fact),
            "cleanup historical fact changed"
        );
        records.push((fact_record, None));
    }
    final_store
        .commit_records(serde_json::to_vec(&index)?, records)
        .await?;
    super::recovery::forget(location, &receipt)?;
    log::info!(
        "retained redo coverage reclaimed archive={} table={} drop={}",
        receipt.scope.archive,
        receipt.scope.table,
        receipt.scope.before
    );
    Ok(())
}

pub(super) async fn orphan(
    root: &Authority,
    location: &Location,
    meta: &Meta,
    journal: &super::recovery::Journal,
) -> Result<()> {
    let receipt = &journal.receipt;
    let key = index::key(&super::super::discovery::feed(meta)?);
    let owner = super::super::apply::session_feed(meta)?;
    let latest = managed::meta(location, owner)
        .await?
        .context("orphan cleanup archive absent")?;
    committed(receipt, &journal.fact, &latest)?;
    let mut initial = root.assignment_store(&key);
    let saved = initial.load().await?;
    let index = saved
        .as_deref()
        .map(Index::decode)
        .transpose()?
        .unwrap_or_default();
    if index
        .entries
        .values()
        .any(|entry| entry.scope == receipt.scope)
    {
        return Ok(());
    }
    let fact_record = initial
        .read_record(root.assignment_key(&receipt.fact_key))
        .await?;
    if let Some(bytes) = &fact_record.value {
        ensure!(
            fact_record.revision == receipt.fact_revision as i64
                && serde_json::from_slice::<Fact>(bytes)? == journal.fact,
            "orphan cleanup fact changed"
        );
    }
    let marker_key = format!(
        "{key}/orphan-cleanup/{}",
        hash(&serde_json::to_vec(&receipt.scope)?)
    );
    let marker_record = initial
        .read_record(root.assignment_key(&marker_key))
        .await?;
    let directory = receipt.scope.directory(&location.root)?;
    let marker = if let Some(bytes) = &marker_record.value {
        let marker: Marker = serde_json::from_slice(bytes)?;
        ensure!(
            marker.receipt == *receipt && super::digest(&marker.manifest_sha),
            "foreign orphan cleanup marker"
        );
        Some(marker)
    } else if match fs::symlink_metadata(&directory) {
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => false,
        result => {
            result?;
            true
        }
    } {
        let location = location.clone();
        let receipt = receipt.clone();
        let fact = journal.fact.clone();
        let meta = latest.clone();
        Some(
            tokio::task::spawn_blocking(move || prepare(&location, &receipt, &fact, &meta))
                .await??,
        )
    } else {
        None
    };
    if let Some(marker) = marker {
        let bound = root
            .bind_assignment(&receipt.fact_key, fact_record.revision as u64)
            .await?;
        let mut marking = bound.assignment_store(&key);
        let saved = marking.load().await?;
        let index = saved
            .as_deref()
            .map(Index::decode)
            .transpose()?
            .unwrap_or_default();
        if index
            .entries
            .values()
            .any(|entry| entry.scope == receipt.scope)
        {
            return Ok(());
        }
        let record = marking
            .read_record(root.assignment_key(&marker_key))
            .await?;
        if let Some(bytes) = &record.value {
            ensure!(
                serde_json::from_slice::<Marker>(bytes)? == marker,
                "orphan cleanup marker was replaced"
            );
        }
        // Updating the index, even without a new active entry, fences every
        // earlier registration CAS before any of its files can be removed.
        marking
            .commit_records(
                serde_json::to_vec(&index)?,
                vec![(record, Some(serde_json::to_vec(&marker)?))],
            )
            .await?;
        crate::failpoints::value("ticdc-rs/redo-retirement/AfterOrphanReclaimMark").await;
        bound
            .bind_assignments(&[
                (key.clone(), marking.revision()),
                (marker_key.clone(), marking.revision()),
            ])
            .await?
            .check()
            .await?;
        let location = location.clone();
        let fact = journal.fact.clone();
        let meta = latest.clone();
        tokio::task::spawn_blocking(move || remove_files(&location, &marker, &fact, &meta))
            .await??;
    }
    let bound = root
        .bind_assignment(&receipt.fact_key, fact_record.revision as u64)
        .await?;
    let mut final_store = bound.assignment_store(&key);
    let saved = final_store.load().await?;
    let index = saved
        .as_deref()
        .map(Index::decode)
        .transpose()?
        .unwrap_or_default();
    ensure!(
        !index
            .entries
            .values()
            .any(|entry| entry.scope == receipt.scope),
        "orphan cleanup acquired an active reference"
    );
    let record = final_store
        .read_record(root.assignment_key(&marker_key))
        .await?;
    let mut records = Vec::new();
    if let Some(bytes) = &record.value {
        let marker: Marker = serde_json::from_slice(bytes)?;
        ensure!(
            marker.receipt == *receipt && super::digest(&marker.manifest_sha),
            "orphan cleanup marker was replaced"
        );
        records.push((record, None));
    }
    if fact_record.value.is_some()
        && !index
            .entries
            .values()
            .any(|entry| entry.fact_key == receipt.fact_key)
    {
        records.push((fact_record, None));
    }
    final_store
        .commit_records(serde_json::to_vec(&index)?, records)
        .await?;
    super::recovery::forget(location, receipt)?;
    log::info!(
        "unindexed retained coverage reclaimed archive={} table={} drop={}",
        receipt.scope.archive,
        receipt.scope.table,
        receipt.scope.before
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::super::index::tests::Fixture;
    use super::*;

    #[test]
    fn committed_cleanup_preserves_published_files_and_recovers_partial_private_deletion() {
        let mut fixture = Fixture::new();
        fixture.meta.resolved = fixture.fact.drop_ts;
        let marker = prepare(
            &fixture.location,
            &fixture.receipt,
            &fixture.fact,
            &fixture.meta,
        )
        .unwrap();
        let directory = fixture.receipt.scope.directory(&fixture.root).unwrap();
        let manifest: Manifest =
            serde_json::from_slice(&read(&directory.join(MANIFEST), MAX_MANIFEST).unwrap())
                .unwrap();
        let (name, digest) = manifest.pending.iter().next().unwrap();
        let native = name.strip_suffix(".pending").unwrap();
        let payload = fs::read(directory.join(native)).unwrap();
        fs::write(fixture.root.join(name), &payload).unwrap();
        fs::write(fixture.root.join(native), &payload).unwrap();
        remove_matching(&directory.join(native), digest).unwrap();
        remove_files(&fixture.location, &marker, &fixture.fact, &fixture.meta).unwrap();
        assert!(!directory.exists() && !fixture.root.join(name).exists());
        assert_eq!(fs::read(fixture.root.join(native)).unwrap(), payload);
        remove_files(&fixture.location, &marker, &fixture.fact, &fixture.meta).unwrap();
        fs::remove_dir_all(fixture.root).unwrap();
    }

    #[test]
    fn unpublished_or_foreign_lifecycle_cannot_start_cleanup() {
        let fixture = Fixture::new();
        assert!(prepare(
            &fixture.location,
            &fixture.receipt,
            &fixture.fact,
            &fixture.meta
        )
        .is_err());
        let mut meta = fixture.meta.clone();
        meta.resolved = fixture.fact.drop_ts;
        meta.id = uuid::Uuid::new_v4().to_string();
        assert!(prepare(&fixture.location, &fixture.receipt, &fixture.fact, &meta).is_err());
        let directory = fixture.receipt.scope.directory(&fixture.root).unwrap();
        assert!(directory.join("coverage.json").exists() && !directory.join(MANIFEST).exists());
        fs::remove_dir_all(fixture.root).unwrap();
    }

    #[test]
    fn unknown_or_changed_private_files_block_reclamation() {
        let mut fixture = Fixture::new();
        fixture.meta.resolved = fixture.fact.drop_ts;
        let marker = prepare(
            &fixture.location,
            &fixture.receipt,
            &fixture.fact,
            &fixture.meta,
        )
        .unwrap();
        let directory = fixture.receipt.scope.directory(&fixture.root).unwrap();
        fs::write(directory.join("successor"), b"foreign").unwrap();
        assert!(remove_files(&fixture.location, &marker, &fixture.fact, &fixture.meta).is_err());
        assert_eq!(fs::read(directory.join("successor")).unwrap(), b"foreign");
        fs::remove_file(directory.join("successor")).unwrap();
        let manifest: Manifest =
            serde_json::from_slice(&read(&directory.join(MANIFEST), MAX_MANIFEST).unwrap())
                .unwrap();
        let name = manifest
            .pending
            .keys()
            .next()
            .unwrap()
            .strip_suffix(".pending")
            .unwrap();
        fs::write(directory.join(name), b"changed").unwrap();
        assert!(remove_files(&fixture.location, &marker, &fixture.fact, &fixture.meta).is_err());
        assert_eq!(fs::read(directory.join(name)).unwrap(), b"changed");
        fs::remove_dir_all(fixture.root).unwrap();
    }
}
