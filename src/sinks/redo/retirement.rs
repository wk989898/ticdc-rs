//! Retain acknowledged row bytes outside ordinary unpublished-file cleanup.
//! A retained segment alone is not a source EOF or permission to close a Writer.
use super::{codec, distributed::Written, Compression};
use crate::compat::collections::BTreeSet;
use crate::{codec::Table, source::Span};
use anyhow::{ensure, Context, Result};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    fs::{self, File},
    io::{Cursor, Read, Write},
    os::unix::fs::MetadataExt,
    path::{Path, PathBuf},
};

const MAX_RECORDS: usize = 4096;
const MAX_INDEX: u64 = 1 << 20;
mod admission;
pub(crate) use admission::prepare;
pub(in crate::redo) use admission::{Command, Envelope, PATH};
pub(in crate::redo) mod closing;
pub(in crate::redo) mod drain;
pub(in crate::redo) mod index;
pub(in crate::redo) mod protocol;
pub(in crate::redo) mod reclaim;
pub(crate) use reclaim::run as reclaim_committed;
pub(in crate::redo) mod recovery;
pub(crate) use recovery::Scanner as RecoveryScanner;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Scope {
    pub attempt: String,
    pub owner: String,
    pub archive: String,
    pub table: i64,
    pub fingerprint: String,
    pub span: Span,
    pub after: u64,
    pub before: u64,
}
impl Scope {
    pub(super) fn directory(&self, root: &Path) -> Result<PathBuf> {
        Ok(root
            .join("retained-redo")
            .join(&self.archive)
            .join(hash(&serde_json::to_vec(self)?)))
    }
    fn validate(&self, table: &Table) -> Result<()> {
        uuid::Uuid::parse_str(&self.attempt)?;
        uuid::Uuid::parse_str(&self.archive)?;
        ensure!(
            !self.owner.is_empty()
                && self.owner.len() <= 512
                && !self.owner.contains('\0')
                && self.table == table.id
                && self.fingerprint == table.fingerprint
                && self.after > 0
                && self.after < self.before,
            "invalid retained redo scope"
        );
        self.span.validate(&[table])
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Frame {
    pub ts: u64,
    pub offset: u64,
    pub size: u64,
    pub sha: String,
}
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Segment {
    version: u8,
    scope: Scope,
    pub written: Written,
    pub compression: Compression,
    pub decoded_size: u64,
    pub frames: Vec<Frame>,
}
fn hash(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}
fn digest(value: &str) -> bool {
    value.len() == 64 && value.bytes().all(|c| c.is_ascii_hexdigit())
}
fn segment_stamp(scope: &Scope, name: &str) -> Result<u64> {
    let suffix = name
        .strip_prefix(&format!("ticdc-rs_default_{}_row_", scope.archive))
        .and_then(|s| s.strip_suffix(".log"))
        .context("foreign retained redo segment name")?;
    let (stamp, id) = suffix
        .split_once('_')
        .context("invalid retained redo name")?;
    uuid::Uuid::parse_str(id)?;
    ensure!(
        Path::new(name).file_name().and_then(|s| s.to_str()) == Some(name),
        "invalid retained redo path"
    );
    Ok(stamp.parse()?)
}
impl Segment {
    fn validate(&self, scope: &Scope, table: &Table) -> Result<()> {
        scope.validate(table)?;
        ensure!(
            self.version == 1 && self.scope == *scope,
            "retained redo scope changed"
        );
        uuid::Uuid::parse_str(&self.written.capture)?;
        ensure!(
            self.written.size > 0
                && self.written.size <= super::compression::MAX_ENCODED
                && digest(&self.written.sha)
                && self.decoded_size <= super::compression::MAX_DECODED
                && !self.frames.is_empty()
                && self.frames.len() <= MAX_RECORDS,
            "invalid retained redo segment"
        );
        let mut end = 0;
        let mut stamps = BTreeSet::new();
        let mut hashes = BTreeSet::new();
        for frame in &self.frames {
            ensure!(
                frame.offset == end
                    && frame.size >= 8
                    && frame.size % 8 == 0
                    && frame.ts > scope.after
                    && frame.ts < scope.before
                    && digest(&frame.sha)
                    && hashes.insert(&frame.sha),
                "invalid retained redo frame index"
            );
            end = end
                .checked_add(frame.size)
                .context("retained frame range overflow")?;
            stamps.insert(frame.ts);
        }
        ensure!(
            end == self.decoded_size
                && stamps.len() == 1
                && stamps.last().copied() == Some(segment_stamp(scope, &self.written.name)?),
            "retained redo frame coverage changed"
        );
        Ok(())
    }

    pub fn frame(&self, record: &codec::Record) -> Result<&Frame> {
        ensure!(record.kind()? == 1, "retained reference requires a row");
        let extension = record
            .extension()?
            .context("retained reference has no source identity")?;
        let key = extension
            .row_key(record)?
            .context("retained reference has no source key")?;
        ensure!(
            self.scope.span.contains(key),
            "retained reference is outside its source range"
        );
        let mut bytes = Vec::new();
        codec::write_frame(&mut bytes, record)?;
        let sha = hash(&bytes);
        let ts = record.ts()?;
        self.frames
            .iter()
            .find(|frame| frame.ts == ts && frame.size == bytes.len() as u64 && frame.sha == sha)
            .context("canonical row differs from retained redo bytes")
    }
}

#[derive(Clone)]
pub(super) struct Keeper {
    root: PathBuf,
    directory: PathBuf,
    scope: Scope,
}
impl Keeper {
    pub fn new(root: &Path, scope: Scope, table: &Table) -> Result<Self> {
        scope.validate(table)?;
        let metadata = fs::symlink_metadata(root)?;
        ensure!(
            metadata.is_dir(),
            "retained redo requires an existing archive root"
        );
        // archive::Writer::abort scans only native files at the archive root.
        // The owner and full range/interval hash keep generations separate.
        let directory = scope.directory(root)?;
        // Validate each component before creating anything below it. A
        // pre-existing symlink must not redirect even a partial attempt.
        let mut parent = root.to_owned();
        for component in [
            "retained-redo".to_owned(),
            scope.archive.clone(),
            hash(&serde_json::to_vec(&scope)?),
        ] {
            let next = parent.join(component);
            match fs::create_dir(&next) {
                Ok(()) => File::open(&parent)?.sync_all()?,
                Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {}
                Err(error) => return Err(error.into()),
            }
            ensure!(
                fs::symlink_metadata(&next)?.is_dir(),
                "retained redo directory was replaced"
            );
            parent = next;
        }
        let mut parent = directory.as_path();
        loop {
            ensure!(
                fs::symlink_metadata(parent)?.is_dir(),
                "retained redo directory was replaced"
            );
            File::open(parent)?.sync_all()?;
            if parent == root {
                break;
            }
            parent = parent
                .parent()
                .context("retained redo directory escaped archive")?;
        }
        Ok(Self {
            root: root.into(),
            directory,
            scope,
        })
    }
    pub fn retain(
        &self,
        table: &Table,
        decoded: &[u8],
        compression: Compression,
        written: Written,
    ) -> Result<(Segment, String)> {
        ensure!(
            decoded.len() as u64 <= super::compression::MAX_DECODED,
            "retained redo segment exceeds decoded limit"
        );
        let encoded = compression.encode(decoded.to_vec())?;
        ensure!(
            written.size == encoded.len() as u64 && written.sha == hash(&encoded),
            "retained redo bytes differ from the acknowledged write"
        );
        let mut cursor = Cursor::new(decoded);
        let mut frames = Vec::new();
        loop {
            let offset = cursor.position();
            let Some(record) = codec::read_frame(&mut cursor)? else {
                break;
            };
            let end = cursor.position();
            ensure!(
                record.kind()? == 1,
                "retained redo contains a non-row record"
            );
            let extension = record
                .extension()?
                .context("retained redo row has no source identity")?;
            let key = extension
                .row_key(&record)?
                .context("retained redo row has no source key")?;
            let schema = Table::from_value(
                extension
                    .schema
                    .as_ref()
                    .context("retained redo row has no schema")?,
                "",
                "",
            )?;
            ensure!(
                self.scope.span.contains(key)
                    && schema.id == table.id
                    && schema.fingerprint == table.fingerprint,
                "retained redo row is outside its exact source history"
            );
            frames.push(Frame {
                ts: record.ts()?,
                offset,
                size: end - offset,
                sha: hash(&decoded[offset as usize..end as usize]),
            });
            ensure!(
                frames.len() <= MAX_RECORDS,
                "retained redo record limit exceeded"
            );
        }
        let segment = Segment {
            version: 1,
            scope: self.scope.clone(),
            written,
            compression,
            decoded_size: decoded.len() as u64,
            frames,
        };
        segment.validate(&self.scope, table)?;
        let index = serde_json::to_vec(&segment)?;
        ensure!(
            index.len() as u64 <= MAX_INDEX,
            "retained redo index limit exceeded"
        );
        store(&self.directory.join(&segment.written.name), &encoded)?;
        store(
            &self
                .directory
                .join(format!("{}.index", segment.written.name)),
            &index,
        )?;
        File::open(&self.directory)?.sync_all()?;
        Ok((segment, hash(&index)))
    }
    pub fn load(&self, table: &Table, name: &str, index_sha: &str) -> Result<Segment> {
        segment_stamp(&self.scope, name)?;
        ensure!(digest(index_sha), "invalid retained redo index digest");
        let index = read(&self.directory.join(format!("{name}.index")), MAX_INDEX)?;
        ensure!(hash(&index) == index_sha, "retained redo index changed");
        let segment: Segment = serde_json::from_slice(&index)?;
        segment.validate(&self.scope, table)?;
        ensure!(
            segment.written.name == name,
            "retained redo index names another segment"
        );
        let bytes = read(&self.directory.join(name), super::compression::MAX_ENCODED)?;
        ensure!(
            bytes.len() as u64 == segment.written.size && hash(&bytes) == segment.written.sha,
            "retained redo file changed"
        );
        Ok(segment)
    }

    pub fn inspect(
        &self,
        root: &Path,
        meta: &super::archive::Meta,
        table: &Table,
        name: &str,
        index_sha: &str,
    ) -> Result<Option<Segment>> {
        ensure!(
            root == self.root
                && self.scope.archive == meta.id
                && self.scope.owner == super::apply::session_feed(meta)?
                && self
                    .scope
                    .owner
                    .starts_with(&format!("{}:managed:", super::apply::source_cluster(meta)?)),
            "retained bytes do not belong to this archive"
        );
        let segment = self.load(table, name, index_sha)?;
        if segment.frames[0].ts <= meta.resolved {
            // Retained segments contain one whole source commit. A concurrent
            // publication can cover that commit without splitting its frames.
            return Ok(None);
        }
        Ok(Some(segment))
    }

    pub fn restore(&self, root: &Path, segment: &Segment) -> Result<()> {
        ensure!(
            root == self.root && segment.scope == self.scope,
            "retained restore scope changed"
        );
        let name = &segment.written.name;
        segment_stamp(&self.scope, name)?;
        let bytes = read(&self.directory.join(name), super::compression::MAX_ENCODED)?;
        ensure!(
            bytes.len() as u64 == segment.written.size && hash(&bytes) == segment.written.sha,
            "retained redo file changed during restore"
        );
        store(&root.join(format!("{name}.pending")), &bytes)?;
        File::open(root)?.sync_all()?;
        Ok(())
    }
}
fn read(path: &Path, limit: u64) -> Result<Vec<u8>> {
    let before = fs::symlink_metadata(path)
        .with_context(|| format!("inspect retained redo file {}", path.display()))?;
    ensure!(
        before.is_file() && before.nlink() == 1 && before.len() <= limit,
        "invalid retained redo file"
    );
    let file =
        File::open(path).with_context(|| format!("open retained redo file {}", path.display()))?;
    let opened = file.metadata()?;
    let after = fs::symlink_metadata(path)
        .with_context(|| format!("recheck retained redo file {}", path.display()))?;
    ensure!(
        after.is_file()
            && after.nlink() == 1
            && (before.dev(), before.ino(), before.len())
                == (opened.dev(), opened.ino(), opened.len())
            && (after.dev(), after.ino(), after.len())
                == (opened.dev(), opened.ino(), opened.len()),
        "retained redo file was replaced"
    );
    let mut bytes = Vec::new();
    file.take(limit + 1).read_to_end(&mut bytes)?;
    ensure!(
        bytes.len() as u64 == opened.len(),
        "retained redo file length changed"
    );
    Ok(bytes)
}
fn store(path: &Path, bytes: &[u8]) -> Result<()> {
    let temporary = path.with_extension(format!("tmp-{}", uuid::Uuid::new_v4()));
    let mut file = super::archive::secure_file(&temporary)?;
    let result = (|| -> Result<()> {
        file.write_all(bytes)?;
        file.sync_all()?;
        match fs::hard_link(&temporary, path) {
            Ok(()) => Ok(()),
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {
                ensure!(
                    read(path, bytes.len() as u64)? == bytes,
                    "retained redo name already has different bytes"
                );
                Ok(())
            }
            Err(error) => Err(error.into()),
        }
    })();
    let cleanup = fs::remove_file(&temporary);
    result?;
    cleanup?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    pub(super) fn fixture() -> (PathBuf, Table, Scope, Vec<u8>) {
        let schema = serde_json::from_str(include_str!(
            "../../../tests/fixtures/force-keyless-schema.json"
        ))
        .unwrap();
        let table = Table::from_value_mode(&schema, "test", "weak", true).unwrap();
        let (start, end) = table.spans().remove(0);
        let scope = Scope {
            attempt: uuid::Uuid::new_v4().to_string(),
            owner: "7:managed:c:f/redo/g".into(),
            archive: "efb382c8-f970-4483-a1b2-f772311821f1".into(),
            table: table.id,
            fingerprint: table.fingerprint.clone(),
            span: Span {
                table_id: table.physical[0],
                start,
                end,
            },
            after: 10,
            before: 30,
        };
        let mut decoded = Vec::new();
        for handle in [10_u64, 20] {
            let mut key = table.prefix.clone();
            key.extend_from_slice(&(handle ^ (1 << 63)).to_be_bytes());
            let row = crate::cdcpb::event::Row {
                key,
                value: vec![0],
                start_ts: 11,
                commit_ts: 20,
                op_type: 1,
                ..Default::default()
            };
            codec::write_frame(
                &mut decoded,
                &codec::Record::row(&table, &row, None).unwrap().unwrap(),
            )
            .unwrap();
        }
        let root = std::env::temp_dir().join(format!("redo-retirement-{}", uuid::Uuid::new_v4()));
        fs::create_dir(&root).unwrap();
        (root, table, scope, decoded)
    }
    pub(super) fn receipt(scope: &Scope, decoded: &[u8], compression: Compression) -> Written {
        let encoded = compression.encode(decoded.to_vec()).unwrap();
        Written {
            capture: "00000000-0000-4000-8000-000000000001".into(),
            name: format!(
                "ticdc-rs_default_{}_row_20_{}.log",
                scope.archive,
                uuid::Uuid::new_v4()
            ),
            size: encoded.len() as u64,
            sha: hash(&encoded),
        }
    }
    #[test]
    fn rejects_a_symlink_before_creating_any_descendants_outside_the_archive() {
        let (root, table, scope, _) = fixture();
        let external = root.with_extension("external");
        fs::create_dir(&external).unwrap();
        std::os::unix::fs::symlink(&external, root.join("retained-redo")).unwrap();
        assert!(Keeper::new(&root, scope.clone(), &table).is_err());
        assert!(!external.join(&scope.archive).exists());
        fs::remove_dir_all(root).unwrap();
        fs::remove_dir_all(external).unwrap();
    }
    #[test]
    fn retains_exact_acknowledged_raw_and_compressed_rows_with_distinct_source_identities() {
        let (root, table, scope, decoded) = fixture();
        let keeper = Keeper::new(&root, scope.clone(), &table).unwrap();
        for compression in [Compression::None, Compression::Lz4] {
            let written = receipt(&scope, &decoded, compression);
            let (segment, index) = keeper
                .retain(&table, &decoded, compression, written.clone())
                .unwrap();
            assert_eq!(segment.frames.len(), 2);
            assert_ne!(segment.frames[0].sha, segment.frames[1].sha);
            assert_eq!(
                keeper
                    .load(&table, &written.name, &index)
                    .unwrap()
                    .written
                    .sha,
                written.sha
            );
            assert_eq!(
                keeper
                    .retain(&table, &decoded, compression, written)
                    .unwrap()
                    .1,
                index
            );
        }
        fs::remove_dir_all(root).unwrap();
    }
    #[test]
    fn rejects_foreign_history_wrong_acknowledgements_and_rows_outside_the_drop_interval() {
        let (root, table, scope, decoded) = fixture();
        let keeper = Keeper::new(&root, scope.clone(), &table).unwrap();
        let mut written = receipt(&scope, &decoded, Compression::None);
        written.sha = "0".repeat(64);
        assert!(keeper
            .retain(&table, &decoded, Compression::None, written)
            .is_err());
        for (after, before) in [(20, 30), (10, 20)] {
            let mut changed = scope.clone();
            changed.after = after;
            changed.before = before;
            let keeper = Keeper::new(&root, changed, &table).unwrap();
            assert!(keeper
                .retain(
                    &table,
                    &decoded,
                    Compression::None,
                    receipt(&scope, &decoded, Compression::None)
                )
                .is_err());
        }
        let mut changed = scope;
        changed.fingerprint.push('x');
        assert!(Keeper::new(&root, changed, &table).is_err());
        fs::remove_dir_all(root).unwrap();
    }
    #[test]
    fn refuses_corrupted_files_indexes_and_foreign_owner_receipts() {
        let (root, table, scope, decoded) = fixture();
        let keeper = Keeper::new(&root, scope.clone(), &table).unwrap();
        let written = receipt(&scope, &decoded, Compression::None);
        let (_, index) = keeper
            .retain(&table, &decoded, Compression::None, written.clone())
            .unwrap();
        let mut other = scope;
        other.owner.push_str("-replacement");
        assert!(Keeper::new(&root, other, &table)
            .unwrap()
            .load(&table, &written.name, &index)
            .is_err());
        assert!(keeper.load(&table, &written.name, &"0".repeat(64)).is_err());
        fs::write(keeper.directory.join(&written.name), b"truncated").unwrap();
        assert!(keeper.load(&table, &written.name, &index).is_err());
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn exact_row_references_keep_source_identity_and_cannot_span_source_commits() {
        let (root, table, scope, mut decoded) = fixture();
        let keeper = Keeper::new(&root, scope.clone(), &table).unwrap();
        let (segment, _) = keeper
            .retain(
                &table,
                &decoded,
                Compression::None,
                receipt(&scope, &decoded, Compression::None),
            )
            .unwrap();
        let first = codec::read_frame(&mut decoded.as_slice()).unwrap().unwrap();
        assert_eq!(segment.frame(&first).unwrap().offset, 0);
        let mut key = table.prefix.clone();
        key.extend_from_slice(&(40_u64 ^ (1 << 63)).to_be_bytes());
        let mut row = crate::cdcpb::event::Row {
            key,
            value: vec![0],
            start_ts: 11,
            commit_ts: 20,
            op_type: 1,
            ..Default::default()
        };
        let foreign = codec::Record::row(&table, &row, None).unwrap().unwrap();
        assert!(segment.frame(&foreign).is_err());
        row.commit_ts = 21;
        codec::write_frame(
            &mut decoded,
            &codec::Record::row(&table, &row, None).unwrap().unwrap(),
        )
        .unwrap();
        let mut written = receipt(&scope, &decoded, Compression::None);
        written.name = written.name.replacen("_row_20_", "_row_21_", 1);
        assert!(keeper
            .retain(&table, &decoded, Compression::None, written)
            .is_err());
        fs::remove_dir_all(root).unwrap();
    }
    #[tokio::test]
    async fn acknowledged_retained_bytes_survive_actual_archive_abort_and_reopen() {
        let (root, table, scope, decoded) = fixture();
        let mut meta = super::super::archive::Meta::new(
            10,
            serde_json::json!({"owner":scope.owner,"cluster_id":7}),
        )
        .unwrap();
        meta.id = scope.archive.clone();
        let mut writer = super::super::archive::Writer::open(&root, Some(meta), 1 << 20)
            .await
            .unwrap();
        let keeper = Keeper::new(&root, scope.clone(), &table).unwrap();
        let written = receipt(&scope, &decoded, Compression::None);
        fs::write(root.join(format!("{}.pending", written.name)), &decoded).unwrap();
        let (_, index) = keeper
            .retain(&table, &decoded, Compression::None, written.clone())
            .unwrap();
        writer.abort().await.unwrap();
        assert!(!root.join(format!("{}.pending", written.name)).exists());
        drop(writer);
        let reopened = Keeper::new(&root, scope, &table).unwrap();
        assert_eq!(
            reopened
                .load(&table, &written.name, &index)
                .unwrap()
                .decoded_size,
            decoded.len() as u64
        );
        fs::remove_dir_all(root).unwrap();
    }

    #[tokio::test]
    async fn retained_transaction_import_is_atomic_repeatable_and_recoverable_with_other_tables() {
        let (root, table, scope, decoded) = fixture();
        let mut meta = super::super::archive::Meta::new(
            10,
            serde_json::json!({"owner":scope.owner,"cluster_id":7}),
        )
        .unwrap();
        meta.id = scope.archive.clone();
        let mut writer = super::super::archive::Writer::open(&root, Some(meta), 1 << 20)
            .await
            .unwrap();
        let keeper = Keeper::new(&root, scope.clone(), &table).unwrap();
        let written = receipt(&scope, &decoded, Compression::Lz4);
        let (_, index) = keeper
            .retain(&table, &decoded, Compression::Lz4, written.clone())
            .unwrap();
        let first = codec::read_frame(&mut decoded.as_slice()).unwrap().unwrap();
        let mut other_schema = first.extension().unwrap().unwrap().schema.unwrap();
        other_schema["id"] = serde_json::json!(table.id + 10);
        other_schema["name"] = serde_json::json!({"O":"other","L":"other"});
        other_schema["table_name"] = serde_json::json!("other");
        let other_table = Table::from_value_mode(&other_schema, "test", "other", true).unwrap();
        let mut key = other_table.prefix.clone();
        key.extend_from_slice(&(40_u64 ^ (1 << 63)).to_be_bytes());
        let row = crate::cdcpb::event::Row {
            key,
            value: vec![0],
            start_ts: 11,
            commit_ts: 20,
            op_type: 1,
            ..Default::default()
        };
        let other = codec::Record::row(&other_table, &row, None)
            .unwrap()
            .unwrap();

        writer.begin().await.unwrap();
        assert!(writer
            .import_retained(&keeper, &table, &written.name, &index)
            .await
            .unwrap());
        assert!(!writer
            .import_retained(&keeper, &table, &written.name, &index)
            .await
            .unwrap());
        writer.append(vec![other.clone()]).await.unwrap();
        let mut reader = super::super::archive::Reader::open(&root).await.unwrap();
        assert_eq!(reader.meta().await.unwrap().resolved, 10);
        assert_eq!(reader.first(10, 20).await.unwrap(), None);
        drop(reader);
        writer.abort().await.unwrap();
        assert!(keeper.load(&table, &written.name, &index).is_ok());
        drop(writer);

        let mut writer = super::super::archive::Writer::open(&root, None, 1 << 20)
            .await
            .unwrap();
        writer.begin().await.unwrap();
        assert!(writer
            .import_retained(&keeper, &table, &written.name, &index)
            .await
            .unwrap());
        writer.append(vec![other]).await.unwrap();
        writer
            .commit(writer.meta.capture.clone(), 20, 10)
            .await
            .unwrap();
        let mut reader = super::super::archive::Reader::open(&root).await.unwrap();
        assert_eq!(reader.meta().await.unwrap().resolved, 20);
        let rows = reader.batch(20, 0, 1 << 20).await.unwrap();
        assert_eq!(rows.len(), 3);
        let mut counts = crate::compat::collections::BTreeMap::new();
        for (_, record) in rows {
            let schema = record.extension().unwrap().unwrap().schema.unwrap();
            let id = Table::from_value(&schema, "", "").unwrap().id;
            *counts.entry(id).or_insert(0) += 1;
        }
        assert_eq!(
            counts,
            [(table.id, 2), (other_table.id, 1)].into_iter().collect()
        );
        drop(reader);
        writer.begin().await.unwrap();
        assert!(!writer
            .import_retained(&keeper, &table, &written.name, &index)
            .await
            .unwrap());
        writer.abort().await.unwrap();
        drop(writer);
        fs::remove_dir_all(root).unwrap();
    }
}
