//! Read the original local redo directory without a Rust publication index.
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

fn recovery_identity(group: &str) -> Result<crate::ddl_ts::Identity> {
    // A keyspace may contain underscores, a changefeed ID cannot.
    let (keyspace, name) = group
        .rsplit_once('_')
        .context("missing native redo keyspace")?;
    ensure!(
        !keyspace.is_empty()
            && keyspace
                .bytes()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'-' | b'_'))
            && crate::native_create::valid_id(name),
        "invalid native redo recovery identity"
    );
    Ok(crate::ddl_ts::Identity {
        cluster: "default".into(),
        changefeed: format!("{keyspace}/{name}"),
    })
}

/// Only the private replay index is filtered. A table's recovery timestamp
/// cannot advance the checkpoint of other tables in the same transaction.
pub(super) async fn filter_recovered_rows(
    index: &mut sqlx::SqliteConnection,
    down: &mut sqlx::MySqlConnection,
    group: &str,
) -> Result<()> {
    let identity = recovery_identity(group)?;
    sqlx::query("CREATE INDEX native_tables ON events(physical_id,ts) WHERE kind=1")
        .execute(&mut *index)
        .await?;
    let mut last = 0_i64;
    loop {
        let ids: Vec<i64> = sqlx::query_scalar(
            "SELECT DISTINCT physical_id FROM events WHERE kind=1 AND physical_id>? ORDER BY physical_id LIMIT 256",
        )
        .bind(last)
        .fetch_all(&mut *index)
        .await?;
        let Some(&end) = ids.last() else {
            return Ok(());
        };
        last = end;
        let markers = crate::ddl_ts::recovery(down, &identity, &ids).await?;
        for (table, marker) in ids.into_iter().zip(markers) {
            // An unfinished DDL resumes one tick earlier, but DML at the
            // original DDL timestamp is already durable.
            let cutoff = marker.ts.saturating_add(i64::from(marker.skip_dml));
            if cutoff > 0 {
                sqlx::query("DELETE FROM events WHERE kind=1 AND physical_id=? AND ts<=?")
                    .bind(table)
                    .bind(crate::sorter::stamp(cutoff as u64))
                    .execute(&mut *index)
                    .await?;
            }
        }
    }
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
    versioned: bool,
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
        self.versioned |= !value.get("version").is_nil();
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
            capture: serde_json::json!({"native":true,"native_group":identity,"baseline":checkpoint,
                "native_recovery":self.versioned}),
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
        "legacy redo metadata changed during snapshot; stop the producer and retry"
    );
    Ok(())
}

#[cfg(test)]
pub(super) mod tests {
    use super::*;
    use crate::redo::{
        archive::{Reader, Writer},
        codec::Record,
        msgpack::Value as M,
        remote::Location,
    };

    const DDL_TS: u64 = 20;

    #[test]
    fn recovery_uses_the_last_separator_after_the_keyspace() {
        for (prefix, expected) in [
            ("capture_redo_tenant_a_orders-1", "redo_tenant_a/orders-1"),
            ("capture_legacy", "default/legacy"),
        ] {
            let id = recovery_identity(&group(prefix).unwrap()).unwrap();
            assert_eq!(id.cluster, "default");
            assert_eq!(id.changefeed, expected);
        }
        for invalid in [
            "_feed",
            "missing",
            "default_",
            "keyspace_a/feed",
            "keyspace_a--b",
        ] {
            assert!(recovery_identity(invalid).is_err());
        }
    }

    pub(in crate::redo) fn without_rust_extension(mut record: Record) -> Record {
        if let M::Map(fields) = &mut record.value {
            fields.retain(|(key, _)| !matches!(key, M::String(key) if key == "_ticdc_rs"));
        }
        record
    }

    pub(in crate::redo) fn sample_row(db: &str, ts: u64, payload: &[u8]) -> Result<Record> {
        let schema = serde_json::json!({
            "id": 1,
            "pk_is_handle": true,
            "cols": [
                {"id": 1, "name": {"O": "id", "L": "id"}, "offset": 0, "state": 5,
                 "type": {"Tp": 3, "Flag": 3, "Charset": "binary", "Collate": "binary"}},
                {"id": 2, "name": {"O": "payload", "L": "payload"}, "offset": 1, "state": 5,
                 "type": {"Tp": 15, "Flag": 0, "Charset": "binary", "Collate": "binary"}}
            ]
        });
        let table = crate::codec::Table::from_value(&schema, db, "items")?;
        let values = ["1".into(), crate::codec::hex_literal(payload)];
        Ok(without_rust_extension(Record::from_values(
            &table,
            ts - 1,
            ts,
            table.id,
            Some(&values),
            None,
            None,
            None,
            None,
        )?))
    }

    pub(in crate::redo) fn sample_archive() -> [(&'static str, Vec<u8>); 3] {
        let mut meta = Vec::new();
        M::map([("checkpointTs", M::UInt(10)), ("resolvedTs", M::UInt(40))])
            .encode(&mut meta)
            .unwrap();
        let mut rows = Vec::new();
        for (ts, payload) in [(12, b"".as_slice()), (15, b"first"), (30, b"second")] {
            codec::write_frame(&mut rows, &sample_row("test", ts, payload).unwrap()).unwrap();
        }
        let record = without_rust_extension(
            Record::ddl(
                "test",
                "items",
                1,
                DDL_TS,
                5,
                "ALTER TABLE test.items ADD COLUMN tag INT",
                Default::default(),
            )
            .unwrap(),
        );
        let mut ddl = Vec::new();
        codec::write_frame(&mut ddl, &record).unwrap();
        [
            ("capture_default_legacy_meta_id.meta", meta),
            ("capture_legacy_row_30_id.log", rows),
            ("capture_legacy_ddl_20_id.log", ddl),
        ]
    }

    #[test]
    fn native_snapshot_rejects_watermark_or_identity_changes_before_sql_replay() {
        let meta = Metadata {
            identity: Some("default_feed".into()),
            checkpoint: 10,
            resolved: 20,
            versioned: true,
        }
        .finish(b"storage")
        .unwrap();
        check_snapshot(&meta, &meta).unwrap();
        for field in ["id", "checkpoint", "resolved"] {
            let mut changed = meta.clone();
            match field {
                "id" => changed.id = "different archive".into(),
                "checkpoint" => changed.checkpoint += 1,
                _ => changed.resolved += 1,
            }
            assert!(check_snapshot(&meta, &changed).is_err());
        }
    }

    struct Fixture(PathBuf);
    impl Fixture {
        fn new() -> Self {
            let path = std::env::temp_dir().join(format!(
                "ticdc-native-test-{}",
                crate::redo::archive::unique_id().unwrap()
            ));
            fs::create_dir(&path).unwrap();
            for (name, bytes) in sample_archive() {
                fs::write(path.join(name), bytes).unwrap();
            }
            Self(path)
        }
        fn extra_meta(&self, group: &str, bytes: &[u8]) {
            fs::write(self.0.join(format!("other_{group}_meta_new.meta")), bytes).unwrap();
        }
    }
    impl Drop for Fixture {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    #[test]
    fn native_metadata_rotation_uses_maxima_and_stable_identity() {
        let fixture = Fixture::new();
        let first = metadata(&fixture.0).unwrap();
        let mut bytes = Vec::new();
        // The original legacy LogMeta has no version field.
        M::map([
            ("checkpointTs", M::UInt(first.checkpoint + 1)),
            ("resolvedTs", M::UInt(first.resolved - 1)),
        ])
        .encode(&mut bytes)
        .unwrap();
        fixture.extra_meta("default_legacy", &bytes);
        let next = metadata(&fixture.0).unwrap();
        assert_eq!(first.id, next.id);
        assert_eq!(next.checkpoint, first.checkpoint + 1);
        assert_eq!(next.resolved, first.resolved);
        assert_eq!(next.base, next.checkpoint - 1);
        assert!(next.valid());
    }

    #[test]
    fn native_metadata_rejects_mixed_feeds_versions_and_bad_watermarks() {
        let fixture = Fixture::new();
        fs::write(fixture.0.join("remote.json"), "{}").unwrap();
        assert!(metadata(&fixture.0)
            .unwrap_err()
            .to_string()
            .contains("private S3 cache"));
        fs::remove_file(fixture.0.join("remote.json")).unwrap();
        fixture.extra_meta("other", &codec::meta(1, 2).unwrap());
        assert!(metadata(&fixture.0)
            .unwrap_err()
            .to_string()
            .contains("multiple changefeeds"));
        fs::remove_file(fixture.0.join("other_other_meta_new.meta")).unwrap();
        let mut bytes = Vec::new();
        M::map([
            ("checkpointTs", M::UInt(1)),
            ("resolvedTs", M::UInt(2)),
            ("version", M::UInt(2)),
        ])
        .encode(&mut bytes)
        .unwrap();
        fixture.extra_meta("default_legacy", &bytes);
        assert!(metadata(&fixture.0)
            .unwrap_err()
            .to_string()
            .contains("version"));
        let mut invalid = Vec::new();
        M::map([
            ("checkpointTs", M::UInt(u64::MAX)),
            ("resolvedTs", M::UInt(2)),
        ])
        .encode(&mut invalid)
        .unwrap();
        fixture.extra_meta("default_legacy", &invalid);
        assert!(metadata(&fixture.0)
            .unwrap_err()
            .to_string()
            .contains("watermarks"));
        let path = fixture.0.join("other_default_legacy_meta_new.meta");
        fs::write(path, [0x81, 0xa1, b'x']).unwrap();
        assert!(metadata(&fixture.0).is_err());
    }

    #[tokio::test]
    async fn native_checkpoint_includes_ddl_but_excludes_earlier_rows() {
        let fixture = Fixture::new();
        let initial = metadata(&fixture.0).unwrap();
        fixture.extra_meta(
            "default_legacy",
            &codec::meta(DDL_TS, initial.resolved).unwrap(),
        );
        let mut reader = Reader::open_location(&Location::file(&fixture.0).unwrap())
            .await
            .unwrap();
        let meta = reader.meta().await.unwrap();
        assert_eq!(
            reader.first(meta.base, meta.resolved).await.unwrap(),
            Some(DDL_TS)
        );
        let batch = reader.batch(DDL_TS, 0, 64 << 20).await.unwrap();
        assert_eq!(batch.len(), 1);
        assert_eq!(batch[0].1.kind().unwrap(), 2);
        let counts: (i64, i64) = sqlx::query_as("SELECT SUM(kind=1),SUM(kind=2) FROM events")
            .fetch_one(&mut reader.db)
            .await
            .unwrap();
        assert_eq!(counts, (1, 1));
        reader.close().await.unwrap();
    }

    #[tokio::test]
    async fn finalized_corruption_fails_while_a_temporary_incomplete_tail_is_ignored() {
        let fixture = Fixture::new();
        let row = logs(&fixture.0, &metadata(&fixture.0).unwrap())
            .unwrap()
            .into_iter()
            .find(|l| l.kind == 1)
            .unwrap()
            .path;
        use std::io::Write;
        let mut file = fs::OpenOptions::new().append(true).open(&row).unwrap();
        file.write_all(&[1, 2, 3, 4]).unwrap();
        drop(file);
        let location = Location::file(&fixture.0).unwrap();
        assert!(Reader::open_location(&location).await.is_err());
        fs::rename(&row, row.with_extension("log.tmp")).unwrap();
        let mut reader = Reader::open_location(&location).await.unwrap();
        let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM events")
            .fetch_one(&mut reader.db)
            .await
            .unwrap();
        assert_eq!(count, 4);
        reader.close().await.unwrap();
    }

    #[tokio::test]
    async fn native_redo_is_indexed_in_private_storage_without_source_changes() {
        let fixture = Fixture::new();
        let location = Location::file(&fixture.0).unwrap().resolve().await.unwrap();
        let meta = metadata(&fixture.0).unwrap();
        let before = entries(&fixture.0)
            .unwrap()
            .into_iter()
            .map(|p| (p.clone(), fs::read(p).unwrap()))
            .collect::<Vec<_>>();
        let mut reader = Reader::open_location(&location).await.unwrap();
        assert_eq!(reader.meta().await.unwrap().id, meta.id);
        let mut ts = meta.base;
        let mut rows = 0;
        let mut ddls = 0;
        let mut empty_bytes = false;
        while let Some(next) = reader.first(ts, meta.resolved).await.unwrap() {
            let mut after = 0;
            loop {
                let batch = reader.batch(next, after, 64 << 20).await.unwrap();
                if batch.is_empty() {
                    break;
                }
                after = batch.last().unwrap().0;
                for (_, record) in batch {
                    assert!(record.extension().unwrap().is_none());
                    if record.kind().unwrap() == 1 {
                        rows += 1;
                        for value in record.value.get("row").get("columns").array().unwrap() {
                            empty_bytes |=
                                matches!(value.get("value-is-empty-bytes"), M::Bool(true));
                        }
                    } else {
                        ddls += 1;
                        assert!(record
                            .value
                            .get("ddl")
                            .get("ddl")
                            .get("query")
                            .text()
                            .unwrap()
                            .contains("ADD COLUMN"));
                    }
                }
            }
            ts = next;
        }
        assert_eq!((rows, ddls, empty_bytes), (3, 1, true));
        reader.close().await.unwrap();
        for (path, bytes) in &before {
            assert_eq!(fs::read(path).unwrap(), *bytes);
        }
        assert_eq!(entries(&fixture.0).unwrap().len(), before.len());
        let result = Writer::open_location(&location, None, u64::MAX).await;
        assert!(result.err().unwrap().to_string().contains("read-only"));
        assert!(!fixture.0.join("archive.sqlite").exists());
    }
}
