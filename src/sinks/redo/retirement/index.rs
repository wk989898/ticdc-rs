//! Durable references to complete source coverage, independent of close targets.
use super::{drain::Coverage, hash, protocol::Fact, read, Keeper, Scope, Segment};
use crate::compat::collections::BTreeMap;
use crate::{
    codec::Table,
    presence::Authority,
    redo::{
        archive::Meta,
        codec::{self, Record},
        managed, Location,
    },
};
use anyhow::{ensure, Context, Result};
use serde::{Deserialize, Serialize};
use std::sync::Arc;

const MAX_ENTRIES: usize = 64;
const MAX_BYTES: usize = 1 << 20;
pub(in crate::redo) fn key(feed: &str) -> String {
    format!("{feed}/retirement/coverage")
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(in crate::redo) struct Receipt {
    pub fact_key: String,
    pub fact_revision: u64,
    pub scope: Scope,
    pub sha: String,
}
impl Receipt {
    pub(super) fn slot(&self) -> Result<String> {
        Ok(hash(&serde_json::to_vec(&(
            &self.fact_key,
            &self.scope.span,
        ))?))
    }
    fn load(&self, location: &Location, fact: &Fact, meta: &Meta) -> Result<Loaded> {
        ensure!(
            self.fact_key == fact.key()? && self.fact_revision > 0 && super::digest(&self.sha),
            "invalid retained coverage reference"
        );
        let table = fact.validate(meta)?;
        let keeper = Keeper::new(&location.root, self.scope.clone(), &table)?;
        let bytes = read(&keeper.directory.join("coverage.json"), MAX_BYTES as u64)?;
        ensure!(hash(&bytes) == self.sha, "complete source coverage changed");
        let coverage: Coverage = serde_json::from_slice(&bytes)?;
        ensure!(
            coverage.scope == self.scope
                && coverage.fact_key == self.fact_key
                && coverage.fact_revision == self.fact_revision,
            "coverage reference belongs to another source observation"
        );
        coverage.verify_source(location, fact, meta)?;
        let mut segments = Vec::new();
        for reference in &coverage.segments {
            segments.push(Arc::new(keeper.load(
                &table,
                &reference.name,
                &reference.index_sha,
            )?));
        }
        Ok(Loaded {
            coverage,
            keeper,
            table,
            segments,
        })
    }
    pub(super) fn coverage(
        &self,
        location: &Location,
        fact: &Fact,
        meta: &Meta,
    ) -> Result<Coverage> {
        Ok(self.load(location, fact, meta)?.coverage)
    }
}
pub(super) async fn receipts(root: &Authority, feed: &str) -> Result<(Vec<Receipt>, u64)> {
    let saved = root.assignment(&key(feed)).await?;
    let revision = saved.as_ref().map_or(0, |(_, r)| *r);
    let index = saved
        .map(|(bytes, _)| Index::decode(&bytes))
        .transpose()?
        .unwrap_or_default();
    Ok((index.entries.into_values().collect(), revision))
}
#[derive(Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Index {
    pub(super) entries: BTreeMap<String, Receipt>,
}
impl Index {
    pub(super) fn decode(bytes: &[u8]) -> Result<Self> {
        ensure!(bytes.len() <= MAX_BYTES, "retirement index exceeds limit");
        let index: Self = serde_json::from_slice(bytes)?;
        ensure!(
            index.entries.len() <= MAX_ENTRIES,
            "too many pending retirement ranges"
        );
        let mut checked = Self::default();
        for (key, entry) in &index.entries {
            ensure!(*key == entry.slot()?, "retirement index slot changed");
            checked.insert(entry.clone())?;
        }
        Ok(index)
    }
    fn insert(&mut self, entry: Receipt) -> Result<()> {
        let slot = entry.slot()?;
        if let Some(old) = self.entries.get(&slot) {
            ensure!(
                old.fact_key == entry.fact_key
                    && old.fact_revision == entry.fact_revision
                    && old.scope.owner == entry.scope.owner
                    && old.scope.archive == entry.scope.archive
                    && old.scope.after == entry.scope.after
                    && old.scope.before == entry.scope.before
                    && old.scope.fingerprint == entry.scope.fingerprint,
                "conflicting retirement source lifecycle"
            );
            return Ok(());
        }
        for old in self.entries.values() {
            ensure!(
                !(old.scope.table == entry.scope.table
                    && old.scope.span.table_id == entry.scope.span.table_id
                    && old.scope.span.start < entry.scope.span.end
                    && entry.scope.span.start < old.scope.span.end
                    && old.scope.after < entry.scope.before
                    && entry.scope.after < old.scope.before),
                "overlapping complete source coverage"
            );
        }
        ensure!(
            self.entries.len() < MAX_ENTRIES,
            "too many pending retirement ranges"
        );
        self.entries.insert(slot, entry);
        Ok(())
    }
}

struct Loaded {
    coverage: Coverage,
    keeper: Keeper,
    table: Table,
    segments: Vec<Arc<Segment>>,
}
#[derive(Clone)]
pub(in crate::redo) struct Matched {
    loaded: Arc<Loaded>,
    index: usize,
    pub sha: String,
}
impl Matched {
    pub fn keeper(&self) -> &Keeper {
        &self.loaded.keeper
    }
    pub fn table(&self) -> &Table {
        &self.loaded.table
    }
    pub fn segment(&self) -> &Segment {
        &self.loaded.segments[self.index]
    }
    pub fn index_sha(&self) -> &str {
        &self.loaded.coverage.segments[self.index].index_sha
    }
}

pub(in crate::redo) struct Snapshot {
    pub bindings: Vec<(String, u64)>,
    items: BTreeMap<i64, Vec<Arc<Loaded>>>,
}
impl Snapshot {
    pub async fn load(root: &Authority, location: &Location, meta: &Meta) -> Result<Self> {
        let key = key(&super::super::discovery::feed(meta)?);
        let saved = root.assignment(&key).await?;
        let revision = saved.as_ref().map_or(0, |(_, r)| *r);
        let index = saved
            .map(|(bytes, _)| Index::decode(&bytes))
            .transpose()?
            .unwrap_or_default();
        let mut snapshot = Self {
            bindings: vec![(key, revision)],
            items: BTreeMap::new(),
        };
        let mut facts = BTreeMap::new();
        for entry in index.entries.into_values() {
            ensure!(
                entry.scope.owner == super::super::apply::session_feed(meta)?
                    && entry.scope.archive == meta.id,
                "foreign retirement index"
            );
            if entry.scope.before <= meta.resolved {
                continue;
            }
            if let crate::compat::collections::btree_map::Entry::Vacant(record) =
                facts.entry(entry.fact_key.clone())
            {
                let (bytes, revision) = root
                    .assignment(&entry.fact_key)
                    .await?
                    .context("retained source DROP fact absent")?;
                record.insert((serde_json::from_slice::<Fact>(&bytes)?, revision));
            }
            let (fact, revision) = &facts[&entry.fact_key];
            ensure!(
                *revision == entry.fact_revision,
                "retained source DROP fact changed"
            );
            let owned = entry.clone();
            let location = location.clone();
            let fact = fact.clone();
            let meta = meta.clone();
            let loaded =
                tokio::task::spawn_blocking(move || owned.load(&location, &fact, &meta)).await??;
            snapshot
                .items
                .entry(entry.scope.table)
                .or_default()
                .push(Arc::new(loaded));
        }
        snapshot
            .bindings
            .extend(facts.into_iter().map(|(key, (_, r))| (key, r)));
        Ok(snapshot)
    }
    pub fn matched(&self, record: &Record) -> Result<Option<Matched>> {
        if self.items.is_empty() || record.kind()? != 1 {
            return Ok(None);
        }
        let extension = record.extension()?.context("source row has no identity")?;
        let table = Table::from_value(
            extension
                .schema
                .as_ref()
                .context("source row has no schema")?,
            "",
            "",
        )?;
        let Some(coverages) = self.items.get(&table.id) else {
            return Ok(None);
        };
        let key = extension
            .row_key(record)?
            .context("source row has no raw key")?;
        let ts = record.ts()?;
        for loaded in coverages {
            let scope = &loaded.coverage.scope;
            if ts <= scope.after || ts >= scope.before || !scope.span.contains(key) {
                continue;
            }
            ensure!(
                table.fingerprint == scope.fingerprint,
                "canonical row schema differs from retained coverage"
            );
            let mut bytes = Vec::new();
            codec::write_frame(&mut bytes, record)?;
            let sha = hash(&bytes);
            let index = loaded
                .segments
                .iter()
                .position(|segment| segment.frames.iter().any(|frame| frame.sha == sha))
                .context("canonical row is absent from complete retained coverage")?;
            loaded.segments[index].frame(record)?;
            return Ok(Some(Matched {
                loaded: loaded.clone(),
                index,
                sha,
            }));
        }
        Ok(None)
    }
}

pub(in crate::redo) struct Registered {
    pub receipt: Receipt,
    pub revision: u64,
    pub coverage: Coverage,
}

pub(in crate::redo) async fn existing(
    root: &Authority,
    location: &Location,
    fact: &Fact,
    command: &super::Command,
) -> Result<Option<Registered>> {
    let key = key(&command.target.work.namespace());
    let Some((bytes, revision)) = root.assignment(&key).await? else {
        root.check().await?;
        return Ok(None);
    };
    let index = Index::decode(&bytes)?;
    let Some(receipt) = index.entries.into_values().find(|receipt| {
        receipt.fact_key == command.fact_key
            && Some(&receipt.scope.span) == command.target.work.shape.span.as_ref()
    }) else {
        root.bind_assignment(&key, revision).await?.check().await?;
        return Ok(None);
    };
    ensure!(
        receipt.fact_key == fact.key()? && receipt.fact_revision == command.fact_revision,
        "registered source coverage fact changed"
    );
    let meta = managed::meta(location, &fact.owner)
        .await?
        .context("retirement archive absent")?;
    command.target.validate(fact, &meta)?;
    ensure!(
        meta.resolved < fact.drop_ts,
        "source DROP already published"
    );
    let owned = receipt.clone();
    let location = location.clone();
    let fact = fact.clone();
    let loaded = tokio::task::spawn_blocking(move || owned.load(&location, &fact, &meta)).await??;
    root.bind_assignments(&[
        (key, revision),
        (receipt.fact_key.clone(), receipt.fact_revision),
    ])
    .await?
    .check()
    .await?;
    Ok(Some(Registered {
        receipt,
        revision,
        coverage: loaded.coverage,
    }))
}

pub(in crate::redo) async fn register(
    root: &Authority,
    location: &Location,
    fact: &Fact,
    coverage: &Coverage,
    retention: &mut super::drain::Retention,
) -> Result<Registered> {
    let meta = managed::meta(location, &fact.owner)
        .await?
        .context("retirement archive absent")?;
    ensure!(
        meta.resolved < fact.drop_ts,
        "source DROP already published"
    );
    coverage.verify_source(location, fact, &meta)?;
    let bytes = read(&coverage.path(&location.root)?, MAX_BYTES as u64)?;
    ensure!(
        serde_json::to_value(coverage)? == serde_json::from_slice::<serde_json::Value>(&bytes)?,
        "stored coverage does not match source completion"
    );
    let receipt = Receipt {
        fact_key: coverage.fact_key.clone(),
        fact_revision: coverage.fact_revision,
        scope: coverage.scope.clone(),
        sha: hash(&bytes),
    };
    let key = key(&super::super::discovery::feed(&meta)?);
    let saved = root.assignment(&key).await?;
    let revision = saved.as_ref().map_or(0, |(_, r)| *r);
    let mut index = saved
        .as_ref()
        .map(|(bytes, _)| Index::decode(bytes))
        .transpose()?
        .unwrap_or_default();
    // Committed entries remain reachable until private-file reclamation has
    // finished. Dropping them here would lose recovery after a cleanup crash.
    index.insert(receipt.clone())?;
    let receipt = index.entries[&receipt.slot()?].clone();
    let selected = receipt.load(location, fact, &meta)?;
    let bytes = serde_json::to_vec(&index)?;
    ensure!(bytes.len() <= MAX_BYTES, "retirement index exceeds limit");
    let bound = root
        .bind_assignments(&[
            (key.clone(), revision),
            (receipt.fact_key.clone(), receipt.fact_revision),
        ])
        .await?;
    if receipt.scope == coverage.scope {
        // The CAS can succeed even when its acknowledgement is lost or this
        // future is cancelled. Preserve its source bytes before starting it.
        retention.preserve();
        super::recovery::record(location, fact, &receipt)?;
        crate::failpoints::value("ticdc-rs/redo-retirement/BeforeCoverageIndexCAS").await;
    }
    let revision = match saved {
        Some((old, revision)) if old == bytes => {
            bound.check().await?;
            revision
        }
        _ => {
            bound
                .assign(&key, bytes, &root.local_capture_id)
                .await?
                .epoch
        }
    };
    Ok(Registered {
        receipt,
        revision,
        coverage: selected.coverage,
    })
}

#[cfg(test)]
pub(super) mod tests {
    use super::*;
    use crate::redo::{
        actors,
        archive::{Reader, Writer},
        codec,
        ranges::Shape,
    };
    use std::{fs, io::Cursor};
    pub(in crate::redo::retirement) struct Fixture {
        pub(in crate::redo::retirement) root: std::path::PathBuf,
        pub(in crate::redo::retirement) location: Location,
        pub(in crate::redo::retirement) meta: Meta,
        pub(in crate::redo::retirement) fact: Fact,
        pub(in crate::redo::retirement) receipt: Receipt,
        records: Vec<Record>,
    }
    impl Fixture {
        pub(in crate::redo::retirement) fn new() -> Self {
            let (root, table, scope, decoded) = super::super::tests::fixture();
            Self::from_parts(root, table, scope, decoded)
        }
        fn from_parts(
            root: std::path::PathBuf,
            table: Table,
            scope: Scope,
            decoded: Vec<u8>,
        ) -> Self {
            let schema = serde_json::from_str(&table.fingerprint).unwrap();
            let fact = Fact {
                owner: scope.owner.clone(),
                archive: scope.archive.clone(),
                source: 7,
                schema,
                after: scope.after,
                drop_ts: scope.before,
                descriptor_revision: 40,
                session_revision: 35,
                cursor_revision: 41,
            };
            let mut meta =
                Meta::new(10, serde_json::json!({"owner":scope.owner,"cluster_id":7})).unwrap();
            meta.id = scope.archive.clone();
            let target = super::super::protocol::Target {
                revision: 60,
                instance: 50,
                work: actors::Work {
                    kind: actors::Kind::Writer,
                    archive: scope.archive.clone(),
                    owner: scope.owner.clone(),
                    source: 7,
                    parent: "7:managed:c:f".into(),
                    parent_epoch: 10,
                    coordinator: "owner".into(),
                    coordinator_epoch: 3,
                    capture: "00000000-0000-4000-8000-000000000001".into(),
                    address: "127.0.0.1:8300".into(),
                    downstream: String::new(),
                    shape: Shape {
                        table: table.id,
                        replica: "writer".into(),
                        span: Some(scope.span.clone()),
                    },
                    layout_revision: 15,
                    discovery: None,
                },
            };
            let keeper = Keeper::new(&root, scope.clone(), &table).unwrap();
            let written =
                super::super::tests::receipt(&scope, &decoded, crate::redo::Compression::Lz4);
            let (segment, index_sha) = keeper
                .retain(&table, &decoded, crate::redo::Compression::Lz4, written)
                .unwrap();
            let coverage = Coverage {
                version: 1,
                scope: scope.clone(),
                fact_key: fact.key().unwrap(),
                fact_revision: 45,
                target,
                source_resolved: 30,
                published_through: 10,
                drop_job_sha: hash(b"source DROP job"),
                rows: 2,
                decoded_bytes: segment.decoded_size,
                segments: vec![super::super::drain::Reference {
                    name: segment.written.name,
                    index_sha,
                }],
            };
            let bytes = serde_json::to_vec(&coverage).unwrap();
            super::super::store(&keeper.directory.join("coverage.json"), &bytes).unwrap();
            let receipt = Receipt {
                fact_key: fact.key().unwrap(),
                fact_revision: 45,
                scope,
                sha: hash(&bytes),
            };
            let mut cursor = Cursor::new(decoded);
            let mut records = Vec::new();
            while let Some(record) = codec::read_frame(&mut cursor).unwrap() {
                records.push(record);
            }
            let location = Location::file(&root).unwrap();
            Self {
                root,
                location,
                meta,
                fact,
                receipt,
                records,
            }
        }
        fn snapshot(&self) -> Snapshot {
            let loaded = self
                .receipt
                .load(&self.location, &self.fact, &self.meta)
                .unwrap();
            Snapshot {
                bindings: Vec::new(),
                items: BTreeMap::from([(self.receipt.scope.table, vec![Arc::new(loaded)])]),
            }
        }
    }
    #[test]
    fn immutable_slots_reject_overlaps_changed_lifecycles_and_malformed_saved_indices() {
        let f = Fixture::new();
        let mut index = Index::default();
        index.insert(f.receipt.clone()).unwrap();
        let mut repeated = f.receipt.clone();
        repeated.scope.attempt = uuid::Uuid::new_v4().to_string();
        index.insert(repeated).unwrap();
        assert_eq!(index.entries.len(), 1);
        assert_eq!(
            index.entries.values().next().unwrap().scope,
            f.receipt.scope
        );
        let mut changed = f.receipt.clone();
        changed.scope.after += 1;
        assert!(index.insert(changed).is_err());
        let mut overlap = f.receipt.clone();
        overlap.scope.span.start.push(0);
        assert!(index.insert(overlap.clone()).is_err());
        let invalid = Index {
            entries: BTreeMap::from([
                (f.receipt.slot().unwrap(), f.receipt.clone()),
                (overlap.slot().unwrap(), overlap),
            ]),
        };
        assert!(Index::decode(&serde_json::to_vec(&invalid).unwrap()).is_err());
        let invalid = Index {
            entries: BTreeMap::from([("wrong slot".into(), f.receipt)]),
        };
        assert!(Index::decode(&serde_json::to_vec(&invalid).unwrap()).is_err());
        fs::remove_dir_all(f.root).unwrap();
    }
    #[test]
    fn replay_matches_exact_native_frames_and_keeps_data_proof_separate_from_close_birth() {
        let f = Fixture::new();
        let snapshot = f.snapshot();
        for record in &f.records {
            snapshot.matched(record).unwrap().unwrap();
        }
        let changed = f.records[0]
            .clone()
            .for_timezone(chrono_tz::Asia::Shanghai)
            .unwrap();
        assert!(snapshot.matched(&changed).is_err());
        let loaded = f.receipt.load(&f.location, &f.fact, &f.meta).unwrap();
        let mut target = loaded.coverage.target.clone();
        target.instance += 1;
        let command = super::super::Command {
            fact_key: f.fact.key().unwrap(),
            fact_revision: 45,
            target,
            uri: f.location.uri.clone(),
        };
        loaded
            .coverage
            .verify_source(&f.location, &f.fact, &f.meta)
            .unwrap();
        assert!(loaded
            .coverage
            .verify(&f.location, &command, &f.fact, &f.meta)
            .is_err());
        let mut bad = f.receipt.clone();
        bad.sha = hash(b"another certificate");
        assert!(bad.load(&f.location, &f.fact, &f.meta).is_err());
        fs::remove_dir_all(f.root).unwrap();
    }
    #[tokio::test]
    async fn retained_replay_refuses_partial_or_duplicate_matches_and_recovers_after_abort() {
        let (root, table, scope, decoded) = super::super::tests::fixture();
        let mut initial =
            Meta::new(10, serde_json::json!({"owner":scope.owner,"cluster_id":7})).unwrap();
        initial.id = scope.archive.clone();
        drop(Writer::open(&root, Some(initial), 1 << 20).await.unwrap());
        let f = Fixture::from_parts(root, table, scope, decoded);
        let snapshot = f.snapshot();
        let capture = f.meta.capture.clone();
        let mut writer = Writer::open(&f.root, Some(f.meta.clone()), 1 << 20)
            .await
            .unwrap();
        writer.begin().await.unwrap();
        writer
            .append_retained(snapshot.matched(&f.records[0]).unwrap().unwrap())
            .await
            .unwrap();
        assert!(writer.commit(capture.clone(), 20, 20).await.is_err());
        assert_eq!(writer.meta.resolved, 10);
        let mut reader = Reader::open(&f.root).await.unwrap();
        assert!(reader.first(10, 20).await.unwrap().is_none());
        drop(reader);
        writer.abort().await.unwrap();
        drop(writer);
        let mut writer = Writer::open(&f.root, None, 1 << 20).await.unwrap();
        writer.begin().await.unwrap();
        writer
            .append_retained(snapshot.matched(&f.records[0]).unwrap().unwrap())
            .await
            .unwrap();
        assert!(writer
            .append_retained(snapshot.matched(&f.records[0]).unwrap().unwrap())
            .await
            .is_err());
        writer
            .append_retained(snapshot.matched(&f.records[1]).unwrap().unwrap())
            .await
            .unwrap();
        writer.commit(capture, 20, 20).await.unwrap();
        drop(writer);
        let mut reader = Reader::open(&f.root).await.unwrap();
        assert_eq!(reader.batch(20, 0, 1 << 20).await.unwrap().len(), 2);
        drop(reader);
        let loaded = f.receipt.load(&f.location, &f.fact, &f.meta).unwrap();
        assert!(f.root.join(&loaded.coverage.segments[0].name).is_file());
        fs::remove_dir_all(f.root).unwrap();
    }
}
