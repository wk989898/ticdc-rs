//! A local write-ahead reference keeps uncertain index commits recoverable.
//! It carries source evidence, never permission to close a physical queue.
use super::{
    drain::{Coverage, Retention},
    hash,
    index::Receipt,
    protocol::Fact,
    read, store, Command,
};
use crate::{
    presence::Authority,
    redo::{managed, Location, Meta},
};
use anyhow::{ensure, Context, Result};
use serde::{Deserialize, Serialize};
use std::{
    fs,
    path::{Path, PathBuf},
};

const MAX_JOURNAL: u64 = 3 << 20;
const MAX_LOOKUP: usize = 64;

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Journal {
    version: u8,
    pub fact: Fact,
    pub receipt: Receipt,
}
impl Journal {
    fn shape(&self) -> Result<()> {
        let table = crate::codec::Table::from_value(&self.fact.schema, "", "")?;
        self.receipt.scope.validate(&table)?;
        ensure!(
            self.receipt.fact_key == self.fact.key()?
                && self.receipt.fact_revision > 0
                && super::digest(&self.receipt.sha)
                && self.receipt.scope.owner == self.fact.owner
                && self.receipt.scope.archive == self.fact.archive
                && self.receipt.scope.after == self.fact.after
                && self.receipt.scope.before == self.fact.drop_ts,
            "invalid recovery journal source scope"
        );
        Ok(())
    }
    fn validate(&self, meta: &Meta) -> Result<()> {
        self.shape()?;
        let table = self.fact.validate(meta)?;
        self.receipt.scope.validate(&table)?;
        ensure!(
            self.version == 1
                && self.receipt.fact_key == self.fact.key()?
                && self.receipt.fact_revision > 0
                && super::digest(&self.receipt.sha)
                && self.receipt.scope.owner == self.fact.owner
                && self.receipt.scope.archive == self.fact.archive
                && self.receipt.scope.after == self.fact.after
                && self.receipt.scope.before == self.fact.drop_ts,
            "foreign coverage recovery journal"
        );
        Ok(())
    }
}

fn directory(location: &Location, archive: &str) -> PathBuf {
    location
        .root
        .join("retained-redo")
        .join(archive)
        .join("journals")
}
fn name(receipt: &Receipt) -> Result<String> {
    Ok(format!(
        "{}.json",
        hash(&serde_json::to_vec(&receipt.scope)?)
    ))
}
fn path(location: &Location, receipt: &Receipt) -> Result<PathBuf> {
    Ok(directory(location, &receipt.scope.archive)
        .join(receipt.slot()?)
        .join(name(receipt)?))
}
fn parents(root: &Path, target: &Path, create: bool) -> Result<()> {
    ensure!(
        fs::symlink_metadata(root)?.is_dir(),
        "recovery archive root was replaced"
    );
    let relative = target.strip_prefix(root)?;
    let mut current = root.to_owned();
    for component in relative.components() {
        ensure!(
            matches!(component, std::path::Component::Normal(_)),
            "invalid recovery path"
        );
        let next = current.join(component);
        if create {
            match fs::create_dir(&next) {
                Ok(()) => fs::File::open(&current)?.sync_all()?,
                Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {}
                Err(error) => return Err(error.into()),
            }
        }
        ensure!(
            fs::symlink_metadata(&next)?.is_dir(),
            "recovery directory was replaced"
        );
        current = next;
    }
    Ok(())
}

pub(super) fn record(location: &Location, fact: &Fact, receipt: &Receipt) -> Result<()> {
    ensure!(!location.s3, "coverage recovery requires file storage");
    let journal = Journal {
        version: 1,
        fact: fact.clone(),
        receipt: receipt.clone(),
    };
    journal.shape()?;
    let target = path(location, receipt)?;
    parents(
        &location.root,
        target.parent().context("recovery journal has no parent")?,
        true,
    )?;
    let bytes = serde_json::to_vec(&journal)?;
    ensure!(
        bytes.len() as u64 <= MAX_JOURNAL,
        "coverage recovery journal exceeds limit"
    );
    store(&target, &bytes)?;
    fs::File::open(target.parent().unwrap())?.sync_all()?;
    Ok(())
}

fn journal(location: &Location, file: &Path, meta: &Meta) -> Result<Journal> {
    parents(
        &location.root,
        file.parent().context("recovery journal has no parent")?,
        false,
    )?;
    let value: Journal = serde_json::from_slice(&read(file, MAX_JOURNAL)?)?;
    value.validate(meta)?;
    ensure!(
        path(location, &value.receipt)? == file,
        "recovery journal path changed"
    );
    Ok(value)
}

pub(in crate::redo) async fn load(
    root: &Authority,
    location: &Location,
    fact: &Fact,
    command: &Command,
) -> Result<Option<(Coverage, Retention)>> {
    let slot = hash(&serde_json::to_vec(&(
        &command.fact_key,
        &command.target.work.shape.span,
    ))?);
    let folder = directory(location, &fact.archive).join(slot);
    match parents(&location.root, &folder, false) {
        Ok(()) => {}
        Err(error) if missing(&error) => return Ok(None),
        Err(error) => return Err(error),
    }
    let entries = match fs::read_dir(&folder) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error.into()),
    };
    let meta = managed::meta(location, &fact.owner)
        .await?
        .context("recovery archive absent")?;
    command.target.validate(fact, &meta)?;
    ensure!(
        meta.resolved < fact.drop_ts,
        "source DROP already published"
    );
    for (position, entry) in entries.enumerate() {
        ensure!(
            position < MAX_LOOKUP,
            "too many recovery journals for one source range"
        );
        let file = entry?.path();
        if file.extension().is_none_or(|extension| extension != "json") {
            continue;
        }
        let value = journal(location, &file, &meta)?;
        let owned_location = location.clone();
        let owned_fact = fact.clone();
        let owned_meta = meta.clone();
        let owned_command = command.clone();
        let recovered = tokio::task::spawn_blocking(move || {
            recover(
                &owned_location,
                &owned_meta,
                &owned_fact,
                &owned_command,
                &value,
            )
        })
        .await??;
        root.bind_assignment(&command.fact_key, command.fact_revision)
            .await?
            .check()
            .await?;
        return Ok(Some(recovered));
    }
    Ok(None)
}

fn recover(
    location: &Location,
    meta: &Meta,
    fact: &Fact,
    command: &Command,
    value: &Journal,
) -> Result<(Coverage, Retention)> {
    value.validate(meta)?;
    command.target.validate(fact, meta)?;
    ensure!(
        meta.resolved < fact.drop_ts
            && value.fact == *fact
            && value.receipt.fact_revision == command.fact_revision
            && value.receipt.fact_key == command.fact_key
            && Some(&value.receipt.scope.span) == command.target.work.shape.span.as_ref(),
        "recovery journal belongs to another source fact or range"
    );
    let coverage = value.receipt.coverage(location, fact, meta)?;
    let keeper = super::Keeper::new(
        &location.root,
        value.receipt.scope.clone(),
        &fact.validate(meta)?,
    )?;
    Ok((coverage, Retention::recovered(keeper)))
}

fn missing(error: &anyhow::Error) -> bool {
    error
        .downcast_ref::<std::io::Error>()
        .is_some_and(|error| error.kind() == std::io::ErrorKind::NotFound)
}

pub(super) fn forget(location: &Location, receipt: &Receipt) -> Result<()> {
    let target = path(location, receipt)?;
    let bytes = match read(&target, MAX_JOURNAL) {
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
    let value: Journal = serde_json::from_slice(&bytes)?;
    ensure!(value.receipt == *receipt, "recovery journal was replaced");
    parents(&location.root, target.parent().unwrap(), false)?;
    fs::remove_file(&target)?;
    fs::File::open(target.parent().unwrap())?.sync_all()?;
    match fs::remove_dir(target.parent().unwrap()) {
        Ok(()) => fs::File::open(target.parent().unwrap().parent().unwrap())?.sync_all()?,
        Err(error)
            if matches!(
                error.kind(),
                std::io::ErrorKind::DirectoryNotEmpty | std::io::ErrorKind::NotFound
            ) => {}
        Err(error) => return Err(error.into()),
    }
    Ok(())
}

#[derive(Default)]
pub(crate) struct Scanner {
    root: Option<PathBuf>,
    slots: Option<fs::ReadDir>,
    files: Option<fs::ReadDir>,
}
impl Scanner {
    fn next(&mut self, root: &Path) -> Result<Option<PathBuf>> {
        if self.root.as_deref() != Some(root) {
            *self = Self {
                root: Some(root.into()),
                ..Self::default()
            };
        }
        for _ in 0..32 {
            if let Some(entries) = &mut self.files {
                if let Some(entry) = entries.next() {
                    let file = entry?.path();
                    if file
                        .extension()
                        .is_some_and(|extension| extension == "json")
                    {
                        return Ok(Some(file));
                    }
                    continue;
                }
                self.files = None;
            }
            if self.slots.is_none() {
                self.slots = Some(match fs::read_dir(root) {
                    Ok(entries) => entries,
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
                    Err(error) => return Err(error.into()),
                });
            }
            if let Some(entry) = self.slots.as_mut().unwrap().next() {
                let entry = entry?;
                if entry.file_type()?.is_dir() {
                    self.files = Some(fs::read_dir(entry.path())?);
                }
            } else {
                self.slots = None;
                return Ok(None);
            }
        }
        Ok(None)
    }
    pub(crate) async fn run(
        &mut self,
        root: &Authority,
        location: &Location,
        meta: &Meta,
    ) -> Result<()> {
        if location.s3 || meta.capture["snapshot_done"] != true {
            return Ok(());
        }
        let folder = directory(location, &meta.id);
        match parents(&location.root, &folder, false) {
            Ok(()) => {}
            Err(error) if missing(&error) => return Ok(()),
            Err(error) => return Err(error),
        }
        let Some(file) = self.next(&folder)? else {
            return Ok(());
        };
        let value = match journal(location, &file, meta) {
            Ok(value) => value,
            Err(error)
                if error
                    .downcast_ref::<std::io::Error>()
                    .is_some_and(|error| error.kind() == std::io::ErrorKind::NotFound) =>
            {
                return Ok(())
            }
            Err(error) => return Err(error),
        };
        if meta.resolved < value.fact.drop_ts {
            return Ok(());
        }
        super::reclaim::orphan(root, location, meta, &value).await
    }
}

#[cfg(test)]
mod tests {
    use super::super::index::tests::Fixture;
    use super::*;

    fn command(fixture: &Fixture) -> Command {
        let coverage = fixture
            .receipt
            .coverage(&fixture.location, &fixture.fact, &fixture.meta)
            .unwrap();
        Command {
            fact_key: fixture.receipt.fact_key.clone(),
            fact_revision: fixture.receipt.fact_revision,
            target: coverage.target,
            uri: fixture.location.uri.clone(),
        }
    }

    #[test]
    fn durable_recovery_reuses_bytes_without_lending_the_old_physical_close_permission() {
        let fixture = Fixture::new();
        record(&fixture.location, &fixture.fact, &fixture.receipt).unwrap();
        let value = journal(
            &fixture.location,
            &path(&fixture.location, &fixture.receipt).unwrap(),
            &fixture.meta,
        )
        .unwrap();
        let mut next = command(&fixture);
        next.target.revision += 10;
        next.target.instance += 5;
        next.target.work.parent_epoch += 10;
        let (coverage, retention) = recover(
            &fixture.location,
            &fixture.meta,
            &fixture.fact,
            &next,
            &value,
        )
        .unwrap();
        assert_ne!(coverage.target.instance, next.target.instance);
        assert!(coverage
            .verify(&fixture.location, &next, &fixture.fact, &fixture.meta)
            .is_err());
        drop(retention);
        assert!(coverage.path(&fixture.root).unwrap().exists());
        forget(&fixture.location, &fixture.receipt).unwrap();
        assert!(!path(&fixture.location, &fixture.receipt).unwrap().exists());
        assert!(coverage.path(&fixture.root).unwrap().exists());
        fs::remove_dir_all(fixture.root).unwrap();
    }

    #[test]
    fn changed_fact_revision_and_corrupt_bytes_cannot_be_recovered() {
        let fixture = Fixture::new();
        record(&fixture.location, &fixture.fact, &fixture.receipt).unwrap();
        let value = journal(
            &fixture.location,
            &path(&fixture.location, &fixture.receipt).unwrap(),
            &fixture.meta,
        )
        .unwrap();
        let mut next = command(&fixture);
        next.fact_revision += 1;
        assert!(recover(
            &fixture.location,
            &fixture.meta,
            &fixture.fact,
            &next,
            &value
        )
        .is_err());
        next.fact_revision -= 1;
        let certificate = fixture
            .receipt
            .scope
            .directory(&fixture.root)
            .unwrap()
            .join("coverage.json");
        fs::write(&certificate, b"corrupt").unwrap();
        assert!(recover(
            &fixture.location,
            &fixture.meta,
            &fixture.fact,
            &next,
            &value
        )
        .is_err());
        assert!(path(&fixture.location, &fixture.receipt).unwrap().exists());
        fs::remove_dir_all(fixture.root).unwrap();
    }

    #[test]
    fn bounded_scanner_keeps_its_position_across_uncommitted_slots() {
        let fixture = Fixture::new();
        let root = directory(&fixture.location, &fixture.meta.id);
        let mut expected = crate::compat::collections::BTreeSet::new();
        for n in 0..80 {
            let folder = root.join(format!("{n:064x}"));
            parents(&fixture.root, &folder, true).unwrap();
            let file = folder.join(format!("{n:064x}.json"));
            fs::write(&file, b"uncommitted").unwrap();
            expected.insert(file);
        }
        let mut scanner = Scanner::default();
        let mut observed = crate::compat::collections::BTreeSet::new();
        for _ in 0..200 {
            if let Some(file) = scanner.next(&root).unwrap() {
                observed.insert(file);
            }
        }
        assert_eq!(observed, expected);
        fs::remove_dir_all(fixture.root).unwrap();
    }
}
