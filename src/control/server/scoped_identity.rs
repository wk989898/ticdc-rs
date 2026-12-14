//! Stable keyspace identity in persisted feed indexes and execution namespaces.
use super::*;
impl Entry {
    pub(super) fn storage_key(&self) -> String {
        storage_key(&self.id, self.keyspace.as_ref())
    }
    pub(super) fn runtime_key(&self, cluster: u64, controller: &str) -> String {
        format!("{cluster}:managed:{controller}:{}", self.storage_key())
    }
    pub(super) fn keyspace_name(&self) -> &str {
        self.keyspace
            .as_ref()
            .map_or("default", |scope| scope.name.as_str())
    }
    pub(super) fn keyspace_id(&self) -> u32 {
        self.keyspace.as_ref().map_or(0, |scope| scope.id)
    }
}
impl Manifest {
    pub(super) fn validate_feed_identity(&self) -> Result<()> {
        ensure!(
            matches!(self.scoped_identity_version, None | Some(1)),
            "unsupported scoped feed identity version"
        );
        ensure!(
            !self.feeds.values().any(|entry| entry.keyspace.is_some())
                || self.scoped_identity_version == Some(1),
            "unversioned scoped feed identity cannot reinterpret existing checkpoints"
        );
        let mut names = BTreeMap::new();
        let mut ids = BTreeMap::new();
        let mut native_keys = BTreeSet::new();
        for (key, entry) in &self.feeds {
            validate_id(&entry.id)?;
            ensure!(
                *key == entry.storage_key(),
                "persisted changefeed key differs from its name/keyspace identity"
            );
            let scope = entry.keyspace.as_ref();
            if let Some(scope) = scope {
                scope.validate()?;
                ensure!(
                    !scope.name.contains('/') && !matches!(scope.name.as_str(), "." | ".."),
                    "invalid keyspace metadata path component"
                );
                if let Some(name) = ids.insert(scope.id, &scope.name) {
                    ensure!(
                        name == &scope.name,
                        "one keyspace ID has different persisted names"
                    );
                }
            }
            if let Some(id) = names.insert(entry.keyspace_name(), scope.map(|scope| scope.id)) {
                ensure!(
                    id == scope.map(|scope| scope.id),
                    "one keyspace name has different persisted identities"
                );
            }
            if entry.native.is_some() {
                ensure!(
                    native_keys.insert(native_metadata::entry_key(
                        &self.binding.cdc_cluster_id,
                        entry
                    )),
                    "native metadata identities collide"
                );
            }
        }
        Ok(())
    }
    pub(super) fn prepare_feed_identity(&mut self, previous: &Self) -> Result<()> {
        previous.validate_feed_identity()?;
        ensure!(
            matches!(self.scoped_identity_version, None | Some(1)),
            "unsupported scoped feed identity version"
        );
        if previous.scoped_identity_version == Some(1)
            || self.feeds.values().any(|entry| entry.keyspace.is_some())
        {
            self.scoped_identity_version = Some(1);
        }
        self.validate_feed_identity()
    }
}
#[cfg(test)]
#[path = "scoped_identity/native_test.rs"]
mod native_test;
#[cfg(test)]
#[path = "scoped_identity/tests.rs"]
mod tests;

pub(super) fn storage_key(name: &str, scope: Option<&crate::source::KeyspaceIdentity>) -> String {
    scope.map_or_else(
        || name.to_owned(),
        |scope| format!("keyspace:{}:{name}", scope.id),
    )
}
