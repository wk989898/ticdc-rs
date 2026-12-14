//! Schema versions follow the DDL strictly preceding a DML timestamp.
use std::{collections::BTreeMap, sync::Arc};

#[cfg(test)]
#[path = "cache/cache_tests.rs"]
mod tests;

type Name = (String, String);

pub(super) struct Cache<T> {
    ddl: BTreeMap<Name, Vec<u64>>,
    schemas: BTreeMap<(Name, u64), Arc<T>>,
}

impl<T> Default for Cache<T> {
    fn default() -> Self {
        Self {
            ddl: BTreeMap::new(),
            schemas: BTreeMap::new(),
        }
    }
}

impl<T> Cache<T> {
    pub(super) fn observe_ddl(&mut self, schema: &str, table: &str, commit_ts: u64) {
        if schema.is_empty() || table.is_empty() || commit_ts == 0 {
            return;
        }
        let versions = self
            .ddl
            .entry((schema.to_owned(), table.to_owned()))
            .or_default();
        let index = versions.partition_point(|&known| known < commit_ts);
        if versions.get(index) != Some(&commit_ts) {
            versions.insert(index, commit_ts);
        }
    }

    pub(super) fn ddl_before(&self, schema: &str, table: &str, commit_ts: u64) -> u64 {
        if commit_ts == 0 {
            return 0;
        }
        let Some(versions) = self.ddl.get(&(schema.to_owned(), table.to_owned())) else {
            return 0;
        };
        // At the same timestamp, the original consumer flushes DML before DDL.
        let index = versions.partition_point(|&known| known < commit_ts);
        index
            .checked_sub(1)
            .map(|index| versions[index])
            .unwrap_or(0)
    }

    pub(super) fn get_or_try_insert_with<E>(
        &mut self,
        schema: &str,
        table: &str,
        commit_ts: u64,
        create: impl FnOnce() -> Result<T, E>,
    ) -> Result<Arc<T>, E> {
        let version = self.ddl_before(schema, table, commit_ts);
        let key = ((schema.to_owned(), table.to_owned()), version);
        if let Some(cached) = self.schemas.get(&key) {
            return Ok(Arc::clone(cached));
        }
        let created = Arc::new(create()?);
        self.schemas.insert(key, Arc::clone(&created));
        Ok(created)
    }
}

#[cfg(test)]
#[path = "cache/original_contract_tests.rs"]
mod original_contract_tests;
