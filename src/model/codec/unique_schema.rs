//! Unique and primary index column names shared by clones with the same fingerprint.
use super::*;
use std::collections::HashSet;

fn unique_columns(fingerprint: &str) -> Result<HashSet<String>> {
    let schema: Value = serde_json::from_str(fingerprint)?;
    Ok(schema["index_info"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|index| index["is_unique"] == true || index["is_primary"] == true)
        .flat_map(|index| index["idx_cols"].as_array().into_iter().flatten())
        .filter_map(|key| key["name"]["O"].as_str())
        .map(str::to_ascii_lowercase)
        .collect())
}

impl Column {
    pub(super) fn in_unique_index(&self, indexed: &HashSet<String>) -> bool {
        self.flag & 4 != 0
            || indexed.contains(&self.name)
            || self.name.bytes().any(|b| b.is_ascii_uppercase())
                && indexed.contains(&self.name.to_ascii_lowercase())
    }
}

pub(super) struct Parsed {
    fingerprint: String,
    columns: HashSet<String>,
}

impl Table {
    pub(super) fn unique_index_columns(&self) -> Result<Cow<'_, HashSet<String>>> {
        if let Some(parsed) = self.unique_schema.get() {
            return if parsed.fingerprint == self.fingerprint {
                Ok(Cow::Borrowed(&parsed.columns))
            } else {
                // Public metadata may change on a clone. A different schema
                // keeps the original parsing and error behavior, without
                // replacing another clone's immutable cached value.
                Ok(Cow::Owned(unique_columns(&self.fingerprint)?))
            };
        }
        let parsed = Parsed {
            fingerprint: self.fingerprint.clone(),
            columns: unique_columns(&self.fingerprint)?,
        };
        match self.unique_schema.set(parsed) {
            Ok(()) => Ok(Cow::Borrowed(&self.unique_schema.get().unwrap().columns)),
            // Another clone may have initialized a different fingerprint.
            Err(parsed) => Ok(Cow::Owned(parsed.columns)),
        }
    }
}
