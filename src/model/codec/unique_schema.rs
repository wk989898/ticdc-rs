//! Unique and primary index column names shared by clones with the same fingerprint.
use super::*;
use std::collections::HashSet;

#[derive(Clone)]
pub(super) struct Keys {
    pub direct: HashSet<String>,
    pub protected: HashSet<u64>,
}

fn unique_columns(fingerprint: &str) -> Result<Keys> {
    let schema: Value = serde_json::from_str(fingerprint)?;
    let unique = schema["index_info"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|index| index["is_unique"] == true || index["is_primary"] == true);
    let direct = unique
        .clone()
        .flat_map(|index| index["idx_cols"].as_array().into_iter().flatten())
        .filter_map(|key| key["name"]["O"].as_str())
        .map(str::to_ascii_lowercase)
        .collect();

    // Filter dependencies include hidden expression inputs and predicates.
    // They do not by themselves justify splitting an UPDATE into two events.
    let columns = schema["cols"]
        .as_array()
        .map(Vec::as_slice)
        .unwrap_or_default();
    let by_name: HashMap<_, _> = columns
        .iter()
        .filter_map(|c| Some((c["name"]["O"].as_str()?.to_lowercase(), c)))
        .collect();
    let mut pending = Vec::new();
    for index in unique {
        for part in ["idx_cols", "affect_column"] {
            for key in index[part].as_array().into_iter().flatten() {
                if let Some(name) = key["name"]["O"].as_str() {
                    pending.push(name);
                } else if let Some(col) =
                    key["offset"].as_u64().and_then(|i| columns.get(i as usize))
                {
                    if let Some(name) = col["name"]["O"].as_str() {
                        pending.push(name);
                    }
                }
            }
        }
    }
    let mut protected = HashSet::new();
    while let Some(name) = pending.pop() {
        let Some(col) = by_name.get(&name.to_lowercase()) else {
            continue;
        };
        let Some(id) = col["id"].as_u64() else {
            continue;
        };
        if protected.insert(id)
            && col["generated_stored"] != true
            && col["generated_expr_string"]
                .as_str()
                .is_some_and(|s| !s.is_empty())
        {
            if let Some(deps) = col["dependences"].as_object() {
                pending.extend(deps.keys().map(String::as_str));
            }
        }
    }
    Ok(Keys { direct, protected })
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
    columns: Keys,
}

impl Table {
    pub(super) fn unique_index_columns(&self) -> Result<Cow<'_, Keys>> {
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
