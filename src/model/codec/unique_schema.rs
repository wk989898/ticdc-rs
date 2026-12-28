//! Unique and primary index column names shared by clones with the same fingerprint.
use super::*;
use std::collections::HashSet;

#[derive(Clone)]
pub(super) struct UniqueColumns {
    direct: HashSet<String>,
    inputs: HashSet<String>,
}

fn unique_columns(fingerprint: &str) -> Result<UniqueColumns> {
    let schema: Value = serde_json::from_str(fingerprint)?;
    let mut direct = HashSet::new();
    let mut inputs = HashSet::new();
    for index in schema["index_info"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|index| index["is_unique"] == true || index["is_primary"] == true)
    {
        // A predicate change can release a partial unique key without
        // changing any of its indexed values.
        for (part, names) in [("idx_cols", &mut direct), ("affect_column", &mut inputs)] {
            for key in index[part].as_array().into_iter().flatten() {
                if let Some(name) = key["name"]["O"].as_str().or_else(|| {
                    let offset = usize::try_from(key["offset"].as_u64()?).ok()?;
                    schema["cols"][offset]["name"]["O"].as_str()
                }) {
                    names.insert(name.to_lowercase());
                }
            }
        }
    }
    // Virtual keys have no datum in the row image. Resolve their inputs
    // transitively using the full schema, including hidden expression columns.
    let virtuals: HashMap<_, _> = schema["cols"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|col| col["generated_stored"] != true)
        .filter_map(|col| {
            let deps = col["dependences"].as_object().filter(|d| !d.is_empty())?;
            Some((col["name"]["O"].as_str()?.to_lowercase(), deps))
        })
        .collect();
    if !virtuals.is_empty() {
        let mut pending: Vec<_> = direct.iter().chain(&inputs).cloned().collect();
        while let Some(name) = pending.pop() {
            if let Some(deps) = virtuals.get(&name) {
                for dep in deps.keys().map(|k| k.to_lowercase()) {
                    if inputs.insert(dep.clone()) {
                        pending.push(dep);
                    }
                }
            }
        }
    }
    Ok(UniqueColumns { direct, inputs })
}

impl Column {
    pub(super) fn in_unique_index(&self, indexed: &UniqueColumns, include_inputs: bool) -> bool {
        let contains = |name: &str| {
            indexed.direct.contains(name) || include_inputs && indexed.inputs.contains(name)
        };
        self.flag & 4 != 0
            || (include_inputs && self.flag & 2 != 0)
            || contains(&self.name)
            || self
                .name
                .bytes()
                .any(|b| b.is_ascii_uppercase() || !b.is_ascii())
                && contains(&self.name.to_lowercase())
    }
}

pub(super) struct Parsed {
    fingerprint: String,
    columns: UniqueColumns,
}

impl Table {
    pub(super) fn unique_index_columns(&self) -> Result<Cow<'_, UniqueColumns>> {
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
