//! Schema primary keys follow MySQL first-UNIQUE semantics, independently of row handles.
use serde_json::Value;

pub(crate) fn schema_primary_keys(raw: &Value) -> Vec<Value> {
    if raw["pk_is_handle"] == true {
        return raw["cols"]
            .as_array()
            .into_iter()
            .flatten()
            .find(|col| col["type"]["Flag"].as_u64().unwrap_or(0) & 2 != 0)
            .map(|col| vec![col["name"]["O"].clone()])
            .unwrap_or_default();
    }
    let indexes = raw["index_info"].as_array().into_iter().flatten();
    // Native schema events use the first eligible UNIQUE index as an
    // implicit primary key, even when row routing chooses another handle.
    let primary = indexes
        .clone()
        .find(|index| index["is_primary"] == true)
        .or_else(|| {
            indexes.clone().find(|index| {
                index["is_unique"] == true
                    && index["idx_cols"].as_array().is_some_and(|cols| {
                        !cols.is_empty()
                            && cols.iter().all(|key| {
                                raw["cols"]
                                    .as_array()
                                    .into_iter()
                                    .flatten()
                                    .find(|col| {
                                        col["state"] == 5 && col["name"]["L"] == key["name"]["L"]
                                    })
                                    .is_some_and(|col| {
                                        col["hidden"] != true
                                            && col["type"]["Flag"].as_u64().unwrap_or(0) & 1 != 0
                                    })
                            })
                    })
            })
        });
    primary
        .and_then(|index| index["idx_cols"].as_array())
        .into_iter()
        .flatten()
        .map(|col| col["name"]["O"].clone())
        .collect()
}

#[cfg(test)]
#[path = "identity/tests.rs"]
mod tests;
