//! Native eligibility filtering precedes decoder and DDL construction for
//! objects without a replicated baseline. Only key-changing DDL may
//! transition a table into or out of the replicated set.
use super::{Catalog, Result, Table, Value};

pub(super) fn ineligible(force_replicate: bool, info: &Value) -> bool {
    !force_replicate
        && info["id"].as_i64().is_some_and(|id| id > 0)
        && info["cols"].is_array()
        && info["view"].is_null()
        && info["sequence"].is_null()
        && !crate::preflight::eligible(info)
}

pub(super) fn baseline(
    info: &Value,
    db: &str,
    name: &str,
    force_replicate: bool,
) -> Result<Option<Table>> {
    if ineligible(force_replicate, info) {
        return Ok(None);
    }
    Table::from_value_mode(info, db, name, force_replicate).map(Some)
}

pub(super) fn untracked(catalog: &Catalog, info: &Value) -> bool {
    ineligible(catalog.force_replicate, info)
        && !catalog
            .tables
            .iter()
            .any(|member| member.schema["id"] == info["id"])
}

#[cfg(test)]
#[path = "eligibility/tests.rs"]
mod tests;
