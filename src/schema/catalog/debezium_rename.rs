//! Logical schema events retain source order and metadata for repeated IDs.
use super::*;

pub(super) struct Rename {
    pub previous: (String, String),
    pub table: Table,
    pub query: String,
}

pub(super) fn prepare(
    job: &Value,
    changes: &[&Change],
    route: &crate::table_route::Spec,
) -> Result<Vec<Rename>> {
    let router = route.compile()?;
    infos(job)
        .into_iter()
        .enumerate()
        .filter_map(|(i, info)| {
            let change = changes
                .iter()
                .find(|change| info["id"].as_i64() == Some(change.ddl.table.id))?;
            Some((|| {
                let (old_db, old_name, db, name) = if job["type"] == 47 {
                    let old = &job["involving_schema_info"][2 * i];
                    let new = &job["involving_schema_info"][2 * i + 1];
                    (
                        old["database"].as_str().context("RENAME old database")?,
                        old["table"].as_str().context("RENAME old table")?,
                        new["database"].as_str().context("RENAME new database")?,
                        new["table"].as_str().context("RENAME new table")?,
                    )
                } else {
                    // Source identity continues to select topics and cache entries.
                    let old = change
                        .ddl
                        .renamed_from
                        .as_ref()
                        .context("RENAME old name")?;
                    let table = &change.ddl.table;
                    let mut projected = Table::from_value_mode(
                        info,
                        &table.db,
                        &table.name,
                        table.force_replicate,
                    )?;
                    router.project_table(&mut projected)?;
                    return Ok(Rename {
                        previous: old.clone(),
                        query: change.ddl.query.clone(),
                        table: projected,
                    });
                };
                let old = router.route(old_db, old_name)?;
                let new = router.route(db, name)?;
                // TiDB can reuse the final metadata for earlier occurrences
                // of the same ID in a cycle. Native GetEvents keeps that
                // metadata name even when the SQL destination is temporary.
                let mut table = Table::from_value_mode(
                    info,
                    db,
                    info["name"]["O"].as_str().context("RENAME metadata name")?,
                    change.ddl.table.force_replicate,
                )?;
                router.project_table(&mut table)?;
                Ok(Rename {
                    query: format!(
                        "RENAME TABLE {}.{} TO {}.{};",
                        quote(&old.schema),
                        quote(&old.table),
                        quote(&new.schema),
                        quote(&new.table),
                    ),
                    previous: (old_db.into(), old_name.into()),
                    table,
                })
            })())
        })
        .collect()
}

#[cfg(test)]
#[path = "debezium_rename/tests.rs"]
mod tests;
