//! Logical schema events retain source order and metadata for repeated IDs.
use super::*;

pub(super) struct Rename {
    pub previous: (String, String),
    pub table: Table,
    pub query: String,
    // A view carries DDL metadata but never owns a physical table or range.
    pub view: Option<Value>,
}

pub(super) fn delivered_view_name(view: &Value) -> Result<(&str, &str)> {
    let original = &view["ticdc_rs_ignored_rename"];
    crate::view_ddl::name(if original.is_null() { view } else { original })
}

// Select by the original source name. A filtered rename still advances the
// source view catalog. For SQL, remember which object the feed actually owns.
pub(super) fn selected_views<'a>(
    before: &'a Catalog,
    job: &Value,
    engine: &crate::event_filter::Engine,
    mut sql_catalog: Option<&mut Catalog>,
) -> Result<Vec<&'a Value>> {
    if !matches!(job["type"].as_u64(), Some(14 | 47)) {
        return Ok(vec![]);
    }
    let mut selected = Vec::new();
    for info in infos(job)
        .into_iter()
        .filter(|info| !info["view"].is_null())
    {
        let Some(view) = before
            .views
            .iter()
            .find(|v| v["binlog"]["TableInfo"]["id"] == info["id"])
        else {
            continue;
        };
        let (db, name) = crate::view_ddl::name(view)?;
        if !engine.ddl(db, name, job)? {
            selected.push(view);
        } else if let Some(updated) = sql_catalog.as_deref_mut().and_then(|catalog| {
            catalog
                .views
                .iter_mut()
                .find(|v| v["binlog"]["TableInfo"]["id"] == info["id"])
        }) {
            let (db, name) = delivered_view_name(view)?;
            updated["ticdc_rs_ignored_rename"] = json!({"schema_name":db,"table_name":name});
            updated["ticdc_rs_ignored_delivery"] = json!(true);
        }
    }
    Ok(selected)
}

pub(super) fn prepare(
    job: &Value,
    changes: &[&Change],
    views: &[&Value],
    route: &crate::table_route::Spec,
) -> Result<Vec<Rename>> {
    let router = route.compile()?;
    let mut events = Vec::new();
    for (i, info) in infos(job).into_iter().enumerate() {
        let change = changes
            .iter()
            .find(|change| info["id"].as_i64() == Some(change.ddl.table.id));
        let view = views
            .iter()
            .find(|v| v["binlog"]["TableInfo"]["id"] == info["id"]);
        if change.is_none() && view.is_none() {
            continue;
        }
        let (old_db, old_name, db, name) = if job["type"] == 47 {
            let old = &job["involving_schema_info"][2 * i];
            let new = &job["involving_schema_info"][2 * i + 1];
            (
                old["database"].as_str().context("RENAME old database")?,
                old["table"].as_str().context("RENAME old table")?,
                new["database"].as_str().context("RENAME new database")?,
                new["table"].as_str().context("RENAME new table")?,
            )
        } else if let Some(view) = view {
            let (db, name) = crate::view_ddl::name(view)?;
            (
                db,
                name,
                job["schema_name"].as_str().context("RENAME database")?,
                info["name"]["O"].as_str().context("RENAME view name")?,
            )
        } else {
            let ddl = &change.context("RENAME table change")?.ddl;
            // Source identity continues to select topics and cache entries.
            let mut table = Table::from_value_mode(
                info,
                &ddl.table.db,
                &ddl.table.name,
                ddl.table.force_replicate,
            )?;
            router.project_table(&mut table)?;
            events.push(Rename {
                previous: ddl.renamed_from.clone().context("RENAME old name")?,
                query: ddl.query.clone(),
                table,
                view: None,
            });
            continue;
        };
        let old = router.route(old_db, old_name)?;
        let new = router.route(db, name)?;
        // TiDB can reuse the final metadata for earlier occurrences of the
        // same ID in a cycle, even when the SQL destination is temporary.
        let mut table = if let Some(change) = change {
            Table::from_value_mode(
                info,
                db,
                info["name"]["O"].as_str().context("RENAME metadata name")?,
                change.ddl.table.force_replicate,
            )?
        } else {
            Table::absent(db, name)
        };
        router.project_table(&mut table)?;
        events.push(Rename {
            query: format!(
                "RENAME TABLE {}.{} TO {}.{};",
                quote(&old.schema),
                quote(&old.table),
                quote(&new.schema),
                quote(&new.table),
            ),
            previous: (old_db.into(), old_name.into()),
            table,
            view: view.map(|_| info.clone()),
        });
    }
    Ok(events)
}

#[cfg(test)]
#[path = "debezium_rename/tests.rs"]
mod tests;
