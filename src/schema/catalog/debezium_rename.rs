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
        let updated = sql_catalog.as_deref_mut().and_then(|catalog| {
            catalog
                .views
                .iter_mut()
                .find(|v| v["binlog"]["TableInfo"]["id"] == info["id"])
        });
        if !engine.ddl(db, name, job)? {
            selected.push(view);
            if let Some(object) = updated.and_then(Value::as_object_mut) {
                object.remove("ticdc_rs_ignored_rename");
            }
        } else if let Some(updated) = updated {
            let (db, name) = delivered_view_name(view)?;
            updated["ticdc_rs_ignored_rename"] = json!({"schema_name":db,"table_name":name});
            updated["ticdc_rs_ignored_delivery"] = json!(true);
        }
    }
    Ok(selected)
}

/// SQL moves each object once. A source cycle may mention the same view ID
/// several times, and a filtered earlier rename can leave it under another name.
pub(super) fn sql_views(
    job: &Value,
    views: &[&Value],
    route: &crate::table_route::Spec,
) -> Result<Vec<(Table, Table)>> {
    if views.is_empty() {
        return Ok(vec![]);
    }
    let router = route.compile()?;
    let events = prepare(job, &[], views, route)?;
    let mut seen = std::collections::HashSet::new();
    let mut moves = Vec::new();
    for view in views {
        let id = view["binlog"]["TableInfo"]["id"]
            .as_i64()
            .context("missing view ID")?;
        if !seen.insert(id) {
            continue;
        }
        let (db, name) = delivered_view_name(view)?;
        let mut old = Table::absent(db, name);
        router.project_table(&mut old)?;
        let new = events
            .iter()
            .rfind(|e| e.view.as_ref().is_some_and(|info| info["id"] == id))
            .context("missing view RENAME destination")?;
        if old.target_qualified() != new.table.target_qualified() {
            moves.push((old, new.table.clone()));
        }
    }
    Ok(moves)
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
mod tests {
    use super::*;

    fn catalog(job: &Value) -> Catalog {
        let mut catalog = Catalog {
            catalog_version: 1,
            table_route: Default::default(),
            filter: Spec {
                rules: vec!["*.*".into()],
                case_sensitive: true,
            },
            force_replicate: false,
            next_key: 1,
            tables: vec![],
            views: vec![],
        };
        for (i, info) in infos(job).iter().enumerate() {
            if catalog
                .tables
                .iter()
                .any(|table| table.schema["id"] == info["id"])
            {
                continue;
            }
            let old = &job["involving_schema_info"][2 * i];
            catalog
                .add(
                    &Table::from_value(
                        info,
                        old["database"].as_str().unwrap(),
                        old["table"].as_str().unwrap(),
                    )
                    .unwrap(),
                )
                .unwrap();
        }
        catalog
    }

    #[test]
    fn real_source_order_and_each_schema_match_native_rename_events_without_cached_metadata() {
        let fixture: Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/debezium-rename-native.json"
        ))
        .unwrap();
        let mut checked = 0;
        for case in fixture["cases"].as_array().unwrap() {
            let job = &case["job"];
            let mut catalog = catalog(job);
            let filter = catalog.filter.compile().unwrap();
            let changes = plan_source(&mut catalog, &filter, job, 470232271403876354).unwrap();
            let changes = changes.iter().collect::<Vec<_>>();
            let events = prepare(job, &changes, &[], &catalog.table_route).unwrap();
            let messages = case["messages"].as_array().unwrap();
            assert_eq!(events.len(), messages.len());
            let config = crate::debezium::Config {
                extension: case["extension"].as_bool().unwrap(),
                disable_schema: case["disable_schema"].as_bool().unwrap(),
                cluster_id: "cluster.alpha".into(),
                ..Default::default()
            };
            for (event, native) in events.iter().zip(messages) {
                let raw: Value = serde_json::from_str(&event.table.fingerprint).unwrap();
                let packet = crate::debezium::ddl(
                    &event.table.db,
                    &event.table.name,
                    470232271403876354,
                    14,
                    &event.query,
                    Some(&raw),
                    Some((&event.previous.0, &event.previous.1)),
                    &config,
                    0,
                )
                .unwrap()
                .unwrap();
                assert_eq!(
                    serde_json::from_slice::<Value>(&packet.key).unwrap(),
                    native["expected_key"]
                );
                assert_eq!(
                    serde_json::from_slice::<Value>(&packet.value).unwrap(),
                    native["expected_value"],
                    "{} {}",
                    case["label"],
                    event.query
                );
                checked += 1;
            }
        }
        assert_eq!(checked, 24);
    }

    #[test]
    fn selected_cyclic_table_keeps_both_steps_and_routes_each_name_once() {
        let fixture: Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/catalog-rename-cycle.json"
        ))
        .unwrap();
        let job = &fixture["job"];
        let mut catalog = catalog(job);
        let selected_id = catalog.tables[0].schema["id"].as_i64().unwrap();
        catalog.table_route = serde_json::from_value(
            json!({"rules":[{"matcher":["*.*"],"target-schema":"{schema}_dst"}]}),
        )
        .unwrap();
        catalog.route_tables().unwrap();
        let filter = catalog.filter.compile().unwrap();
        let changes = plan(&mut catalog, &filter, job, 100).unwrap();
        let changes = changes
            .iter()
            .filter(|change| change.ddl.table.id == selected_id)
            .collect::<Vec<_>>();
        let events = prepare(job, &changes, &[], &catalog.table_route).unwrap();
        assert_eq!(events.len(), 2);
        assert_eq!(events[0].previous, ("catcycleprobe".into(), "a".into()));
        assert!(events[0].query.ends_with("TO `catcycleprobe_dst`.`tmp`;"));
        assert_eq!(events[0].table.name, "b");
        assert_eq!(events[1].previous, ("catcycleprobe".into(), "tmp".into()));
        assert_eq!(events[1].table.name, "b");
        assert_eq!(events[0].table.id, events[1].table.id);
        for event in events {
            assert_eq!(event.table.db, "catcycleprobe");
            assert_eq!(event.table.target_db(), "catcycleprobe_dst");
            assert!(!event.query.contains("_dst_dst"));
            assert!(!event.query.contains("_ticdc_rs_rename_"));
        }
    }

    #[test]
    fn native_open_and_simple_rename_messages_keep_source_queries_and_schema_headers() {
        use base64::{engine::general_purpose::STANDARD, Engine};
        let fixture: Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/mq-identity-native.json"
        ))
        .unwrap();
        let cases = fixture["ddls"].as_array().unwrap();
        assert_eq!(cases.len(), 6);
        let mut checked = 0;
        for case in cases {
            let job = &case["job"];
            let mut catalog = catalog(job);
            let filter = catalog.filter.compile().unwrap();
            let changes = plan_source(&mut catalog, &filter, job, 470232271403876354).unwrap();
            let changes = changes.iter().collect::<Vec<_>>();
            let events = prepare(job, &changes, &[], &catalog.table_route).unwrap();
            let messages = case["messages"].as_array().unwrap();
            assert_eq!(events.len(), messages.len());
            for (event, expected) in events.iter().zip(messages) {
                if case["protocol"] == "simple" {
                    let packet = crate::simple::ddl(
                        14,
                        &event.query,
                        470232271403876354,
                        Some(&event.table),
                        None,
                        &Default::default(),
                        1_000_000,
                        0,
                    )
                    .unwrap();
                    assert_eq!(
                        serde_json::from_slice::<Value>(&packet.value).unwrap(),
                        expected["expected"],
                        "{} {}",
                        case["label"],
                        event.query
                    );
                } else {
                    let packet = crate::open::control(
                        crate::open::Frame::ddl(
                            &event.table.db,
                            &event.table.name,
                            470232271403876354,
                            14,
                            &event.query,
                        )
                        .unwrap(),
                        crate::large_message::Compression::None,
                    )
                    .unwrap();
                    assert_eq!(
                        packet.key,
                        STANDARD.decode(expected["key"].as_str().unwrap()).unwrap()
                    );
                    assert_eq!(
                        packet.value,
                        STANDARD
                            .decode(expected["value"].as_str().unwrap())
                            .unwrap()
                    );
                }
                checked += 1;
            }
        }
        assert_eq!(checked, 12);
    }
}
