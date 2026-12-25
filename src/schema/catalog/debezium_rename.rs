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
            let events = prepare(job, &changes, &catalog.table_route).unwrap();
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
        let events = prepare(job, &changes, &catalog.table_route).unwrap();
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
            let events = prepare(job, &changes, &catalog.table_route).unwrap();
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
