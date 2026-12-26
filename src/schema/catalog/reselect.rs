//! Desired selection is persisted first; this registry transaction consumes it once.
use super::*;

impl Catalog {
    pub(super) fn needs_reselection(&self, spec: &Spec, config: &Config) -> Result<bool> {
        if self.filter != *spec || self.table_route != config.table_route {
            return Ok(true);
        }
        // A DML filter edit can change equality checks without changing
        // selection or routes. Removing it cannot restore missed rows.
        if !config.bdr_mode
            && config.event_filter.event_filters.is_empty()
            && config.event_filter.ignore_txn_start_ts.is_empty()
        {
            return Ok(false);
        }
        let filter = config.event_filter.compile()?;
        for member in &self.tables {
            if !member.filtered_data
                && (config.bdr_mode || filter.divergent(member.shared_table()?.as_ref()))
            {
                return Ok(true);
            }
        }
        Ok(false)
    }

    pub(super) fn reselected(
        &self,
        spec: &Spec,
        selected: Snapshot,
        config: &Config,
    ) -> Result<Self> {
        let mut after = self.clone();
        after.filter = spec.clone();
        after.table_route = config.table_route.clone();
        // Reprojection always starts with source identity. This also removes
        // saved targets when the new configuration removes the last rule.
        for member in &mut after.tables {
            let table = member.table()?;
            if let std::borrow::Cow::Owned(source) = table.source_table()? {
                member.set(&source)?;
            }
        }
        let mut ids = std::collections::HashSet::with_capacity(selected.tables.len());
        let mut tables = Vec::with_capacity(selected.tables.len());
        for schema in selected.tables {
            let table = Table::from_value(&schema, "", "")?;
            ensure!(
                ids.insert(table.id),
                "duplicate table in historical selection"
            );
            tables.push(table);
        }
        after
            .tables
            .retain(|m| m.schema["id"].as_i64().is_some_and(|id| ids.contains(&id)));
        let retained: std::collections::HashMap<_, _> = after
            .tables
            .iter()
            .enumerate()
            .map(|(index, m)| (m.schema["id"].as_i64().unwrap(), index))
            .collect();
        let filter = config.event_filter.compile()?;
        for table in tables {
            if let Some(&index) = retained.get(&table.id) {
                let member = &mut after.tables[index];
                let saved = member.table()?;
                ensure!(
                    saved.db == table.db
                        && saved.name == table.name
                        && saved.physical == table.physical,
                    "historical selection differs from the retained physical table"
                );
                if !member.filtered_data && (config.bdr_mode || filter.divergent(&table)) {
                    member.filtered_data = true;
                    member.parsed = Arc::default();
                }
                continue;
            }
            after.add_selected(&table, config, &filter)?;
        }
        after.views = selected.views;
        for view in &mut after.views {
            let name = crate::view_ddl::name(view)?;
            if let Some(saved) = self
                .views
                .iter()
                .find(|v| crate::view_ddl::name(v).ok() == Some(name))
            {
                *view = saved.clone();
            }
        }
        after.route_tables()?;
        Ok(after)
    }
}

pub(super) async fn apply(
    down: &mut MySqlConnection,
    feed: &str,
    ts: u64,
    before: &Catalog,
    after: &Catalog,
    sql_target: bool,
) -> Result<()> {
    let mut tx = crate::sql_sink::begin_metadata(down).await?;
    lock(&mut tx, feed, ts).await?;
    let saved: String =
        sqlx::query_scalar("SELECT schema_json FROM tidb_cdc.checkpoints WHERE feed=?")
            .bind(feed)
            .fetch_one(&mut *tx)
            .await?;
    let saved: Value = serde_json::from_str(&saved)?;
    let next = serde_json::to_value(after)?;
    if saved == next {
        tx.commit().await?;
        return Ok(());
    }
    ensure!(
        saved == serde_json::to_value(before)?,
        "selection catalog changed concurrently"
    );
    let pending: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM tidb_cdc.pending_ddl WHERE feed=?")
        .bind(feed)
        .fetch_one(&mut *tx)
        .await?;
    ensure!(
        pending == 0,
        "selection update has an unfinished DDL intent"
    );
    let ahead: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM (SELECT ts FROM tidb_cdc.dml_commits WHERE feed=? AND ts>? \
         UNION ALL SELECT ts FROM tidb_cdc.span_checkpoints WHERE feed=? AND ts>?) acknowledged",
    )
    .bind(feed)
    .bind(ts)
    .bind(feed)
    .bind(ts)
    .fetch_one(&mut *tx)
    .await?;
    ensure!(
        ahead == 0,
        "selection update must first drain acknowledged SQL progress"
    );
    for member in &before.tables {
        if after.tables.iter().any(|m| m.key == member.key) {
            continue;
        }
        let key = child(feed, member.key);
        for table in [
            "dml_commits",
            "pending_syncpoints",
            "span_checkpoints",
            "pending_ddl",
            "exchange_intents",
            "schema_history",
            "snapshots",
            "checkpoints",
        ] {
            sqlx::query(&format!("DELETE FROM tidb_cdc.{table} WHERE feed=?"))
                .bind(&key)
                .execute(&mut *tx)
                .await?;
        }
        sqlx::query("DELETE FROM tidb_cdc.span_checkpoints WHERE feed=? AND table_id=?")
            .bind(feed)
            .bind(member.table()?.id)
            .execute(&mut *tx)
            .await?;
    }
    for member in &after.tables {
        if let Some(previous) = before.tables.iter().find(|m| m.key == member.key) {
            if previous.schema != member.schema {
                let key = child(feed, member.key);
                let actual: u64 = sqlx::query_scalar(
                    "SELECT ts FROM tidb_cdc.checkpoints WHERE feed=? FOR UPDATE",
                )
                .bind(&key)
                .fetch_one(&mut *tx)
                .await?;
                ensure!(actual <= ts, "route update has uncommitted child progress");
                sqlx::query("UPDATE tidb_cdc.checkpoints SET schema_json=? WHERE feed=?")
                    .bind(member.schema.to_string())
                    .bind(&key)
                    .execute(&mut *tx)
                    .await?;
                sqlx::query("INSERT INTO tidb_cdc.schema_history VALUES(?,?,?) ON DUPLICATE KEY UPDATE schema_json=VALUES(schema_json)")
                    .bind(&key).bind(ts).bind(member.schema.to_string()).execute(&mut *tx).await?;
                if sql_target {
                    let table = member.table()?;
                    worker::track_table(&mut tx, feed, table.target_db(), table.target_name())
                        .await?;
                }
            }
            continue;
        }
        let table = member.table()?;
        if sql_target {
            worker::track_table(&mut tx, feed, table.target_db(), table.target_name()).await?;
        }
        insert_member(&mut tx, feed, member, ts, true).await?;
    }
    if sql_target {
        for view in &after.views {
            let (db, name) = crate::view_ddl::name(view)?;
            let target = after.table_route.compile()?.route(db, name)?;
            worker::track_table(&mut tx, feed, &target.schema, &target.table).await?;
        }
    }
    let schema = serde_json::to_string(after)?;
    sqlx::query("UPDATE tidb_cdc.checkpoints SET schema_json=? WHERE feed=?")
        .bind(&schema)
        .bind(feed)
        .execute(&mut *tx)
        .await?;
    sqlx::query("INSERT INTO tidb_cdc.schema_history VALUES(?,?,?) ON DUPLICATE KEY UPDATE schema_json=VALUES(schema_json)")
        .bind(feed).bind(ts).bind(&schema).execute(&mut *tx).await?;
    tx.commit().await?;
    log::info!(
        "selection catalog committed feed={feed} checkpoint={ts} tables={}",
        after.tables.len()
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn table(id: i64, name: &str) -> Table {
        let fixture: Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/sql-batch-native.json"
        ))
        .unwrap();
        let mut schema = fixture["tables"]["pk"].clone();
        schema["id"] = json!(id);
        Table::from_value(&schema, "selection_test", name).unwrap()
    }
    fn fixture() -> Catalog {
        let mut catalog = Catalog {
            catalog_version: 1,
            filter: Spec {
                rules: vec!["selection_test.*".into()],
                case_sensitive: true,
            },
            table_route: Default::default(),
            force_replicate: false,
            next_key: 1,
            tables: vec![],
            views: vec![],
        };
        catalog.add(&table(101, "a")).unwrap();
        catalog.add(&table(102, "b")).unwrap();
        catalog
    }
    fn selected(tables: &[Table], views: Vec<Value>) -> Snapshot {
        Snapshot {
            tables: tables
                .iter()
                .map(|t| serde_json::from_str(&t.fingerprint).unwrap())
                .collect(),
            databases: vec![],
            views,
        }
    }
    #[test]
    fn resume_and_reselection_filter_source_names_before_routing() -> Result<()> {
        let mut config = Config::from_env()?;
        config.table_route = serde_json::from_value(json!({"rules":[{
            "matcher":["selection_test.*"], "target-schema":"{schema}_dst", "target-table":"{table}_copy"
        }]}))?;
        config.event_filter = serde_json::from_value(json!({"event_filters":[{
            "matcher":["selection_test.a"], "ignore_event":["insert"]
        }]}))?;
        let spec = fixture().filter;
        let sources = [table(101, "a"), table(102, "b")];
        for bdr in [false, true] {
            config.bdr_mode = bdr;
            let expected =
                Catalog::baseline(&config, &spec, selected(&sources, vec![]).tables, vec![])?;
            let bytes = crate::resume::encode_snapshot(
                "reset",
                123,
                selected(&sources, vec![]),
                Some(&spec),
                &config,
            )?;
            let (_, _, resumed): (String, u64, Catalog) =
                serde_json::from_reader(zstd::stream::Decoder::new(bytes.as_slice())?)?;
            let empty = Catalog::baseline(&config, &spec, vec![], vec![])?;
            let expanded = empty.reselected(&spec, selected(&sources, vec![]), &config)?;
            let retained = fixture().reselected(&spec, selected(&sources, vec![]), &config)?;
            for state in [&resumed, &expanded, &retained] {
                assert_eq!(
                    serde_json::to_value(state)?,
                    serde_json::to_value(&expected)?
                );
                assert!(state.tables[0].filtered_data);
                assert_eq!(state.tables[1].filtered_data, bdr);
                assert_eq!(state.tables[0].table()?.target_db(), "selection_test_dst");
                assert_eq!(state.tables[1].table()?.target_name(), "b_copy");
            }
        }
        Ok(())
    }

    #[test]
    fn filter_only_update_preserves_historical_divergence_and_table_keys() -> Result<()> {
        let before = fixture();
        let mut config = Config::from_env()?;
        config.event_filter = serde_json::from_value(json!({"event_filters":[{
            "matcher":["selection_test.a"], "ignore_event":["delete"]
        }]}))?;
        assert!(before.needs_reselection(&before.filter, &config)?);
        let tables = before.tables()?;
        let after = before.reselected(&before.filter, selected(&tables, vec![]), &config)?;
        assert!(!after.needs_reselection(&before.filter, &config)?);
        assert!(after.tables[0].table()?.filtered_data);
        assert!(!after.tables[1].table()?.filtered_data);
        config.event_filter = Default::default();
        assert!(!after.needs_reselection(&before.filter, &config)?);
        let cleared = after.reselected(&before.filter, selected(&tables, vec![]), &config)?;
        assert!(cleared.tables[0].filtered_data);
        assert_eq!(cleared.tables[0].key, before.tables[0].key);
        config.bdr_mode = true;
        assert!(cleared.needs_reselection(&before.filter, &config)?);
        assert!(before
            .reselected(
                &before.filter,
                selected(&[table(101, "a"), table(101, "a")], vec![]),
                &config
            )
            .is_err());
        Ok(())
    }

    #[test]
    fn replacement_keeps_retained_members_and_never_reuses_a_removed_identity() {
        let mut before = fixture();
        before.tables[0].filtered_data = true;
        before.tables[0].deferred_validation = true;
        before.views.push(json!({"schema_name":"selection_test","table_name":"v","ticdc_rs_ignored_delivery":true}));
        let narrow = Spec {
            rules: vec!["selection_test.a".into()],
            case_sensitive: true,
        };
        let config = Config::from_env().unwrap();
        let after = before
            .reselected(
                &narrow,
                selected(
                    &[table(101, "a")],
                    vec![json!({"schema_name":"selection_test","table_name":"v"})],
                ),
                &config,
            )
            .unwrap();
        assert_eq!(after.tables.len(), 1);
        assert_eq!(
            serde_json::to_value(&after.tables[0]).unwrap(),
            serde_json::to_value(&before.tables[0]).unwrap()
        );
        assert_eq!(after.views, before.views);
        assert_eq!(after.next_key, 3);
        let widened = after
            .reselected(
                &before.filter,
                selected(&[table(101, "a"), table(102, "b"), table(103, "c")], vec![]),
                &config,
            )
            .unwrap();
        assert_eq!(
            widened.tables.iter().map(|m| m.key).collect::<Vec<_>>(),
            vec![1, 3, 4]
        );
        assert_eq!(widened.tables[1].table().unwrap().id, 102);
        assert_eq!(widened.tables[2].table().unwrap().id, 103);
        let empty = Spec {
            rules: vec!["*.*".into(), "!*.*".into()],
            case_sensitive: true,
        };
        let removed = widened
            .reselected(&empty, selected(&[], vec![]), &config)
            .unwrap();
        assert!(removed.tables.is_empty() && removed.views.is_empty());
        assert_eq!(removed.next_key, 5);
    }
    #[test]
    fn route_replacement_reprojects_source_and_removal_restores_retained_members() {
        let mut before = fixture();
        before.tables[0].filtered_data = true;
        before.tables[0].deferred_validation = true;
        let table = before.tables[0].table().unwrap();
        before.tables[0].set(&table).unwrap();
        let original = serde_json::to_value(&before).unwrap();
        let sources = before.tables().unwrap();
        let mut config = Config::from_env().unwrap();
        config.table_route = serde_json::from_value(json!({"rules":[{
            "matcher":["selection_test.*"], "target-schema":"{schema}_dst", "target-table":"{table}_copy"
        }]})).unwrap();
        let first = before
            .reselected(&before.filter, selected(&sources, vec![]), &config)
            .unwrap();
        config.table_route.rules[0].target_schema = "{schema}_next".into();
        let next = first
            .reselected(&before.filter, selected(&sources, vec![]), &config)
            .unwrap();
        for catalog in [&first, &next] {
            assert_eq!(catalog.next_key, before.next_key);
            for (saved, member) in before.tables.iter().zip(&catalog.tables) {
                assert_eq!(saved.key, member.key);
                assert_eq!(saved.filtered_data, member.filtered_data);
                assert_eq!(saved.deferred_validation, member.deferred_validation);
                let table = member.table().unwrap();
                assert_eq!(table.db, "selection_test");
                assert_eq!(
                    serde_json::from_str::<Value>(&table.source_table().unwrap().fingerprint)
                        .unwrap(),
                    serde_json::from_str::<Value>(&saved.table().unwrap().fingerprint).unwrap()
                );
                assert!(table.target_name().ends_with("_copy"));
            }
        }
        assert_eq!(
            next.tables[0].table().unwrap().target_db(),
            "selection_test_next"
        );
        config.table_route.rules[0].target_table = "collision".into();
        assert!(next
            .reselected(&before.filter, selected(&sources, vec![]), &config)
            .is_err());
        config.table_route = Default::default();
        let removed = next
            .reselected(&before.filter, selected(&sources, vec![]), &config)
            .unwrap();
        assert_eq!(serde_json::to_value(removed).unwrap(), original);
        assert_eq!(serde_json::to_value(before).unwrap(), original);
    }

    #[test]
    fn historical_identity_mismatch_is_rejected_without_changing_the_old_catalog() {
        let before = fixture();
        let original = serde_json::to_value(&before).unwrap();
        let error = before
            .reselected(
                &before.filter,
                selected(&[table(101, "renamed")], vec![]),
                &Config::from_env().unwrap(),
            )
            .err()
            .unwrap();
        assert!(error.to_string().contains("historical selection differs"));
        assert_eq!(serde_json::to_value(&before).unwrap(), original);
    }

    #[tokio::test]
    #[ignore = "requires a disposable SQL target via SELECTION_TEST_DOWNSTREAM"]
    async fn sql_selection_replacement_is_atomic_idempotent_and_preserves_retained_progress() {
        let target = std::env::var("SELECTION_TEST_DOWNSTREAM").unwrap();
        let mut down = crate::sql_sink::connect(&target).await.unwrap();
        let mut reader = crate::sql_sink::connect(&target).await.unwrap();
        let mut blocker = crate::sql_sink::connect(&target).await.unwrap();
        worker::metadata(&mut down).await.unwrap();
        down.execute("SET SESSION innodb_lock_wait_timeout=1")
            .await
            .unwrap();
        let feed = format!("selection-sql:{}%_", uuid::Uuid::new_v4());
        let before = fixture();
        let after = before
            .reselected(
                &Spec {
                    rules: vec!["selection_test.a".into(), "selection_test.c".into()],
                    case_sensitive: true,
                },
                selected(&[table(101, "a"), table(103, "c")], vec![]),
                &Config::from_env().unwrap(),
            )
            .unwrap();
        let schema = serde_json::to_string(&before).unwrap();
        sqlx::query("INSERT INTO tidb_cdc.checkpoints VALUES(?,100,?)")
            .bind(&feed)
            .bind(&schema)
            .execute(&mut down)
            .await
            .unwrap();
        for ts in [80u64, 100] {
            sqlx::query("INSERT INTO tidb_cdc.schema_history VALUES(?,?,?)")
                .bind(&feed)
                .bind(ts)
                .bind(&schema)
                .execute(&mut down)
                .await
                .unwrap();
        }
        for member in &before.tables {
            insert_member(&mut down, &feed, member, 100, true)
                .await
                .unwrap();
        }
        sqlx::query("UPDATE tidb_cdc.snapshots SET last_key='cursor',rows_copied=7 WHERE feed=?")
            .bind(child(&feed, 1))
            .execute(&mut down)
            .await
            .unwrap();
        let other = format!("{feed}/table/2x");
        sqlx::query("INSERT INTO tidb_cdc.checkpoints VALUES(?,999,'{}')")
            .bind(&other)
            .execute(&mut down)
            .await
            .unwrap();
        sqlx::query("INSERT INTO tidb_cdc.dml_commits VALUES(?,120,?,1)")
            .bind(&feed)
            .bind([0u8; 32].as_slice())
            .execute(&mut down)
            .await
            .unwrap();
        let error = apply(&mut down, &feed, 100, &before, &after, true)
            .await
            .unwrap_err();
        assert!(
            error
                .to_string()
                .contains("drain acknowledged SQL progress"),
            "{error:#}"
        );
        sqlx::query("DELETE FROM tidb_cdc.dml_commits WHERE feed=?")
            .bind(&feed)
            .execute(&mut down)
            .await
            .unwrap();
        let mut held = crate::sql_sink::begin_metadata(&mut blocker).await.unwrap();
        sqlx::query("SELECT ts FROM tidb_cdc.schema_history WHERE feed=? AND ts=100 FOR UPDATE")
            .bind(&feed)
            .fetch_one(&mut *held)
            .await
            .unwrap();
        let error = tokio::time::timeout(
            Duration::from_secs(10),
            apply(&mut down, &feed, 100, &before, &after, true),
        )
        .await
        .unwrap()
        .unwrap_err();
        assert_eq!(
            error
                .downcast_ref::<sqlx::Error>()
                .unwrap()
                .as_database_error()
                .unwrap()
                .downcast_ref::<sqlx::mysql::MySqlDatabaseError>()
                .number(),
            1205
        );
        down.execute("SELECT 1").await.unwrap();
        let saved: String =
            sqlx::query_scalar("SELECT schema_json FROM tidb_cdc.checkpoints WHERE feed=?")
                .bind(&feed)
                .fetch_one(&mut reader)
                .await
                .unwrap();
        assert_eq!(
            serde_json::from_str::<Value>(&saved).unwrap(),
            serde_json::to_value(&before).unwrap()
        );
        let keys:Vec<String>=sqlx::query_scalar("SELECT CAST(feed AS CHAR) FROM tidb_cdc.checkpoints WHERE LEFT(feed,?)=? ORDER BY feed")
            .bind(feed.len() as u64).bind(&feed).fetch_all(&mut reader).await.unwrap();
        assert!(keys.contains(&child(&feed, 2)) && !keys.contains(&child(&feed, 3)));
        held.rollback().await.unwrap();
        apply(&mut down, &feed, 100, &before, &after, true)
            .await
            .unwrap();
        apply(&mut down, &feed, 100, &before, &after, true)
            .await
            .unwrap();
        let (ts, saved) = load(&mut reader, &feed).await.unwrap();
        assert_eq!(ts, 100);
        assert_eq!(
            serde_json::to_value(saved).unwrap(),
            serde_json::to_value(&after).unwrap()
        );
        let retained: (u64, String, u64) =
            sqlx::query_as("SELECT ts,last_key,rows_copied FROM tidb_cdc.snapshots WHERE feed=?")
                .bind(child(&feed, 1))
                .fetch_one(&mut reader)
                .await
                .unwrap();
        assert_eq!(retained, (100, "cursor".into(), 7));
        let added: (u64, u64, u64) = sqlx::query_as(
            "SELECT ts,CAST(done AS UNSIGNED),rows_copied FROM tidb_cdc.snapshots WHERE feed=?",
        )
        .bind(child(&feed, 3))
        .fetch_one(&mut reader)
        .await
        .unwrap();
        assert_eq!(added, (100, 1, 0));
        let removed: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM tidb_cdc.checkpoints WHERE feed=?")
                .bind(child(&feed, 2))
                .fetch_one(&mut reader)
                .await
                .unwrap();
        assert_eq!(removed, 0);
        let other_ts: u64 = sqlx::query_scalar("SELECT ts FROM tidb_cdc.checkpoints WHERE feed=?")
            .bind(&other)
            .fetch_one(&mut reader)
            .await
            .unwrap();
        assert_eq!(other_ts, 999);
        let historical: String = sqlx::query_scalar(
            "SELECT schema_json FROM tidb_cdc.schema_history WHERE feed=? AND ts=80",
        )
        .bind(&feed)
        .fetch_one(&mut reader)
        .await
        .unwrap();
        assert_eq!(historical, schema);
        // A target-rule update changes retained children at the same barrier,
        // without resetting their snapshot cursor or inventing new table IDs.
        let mut config = Config::from_env().unwrap();
        config.table_route = serde_json::from_value(json!({"rules":[{
            "matcher":["selection_test.*"], "target-schema":"{schema}_dst", "target-table":"{table}_copy"
        }]})).unwrap();
        let routed = after
            .reselected(
                &after.filter,
                selected(&after.tables().unwrap(), vec![]),
                &config,
            )
            .unwrap();
        apply(&mut down, &feed, 100, &after, &routed, false)
            .await
            .unwrap();
        apply(&mut down, &feed, 100, &after, &routed, false)
            .await
            .unwrap();
        for member in &routed.tables {
            let key = child(&feed, member.key);
            let (cp, current): (u64, String) =
                sqlx::query_as("SELECT ts,schema_json FROM tidb_cdc.checkpoints WHERE feed=?")
                    .bind(&key)
                    .fetch_one(&mut reader)
                    .await
                    .unwrap();
            let current: Value = serde_json::from_str(&current).unwrap();
            assert_eq!(cp, 100);
            assert_eq!(current, member.schema);
            let history: String = sqlx::query_scalar(
                "SELECT schema_json FROM tidb_cdc.schema_history WHERE feed=? AND ts=100",
            )
            .bind(&key)
            .fetch_one(&mut reader)
            .await
            .unwrap();
            assert_eq!(
                serde_json::from_str::<Value>(&history).unwrap(),
                member.schema
            );
        }
        assert_eq!(
            serde_json::to_value(physical_catalog(&mut reader, &feed, 100).await.unwrap()).unwrap(),
            serde_json::to_value(&routed).unwrap()
        );
        let cursor: (String, u64) =
            sqlx::query_as("SELECT last_key,rows_copied FROM tidb_cdc.snapshots WHERE feed=?")
                .bind(child(&feed, 1))
                .fetch_one(&mut reader)
                .await
                .unwrap();
        assert_eq!(cursor, ("cursor".into(), 7));
        config.table_route = Default::default();
        let unrouted = routed
            .reselected(
                &after.filter,
                selected(&after.tables().unwrap(), vec![]),
                &config,
            )
            .unwrap();
        apply(&mut down, &feed, 100, &routed, &unrouted, false)
            .await
            .unwrap();
        assert_eq!(
            serde_json::to_value(&unrouted).unwrap(),
            serde_json::to_value(&after).unwrap()
        );
        let current: String =
            sqlx::query_scalar("SELECT schema_json FROM tidb_cdc.checkpoints WHERE feed=?")
                .bind(child(&feed, 1))
                .fetch_one(&mut reader)
                .await
                .unwrap();
        let current: Value = serde_json::from_str(&current).unwrap();
        assert_eq!(current, after.tables[0].schema);
        for table in ["checkpoints", "snapshots", "schema_history"] {
            sqlx::query(&format!(
                "DELETE FROM tidb_cdc.{table} WHERE LEFT(feed,?)=?"
            ))
            .bind(feed.len() as u64)
            .bind(&feed)
            .execute(&mut down)
            .await
            .unwrap();
        }
        sqlx::query("DELETE FROM tidb_cdc.table_members WHERE feed=?")
            .bind(&feed)
            .execute(&mut down)
            .await
            .unwrap();
    }
}
