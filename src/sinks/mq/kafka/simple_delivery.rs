//! Schema/bootstrap delivery shares Kafka acknowledgement and checkpoint fences.
use super::*;
use std::time::Instant;

/// Effective VIEW metadata is independent of physical subscriptions. A nil
/// current TableInfo (notably DROP VIEW) must not be replaced by a cached view.
pub(crate) fn simple_view_metadata(
    db: &str,
    name: &str,
    metadata: crate::mq::DdlMetadata<'_>,
) -> Result<Option<Table>> {
    if metadata.info.is_null() {
        return Ok(None);
    }
    let mut table = Table::from_view_metadata(metadata.info, db, name)?;
    if let Some((db, name)) = metadata.target_header {
        table.set_target(crate::table_route::Name::new(db, name))?;
    }
    Ok(Some(table))
}

impl Kafka {
    async fn simple_broadcast(
        &self,
        topic: &str,
        count: i32,
        ready: &ReadyTopic,
        message: &Message,
    ) -> Result<()> {
        for partition in 0..count {
            self.send_to_topic(topic, partition, message, ready).await?;
        }
        Ok(())
    }
    async fn simple_send_bootstrap(
        &self,
        table: &Table,
        topic: &str,
        count: i32,
        ready: &ReadyTopic,
    ) -> Result<()> {
        let config = self.spec.simple.as_ref().unwrap();
        let message = crate::simple::bootstrap(
            table,
            config,
            self.spec.max_message_bytes,
            crate::simple::now_ms(),
        )?;
        self.simple_broadcast(
            topic,
            if config.bootstrap_all_partitions {
                count
            } else {
                1
            },
            ready,
            &message,
        )
        .await?;
        crate::failpoints::value("ticdc-rs/simple/AfterBootstrapAck").await;
        Ok(())
    }
    pub(super) async fn simple_register(&self, table: &Table) -> Result<()> {
        let Some(cfg) = &self.spec.simple else {
            return Ok(());
        };
        self.simple_state.lock().await.remember(table);
        if cfg.bootstrap_at_start_enabled() {
            let topic = self.route(&table.db, &table.name)?;
            let ready = self.ready_topic(&topic).await?;
            self.simple_send_bootstrap(table, &topic, ready.count, &ready)
                .await?;
        }
        Ok(())
    }
    pub(super) async fn simple_rows(&self, table: &Table, rows: usize) -> Result<()> {
        let Some(cfg) = &self.spec.simple else {
            return Ok(());
        };
        self.simple_state.lock().await.remember(table);
        if !cfg.bootstrap_enabled() || rows == 0 {
            return Ok(());
        }
        let topic = self.route(&table.db, &table.name)?;
        let ready = self.ready_topic(&topic).await?;
        let pending = self.simple_state.lock().await.receive(
            table,
            &topic,
            ready.count,
            rows,
            Instant::now(),
        );
        if let Some(active) = pending {
            let active_ready = if active.topic == topic {
                ready
            } else {
                self.ready_topic(&active.topic).await?
            };
            self.simple_send_bootstrap(
                &active.table,
                &active.topic,
                active_ready.count,
                &active_ready,
            )
            .await?;
            self.simple_state.lock().await.sent(
                table.id,
                Instant::now(),
                rows.saturating_sub(1) as u64,
            );
        }
        Ok(())
    }
    pub(super) async fn simple_tick(&self) -> Result<()> {
        let Some(cfg) = self.spec.simple.as_ref().filter(|c| c.bootstrap_enabled()) else {
            return Ok(());
        };
        let pending = self.simple_state.lock().await.poll(cfg, Instant::now());
        for active in pending {
            let ready = self.ready_topic(&active.topic).await?;
            self.simple_send_bootstrap(&active.table, &active.topic, active.partitions, &ready)
                .await?;
            self.simple_state
                .lock()
                .await
                .sent(active.table.id, Instant::now(), 0);
        }
        Ok(())
    }
    #[allow(clippy::too_many_arguments)]
    pub(super) async fn simple_ddl(
        &self,
        names: &[(String, String)],
        header: Option<&(String, String)>,
        start_ts: u64,
        ts: u64,
        kind: u64,
        query: &str,
        tables: &[&Table],
        metadata: Option<crate::mq::DdlMetadata<'_>>,
    ) -> Result<()> {
        if names.is_empty() {
            return Ok(());
        }
        let (db, name) = metadata
            .and_then(|m| m.header)
            .or(header)
            .unwrap_or(&names[0]);
        let mut current = tables
            .iter()
            .find(|t| t.id != 0 && t.db == *db && t.name == *name)
            .map(|t| (*t).clone());
        let native_view = matches!(kind, 21 | 24) && metadata.is_some();
        if native_view {
            current = simple_view_metadata(db, name, metadata.unwrap())?;
        }
        let mut previous = None;
        if kind == 42 {
            if let Some((metadata, (schema, table))) =
                metadata.zip(metadata.and_then(|m| m.previous))
            {
                let mut table = Table::from_value_mode(
                    metadata.info,
                    schema,
                    table,
                    tables.first().is_some_and(|table| table.force_replicate),
                )?;
                if let Some((db, name)) = metadata.target_previous {
                    table.set_target(crate::table_route::Name::new(db, name))?;
                }
                current = Some(table);
            }
        }
        if matches!(kind, 14 | 47) {
            use sqlparser::{ast::Statement, dialect::MySqlDialect, parser::Parser};
            if let Some(Statement::RenameTable(pairs)) =
                Parser::parse_sql(&MySqlDialect {}, query)?.first()
            {
                if let Some(pair) = pairs.first() {
                    let parts = &pair.old_name.0;
                    if parts.len() == 2 {
                        let old_db = parts[0]
                            .as_ident()
                            .context("Simple rename database")?
                            .value
                            .clone();
                        let old_name = parts[1]
                            .as_ident()
                            .context("Simple rename table")?
                            .value
                            .clone();
                        let (old_db, old_name) = metadata
                            .and_then(|m| m.previous)
                            .map_or((&old_db, &old_name), |(db, name)| (db, name));
                        previous = self.simple_state.lock().await.named(old_db, old_name);
                        if current.is_none() {
                            current = previous.clone().map(|mut t| {
                                t.db = db.clone();
                                t.name = name.clone();
                                t
                            });
                        }
                    }
                }
            }
        }
        if current.is_none() && !native_view && !crate::schema_ddl::is_schema_kind(kind) {
            current = self.simple_state.lock().await.named(db, name);
        }
        if previous.is_none() {
            if let Some(table) = &current {
                previous = self.simple_state.lock().await.by_id(table.id);
            }
        }
        if previous
            .as_ref()
            .zip(current.as_ref())
            .is_some_and(|(a, b)| {
                a.fingerprint == b.fingerprint && a.db == b.db && a.name == b.name
            })
        {
            previous = None;
        }
        // GetEvents emits standalone rename schemas; an EXCHANGE carries the
        // partitioned TableInfo. Neither event includes a cached pre-schema.
        if metadata.is_some() && matches!(kind, 14 | 21 | 24 | 42) && self.native_router.is_some() {
            previous = None;
        }
        if kind != 42 {
            if let Some((table, (db, name))) =
                current.as_mut().zip(metadata.and_then(|m| m.target_header))
            {
                table.set_target(crate::table_route::Name::new(db, name))?;
            }
        }
        let message = crate::simple::ddl(
            kind,
            query,
            ts,
            current.as_ref(),
            previous.as_ref(),
            self.spec.simple.as_ref().unwrap(),
            self.spec.max_message_bytes,
            crate::simple::now_ms(),
        )?;
        let message = message.with_start_ts(start_ts);
        let topics = self.ddl_topics(names, header, kind, query, metadata)?;
        for topic in topics {
            let ready = self.ready_topic(&topic).await?;
            self.simple_broadcast(&topic, ready.count, &ready, &message)
                .await?;
        }
        let mut state = self.simple_state.lock().await;
        if kind == 2 {
            state.forget_database(db);
        }
        if let Some(old) = &previous {
            state.forget(old.id);
        }
        if kind == 24 {
            state.forget_name(db, name);
        }
        if let Some(current) = current {
            if matches!(kind, 4 | 24) {
                state.forget(current.id);
            } else {
                if kind == 21 {
                    state.forget_name(db, name);
                }
                state.remember(&current);
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod view_metadata_tests {
    use super::*;

    #[test]
    fn native_view_metadata_and_nil_events_match_simple_json() {
        let fixture: Value = serde_json::from_str(include_str!(
            "../../../../tests/fixtures/mq-view-metadata-native.json"
        ))
        .unwrap();
        let previous = &fixture["cases"][0]["table_info"];
        let mut checked = 0;
        for case in fixture["cases"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|c| c["protocol"] == "simple-json")
        {
            assert!(case["encode_error"].is_null() && case["encode_panic"].is_null());
            assert_eq!(case["omitted"], false);
            let db = case["source_schema"].as_str().unwrap();
            let name = case["source_table"].as_str().unwrap();
            let target = (
                case["target_schema"].as_str().unwrap().to_owned(),
                case["target_table"].as_str().unwrap().to_owned(),
            );
            let metadata = crate::mq::DdlMetadata {
                info: &case["table_info"],
                previous_info: Some(previous),
                header: None,
                previous: None,
                target_header: Some(&target),
                target_previous: None,
            };
            let table = simple_view_metadata(db, name, metadata).unwrap();
            if case["kind"] == "create-info" {
                let table = table.as_ref().unwrap();
                assert_eq!((&table.db, &table.name), (&db.to_owned(), &name.to_owned()));
                assert_eq!(table.id, case["table_info"]["id"].as_i64().unwrap());
                assert!(table.keyless());
                assert!(table.physical.is_empty() && table.prefix.is_empty());
                assert!(
                    Table::from_value_mode(&case["table_info"], db, name, true).is_err(),
                    "TypeUnspecified remains invalid for a physical Source row table"
                );
                assert_eq!(
                    (table.target_db(), table.target_name()),
                    (target.0.as_str(), target.1.as_str())
                );
            } else {
                assert!(
                    table.is_none(),
                    "prior metadata is not a current view schema"
                );
            }
            let message = crate::simple::ddl(
                case["ddl_type"].as_u64().unwrap(),
                case["query"].as_str().unwrap(),
                case["commit_ts"].as_u64().unwrap(),
                table.as_ref(),
                None,
                &Default::default(),
                1_000_000,
                case["expected"]["buildTs"].as_i64().unwrap(),
            )
            .unwrap();
            assert_eq!(
                serde_json::from_slice::<Value>(&message.value).unwrap(),
                case["expected"],
                "{case}"
            );
            checked += 1;
        }
        assert_eq!(checked, 12);
    }
}
