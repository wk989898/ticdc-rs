use super::*;

impl Kafka {
    pub(crate) fn logical_renames(&self) -> bool {
        self.spec.debezium.is_some() || self.native_router.is_some()
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) async fn debezium_ddl_packet(
        &self,
        db: &str,
        name: &str,
        ts: u64,
        kind: u64,
        query: &str,
        tables: &[&Table],
        metadata: Option<crate::mq::DdlMetadata<'_>>,
        config: &crate::debezium::Config,
    ) -> Result<Option<(Message, Option<Table>)>> {
        let (db, name) = metadata
            .and_then(|m| m.header)
            .map(|(db, name)| (db.as_str(), name.as_str()))
            .unwrap_or((db, name));
        let name = crate::debezium::ddl_table_name(name, kind);
        let mut current = tables
            .iter()
            .find(|table| table.id != 0 && table.db == db && table.name == name)
            .map(|table| (*table).clone());
        let source_previous = metadata.and_then(|m| m.previous);
        let mut previous = metadata
            .and_then(|m| m.target_previous)
            .or(source_previous)
            .cloned();
        if kind == 14 {
            use sqlparser::{ast::Statement, dialect::MySqlDialect, parser::Parser};
            if let Some(Statement::RenameTable(pairs)) =
                Parser::parse_sql(&MySqlDialect {}, query)?.first()
            {
                if let Some(pair) = pairs.first() {
                    if let [old_db, old_name] = pair.old_name.0.as_slice() {
                        let old_db = old_db
                            .as_ident()
                            .context("Debezium rename database")?
                            .value
                            .clone();
                        let old_name = old_name
                            .as_ident()
                            .context("Debezium rename table")?
                            .value
                            .clone();
                        previous = Some((old_db.clone(), old_name.clone()));
                        if current.is_none() {
                            let (source_db, source_name) = source_previous
                                .map_or((&old_db, &old_name), |(db, name)| (db, name));
                            current = self
                                .simple_state
                                .lock()
                                .await
                                .named(source_db, source_name)
                                .map(|mut table| {
                                    table.db = db.into();
                                    table.name = name.into();
                                    table
                                });
                        }
                    }
                }
            }
        }
        if current.is_none() && !crate::schema_ddl::is_schema_kind(kind) {
            current = self.simple_state.lock().await.named(db, name);
        }
        if let Some((table, (db, name))) =
            current.as_mut().zip(metadata.and_then(|m| m.target_header))
        {
            table.set_target(crate::table_route::Name::new(db, name))?;
        }
        let raw = current
            .as_ref()
            .map(|table| serde_json::from_str::<Value>(&table.fingerprint))
            .transpose()?;
        let (db, name) =
            crate::mq::ddl_target((db, name), tables, metadata.and_then(|m| m.target_header));
        let message = crate::debezium::ddl(
            db,
            name,
            ts,
            kind,
            query,
            metadata
                .map(|m| m.previous_info.unwrap_or(m.info))
                .or(raw.as_ref()),
            previous
                .as_ref()
                .map(|(db, name)| (db.as_str(), name.as_str())),
            config,
            crate::simple::now_ms(),
        )?;
        Ok(message.map(|message| (message, current)))
    }
}
