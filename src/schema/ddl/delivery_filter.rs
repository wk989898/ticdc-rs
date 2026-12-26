//! Match the source statements, independently of SQL rendering and routing.
use super::{create_tables, validation_snapshot, Ddl, Table};
use crate::{codec::Column, event_filter::Engine};
use anyhow::{ensure, Result};
use serde_json::Value;

const IGNORED_ADDS: &str = "ticdc_rs_ignored_adds";

impl Ddl {
    pub(crate) fn filter_delivery(&mut self, before: &Table, engine: &Engine) -> Result<bool> {
        // Some event types (including foreign-key actions) have no DDL filter
        // classification. Do not classify them for DML-only rules.
        let ignored = engine.can_ignore_ddl(before) && self.ignored(before, engine)?;
        self.table.track_ignored_adds(
            before,
            ignored && matches!(self.job["type"].as_u64(), Some(5 | 37)),
        )?;
        Ok(ignored)
    }

    fn ignored(&self, before: &Table, engine: &Engine) -> Result<bool> {
        let job = &self.job;
        let query = match job["type"].as_u64() {
            Some(47) => format!(
                "RENAME TABLE {} TO {}",
                before.qualified, self.table.qualified
            ),
            Some(42) => {
                let mut exchange = crate::exchange::Exchange::from_job(job)?;
                exchange.resolve(before)?;
                exchange.query()
            }
            Some(60) => create_tables::source_query(job, self.table.id)?
                .trim_end_matches(';')
                .trim()
                .to_owned(),
            _ => return engine.ddl(&before.db, &before.name, job),
        };
        engine.ddl_query(&before.db, &before.name, job, &query)
    }
}

fn ignored_adds(schema: &Value) -> Result<Vec<(u64, String)>> {
    Ok(match schema.get(IGNORED_ADDS) {
        Some(value) => serde_json::from_value(value.clone())?,
        None => Vec::new(),
    })
}

impl Table {
    // A filtered ADD COLUMN changes the source schema only. Keep the IDs and
    // names in the checkpoint, so a subsequent unrelated DDL (e.g. CREATE
    // INDEX) can still verify every column that should exist downstream.
    fn track_ignored_adds(&mut self, before: &Table, ignored_add: bool) -> Result<()> {
        if self.id != before.id
            || !self.present()
            || (!ignored_add && !before.fingerprint.contains(IGNORED_ADDS))
        {
            return Ok(());
        }
        let mut ids = ignored_adds(&serde_json::from_str(&before.fingerprint)?)?;
        ids.retain(|(id, name)| self.columns.iter().any(|c| c.id == *id && c.name == *name));
        if ignored_add {
            for column in &self.columns {
                if !before.columns.iter().any(|c| c.id == column.id) {
                    ids.push((column.id, column.name.clone()));
                }
            }
        }
        let mut schema: Value = serde_json::from_str(&self.fingerprint)?;
        if ids.is_empty() {
            if let Some(object) = schema.as_object_mut() {
                object.remove(IGNORED_ADDS);
            }
        } else {
            schema[IGNORED_ADDS] = serde_json::to_value(ids)?;
        }
        self.fingerprint = schema.to_string();
        Ok(())
    }
}

pub(super) fn validation_columns<'a>(
    table: &'a Table,
    schema: &Value,
    rows: &[validation_snapshot::Column],
) -> Result<impl Iterator<Item = (usize, &'a Column)> + 'a> {
    let mut omitted = Vec::new();
    if rows.len() < table.columns.len() {
        for (id, name) in ignored_adds(schema)? {
            if let Some(i) = table
                .columns
                .iter()
                .position(|c| c.id == id && c.name == name)
            {
                if !table.keys.iter().any(|(key, _)| *key == i)
                    && !rows.iter().any(|r| r.name == name)
                    && !omitted.contains(&i)
                {
                    omitted.push(i);
                }
            }
        }
    }
    ensure!(
        rows.len() + omitted.len() == table.columns.len(),
        "column count mismatch"
    );
    Ok(table
        .columns
        .iter()
        .enumerate()
        .filter(move |(i, _)| !omitted.contains(i)))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::event_filter::{Rule, Spec};
    use serde_json::json;

    fn schema() -> Value {
        let fixture: Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/sql-batch-native.json"
        ))
        .unwrap();
        fixture["tables"]["pk"].clone()
    }
    fn table(value: &Value, name: &str) -> Table {
        Table::from_value(value, "app", name).unwrap()
    }
    fn ddl(job: Value, table: Table) -> Ddl {
        Ddl {
            ts: 3,
            job,
            target_job: None,
            table,
            query: "different target SQL".into(),
            sql_mode: 0,
            renamed_from: None,
        }
    }

    #[test]
    fn matches_each_batch_member_before_routing_and_preserves_ordinary_source_text() {
        let engine = Spec {
            event_filters: vec![Rule {
                matcher: vec!["app.*".into()],
                ignore_sql: vec![
                    "^CREATE TABLE second ".into(),
                    "^RENAME TABLE `app`[.]`old` TO `app`[.]`new`$".into(),
                    "^DROP (TABLE|VIEW) `app`[.]`old`$".into(),
                    "^ALTER  TABLE old ".into(),
                ],
                ..Default::default()
            }],
            ..Default::default()
        }
        .compile()
        .unwrap();
        let info = schema();
        let mut first = info.clone();
        first["id"] = json!(info["id"].as_i64().unwrap() + 1);
        let batch = json!({"type":60,"query":"CREATE TABLE first (s VARCHAR(8) DEFAULT ';'); CREATE TABLE second (id INT);",
            "binlog":{"MultipleTableInfos":[first,info]}});
        for (name, schema, ignored) in [("first", &first, false), ("second", &info, true)] {
            let before = Table::absent("app", name);
            assert_eq!(
                ddl(batch.clone(), table(schema, name))
                    .filter_delivery(&before, &engine)
                    .unwrap(),
                ignored
            );
        }
        for (kind, text, ignored) in [
            (47, "RENAME TABLE old TO new, x TO y", true),
            (14, "RENAME TABLE old TO new", false),
            (14, "ALTER  TABLE old RENAME TO new", true),
            (4, "DROP TABLE old,x", true),
            (24, "DROP VIEW old,x", true),
        ] {
            let job = json!({"type":kind,"query":text});
            assert_eq!(
                ddl(job, table(&info, "new"))
                    .filter_delivery(&table(&info, "old"), &engine)
                    .unwrap(),
                ignored,
                "{text}"
            );
        }
    }

    #[test]
    fn only_an_ignored_column_add_can_be_absent_after_reopen() {
        let full = schema();
        let mut original = full.clone();
        original["cols"].as_array_mut().unwrap().pop();
        let old = table(&original, "items");
        let mut added = table(&full, "items");
        added.track_ignored_adds(&old, true).unwrap();
        let saved: Value = serde_json::from_str(&added.fingerprint).unwrap();
        let restored = table(&saved, "items");
        let mut after = table(&full, "items");
        after.track_ignored_adds(&restored, false).unwrap();
        let saved: Value = serde_json::from_str(&after.fingerprint).unwrap();
        assert_eq!(ignored_adds(&saved).unwrap(), vec![(3, "v".to_string())]);
        let row = |name: &str| validation_snapshot::Column {
            name: name.into(),
            data_type: String::new(),
            column_type: String::new(),
            nullable: String::new(),
            char_length: None,
            precision: None,
            scale: None,
            fsp: None,
            extra: String::new(),
            charset: None,
            collation: None,
        };
        let valid = [row("id"), row("u")];
        assert_eq!(
            validation_columns(&after, &saved, &valid).unwrap().count(),
            2
        );
        assert!(validation_columns(&after, &full, &valid).is_err());
        assert!(validation_columns(&after, &saved, &[row("id"), row("v")]).is_err());
        assert!(validation_columns(&after, &saved, &[row("id")]).is_err());
        assert_eq!(
            validation_columns(&after, &saved, &[row("id"), row("u"), row("v")])
                .unwrap()
                .count(),
            3
        );
        let mut dropped = table(&original, "items");
        dropped.track_ignored_adds(&after, false).unwrap();
        let mut recreated = table(&full, "items");
        recreated.track_ignored_adds(&dropped, false).unwrap();
        assert!(!recreated.fingerprint.contains(IGNORED_ADDS));
    }
}
