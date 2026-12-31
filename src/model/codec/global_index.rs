//! Preserve partition index scope through reconstruction and target validation.
use super::Table;
use crate::compat::collections::BTreeMap;
use anyhow::{ensure, Context, Result};
use serde_json::Value;
use sqlx::MySqlConnection;
use std::collections::HashSet;

pub(super) fn suffix(global: bool) -> &'static str {
    if global {
        " /*T![global_index] GLOBAL */"
    } else {
        ""
    }
}

fn expected(table: &Table, ignored: &HashSet<String>) -> Result<BTreeMap<String, bool>> {
    let schema: Value = serde_json::from_str(&table.fingerprint)?;
    let mut expected = BTreeMap::new();
    if table.integer {
        expected.insert("primary".into(), false);
    }
    for index in schema["index_info"].as_array().into_iter().flatten() {
        let name = index["idx_name"]["O"]
            .as_str()
            .context("missing source index name")?
            .to_ascii_lowercase();
        if !ignored.contains(&name) {
            expected.insert(name, index["is_global"] == true);
        }
    }
    expected.retain(|name, _| !ignored.contains(name));
    Ok(expected)
}

fn check(table: &Table, ignored: &HashSet<String>, rows: Vec<(String, u64)>) -> Result<()> {
    let expected = expected(table, ignored)?;
    let mut actual = BTreeMap::new();
    for (name, global) in rows {
        let name = name.to_ascii_lowercase();
        if ignored.contains(&name) {
            continue;
        }
        ensure!(global <= 1, "invalid global index flag");
        if let Some(previous) = actual.insert(name, global == 1) {
            ensure!(previous == (global == 1), "inconsistent global index flags");
        }
    }
    ensure!(
        actual == expected,
        "global index scope mismatch: expected {expected:?}, actual {actual:?}"
    );
    Ok(())
}

// Older TiDB targets cannot expose index scope. Only a proved local schema
// can omit this one capability check; unrelated SQL errors remain errors.
fn legacy_local_scope(
    table: &Table,
    ignored: &HashSet<String>,
    number: u16,
    message: &str,
) -> Result<bool> {
    if number != 1054
        || !message
            .to_ascii_lowercase()
            .starts_with("unknown column 'is_global' in ")
    {
        return Ok(false);
    }
    Ok(expected(table, ignored)?.values().all(|global| !global))
}

pub(crate) async fn validate(
    down: &mut MySqlConnection,
    table: &Table,
    ignored: &HashSet<String>,
    version: &str,
) -> Result<()> {
    if table.partition.is_none() || !version.contains("TiDB") {
        return Ok(());
    }
    // IS_GLOBAL describes logical scope; physical index IDs differ downstream.
    let rows=sqlx::query_as::<_,(String,u64)>("SELECT DISTINCT KEY_NAME,CAST(IS_GLOBAL AS UNSIGNED) FROM information_schema.tidb_indexes WHERE TABLE_SCHEMA=? AND TABLE_NAME=?")
        .bind(table.target_db()).bind(table.target_name()).persistent(false).fetch_all(down).await;
    if let Err(sqlx::Error::Database(error)) = &rows {
        if let Some(error) = error.try_downcast_ref::<sqlx::mysql::MySqlDatabaseError>() {
            if legacy_local_scope(table, ignored, error.number(), error.message())? {
                return Ok(());
            }
        }
    }
    check(table, ignored, rows?)
}

#[cfg(test)]
mod tests {
    use super::*;
    use sqlx::Executor;

    fn cases() -> Vec<Value> {
        let fixture: Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/global-partition-index-cases.json"
        ))
        .unwrap();
        let cases = fixture["cases"].as_array().unwrap().clone();
        assert_eq!(cases.len(), 4);
        cases
    }
    fn bytes(hex: &str) -> Vec<u8> {
        hex.as_bytes()
            .chunks_exact(2)
            .map(|p| u8::from_str_radix(std::str::from_utf8(p).unwrap(), 16).unwrap())
            .collect()
    }
    #[test]
    fn native_global_partition_metadata_spans_rows_and_sql() {
        for case in cases() {
            let name = case["name"].as_str().unwrap();
            let table = Table::from_value(&case["table_info"], "test", name).unwrap();
            let current = Table::from_value(
                &serde_json::from_str(&table.fingerprint).unwrap(),
                "test",
                name,
            )
            .unwrap();
            assert_eq!(table.physical, current.physical);
            assert_eq!(table.global_unique, name != "global_nonunique");
            assert_eq!(table.global_unique, current.global_unique);
            assert_eq!(table.physical.len(), 2);
            assert!(!table.physical.contains(&table.id));
            for row in case["rows"].as_array().unwrap() {
                let key = bytes(row["key_hex"].as_str().unwrap());
                let raw = bytes(row["value_hex"].as_str().unwrap());
                assert!(table.matches_key(&key));
                let encoded = super::super::comparable(&key);
                assert_eq!(
                    table
                        .spans()
                        .iter()
                        .filter(|(start, end)| *start <= encoded && encoded < *end)
                        .count(),
                    1
                );
                let values = table.decode(&raw, table.handle(&key).unwrap()).unwrap();
                let expected = row["decoded_sql"].as_array().unwrap();
                assert_eq!(values.len(), expected.len());
                assert!(
                    values
                        .iter()
                        .zip(expected)
                        .all(|(v, e)| v.eq_ignore_ascii_case(e.as_str().unwrap())),
                    "{name}: {values:?}"
                );
                assert_eq!(
                    table.key_values(&key, &raw).unwrap(),
                    table.key_literals(&values).unwrap()
                );
            }
            let create = table.create_sql(0).unwrap();
            let global_count = case["table_info"]["index_info"]
                .as_array()
                .unwrap()
                .iter()
                .filter(|i| i["is_global"] == true)
                .count();
            assert_eq!(
                create.matches("/*T![global_index] GLOBAL */").count(),
                global_count,
                "{name}: {create}"
            );
            if name == "global_primary" {
                assert!(
                    create.contains("NONCLUSTERED */ /*T![global_index] GLOBAL */"),
                    "{create}"
                );
            }
            let after = Table::from_value(&case["after_info"], "test", name).unwrap();
            let alter = table.alter_sql(&after, 0, &[]).unwrap();
            assert!(
                alter.contains("ADD KEY `global_v` (`v`) /*T![global_index] GLOBAL */"),
                "{alter}"
            );
        }
    }
    #[test]
    fn global_index_validation_keeps_scope_and_ignored_names() {
        for case in cases() {
            let table =
                Table::from_value(&case["table_info"], "test", case["name"].as_str().unwrap())
                    .unwrap();
            let ignored = HashSet::new();
            let expected = expected(&table, &ignored).unwrap();
            let rows = expected
                .iter()
                .map(|(name, global)| (name.to_uppercase(), u64::from(*global)))
                .collect::<Vec<_>>();
            check(&table, &ignored, rows.clone()).unwrap();
            let mut changed = rows.clone();
            changed[0].1 ^= 1;
            assert!(check(&table, &ignored, changed).is_err());
            let mut repeated = rows.clone();
            repeated.push(rows[0].clone());
            check(&table, &ignored, repeated).unwrap();
            let mut inconsistent = rows.clone();
            inconsistent.push((rows[0].0.clone(), rows[0].1 ^ 1));
            assert!(check(&table, &ignored, inconsistent).is_err());
            let mut invalid = rows.clone();
            invalid[0].1 = 2;
            assert!(check(&table, &ignored, invalid).is_err());
            let ignored = HashSet::from([rows[0].0.to_ascii_lowercase()]);
            let mut changed = rows;
            changed[0].1 ^= 1;
            check(&table, &ignored, changed).unwrap();
        }
    }

    #[tokio::test]
    #[ignore = "requires GLOBAL_UNIQUE_TEST_SOCKET pointing to an isolated TiDB"]
    async fn global_unique_partition_move_keeps_the_new_row_in_safe_mode() -> Result<()> {
        use sqlx::Connection;
        let options = sqlx::mysql::MySqlConnectOptions::new()
            .username("root")
            .socket(std::env::var("GLOBAL_UNIQUE_TEST_SOCKET")?);
        let mut down = MySqlConnection::connect_with(&options).await?;
        let db = format!("partition_move_{}", uuid::Uuid::new_v4().simple());
        let quoted = crate::codec::quote(&db);
        down.execute(format!("CREATE DATABASE {quoted}").as_str())
            .await?;
        let root = std::env::temp_dir().join(&db);
        let result = async {
            let case = cases()
                .into_iter()
                .find(|case| case["name"] == "global_unique_only")
                .unwrap();
            let table = Table::from_value(&case["table_info"], &db, "items")?;
            assert!(table.global_unique);
            down.execute(table.create_sql(0)?.as_str()).await?;
            let old = &case["rows"][1];
            let new = &case["rows"][0];
            let mut old_value = bytes(old["value_hex"].as_str().unwrap());
            // Both images use unique a=1, but their partition column b differs.
            let a = old_value.len() - 4;
            old_value[a] = 1;
            for batched in [false, true] {
                down.execute(
                    format!("INSERT INTO {} VALUES (1,11,'p1')", table.qualified).as_str(),
                )
                .await?;
                let (_stop, mut control) = crate::worker::Control::new(String::new());
                control.sql_batch.enabled = batched;
                control.safe_mode = true;
                control.sql_writer.child = true;
                control.sql_transport.initialize(&mut down).await?;
                let mut pipeline = crate::pipeline::Pipeline::new(
                    [1],
                    10,
                    "partition_move",
                    &root,
                    Default::default(),
                    Default::default(),
                )
                .await?;
                let mut pd = crate::source::Pd::offline_for_test();
                use crate::cdcpb::event::Row;
                let inserted = bytes(new["value_hex"].as_str().unwrap());
                let key = bytes(new["key_hex"].as_str().unwrap());
                pipeline
                    .store
                    .committed(&Row {
                        key: bytes(old["key_hex"].as_str().unwrap()),
                        old_value: old_value.clone(),
                        start_ts: 11,
                        commit_ts: 20,
                        op_type: 2,
                        ..Default::default()
                    })
                    .await?;
                pipeline
                    .store
                    .committed(&Row {
                        key: key.clone(),
                        value: inserted.clone(),
                        start_ts: 11,
                        commit_ts: 20,
                        op_type: 1,
                        ..Default::default()
                    })
                    .await?;
                let mut updated = inserted.clone();
                *updated.last_mut().unwrap() = b'2';
                pipeline
                    .store
                    .committed(&Row {
                        key,
                        value: updated,
                        old_value: inserted,
                        start_ts: 21,
                        commit_ts: 22,
                        op_type: 1,
                        ..Default::default()
                    })
                    .await?;
                let mut jobs = Table::absent("mysql", "tidb_ddl_job");
                jobs.prefix = b"ddl".to_vec();
                let mut tx = down.begin().await?;
                let applied = crate::sql_compaction::stream(
                    &mut tx,
                    &[&table],
                    &jobs,
                    &mut pipeline,
                    10,
                    22,
                    &mut control,
                    &mut pd,
                )
                .await?;
                control.sql_transport.flush(&mut tx).await?;
                tx.commit().await?;
                assert_eq!(applied, 3);
                let rows: Vec<(i32, i32, String)> =
                    sqlx::query_as(&format!("SELECT a,b,v FROM {}", table.qualified))
                        .fetch_all(&mut down)
                        .await?;
                assert_eq!(rows, [(1, 1, "p2".into())], "batched={batched}");
                down.execute(format!("TRUNCATE TABLE {}", table.qualified).as_str())
                    .await?;
            }
            Ok::<_, anyhow::Error>(())
        }
        .await;
        down.execute(format!("DROP DATABASE {quoted}").as_str())
            .await?;
        if root.exists() {
            std::fs::remove_dir_all(root)?;
        }
        result
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[ignore = "requires TABLE_ROUTE_TEST_TARGET pointing to an owned TiDB supporting global indexes"]
    async fn real_global_partition_indexes_reconstruct_alter_and_reject_scope_drift() -> Result<()>
    {
        let mut down = crate::sql_sink::connect(&std::env::var("TABLE_ROUTE_TEST_TARGET")?).await?;
        let scope = format!("global_index_{}", uuid::Uuid::new_v4().simple());
        let quoted = super::super::quote(&scope);
        down.execute(format!("CREATE DATABASE {quoted}").as_str())
            .await?;
        let mut checked_rows = 0;
        for case in cases() {
            let name = case["name"].as_str().unwrap();
            let table = Table::from_value(&case["table_info"], &scope, name)?;
            down.execute(table.create_sql(0)?.as_str()).await?;
            crate::ddl::validate(&mut down, &table).await?;
            for row in case["rows"].as_array().unwrap() {
                let key = bytes(row["key_hex"].as_str().unwrap());
                let raw = bytes(row["value_hex"].as_str().unwrap());
                let values = table.decode(&raw, table.handle(&key)?)?;
                down.execute(
                    format!(
                        "INSERT INTO {} VALUES({})",
                        table.qualified,
                        values.join(",")
                    )
                    .as_str(),
                )
                .await?;
                checked_rows += 1;
            }
            let rows = sqlx::query_as::<_, (i64, i64, String)>(&format!(
                "SELECT a,b,v FROM {} ORDER BY a",
                table.qualified
            ))
            .fetch_all(&mut down)
            .await?;
            assert_eq!(rows, vec![(1, 1, "p0".into()), (11, 11, "p1".into())]);
            let after = Table::from_value(&case["after_info"], &scope, name)?;
            down.execute(table.alter_sql(&after, 0, &[])?.as_str())
                .await?;
            crate::ddl::validate(&mut down, &after).await?;
            if name == "global_nonunique" {
                down.execute(format!("ALTER TABLE {} DROP INDEX gb", table.qualified).as_str())
                    .await?;
                down.execute(format!("ALTER TABLE {} ADD KEY gb(b)", table.qualified).as_str())
                    .await?;
                let error = crate::ddl::validate(&mut down, &after).await.unwrap_err();
                assert!(
                    format!("{error:#}").contains("global index scope mismatch"),
                    "{error:#}"
                );
                down.execute(format!("ALTER TABLE {} DROP INDEX gb", table.qualified).as_str())
                    .await?;
                down.execute(
                    format!(
                        "ALTER TABLE {} ADD KEY gb(b) /*T![global_index] GLOBAL */",
                        table.qualified
                    )
                    .as_str(),
                )
                .await?;
                crate::ddl::validate(&mut down, &after).await?;
            }
        }
        down.execute(format!("DROP DATABASE {quoted}").as_str())
            .await?;
        assert_eq!(checked_rows, 8);
        println!(
            "GLOBAL_INDEX_PROOF {}",
            serde_json::json!({"tables":4,"rows":checked_rows,"global_index_alters":4,"scope_drift_rejected":true,"recovery_verified":true})
        );
        Ok(())
    }

    #[test]
    fn legacy_missing_global_metadata_preserves_required_scope_and_errors() {
        let missing = "Unknown column 'IS_GLOBAL' in 'field list'";
        for case in cases() {
            let name = case["name"].as_str().unwrap();
            let global = Table::from_value(&case["table_info"], "test", name).unwrap();
            assert!(!legacy_local_scope(&global, &HashSet::new(), 1054, missing).unwrap());
            let ignored = expected(&global, &HashSet::new())
                .unwrap()
                .into_iter()
                .filter_map(|(name, global)| global.then_some(name))
                .collect();
            assert!(legacy_local_scope(&global, &ignored, 1054, missing).unwrap());
            let mut schema = case["table_info"].clone();
            for index in schema["index_info"].as_array_mut().unwrap() {
                index["is_global"] = serde_json::json!(false);
            }
            let mut local = Table::from_value(&schema, "test", name).unwrap();
            assert!(legacy_local_scope(&local, &HashSet::new(), 1054, missing).unwrap());
            for (code, message) in [
                (1045, missing),
                (1054, "Unknown column 'KEY_NAME' in 'field list'"),
                (1054, "Unknown column 'TABLE_SCHEMA' in 'IS_GLOBAL'"),
                (1054, "Unknown column 'IS_GLOBAL_OTHER' in 'field list'"),
                (1054, "unrelated query mentioning 'IS_GLOBAL'"),
            ] {
                assert!(!legacy_local_scope(&local, &HashSet::new(), code, message).unwrap());
            }
            local.fingerprint = "invalid-json".into();
            assert!(legacy_local_scope(&local, &HashSet::new(), 1054, missing).is_err());
        }
    }
}
