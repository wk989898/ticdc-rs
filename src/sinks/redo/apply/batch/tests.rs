    use super::*;

    fn table(db: &str, name: &str, mode: &str) -> Table {
        let mut fixture: serde_json::Value = serde_json::from_str(include_str!(
            "../../../../../tests/fixtures/sql-batch-native.json"
        ))
        .unwrap();
        // The SQL-rendering fixture omits numeric charset metadata. Real
        // MySQL/TiDB schema validation expects their binary collation.
        for column in fixture["tables"][mode]["cols"].as_array_mut().unwrap() {
            column["type"]["Charset"] = "binary".into();
            column["type"]["Collate"] = "binary".into();
        }
        Table::from_value_mode(&fixture["tables"][mode], db, name, mode == "weak").unwrap()
    }
    fn record(table: &Table, id: i64) -> Record {
        let values = vec![
            id.to_string(),
            (id * 10).to_string(),
            (id * 100).to_string(),
        ];
        Record::from_values(
            table,
            10,
            20,
            table.id,
            Some(&values),
            None,
            None,
            None,
            None,
        )
        .unwrap()
    }

    #[test]
    fn packet_partition_preserves_every_row_and_oversize_singletons_terminate() {
        let table = table("test", "items", "pk");
        let rows: Vec<Row> = (1..=17)
            .map(|i| Row {
                keys: vec![i.to_string()],
                values: vec![i.to_string(), "2".into(), "3".into()],
                audit: None,
            })
            .collect();
        for kind in [Kind::Delete, Kind::Insert] {
            for limit in [1, 64, 100, 200, 1 << 20] {
                let mut start = 0;
                while start < rows.len() {
                    let (end, sql) = statement(&table, &rows, start, kind, true, limit).unwrap();
                    assert!(end > start && end <= rows.len());
                    assert!(sql.len() <= limit || end == start + 1);
                    assert_eq!(
                        sql,
                        if end == start + 1 {
                            if kind == Kind::Delete {
                                table.delete_sql(&rows[start].keys).unwrap()
                            } else {
                                format!(
                                    "{} ({})",
                                    table.replace_prefix(),
                                    table.values_sql(&rows[start].values)
                                )
                            }
                        } else {
                            sql_batch::statement(&table, &rows[start..end], kind, true, true)
                                .unwrap()
                        }
                    );
                    start = end;
                }
            }
        }
    }

    #[tokio::test]
    #[ignore = "requires REDO_BATCH_TEST_TARGET real MySQL or TiDB"]
    async fn batched_redo_preserves_phase_order_weak_counts_and_transaction_rollback() {
        let uri = std::env::var("REDO_BATCH_TEST_TARGET").unwrap();
        let mut down = crate::sql_sink::connect(&uri).await.unwrap();
        crate::configure_session(&mut down).await.unwrap();
        worker::metadata(&mut down).await.unwrap();
        let db = format!("redo_batch_{}", uuid::Uuid::new_v4().simple());
        let owner = format!("redo:managed:{db}");
        let result: Result<()> = async {
            sqlx::query(&format!("CREATE DATABASE `{db}`")).execute(&mut down).await?;
            for name in ["items", "other", "weak"] {
                let primary = if name == "weak" { "" } else { " PRIMARY KEY" };
                sqlx::query(&format!("CREATE TABLE `{db}`.`{name}`(id BIGINT{primary},u BIGINT,v BIGINT) ENGINE=InnoDB"))
                    .execute(&mut down).await?;
            }
            sqlx::query(&format!("CREATE TABLE `{db}`.receipt(ts BIGINT NOT NULL) ENGINE=InnoDB")).execute(&mut down).await?;
            sqlx::query(&format!("INSERT INTO `{db}`.receipt VALUES(10)")).execute(&mut down).await?;
            let items = table(&db, "items", "pk");
            let other = table(&db, "other", "pk");
            let weak = table(&db, "weak", "weak");
            let mut validated = HashSet::new();
            sqlx::query(&format!("INSERT INTO {} VALUES(1,10,100),(2,20,200)", items.qualified)).execute(&mut down).await?;
            let mut tx = down.begin().await?;
            let mut deletes = Rows::new(&uri, 64 << 10, true)?;
            for id in [1, 2] {
                let before = vec![id.to_string(), (id * 10).to_string(), (id * 100).to_string()];
                let r = Record::from_values(&items, 10, 20, items.id, None, Some(&before), None, None, Some(vec![id.to_string()]))?;
                deletes.write(&mut tx, &r, &mut validated, &owner).await?;
            }
            ensure!(deletes.rows.len() == 2, "delete group was not buffered");
            deletes.flush(&mut tx).await?;
            let count: i64 = sqlx::query_scalar(&format!("SELECT COUNT(*) FROM {}", items.qualified)).fetch_one(&mut *tx).await?;
            ensure!(count == 0, "insert phase started before deletes finished");
            let mut inserts = Rows::new(&uri, 64 << 10, false)?;
            // Swapping strong keys requires the complete delete phase first.
            for (id, value) in [(2, 10), (1, 20)] {
                let values = vec![id.to_string(), value.to_string(), (value * 10).to_string()];
                let r = Record::from_values(&items, 10, 20, items.id, Some(&values), None, None, None, None)?;
                inserts.write(&mut tx, &r, &mut validated, &owner).await?;
            }
            ensure!(inserts.rows.len() == 2, "insert group was not buffered");
            // Force splitting below even one row's SQL size.
            inserts.packet = Some(1);
            inserts.flush(&mut tx).await?;
            sqlx::query(&format!("UPDATE `{db}`.receipt SET ts=20")).execute(&mut *tx).await?;
            tx.commit().await?;
            let actual: Vec<(i64,i64)> = sqlx::query_as(&format!("SELECT id,u FROM {} ORDER BY id",items.qualified)).fetch_all(&mut down).await?;
            ensure!(actual == vec![(1,20),(2,10)], "strong-key swap changed rows");

            // A table switch flushes the prior table. Weak duplicate writes
            // remain scalar and retain their exact per-row delete check.
            let mut tx = down.begin().await?;
            let mut mixed = Rows::new(&uri, 64 << 10, false)?;
            mixed.write(&mut tx, &record(&items, 3), &mut validated, &owner).await?;
            mixed.write(&mut tx, &record(&other, 4), &mut validated, &owner).await?;
            ensure!(mixed.rows.len() == 1 && mixed.table.as_ref().unwrap().name == "other", "table order changed");
            for _ in 0..2 { mixed.write(&mut tx, &record(&weak, 5), &mut validated, &owner).await?; }
            ensure!(mixed.rows.is_empty(), "weak row was batched");
            tx.commit().await?;
            let mut tx = down.begin().await?;
            let mut weak_deletes = Rows::new(&uri, 64 << 10, true)?;
            let before = vec!["5".into(),"50".into(),"500".into()];
            let r = Record::from_values(&weak, 10, 20, weak.id, None, Some(&before), None, None, Some(before.clone()))?;
            for _ in 0..2 { weak_deletes.write(&mut tx, &r, &mut validated, &owner).await?; }
            ensure!(weak_deletes.write(&mut tx, &r, &mut validated, &owner).await.is_err(), "missing weak preimage accepted");
            tx.rollback().await?;
            let count: i64 = sqlx::query_scalar(&format!("SELECT COUNT(*) FROM {}", weak.qualified)).fetch_one(&mut down).await?;
            ensure!(count == 2, "weak error did not roll back prior deletes");

            // Force a later SQL group to fail after an earlier group was
            // executed, then prove both data and its progress stay old.
            let mut tx = down.begin().await?;
            let mut batch = Rows::new(&uri, 64 << 10, false)?;
            batch.packet = Some(1);
            batch.write(&mut tx, &record(&items, 8), &mut validated, &owner).await?;
            let mut bad = record(&items, 9);
            if let M::Map(fields) = &mut bad.value {
                let field = fields.iter_mut().find(|(key,_)| matches!(key,M::String(s)if s=="_ticdc_rs")).unwrap();
                let mut ext: Extension = serde_json::from_str(field.1.text()?)?;
                ext.values.as_mut().unwrap()[0] = "NULL".into();
                field.1 = M::String(serde_json::to_string(&ext)?);
            }
            batch.write(&mut tx, &bad, &mut validated, &owner).await?;
            ensure!(batch.flush(&mut tx).await.is_err(), "invalid strong row committed");
            tx.rollback().await?;
            let count: i64 = sqlx::query_scalar(&format!("SELECT COUNT(*) FROM {} WHERE id IN(8,9)", items.qualified)).fetch_one(&mut down).await?;
            let cursor: i64 = sqlx::query_scalar(&format!("SELECT ts FROM `{db}`.receipt")).fetch_one(&mut down).await?;
            ensure!(count == 0 && cursor == 20, "partial group advanced data or progress");
            for (suffix, budget) in [("&batch-dml-enable=false",64 << 10),("&max-txn-row=1",64 << 10),("",0)] {
                let url = format!("{}{}{suffix}",uri,if uri.contains('?'){""}else{"?"});
                let mut tx = down.begin().await?;
                let mut scalar = Rows::new(&url, budget, false)?;
                scalar.write(&mut tx, &record(&items, 12), &mut validated, &owner).await?;
                ensure!(scalar.rows.is_empty(), "disabled batching buffered rows");
                let count: i64 = sqlx::query_scalar(&format!("SELECT COUNT(*) FROM {} WHERE id=12",items.qualified)).fetch_one(&mut *tx).await?;
                ensure!(count == 1, "scalar fallback did not execute immediately");
                tx.rollback().await?;
            }
            Ok(())
        }.await;
        let cleanup = sqlx::query(&format!("DROP DATABASE IF EXISTS `{db}`"))
            .execute(&mut down)
            .await;
        result.unwrap();
        cleanup.unwrap();
    }
