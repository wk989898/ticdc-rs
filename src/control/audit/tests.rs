    use super::*;
    #[tokio::test]
    #[ignore = "requires a disposable MySQL/TiDB target via AUDIT_BATCH_TEST_TARGET"]
    async fn primary_batch_rejects_changed_values_and_duplicate_keys_with_equal_totals() {
        use sqlx::Executor;
        let mut down = crate::sql_sink::connect(&std::env::var("AUDIT_BATCH_TEST_TARGET").unwrap())
            .await
            .unwrap();
        down.execute("CREATE DATABASE IF NOT EXISTS tidb_cdc")
            .await
            .unwrap();
        let name = format!("audit_batch_{}", uuid::Uuid::new_v4().simple());
        let mut schema: Value =
            serde_json::from_str::<Value>(include_str!("../../../tests/fixtures/add-column-job.json"))
                .unwrap()["binlog"]["TableInfo"]
                .clone();
        schema["cols"].as_array_mut().unwrap().truncate(2);
        let mut table = Table::from_value(&schema, "tidb_cdc", &name).unwrap();
        table.audit = ddl_fields(&table).unwrap();
        let result: Result<()> = async {
            // Deliberately omit the physical PK to exercise duplicate defense.
            down.execute(
                format!("CREATE TABLE {}(id BIGINT,v LONGTEXT)", table.qualified).as_str(),
            )
            .await?;
            down.execute(
                format!(
                    "INSERT INTO {} VALUES(1,'same'),(2,'same')",
                    table.qualified
                )
                .as_str(),
            )
            .await?;
            let a = vec![
                (1, serde_json::json!("1")),
                (2, serde_json::json!("73616D65")),
            ];
            let b = vec![
                (1, serde_json::json!("2")),
                (2, serde_json::json!("73616D65")),
            ];
            let ka = vec!["1".to_owned()];
            let kb = vec!["2".to_owned()];
            let rows = [(&a, ka.as_slice()), (&b, kb.as_slice())];
            ensure!(
                primary_batch(&mut down, &table, &rows).await?,
                "valid primary batch rejected"
            );
            down.execute(format!("UPDATE {} SET v='drift' WHERE id=2", table.qualified).as_str())
                .await?;
            ensure!(
                !primary_batch(&mut down, &table, &rows).await?,
                "value drift accepted"
            );
            down.execute(format!("DELETE FROM {} WHERE id=2", table.qualified).as_str())
                .await?;
            down.execute(format!("INSERT INTO {} VALUES(1,'same')", table.qualified).as_str())
                .await?;
            ensure!(
                !primary_batch(&mut down, &table, &rows).await?,
                "duplicate keys compensated for a missing row"
            );
            Ok(())
        }
        .await;
        down.execute(format!("DROP TABLE IF EXISTS {}", table.qualified).as_str())
            .await
            .unwrap();
        result.unwrap();
    }

    #[test]
    fn decimal_comparison_preserves_precision_beyond_float64() {
        assert_eq!(decimal("-000.0000"), "0");
        assert_eq!(
            decimal("+00123456789012345678901234567890.123456789012345678900000000000"),
            "123456789012345678901234567890.1234567890123456789"
        );
        assert_ne!(
            decimal("123456789012345678901234567890.000000000001"),
            decimal("123456789012345678901234567890.000000000002")
        );
    }
