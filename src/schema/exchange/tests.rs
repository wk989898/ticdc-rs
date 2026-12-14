    use super::*;

    #[tokio::test]
    #[ignore = "requires TABLE_ROUTE_TEST_TARGET real MySQL or TiDB"]
    async fn real_routed_exchange_reuses_target_physical_witness_after_reconnect() -> Result<()> {
        let uri = std::env::var("TABLE_ROUTE_TEST_TARGET")?;
        let mut down = crate::sql_sink::connect(&uri).await?;
        crate::configure_session(&mut down).await?;
        worker::metadata(&mut down).await?;
        let suffix = uuid::Uuid::new_v4().simple().to_string();
        let source = format!("exchange_src_{suffix}");
        let target = format!("{source}_dst");
        let mut fixture: Value =
            serde_json::from_str(include_str!("../../../tests/fixtures/exchange-job.json"))?;
        let job = &mut fixture["job"];
        job["schema_name"] = source.clone().into();
        for name in job["involving_schema_info"].as_array_mut().unwrap() {
            name["database"] = source.clone().into();
        }
        let job = job.clone();
        let rules = crate::table_route::Spec::from_replica(
            &serde_json::json!({"sink":{"dispatchers":[{"matcher":["*.*"],"target-schema":"{schema}_dst","target-table":"{table}_dst"}]}}),
        )?;
        let router = rules.compile()?;
        let exchange = Exchange::from_job(&job)?;
        let mut before = Vec::new();
        let mut after = Vec::new();
        down.execute(format!("CREATE DATABASE {}", quote(&target)).as_str())
            .await?;
        for schema in fixture["before"].as_array().unwrap() {
            let mut schema = schema.clone();
            schema["db_name"] = source.clone().into();
            let mut table = Table::from_value(&schema, "", "")?;
            let mut next = exchange.after(&table)?;
            router.project_table(&mut table)?;
            router.project_table(&mut next)?;
            down.execute(table.create_sql(0)?.as_str()).await?;
            before.push(table);
            after.push(next);
        }
        down.execute(
            format!(
                "INSERT INTO {}.pt_dst VALUES(1,'partition')",
                quote(&target)
            )
            .as_str(),
        )
        .await?;
        down.execute(format!("INSERT INTO {}.nt_dst VALUES(2,'normal')", quote(&target)).as_str())
            .await?;
        let owner = format!("1:managed:exchange-route-{suffix}");
        for _ in 0..2 {
            down = crate::sql_sink::connect(&uri).await?;
            crate::configure_session(&mut down).await?;
            execute(&mut down, &owner, 100, &job, &before, &after).await?;
            let partitioned: Vec<(i32, String)> = sqlx::query_as(
                format!(
                    "SELECT id,CAST(v AS CHAR) FROM {}.pt_dst ORDER BY id",
                    quote(&target)
                )
                .as_str(),
            )
            .fetch_all(&mut down)
            .await?;
            let normal: Vec<(i32, String)> = sqlx::query_as(
                format!(
                    "SELECT id,CAST(v AS CHAR) FROM {}.nt_dst ORDER BY id",
                    quote(&target)
                )
                .as_str(),
            )
            .fetch_all(&mut down)
            .await?;
            assert_eq!(partitioned, [(2, "normal".into())]);
            assert_eq!(normal, [(1, "partition".into())]);
        }
        let absent: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM information_schema.schemata WHERE schema_name=?",
        )
        .bind(&source)
        .fetch_one(&mut down)
        .await?;
        assert_eq!(absent, 0);
        assert_eq!(before[0].id, 114);
        assert_eq!(before[1].id, 122);
        assert_eq!(after[0].physical, [116, 122]);
        assert_eq!(after[1].id, 115);
        finish(&mut down, &owner, 100).await?;
        println!("TABLE_ROUTE_EXCHANGE_RECEIPT {{\"source\":\"{source}\",\"target\":\"{target}\",\"reconnects\":2}}");
        Ok(())
    }
    #[test]
    fn real_done_job_exchanges_both_source_identities() -> Result<()> {
        let fixture: Value =
            serde_json::from_str(include_str!("../../../tests/fixtures/exchange-job.json"))?;
        let job = &fixture["job"];
        let exchange = Exchange::from_job(job)?;
        for schema in fixture["before"].as_array().unwrap() {
            let before = Table::from_value(schema, "", "")?;
            ensure!(
                ddl::relevant(job, &before),
                "both sides must receive the DDL"
            );
            let after = exchange.after(&before)?;
            if before.partition.is_none() {
                assert_eq!(after.id, 115);
            } else {
                assert_eq!(after.physical, vec![116, 122]);
            }
        }
        let mut legacy = job.clone();
        legacy["raw_args"] = serde_json::json!([115, 112, 114, "p0", true]);
        assert_eq!(Exchange::from_job(&legacy)?.query(), exchange.query());
        Ok(())
    }
    #[test]
    fn real_mvcc_job_reaches_both_selected_catalog_members_once() -> Result<()> {
        use base64::Engine;
        let f: Value = serde_json::from_str(include_str!("../../../tests/fixtures/exchange-job.json"))?;
        let jobs = Table::from_value(&f["jobs_info"], "mysql", "tidb_ddl_job")?;
        let row = crate::cdcpb::event::Row {
            value: base64::engine::general_purpose::STANDARD.decode(f["row"].as_str().unwrap())?,
            commit_ts: f["commit_ts"].as_u64().unwrap(),
            op_type: 1,
            ..Default::default()
        };
        let job = ddl::read_job(&row, &jobs)?.context("real Done row was ignored")?;
        let mut expected = f["job"].clone();
        expected["start_ts"] = Value::from(row.start_ts);
        expected["binlog"]["FinishedTS"] = Value::from(row.commit_ts);
        assert_eq!(job, expected);
        let spec = crate::filter::Spec {
            case_sensitive: true,
            rules: vec!["exchange_probe.*".into()],
        };
        let mut catalog = crate::catalog::Catalog {
            catalog_version: 1,
            table_route: Default::default(),
            filter: spec.clone(),
            force_replicate: false,
            next_key: 1,
            tables: Vec::new(),
            views: Vec::new(),
        };
        for schema in f["before"].as_array().unwrap() {
            catalog.add(&Table::from_value(schema, "", "")?)?;
        }
        let changes = crate::catalog::plan(&mut catalog, &spec.compile()?, &job, row.commit_ts)?;
        assert_eq!(changes.len(), 2);
        assert_eq!(changes[0].ddl.query, changes[1].ddl.query);
        assert_eq!(catalog.tables[0].schema["id"], 114);
        assert_eq!(catalog.tables[1].schema["id"], 122);
        Ok(())
    }
    #[test]
    fn filenames_match_all_observed_mysql_character_codes() -> Result<()> {
        let fixture: Value =
            serde_json::from_str(include_str!("../../../tests/fixtures/mysql-filenames.json"))?;
        for (name, encoded) in fixture["observed"].as_object().unwrap() {
            assert_eq!(filename(name)?, encoded.as_str().unwrap(), "{name}");
        }
        for (name, encoded) in fixture["names"].as_object().unwrap() {
            assert_eq!(filename(name)?, encoded.as_str().unwrap());
        }
        assert_eq!(
            filename("中文-é!@_#")?,
            "@4e2d@6587@002d@0p@0021@0040_@0023"
        );
        Ok(())
    }

    #[test]
    fn lowercase_job_names_resolve_original_unicode_catalog_names() -> Result<()> {
        let mut f: Value =
            serde_json::from_str(include_str!("../../../tests/fixtures/exchange-job.json"))?;
        let pt_name = serde_json::json!({"O":"分区-É","L":"分区-é"});
        let part_name = serde_json::json!({"O":"P0_É","L":"p0_é"});
        f["before"][0]["db_name"] = "Mixed_É".into();
        f["before"][1]["db_name"] = "Mixed_É".into();
        f["before"][0]["table_name"] = "分区-É".into();
        f["before"][1]["table_name"] = "Normal_É".into();
        f["before"][0]["partition"]["definitions"][0]["name"] = part_name.clone();
        f["job"]["schema_name"] = "mixed_é".into();
        f["job"]["table_name"] = "normal_é".into();
        f["job"]["involving_schema_info"][0]["database"] = "mixed_é".into();
        f["job"]["binlog"]["TableInfo"]["name"] = pt_name;
        f["job"]["binlog"]["TableInfo"]["partition"]["definitions"][0]["name"] = part_name;
        f["job"]["raw_args"]["partition_name"] = "p0_é".into();
        let spec = crate::filter::Spec {
            case_sensitive: true,
            rules: vec!["Mixed_É.*".into()],
        };
        let mut catalog = crate::catalog::Catalog {
            catalog_version: 1,
            table_route: Default::default(),
            filter: spec.clone(),
            force_replicate: false,
            next_key: 1,
            tables: Vec::new(),
            views: Vec::new(),
        };
        for schema in f["before"].as_array().unwrap() {
            catalog.add(&Table::from_value(schema, "", "")?)?;
        }
        let changes = crate::catalog::plan(&mut catalog, &spec.compile()?, &f["job"], 100)?;
        assert_eq!(changes.len(), 2);
        let query="ALTER TABLE `Mixed_É`.`分区-É` EXCHANGE PARTITION `P0_É` WITH TABLE `Mixed_É`.`Normal_É`";
        assert!(changes.iter().all(|c| c.ddl.query == query));
        let mut exchange = Exchange::from_job(&f["job"])?;
        for table in catalog.tables()? {
            exchange.resolve(&table)?;
        }
        assert_eq!(exchange.query(), query);
        Ok(())
    }
