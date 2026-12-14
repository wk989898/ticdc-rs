    use super::*;

    #[tokio::test]
    #[ignore = "requires disposable real DML_PREP_TEST_TARGET"]
    async fn locked_recovery_reads_current_root_catalog_and_ranges() -> Result<()> {
        let target = std::env::var("DML_PREP_TEST_TARGET")?;
        let mut writer = crate::sql_sink::connect(&target).await?;
        crate::worker::metadata(&mut writer).await?;
        let mut reader = crate::sql_sink::connect(&target).await?;
        crate::configure_session(&mut reader).await?;
        let feed = format!("span-recovery-{}", uuid::Uuid::new_v4().simple());
        sqlx::query("INSERT INTO tidb_cdc.checkpoints VALUES (?,100,?)")
            .bind(&feed)
            .bind(r#"{"catalog":"初稿"}"#)
            .execute(&mut writer)
            .await?;
        for (name, table, start, end, ts) in [
            (
                "new-layout",
                9_i64,
                vec![0xff_u8],
                vec![0xff_u8, 1],
                100_u64,
            ),
            ("old-b", 7, vec![0xff, 0], vec![0xff, 1], 120),
            ("old-a", 7, vec![0, 0], vec![0xff, 0], 110),
        ] {
            sqlx::query(
                "INSERT INTO tidb_cdc.span_checkpoints(feed,span,table_id,start_key,end_key,ts,schema_hash) VALUES (?,?,?,?,?,?,?)",
            )
            .bind(&feed).bind(name).bind(table).bind(start).bind(end).bind(ts)
            .bind([0_u8;32].as_slice()).execute(&mut writer).await?;
        }
        let mut tx = crate::sql_sink::begin_metadata(&mut reader).await?;
        let locked: u64 = sqlx::query_scalar(
            "SELECT ts FROM tidb_cdc.span_checkpoints WHERE feed=? AND span='new-layout' FOR UPDATE",
        )
        .bind(&feed).fetch_one(&mut *tx).await?;
        assert_eq!(locked, 100);
        let initial = RecoveryRead::read(&mut tx, &feed, 100).await?;
        assert_eq!(initial.root, 100);
        assert_eq!(initial.catalog, r#"{"catalog":"初稿"}"#);
        assert_eq!(initial.boundaries.len(), 2);

        sqlx::query("UPDATE tidb_cdc.checkpoints SET ts=125,schema_json=? WHERE feed=?")
            .bind(r#"{"catalog":"更新"}"#)
            .bind(&feed)
            .execute(&mut writer)
            .await?;
        sqlx::query("UPDATE tidb_cdc.span_checkpoints SET ts=130 WHERE feed=? AND span='old-b'")
            .bind(&feed)
            .execute(&mut writer)
            .await?;
        let fresh = RecoveryRead::read(&mut tx, &feed, 100).await?;
        assert_eq!(fresh.root, 125);
        assert_eq!(fresh.catalog, r#"{"catalog":"更新"}"#);
        assert_eq!(fresh.boundaries, boundaries(&mut tx, &feed, 100).await?);
        assert_eq!(fresh.boundaries[0].ts, 110);
        assert_eq!(fresh.boundaries[1].span.start, vec![0xff, 0]);
        assert_eq!(fresh.boundaries[1].ts, 130);
        assert!(RecoveryRead::read(&mut tx, &feed, 130)
            .await?
            .boundaries
            .is_empty());

        sqlx::query(
            "UPDATE tidb_cdc.span_checkpoints SET end_key=start_key WHERE feed=? AND span='old-b'",
        )
        .bind(&feed)
        .execute(&mut writer)
        .await?;
        assert_eq!(
            RecoveryRead::read(&mut tx, &feed, 100)
                .await
                .err()
                .unwrap()
                .to_string(),
            "invalid durable span checkpoint"
        );
        sqlx::query("DELETE FROM tidb_cdc.span_checkpoints WHERE feed=? AND span='old-b'")
            .bind(&feed)
            .execute(&mut writer)
            .await?;
        sqlx::query("DELETE FROM tidb_cdc.checkpoints WHERE feed=?")
            .bind(&feed)
            .execute(&mut writer)
            .await?;
        assert!(matches!(
            RecoveryRead::read(&mut tx, &feed, 100)
                .await
                .err()
                .and_then(|error| error.downcast::<sqlx::Error>().ok()),
            Some(sqlx::Error::RowNotFound)
        ));
        tx.rollback().await?;
        sqlx::query("DELETE FROM tidb_cdc.span_checkpoints WHERE feed=?")
            .bind(&feed)
            .execute(&mut writer)
            .await?;
        Ok(())
    }

    #[test]
    fn overlapping_acknowledged_layouts_preserve_the_weakest_uncovered_piece() {
        let span = |start, end| Span {
            table_id: 7,
            start: vec![start],
            end: vec![end],
        };
        let whole = span(1, 5);
        let mut pieces = vec![
            Boundary {
                span: whole.clone(),
                ts: 20,
            },
            Boundary {
                span: span(1, 3),
                ts: 60,
            },
            Boundary {
                span: span(3, 5),
                ts: 70,
            },
        ];
        assert_eq!(delivered_floor(&pieces, &whole, 10), 60);
        assert_eq!(delivered_floor(&pieces, &span(3, 5), 10), 70);
        pieces.remove(2);
        assert_eq!(delivered_floor(&pieces, &whole, 10), 20);
        pieces.remove(0);
        assert_eq!(delivered_floor(&pieces, &whole, 10), 10);
        pieces.push(Boundary {
            span: Span {
                table_id: 8,
                ..whole.clone()
            },
            ts: 100,
        });
        assert_eq!(delivered_floor(&pieces, &whole, 10), 10);
        assert_eq!(delivered_floor(&pieces, &span(1, 3), 80), 80);
    }

    fn table() -> Table {
        let job: serde_json::Value =
            serde_json::from_str(include_str!("../../../tests/fixtures/add-column-job.json")).unwrap();
        Table::from_value(&job["binlog"]["TableInfo"], "test", "t").unwrap()
    }

    fn ddl_table() -> Table {
        let fixture: serde_json::Value =
            serde_json::from_str(include_str!("../../../tests/fixtures/sql-batch-native.json")).unwrap();
        Table::from_value(&fixture["tables"]["pk"], "test", "t").unwrap()
    }

    fn ddl_layout(table: &Table, split_first: bool) -> crate::source::layout::Plan {
        use crate::source::layout::{Layout, Plan, Replica};
        let mut spans = Vec::new();
        for (i, (physical, (start, end))) in table.physical.iter().zip(table.spans()).enumerate() {
            let ranges = if i == 0 && split_first {
                let middle = crate::codec::comparable(&[table.prefix.clone(), vec![5]].concat());
                vec![(start, middle.clone()), (middle, end)]
            } else {
                vec![(start, end)]
            };
            for (start, end) in ranges {
                spans.push(Replica {
                    id: format!("range-{}", spans.len()),
                    capture: "capture".into(),
                    span: Span {
                        table_id: *physical,
                        start,
                        end,
                    },
                });
            }
        }
        let layout = Layout {
            physical: table.physical.clone(),
            spans,
        };
        layout.validate(table).unwrap();
        Plan {
            tables: [(table.id, layout)].into_iter().collect(),
            ..Default::default()
        }
    }

    fn index_table(table: &Table, unique: bool) -> Table {
        let mut table = table.clone();
        let mut schema: serde_json::Value = serde_json::from_str(&table.fingerprint).unwrap();
        schema["index_info"] = serde_json::json!([{"is_unique":unique,"is_primary":false}]);
        table.fingerprint = serde_json::to_string(&schema).unwrap();
        table
    }

    #[test]
    fn split_ddl_rejects_unique_keys_and_primary_key_loss_but_keeps_normal_indexes() {
        let table = ddl_table();
        let plan = ddl_layout(&table, true);
        let split = crate::source::regions::Split {
            tuning: Default::default(),
            threshold: 1,
            per_span: 1,
            write_threshold: 0,
            check_splittable: true,
        };
        let normal = index_table(&table, false);
        check_ddl_layout(&split, &plan, &table, &normal).unwrap();
        let unique = index_table(&table, true);
        let error = check_ddl_layout(&split, &plan, &table, &unique).unwrap_err();
        assert!(error.is::<NotSplittable>());
        assert!(crate::retry::terminal(&error));
        assert_eq!(
            crate::server::running_error_code(&error),
            "CDC:ErrChangefeedUnretryable"
        );
        assert!(error.to_string().contains("ErrTableAfterNotSplitable"));
        let wire = serde_json::to_vec(&crate::dispatcher::failure_value(&error)).unwrap();
        let remote = crate::dispatcher::remote_error(&serde_json::from_slice(&wire).unwrap());
        assert!(crate::retry::terminal(&remote));
        assert_eq!(
            crate::server::running_error_code(&remote),
            "CDC:ErrChangefeedUnretryable"
        );
        let mut no_primary = table.clone();
        no_primary.primary = false;
        assert!(check_ddl_layout(&split, &plan, &table, &no_primary).is_err());
    }

    #[test]
    fn split_ddl_keeps_whole_partitions_and_force_split_eligible() {
        let mut table = ddl_table();
        table.physical.push(table.physical[0] + 1);
        let unique = index_table(&table, true);
        let mut split = crate::source::regions::Split {
            tuning: Default::default(),
            threshold: 1,
            per_span: 1,
            write_threshold: 0,
            check_splittable: true,
        };
        let whole = ddl_layout(&table, false);
        check_ddl_layout(&split, &whole, &table, &unique).unwrap();
        let partial = ddl_layout(&table, true);
        assert!(check_ddl_layout(&split, &partial, &table, &unique).is_err());
        split.check_splittable = false;
        check_ddl_layout(&split, &partial, &table, &unique).unwrap();
    }

    #[test]
    fn split_ddl_uses_this_jobs_prospective_schema_before_catalog_commit() {
        let mut job: serde_json::Value =
            serde_json::from_str(include_str!("../../../tests/fixtures/add-column-job.json")).unwrap();
        let table = Table::from_value(&job["binlog"]["TableInfo"], "test", "items").unwrap();
        let mut before = crate::catalog::Catalog {
            catalog_version: 1,
            filter: crate::filter::Spec {
                rules: vec!["test.*".into()],
                case_sensitive: false,
            },
            table_route: Default::default(),
            force_replicate: false,
            next_key: 0,
            tables: Vec::new(),
            views: Vec::new(),
        };
        before.add(&table).unwrap();
        let layout = ddl_layout(&table, true);
        let split = crate::source::regions::Split {
            tuning: Default::default(),
            threshold: 1,
            per_span: 1,
            write_threshold: 0,
            check_splittable: true,
        };
        let native: serde_json::Value =
            serde_json::from_str(include_str!("../../../tests/fixtures/index-visibility-jobs.json"))
                .unwrap();
        let mut index = native[0]["binlog"]["TableInfo"]["index_info"][0].clone();
        index["idx_name"] = serde_json::json!({"O":"uk_added","L":"uk_added"});
        index["idx_cols"] =
            serde_json::json!([{"name":{"O":"added","L":"added"},"offset":2,"length":-1}]);
        index["is_unique"] = true.into();
        index["is_invisible"] = false.into();
        job["type"] = 7.into();
        job["query"] = "ALTER TABLE test.items ADD UNIQUE KEY uk_added (added)".into();
        job["binlog"]["TableInfo"]["index_info"] = serde_json::json!([index]);
        job["binlog"]["TableInfo"]["max_idx_id"] = 1.into();
        let mut prepared = before.clone();
        let changes =
            crate::catalog::plan(&mut prepared, &before.filter.compile().unwrap(), &job, 100)
                .unwrap();
        assert_eq!(changes.len(), 1);
        let prior = prepared.tables[0].table().unwrap();
        assert_eq!(prior.fingerprint, table.fingerprint);
        check_ddl_layout(&split, &layout, &table, &prior).unwrap();
        let error = check_ddl_changes(&split, &layout, &before, &changes).unwrap_err();
        assert!(error.is::<NotSplittable>());
        assert!(crate::retry::terminal(&error));
        assert_eq!(
            crate::server::running_error_code(&error),
            "CDC:ErrChangefeedUnretryable"
        );
        assert!(error.to_string().contains("ErrTableAfterNotSplitable"));
        let wire = serde_json::to_vec(&crate::dispatcher::failure_value(&error)).unwrap();
        let remote = crate::dispatcher::remote_error(&serde_json::from_slice(&wire).unwrap());
        assert!(crate::retry::terminal(&remote));
        assert_eq!(
            crate::server::running_error_code(&remote),
            "CDC:ErrChangefeedUnretryable"
        );
    }

    #[test]
    fn merging_unequal_acknowledged_prefixes_keeps_each_old_ranges_skip_boundary() {
        let table = table();
        let key = |n| [table.prefix.clone(), vec![n]].concat();
        let (start, end) = table.spans().remove(0);
        let middle = crate::codec::comparable(&key(5));
        let left = Boundary {
            span: Span {
                table_id: table.physical[0],
                start,
                end: middle.clone(),
            },
            ts: 40,
        };
        let right = Boundary {
            span: Span {
                table_id: table.physical[0],
                start: middle,
                end,
            },
            ts: 25,
        };
        let accepts = |key, ts| {
            let row = crate::cdcpb::event::Row {
                key,
                commit_ts: ts,
                ..Default::default()
            };
            [&left, &right].iter().all(|b| b.accepts(&row))
        };
        assert!(!accepts(key(1), 40));
        assert!(accepts(key(5), 40));
        assert!(!accepts(key(5), 25));
        assert!(accepts(key(1), 41));
        assert_ne!(
            identity(table.id, "reused", &left.span),
            identity(table.id, "reused", &right.span)
        );
        let mut moved = left.clone();
        moved.ts = 100;
        assert_eq!(
            identity(table.id, "same-range", &left.span),
            identity(table.id, "same-range", &moved.span)
        );
    }
