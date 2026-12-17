    use super::*;
    #[test]
    fn scans_only_phases_needed_by_accepted_rows() {
        use crate::{cdcpb::event::Row as Raw, delivery::Plan};
        let insert = Raw {
            op_type: 1,
            ..Default::default()
        };
        let update = Raw {
            old_value: vec![1],
            ..insert.clone()
        };
        let delete = Raw {
            op_type: 2,
            ..update.clone()
        };
        let first = [true, false, false];
        let middle = [false, true, false];
        let last = [false, false, true];
        let both = [true, false, true];
        let none = [false; 3];
        for (row, plan, grouped, single, sweep) in [
            (&insert, Plan::ORIGINAL, last, first, last),
            (&update, Plan::ORIGINAL, middle, first, both),
            (&delete, Plan::ORIGINAL, first, first, first),
            (&update, Plan::split(true, false), first, first, first),
            (&update, Plan::split(false, true), last, last, last),
            (&update, Plan::split(true, true), both, both, both),
            (&update, Plan::SKIP, none, none, none),
        ] {
            let mut phases = PhasePlan::default();
            phases.observe(row, plan);
            assert_eq!(phases.required(true, false), grouped);
            assert_eq!(phases.required(false, false), single);
            assert_eq!(phases.required(false, true), sweep);
            assert_eq!(phases.required(true, true), sweep);
        }
        let mut mixed = PhasePlan::default();
        mixed.observe(&update, Plan::ORIGINAL);
        mixed.observe(&update, Plan::split(true, true));
        assert_eq!(mixed.required(true, false), [true; 3]);
        assert_eq!(mixed.count, 3);
    }

    fn fixture() -> Value {
        serde_json::from_str(include_str!("../../../../tests/fixtures/sql-batch-native.json")).unwrap()
    }
    fn canonical(sql: &str) -> String {
        sql.chars().filter(|c| !c.is_ascii_whitespace()).collect()
    }
    #[tokio::test]
    #[ignore = "requires VECTOR_CASE_TEST_TARGET pointing to a real TiDB"]
    async fn vector_case_payloads_keep_the_server_vector_type() {
        use sqlx::Connection;
        let target = std::env::var("VECTOR_CASE_TEST_TARGET").expect("VECTOR_CASE_TEST_TARGET");
        let uri = crate::sql_sink::driver_uri(&crate::sql_sink::connection_uri(&target).unwrap())
            .unwrap();
        let mut down = sqlx::MySqlConnection::connect(&uri).await.unwrap();
        crate::configure_session(&mut down).await.unwrap();
        sqlx::query("SELECT TIDB_VERSION()")
            .execute(&mut down)
            .await
            .unwrap();
        let database = format!("rust_vector_case_{}", uuid::Uuid::new_v4().simple());
        sqlx::query(&format!("CREATE DATABASE `{database}`"))
            .execute(&mut down)
            .await
            .unwrap();
        let result: Result<()> = async {
            let mut schema = fixture()["tables"]["pk"].clone();
            for (index, dimension) in [(1, 3), (2, -1)] {
                let field = &mut schema["cols"][index]["type"];
                field["Tp"] = 225.into();
                field["Flen"] = dimension.into();
                field["Decimal"] = (-1).into();
            }
            let table = Table::from_value(&schema, &database, "typed")?;
            sqlx::query(&format!(
                "CREATE TABLE {}(id BIGINT PRIMARY KEY,u VECTOR(3),v VECTOR)",
                table.target_qualified()
            ))
            .execute(&mut down)
            .await?;
            sqlx::query(&format!(
                "INSERT INTO {} VALUES(1,'[1,2,3]','[1]'),(2,'[3,2,1]','[2]')",
                table.target_qualified()
            ))
            .execute(&mut down)
            .await?;
            let row = |id: &str, u: &str, v: &str| Row {
                keys: vec![id.into()],
                values: vec![id.into(), u.into(), v.into()],
                audit: None,
            };
            let query = statement(
                &table,
                &[row("1", "'[-3,-2,-1]'", "NULL")],
                Kind::Update,
                false,
                true,
            )?;
            sqlx::query(&query).execute(&mut down).await?;
            let value: (String, Option<String>) = sqlx::query_as(&format!(
                "SELECT VEC_AS_TEXT(u),VEC_AS_TEXT(v) FROM {} WHERE id=1",
                table.target_qualified()
            ))
            .fetch_one(&mut down)
            .await?;
            ensure!(
                value == ("[-3,-2,-1]".into(), None),
                "all-NULL VECTOR CASE result: {value:?}"
            );
            let query = statement(
                &table,
                &[
                    row("1", "NULL", "NULL"),
                    row("2", "'[4,5,6]'", "'[-0,0.01]'"),
                ],
                Kind::Update,
                false,
                true,
            )?;
            sqlx::query(&query).execute(&mut down).await?;
            let value: Vec<(i64, Option<String>, Option<String>)> = sqlx::query_as(&format!(
                "SELECT id,VEC_AS_TEXT(u),VEC_AS_TEXT(v) FROM {} ORDER BY id",
                table.target_qualified()
            ))
            .fetch_all(&mut down)
            .await?;
            ensure!(
                value
                    == vec![
                        (1, None, None),
                        (2, Some("[4,5,6]".into()), Some("[-0,0.01]".into()))
                    ],
                "mixed VECTOR CASE result: {value:?}"
            );
            Ok(())
        }
        .await;
        let cleanup = sqlx::query(&format!("DROP DATABASE `{database}`"))
            .execute(&mut down)
            .await;
        result.unwrap();
        cleanup.unwrap();
    }
    #[test]
    fn native_single_event_eligibility_and_all_grouped_sql() {
        let fixture = fixture();
        let mut checked = 0;
        for value in fixture["writer"].as_array().unwrap() {
            let table = Table::from_value_mode(
                &fixture["tables"][value["mode"].as_str().unwrap()],
                "test",
                "items",
                true,
            )
            .unwrap();
            let spec = Spec {
                enabled: value["enabled"].as_bool().unwrap(),
                max_rows: value["limit"].as_u64().unwrap() as usize,
                max_updates: value["limit"].as_u64().unwrap() as usize,
                update_size: value["size"].as_u64().unwrap() as usize,
                where_v2: value["where"] == "v2",
            };
            let raw = value["rows"].as_array().unwrap();
            assert_eq!(
                spec.eligible(&table, raw.len() as u64),
                value["eligible"].as_bool().unwrap(),
                "{value}"
            );
            if value["eligible"] != true {
                continue;
            }
            let mut actual = Vec::new();
            for (name, kind) in [
                ("delete", Kind::Delete),
                ("update", Kind::Update),
                ("insert", Kind::Insert),
            ] {
                let rows = raw
                    .iter()
                    .filter(|row| row["kind"] == name)
                    .map(|row| {
                        let literals = |key| {
                            row[key].as_array().map_or_else(Vec::new, |vs| {
                                vs.iter().map(Value::to_string).collect()
                            })
                        };
                        let pre: Vec<String> = literals("pre");
                        Row {
                            keys: if kind == Kind::Insert {
                                Vec::new()
                            } else {
                                table.key_literals(&pre).unwrap()
                            },
                            values: literals("post"),
                            audit: None,
                        }
                    })
                    .collect::<Vec<_>>();
                for rows in rows.chunks(spec.limit(kind)) {
                    if kind == Kind::Update && (value["tidb"] != true || spec.update_size == 0) {
                        for row in rows {
                            actual.push(table.update_sql(&row.values, &row.keys).unwrap());
                        }
                    } else {
                        actual.push(
                            statement(&table, rows, kind, value["safe"] == true, spec.where_v2)
                                .unwrap(),
                        );
                    }
                }
            }
            let expected = value["sql"]
                .as_array()
                .unwrap()
                .iter()
                .map(|sql| canonical(sql.as_str().unwrap()))
                .collect::<Vec<_>>();
            assert_eq!(
                actual.iter().map(|sql| canonical(sql)).collect::<Vec<_>>(),
                expected,
                "{value}"
            );
            checked += 1;
        }
        assert_eq!(checked, 288);
    }
    #[test]
    fn native_uri_and_replica_precedence_keep_distinct_clamping_rules() {
        for value in fixture()["config"].as_array().unwrap() {
            let result = project(value["uri"].as_str().unwrap(), &value["replica"])
                .and_then(|uri| Spec::parse(&uri));
            assert_eq!(
                result.is_err(),
                value.get("error").is_some(),
                "{value}: {result:?}"
            );
            if let Ok(spec) = result {
                assert_eq!(
                    spec,
                    Spec {
                        enabled: value["enabled"].as_bool().unwrap(),
                        max_rows: value["max_rows"].as_u64().unwrap() as usize,
                        max_updates: value["max_updates"].as_u64().unwrap() as usize,
                        update_size: value["update_size"].as_u64().unwrap() as usize,
                        where_v2: value["where_v2"].as_bool().unwrap()
                    },
                    "{value}"
                );
            }
        }
    }
    #[test]
    fn native_tuple_where_falls_back_to_null_safe_predicates() {
        let fixture = fixture();
        let table = Table::from_value(&fixture["tables"]["pk"], "test", "items").unwrap();
        let rows = vec![
            Row {
                keys: vec!["NULL".into()],
                values: vec!["NULL".into(), "201".into(), "202".into()],
                audit: None,
            },
            Row {
                keys: vec!["2".into()],
                values: vec!["2".into(), "202".into(), "203".into()],
                audit: None,
            },
        ];
        for value in fixture["null_where"].as_array().unwrap() {
            let kind = if value["kind"] == "delete" {
                Kind::Delete
            } else {
                Kind::Update
            };
            assert_eq!(
                canonical(&statement(&table, &rows, kind, false, value["where"] == "v2").unwrap()),
                canonical(value["sql"].as_str().unwrap())
            );
        }
    }
    #[tokio::test]
    async fn typed_native_batch_config_is_projected_from_json_and_toml() {
        let uri = "mysql://root@localhost/?max-txn-row=4";
        let input = serde_json::json!({"sink_uri":uri,"replica_config":{"sink":{"mysql_config":{"max_txn_row":3,"max_multi_update_row_count":2,"max_multi_update_row_size":0,"enable_batch_dml":false}}}});
        let bound = crate::config_binding::bind(&serde_json::to_vec(&input).unwrap()).unwrap();
        let prepared = crate::replica_validation::prepare(&bound, |_| async { Ok(()) })
            .await
            .unwrap();
        crate::native_create::runtime_guard(&prepared.replica, uri)
            .await
            .unwrap();
        let expected = Spec {
            enabled: false,
            max_rows: 4,
            max_updates: 2,
            update_size: 0,
            where_v2: true,
        };
        let projected = project(uri, &prepared.replica).unwrap();
        assert_eq!(Spec::parse(&projected).unwrap(), expected);
        assert!(!crate::sql_sink::driver_uri(&projected)
            .unwrap()
            .contains("__ticdc_rs_mysql_"));
        let toml=crate::native_toml::replica("[sink.mysql-config]\nmax-txn-row=3\nmax-multi-update-row=2\nmax-multi-update-row-size=0\nenable-batch-dml=false\n").unwrap();
        assert_eq!(
            Spec::parse(&project(uri, &toml).unwrap()).unwrap(),
            expected
        );
        let mut unsupported = prepared.replica.clone();
        unsupported["sink"]["mysql_config"]["time_zone"] = serde_json::json!("Asia/Shanghai");
        assert!(crate::native_create::runtime_guard(&unsupported, uri)
            .await
            .is_err());
    }
    #[test]
    fn writer_option_updates_preserve_the_existing_sql_connection() {
        let replica = serde_json::json!({});
        let old = "mysql://root@localhost:4000/?batch-dml-enable=true";
        let changed = update_uri(
            old,
            "mysql://root@localhost:4000/?batch-dml-enable=false&max-txn-row=3",
            &replica,
        )
        .unwrap();
        let spec = Spec::parse(&changed).unwrap();
        assert!(!spec.enabled);
        assert_eq!(spec.max_rows, 3);
        for new in [
            "mysql://root@localhost:4001/",
            "mysql://different@localhost:4000/",
            "kafka://localhost:9092/topic",
        ] {
            assert!(update_uri(old, new, &replica).is_err(), "{new}");
        }
    }
