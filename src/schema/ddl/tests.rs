    use super::*;

    #[test]
    fn actual_index_visibility_jobs_preserve_rows_keys_and_other_indexes() {
        let jobs: Vec<Value> =
            serde_json::from_str(include_str!("../../../tests/fixtures/index-visibility-jobs.json"))
                .unwrap();
        let invisible = |table: &Table, name: &str| {
            let schema: Value = serde_json::from_str(&table.fingerprint).unwrap();
            schema["index_info"]
                .as_array()
                .unwrap()
                .iter()
                .find(|index| index["idx_name"]["O"] == name)
                .unwrap()["is_invisible"]
                .as_bool()
                .unwrap()
        };
        for render_sql in [false, true] {
            let mut before =
                Table::from_value_mode(&jobs[0]["binlog"]["TableInfo"], "test", "t3", true)
                    .unwrap();
            assert!(invisible(&before, "i_idx"));
            for (job, expected) in jobs[1..].iter().zip([false, true]) {
                let ddl = Ddl::from_job_inner(job.clone(), 100, &before, render_sql).unwrap();
                assert_eq!(ddl.table.id, before.id);
                assert_eq!(ddl.table.keys, before.keys);
                assert_eq!(ddl.table.spans(), before.spans());
                assert_eq!(ddl.query, job["query"].as_str().unwrap());
                assert_eq!(invisible(&ddl.table, "i_idx"), expected);
                assert!(invisible(&ddl.table, "j_idx"));
                assert!(invisible(&ddl.table, "k_idx"));
                before = ddl.table;
            }
        }
    }

    #[test]
    fn actual_rebase_auto_id_job_preserves_keys_and_replays_the_source_statement() {
        let jobs: Vec<Value> =
            serde_json::from_str(include_str!("../../../tests/fixtures/rebase-auto-id-jobs.json"))
                .unwrap();
        let before =
            Table::from_value(&jobs[0]["binlog"]["TableInfo"], "test", "products").unwrap();
        assert_eq!(jobs[0]["binlog"]["TableInfo"]["auto_inc_id"], 0);
        for render_sql in [false, true] {
            let ddl = Ddl::from_job_inner(jobs[1].clone(), 470244170169057286, &before, render_sql)
                .unwrap();
            assert_eq!(ddl.table.id, before.id);
            assert_eq!(ddl.table.keys, before.keys);
            assert_eq!(ddl.table.primary, before.primary);
            assert_eq!(ddl.job["binlog"]["TableInfo"]["auto_inc_id"], 101);
            assert_eq!(ddl.query, "ALTER TABLE products AUTO_INCREMENT = 101;");
            assert_eq!(
                blocked_tables(&ddl.job, &[&before]).unwrap(),
                vec![("test".into(), "products".into())]
            );
        }
    }

    #[test]
    fn actual_add_primary_key_job_updates_source_and_sql_schemas() {
        let jobs: Vec<Value> =
            serde_json::from_str(include_str!("../../../tests/fixtures/add-primary-key-jobs.json"))
                .unwrap();
        let before =
            Table::from_value_mode(&jobs[0]["binlog"]["TableInfo"], "test", "TX_SQL", true)
                .unwrap();
        assert!(before.keys.is_empty());
        for render_sql in [false, true] {
            let ddl = Ddl::from_job_inner(jobs[1].clone(), 470242525030383630, &before, render_sql)
                .unwrap();
            assert_eq!(ddl.table.id, before.id);
            assert!(ddl.table.primary);
            assert_eq!(ddl.table.keys.len(), 1);
            assert_eq!(ddl.table.columns[ddl.table.keys[0].0].name, "SQL_ID");
            assert_eq!(ddl.query, jobs[1]["query"].as_str().unwrap());
            assert_eq!(
                blocked_tables(&ddl.job, &[&before]).unwrap(),
                vec![("test".into(), "TX_SQL".into())]
            );
        }
        // ADD PRIMARY KEY must replay its source statement even when another
        // column would normally select metadata-based ALTER rendering.
        let mut jobs = jobs;
        for job in &mut jobs {
            job["binlog"]["TableInfo"]["cols"][1]["type"] = serde_json::json!({
                "Tp":12,"Flag":128,"Flen":26,"Decimal":6,
                "Charset":"binary","Collate":"binary"
            });
        }
        let before =
            Table::from_value_mode(&jobs[0]["binlog"]["TableInfo"], "test", "TX_SQL", true)
                .unwrap();
        let ddl = Ddl::from_job(jobs[1].clone(), 470242525030383630, &before).unwrap();
        assert_eq!(ddl.query, jobs[1]["query"].as_str().unwrap());
        assert!(ddl.table.primary);
    }

    #[test]
    fn validation_transport_failures_preserve_cause_and_schema_drift_is_fatal() {
        let transport = sqlx::Error::Io(std::io::Error::new(
            std::io::ErrorKind::TimedOut,
            "metadata read timed out",
        ));
        let error = validation_error(
            "DDL result",
            anyhow::Error::from(transport).context("metadata"),
        );
        assert!(!error.is::<Fatal>());
        assert!(matches!(
            error.downcast_ref::<sqlx::Error>(),
            Some(sqlx::Error::Io(e)) if e.kind() == std::io::ErrorKind::TimedOut
        ));
        assert!(format!("{error:#}").contains("DDL result: metadata"));
        let pending = validation_error(
            "DDL result",
            crate::ddl_job::Pending("external job 7 still running".into()).into(),
        );
        assert!(!pending.is::<Fatal>());
        assert!(pending.is::<crate::ddl_job::Pending>());
        let error = validation_error("DDL result", anyhow::anyhow!("column type changed"));
        assert!(error.is::<Fatal>());
        assert!(error.to_string().contains("column type changed"));
    }

    #[test]
    fn ignorable_ddl_errors_match_unmodified_native_go() {
        let native: Vec<u16> =
            serde_json::from_str(include_str!("../../../tests/fixtures/shared-sql-native.json")).unwrap();
        let actual = (0..=u16::MAX)
            .filter(|n| ignorable_number(*n, false))
            .collect::<Vec<_>>();
        assert_eq!(actual, native);
        assert!(!ignorable_number(1146, false));
        assert!(ignorable_number(1146, true));
    }

    #[test]
    fn source_diagnostics_match_native_restore_without_rewriting_string_values() {
        let cases: Vec<Value> =
            serde_json::from_str(include_str!("../../../tests/fixtures/ddl-replay-native.json")).unwrap();
        for case in cases {
            let job = serde_json::json!({"type":case["kind"],"query":case["sql"]});
            assert_eq!(
                source_query(&job).unwrap(),
                case["restored"].as_str().unwrap(),
                "{}",
                case["sql"]
            );
        }
    }

    #[test]
    fn async_ddl_dependencies_keep_old_names_and_resolve_like_shared_schema() {
        let table =
            Table::from_value(&fixture()["binlog"]["TableInfo"], "Source", "items").unwrap();
        for kind in [7, 11, 14, 42, 47, 61] {
            assert_eq!(
                blocked_tables(
                    &serde_json::json!({"type":kind,"schema_name":"New","table_name":"renamed"}),
                    &[&table]
                )
                .unwrap(),
                vec![("Source".into(), "items".into())]
            );
        }
        for (query, expected) in [
            ("CREATE TABLE target LIKE `src`.`items`", ("src", "items")),
            ("CREATE TABLE target LIKE items", ("Source", "items")),
            (
                "CREATE TABLE target (LIKE `s``rc`.`li.ke`)",
                ("s`rc", "li.ke"),
            ),
        ] {
            let job = serde_json::json!({"type":3,"query":query,"schema_name":"Dest","involving_schema_info":[{"database":"Dest","table":"items","mode":0},{"database":"Source","table":"items","mode":1}]});
            assert_eq!(
                blocked_tables(&job, &[]).unwrap(),
                vec![(expected.0.into(), expected.1.into())]
            );
        }
        let fallback = serde_json::json!({"type":3,"schema_name":"Default","query":"CREATE TABLE target LIKE items"});
        assert_eq!(
            blocked_tables(&fallback, &[]).unwrap(),
            vec![("Default".into(), "items".into())]
        );
    }

    #[test]
    fn source_create_like_qualifies_shared_reference_before_target_routing() {
        for (query, source, expected) in [
            (
                "CREATE TABLE `extra`.`copy` LIKE users",
                "source",
                "CREATE TABLE `extra`.`copy` LIKE `source`.users",
            ),
            (
                "CREATE TABLE copy (LIKE `u``sers`)",
                "源库",
                "CREATE TABLE copy (LIKE `源库`.`u``sers`)",
            ),
            (
                "/* 源注释 */ CREATE TABLE copy\nLIKE /* 保留 */ users; -- 原样",
                "源`库",
                "/* 源注释 */ CREATE TABLE copy\nLIKE /* 保留 */ `源``库`.users; -- 原样",
            ),
            (
                "CREATE TABLE copy LIKE `source`.`users`",
                "ignored",
                "CREATE TABLE copy LIKE `source`.`users`",
            ),
            (
                "CREATE TABLE copy LIKE users",
                "extra",
                "CREATE TABLE copy LIKE users",
            ),
        ] {
            let name = if query.contains("u``sers") {
                "u`sers"
            } else {
                "users"
            };
            let job = serde_json::json!({"type":3,"schema_name":"extra","query":query,
                "involving_schema_info":[{"database":"extra","table":name,"mode":0},
                    {"database":source,"table":name,"mode":1}]});
            assert_eq!(source_create_query(&job).unwrap(), expected);
        }
        let job = serde_json::json!({"type":3,"schema_name":"source_extra_db",
            "query":"CREATE TABLE `source_extra_db`.`external_users_from_default` LIKE `users`",
            "involving_schema_info":[{"database":"source_extra_db","table":"external_users_from_default","mode":0},
              {"database":"source_db","table":"users","mode":1}]});
        let rules = crate::table_route::Spec::from_replica(&serde_json::json!({"sink":{"dispatchers":[
          {"matcher":["source_db.*"],"target-schema":"target_db","target-table":"{table}_routed"},
          {"matcher":["source_extra_db.*"],"target-schema":"target_extra_db","target-table":"{table}_routed"}
        ]}})).unwrap();
        let projected = rules
            .compile()
            .unwrap()
            .rewrite_ddl(&source_create_query(&job).unwrap(), "source_extra_db", 3)
            .unwrap();
        assert_eq!(projected, "CREATE TABLE `target_extra_db`.`external_users_from_default_routed` LIKE `target_db`.`users_routed`");
        let mut ambiguous = job.clone();
        ambiguous["involving_schema_info"]
            .as_array_mut()
            .unwrap()
            .push(serde_json::json!({"database":"other","table":"users","mode":1}));
        assert!(source_create_query(&ambiguous).is_err());
    }

    #[test]
    fn ordinary_create_does_not_parse_tidb_extensions_or_expression_like_as_a_dependency() {
        for query in [
            "CREATE TABLE target (n INT, g INT AS (n LIKE 'a%'))",
            "CREATE TABLE target (v VECTOR(3)) /*T![clustered_index] CLUSTERED */",
            "CREATE TABLE target AS SELECT * FROM source WHERE n LIKE 'a%'",
        ] {
            assert!(blocked_tables(
                &serde_json::json!({"type":3,"schema_name":"db","query":query}),
                &[]
            )
            .unwrap()
            .is_empty());
        }
        assert!(blocked_tables(
            &serde_json::json!({"type":3,"query":"CREATE TABLE x LIKE ?"}),
            &[]
        )
        .is_err());
    }

    #[test]
    fn completed_generated_jobs_preserve_definitions_through_history() {
        let fixtures: Value =
            serde_json::from_str(include_str!("../../../tests/fixtures/generated-jobs.json")).unwrap();
        let mut table = Table::absent("test", "generated_fixture");
        for job in fixtures["jobs"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|j| j["table_name"] == "generated_fixture")
        {
            assert!(relevant(job, &table));
            let ddl = Ddl::from_job(job.clone(), 100, &table).unwrap();
            let saved: Value = serde_json::from_str(&ddl.table.fingerprint).unwrap();
            table = Table::from_value(&saved, "test", "generated_fixture").unwrap();
            assert!(table.create_sql(0).unwrap().contains("GENERATED ALWAYS AS"));
        }
        let g = table.columns.iter().find(|c| c.name == "g").unwrap();
        assert!(g.virtual_generated());
        assert_eq!(
            crate::expression::parse(g.generated_expr()).unwrap(),
            crate::expression::parse("(n+1)*2").unwrap()
        );
        assert!(table
            .columns
            .iter()
            .any(|c| c.name == "addv" && c.virtual_generated()));
        let job = fixtures["jobs"]
            .as_array()
            .unwrap()
            .iter()
            .find(|j| j["table_name"] == "mysql_gen_mode")
            .unwrap();
        let old = Table::absent("test", "mysql_gen_mode");
        let ddl = Ddl::from_job(job.clone(), 101, &old).unwrap();
        assert_ne!(ddl.job["sql_mode"].as_u64().unwrap() & (1 << 20), 0);
        assert_eq!(ddl.sql_mode & (1 << 20), 0);
        let replay = Ddl::from_job(ddl.job.clone(), 101, &old).unwrap();
        assert_eq!(replay.sql_mode, ddl.sql_mode);
        assert_eq!(replay.query, ddl.query);
    }

    #[test]
    fn real_partition_jobs_switch_physical_spans_even_when_logical_id_stays() {
        let fixtures: Value =
            serde_json::from_str(include_str!("../../../tests/fixtures/partition-jobs.json")).unwrap();
        let mut table = Table::absent("test", "partition_fixture");
        for job in fixtures["jobs"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|j| j["table_name"] == "partition_fixture")
        {
            assert!(relevant(job, &table));
            let previous = table.physical.clone();
            let id = table.id;
            let ddl = Ddl::from_job(job.clone(), 100, &table).unwrap();
            let kind = job["type"].as_u64().unwrap();
            if matches!(kind, 19 | 20 | 23 | 64) {
                assert_eq!(ddl.table.id, id);
                assert_ne!(ddl.table.physical, previous);
            }
            if matches!(kind, 71 | 72) {
                assert_ne!(ddl.table.id, id);
            }
            table = ddl.table;
        }
        assert_eq!(table.physical.len(), 2); // HASH after COALESCE.
    }
    fn fixture() -> Value {
        serde_json::from_str(include_str!("../../../tests/fixtures/add-column-job.json")).unwrap()
    }

    fn ttl_fixture() -> Value {
        let mut info = fixture()["binlog"]["TableInfo"].clone();
        info["cols"].as_array_mut().unwrap().truncate(2);
        info["cols"][1]["name"] = serde_json::json!({"O":"created","L":"created"});
        info["cols"][1]["type"] = serde_json::json!({
            "Tp":12,"Flag":0,"Flen":19,"Decimal":0,
            "Charset":"binary","Collate":"binary"
        });
        info["ttl_info"] = serde_json::json!({"column":{"O":"created","L":"created"},
            "interval_expr":"1","interval_time_unit":5,"enable":true,"job_interval":"7h"});
        info
    }

    #[test]
    fn source_create_ttl_projection_preserves_native_definition_and_original_job() {
        let info = ttl_fixture();
        for kind in [3, 60] {
            let job = serde_json::json!({"type":kind,"schema_name":"test",
                "query":"CREATE TABLE items(id BIGINT PRIMARY KEY,created DATETIME) TTL=created + INTERVAL 1 DAY TTL_ENABLE='ON' TTL_JOB_INTERVAL='7h'",
                "binlog":{"TableInfo":info,"MultipleTableInfos":[info]}});
            let ddl =
                Ddl::from_source_job(job.clone(), 100, &Table::absent("test", "items")).unwrap();
            assert_eq!(ddl.job, job, "source job remains available for recovery");
            assert_eq!(
                serde_json::from_str::<Value>(&ddl.table.fingerprint).unwrap()["ttl_info"],
                info["ttl_info"]
            );
            crate::ttl::validate(&info, "TiDB", &ddl.query).unwrap();
            assert!(ddl.query.starts_with("CREATE TABLE `test`.`items`"));
            assert!(ddl.query.contains("TTL_ENABLE='OFF'"));
            assert!(ddl.query.contains("TTL_JOB_INTERVAL='7h'"));
        }
        let mut ordinary = info;
        ordinary["ttl_info"] = Value::Null;
        let query = "CREATE TABLE items(id BIGINT PRIMARY KEY, note TEXT COMMENT 'TTL_ENABLE=ON')";
        let job = serde_json::json!({"type":3,"schema_name":"test","query":query,
            "binlog":{"TableInfo":ordinary}});
        assert_eq!(
            Ddl::from_source_job(job, 100, &Table::absent("test", "items"))
                .unwrap()
                .query,
            query
        );
    }

    #[test]
    fn source_alter_ttl_projection_cannot_enable_downstream_expiration() {
        let info = ttl_fixture();
        let mut before = info.clone();
        before["ttl_info"] = Value::Null;
        let mut table = Table::from_value(&before, "test", "items").unwrap();
        for query in [
            "ALTER TABLE items TTL=created + INTERVAL 1 DAY",
            "ALTER TABLE items TTL_ENABLE='ON'",
            "ALTER TABLE items TTL_JOB_INTERVAL='7h'",
        ] {
            let job = serde_json::json!({"type":65,"query":query,"binlog":{"TableInfo":info}});
            let ddl = Ddl::from_source_job(job.clone(), 100, &table).unwrap();
            assert_eq!(ddl.job, job);
            crate::ttl::validate(&info, "TiDB", &ddl.query).unwrap();
            assert!(ddl.query.starts_with("ALTER TABLE `test`.`items`"));
            assert!(ddl.query.contains("TTL_ENABLE='OFF'"));
            assert!(ddl.query.contains("TTL_JOB_INTERVAL='7h'"));
            table = ddl.table;
        }
        let job = serde_json::json!({"type":67,"query":"ALTER TABLE items REMOVE TTL",
            "binlog":{"TableInfo":before}});
        let ddl = Ddl::from_source_job(job.clone(), 101, &table).unwrap();
        assert_eq!(ddl.job, job);
        assert_eq!(
            ddl.query,
            "ALTER TABLE `test`.`items` /*T![ttl] REMOVE TTL */"
        );
        assert!(
            serde_json::from_str::<Value>(&ddl.table.fingerprint).unwrap()["ttl_info"].is_null()
        );
    }

    fn row(job: &Value) -> Row {
        let data = job.to_string();
        let mut value = vec![128, 0, 1, 0, 0, 0, 5];
        value.extend_from_slice(&(data.len() as u16).to_le_bytes());
        value.extend_from_slice(data.as_bytes());
        Row {
            commit_ts: 100,
            op_type: 1,
            value,
            ..Row::default()
        }
    }

    #[test]
    fn timestamp_column_ddl_uses_utc_metadata_and_preserves_on_update() {
        let fixture: Value =
            serde_json::from_str(include_str!("../../../tests/fixtures/temporal-rows.json")).unwrap();
        let mut old = fixture["table_info"].clone();
        old["cols"].as_array_mut().unwrap().pop();
        let table = Table::from_value(&old, "test", "temporal_fixture").unwrap();
        let add = Ddl::from_job(fixture["jobs"]["5"].clone(), 100, &table).unwrap();
        assert!(add.query.contains(
            "ADD COLUMN `added` timestamp(6) NOT NULL DEFAULT '2002-03-03 21:06:07.123456'"
        ));
        assert!(!add.query.contains("CHANGE COLUMN `created`"));
        assert!(add
            .table
            .create_sql(0)
            .unwrap()
            .contains("DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6)"));
        let change = Ddl::from_job(fixture["jobs"]["15"].clone(), 200, &add.table).unwrap();
        assert!(change
            .query
            .contains("DEFAULT '2003-04-04 22:07:08.654321'"));
        let mut job = fixture["jobs"]["15"].clone();
        job["type"] = Value::from(12);
        job["binlog"]["TableInfo"]["cols"][3]["type"]["Tp"] = Value::from(12);
        assert!(Ddl::from_job(job, 300, &change.table).is_err());
    }

    #[test]
    fn temporal_reorg_keeps_data_when_modify_changes_the_column_id() {
        let fixture: Value =
            serde_json::from_str(include_str!("../../../tests/fixtures/temporal-rows.json")).unwrap();
        let mut job = fixture["jobs"]["12"].clone();
        let mut schema = job["binlog"]["TableInfo"].clone();
        let cols = schema["cols"].as_array_mut().unwrap();
        let mut col = cols.remove(2);
        col["id"] = Value::from(5);
        col["name"] = serde_json::json!({"O":"duration","L":"duration"});
        col["type"]["Decimal"] = Value::from(6);
        cols.insert(5, col);
        let old = Table::from_value(&schema, "test", "temporal_items").unwrap();
        for _ in 0..2 {
            let ddl = Ddl::from_job(job.clone(), 100, &old).unwrap();
            assert!(ddl
                .query
                .contains("CHANGE COLUMN `duration` `span` time(3) NULL AFTER `d`"));
            assert!(!ddl.query.contains("DROP COLUMN"));
            assert_eq!(ddl.table.columns[2].id, 11);
            job["raw_args"] = serde_json::json!([
                job["raw_args"]["column"],
                job["raw_args"]["old_column_name"]
            ]);
        }
        job["raw_args"] = Value::Null;
        assert!(Ddl::from_job(job, 100, &old).is_err());
    }

    #[test]
    fn parses_only_successful_target_jobs_and_retains_event_commit_ts() {
        let mut job = fixture();
        let table = Table::from_value(&job["binlog"]["TableInfo"], "test", "items").unwrap();
        let mut jobs_schema = job["binlog"]["TableInfo"].clone();
        jobs_schema["cols"][1]["name"]["O"] = Value::from("job_meta");
        jobs_schema["cols"][1]["id"] = Value::from(5);
        let jobs = Table::from_value(&jobs_schema, "mysql", "tidb_ddl_job").unwrap();
        for state in [0, 1, 2, 3, 5, 6] {
            job["state"] = Value::from(state);
            assert!(Ddl::parse(&row(&job), &jobs, &table).unwrap().is_none());
        }
        job["state"] = Value::from(4);
        let ddl = Ddl::parse(&row(&job), &jobs, &table).unwrap().unwrap();
        assert_eq!(ddl.ts, 100); // Binlog FinishedTS is zero at the Done transition.
        assert_eq!(ddl.table.columns.len(), 3);
        job["table_id"] = Value::from(999);
        assert!(Ddl::parse(&row(&job), &jobs, &table).unwrap().is_none());
        let mut delete = row(&Value::Null);
        delete.op_type = 2;
        assert!(Ddl::parse(&delete, &jobs, &table).unwrap().is_none());
    }

    #[test]
    fn unsupported_or_partially_supported_multi_schema_jobs_fail() {
        let mut job = fixture();
        let table = Table::from_value(&job["binlog"]["TableInfo"], "test", "items").unwrap();
        job["type"] = Value::from(34);
        assert!(Ddl::from_job(job.clone(), 100, &table).is_err());
        job["type"] = Value::from(61);
        job["multi_schema_info"] = serde_json::json!({"sub_jobs":[{"type":5},{"type":6}]});
        assert!(Ddl::from_job(job.clone(), 100, &table).is_ok());
        job["multi_schema_info"]["sub_jobs"][1]["type"] = Value::from(34);
        assert!(Ddl::from_job(job, 100, &table).is_err());
    }

    #[test]
    fn sql_mode_preserves_ddl_parsing_flags_without_obsolete_user_mode() {
        assert_eq!(
            sql_mode((1 << 2) | (1 << 20) | (1 << 28)),
            "ANSI_QUOTES,NO_BACKSLASH_ESCAPES"
        );
        assert_eq!(sql_mode(0), "");
        assert!(sql_mode(1436549152).contains("STRICT_TRANS_TABLES"));
    }

    #[test]
    fn real_lifecycle_jobs_follow_identity_and_scope_multi_table_rename() {
        let jobs: Vec<Value> =
            serde_json::from_str(include_str!("../../../tests/fixtures/table-lifecycle-jobs.json"))
                .unwrap();
        let mut internal = jobs[0]["binlog"]["TableInfo"].clone();
        internal["cols"][1]["name"]["O"] = Value::from("job_meta");
        internal["cols"][1]["id"] = Value::from(5);
        let internal = Table::from_value(&internal, "mysql", "tidb_ddl_job").unwrap();
        let mut state = Table::absent("test", "life");
        let expected = [
            (114, "test", "life"),
            (114, "life_dest", "renamed"),
            (117, "life_dest", "renamed"),
            (0, "life_dest", "renamed"),
            (120, "life_dest", "renamed"),
            (120, "life_dest", "final"),
        ];
        for (job, (id, db, name)) in jobs.iter().zip(expected) {
            let ddl = Ddl::parse(&row(job), &internal, &state).unwrap().unwrap();
            assert_eq!(
                (ddl.table.id, ddl.table.db.as_str(), ddl.table.name.as_str()),
                (id, db, name)
            );
            if job["type"] == 47 {
                // This real job's TableID=122 is another table. Replay only our
                // table 120, not the unrelated rename in the original SQL.
                assert_ne!(job["table_id"].as_i64(), Some(state.id));
                assert_eq!(
                    ddl.query,
                    "RENAME TABLE `life_dest`.`renamed` TO `life_dest`.`final`"
                );
                assert!(!ddl.query.contains("other"));
            }
            state = ddl.table;
            state = Table::from_value(
                &serde_json::from_str(&state.fingerprint).unwrap(),
                "wrong",
                "wrong",
            )
            .unwrap();
            assert_eq!((state.db.as_str(), state.name.as_str()), (db, name));
            if !state.present() {
                assert!(!state.matches_key(b"any key"));
            }
        }
        assert!(Ddl::parse(&row(&jobs[0]), &internal, &state)
            .unwrap()
            .is_none());
    }
