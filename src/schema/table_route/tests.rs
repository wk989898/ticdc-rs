use super::*;
use serde_json::{json, Value};

fn code<T>(result: &Result<T>) -> String {
    result
        .as_ref()
        .err()
        .map_or(String::new(), |e| format!("CDC:{}", e.code))
}

#[test]
fn persisted_spec_canonicalizes_empty_routes_and_retains_only_table_rules() {
    assert_eq!(Spec::from_replica(&json!({"case_sensitive":true,"sink":{"dispatchers":[{"matcher":["invalid"],"topic":"ignored"}]}})).unwrap(), Spec::default());
    let spec = Spec::from_replica(&json!({"case_sensitive":true,"sink":{"dispatchers":[{"matcher":["src.*"],"target-schema":"dst","target-table":"{table}_r"},{"matcher":["*.*"],"topic":"other"}]}})).unwrap();
    assert!(spec.case_sensitive);
    assert_eq!(spec.rules.len(), 1);
    let restored: Spec = serde_json::from_slice(&serde_json::to_vec(&spec).unwrap()).unwrap();
    assert_eq!(restored, spec);
    assert_eq!(
        restored.compile().unwrap().route("src", "a").unwrap(),
        Name::new("dst", "a_r")
    );
    assert_eq!(
        restored.compile().unwrap().route("SRC", "a").unwrap(),
        Name::new("SRC", "a")
    );
    assert!(Spec::from_replica(
        &json!({"sink":{"dispatchers":[{"matcher":["invalid"],"target-schema":"dst"}]}})
    )
    .is_err());
}

#[test]
fn routed_foreign_keys_preserve_source_metadata_and_restore_target_references() {
    let fixture: Value =
        serde_json::from_str(include_str!("../../../tests/fixtures/sql-batch-native.json")).unwrap();
    let mut schema = fixture["tables"]["pk"].clone();
    schema["fk_info"] = json!([{"state":5,"fk_name":{"O":"fk_parent"},"cols":[{"O":"id"}],"ref_cols":[{"O":"id"}],"ref_schema":{"O":"src","L":"src"},"ref_table":{"O":"parent","L":"parent"},"on_delete":2,"on_update":3}]);
    let original = crate::codec::Table::from_value(&schema, "other", "child").unwrap();
    let router = Router::compile(
        &[RuleSpec {
            matcher: vec!["src.*".into()],
            target_schema: "dst".into(),
            target_table: "{table}_r".into(),
        }],
        true,
    )
    .unwrap();
    let mut routed = original.clone();
    router.project_table(&mut routed).unwrap();
    assert_eq!(
        routed.qualified,
        routed.target_qualified(),
        "unrouted primary table changed"
    );
    let stored: Value = serde_json::from_str(&routed.fingerprint).unwrap();
    assert_eq!(stored["fk_info"], schema["fk_info"]);
    assert_eq!(
        stored["ticdc_rs_target_fk_info"][0]["ref_schema"]["O"],
        "dst"
    );
    let restored = crate::codec::Table::from_value(&stored, "", "").unwrap();
    assert!(restored
        .create_sql(0)
        .unwrap()
        .contains("REFERENCES `dst`.`parent_r`"));
    assert!(original
        .create_sql(0)
        .unwrap()
        .contains("REFERENCES `src`.`parent`"));
    assert_eq!(
        restored.source_table().unwrap().fingerprint,
        original.fingerprint
    );
    let mut corrupt = stored;
    corrupt["ticdc_rs_target_fk_info"][0]["cols"] = json!([{"O":"different_column"}]);
    assert!(crate::codec::Table::from_value(&corrupt, "", "").is_err());
}

#[test]
fn native_ddl_table_references_errors_and_identifier_spans() {
    let cases: Vec<Value> = serde_json::from_str(include_str!(
        "../../../tests/fixtures/table-route-ddl-native.json"
    ))
    .unwrap();
    let mut checked = 0;
    for case in &cases {
        let input = &case["input"];
        let rules: Vec<RuleSpec> = serde_json::from_value(input["rules"].clone()).unwrap();
        let router = Router::compile(&rules, input["case_sensitive"].as_bool().unwrap()).unwrap();
        let query = input["query"].as_str().unwrap();
        let schema = input["schema"].as_str().unwrap();
        let actual = router.rewrite_ddl(query, schema, 0);
        assert_eq!(
            code(&actual),
            case["error"],
            "{} query={query} result={actual:?}",
            input["name"]
        );
        if let Ok(actual) = actual {
            if let Some(expected) = case.get("tables") {
                let names = ddl::names(&actual, schema)
                    .unwrap_or_else(|e| panic!("{} {actual}: {e}", input["name"]));
                let names: Vec<_> = names.iter().map(|n| [&n.schema, &n.table]).collect();
                assert_eq!(
                    serde_json::to_value(names).unwrap(),
                    *expected,
                    "{} query={actual}",
                    input["name"]
                );
            }
        }
        checked += 1;
    }
    assert_eq!(checked, 1312);
}

#[test]
fn ddl_projection_preserves_ti_db_comments_aliases_literals_and_utf8_spans() {
    let router = Router::compile(
        &[RuleSpec {
            matcher: vec!["*.*".into()],
            target_schema: "目标`库".into(),
            target_table: "{table}_r".into(),
        }],
        true,
    )
    .unwrap();
    let query = "/* src.a;原样 */ CREATE TABLE `源`.`表``名` (id INT PRIMARY KEY /*T![clustered_index] NONCLUSTERED */, note VARCHAR(32) DEFAULT 'src.a;源.表') /*T![ttl] TTL_ENABLE='OFF' */";
    let routed = router.rewrite_ddl(query, "源", 3).unwrap();
    assert_eq!(
        routed,
        query.replace("`源`.`表``名`", "`目标``库`.`表``名_r`")
    );
    let view =
        "CREATE VIEW `src`.`v` AS SELECT `src`.`a`.`id`, alias.id, 'src.a' FROM `src`.`a` AS alias";
    assert_eq!(router.rewrite_ddl(view, "src", 21).unwrap(), "CREATE VIEW `目标``库`.`v_r` AS SELECT `目标``库`.`a_r`.`id`, alias.id, 'src.a' FROM `目标``库`.`a_r` AS alias");
    for kind in [230, 231] {
        assert_eq!(
            router
                .rewrite_ddl("not parsed", "src", kind)
                .unwrap_err()
                .code,
            "ErrTableRoutingFailed"
        );
    }
}

#[test]
fn pinned_native_routing_names_and_atomic_registry_transitions() {
    let cases: Vec<Value> =
        serde_json::from_str(include_str!("../../../tests/fixtures/table-route-native.json")).unwrap();
    let (mut routes, mut transitions) = (0, 0);
    for case in &cases {
        let input = &case["input"];
        let rules: Vec<RuleSpec> = serde_json::from_value(input["rules"].clone()).unwrap();
        let router = Router::compile(&rules, input["case_sensitive"].as_bool().unwrap());
        assert_eq!(code(&router), case["compile_error"], "{}", input["name"]);
        let Ok(router) = router else {
            continue;
        };
        for (source, expected) in input["names"]
            .as_array()
            .unwrap()
            .iter()
            .zip(case["routes"].as_array().unwrap())
        {
            let source: Name = serde_json::from_value(source.clone()).unwrap();
            let target = router.route(&source.schema, &source.table);
            assert_eq!(
                code(&target),
                expected["error"],
                "{} {source:?}",
                input["name"]
            );
            if let Ok(target) = target {
                assert_eq!(
                    serde_json::to_value(target).unwrap(),
                    expected["target"],
                    "{} {source:?}",
                    input["name"]
                );
            } else {
                assert_eq!(target.unwrap_err().to_string(), expected["message"]);
            }
            routes += 1;
        }
        let mut registry = Registry::default();
        for (step, expected) in input["transitions"]
            .as_array()
            .unwrap()
            .iter()
            .zip(case["transitions"].as_array().unwrap())
        {
            let removes: Vec<Name> = serde_json::from_value(step["removes"].clone()).unwrap();
            let adds = step["adds"]
                .as_array()
                .unwrap()
                .iter()
                .map(|pair| {
                    (
                        serde_json::from_value(pair["source"].clone()).unwrap(),
                        serde_json::from_value(pair["target"].clone()).unwrap(),
                    )
                })
                .collect::<Vec<_>>();
            let result = registry.transition(&removes, &adds, step["mutate"].as_bool().unwrap());
            assert_eq!(code(&result), expected["error"], "{} {step}", input["name"]);
            if let Err(error) = result {
                assert_eq!(error.to_string(), expected["message"]);
            }
            let mut state = registry
                .source_to_target
                .iter()
                .map(|(source, target)| {
                    [&source.schema, &source.table, &target.schema, &target.table]
                })
                .collect::<Vec<_>>();
            state.sort();
            assert_eq!(
                serde_json::to_value(state).unwrap(),
                expected["state"],
                "{} {step}",
                input["name"]
            );
            transitions += 1;
        }
    }
    assert_eq!((cases.len(), routes, transitions), (295, 24000, 3013));
}

#[test]
fn target_names_survive_schema_roundtrip_without_changing_source_rows_or_key_geometry() {
    let schema: Value = serde_json::from_str(include_str!(
        "../../../tests/fixtures/force-keyless-schema.json"
    ))
    .unwrap();
    let mut source =
        crate::codec::Table::from_value_mode(&schema, "source`db", "weak", true).unwrap();
    let original = source.clone();
    let target = Name::new("target`db", "weak_routed");
    source.set_target(target.clone()).unwrap();
    assert_eq!(
        (&source.db, &source.name, source.id),
        (&original.db, &original.name, original.id)
    );
    assert_eq!(source.physical, original.physical);
    assert_eq!(source.prefix, original.prefix);
    assert_eq!(source.spans(), original.spans());
    assert_eq!(source.qualified, original.qualified);
    assert_eq!(source.target_qualified(), "`target``db`.`weak_routed`");
    assert_eq!(original.target_qualified(), original.qualified);
    let stored: Value = serde_json::from_str(&source.fingerprint).unwrap();
    let restored = crate::codec::Table::from_value(&stored, "ignored", "ignored").unwrap();
    assert_eq!(restored.fingerprint, source.fingerprint);
    assert_eq!(restored.target_db(), target.schema);
    assert_eq!(restored.target_name(), target.table);
    assert!(restored
        .replace_prefix()
        .starts_with("REPLACE INTO `target``db`.`weak_routed`"));
    let values = vec!["NULL".into(); restored.columns.len()];
    assert!(restored
        .delete_sql(&values)
        .unwrap()
        .starts_with("DELETE FROM `target``db`.`weak_routed`"));
    source.set_target(Name::new("", "")).unwrap();
    assert_eq!(source.fingerprint, original.fingerprint);
    assert_eq!(source.target_qualified(), original.qualified);
    let mut absent = crate::codec::Table::absent("src", "gone");
    absent.set_target(Name::new("dst", "gone_routed")).unwrap();
    let absent = crate::codec::Table::from_value(
        &serde_json::from_str(&absent.fingerprint).unwrap(),
        "",
        "",
    )
    .unwrap();
    assert!(!absent.present());
    assert_eq!(absent.target_qualified(), "`dst`.`gone_routed`");
    let mut corrupted = stored;
    corrupted["ticdc_rs_target"] = json!({"schema":"dst","table":"t","unexpected":true});
    assert!(crate::codec::Table::from_value(&corrupted, "", "").is_err());
}

#[tokio::test]
#[ignore = "requires TABLE_ROUTE_TEST_TARGET real MySQL or TiDB"]
async fn real_target_names_cover_prepared_batches_weak_duplicates_switches_and_rollback() {
    use crate::{
        codec::{quote, Table},
        sql_batch::{Kind, Row},
        sql_transport::{Command, Spec, State},
    };
    use sqlx::Connection;
    let uri = std::env::var("TABLE_ROUTE_TEST_TARGET").unwrap();
    let mut down = crate::sql_sink::connect(&uri).await.unwrap();
    crate::configure_session(&mut down).await.unwrap();
    let suffix = uuid::Uuid::new_v4().simple().to_string();
    let source_db = format!("route_source_{suffix}");
    let target_db = format!("route_target_{suffix}");
    for db in [&source_db, &target_db] {
        sqlx::query(&format!("CREATE DATABASE {}", quote(db)))
            .execute(&mut down)
            .await
            .unwrap();
    }
    let mut fixture: Value =
        serde_json::from_str(include_str!("../../../tests/fixtures/sql-batch-native.json")).unwrap();
    for mode in ["pk", "weak"] {
        fixture["tables"][mode]["charset"] = "utf8mb4".into();
        fixture["tables"][mode]["collate"] = "utf8mb4_bin".into();
        for column in fixture["tables"][mode]["cols"].as_array_mut().unwrap() {
            column["type"]["Charset"] = "binary".into();
            column["type"]["Collate"] = "binary".into();
        }
        for prepared in [false, true] {
            let name = format!("{mode}_{prepared}");
            let mut table =
                Table::from_value_mode(&fixture["tables"][mode], &source_db, &name, mode == "weak")
                    .unwrap();
            // A source-name sentinel on the SQL server detects accidental
            // reads or writes to the source name even when both names exist.
            sqlx::query(&table.create_sql(0).unwrap())
                .execute(&mut down)
                .await
                .unwrap();
            sqlx::query(&format!(
                "INSERT INTO {} VALUES (999,999,999)",
                table.qualified
            ))
            .execute(&mut down)
            .await
            .unwrap();
            table
                .set_target(Name::new(&target_db, &format!("{name}_routed")))
                .unwrap();
            sqlx::query(&table.create_sql(0).unwrap())
                .execute(&mut down)
                .await
                .unwrap();
            crate::ddl::validate(&mut down, &table).await.unwrap();
            let mut state = State::default();
            let spec_uri = format!("{uri}?multi-stmt-enable=false&cache-prep-stmts={prepared}");
            state.configure(Spec::parse(&spec_uri).unwrap(), &spec_uri);
            let values = vec!["1".into(), "10".into(), "100".into()];
            let keys = if mode == "weak" {
                values.clone()
            } else {
                vec!["1".into()]
            };
            let rows = [1, if mode == "weak" { 1 } else { 2 }].map(|id| Row {
                keys: if mode == "weak" {
                    keys.clone()
                } else {
                    vec![id.to_string()]
                },
                values: vec![id.to_string(), "10".into(), "100".into()],
                audit: None,
            });
            state
                .execute(
                    &mut down,
                    Command::grouped(&table, &rows, Kind::Insert, false, true, prepared).unwrap(),
                )
                .await
                .unwrap();
            let count: i64 = sqlx::query_scalar(&format!(
                "SELECT COUNT(*) FROM {}",
                table.target_qualified()
            ))
            .fetch_one(&mut down)
            .await
            .unwrap();
            assert_eq!(count, 2);
            state
                .execute(
                    &mut down,
                    Command::single(&table, &[], &keys, Kind::Delete, false, prepared).unwrap(),
                )
                .await
                .unwrap();
            let count: i64 = sqlx::query_scalar(&format!(
                "SELECT COUNT(*) FROM {}",
                table.target_qualified()
            ))
            .fetch_one(&mut down)
            .await
            .unwrap();
            assert_eq!(
                count, 1,
                "weak duplicate deletion must remove exactly one row"
            );
            let updated = vec![
                if mode == "weak" { "1" } else { "2" }.into(),
                "20".into(),
                "200".into(),
            ];
            let update_keys = if mode == "weak" {
                keys.clone()
            } else {
                vec!["2".into()]
            };
            state
                .execute(
                    &mut down,
                    Command::single(
                        &table,
                        &updated,
                        &update_keys,
                        Kind::Update,
                        false,
                        prepared,
                    )
                    .unwrap(),
                )
                .await
                .unwrap();
            let actual: (i64, i64) =
                sqlx::query_as(&format!("SELECT u,v FROM {}", table.target_qualified()))
                    .fetch_one(&mut down)
                    .await
                    .unwrap();
            assert_eq!(actual, (20, 200));
            let mut tx = down.begin().await.unwrap();
            state
                .execute(
                    &mut tx,
                    Command::single(
                        &table,
                        &["3".into(), "30".into(), "300".into()],
                        &[],
                        Kind::Insert,
                        false,
                        prepared,
                    )
                    .unwrap(),
                )
                .await
                .unwrap();
            tx.rollback().await.unwrap();
            let count: i64 = sqlx::query_scalar(&format!(
                "SELECT COUNT(*) FROM {}",
                table.target_qualified()
            ))
            .fetch_one(&mut down)
            .await
            .unwrap();
            assert_eq!(count, 1);
            let restored =
                Table::from_value(&serde_json::from_str(&table.fingerprint).unwrap(), "", "")
                    .unwrap();
            assert_eq!(restored.target_qualified(), table.target_qualified());
            table
                .set_target(Name::new(&target_db, &format!("{name}_second")))
                .unwrap();
            sqlx::query(&table.create_sql(0).unwrap())
                .execute(&mut down)
                .await
                .unwrap();
            state
                .execute(
                    &mut down,
                    Command::single(&table, &values, &[], Kind::Insert, false, prepared).unwrap(),
                )
                .await
                .unwrap();
            let first: i64 = sqlx::query_scalar(&format!(
                "SELECT CAST(SUM(u) AS SIGNED) FROM {}",
                restored.target_qualified()
            ))
            .fetch_one(&mut down)
            .await
            .unwrap();
            let second: i64 = sqlx::query_scalar(&format!(
                "SELECT CAST(SUM(u) AS SIGNED) FROM {}",
                table.target_qualified()
            ))
            .fetch_one(&mut down)
            .await
            .unwrap();
            assert_eq!((first, second), (20, 10));
            let sentinel: (i64, i64, i64) =
                sqlx::query_as(&format!("SELECT id,u,v FROM {}", table.qualified))
                    .fetch_one(&mut down)
                    .await
                    .unwrap();
            assert_eq!(sentinel, (999, 999, 999));
        }
    }
    // Retain both databases. The external driver dumps the entire private SQL
    // server before removal, including evidence if any assertion failed.
    println!("TABLE_ROUTE_SQL_RECEIPT {{\"source\":\"{source_db}\",\"target\":\"{target_db}\",\"modes\":4}}");
}

#[test]
fn stored_view_routes_physical_tables_without_renaming_ctes() {
    let router = Router::compile(
        &[RuleSpec {
            matcher: vec!["src.*".into()],
            target_schema: "dst".into(),
            target_table: "{table}_r".into(),
        }],
        true,
    )
    .unwrap();
    let sql = "WITH t AS (SELECT id FROM t) SELECT id FROM T UNION ALL SELECT SRC.T.* FROM SRC.T";
    assert_eq!(
        router.rewrite_view_select(sql, "src").unwrap(),
        "WITH t AS (SELECT id FROM `dst`.`t_r`) SELECT id FROM T UNION ALL SELECT `dst`.`t_r`.* FROM `dst`.`t_r`"
    );
}

#[test]
fn derived_view_qualifiers_respect_lateral_visibility() {
    for (join, visible) in [("JOIN", "outer_db"), ("JOIN LATERAL", "inner_db")] {
        let sql = format!(
            "SELECT 1 FROM outer_db.users WHERE EXISTS (SELECT 1 FROM inner_db.users {join} (SELECT users.id) AS c ON TRUE)"
        );
        assert_eq!(
            crate::view_ddl::qualify_select(&sql).unwrap(),
            sql.replace("users.id", &format!("`{visible}`.users.id"))
        );
    }
}
