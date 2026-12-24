    use super::*;

    #[test]
    fn flashback_routes_both_database_names_without_mutating_the_source_job() {
        let rules = crate::table_route::Spec::from_replica(&serde_json::json!({
            "sink":{"dispatchers":[{"matcher":["*.*"],"target-schema":"{schema}_dst"}]}
        }))
        .unwrap();
        let info = serde_json::json!({"OldSchemaName":{"O":"Old","L":"old"}});
        for args in [
            serde_json::json!([info]),
            serde_json::json!({"recover_info":info}),
        ] {
            let job = serde_json::json!({
                "type":63, "raw_args":args, "schema_name":"New",
                "binlog":{"DBInfo":{"db_name":{"O":"New","L":"new"}}},
                "query":"FLASHBACK DATABASE Old TO New",
            });
            let ddl = prepare_routed(&job, 100, &rules).unwrap();
            assert_eq!(ddl.job, job);
            assert_eq!(mq_query(&ddl), "FLASHBACK DATABASE `Old_dst` TO `New_dst`");
            assert_eq!(
                mq_query(&prepare(&job, 100).unwrap()),
                "FLASHBACK DATABASE Old TO New"
            );
        }
    }

    #[test]
    fn mq_database_events_preserve_source_sql_and_routed_sql_uses_the_projection() {
        let rules = crate::table_route::Spec::from_replica(&serde_json::json!({"sink":{"dispatchers":[{"matcher":["*.*"],"target-schema":"{schema}_dst"}]}})).unwrap();
        for (kind, query) in [
            (1, "create database `NextTimeTable`"),
            (2, "DROP SCHEMA IF EXISTS `NextTimeTable`"),
            (
                26,
                "ALTER DATABASE `NextTimeTable` CHARACTER SET latin1 COLLATE latin1_bin",
            ),
        ] {
            let job = serde_json::json!({"type":kind,"schema_name":"NextTimeTable","query":query,"binlog":{"DBInfo":{"db_name":{"O":"NextTimeTable","L":"nexttimetable"},"charset":"utf8mb4","collate":"utf8mb4_bin"}}});
            let ddl = prepare(&job, 100).unwrap();
            assert_eq!(mq_query(&ddl), query);
            if kind != 2 {
                assert!(ddl
                    .query
                    .contains("CHARACTER SET `utf8mb4` COLLATE `utf8mb4_bin`"));
            }
            let routed = prepare_routed(&job, 100, &rules).unwrap();
            assert_eq!(mq_query(&routed), routed.query);
            assert!(routed.query.contains("`NextTimeTable_dst`"));
        }
        let views: Vec<Value> =
            serde_json::from_str(include_str!("../../../tests/fixtures/view-ddl-jobs.json")).unwrap();
        let view = prepare(&views[0], 100).unwrap();
        assert_eq!(mq_query(&view), view.query);
        let baseline = crate::view_ddl::baseline(
            views[0]["schema_name"].as_str().unwrap(),
            views[0]["binlog"]["TableInfo"].clone(),
        )
        .unwrap();
        let baseline = prepare(&baseline, 100).unwrap();
        assert_eq!(mq_query(&baseline), baseline.query);
        assert!(baseline.query.contains("`common_1`.`t1`"));
    }

    #[test]
    fn routed_views_resolve_source_column_qualifiers_before_table_projection() {
        let rules = crate::table_route::Spec::from_replica(&serde_json::json!({"sink":{"dispatchers":[{"matcher":["*.*"],"target-schema":"{schema}_dst","target-table":"{table}_r"}]}})).unwrap();
        let jobs: Vec<Value> =
            serde_json::from_str(include_str!("../../../tests/fixtures/view-ddl-jobs.json")).unwrap();
        for (select, expected) in [
            ("SELECT orders.id AS id FROM src.orders WHERE orders.id IN (1,3)", "SELECT `src_dst`.`orders_r`.id AS id FROM `src_dst`.`orders_r` WHERE `src_dst`.`orders_r`.id IN (1,3)"),
            ("SELECT orders.id AS id FROM src.orders AS orders", "SELECT orders.id AS id FROM `src_dst`.`orders_r` AS orders"),
            ("SELECT a.id AS id FROM src.orders AS a WHERE EXISTS (SELECT orders.id FROM other.orders WHERE orders.id=a.id)", "SELECT a.id AS id FROM `src_dst`.`orders_r` AS a WHERE EXISTS (SELECT `other_dst`.`orders_r`.id FROM `other_dst`.`orders_r` WHERE `other_dst`.`orders_r`.id=a.id)"),
            ("SELECT orders.id FROM src.orders JOIN other.orders ON src.orders.id=other.orders.id", "SELECT orders.id FROM `src_dst`.`orders_r` JOIN `other_dst`.`orders_r` ON `src_dst`.`orders_r`.id=`other_dst`.`orders_r`.id"),
        ] {
            let mut job = jobs.iter().find(|job| job["type"] == 21).unwrap().clone();
            job["schema_name"] = "extra".into();
            job["table_name"] = "v".into();
            job["binlog"]["TableInfo"]["name"] = serde_json::json!({"O":"v","L":"v"});
            job["binlog"]["TableInfo"]["view"]["view_select"] = select.into();
            let before = job.clone();
            let ddl = prepare_routed(&job, 100, &rules).unwrap();
            assert_eq!(ddl.target_job.as_ref().unwrap()["binlog"]["TableInfo"]["view"]["view_select"], expected);
            assert_eq!(ddl.job, before);
            assert_eq!(job, before);
            assert!(ddl.query.contains(expected));
        }
    }

    #[test]
    fn object_projection_keeps_source_jobs_and_rebuilds_target_references_once() {
        let rules = crate::table_route::Spec::from_replica(&serde_json::json!({"sink":{"dispatchers":[{"matcher":["*.*"],"target-schema":"{schema}_dst","target-table":"{table}_dst"}]}})).unwrap();
        let mut jobs: Vec<Value> =
            serde_json::from_str(include_str!("../../../tests/fixtures/view-ddl-jobs.json")).unwrap();
        for job in &mut jobs {
            let before = job.clone();
            let ddl = prepare_routed(job, 100, &rules).unwrap();
            assert_eq!(&ddl.job, &before);
            assert_eq!(job, &before);
            assert_eq!(ddl.table.db, before["schema_name"].as_str().unwrap());
            assert_eq!(ddl.table.target_db(), format!("{}_dst", ddl.table.db));
            assert!(ddl.query.contains("`common_1_dst`."));
            assert!(!ddl.query.contains("_dst_dst"));
            let restored: crate::table_route::Spec =
                serde_json::from_str(&serde_json::to_string(&rules).unwrap()).unwrap();
            assert_eq!(
                prepare_routed(&before, 100, &restored).unwrap().query,
                ddl.query
            );
        }
        for kind in [1, 2, 26] {
            let job = serde_json::json!({"type":kind,"schema_name":"src","binlog":{"DBInfo":{"id":42,"db_name":{"O":"src","L":"src"},"charset":"utf8mb4","collate":"utf8mb4_bin"}}});
            let ddl = prepare_routed(&job, 100, &rules).unwrap();
            assert!(ddl.query.contains("DATABASE `src_dst`"));
            assert_eq!(ddl.job, job);
            assert_eq!(
                ddl.target_job.as_ref().unwrap()["binlog"]["DBInfo"]["id"],
                42
            );
        }
        let router = rules.compile().unwrap();
        let select = "SELECT a.id,'src.t' AS literal FROM src.t AS a";
        assert_eq!(
            router.rewrite_view_select(select, "src").unwrap(),
            "SELECT a.id,'src.t' AS literal FROM `src_dst`.`t_dst` AS a"
        );
        assert!(router.rewrite_ddl(select, "src", 21).is_err());
        assert!(router
            .rewrite_view_select("SELECT 1;DROP TABLE src.t", "src")
            .is_err());
    }

    #[tokio::test]
    #[ignore = "requires TABLE_ROUTE_TEST_TARGET, TABLE_ROUTE_TEST_SOURCE and TABLE_ROUTE_TEST_PD"]
    async fn real_bootstrap_reads_source_defaults_and_creates_only_the_target_namespace() {
        let mut up = crate::sql_sink::connect(&std::env::var("TABLE_ROUTE_TEST_SOURCE").unwrap())
            .await
            .unwrap();
        let mut down = crate::sql_sink::connect(&std::env::var("TABLE_ROUTE_TEST_TARGET").unwrap())
            .await
            .unwrap();
        let mut pd = crate::source::Pd::connect(&std::env::var("TABLE_ROUTE_TEST_PD").unwrap())
            .await
            .unwrap();
        let suffix = uuid::Uuid::new_v4().simple().to_string();
        let source = format!("route_boot_src_{suffix}");
        let target = format!("route_boot_dst_{suffix}");
        up.execute(
            format!(
                "CREATE DATABASE {} CHARACTER SET latin1 COLLATE latin1_bin",
                quote(&source)
            )
            .as_str(),
        )
        .await
        .unwrap();
        let (physical, logical) = pd.tso().await.unwrap();
        let ts = ((physical as u64) << 18) | (logical as u64);
        let owner = format!("{}:route-bootstrap:{suffix}", pd.cluster_id);
        pd.protect(&owner, ts).await.unwrap();
        let result: Result<()> = async {
            let query = bootstrap_names_query(&mut down,pd.clone(),ts,&source,&target).await?.context("new target namespace unexpectedly exists")?;
            ensure!(query.contains(&quote(&target)) && !query.contains(&quote(&source)),"bootstrap SQL did not use target namespace");
            down.execute(query.as_str()).await?;
            let actual: (String,String) = sqlx::query_as("SELECT CAST(DEFAULT_CHARACTER_SET_NAME AS CHAR),CAST(DEFAULT_COLLATION_NAME AS CHAR) FROM information_schema.schemata WHERE schema_name=?").bind(&target).fetch_one(&mut down).await?;
            ensure!(actual==("latin1".into(),"latin1_bin".into()),"target defaults do not match historical source database");
            let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM information_schema.schemata WHERE schema_name=?").bind(&source).fetch_one(&mut down).await?;
            ensure!(count==0,"bootstrap created a downstream source namespace");
            ensure!(bootstrap_names_query(&mut down,pd.clone(),ts,&source,&target).await?.is_none(),"existing target was recreated");
            Ok(())
        }.await;
        let released = pd.release(&owner).await;
        result.unwrap();
        released.unwrap();
        println!("TABLE_ROUTE_BOOTSTRAP_RECEIPT {{\"source\":\"{source}\",\"target\":\"{target}\",\"source_tso\":{ts}}}");
        // Retain the source and target metadata for the external driver.
    }
