    use super::*;
    #[test]
    fn retry_keeps_an_unfinished_point_while_a_cold_worker_uses_native_alignment() {
        let cases: Vec<serde_json::Value> = serde_json::from_str(include_str!(
            "../../../tests/fixtures/syncpoint-sequence-native.json"
        ))
        .unwrap();
        let interval = 30_500_000_000;
        let point = cases
            .iter()
            .find(|s| {
                s["interval_ns"] == interval
                    && s["start"] == 0
                    && s["operation"] == "register"
                    && s["skip"] == false
            })
            .unwrap()["emitted"][1]
            .as_u64()
            .unwrap();
        let native = cases
            .iter()
            .find(|s| {
                s["interval_ns"] == interval
                    && s["start"] == point
                    && s["operation"] == "register"
                    && s["skip"] == false
            })
            .unwrap()["accepted"][0]
            .as_u64()
            .unwrap();
        assert!(native > point);
        let spec = Some(Spec {
            interval_ns: interval,
            retention_ns: 3_600_000_000_000,
        });
        let mut running = State {
            spec,
            next: Some(point),
            ..State::default()
        };
        running.begin(point, false);
        assert_eq!(running.frontier(u64::MAX), point);
        let mut cold = State {
            spec,
            ..State::default()
        };
        cold.begin(point, false);
        assert_eq!(cold.frontier(u64::MAX), native);
        running.begin(point, true);
        assert_eq!(running.frontier(u64::MAX), native);
    }

    #[test]
    fn boundaries_match_native_oracle() {
        let samples: Vec<serde_json::Value> = serde_json::from_str(include_str!(
            "../../../tests/fixtures/syncpoint-boundary-native.json"
        ))
        .unwrap();
        for s in samples {
            assert_eq!(
                super::boundary(
                    s["start"].as_u64().unwrap(),
                    s["interval_ns"].as_u64().unwrap(),
                    s["skip"].as_bool().unwrap()
                ),
                s["next"].as_u64().unwrap(),
                "{s}"
            );
        }
    }

    #[test]
    fn sequences_match_native_requests_broker_and_collector() {
        let cases: Vec<serde_json::Value> = serde_json::from_str(include_str!(
            "../../../tests/fixtures/syncpoint-sequence-native.json"
        ))
        .unwrap();
        assert_eq!(cases.len(), 388);
        for case in cases {
            let cursor = case["cursor"].as_u64().unwrap();
            let interval = case["interval_ns"].as_u64().unwrap();
            let skip = case["skip"].as_bool().unwrap()
                && (case["operation"] == "register" || case["start"] == case["cursor"]);
            assert_eq!(
                boundary(cursor, interval, skip),
                case["first"].as_u64().unwrap(),
                "{case}"
            );
            let mut state = State::default();
            state.configure(Some(Spec {
                interval_ns: interval,
                retention_ns: 3_600_000_000_000,
            }));
            state.begin(cursor, skip);
            let accepted = case["accepted"].as_array().unwrap();
            for (index, point) in accepted.iter().enumerate() {
                let point = point.as_u64().unwrap();
                assert_eq!(state.frontier(u64::MAX), point, "{case}");
                state.next = Some(following(point, interval));
                // Healthy catalog/span rebuilding keeps the running broker's
                // phase. Fresh register/reset cases above use a fresh State.
                state.begin(point + (1000 << 18), false);
                let next = accepted.get(index + 1).unwrap_or(&case["next"]);
                assert_eq!(state.next, next.as_u64(), "{case}");
            }
            assert_eq!(state.next, case["next"].as_u64(), "{case}");
        }
    }

    #[tokio::test]
    #[ignore = "requires disposable TiDB and the owned relay via SYNCPOINT_TEST_TARGET"]
    async fn real_native_retention_errors_and_mapping_reuse() {
        let target = std::env::var("SYNCPOINT_TEST_TARGET").unwrap();
        let admin_uri = std::env::var("SYNCPOINT_TEST_ADMIN").unwrap();
        let arm = std::path::PathBuf::from(std::env::var("SYNCPOINT_CONTROL").unwrap());
        let mut admin = crate::sql_sink::connect(&admin_uri).await.unwrap();
        admin
            .execute("SET GLOBAL tidb_enable_external_ts_read=ON")
            .await
            .unwrap();
        let pool = crate::sql_pool::Pool::new(&target, 1, 1).unwrap();
        let spec = Spec {
            interval_ns: 30_000_000_000,
            retention_ns: 3_600_000_000_000,
        };
        let identity = crate::ddl_ts::Identity {
            cluster: "syncpoint-test".into(),
            changefeed: "default/protocol".into(),
        };
        let delivery = |ts, clean| Delivery {
            pool: pool.clone(),
            authority: None,
            identity: identity.clone(),
            feed: "protocol".into(),
            ts,
            spec,
            ready: false,
            clean,
            publish_marker: true,
            pending: false,
            event_feed: None,
        };
        let fault = |query: &str, code: u16| {
            std::fs::write(
                &arm,
                serde_json::json!({"mode":"ddl_ts_errors","errors":[{"match":query,"code":code}]})
                    .to_string(),
            )
            .unwrap();
        };
        let mut findings = Vec::new();
        assert!(!delivery(100, false).run().await.unwrap());
        let original: String = sqlx::query_scalar("SELECT secondary_ts FROM tidb_cdc.syncpoint_v1 WHERE changefeed='default/protocol' AND primary_ts='100'").fetch_one(&mut admin).await.unwrap();
        let marker: (String, bool, bool) = sqlx::query_as("SELECT ddl_ts,finished,is_syncpoint FROM tidb_cdc.ddl_ts_v1 WHERE ticdc_cluster_id='syncpoint-test' AND changefeed='default/protocol' AND table_id=-1").fetch_one(&mut admin).await.unwrap();
        assert_eq!(marker, ("100".into(), true, true));
        findings.push("a single control connection writes the native completed marker while global external reads are enabled");

        fault("set global tidb_external_ts", 9999);
        assert!(!delivery(100, false).run().await.unwrap());
        let same: String = sqlx::query_scalar("SELECT secondary_ts FROM tidb_cdc.syncpoint_v1 WHERE changefeed='default/protocol' AND primary_ts='100'").fetch_one(&mut admin).await.unwrap();
        assert_eq!(same, original);
        let pending: serde_json::Value =
            serde_json::from_slice(&std::fs::read(&arm).unwrap()).unwrap();
        assert_eq!(pending["errors"].as_array().unwrap().len(), 1);
        std::fs::write(&arm, "{}").unwrap();
        findings.push("an existing durable mapping preserves its snapshot TSO without issuing a new external timestamp update");

        admin.execute("INSERT INTO tidb_cdc.syncpoint_v1(ticdc_cluster_id,changefeed,primary_ts,secondary_ts,created_at) VALUES ('syncpoint-test','default/protocol','1','1',NOW()-INTERVAL 2 HOUR),('other-cluster','default/protocol','2','2',NOW()-INTERVAL 2 HOUR),('syncpoint-test','default/other','3','3',NOW()-INTERVAL 2 HOUR)").await.unwrap();
        assert!(delivery(101, true).run().await.unwrap());
        let rows: Vec<String> = sqlx::query_scalar(
            "SELECT primary_ts FROM tidb_cdc.syncpoint_v1 ORDER BY CAST(primary_ts AS UNSIGNED)",
        )
        .fetch_all(&mut admin)
        .await
        .unwrap();
        assert_eq!(rows, ["2", "3", "100", "101"]);
        findings.push("retention removes only old rows of the exact cluster and changefeed, preserving other scopes and fresh mappings");

        fault("set global tidb_external_ts", 1193);
        assert!(!delivery(102, false).run().await.unwrap());
        let count: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM tidb_cdc.syncpoint_v1 WHERE primary_ts='102'")
                .fetch_one(&mut admin)
                .await
                .unwrap();
        assert_eq!(count, 1);
        findings
            .push("unknown external timestamp variable 1193 is ignored and the mapping commits");

        fault("set global tidb_external_ts", 1231);
        let error = delivery(103, false).run().await.unwrap_err();
        assert!(error.to_string().contains("1231"), "{error:#}");
        let count: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM tidb_cdc.syncpoint_v1 WHERE primary_ts='103'")
                .fetch_one(&mut admin)
                .await
                .unwrap();
        assert_eq!(count, 0);
        let marker: (String, bool, bool) = sqlx::query_as("SELECT ddl_ts,finished,is_syncpoint FROM tidb_cdc.ddl_ts_v1 WHERE ticdc_cluster_id='syncpoint-test' AND changefeed='default/protocol' AND table_id=-1").fetch_one(&mut admin).await.unwrap();
        assert_eq!(marker, ("103".into(), false, true));
        findings.push("other external timestamp errors roll back the mapping and leave only the unfinished native pre-marker");

        fault("DELETE IGNORE FROM tidb_cdc.syncpoint_v1", 9997);
        assert!(!delivery(104, true).run().await.unwrap());
        let count: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM tidb_cdc.syncpoint_v1 WHERE primary_ts='104'")
                .fetch_one(&mut admin)
                .await
                .unwrap();
        assert_eq!(count, 1);
        let pending: serde_json::Value =
            serde_json::from_slice(&std::fs::read(&arm).unwrap()).unwrap();
        assert!(pending["errors"].as_array().unwrap().is_empty());
        findings.push(
            "a retention SQL error does not discard a valid mapping or report successful cleanup",
        );
        std::fs::write(&arm, "{}").unwrap();
        admin
            .execute("SET GLOBAL tidb_enable_external_ts_read=OFF")
            .await
            .unwrap();
        pool.close().await.unwrap();
        for finding in &findings {
            println!("PASS: syncpoint protocol {finding}");
        }
        std::fs::write(
            std::env::var("SYNCPOINT_PROOF").unwrap(),
            serde_json::json!({"completed":true,"findings":findings}).to_string(),
        )
        .unwrap();
    }
