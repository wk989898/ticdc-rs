    use super::*;
    fn sample() -> Value {
        serde_json::from_str::<Value>(include_str!(
            "../../../../tests/fixtures/legacy-adoption-native.json"
        ))
        .unwrap()["cases"][0]
            .clone()
    }
    #[test]
    fn legacy_selection_preserves_foreign_namespaces_sources_and_current_records() {
        let row = sample();
        let info = &row["info"];
        let source = info["upstream-id"].as_u64().unwrap();
        assert!(selected(info, source));
        assert!(!selected(info, source + 1));
        for (field, value) in [
            ("namespace", json!("other")),
            ("id", json!({"display":{"name":"other"}})),
            ("creator-version", json!(crate::native_create::VERSION)),
            ("creator-version", json!("v8.5.8-rust.0.1.0")),
        ] {
            let mut foreign = info.clone();
            foreign[field] = value;
            assert!(!selected(&foreign, source));
        }
        assert!(!selected(&Value::Null, source));
    }
    #[test]
    fn legacy_baseline_requires_saved_checkpoint_and_keeps_paused_state() {
        let row = sample();
        let mut info = row["info"].clone();
        let status = &row["status"];
        let loaded = native_metadata::legacy::load(
            &info,
            status,
            row["key"].as_str().unwrap(),
            crate::native_create::Gid::new(),
        )
        .unwrap();
        assert!(baseline(&info, status, &loaded, loaded.checkpoint_ts).is_ok());
        assert!(baseline(&info, status, &loaded, loaded.checkpoint_ts - 1).is_err());
        assert!(baseline(&info, &Value::Null, &loaded, loaded.checkpoint_ts).is_err());
        for checkpoint in [0, loaded.start_ts - 1] {
            let invalid = json!({"checkpoint-ts":checkpoint});
            let behind = native_metadata::legacy::load(
                &info,
                &invalid,
                row["key"].as_str().unwrap(),
                crate::native_create::Gid::new(),
            )
            .unwrap();
            assert!(baseline(&info, &invalid, &behind, loaded.checkpoint_ts).is_err());
        }
        info["state"] = json!("stopped");
        assert!(baseline(&info, status, &loaded, loaded.checkpoint_ts).is_ok());
        assert_eq!(info["state"], "stopped");
        info["state"] = json!("removed");
        assert!(baseline(&info, status, &loaded, loaded.checkpoint_ts).is_err());
    }
    #[test]
    fn scoped_native_paths_and_embedded_ids_must_agree() {
        let prefix = b"/tidb/cdc/sample/";
        assert_eq!(
            info_path(b"/tidb/cdc/sample/SYSTEM/changefeed/info/same", prefix),
            Some(("SYSTEM", "same"))
        );
        for key in [
            "/tidb/cdc/sample/SYSTEM/changefeed/status/same",
            "/tidb/cdc/sample/SYSTEM/changefeed/info/same/extra",
            "/tidb/cdc/sample-other/SYSTEM/changefeed/info/same",
            "/tidb/cdc/sample/__cdc_meta__/changefeed/info/same",
        ] {
            assert!(info_path(key.as_bytes(), prefix).is_none(), "{key}");
        }
        let mut info = sample()["info"].clone();
        info["id"] = json!({"display":{"name":"same","keyspace":"SYSTEM","namespace":"SYSTEM"},"id":{"high":2,"low":1}});
        info["keyspace-id"] = json!(0xfffffe);
        let scope = scoped_identity(&info, "SYSTEM", "same").unwrap();
        assert_eq!(scope.id, 0xfffffe);
        assert!(scoped_identity(&info, "keyspace1", "same").is_err());
        assert!(scoped_identity(&info, "SYSTEM", "other").is_err());
        info["keyspace-id"] = json!(0);
        assert!(scoped_identity(&info, "SYSTEM", "same").is_err());
    }

    #[test]
    fn scoped_native_adoption_rejects_pending_progress() {
        let mut info = sample()["info"].clone();
        let mut status = json!({"checkpoint-ts":100,"progress":1,"min-table-barrier-ts":0});
        scoped_status(&info, &status).unwrap();
        for progress in [2, 3] {
            status["progress"] = json!(progress);
            assert!(scoped_status(&info, &status).is_err());
        }
        status["progress"] = json!(1);
        status["min-table-barrier-ts"] = json!(100);
        assert!(scoped_status(&info, &status).is_err());
        status["min-table-barrier-ts"] = json!(0);
        info["bootstrap-pending"] = json!(true);
        assert!(scoped_status(&info, &status).is_err());
    }

    // Writes only into a private Docker fixture. Use the pinned Go encoder
    // fixture's completed configuration, with live scope/TSO and test tables.
    #[tokio::test]
    #[ignore = "requires disposable NextGen PD/etcd; invoked by the owned adoption scenario"]
    async fn seed_scoped_adoption_records() {
        let pd_url = std::env::var("TICDC_TEST_NEXTGEN_PD").unwrap();
        let fixture = std::env::var("TICDC_TEST_SCOPED_ADOPTION_FIXTURE").unwrap();
        let rows: Vec<Value> = serde_json::from_slice(&fs::read(fixture).unwrap()).unwrap();
        let (pd, mut etcd) = crate::discovery::connect_with(&pd_url, Default::default())
            .await
            .unwrap();
        for row in rows {
            let space = row["keyspace"].as_str().unwrap();
            let id = row["keyspace_id"].as_u64().unwrap();
            let name = row["name"].as_str().unwrap();
            let mut info = sample()["completed_info"].clone();
            info["id"] = json!({"display":{"name":name,"keyspace":space,"namespace":space},"id":{"high":35,"low":id}});
            info["upstream-id"] = json!(pd.cluster_id);
            info["keyspace-id"] = row["record_id"].clone();
            info["sink-uri"] = json!("mysql://root@127.0.0.1:3306/");
            info["start-ts"] = row["start"].clone();
            info["target-ts"] = json!(0);
            info["state"] = row["state"].clone();
            info["admin-job-type"] = json!(0);
            info["creator-version"] = json!("v8.5.8");
            info["warning"] = Value::Null;
            info["error"] = Value::Null;
            info["config"]["filter"]["rules"] = json!([row["table"].as_str().unwrap()]);
            let status = json!({"checkpoint-ts":row["checkpoint"],"progress":1,"min-table-barrier-ts":0,"admin-job-type":0});
            use crate::etcdserverpb::{
                compare::TargetUnion, request_op::Request, Compare, PutRequest, RequestOp,
                TxnRequest,
            };
            let mut compare = Vec::new();
            let mut success = Vec::new();
            for (kind, value) in [("info", info), ("status", status)] {
                let key = format!("/tidb/cdc/x211-adoption/{space}/changefeed/{kind}/{name}")
                    .into_bytes();
                compare.push(Compare {
                    key: key.clone(),
                    target_union: Some(TargetUnion::Version(0)),
                    ..Default::default()
                });
                success.push(RequestOp {
                    request: Some(Request::RequestPut(PutRequest {
                        key,
                        value: serde_json::to_vec(&value).unwrap(),
                        lease: 0,
                    })),
                });
            }
            assert!(
                etcd.txn(TxnRequest {
                    compare,
                    success,
                    failure: vec![]
                })
                .await
                .unwrap()
                .into_inner()
                .succeeded
            );
        }
    }
