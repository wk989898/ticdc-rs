    use super::*;

    #[test]
    fn ordered_transactions_cannot_be_toggled_by_config_or_uri_updates() {
        let ordered = json!({"sink":{"transaction_atomicity":"ordered"}});
        let ordinary = json!({"sink":{}});
        for (before, after, uri) in [
            (
                &ordinary,
                &ordered,
                "mysql://sink?transaction-atomicity=ordered",
            ),
            (
                &ordered,
                &ordinary,
                "tidb://sink?transaction-atomicity=none",
            ),
        ] {
            assert!(validate_transaction_order_update(before, after, None).is_err());
            assert!(validate_transaction_order_update(before, before, Some(uri)).is_err());
            assert!(validate_transaction_order_update(after, after, Some(uri)).is_ok());
            assert!(
                validate_transaction_order_update(before, before, Some("mysql://sink")).is_ok()
            );
        }
    }

    fn replica() -> Value {
        json!({"filter":{"rules":["redo_batch.*"]},"force_replicate":false,
            "event_collector_batch_count":7,"event_collector_batch_bytes":11,
            "consistent":{"level":"eventual","storage":"file:///tmp/redo-update",
                "event_collector_batch_count":0,"max_log_size":64}})
    }

    #[test]
    fn redo_collector_replacement_preserves_binding_and_accepts_zero_removal_and_limits() {
        for before in [json!(0), json!(3), json!(8192), Value::Null] {
            for after in [json!(0), json!(3), json!(8192), Value::Null] {
                let mut old = replica();
                old["consistent"]["event_collector_batch_count"] = before.clone();
                let mut new = old.clone();
                new["consistent"]["event_collector_batch_count"] = after.clone();
                let snapshots = (old.clone(), new.clone());
                assert!(validate_redo_collector_update(&old, &new).is_ok());
                assert_eq!((old.clone(), new.clone()), snapshots);
                new["consistent"]
                    .as_object_mut()
                    .unwrap()
                    .remove("event_collector_batch_count");
                assert!(validate_redo_collector_update(&old, &new).is_ok());
            }
        }
    }

    #[test]
    fn redo_collector_replacement_rejects_invalid_counts_and_other_execution_changes() {
        let old = replica();
        for count in [json!(-1), json!(8193), json!(1.5), json!("3"), json!(true)] {
            let mut new = old.clone();
            new["consistent"]["event_collector_batch_count"] = count;
            assert!(validate_redo_collector_update(&old, &new).is_err());
        }
        for (pointer, value) in [
            ("/consistent/level", json!("none")),
            (
                "/consistent/storage",
                json!("file:///tmp/different-archive"),
            ),
            ("/consistent/max_log_size", json!(128)),
            ("/filter/rules", json!(["other.*"])),
            ("/force_replicate", json!(true)),
            ("/event_collector_batch_count", json!(3)),
            ("/event_collector_batch_bytes", json!(0)),
        ] {
            let mut new = old.clone();
            *new.pointer_mut(pointer).unwrap() = value;
            assert!(
                validate_redo_collector_update(&old, &new).is_err(),
                "{pointer}"
            );
        }
        for key in ["memory_quota", "enable_sync_point", "sink"] {
            let mut new = old.clone();
            new[key] = json!(1);
            assert!(validate_redo_collector_update(&old, &new).is_err(), "{key}");
        }
    }

    #[tokio::test]
    async fn redo_collector_full_api_replacement_survives_update_binding_and_validation() {
        let uri = "mysql://localhost/";
        let old = crate::replica_validation::prepare(
            &json!({"sink_uri":uri,"replica_config":replica()}),
            |_| async { Ok(()) },
        )
        .await
        .unwrap()
        .replica;
        crate::native_create::runtime_guard(&old, uri)
            .await
            .unwrap();
        for count in [json!(0), json!(3), json!(8192), Value::Null] {
            let mut replacement = old.clone();
            replacement["consistent"]["event_collector_batch_count"] = count.clone();
            let bound = crate::config_binding::bind_update(
                &serde_json::to_vec(&json!({"replica_config":replacement})).unwrap(),
            )
            .unwrap();
            let mut request = bound;
            request["sink_uri"] = json!(uri);
            let prepared = crate::replica_validation::prepare(&request, |_| async { Ok(()) })
                .await
                .unwrap();
            crate::native_create::runtime_guard(&prepared.replica, uri)
                .await
                .unwrap();
            assert!(validate_redo_collector_update(&old, &prepared.replica).is_ok());
            assert_eq!(
                prepared.replica["consistent"]["event_collector_batch_count"],
                count
            );
        }
        let partial = crate::replica_validation::prepare(
            &json!({"sink_uri":uri,"replica_config":{"consistent":{
                "level":"eventual","storage":"file:///tmp/redo-update","event_collector_batch_count":3}}}),
            |_| async { Ok(()) },
        ).await.unwrap();
        assert!(validate_redo_collector_update(&old, &partial.replica).is_err());
    }
