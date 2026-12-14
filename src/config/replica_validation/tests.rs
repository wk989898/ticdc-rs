    use super::*;

    #[tokio::test]
    async fn pinned_go_region_per_span_adjustment_preserves_exact_original_inputs() {
        for (per_span, expected) in [(200, 100), (80, 80)] {
            let bound = config_binding::bind(json!({
                "sink_uri":"kafka://localhost:9092/test",
                "replica_config":{"sink":{"protocol":"open-protocol"},"scheduler":{
                    "enable_table_across_nodes":true,"region_threshold":100,
                    "region_count_per_span":per_span,"region_count_refresh_interval":300_000_000_000_u64,
                    "write_key_threshold":10_485_760,"scheduling_task_count_per_node":20,
                    "balance_score_threshold":20,"min_traffic_percentage":0.8,
                    "max_traffic_percentage":1.25,"enable_splittable_check":false
                }}
            }).to_string().as_bytes()).unwrap();
            let prepared = prepare(&bound, |_| async {
                Err(Error::invalid("unexpected storage callback"))
            })
            .await
            .unwrap();
            assert_eq!(
                prepared.replica["scheduler"]["region_count_per_span"],
                expected
            );
            assert_eq!(prepared.uri.scheme, "kafka");
        }
    }

    #[tokio::test]
    async fn native_replica_validation_without_storage_io() {
        let cases: Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/replica-validation-native.json"
        ))
        .unwrap();
        assert_eq!(cases.as_array().unwrap().len(), 791);
        let mut failures = Vec::new();
        for case in cases.as_array().unwrap() {
            let bound = config_binding::bind(case["request"].to_string().as_bytes());
            if case["stage"] == "bind" {
                assert!(bound.is_err(), "{}", case["name"]);
                continue;
            }
            let result = prepare(&bound.unwrap(), |check| async move {
                assert!(!check.raw_uri.is_empty());
                assert!(!check.uri.scheme.is_empty());
                Ok(()) // Reference explicitly disables only this I/O boundary.
            })
            .await;
            let stage = result.as_ref().map(|_| "valid").unwrap_or_else(|e| e.stage);
            if case["stage"] != stage {
                failures.push(format!(
                    "{}: expected {}, got {:?}",
                    case["name"], case["stage"], result
                ));
                continue;
            }
            match result {
                Err(e) if e.stage == "validate" => {
                    if case["code"].as_str() != e.code {
                        failures.push(format!(
                            "{}: code {:?} vs {}",
                            case["name"], e.code, case["code"]
                        ));
                    }
                }
                Ok(config) => {
                    for (path, native) in case["adjustments"].as_object().unwrap() {
                        let actual = config.replica.pointer(path).unwrap_or(&Value::Null);
                        if actual != native {
                            failures.push(format!("{} {path}: {actual} vs {native}", case["name"]));
                        }
                    }
                    assert_eq!(case["protocol"], config.protocol);
                    assert_eq!(case["scheme"], config.uri.scheme);
                }
                _ => {}
            }
        }
        assert!(
            failures.is_empty(),
            "{} pure-config mismatches:\n{}",
            failures.len(),
            failures
                .iter()
                .take(20)
                .cloned()
                .collect::<Vec<_>>()
                .join("\n")
        );
        println!(
            "matched {} native replica validation outcomes with storage I/O explicitly disabled",
            cases.as_array().unwrap().len()
        );
    }

    #[tokio::test]
    async fn storage_failure_precedes_later_sync_point_errors() {
        let raw = json!({"sink_uri":"mysql://localhost/","replica_config":{"consistent":{"level":"eventual","storage":"local:///owned-fixture"},"enable_sync_point":true,"sync_point_interval":"1s"}});
        let bound = config_binding::bind(raw.to_string().as_bytes()).unwrap();
        let error = prepare(&bound, |_| async {
            Err(Error::new(
                "storage",
                Some("fixture-storage-error"),
                "fixture unavailable",
            ))
        })
        .await
        .unwrap_err();
        assert_eq!(error.stage, "storage");
        let error = prepare(&bound, |_| async { Ok(()) }).await.unwrap_err();
        assert_eq!(error.code, Some("CDC:ErrInvalidReplicaConfig"));
    }
