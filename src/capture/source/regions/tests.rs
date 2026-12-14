    use super::*;
    #[test]
    fn pinned_go_region_refresh_constructor_matches_zero_and_twice_default() {
        for (configured, seconds) in [(0, 300), (600_000_000_000, 600)] {
            let tuning = Tuning {
                region_count_refresh_interval: configured,
                ..Default::default()
            };
            assert_eq!(tuning.refresh_interval(), Duration::from_secs(seconds));
        }
    }

    #[tokio::test]
    async fn custom_scheduler_tuning_projects_all_consumers_and_preserves_legacy_wire() {
        for uri in [
            "mysql://localhost/",
            "kafka://localhost/topic?protocol=canal-json",
            "pulsar://localhost/topic?protocol=canal-json",
            "file:///tmp/tuning?protocol=canal-json",
        ] {
            let prepared = crate::replica_validation::prepare(&serde_json::json!({
                "sink_uri":uri,"replica_config":{"scheduler":{
                    "enable_table_across_nodes":true,
                    "balance_score_threshold":3,"min_traffic_percentage":0.6,
                    "max_traffic_percentage":1.8,"region_count_refresh_interval":2_000_000_000_u64,
                    "scheduling_task_count_per_node":2
                }}
            }), |_|async{Ok(())}).await.unwrap();
            crate::native_create::runtime_guard(&prepared.replica, uri)
                .await
                .unwrap();
            let split = Split::from_replica(&prepared.replica);
            assert_eq!(split.tuning.balance_score_threshold, 3);
            assert_eq!(split.tuning.min_traffic_percentage, 0.6);
            assert_eq!(split.tuning.max_traffic_percentage, 1.8);
            assert_eq!(split.tuning.refresh_interval(), Duration::from_secs(2));
            assert_eq!(split.tuning.scheduling_task_count_per_node, 2);
            let mut wire = serde_json::to_value(&split).unwrap();
            assert_eq!(
                serde_json::from_value::<Split>(wire.clone())
                    .unwrap()
                    .tuning,
                split.tuning
            );
            wire.as_object_mut().unwrap().remove("tuning");
            let legacy: Split = serde_json::from_value(wire.clone()).unwrap();
            assert_eq!(legacy.tuning, Tuning::default());
            assert_eq!(serde_json::to_value(&legacy).unwrap(), wire);
            let mut zero = prepared.replica.clone();
            zero["scheduler"]["scheduling_task_count_per_node"] = serde_json::json!(0);
            assert_eq!(
                Split::from_replica(&zero)
                    .tuning
                    .scheduling_task_count_per_node,
                1
            );
        }
    }
    #[tokio::test]
    async fn native_force_split_projects_the_normalized_table_eligibility_policy() {
        let fixture: serde_json::Value =
            serde_json::from_str(include_str!("../../../../tests/fixtures/sql-batch-native.json"))
                .unwrap();
        let mut table = Table::from_value(&fixture["tables"]["pk"], "src", "t").unwrap();
        assert!(splittable(&table, None).unwrap());
        let mut schema: serde_json::Value = serde_json::from_str(&table.fingerprint).unwrap();
        schema["index_info"] = serde_json::json!([{"is_unique":true,"is_primary":false}]);
        table.fingerprint = serde_json::to_string(&schema).unwrap();
        let weak = Table::from_value_mode(&fixture["tables"]["weak"], "src", "weak", true).unwrap();
        for (force, write) in [(false, 0), (true, 0), (false, 2000), (true, 2000)] {
            let uri = "mysql://localhost/";
            let prepared = crate::replica_validation::prepare(&serde_json::json!({"sink_uri":uri,"replica_config":{"scheduler":{"enable_table_across_nodes":true,"region_threshold":1,"region_count_per_span":10,"force_split":force,"write_key_threshold":write}}}), |_|async{Ok(())}).await.unwrap();
            crate::native_create::runtime_guard(&prepared.replica, uri)
                .await
                .unwrap();
            let spec = Split::from_replica(&prepared.replica);
            assert_eq!(spec.check_splittable, !force);
            assert_eq!(spec.per_span, 1);
            assert_eq!(
                spec.write_threshold,
                if write == 0 { 0 } else { 10 * 1024 * 1024 }
            );
            let old = serde_json::json!({"threshold":1,"per_span":1,"check_splittable":!force});
            if write == 0 {
                assert_eq!(serde_json::to_value(&spec).unwrap(), old);
                assert_eq!(
                    serde_json::from_value::<Split>(old)
                        .unwrap()
                        .write_threshold,
                    0
                );
            }
            assert_eq!(splittable(&table, Some(&spec)).unwrap(), force);
            assert_eq!(splittable(&weak, Some(&spec)).unwrap(), force);
            assert!(!splittable(&table, None).unwrap());
            assert!(!splittable(&weak, None).unwrap());
        }
    }

    #[test]
    fn native_region_groups_keep_remainder_first_and_the_exact_cap_boundary() {
        let fixture: serde_json::Value = serde_json::from_str(include_str!(
            "../../../../tests/fixtures/region-stepper-native.json"
        ))
        .unwrap();
        for case in fixture["cases"].as_array().unwrap() {
            let actual = groups(
                case["total"].as_u64().unwrap() as usize,
                case["per_span"].as_u64().unwrap() as usize,
                case["requested"].as_u64().unwrap() as usize,
            );
            assert_eq!(serde_json::json!(actual), case["groups"], "{case}");
        }
        assert_eq!(groups(20, 10, 0), vec![10, 10]);
        assert_eq!(groups(11, 4, 0), vec![4, 4, 3]);
        assert_eq!(groups(8, 100, 3), vec![3, 3, 2]);
        assert_eq!(groups(10001, 10, 0).len(), 1001);
        let capped = groups(10010, 10, 0);
        assert_eq!(capped.len(), 1000);
        assert_eq!(capped.iter().sum::<usize>(), 10010);
        assert_eq!(&capped[..11], &[11, 11, 11, 11, 11, 11, 11, 11, 11, 11, 10]);
    }
