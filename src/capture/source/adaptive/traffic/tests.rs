    use super::*;
    use crate::source::{layout::Replica, Span};
    use serde_json::{json, Value};

    #[test]
    fn hot_scores_and_requested_splits_match_native_default_and_split_checkers() {
        let fixture: Value = serde_json::from_str(include_str!(
            "../../../../../tests/fixtures/scheduler-write-native.json"
        ))
        .unwrap();
        for case in fixture["cases"].as_array().unwrap() {
            let whole = case["whole"].as_bool().unwrap();
            let threshold = case["threshold"].as_u64().unwrap() as usize;
            let mut heat = Heat::default();
            for step in case["steps"].as_array().unwrap() {
                heat.observe(step["rate"].as_f64().unwrap() as f32, threshold, whole);
                assert_eq!(
                    (
                        heat.score,
                        heat.latest,
                        heat.requested(threshold, whole).unwrap_or(0)
                    ),
                    (
                        step["score"].as_u64().unwrap() as usize,
                        step["latest"].as_f64().unwrap(),
                        step["requested"].as_u64().unwrap() as usize
                    ),
                    "{case}"
                );
            }
        }
    }

    #[test]
    fn whole_and_partial_merges_match_native_recent_traffic_and_region_limits() {
        let fixture: Value = serde_json::from_str(include_str!(
            "../../../../../tests/fixtures/scheduler-write-native.json"
        ))
        .unwrap();
        for case in fixture["merges"].as_array().unwrap() {
            let spec = Split {
                tuning: Default::default(),
                threshold: case["region_threshold"].as_u64().unwrap() as usize,
                write_threshold: case["threshold"].as_u64().unwrap() as usize,
                per_span: 10,
                check_splittable: true,
            };
            let samples = case["rates"]
                .as_array()
                .unwrap()
                .iter()
                .enumerate()
                .map(|(i, rates)| Sample {
                    replica: Replica {
                        id: i.to_string(),
                        capture: "a".into(),
                        span: Span {
                            table_id: 100,
                            start: vec![i as u8],
                            end: vec![i as u8 + 1],
                        },
                    },
                    checkpoint: 1,
                    traffic: std::array::from_fn(|j| rates[j].as_f64().unwrap()),
                    regions: case["counts"][i].as_u64().unwrap() as usize,
                })
                .collect::<Vec<_>>();
            assert_eq!(
                whole_merge(&spec, &samples),
                !case["whole"].as_array().unwrap().is_empty(),
                "{case}"
            );
            let groups = merge_groups(&spec, &samples)
                .iter()
                .map(|g| {
                    g.iter()
                        .map(|s| s.replica.id.parse::<usize>().unwrap())
                        .collect::<Vec<_>>()
                })
                .collect::<Vec<_>>();
            assert_eq!(json!(groups), case["partial"], "{case}");
        }
    }
