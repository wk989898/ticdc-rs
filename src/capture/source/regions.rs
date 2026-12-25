//! Native Region-count grouping over an ordered, covering PD snapshot.
use super::*;

pub(crate) fn splittable(table: &Table, split: Option<&Split>) -> Result<bool> {
    if split.is_some_and(|spec| !spec.check_splittable) {
        return Ok(true);
    }
    let schema: serde_json::Value = serde_json::from_str(&table.fingerprint)?;
    Ok(table.primary
        && !schema["index_info"].as_array().is_some_and(|indexes| {
            indexes
                .iter()
                .any(|index| index["is_unique"] == true && index["is_primary"] != true)
        }))
}

#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
pub(crate) struct Split {
    pub threshold: usize,
    pub per_span: usize,
    #[serde(default, skip_serializing_if = "is_zero")]
    pub write_threshold: usize,
    pub check_splittable: bool,
    #[serde(default, skip_serializing_if = "Tuning::is_default")]
    pub tuning: Tuning,
}
/// Persisted with the split policy so failover and redo use the same settings.
#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(default)]
pub(crate) struct Tuning {
    pub balance_score_threshold: usize,
    pub min_traffic_percentage: f64,
    pub max_traffic_percentage: f64,
    pub region_count_refresh_interval: u64,
    pub scheduling_task_count_per_node: usize,
}
impl Default for Tuning {
    fn default() -> Self {
        Self {
            balance_score_threshold: 20,
            min_traffic_percentage: 0.8,
            max_traffic_percentage: 1.25,
            region_count_refresh_interval: 300_000_000_000,
            scheduling_task_count_per_node: 20,
        }
    }
}
impl Tuning {
    pub(crate) fn is_default(&self) -> bool {
        *self == Self::default()
    }
    pub(crate) fn refresh_interval(&self) -> Duration {
        if self.region_count_refresh_interval == 0 {
            Duration::from_secs(300)
        } else {
            Duration::from_nanos(self.region_count_refresh_interval)
        }
    }
}
fn is_zero(value: &usize) -> bool {
    *value == 0
}
impl Split {
    pub(crate) fn from_replica(replica: &serde_json::Value) -> Self {
        let scheduler = &replica["scheduler"];
        let defaults = Tuning::default();
        Self {
            tuning: Tuning {
                balance_score_threshold: scheduler["balance_score_threshold"]
                    .as_u64()
                    .map_or(defaults.balance_score_threshold, |v| v as usize),
                min_traffic_percentage: scheduler["min_traffic_percentage"]
                    .as_f64()
                    .unwrap_or(defaults.min_traffic_percentage),
                max_traffic_percentage: scheduler["max_traffic_percentage"]
                    .as_f64()
                    .unwrap_or(defaults.max_traffic_percentage),
                region_count_refresh_interval: scheduler["region_count_refresh_interval"]
                    .as_u64()
                    .unwrap_or(defaults.region_count_refresh_interval),
                // The pinned basic scheduler falls back to one for zero.
                scheduling_task_count_per_node: scheduler["scheduling_task_count_per_node"]
                    .as_u64()
                    .map_or(defaults.scheduling_task_count_per_node, |v| {
                        (v as usize).max(1)
                    }),
            },
            write_threshold: replica["scheduler"]["write_key_threshold"]
                .as_u64()
                .unwrap_or(0) as usize,
            check_splittable: replica["scheduler"]["enable_splittable_check"]
                .as_bool()
                .unwrap_or(true),
            threshold: replica["scheduler"]["region_threshold"].as_u64().unwrap() as usize,
            per_span: replica["scheduler"]["region_count_per_span"]
                .as_u64()
                .unwrap() as usize,
        }
    }

    pub(crate) async fn split(&self, pd: &mut Pd, span: &Span) -> Result<Vec<Span>> {
        self.split_count(pd, span, 0).await
    }

    pub(crate) async fn split_count(
        &self,
        pd: &mut Pd,
        span: &Span,
        requested: usize,
    ) -> Result<Vec<Span>> {
        let regions = pd
            .regions_for_spans(&[(span.start.clone(), span.end.clone())])
            .await?;
        let mut regions = regions.iter().collect::<Vec<_>>();
        regions.sort_unstable_by(|a, b| a.start.cmp(&b.start));
        ensure!(
            regions.first().is_some_and(|r| r.start == span.start)
                && regions.last().is_some_and(|r| r.end == span.end)
                && regions.windows(2).all(|p| p[0].end == p[1].start),
            "PD Region snapshot does not cover the requested span exactly"
        );
        if requested == 0 && (self.threshold == 0 || regions.len() <= self.threshold) {
            return Ok(vec![span.clone()]);
        }
        let mut start = 0;
        Ok(
            groups(regions.len(), self.per_span, requested.min(regions.len()))
                .into_iter()
                .map(|size| {
                    let end = start + size;
                    let result = Span {
                        table_id: span.table_id,
                        start: regions[start].start.clone(),
                        end: regions[end - 1].end.clone(),
                    };
                    start = end;
                    result
                })
                .collect(),
        )
    }
}

fn groups(total: usize, per_span: usize, requested: usize) -> Vec<usize> {
    // The pinned Go stepper caps only when the integer quotient exceeds 1000.
    let count = if requested > 0 {
        requested
    } else if total / per_span > 1000 {
        1000
    } else {
        total.div_ceil(per_span)
    };
    (0..count)
        .map(|i| total / count + usize::from(i < total % count))
        .collect()
}

#[cfg(test)]
mod tests {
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
            crate::native_create::assert_layout_admission(&prepared.replica, uri).await;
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
        let fixture: serde_json::Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/sql-batch-native.json"
        ))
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
            crate::native_create::assert_layout_admission(&prepared.replica, uri).await;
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
            "../../../tests/fixtures/region-stepper-native.json"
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
}

#[cfg(test)]
mod pinned_splittable_tests {
    use super::*;

    #[test]
    fn pinned_go_splittable_uses_all_nine_original_table_definitions() {
        let fixture: serde_json::Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/original-event-metadata-cases.json"
        ))
        .unwrap();
        let cases = fixture["split_cases"].as_array().unwrap();
        assert_eq!(cases.len(), 9);
        let assertions = fixture["cases"]["TestIsSplitable"]["assertions"]
            .as_array()
            .unwrap();
        assert_eq!(assertions.len(), 9);
        for (case, assertion) in cases.iter().zip(assertions) {
            assert_eq!(case["expected"], case["actual"]);
            assert_eq!(case["expected"], assertion["expected"]);
            assert_eq!(assertion["expected"], assertion["actual"]);
            assert!(assertion["case_name"]
                .as_str()
                .unwrap()
                .ends_with(case["name"].as_str().unwrap()));
            // Force mode admits the original no-key tables for observation; None
            // selects the production strict PK/no-UK predicate without bypassing it.
            let table = Table::from_value_mode(
                &case["table_info"],
                case["schema"].as_str().unwrap(),
                case["table_info"]["name"]["O"].as_str().unwrap(),
                true,
            )
            .unwrap();
            assert_eq!(
                splittable(&table, None).unwrap(),
                case["expected"],
                "{}",
                case["name"]
            );
        }
    }
}
