//! Native traffic score and merge limits shared by the measured scheduler.
use super::{Sample, Split};

#[derive(Default)]
pub(super) struct Heat {
    score: usize,
    latest: f64,
}
impl Heat {
    pub(super) fn observe(&mut self, rate: f32, threshold: usize, whole: bool) {
        // Native zero means a status without a throughput sample. Real idle
        // samples are one byte/second and reset the consecutive hot score.
        if rate == 0. {
            return;
        }
        if (whole && threshold == 0) || rate < threshold as f32 {
            self.score = 0;
        } else {
            self.score = self.score.saturating_add(1);
            if whole {
                self.latest = f64::from(rate);
            }
        }
        if !whole {
            self.latest = f64::from(rate);
        }
    }
    pub(super) fn requested(&self, threshold: usize, whole: bool) -> Option<usize> {
        (threshold > 0
            && (if whole {
                self.score >= 3
            } else {
                self.score > 3
            }))
        .then(|| (self.latest / threshold as f64).ceil() as usize * if whole { 2 } else { 1 })
    }
}

pub(super) fn whole_merge(spec: &Split, samples: &[Sample]) -> bool {
    (spec.threshold == 0 || samples.iter().map(|s| s.regions).sum::<usize>() <= spec.threshold / 2)
        && (spec.write_threshold == 0
            || (0..3).all(|i| {
                samples.iter().map(|s| s.traffic[i]).sum::<f64>()
                    <= spec.write_threshold as f64 / 2.
            }))
}

pub(super) fn merge_fits(spec: &Split, regions: usize, traffic: f64) -> bool {
    (spec.threshold == 0 || regions <= spec.threshold / 4 * 3)
        && (spec.write_threshold == 0 || traffic <= spec.write_threshold as f64 / 4. * 3.)
}

pub(super) fn merge_groups(spec: &Split, samples: &[Sample]) -> Vec<Vec<Sample>> {
    let mut groups = Vec::new();
    let mut selected = Vec::<Sample>::new();
    let mut count = 0;
    let mut traffic = 0.;
    for sample in samples {
        if selected
            .last()
            .is_some_and(|prev| prev.replica.capture != sample.replica.capture)
            || !merge_fits(spec, count + sample.regions, traffic + sample.traffic[0])
        {
            if selected.len() > 1 {
                groups.push(std::mem::take(&mut selected));
                if groups.len() == 8 {
                    return groups;
                }
            }
            selected.clear();
            count = 0;
            traffic = 0.;
        }
        count += sample.regions;
        traffic += sample.traffic[0];
        selected.push(sample.clone());
    }
    if selected.len() > 1 {
        groups.push(selected);
    }
    groups
}

pub(super) fn span_budget(spec: &Split, samples: &[Sample], captures: usize) -> usize {
    let regions = if spec.threshold > 0 {
        samples
            .iter()
            .map(|s| s.regions)
            .sum::<usize>()
            .div_ceil(spec.threshold)
    } else {
        0
    };
    let traffic = if spec.write_threshold > 0 {
        (samples.iter().map(|s| s.traffic[0]).sum::<f64>() / spec.write_threshold as f64).ceil()
            as usize
    } else {
        0
    };
    regions.max(traffic).max(captures).saturating_mul(2)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::source::{layout::Replica, Span};
    use serde_json::{json, Value};

    #[test]
    fn hot_scores_and_requested_splits_match_native_default_and_split_checkers() {
        let fixture: Value = serde_json::from_str(include_str!(
            "../../../../tests/fixtures/scheduler-write-native.json"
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
            "../../../../tests/fixtures/scheduler-write-native.json"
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
}
