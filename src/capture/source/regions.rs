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
#[path = "regions/tests.rs"]
mod tests;

#[cfg(test)]
#[path = "regions/pinned_splittable_tests.rs"]
mod pinned_splittable_tests;
