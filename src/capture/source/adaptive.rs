//! Region-driven native table-group scheduling. Decisions use three measured
//! traffic samples, live owners and acknowledged range frontiers, never API
//! inventory counts. Installation is performed by the delivery boundary owner.
mod traffic;
use super::{
    layout::{Layout, Plan, Replica},
    regions::Split,
    Pd, Span,
};
use anyhow::{ensure, Result};
use std::{
    collections::{BTreeMap, BTreeSet},
    time::{Duration, Instant},
};

pub(crate) const PERIOD: Duration = Duration::from_secs(2);
#[derive(Clone)]
pub(crate) struct Status {
    pub table: i64,
    pub replica: String,
    pub checkpoint: u64,
    pub bytes: u64,
    pub working: bool,
}
struct History {
    bytes: u64,
    traffic: [f64; 3],
    samples: u8,
    heat: traffic::Heat,
}
#[derive(Default)]
pub(crate) struct Scheduler {
    pub(crate) default_balance: Option<super::default_balance::Gate>,
    default_cycle: Option<bool>,
    last: Option<Instant>,
    histories: BTreeMap<String, History>,
    merges: BTreeMap<(i64, i64), usize>,
    pub regions: BTreeMap<i64, Vec<Span>>,
    pub weights: BTreeMap<i64, Vec<u64>>,
    pub written_at: u64,
    region_ids: BTreeMap<i64, Vec<u64>>,
    refreshed: Option<Instant>,
    weights_refreshed: Option<Instant>,
    balances: BTreeMap<(i64, i64), Balance>,
}
#[derive(Default)]
struct Balance {
    nodes: (String, String),
    cause: (bool, bool),
    checks: usize,
}
impl Balance {
    fn update(&mut self, low: &str, high: &str, cause: (bool, bool)) {
        let keep = match self.cause {
            (true, true) if self.nodes.0 == low && self.nodes.1 == high => Some((true, true)),
            (true, true) if self.nodes.0 == low => Some((true, false)),
            (true, true) if self.nodes.1 == high => Some((false, true)),
            (true, false) if self.nodes.0 == low => Some((true, false)),
            (false, true) if self.nodes.1 == high => Some((false, true)),
            _ => None,
        };
        if let Some(cause) = keep.filter(|_| self.checks > 0) {
            self.cause = cause;
            self.checks += 1;
        } else {
            *self = Self {
                nodes: (low.into(), high.into()),
                cause,
                checks: 1,
            };
        }
    }
}
#[derive(Clone)]
struct Sample {
    replica: Replica,
    checkpoint: u64,
    traffic: [f64; 3],
    regions: usize,
}
#[derive(Debug)]
pub(crate) struct Reconfigure;
impl std::fmt::Display for Reconfigure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("adaptive source layout changed; rebuild from acknowledged range progress")
    }
}
impl std::error::Error for Reconfigure {}

impl Scheduler {
    pub(crate) fn with_default_balance(gate: Option<super::default_balance::Gate>) -> Self {
        Self {
            default_balance: gate,
            ..Default::default()
        }
    }
    pub(crate) fn default_due(&mut self) -> bool {
        let due = self
            .default_balance
            .as_mut()
            .is_some_and(super::default_balance::Gate::take_tick);
        self.default_cycle = Some(due);
        due
    }
    pub(crate) fn record_tick(&mut self) {
        self.last = Some(Instant::now());
    }
    pub(crate) fn due(&self) -> bool {
        self.last.is_none_or(|at| at.elapsed() >= PERIOD)
    }
    /// Only the source-facing owner refreshes this snapshot. Redo SQL replay
    /// consumes its archived copy without reconnecting to the source or PD.
    fn regions_due(&self, tuning: &super::regions::Tuning) -> bool {
        self.refreshed
            .is_none_or(|at| at.elapsed() >= tuning.refresh_interval())
    }
    pub(crate) async fn refresh(&mut self, pd: &mut Pd, plan: &Plan, spec: &Split) -> Result<()> {
        let expired = self.regions_due(&spec.tuning);
        let mut present = BTreeSet::new();
        for layout in plan.tables.values() {
            for physical in &layout.physical {
                present.insert(*physical);
                if !expired && self.regions.contains_key(physical) {
                    continue;
                }
                let mut spans = layout
                    .spans
                    .iter()
                    .filter(|r| r.span.table_id == *physical)
                    .map(|r| &r.span)
                    .collect::<Vec<_>>();
                spans.sort_by(|a, b| a.start.cmp(&b.start));
                if spans.is_empty() {
                    continue;
                }
                let start = spans[0].start.clone();
                let end = spans.last().unwrap().end.clone();
                let mut raw = pd.regions_for_spans(&[(start, end)]).await?;
                raw.sort_by(|a, b| a.start.cmp(&b.start));
                self.region_ids
                    .insert(*physical, raw.iter().map(|r| r.region.id).collect());
                let regions = raw
                    .into_iter()
                    .map(|r| Span {
                        table_id: *physical,
                        start: r.start,
                        end: r.end,
                    })
                    .collect();
                self.regions.insert(*physical, regions);
            }
        }
        self.regions.retain(|id, _| present.contains(id));
        self.region_ids.retain(|id, _| present.contains(id));
        self.weights.retain(|id, _| present.contains(id));
        if expired {
            self.refreshed = Some(Instant::now());
        }
        if self
            .weights_refreshed
            .is_none_or(|at| at.elapsed() >= Duration::from_secs(5))
        {
            self.weights_refreshed = Some(Instant::now());
            for (physical, regions) in &self.regions {
                let ids = &self.region_ids[physical];
                match written_bytes(pd, &regions[0].start, &regions.last().unwrap().end).await {
                    Ok(writes) if ids.iter().all(|id| writes.contains_key(id)) => {
                        self.weights
                            .insert(*physical, ids.iter().map(|id| writes[id]).collect());
                    }
                    Ok(_) => {
                        self.weights.remove(physical);
                    }
                    Err(error) => {
                        self.weights.remove(physical);
                        log::warn!("adaptive Region write statistics unavailable: {error:#}");
                    }
                }
            }
            let (physical, logical) = pd.tso().await?;
            self.written_at = (physical as u64) << 18 | logical as u64;
        }
        Ok(())
    }
    pub(crate) fn plan(
        &mut self,
        spec: &Split,
        original: &Plan,
        statuses: &[Status],
        captures: &[(String, String)],
        now_ts: u64,
    ) -> Result<Option<Plan>> {
        if captures.is_empty() {
            return Ok(None);
        }
        let now = Instant::now();
        let elapsed = self.last.map_or(PERIOD, |last| now.duration_since(last));
        if elapsed < PERIOD {
            return Ok(None);
        }
        self.last = Some(now);
        // Redo shares this cycle with its count planner. The SQL maintainer
        // counts in its separate task, so its pump consumes the same signal.
        let default_allowed = self.default_cycle.take().unwrap_or_else(|| {
            self.default_balance
                .as_mut()
                .is_none_or(|gate| gate.take_tick())
        });
        if spec.threshold == 0 && spec.write_threshold == 0 {
            return Ok(None);
        }
        let live = captures
            .iter()
            .map(|(id, _)| id.clone())
            .collect::<BTreeSet<_>>();
        let mut active = BTreeSet::new();
        let mut groups = BTreeMap::<(i64, i64), Vec<Sample>>::new();
        for (table, layout) in &original.tables {
            for replica in &layout.spans {
                active.insert(replica.id.clone());
                let Some(status) = statuses.iter().find(|s| {
                    s.table == *table
                        && s.replica == replica.id
                        && s.working
                        && live.contains(&replica.capture)
                }) else {
                    self.histories.remove(&replica.id);
                    self.merges.remove(&(*table, replica.span.table_id));
                    continue;
                };
                let Some(regions) = self.regions.get(&replica.span.table_id) else {
                    continue;
                };
                let count = regions
                    .iter()
                    .filter(|r| r.start < replica.span.end && replica.span.start < r.end)
                    .count();
                if count == 0 {
                    continue;
                }
                if !self.histories.contains_key(&replica.id) {
                    self.histories.insert(
                        replica.id.clone(),
                        History {
                            bytes: 0,
                            traffic: [0.; 3],
                            samples: 0,
                            heat: traffic::Heat::default(),
                        },
                    );
                }
                let history = self.histories.get_mut(&replica.id).unwrap();
                if status.bytes < history.bytes {
                    history.traffic = [0.; 3];
                    history.samples = 0;
                    history.heat = traffic::Heat::default();
                }
                let whole = layout
                    .spans
                    .iter()
                    .filter(|r| r.span.table_id == replica.span.table_id)
                    .count()
                    == 1;
                history.traffic.rotate_right(1);
                history.traffic[0] = (status.bytes.saturating_sub(history.bytes) as f64
                    / elapsed.as_secs_f64())
                .max(1.) as f32 as f64;
                history
                    .heat
                    .observe(history.traffic[0] as f32, spec.write_threshold, whole);
                history.bytes = status.bytes;
                history.samples = (history.samples + 1).min(3);
                if history.samples < 3 {
                    self.merges.remove(&(*table, replica.span.table_id));
                }
                if history.samples == 3
                    || layout
                        .spans
                        .iter()
                        .filter(|r| r.span.table_id == replica.span.table_id)
                        .count()
                        == 1
                {
                    groups
                        .entry((*table, replica.span.table_id))
                        .or_default()
                        .push(Sample {
                            replica: replica.clone(),
                            checkpoint: status.checkpoint,
                            traffic: history.traffic,
                            regions: count,
                        });
                }
            }
        }
        self.histories.retain(|id, _| active.contains(id));
        let mut plan = original.clone();
        for ((table, physical), mut samples) in groups {
            let expected = original.tables[&table]
                .spans
                .iter()
                .filter(|r| r.span.table_id == physical)
                .count();
            if samples.len() != expected {
                self.merges.remove(&(table, physical));
                continue;
            }
            samples.sort_by(|a, b| a.replica.span.start.cmp(&b.replica.span.start));
            if samples.len() == 1 && !default_allowed {
                continue;
            }
            ensure!(
                samples
                    .windows(2)
                    .all(|w| w[0].replica.span.end == w[1].replica.span.start),
                "adaptive spans are not adjacent"
            );
            let layout = plan.tables.get_mut(&table).unwrap();
            let mut did_split = false;
            for sample in &samples {
                let whole = samples.len() == 1;
                let hot = self.histories[&sample.replica.id]
                    .heat
                    .requested(spec.write_threshold, whole);
                let spans = if let Some(requested) = hot {
                    if sample.regions >= 5000 {
                        split(&self.regions[&physical], &sample.replica.span, requested)?
                    } else if (now_ts >> 18).saturating_sub(self.written_at >> 18) <= 30_000 {
                        let Some(weights) = self.weights.get(&physical) else {
                            continue;
                        };
                        weighted_split(
                            &self.regions[&physical],
                            weights,
                            &sample.replica.span,
                            requested,
                        )?
                    } else {
                        continue;
                    }
                } else {
                    if spec.threshold == 0
                        || sample.regions < spec.threshold
                        || (!whole && sample.regions == spec.threshold)
                    {
                        continue;
                    }
                    split(
                        &self.regions[&physical],
                        &sample.replica.span,
                        sample.regions.div_ceil(spec.threshold) * if whole { 2 } else { 1 },
                    )?
                };
                if spans.len() < 2 {
                    continue;
                }
                layout.spans.retain(|r| r.id != sample.replica.id);
                for (i, span) in spans.into_iter().enumerate() {
                    layout.spans.push(Replica {
                        id: uuid::Uuid::new_v4().to_string(),
                        capture: if samples.len() == 1 {
                            captures[i % captures.len()].0.clone()
                        } else {
                            sample.replica.capture.clone()
                        },
                        span,
                    });
                }
                did_split = true;
            }
            if did_split {
                self.merges.remove(&(table, physical));
                continue;
            }
            if samples.len() < 2 {
                self.merges.remove(&(table, physical));
                continue;
            }
            if traffic::whole_merge(spec, &samples) {
                let owners = samples
                    .iter()
                    .map(|s| s.replica.capture.clone())
                    .collect::<BTreeSet<_>>();
                if owners.len() == 1 {
                    merge(layout, &mut plan.merges, table, &samples);
                } else {
                    let target = samples[0].replica.capture.clone();
                    for r in layout
                        .spans
                        .iter_mut()
                        .filter(|r| r.span.table_id == physical)
                    {
                        r.capture = target.clone();
                    }
                }
                self.merges.remove(&(table, physical));
                continue;
            }
            if self.balance(
                &spec.tuning,
                layout,
                table,
                physical,
                &samples,
                &live,
                now_ts,
            )? {
                self.merges.remove(&(table, physical));
                continue;
            }
            let min_ts = samples.iter().map(|s| s.checkpoint).min().unwrap();
            let upper = traffic::span_budget(spec, &samples, captures.len());
            if (now_ts >> 18).saturating_sub(min_ts >> 18) > 30_000 || samples.len() <= upper {
                self.merges.remove(&(table, physical));
                continue;
            }
            let checks = self.merges.entry((table, physical)).or_default();
            *checks += 1;
            if *checks < 5 {
                continue;
            }
            let groups = traffic::merge_groups(spec, &samples);
            if groups.is_empty() {
                relocate(layout, &samples, &live, spec);
            } else {
                for group in groups {
                    merge(layout, &mut plan.merges, table, &group);
                }
            }
        }
        Ok((plan != *original).then_some(plan))
    }
    fn balance(
        &mut self,
        tuning: &super::regions::Tuning,
        layout: &mut Layout,
        table: i64,
        physical: i64,
        samples: &[Sample],
        captures: &BTreeSet<String>,
        now: u64,
    ) -> Result<bool> {
        let key = (table, physical);
        let mut totals = captures
            .iter()
            .map(|id| (id.clone(), [0_f64; 3]))
            .collect::<BTreeMap<_, _>>();
        for sample in samples {
            let rates = totals.get_mut(&sample.replica.capture).unwrap();
            for (i, rate) in rates.iter_mut().enumerate() {
                *rate += sample.traffic[i];
            }
        }
        let mut nodes = captures.iter().cloned().collect::<Vec<_>>();
        nodes.sort_by(|a, b| {
            totals[a][0].total_cmp(&totals[b][0]).then_with(|| {
                if physical % 2 == 1 {
                    a.cmp(b)
                } else {
                    b.cmp(a)
                }
            })
        });
        let low = nodes[0].clone();
        let high = nodes.last().unwrap().clone();
        let avg = (0..3)
            .map(|i| totals.values().map(|v| v[i]).sum::<f64>() / nodes.len() as f64)
            .collect::<Vec<_>>();
        let enough = totals
            .values()
            .any(|v| v.iter().any(|rate| *rate > 1024. * 1024.));
        let low_cause = (0..3).all(|i| totals[&low][i] <= avg[i] * tuning.min_traffic_percentage);
        // The native checker retains both causes when the low-node test passes;
        // it evaluates the high-node predicate only when that test fails.
        let high_cause = low_cause
            || (0..3).all(|i| {
                totals[&high][i] >= avg[i] * tuning.max_traffic_percentage
                    && totals[&high][i] >= 1024. * 1024.
            });
        if !enough || !(low_cause || high_cause) {
            self.balances.remove(&key);
            return Ok(false);
        }
        let state = self.balances.entry(key).or_default();
        state.update(&low, &high, (low_cause, high_cause));
        if state.checks < tuning.balance_score_threshold {
            return Ok(false);
        }
        let mut diff = (avg[0] - totals[&low][0]).min(totals[&high][0] - avg[0]);
        let mut spans = samples
            .iter()
            .filter(|s| s.replica.capture == high)
            .collect::<Vec<_>>();
        spans.sort_by(|a, b| {
            a.traffic[0]
                .total_cmp(&b.traffic[0])
                .then(a.replica.id.cmp(&b.replica.id))
        });
        let all = spans.clone();
        let mut moved = BTreeSet::new();
        while !spans.is_empty() && moved.len() < 4 {
            let Some(i) = spans.iter().rposition(|s| s.traffic[0] <= diff) else {
                break;
            };
            moved.insert(spans[i].replica.id.clone());
            diff -= spans[i].traffic[0];
            spans.truncate(i);
            if diff == 0. {
                break;
            }
        }
        self.balances.remove(&key);
        if !moved.is_empty() {
            for replica in &mut layout.spans {
                if moved.contains(&replica.id) {
                    replica.capture = low.clone();
                }
            }
            return Ok(true);
        }
        let sample = all
            .iter()
            .rfind(|s| s.traffic[0] <= 2. * diff)
            .copied()
            .unwrap_or(all[0]);
        let parts = if sample.regions >= 5000 {
            Some(split(&self.regions[&physical], &sample.replica.span, 2)?)
        } else if (now >> 18).saturating_sub(self.written_at >> 18) <= 30_000 {
            self.weights
                .get(&physical)
                .map(|weights| {
                    weighted_split(&self.regions[&physical], weights, &sample.replica.span, 2)
                })
                .transpose()?
        } else {
            None
        };
        if let Some(parts) = parts.filter(|parts| parts.len() > 1) {
            layout.spans.retain(|r| r.id != sample.replica.id);
            for (i, span) in parts.into_iter().enumerate() {
                layout.spans.push(Replica {
                    id: uuid::Uuid::new_v4().to_string(),
                    capture: if i % 2 == 0 {
                        low.clone()
                    } else {
                        high.clone()
                    },
                    span,
                });
            }
            return Ok(true);
        }
        Ok(false)
    }
}
fn merge(
    layout: &mut Layout,
    origins: &mut BTreeMap<String, Vec<Replica>>,
    table: i64,
    samples: &[Sample],
) {
    let first = &samples[0].replica;
    let last = &samples.last().unwrap().replica;
    let mut merged = first.clone();
    merged.id = uuid::Uuid::new_v4().to_string();
    merged.span.end = last.span.end.clone();
    let parents = samples
        .iter()
        .map(|s| s.replica.clone())
        .collect::<Vec<_>>();
    layout
        .spans
        .retain(|r| !parents.iter().any(|p| p.id == r.id));
    origins.insert(
        crate::span_sink::identity(table, &merged.id, &merged.span),
        parents,
    );
    layout.spans.push(merged);
}
fn relocate(layout: &mut Layout, samples: &[Sample], captures: &BTreeSet<String>, spec: &Split) {
    let mut traffic = captures
        .iter()
        .map(|id| (id.clone(), 0.))
        .collect::<BTreeMap<_, f64>>();
    for sample in samples {
        *traffic.get_mut(&sample.replica.capture).unwrap() += sample.traffic[0];
    }
    let min = traffic.values().copied().fold(f64::INFINITY, f64::min);
    let max = traffic.values().copied().fold(0., f64::max);
    let mut targets = captures.iter().collect::<Vec<_>>();
    targets.sort_by(|a, b| traffic[*a].total_cmp(&traffic[*b]).then(a.cmp(b)));
    if !samples.iter().any(|s| s.replica.capture == *targets[0]) {
        if let Some(sample) = samples
            .iter()
            .find(|s| s.replica.capture == **targets.last().unwrap())
        {
            layout
                .spans
                .iter_mut()
                .find(|r| r.id == sample.replica.id)
                .unwrap()
                .capture = targets[0].clone();
        }
        return;
    }
    let mut selected = BTreeSet::new();
    let mut moves = BTreeMap::<usize, String>::new();
    let adjacent = |i: usize, target: &str, moves: &BTreeMap<usize, String>| {
        let mut regions = samples[i].regions;
        let mut rate = samples[i].traffic[0];
        [i.checked_sub(1), (i + 1 < samples.len()).then_some(i + 1)]
            .into_iter()
            .flatten()
            .filter(|j| {
                let owner = moves.get(j).unwrap_or(&samples[*j].replica.capture);
                if owner == target
                    && traffic::merge_fits(
                        spec,
                        regions + samples[*j].regions,
                        rate + samples[*j].traffic[0],
                    )
                {
                    regions += samples[*j].regions;
                    rate += samples[*j].traffic[0];
                    true
                } else {
                    false
                }
            })
            .collect::<Vec<_>>()
    };
    for target in targets {
        for (i, sample) in samples.iter().enumerate() {
            if moves.len() >= 16 {
                break;
            }
            let owner = &sample.replica.capture;
            if owner == target || selected.contains(&i) {
                continue;
            }
            let neighbors = adjacent(i, target, &moves);
            if neighbors.is_empty() {
                continue;
            }
            let change = sample.traffic[0];
            let compensation = if traffic[owner] - change >= min && traffic[target] + change <= max
            {
                None
            } else {
                let Some((j, _)) = samples.iter().enumerate().find(|(j, s)| {
                    *j != i
                        && !selected.contains(j)
                        && moves.get(j).unwrap_or(&s.replica.capture) == target
                        && traffic[owner] - change + s.traffic[0] >= min
                        && traffic[owner] - change + s.traffic[0] <= max
                        && traffic[target] + change - s.traffic[0] >= min
                        && traffic[target] + change - s.traffic[0] <= max
                }) else {
                    continue;
                };
                Some(j)
            };
            let net = change - compensation.map_or(0., |j| samples[j].traffic[0]);
            *traffic.get_mut(owner).unwrap() -= net;
            *traffic.get_mut(target).unwrap() += net;
            moves.insert(i, target.clone());
            selected.insert(i);
            selected.extend(neighbors);
            if let Some(j) = compensation {
                moves.insert(j, owner.clone());
                selected.insert(j);
                selected.extend(adjacent(j, owner, &moves));
            }
        }
    }
    for (i, target) in moves {
        layout
            .spans
            .iter_mut()
            .find(|r| r.id == samples[i].replica.id)
            .unwrap()
            .capture = target;
    }
}

fn split(regions: &[Span], span: &Span, requested: usize) -> Result<Vec<Span>> {
    let mut selected = regions
        .iter()
        .filter(|r| r.start < span.end && span.start < r.end)
        .cloned()
        .collect::<Vec<_>>();
    selected.sort_by(|a, b| a.start.cmp(&b.start));
    ensure!(!selected.is_empty(), "adaptive span has no Region snapshot");
    ensure!(
        selected[0].start <= span.start && selected.last().unwrap().end >= span.end,
        "adaptive Region snapshot misses the span boundary"
    );
    selected[0].start = span.start.clone();
    selected.last_mut().unwrap().end = span.end.clone();
    ensure!(
        selected.windows(2).all(|w| w[0].end == w[1].start),
        "adaptive Region snapshot is not covering"
    );
    let count = requested.min(selected.len()).max(1);
    let mut start = 0;
    let mut spans = Vec::new();
    for i in 0..count {
        let end = start + selected.len() / count + usize::from(i < selected.len() % count);
        spans.push(Span {
            table_id: span.table_id,
            start: selected[start].start.clone(),
            end: selected[end - 1].end.clone(),
        });
        start = end;
    }
    Ok(spans)
}

async fn written_bytes(pd: &Pd, start: &[u8], end: &[u8]) -> Result<BTreeMap<u64, u64>> {
    let client = pd
        .tls
        .http()
        .timeout(Duration::from_secs(5))
        .redirect(reqwest::redirect::Policy::none())
        .build()?;
    let encoded = |key: &[u8]| key.iter().map(|b| format!("%{b:02X}")).collect::<String>();
    let mut cursor = start.to_vec();
    let mut result = BTreeMap::new();
    loop {
        let mut url = pd.http_url("/pd/api/v1/regions/key").await?;
        url.set_query(Some(&format!(
            "key={}&end_key={}&limit=1024",
            encoded(&cursor),
            encoded(end)
        )));
        let body: serde_json::Value = client
            .get(url)
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?;
        let rows = body["regions"]
            .as_array()
            .ok_or_else(|| anyhow::anyhow!("PD has no Region statistics"))?;
        for row in rows {
            if let (Some(id), Some(bytes)) = (row["id"].as_u64(), row["written_bytes"].as_u64()) {
                result.insert(id, bytes);
            }
        }
        if rows.len() < 1024 {
            break;
        }
        let raw = rows.last().unwrap()["end_key"]
            .as_str()
            .ok_or_else(|| anyhow::anyhow!("PD Region end key missing"))?;
        ensure!(raw.len() % 2 == 0, "invalid PD Region end key");
        let next = raw
            .as_bytes()
            .chunks_exact(2)
            .map(|p| Ok(u8::from_str_radix(std::str::from_utf8(p)?, 16)?))
            .collect::<Result<Vec<_>>>()?;
        if next.is_empty() || next.as_slice() >= end {
            break;
        }
        ensure!(next > cursor, "PD Region scan made no progress");
        cursor = next;
    }
    Ok(result)
}

fn weighted_split(
    regions: &[Span],
    weights: &[u64],
    span: &Span,
    requested: usize,
) -> Result<Vec<Span>> {
    ensure!(
        regions.len() == weights.len(),
        "Region write statistics do not match the boundary snapshot"
    );
    let mut selected = regions
        .iter()
        .zip(weights)
        .filter(|(r, _)| r.start < span.end && span.start < r.end)
        .map(|(r, w)| (r.clone(), u128::from(*w) + 1))
        .collect::<Vec<_>>();
    ensure!(!selected.is_empty(), "weighted span has no Region snapshot");
    selected.sort_by(|a, b| a.0.start.cmp(&b.0.start));
    ensure!(
        selected[0].0.start <= span.start
            && selected.last().unwrap().0.end >= span.end
            && selected.windows(2).all(|w| w[0].0.end == w[1].0.start),
        "weighted Region snapshot is not covering"
    );
    selected[0].0.start = span.start.clone();
    selected.last_mut().unwrap().0.end = span.end.clone();
    let count = requested.max(1);
    let total = selected.iter().map(|(_, w)| *w).sum::<u128>();
    let limit = total / count as u128;
    let mut remaining = count;
    let mut remaining_weight = total;
    let mut start = 0;
    let mut weight = 0;
    let mut result = Vec::new();
    for i in 0..selected.len() {
        weight += selected[i].1;
        if remaining == 1 {
            if remaining_weight < limit {
                result.push(Span {
                    table_id: span.table_id,
                    start: selected[start].0.start.clone(),
                    end: selected.last().unwrap().0.end.clone(),
                });
                break;
            }
            if limit > 0 {
                remaining = (remaining_weight / limit) as usize;
            }
        }
        if selected.len() - i <= remaining || weight > limit {
            result.push(Span {
                table_id: span.table_id,
                start: selected[start].0.start.clone(),
                end: selected[i].0.end.clone(),
            });
            remaining = remaining.saturating_sub(1);
            remaining_weight -= weight;
            weight = 0;
            start = i + 1;
        }
    }
    Ok(result)
}

#[cfg(test)]
#[path = "adaptive/tests.rs"]
mod tests;
