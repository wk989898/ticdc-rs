//! Native logpuller lock fences and bounded, cancellable background cleanup.
use super::{resolve_region, Pd};
use std::{
    collections::{BTreeMap, BTreeSet},
    ops::Bound::{Excluded, Included, Unbounded},
    sync::{Arc, Mutex, OnceLock},
    time::Duration,
};
use tokio::{
    sync::{OwnedSemaphorePermit, Semaphore},
    task::JoinSet,
    time::Instant,
};

const TICK: Duration = Duration::from_secs(2);
const FENCE: Duration = Duration::from_secs(4);
const COOLDOWN: Duration = Duration::from_secs(10);
const MAX_REGIONS: usize = 4096;
type Key = (u64, u64); // Source cluster and physical region; classic keyspace0.

struct Limit {
    permits: Arc<Semaphore>,
    regions: Mutex<BTreeMap<Key, (bool, Instant)>>,
}
impl Default for Limit {
    fn default() -> Self {
        Self {
            permits: Arc::new(Semaphore::new(2)),
            regions: Mutex::default(),
        }
    }
}
struct Running {
    limit: Arc<Limit>,
    key: Key,
    _permit: OwnedSemaphorePermit,
}
impl Drop for Running {
    fn drop(&mut self) {
        self.limit
            .regions
            .lock()
            .unwrap()
            .insert(self.key, (false, Instant::now() + COOLDOWN));
    }
}
impl Limit {
    fn take(self: &Arc<Self>, key: Key) -> Option<Running> {
        let permit = self.permits.clone().try_acquire_owned().ok()?;
        let now = Instant::now();
        let mut regions = self.regions.lock().unwrap();
        if regions
            .get(&key)
            .is_some_and(|&(pending, until)| pending || now < until)
        {
            return None;
        }
        if regions.len() >= MAX_REGIONS {
            regions.retain(|_, (pending, until)| *pending || now < *until);
            if regions.len() >= MAX_REGIONS {
                return None;
            }
        }
        regions.insert(key, (true, now));
        Some(Running {
            limit: self.clone(),
            key,
            _permit: permit,
        })
    }
}
pub(crate) struct RegionState<'a> {
    pub id: u64,
    pub request: u64,
    pub resolved: u64,
    pub initialized: bool,
    pub start: &'a [u8],
    pub end: &'a [u8],
}
struct Scope {
    initialized: bool,
    coverage: Vec<(Vec<u8>, Vec<u8>)>,
    resolved: u64,
    updated: Instant,
}
impl Scope {
    fn observe(
        &mut self,
        bounds: &(Vec<u8>, Vec<u8>),
        regions: &[RegionState<'_>],
        now: Instant,
    ) -> Option<u64> {
        let mut covered = bounds.0.as_slice();
        let mut complete = true;
        for region in regions {
            complete &= region.start <= covered;
            covered = covered.max(region.end);
            if !self.initialized && region.initialized {
                self.coverage.push((
                    region.start.max(bounds.0.as_slice()).to_vec(),
                    region.end.min(bounds.1.as_slice()).to_vec(),
                ));
            }
        }
        if !self.initialized {
            self.coverage.sort_unstable();
            let mut merged: Vec<(Vec<u8>, Vec<u8>)> = vec![];
            for (start, end) in std::mem::take(&mut self.coverage) {
                if let Some(last) = merged.last_mut().filter(|last| start <= last.1) {
                    if end > last.1 {
                        last.1 = end;
                    }
                } else {
                    merged.push((start, end));
                }
            }
            self.coverage = merged;
            self.initialized = self.coverage.len() == 1
                && self.coverage[0].0 <= bounds.0
                && self.coverage[0].1 >= bounds.1;
            if self.initialized {
                self.coverage.clear();
            }
        }
        if !complete || covered < bounds.1.as_slice() {
            return None;
        }
        let resolved = regions.iter().map(|r| r.resolved).min()?;
        // A source retry must not roll back a frontier already observed for
        // this subscription, just as native span resolvedTs is monotonic.
        if resolved > self.resolved {
            self.resolved = resolved;
            self.updated = now;
        }
        (self.initialized && now.duration_since(self.updated) >= FENCE).then_some(self.resolved)
    }
}
pub(crate) struct Background {
    checked: Instant,
    scopes: BTreeMap<(Vec<u8>, Vec<u8>), Scope>,
    cursor: u64,
    tasks: JoinSet<()>,
}
impl Default for Background {
    fn default() -> Self {
        Self {
            checked: Instant::now(),
            scopes: BTreeMap::new(),
            cursor: 0,
            tasks: JoinSet::new(),
        }
    }
}
fn target(resolved: u64, current: u64) -> Option<u64> {
    let fence = (resolved >> 18)
        .checked_add(FENCE.as_millis() as u64)?
        .checked_mul(1 << 18)?;
    (fence > resolved && current >= fence).then_some(fence)
}
impl Background {
    pub(crate) fn poll<'a>(
        &mut self,
        pd: &Pd,
        spans: &[(Vec<u8>, Vec<u8>)],
        regions: impl Iterator<Item = RegionState<'a>>,
    ) {
        let now = Instant::now();
        if now.duration_since(self.checked) < TICK {
            return;
        }
        self.checked = now;
        while let Some(result) = self.tasks.try_join_next() {
            if let Err(error) = result {
                log::warn!("background lock resolver task: {error}");
            }
        }
        let mut regions = regions.collect::<Vec<_>>();
        // Active PD subscription intervals are disjoint. Index them once so
        // unrelated physical table spans do not rescan every Region.
        regions.sort_unstable_by(|a, b| a.start.cmp(b.start));
        let wanted = spans.iter().cloned().collect::<BTreeSet<_>>();
        self.scopes.retain(|bounds, _| wanted.contains(bounds));
        let mut eligible = BTreeMap::new();
        for bounds in wanted {
            let first = regions.partition_point(|r| r.end <= bounds.0.as_slice());
            let last = first + regions[first..].partition_point(|r| r.start < bounds.1.as_slice());
            let selected = &regions[first..last];
            let scope = self.scopes.entry(bounds.clone()).or_insert_with(|| Scope {
                initialized: false,
                coverage: vec![],
                resolved: 0,
                updated: now,
            });
            let Some(resolved) = scope.observe(&bounds, selected, now) else {
                continue;
            };
            let Some(cutoff) = target(resolved, u64::MAX) else {
                continue;
            };
            for region in selected
                .iter()
                .filter(|r| r.initialized && r.resolved < cutoff)
            {
                eligible
                    .entry(region.id)
                    .and_modify(|value: &mut (u64, u64)| value.1 = value.1.min(resolved))
                    .or_insert((region.request, resolved));
            }
        }
        static LIMIT: OnceLock<Arc<Limit>> = OnceLock::new();
        let limit = LIMIT.get_or_init(|| Arc::new(Limit::default()));
        // Retain the existing per-cluster concurrency, cooldown and fair cursor.
        for (&region, &(request, resolved)) in eligible
            .range((Excluded(self.cursor), Unbounded))
            .chain(eligible.range((Unbounded, Included(self.cursor))))
        {
            let Some(running) = limit.take((pd.cluster_id, region)) else {
                continue;
            };
            let mut pd = pd.clone();
            self.cursor = region;
            self.tasks.spawn(async move {
                let _running=running;
                let result=async {
                    let(physical,logical)=pd.tso().await?;
                    let current=(physical as u64)<<18|logical as u64;
                    if let Some(cutoff)=target(resolved,current) {
                        let counts=resolve_region(pd,region,cutoff,true).await?;
                        log::info!("background lock resolution completed region={region} request={request} cutoff={cutoff} scanned={} resolved={}",counts.scanned,counts.resolved);
                    }
                    Ok::<_,anyhow::Error>(())
                }.await;
                if let Err(error)=result {log::warn!("background lock resolution retry region={region}: {error:#}");}
            });
        }
    }
}

#[cfg(test)]
#[path = "background/tests.rs"]
mod tests;

#[cfg(test)]
#[path = "background/scope_test.rs"]
mod scope_test;
