//! Active changefeed GC leases and renewal failures.
use prometheus::{core::Collector, proto::MetricFamily, GaugeVec, IntCounterVec, Opts};
use std::{
    collections::HashMap,
    sync::{LazyLock, Mutex},
    time::{Duration, Instant},
};

static FEEDS: LazyLock<Mutex<HashMap<[String; 3], Feed>>> = LazyLock::new(Mutex::default);
const LABELS: &[&str] = &["keyspace", "keyspace_id", "changefeed"];

struct Feed {
    leases: HashMap<String, Lease>,
    errors: u64,
    cancelled: u64,
    updated: Instant,
}

struct Lease {
    point: Option<u64>,
    started: Instant,
    expires: Instant,
}

pub(crate) struct Renewal {
    labels: [String; 3],
    service: String,
    started: Instant,
    ttl: Duration,
    finished: bool,
}

impl Renewal {
    pub(crate) fn new(
        owner: &str,
        keyspace: Option<&crate::source::KeyspaceIdentity>,
        service: &str,
        ttl: i64,
    ) -> Option<Self> {
        let (name, scoped) = super::managed_name(owner)?;
        if scoped && keyspace.is_none() || ttl <= 0 {
            return None;
        }
        let (space, id) = keyspace.map_or(("default", 0), |space| (space.name.as_str(), space.id));
        Some(Self {
            labels: [
                space.to_owned(),
                id.to_string(),
                name.split('/').next()?.to_owned(),
            ],
            service: service.to_owned(),
            started: Instant::now(),
            ttl: Duration::from_secs(ttl as u64),
            finished: false,
        })
    }

    pub(crate) fn finish(mut self, point: Option<u64>) {
        self.record(point, false);
        self.finished = true;
    }

    fn record(&self, point: Option<u64>, cancelled: bool) {
        let now = Instant::now();
        let mut feeds = FEEDS.lock().unwrap();
        let feed = feeds.entry(self.labels.clone()).or_insert_with(|| Feed {
            leases: HashMap::new(),
            errors: 0,
            cancelled: 0,
            updated: now,
        });
        feed.updated = feed.updated.max(now);
        if point.is_none() {
            if cancelled {
                feed.cancelled += 1;
            } else {
                feed.errors += 1;
            }
        }
        if feed
            .leases
            .get(&self.service)
            .is_some_and(|lease| lease.started > self.started)
        {
            return;
        }
        feed.leases.insert(
            self.service.clone(),
            Lease {
                point,
                started: self.started,
                expires: self.started + self.ttl,
            },
        );
    }
}

impl Drop for Renewal {
    fn drop(&mut self) {
        if !self.finished {
            self.record(None, true);
        }
    }
}

pub(crate) fn release(service: &str) {
    for feed in FEEDS.lock().unwrap().values_mut() {
        feed.leases.remove(service);
    }
}

pub(super) fn gather() -> Vec<MetricFamily> {
    let minimum = GaugeVec::new(
        Opts::new(
            "ticdc_changefeed_gc_barrier_ts",
            "Oldest verified unexpired changefeed GC service safepoint on this capture, in Unix milliseconds.",
        ),
        LABELS,
    )
    .unwrap();
    let failures = IntCounterVec::new(
        Opts::new(
            "ticdc_changefeed_gc_renewal_failures_total",
            "Changefeed GC renewals that returned an error or were cancelled before verification.",
        ),
        &["keyspace", "keyspace_id", "changefeed", "outcome"],
    )
    .unwrap();
    let now = Instant::now();
    let mut feeds = FEEDS.lock().unwrap();
    feeds.retain(|_, feed| {
        feed.leases.retain(|_, lease| lease.expires > now);
        !feed.leases.is_empty() || now.duration_since(feed.updated) < Duration::from_secs(2 * 3600)
    });
    for (labels, feed) in feeds.iter() {
        let [space, id, name] = labels.each_ref().map(String::as_str);
        if let Some(point) = feed.leases.values().filter_map(|lease| lease.point).min() {
            minimum
                .with_label_values(&[space, id, name])
                .set((point >> 18) as f64);
        }
        failures
            .with_label_values(&[space, id, name, "error"])
            .inc_by(feed.errors);
        failures
            .with_label_values(&[space, id, name, "cancelled"])
            .inc_by(feed.cancelled);
    }
    minimum
        .collect()
        .into_iter()
        .chain(failures.collect())
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn metric(name: &str, outcome: Option<&str>) -> Option<f64> {
        gather()
            .into_iter()
            .find(|family| family.get_name() == name)?
            .get_metric()
            .iter()
            .find(|sample| {
                let has_label = |key, value| {
                    sample
                        .get_label()
                        .iter()
                        .any(|label| label.get_name() == key && label.get_value() == value)
                };
                has_label("changefeed", "test-gc-metrics")
                    && outcome.is_none_or(|outcome| has_label("outcome", outcome))
            })
            .map(|sample| {
                outcome.map_or_else(
                    || sample.get_gauge().get_value(),
                    |_| sample.get_counter().get_value(),
                )
            })
    }

    #[test]
    fn gc_metrics_track_the_oldest_verified_lease_and_failed_renewals() {
        let owner = "1:managed:test:test-gc-metrics";
        let renew = |service| Renewal::new(owner, None, service, 60).unwrap();
        renew("gc-test-root").finish(Some(100 << 18));
        renew("gc-test-child").finish(Some(80 << 18));
        assert_eq!(metric("ticdc_changefeed_gc_barrier_ts", None), Some(80.0));
        renew("gc-test-child").finish(None);
        assert_eq!(metric("ticdc_changefeed_gc_barrier_ts", None), Some(100.0));
        assert_eq!(
            metric("ticdc_changefeed_gc_renewal_failures_total", Some("error")),
            Some(1.0)
        );
        drop(renew("gc-test-root"));
        assert_eq!(metric("ticdc_changefeed_gc_barrier_ts", None), None);
        assert_eq!(
            metric(
                "ticdc_changefeed_gc_renewal_failures_total",
                Some("cancelled")
            ),
            Some(1.0)
        );
        renew("gc-test-root").finish(Some(90 << 18));
        release("gc-test-root");
        assert_eq!(metric("ticdc_changefeed_gc_barrier_ts", None), None);
    }
}
