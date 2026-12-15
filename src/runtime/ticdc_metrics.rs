//! Metrics whose observations belong to the capture performing the work.
use prometheus::{
    core::Collector, proto::MetricFamily, Histogram, HistogramOpts, HistogramVec, IntCounter,
    IntCounterVec, IntGauge, Opts, Registry,
};
use std::collections::HashMap;
use std::sync::{
    atomic::{AtomicI64, AtomicU64, Ordering},
    LazyLock, Mutex,
};

#[path = "ticdc_metrics/pipeline.rs"]
pub(crate) mod pipeline;
#[path = "ticdc_metrics/sink.rs"]
pub(crate) mod sink;
#[path = "ticdc_metrics/operations.rs"]
pub(crate) mod operations;
#[path = "ticdc_metrics/gc.rs"]
pub(crate) mod gc;

pub(crate) static CAPTURE: LazyLock<Capture> = LazyLock::new(Capture::new);

pub(crate) struct Capture {
    registry: Registry,
    pub ownership: IntCounter,
    pub etcd_health: Histogram,
    pub pull_events: IntCounterVec,
    pub pull_errors: IntCounterVec,
    pub resolved_batch: HistogramVec,
    pub regions: IntGauge,
    memory_quota: prometheus::IntGaugeVec,
    pub store_subscriptions: IntGauge,
    pub store_writes: IntCounter,
    pub store_write_bytes: IntCounter,
    pub store_write_time: Histogram,
    pub store_write_size: Histogram,
    pub store_reads: IntCounter,
    pub store_read_bytes: IntCounterVec,
    pub store_read_time: HistogramVec,
    pub store_compressed_rows: IntCounter,
    pub store_input: IntCounterVec,
    pub store_disk: IntGauge,
    frontier: Mutex<HashMap<u64, u64>>,
    next_subscription: AtomicU64,
}

fn register<T: Collector + Clone + 'static>(registry: &Registry, metric: T) -> T {
    registry
        .register(Box::new(metric.clone()))
        .expect("valid capture metric");
    metric
}

impl Capture {
    fn new() -> Self {
        let registry = Registry::new();
        let counter = |name, help| register(&registry, IntCounter::new(name, help).unwrap());
        let gauge = |name, help| register(&registry, IntGauge::new(name, help).unwrap());
        let counter_vec = |name, help, labels: &[&str]| {
            register(
                &registry,
                IntCounterVec::new(Opts::new(name, help), labels).unwrap(),
            )
        };
        let histogram = |name, help, buckets| {
            register(
                &registry,
                Histogram::with_opts(HistogramOpts::new(name, help).buckets(buckets)).unwrap(),
            )
        };
        let timing = || {
            crate::sorter::telemetry::LIMITS_MS
                .iter()
                .map(|ms| *ms as f64 / 1000.0)
                .collect()
        };
        let histogram_vec = |name, help, buckets, labels: &[&str]| {
            register(
                &registry,
                HistogramVec::new(HistogramOpts::new(name, help).buckets(buckets), labels).unwrap(),
            )
        };
        Self {
            ownership: counter(
                "ticdc_owner_ownership_counter",
                "Seconds spent serving as the coordinator.",
            ),
            etcd_health: histogram(
                "ticdc_server_etcd_health_check_duration",
                "Duration of a successful capture ownership check against etcd in seconds.",
                timing(),
            ),
            pull_events: counter_vec(
                "ticdc_kvclient_pull_event_count",
                "Events read from TiKV CDC streams.",
                &["type"],
            ),
            pull_errors: counter_vec(
                "ticdc_kvclient_event_feed_error_count",
                "Errors received from TiKV CDC streams.",
                &["type"],
            ),
            resolved_batch: histogram_vec(
                "ticdc_kvclient_batch_resolved_event_size",
                "Number of regions in a batched TiKV resolved event.",
                vec![
                    1., 2., 4., 8., 16., 32., 64., 128., 256., 512., 1024., 4096.,
                ],
                &["type"],
            ),
            regions: gauge(
                "ticdc_subscription_client_subscribed_region_count",
                "TiKV region ranges held by local pullers.",
            ),
            memory_quota: register(
                &registry,
                prometheus::IntGaugeVec::new(
                    Opts::new(
                        "ticdc_log_puller_memory_quota",
                        "Byte budget and current charge for physical puller receive queues.",
                    ),
                    &["type"],
                )
                .unwrap(),
            ),
            store_subscriptions: gauge(
                "ticdc_event_store_subscription_num",
                "Number of active local event store subscriptions.",
            ),
            store_writes: counter(
                "ticdc_event_store_write_requests_count",
                "Completed event store storage commits.",
            ),
            store_write_bytes: counter(
                "ticdc_event_store_write_bytes",
                "Bytes written to the event store, including keys and indexes.",
            ),
            store_write_time: histogram(
                "ticdc_event_store_write_duration",
                "Duration of event store storage commits in seconds.",
                timing(),
            ),
            store_write_size: histogram(
                "ticdc_event_store_write_batch_size",
                "Bytes per event store storage commit.",
                vec![
                    256., 1024., 4096., 16384., 65536., 262144., 1048576., 4194304., 16777216.,
                ],
            ),
            store_reads: counter(
                "ticdc_event_store_scan_requests_count",
                "Event store batch iterator reads.",
            ),
            store_read_bytes: counter_vec(
                "ticdc_event_store_scan_bytes",
                "Logical payload bytes scanned from the event store.",
                &["type"],
            ),
            store_read_time: histogram_vec(
                "ticdc_event_store_read_duration",
                "Duration of event store batch reads in seconds.",
                timing(),
                &["type"],
            ),
            store_compressed_rows: counter(
                "ticdc_event_store_compressed_rows_count",
                "Rows compressed by the event store.",
            ),
            store_input: counter_vec(
                "ticdc_event_store_input_event_count",
                "KV and resolved operations received by the event store.",
                &["type"],
            ),
            store_disk: gauge(
                "ticdc_event_store_on_disk_data_size",
                "Physically allocated bytes used by local event stores.",
            ),
            frontier: Default::default(),
            next_subscription: Default::default(),
            registry,
        }
    }

    pub fn gather(&self) -> Vec<MetricFamily> {
        let mut families = self.registry.gather();
        if let Some(ts) = self.frontier.lock().unwrap().values().copied().min() {
            let lag = chrono::Utc::now().timestamp_millis() - (ts >> 18) as i64;
            let gauge = prometheus::Gauge::new(
                "ticdc_event_store_resolved_ts_lag",
                "Age of the oldest observed local event store resolved timestamp in seconds.",
            )
            .unwrap();
            gauge.set(lag.max(0) as f64 / 1000.0);
            families.extend(gauge.collect());
        }
        families.extend(sink::gather());
        families.extend(pipeline::gather());
        families.extend(operations::gather());
        families.extend(gc::gather());
        families
    }
}

#[derive(Default)]
pub(crate) struct StoreUsage(AtomicI64);

impl StoreUsage {
    pub fn update(&self, bytes: u64) {
        let bytes = bytes.min(i64::MAX as u64) as i64;
        let before = self.0.swap(bytes, Ordering::Relaxed);
        CAPTURE.store_disk.add(bytes - before);
    }
}

impl Drop for StoreUsage {
    fn drop(&mut self) {
        self.update(0);
    }
}

pub(crate) struct Subscription {
    regions: i64,
    quota: i64,
    used: i64,
    identity: u64,
}

impl Subscription {
    pub fn new(regions: usize, quota: u32) -> Self {
        CAPTURE.store_subscriptions.inc();
        CAPTURE
            .memory_quota
            .with_label_values(&["max"])
            .add(i64::from(quota));
        let mut subscription = Self {
            regions: 0,
            quota: i64::from(quota),
            used: 0,
            identity: CAPTURE.next_subscription.fetch_add(1, Ordering::Relaxed),
        };
        subscription.update(regions);
        subscription
    }

    pub fn update(&mut self, regions: usize) {
        let regions = regions as i64;
        CAPTURE.regions.add(regions - self.regions);
        self.regions = regions;
    }

    pub fn resolved(&self, tso: u64) {
        CAPTURE.frontier.lock().unwrap().insert(self.identity, tso);
    }

    pub fn queued(&mut self, bytes: u64) {
        let bytes = bytes.min(i64::MAX as u64) as i64;
        CAPTURE
            .memory_quota
            .with_label_values(&["used"])
            .add(bytes - self.used);
        self.used = bytes;
    }
}

impl Drop for Subscription {
    fn drop(&mut self) {
        self.update(0);
        self.queued(0);
        CAPTURE
            .memory_quota
            .with_label_values(&["max"])
            .sub(self.quota);
        CAPTURE.frontier.lock().unwrap().remove(&self.identity);
        CAPTURE.store_subscriptions.dec();
    }
}

pub(crate) fn pull_frame(message: &crate::cdcpb::ChangeDataEvent) {
    use crate::cdcpb::event::Event;
    let mut resolved = 0;
    for event in &message.events {
        match &event.event {
            Some(Event::ResolvedTs(_)) => resolved += 1,
            Some(Event::Error(error)) => {
                let kind = if error.not_leader.is_some() {
                    "NotLeader"
                } else if error.epoch_not_match.is_some() {
                    "EpochNotMatch"
                } else if error.region_not_found.is_some() {
                    "RegionNotFound"
                } else if error.duplicate_request.is_some() {
                    "DuplicateRequest"
                } else if error.server_is_busy.is_some() {
                    "KvIsBusy"
                } else if error.congested.is_some() {
                    "KvCongested"
                } else {
                    "Unknown"
                };
                CAPTURE.pull_errors.with_label_values(&[kind]).inc();
            }
            _ => {}
        }
    }
    if let Some(batch) = &message.resolved_ts {
        resolved += batch.regions.len() as u64;
        CAPTURE
            .resolved_batch
            .with_label_values(&["event-store"])
            .observe(batch.regions.len() as f64);
    }
    CAPTURE
        .pull_events
        .with_label_values(&["resolved_ts"])
        .inc_by(resolved);
}

pub(crate) fn managed_name(runtime_feed: &str) -> Option<(&str, bool)> {
    let (_, managed) = runtime_feed.split_once(":managed:")?;
    let (_, scoped) = managed.split_once(':')?;
    if let Some(scoped) = scoped.strip_prefix("keyspace:") {
        let (_, name) = scoped.split_once(':')?;
        Some((name, true))
    } else {
        Some((scoped, false))
    }
}
