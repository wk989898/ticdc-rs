//! Capture-local counterparts of the upstream Event Service and puller metrics.
use super::{managed_name, register, CAPTURE};
use prometheus::{
    core::Collector, proto::MetricFamily, Gauge, GaugeVec, Histogram, HistogramOpts, HistogramVec,
    IntCounter, IntCounterVec, Opts, Registry,
};
use std::{
    collections::HashMap,
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicU64, Ordering},
        LazyLock, Mutex, OnceLock,
    },
    time::Duration,
};

static METRICS: LazyLock<Pipeline> = LazyLock::new(Pipeline::new);
static LOG_BYTES: AtomicU64 = AtomicU64::new(0);
static LOG_FILE: OnceLock<PathBuf> = OnceLock::new();

struct Pipeline {
    registry: Registry,
    kv_entries: IntCounterVec,
    sent: IntCounterVec,
    send_time: HistogramVec,
    scan_time: Histogram,
    scanned_rows: Histogram,
    scan_tasks: IntCounter,
    batch_count: HistogramVec,
    batch_bytes: HistogramVec,
    batch_duration: HistogramVec,
    progress_commit: HistogramVec,
    sql_fallback: IntCounterVec,
    lock_runs: IntCounterVec,
    locks: IntCounterVec,
    lock_time: HistogramVec,
    dispatcher_events: IntCounterVec,
    dispatcher_lag: HistogramVec,
    publications: Mutex<HashMap<u64, [u64; 2]>>,
    next_stream: AtomicU64,
}

impl Pipeline {
    fn new() -> Self {
        let registry = Registry::new();
        let counter = |name, help, labels: &[&str]| {
            register(
                &registry,
                IntCounterVec::new(Opts::new(name, help), labels).unwrap(),
            )
        };
        let hist = |name, help, buckets| {
            register(
                &registry,
                Histogram::with_opts(HistogramOpts::new(name, help).buckets(buckets)).unwrap(),
            )
        };
        let histogram = |name, help, labels: &[&str], buckets| {
            register(
                &registry,
                HistogramVec::new(HistogramOpts::new(name, help).buckets(buckets), labels).unwrap(),
            )
        };
        let time = || prometheus::exponential_buckets(0.00004, 2.0, 28).unwrap();
        Self {
            kv_entries: counter(
                "ticdc_event_store_kv_entry_count",
                "Committed KV entries received by the event store.",
                &["type"],
            ),
            sent: counter(
                "ticdc_event_service_send_event_count",
                "Data and resolved events sent by the event service.",
                &["type", "mode"],
            ),
            send_time: histogram(
                "ticdc_event_service_send_event_duration",
                "Duration of sending event service events in seconds.",
                &["type"],
                time(),
            ),
            scan_time: hist(
                "ticdc_event_service_scan_duration",
                "Duration of scanning an event store interval in seconds.",
                time(),
            ),
            scanned_rows: hist(
                "ticdc_event_service_scanned_count",
                "KV entries scanned per event service interval.",
                prometheus::exponential_buckets(1.0, 2.0, 18).unwrap(),
            ),
            scan_tasks: register(
                &registry,
                IntCounter::new(
                    "ticdc_event_service_scan_task_count",
                    "Count of completed event service scans.",
                )
                .unwrap(),
            ),
            batch_count: histogram(
                "ticdc_dynamic_stream_batch_count",
                "Events processed in a collector batch.",
                &["module", "area"],
                prometheus::exponential_buckets(1.0, 2.0, 15).unwrap(),
            ),
            batch_bytes: histogram(
                "ticdc_dynamic_stream_batch_bytes",
                "Charged bytes processed in a collector batch.",
                &["module", "area"],
                prometheus::exponential_buckets(1024.0, 2.0, 18).unwrap(),
            ),
            batch_duration: histogram(
                "ticdc_dynamic_stream_batch_duration",
                "Duration of a collector batch in seconds.",
                &["module", "area"],
                prometheus::exponential_buckets(0.00004, 2.0, 18).unwrap(),
            ),
            progress_commit: histogram(
                "ticdc_rs_coordinator_checkpoint_commit_duration_seconds",
                "Duration of etcd checkpoint transactions",
                &["result"],
                time(),
            ),
            sql_fallback: counter(
                "ticdc_rs_sql_table_fallback_total",
                "SQL conflict plans using a table-wide dependency, by first reason",
                &["reason"],
            ),
            lock_runs: counter(
                "ticdc_subscription_client_resolve_lock_count",
                "Lock resolver runs by result.",
                &["status"],
            ),
            locks: counter(
                "ticdc_subscription_client_resolve_lock_processed_lock_count",
                "Locks scanned or resolved.",
                &["status"],
            ),
            lock_time: histogram(
                "ticdc_subscription_client_resolve_lock_operation_duration",
                "Successful scan and resolve lock processing time in seconds.",
                &["type"],
                time(),
            ),
            dispatcher_events: counter(
                "ticdc_dispatcher_received_event_count",
                "Events received by the changefeed collector.",
                &["type", "event_type"],
            ),
            dispatcher_lag: histogram(
                "ticdc_dispatcher_received_event_lag_duration",
                "Age in seconds of the oldest entry or resolved frontier in each received event.",
                &["type"],
                time(),
            ),
            publications: Default::default(),
            next_stream: Default::default(),
            registry,
        }
    }
}

pub(crate) struct PublishedFrontier(u64);

impl Default for PublishedFrontier {
    fn default() -> Self {
        Self(METRICS.next_stream.fetch_add(1, Ordering::Relaxed))
    }
}

impl PublishedFrontier {
    pub fn received(&self, tso: u64) {
        self.update(0, tso);
    }

    pub fn sent(&self, tso: u64) {
        self.update(1, tso);
    }

    fn update(&self, index: usize, tso: u64) {
        let mut active = METRICS.publications.lock().unwrap();
        let frontier = &mut active.entry(self.0).or_default()[index];
        *frontier = (*frontier).max(tso);
    }
}

impl Drop for PublishedFrontier {
    fn drop(&mut self) {
        METRICS.publications.lock().unwrap().remove(&self.0);
    }
}

pub(crate) fn received_events(
    message: &crate::cdcpb::ChangeDataEvent,
    sql: bool,
    local_first: Option<u64>,
) {
    use crate::cdcpb::event::Event;
    let mode = if sql {
        "eventDispatcher"
    } else {
        "redoDispatcher"
    };
    let now = chrono::Utc::now().timestamp_millis();
    let observe = |kind, tso| {
        METRICS
            .dispatcher_events
            .with_label_values(&[kind, mode])
            .inc();
        if tso != 0 {
            let lag = now - (tso >> 18) as i64;
            METRICS
                .dispatcher_lag
                .with_label_values(&["Msg"])
                .observe(lag.max(0) as f64 / 1000.0);
        }
    };
    if let Some(first) = local_first {
        observe("KVEvent", first);
    }
    for event in &message.events {
        match &event.event {
            Some(Event::Entries(entries)) => {
                if let Some(tso) = entries
                    .entries
                    .iter()
                    .map(|row| row.commit_ts)
                    .filter(|ts| *ts > 0)
                    .min()
                {
                    observe("KVEvent", tso);
                }
            }
            Some(Event::ResolvedTs(tso)) => observe("ResolvedTs", *tso),
            _ => {}
        }
    }
    if let Some(batch) = &message.resolved_ts {
        observe("ResolvedTs", batch.ts);
    }
}

pub(crate) fn store_row(row: &crate::cdcpb::event::Row) {
    // These process-wide label sets never change. Resolve each child
    // lazily so unused operation types still have no exported series.
    static EVENTS: LazyLock<IntCounter> =
        LazyLock::new(|| CAPTURE.pull_events.with_label_values(&["event"]));
    static INPUT: LazyLock<IntCounter> =
        LazyLock::new(|| CAPTURE.store_input.with_label_values(&["kv"]));
    static INSERT: LazyLock<IntCounter> =
        LazyLock::new(|| METRICS.kv_entries.with_label_values(&["insert"]));
    static UPDATE: LazyLock<IntCounter> =
        LazyLock::new(|| METRICS.kv_entries.with_label_values(&["update"]));
    static DELETE: LazyLock<IntCounter> =
        LazyLock::new(|| METRICS.kv_entries.with_label_values(&["delete"]));
    let kind = if row.op_type == 2 {
        &DELETE
    } else if row.old_value.is_empty() {
        &INSERT
    } else {
        &UPDATE
    };
    EVENTS.inc();
    INPUT.inc();
    kind.inc();
}

pub(crate) fn sent_source_frame(resolved: bool, elapsed: Duration) {
    let kind = if resolved { "resolved_ts" } else { "kv" };
    // A source stream can feed the default sink and redo from one prefix.
    // Count the actual transmission once as default input.
    METRICS.sent.with_label_values(&[kind, "default"]).inc();
    METRICS
        .send_time
        .with_label_values(&[kind])
        .observe(elapsed.as_secs_f64());
}

pub(crate) fn event_scan(rows: usize, elapsed: Duration) {
    METRICS.scan_time.observe(elapsed.as_secs_f64());
    METRICS.scanned_rows.observe(rows as f64);
    METRICS.scan_tasks.inc();
}

pub(crate) fn collector_batch(feed: &str, events: usize, bytes: u64, elapsed: Duration) {
    if managed_name(feed).is_none() {
        return;
    }
    // The upstream dashboard aggregates these histograms over areas. Use one
    // bounded capture area so deleted feeds leave no per-feed collectors.
    let labels = &["event-collector", "all"];
    METRICS
        .batch_count
        .with_label_values(labels)
        .observe(events as f64);
    METRICS
        .batch_bytes
        .with_label_values(labels)
        .observe(bytes as f64);
    METRICS
        .batch_duration
        .with_label_values(labels)
        .observe(elapsed.as_secs_f64());
}

pub(crate) fn progress_commit(success: bool, elapsed: Duration) {
    METRICS
        .progress_commit
        .with_label_values(&[if success { "success" } else { "error" }])
        .observe(elapsed.as_secs_f64());
}

pub(crate) fn sql_table_fallback(reason: &'static str) {
    METRICS.sql_fallback.with_label_values(&[reason]).inc();
}

pub(crate) fn lock_run(success: bool) {
    METRICS
        .lock_runs
        .with_label_values(&[if success { "success" } else { "failure" }])
        .inc();
}

pub(crate) fn lock_scan(found: usize, elapsed: Duration) {
    METRICS
        .locks
        .with_label_values(&["found"])
        .inc_by(found as u64);
    METRICS
        .lock_time
        .with_label_values(&["scan"])
        .observe(elapsed.as_secs_f64());
}

pub(crate) fn lock_resolve(resolved: bool, elapsed: Duration) {
    METRICS
        .locks
        .with_label_values(&["resolved"])
        .inc_by(u64::from(resolved));
    METRICS
        .lock_time
        .with_label_values(&["resolve"])
        .observe(elapsed.as_secs_f64());
}

pub(crate) fn log_written(bytes: usize) {
    LOG_BYTES.fetch_add(bytes as u64, Ordering::Relaxed);
}

pub(crate) fn log_file(path: &Path) {
    let _ = LOG_FILE.set(path.to_owned());
}

pub(super) fn gather() -> Vec<MetricFamily> {
    let mut families = METRICS.registry.gather();
    let min = {
        let active = METRICS.publications.lock().unwrap();
        [0, 1].map(|index| {
            active
                .values()
                .map(|frontiers| frontiers[index])
                .filter(|ts| *ts > 0)
                .min()
        })
    };
    if min.iter().any(Option::is_some) {
        let stamp = GaugeVec::new(
            Opts::new(
                "ticdc_event_service_resolved_ts",
                "Oldest observed event service resolved time in Unix milliseconds.",
            ),
            &["type"],
        )
        .unwrap();
        let lag = GaugeVec::new(
            Opts::new(
                "ticdc_event_service_resolved_ts_lag",
                "Age of the oldest observed event service resolved time in seconds.",
            ),
            &["type"],
        )
        .unwrap();
        let now = chrono::Utc::now().timestamp_millis();
        for (kind, tso) in ["received", "sent"].into_iter().zip(min) {
            if let Some(tso) = tso {
                let ms = (tso >> 18) as i64;
                stamp.with_label_values(&[kind]).set(ms as f64);
                lag.with_label_values(&[kind])
                    .set((now - ms).max(0) as f64 / 1000.0);
            }
        }
        families.extend(stamp.collect());
        families.extend(lag.collect());
    }
    let bytes = IntCounter::new(
        "ticdc_logger_write_bytes_total",
        "Bytes written by the capture logger.",
    )
    .unwrap();
    bytes.inc_by(LOG_BYTES.load(Ordering::Relaxed));
    families.extend(bytes.collect());
    if let Some(size) = LOG_FILE.get().and_then(|path| path.metadata().ok()) {
        let gauge = Gauge::new(
            "ticdc_logger_total_size_bytes",
            "Size of the configured capture log file in bytes.",
        )
        .unwrap();
        gauge.set(size.len() as f64);
        families.extend(gauge.collect());
    }
    families
}
