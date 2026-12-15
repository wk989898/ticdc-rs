//! Sink observations labeled with the logical feed and the executing capture.
use super::register;
use prometheus::{
    proto::MetricFamily, GaugeVec, HistogramOpts, HistogramVec, IntCounterVec, Opts, Registry,
};
use std::{
    collections::HashMap,
    sync::{LazyLock, Mutex},
    time::{Duration, Instant},
};

const LABELS: &[&str] = &[
    "namespace",
    "keyspace",
    "keyspace_name",
    "keyspace_id",
    "changefeed",
];
const ERROR_LABELS: &[&str] = &[
    "namespace",
    "keyspace",
    "keyspace_name",
    "keyspace_id",
    "changefeed",
    "event_type",
];
static SINK: LazyLock<Sink> = LazyLock::new(Sink::new);

struct Sink {
    registry: Registry,
    rows: HistogramVec,
    bytes: HistogramVec,
    flush: HistogramVec,
    ddl_time: HistogramVec,
    errors: IntCounterVec,
    tidb: GaugeVec,
    active: Mutex<HashMap<[String; 5], Instant>>,
}

impl Sink {
    fn new() -> Self {
        let registry = Registry::new();
        let histogram = |name, help, buckets| {
            register(
                &registry,
                HistogramVec::new(HistogramOpts::new(name, help).buckets(buckets), LABELS).unwrap(),
            )
        };
        Self {
            rows: histogram(
                "ticdc_sink_batch_row_count",
                "Rows in each successful downstream DML batch.",
                prometheus::exponential_buckets(1.0, 2.0, 18).unwrap(),
            ),
            bytes: histogram(
                "ticdc_sink_batch_write_bytes",
                "Logical KV bytes in each successful downstream DML batch.",
                prometheus::exponential_buckets(1024.0, 2.0, 18).unwrap(),
            ),
            flush: histogram(
                "ticdc_sink_txn_worker_flush_duration",
                "Successful downstream SQL batch duration in seconds.",
                crate::sorter::telemetry::LIMITS_MS
                    .iter()
                    .map(|ms| *ms as f64 / 1000.0)
                    .collect(),
            ),
            ddl_time: histogram(
                "ticdc_ddl_exec_duration",
                "Duration of a successfully applied downstream DDL in seconds.",
                prometheus::exponential_buckets(0.01, 2.0, 18).unwrap(),
            ),
            errors: register(
                &registry,
                IntCounterVec::new(
                    Opts::new(
                        "ticdc_sink_execution_error",
                        "Downstream sink execution errors.",
                    ),
                    ERROR_LABELS,
                )
                .unwrap(),
            ),
            tidb: register(
                &registry,
                GaugeVec::new(
                    Opts::new(
                        "ticdc_sink_changefeed_downstream_is_tidb",
                        "Downstream confirmed to be TiDB.",
                    ),
                    LABELS,
                )
                .unwrap(),
            ),
            registry,
            active: Default::default(),
        }
    }
}

fn with_feed(
    control: &crate::worker::Control,
    runtime_feed: &str,
    observe: impl FnOnce(&[&str; 5]),
) {
    let Some((name, scoped)) = super::managed_name(runtime_feed) else {
        return;
    };
    let scope = control.source_binding.scope.as_ref();
    if scoped && scope.is_none() {
        return;
    }
    let keyspace = scope.map_or("default", |scope| scope.name.as_str());
    let id = scope.map_or(0, |scope| scope.id).to_string();
    let labels = [keyspace, keyspace, keyspace, id.as_str(), name];
    let mut active = SINK.active.lock().unwrap();
    active.insert(labels.map(str::to_owned), Instant::now());
    observe(&labels);
}

pub(crate) fn record_broker(
    control: &crate::worker::Control,
    feed: &str,
    result: &anyhow::Result<u64>,
) {
    with_feed(control, feed, |labels| match result {
        Ok(rows) if *rows > 0 => {
            SINK.rows.with_label_values(labels).observe(*rows as f64);
            SINK.bytes
                .with_label_values(labels)
                .observe(control.sink_batch_bytes as f64);
        }
        Err(_) => {
            let &[ns, space, space_name, id, feed] = labels;
            SINK.errors
                .with_label_values(&[ns, space, space_name, id, feed, "dml"])
                .inc();
        }
        _ => {}
    });
}

pub(crate) fn record_ddl(control: &crate::worker::Control, feed: &str, elapsed: Duration) {
    with_feed(control, feed, |labels| {
        SINK.ddl_time
            .with_label_values(labels)
            .observe(elapsed.as_secs_f64());
    });
}

pub(crate) fn record_sql(
    control: &crate::worker::Control,
    feed: &str,
    elapsed: Duration,
    result: &anyhow::Result<u64>,
    dml: bool,
) {
    with_feed(control, feed, |labels| {
        if control.sql_tidb == Some(true) {
            SINK.tidb.with_label_values(labels).set(1.0);
        }
        match result {
            Ok(rows) if *rows > 0 => {
                SINK.rows.with_label_values(labels).observe(*rows as f64);
                SINK.bytes
                    .with_label_values(labels)
                    .observe(control.sink_batch_bytes as f64);
                SINK.flush
                    .with_label_values(labels)
                    .observe(elapsed.as_secs_f64());
            }
            Err(_) => {
                let &[ns, space, space_name, id, feed] = labels;
                SINK.errors
                    .with_label_values(&[
                        ns,
                        space,
                        space_name,
                        id,
                        feed,
                        if dml { "dml" } else { "ddl" },
                    ])
                    .inc();
            }
            _ => {}
        }
    });
}

pub(super) fn gather() -> Vec<MetricFamily> {
    // Short-lived dispatch tasks share process counters. Expire feeds that
    // have left this capture without retaining a series for each task.
    SINK.active.lock().unwrap().retain(|labels, last| {
        if last.elapsed() < Duration::from_secs(30 * 60) {
            return true;
        }
        let labels = labels.each_ref().map(String::as_str);
        let [ns, space, space_name, id, feed] = labels;
        let _ = SINK.rows.remove_label_values(&labels);
        let _ = SINK.bytes.remove_label_values(&labels);
        let _ = SINK.flush.remove_label_values(&labels);
        let _ = SINK.ddl_time.remove_label_values(&labels);
        let _ = SINK.tidb.remove_label_values(&labels);
        for event in ["ddl", "dml"] {
            let _ = SINK
                .errors
                .remove_label_values(&[ns, space, space_name, id, feed, event]);
        }
        false
    });
    SINK.registry.gather()
}
