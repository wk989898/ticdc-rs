//! Observations at broker, schema, and redo I/O boundaries.
use super::register;
use prometheus::{
    proto::MetricFamily, HistogramOpts, HistogramTimer, HistogramVec, IntCounterVec, IntGauge,
    IntGaugeVec, Opts, Registry,
};
use std::{fs::File, io, sync::LazyLock, time::Instant};

static METRICS: LazyLock<Metrics> = LazyLock::new(Metrics::new);

struct Metrics {
    registry: Registry,
    broker_pending: IntGaugeVec,
    broker_ack: HistogramVec,
    broker_retries: IntCounterVec,
    broker_retransmitted: IntCounterVec,
    schema_query: HistogramVec,
    redo_bytes: IntCounterVec,
    redo_io: HistogramVec,
}

impl Metrics {
    fn new() -> Self {
        let registry = Registry::new();
        let histogram = |name, help, labels: &[&str]| {
            register(
                &registry,
                HistogramVec::new(
                    HistogramOpts::new(name, help)
                        .buckets(prometheus::exponential_buckets(0.000_1, 2.0, 22).unwrap()),
                    labels,
                )
                .unwrap(),
            )
        };
        let counter = |name, help, labels: &[&str]| {
            register(
                &registry,
                IntCounterVec::new(Opts::new(name, help), labels).unwrap(),
            )
        };
        Self {
            broker_pending: register(
                &registry,
                IntGaugeVec::new(
                    Opts::new(
                        "ticdc_sink_broker_pending_messages",
                        "Broker message submissions waiting for delivery completion on this capture.",
                    ),
                    &["broker"],
                )
                .unwrap(),
            ),
            broker_ack: histogram(
                "ticdc_sink_broker_ack_duration_seconds",
                "Elapsed time from submission to a successful broker acknowledgement.",
                &["broker"],
            ),
            broker_retries: counter(
                "ticdc_sink_broker_retries_total",
                "Retry events reported by the broker transport.",
                &["broker", "transport"],
            ),
            broker_retransmitted: counter(
                "ticdc_sink_broker_retransmitted_messages_total",
                "Lower bound on messages retransmitted by the producer, derived from transport statistics.",
                &["broker", "transport"],
            ),
            schema_query: histogram(
                "ticdc_schema_store_query_duration_seconds",
                "Duration of a schema lookup, including unsuccessful lookups.",
                &["source"],
            ),
            redo_bytes: counter(
                "ticdc_redo_committed_bytes_total",
                "Encoded redo segment bytes committed by the archive writer.",
                &["storage"],
            ),
            redo_io: histogram(
                "ticdc_redo_io_duration_seconds",
                "Elapsed time for redo flush, publish, and sync operations.",
                &["operation"],
            ),
            registry,
        }
    }
}

pub(crate) struct BrokerMessage {
    broker: &'static str,
    pending: IntGauge,
    started: Instant,
}

impl BrokerMessage {
    pub(crate) fn new(broker: &'static str) -> Self {
        let pending = METRICS.broker_pending.with_label_values(&[broker]);
        pending.inc();
        Self {
            broker,
            pending,
            started: Instant::now(),
        }
    }

    pub(crate) fn acknowledged(self) {
        METRICS
            .broker_ack
            .with_label_values(&[self.broker])
            .observe(self.started.elapsed().as_secs_f64());
    }
}

impl Drop for BrokerMessage {
    fn drop(&mut self) {
        self.pending.dec();
    }
}

pub(crate) fn broker_retries(broker: &str, transport: &str, count: u64) {
    METRICS
        .broker_retries
        .with_label_values(&[broker, transport])
        .inc_by(count);
}

pub(crate) fn schema_query(source: &str) -> HistogramTimer {
    METRICS
        .schema_query
        .with_label_values(&[source])
        .start_timer()
}

pub(crate) fn broker_retransmitted(broker: &str, transport: &str, count: u64) {
    METRICS
        .broker_retransmitted
        .with_label_values(&[broker, transport])
        .inc_by(count);
}

pub(crate) fn redo_committed_bytes(storage: &str, bytes: u64) {
    METRICS
        .redo_bytes
        .with_label_values(&[storage])
        .inc_by(bytes);
}

pub(crate) fn redo_io(operation: &str) -> HistogramTimer {
    METRICS
        .redo_io
        .with_label_values(&[operation])
        .start_timer()
}

pub(crate) fn redo_sync(file: &File, operation: &str) -> io::Result<()> {
    let _timer = redo_io(operation);
    file.sync_all()
}

pub(super) fn gather() -> Vec<MetricFamily> {
    METRICS.registry.gather()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn broker_pending_releases_on_cancel_and_records_only_confirmed_acks() {
        let broker = "test";
        let pending = METRICS.broker_pending.with_label_values(&[broker]);
        let acknowledgements = METRICS.broker_ack.with_label_values(&[broker]);
        let delivery = BrokerMessage::new(broker);
        let cancelled = BrokerMessage::new(broker);
        assert_eq!(pending.get(), 2);
        drop(cancelled);
        assert_eq!(pending.get(), 1);
        assert_eq!(acknowledgements.get_sample_count(), 0);
        delivery.acknowledged();
        assert_eq!(pending.get(), 0);
        assert_eq!(acknowledgements.get_sample_count(), 1);
    }
}
