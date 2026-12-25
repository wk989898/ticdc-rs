use super::{Manager, Shared};
use crate::sorter::telemetry::{Snapshot, LIMITS_MS};
use anyhow::Result;
use axum::{http::header, response::IntoResponse, response::Response};
use prometheus::{
    core::Collector,
    proto::{Bucket, Counter, Histogram, LabelPair, Metric, MetricFamily, MetricType},
    Encoder, GaugeVec, Opts, Registry, TextEncoder,
};
use std::{collections::HashMap, sync::atomic::Ordering};

#[derive(Clone)]
pub(super) struct Scraper {
    cluster: String,
    process: Registry,
    dispatchers: crate::dispatcher::Service,
}

impl Scraper {
    pub(super) fn new(cluster: &str, dispatchers: crate::dispatcher::Service) -> Result<Self> {
        let process = Registry::new_custom(
            None,
            Some(HashMap::from([("cdc_cluster".into(), cluster.into())])),
        )?;
        #[cfg(target_os = "linux")]
        process.register(Box::new(
            prometheus::process_collector::ProcessCollector::for_self(),
        ))?;
        let build = GaugeVec::new(
            Opts::new(
                "ticdc_server_build_info",
                "TiCDC build information as labels.",
            ),
            &[
                "release_version",
                "git_hash",
                "utc_build_time",
                "kernel_type",
                "ticdc_arch",
            ],
        )?;
        build
            .with_label_values(&[
                crate::native_create::VERSION,
                env!("TICDC_RS_GIT_COMMIT_HASH"),
                env!("TICDC_RS_UTC_BUILD_TIME"),
                if crate::kernel::Kind::compiled().classic() {
                    "Classic"
                } else {
                    "Next Generation"
                },
                "rust",
            ])
            .set(1.0);
        process.register(Box::new(build))?;
        Ok(Self {
            cluster: cluster.into(),
            process,
            dispatchers,
        })
    }

    pub(super) async fn scrape(&self, manager: Option<Shared>) -> Result<Response> {
        let mut owner = false;
        let mut feeds = Vec::new();
        let mut scheduling = 0;
        if let Some(manager) = manager {
            let manager = manager.lock().await;
            owner = !manager.closing && !*manager.fatal.borrow();
            if owner {
                feeds = feed_samples(&manager, chrono::Utc::now().timestamp_millis());
                scheduling = manager.coordinator_operations.len();
            }
        }

        let mut families = self.process.gather();
        let mut capture = crate::ticdc_metrics::CAPTURE.gather();
        for family in &mut capture {
            for metric in family.mut_metric() {
                let mut labels = metric.take_label();
                labels.push(label("cdc_cluster", &self.cluster));
                metric.set_label(labels);
            }
        }
        families.extend(capture);
        families.extend(self.dispatcher_metrics()?);
        let role = GaugeVec::new(
            self.opts(
                "ticdc_server_is_owner",
                "Whether this capture is the coordinator.",
            ),
            &[],
        )?;
        role.with_label_values(&[]).set(u8::from(owner).into());
        families.extend(role.collect());
        if owner {
            let counts = GaugeVec::new(
                self.opts(
                    "ticdc_coordinator_managed_changefeeds",
                    "Number of managed changefeeds by state.",
                ),
                &["state"],
            )?;
            for state in [
                "normal", "pending", "warning", "failed", "stopped", "finished", "removing",
            ] {
                counts.with_label_values(&[state]).set(0.0);
            }
            for feed in &feeds {
                counts.with_label_values(&[&feed.state]).inc();
            }
            families.extend(counts.collect());
            families.extend(self.coordinator_metrics(&feeds, scheduling)?);
        }

        if !feeds.is_empty() {
            let errors = GaugeVec::new(
                self.opts(
                    "ticdc_changefeed_error",
                    "Current warning or failure of a managed changefeed, labeled by error code.",
                ),
                &[
                    "namespace",
                    "keyspace",
                    "keyspace_name",
                    "keyspace_id",
                    "changefeed",
                    "state",
                    "code",
                ],
            )?;
            for feed in &feeds {
                if let Some(code) = &feed.error {
                    let [namespace, keyspace, keyspace_name, keyspace_id, name] = feed.labels();
                    errors
                        .with_label_values(&[
                            namespace,
                            keyspace,
                            keyspace_name,
                            keyspace_id,
                            name,
                            &feed.state,
                            code,
                        ])
                        .set(1.0);
                }
            }
            families.extend(
                errors
                    .collect()
                    .into_iter()
                    .filter(|family| !family.get_metric().is_empty()),
            );
            // Collect from the current snapshot so deleted feeds and retired
            // coordinators do not leave old label combinations in the registry.
            for (index, (name, help)) in FEED_METRICS.iter().enumerate() {
                let metric = GaugeVec::new(self.opts(name, help), &FEED_LABELS)?;
                for feed in &feeds {
                    if let Some(value) = feed.values[index] {
                        metric.with_label_values(&feed.labels()).set(value);
                    }
                }
                families.extend(
                    metric
                        .collect()
                        .into_iter()
                        .filter(|family| !family.get_metric().is_empty()),
                );
            }
            families.extend(self.worker_metrics(&feeds));
        }
        // Followers can have no active GC barriers or dispatcher samples.
        // TextEncoder rejects an entire scrape if any family is empty.
        families.retain(|family| !family.get_metric().is_empty());
        let encoder = TextEncoder::new();
        let mut body = Vec::new();
        encoder.encode(&families, &mut body)?;
        super::write_lease::metrics(&mut body)?;
        Ok(([(header::CONTENT_TYPE, encoder.format_type())], body).into_response())
    }

    fn opts(&self, name: &str, help: &str) -> Opts {
        Opts::new(name, help).const_label("cdc_cluster", &self.cluster)
    }

    fn dispatcher_metrics(&self) -> Result<Vec<MetricFamily>> {
        let snapshot = self.dispatchers.local_dispatcher_metrics();
        if snapshot.feeds.is_empty() && snapshot.pending.is_empty() {
            return Ok(Vec::new());
        }
        let spans = GaugeVec::new(
            self.opts(
                "ticdc_dispatchermanager_table_dispatcher_count",
                "Working table dispatchers on this capture.",
            ),
            &[
                "namespace",
                "keyspace",
                "keyspace_name",
                "keyspace_id",
                "changefeed",
                "event_type",
            ],
        )?;
        let manager = GaugeVec::new(
            self.opts(
                "ticdc_dispatchermanagermanager_event_dispatcher_manager_count",
                "Changefeeds with an active dispatcher manager on this capture.",
            ),
            &FEED_LABELS,
        )?;
        let checkpoint = GaugeVec::new(
            self.opts(
                "ticdc_dispatchermanager_checkpoint_ts",
                "Minimum local dispatcher checkpoint in Unix milliseconds.",
            ),
            &FEED_LABELS,
        )?;
        let lag = GaugeVec::new(
            self.opts(
                "ticdc_dispatchermanager_checkpoint_ts_lag",
                "Age of the minimum local dispatcher checkpoint in seconds.",
            ),
            &FEED_LABELS,
        )?;
        let now = chrono::Utc::now().timestamp_millis();
        let resolved = GaugeVec::new(self.opts("ticdc_dispatchermanager_resolved_ts", "Oldest received resolved TSO among this capture's dispatchers, in Unix milliseconds."), &FEED_LABELS)?;
        let resolved_lag = GaugeVec::new(
            self.opts(
                "ticdc_dispatchermanager_resolved_ts_lag",
                "Age of the oldest received local dispatcher resolved TSO in seconds.",
            ),
            &FEED_LABELS,
        )?;
        let pending = GaugeVec::new(
            self.opts(
                "ticdc_scheduler_pending_table_operations",
                "Pending local table-span scheduling operations.",
            ),
            &["keyspace_id", "changefeed", "action"],
        )?;
        let slowest = GaugeVec::new(
            self.opts("ticdc_scheduler_slowest_table_ts", "Oldest active table checkpoint or resolved TSO on this capture, in Unix milliseconds."),
            &["keyspace", "keyspace_id", "changefeed", "frontier", "table_id"],
        )?;
        for ((id, name, action), count) in snapshot.pending {
            pending
                .with_label_values(&[&id.to_string(), &name, action])
                .set(count as f64);
        }
        for ((space, id, name), progress) in snapshot.feeds {
            let id = id.to_string();
            let labels = [space.as_str(), &space, &space, &id, &name];
            spans
                .with_label_values(&[&space, &space, &space, &id, &name, "eventDispatcher"])
                .set(progress.count as f64);
            manager.with_label_values(&labels).set(1.0);
            if let (Some(ms), Some(delay)) = timestamps(progress.checkpoint, now) {
                checkpoint.with_label_values(&labels).set(ms);
                lag.with_label_values(&labels).set(delay);
            }
            if let (Some(ms), Some(delay)) = timestamps(progress.resolved.unwrap_or(0), now) {
                resolved.with_label_values(&labels).set(ms);
                resolved_lag.with_label_values(&labels).set(delay);
            }
            for (frontier, slow) in [
                ("checkpoint", progress.slowest_checkpoint),
                ("resolved", progress.slowest_resolved),
            ] {
                if let Some((ts, table)) = slow {
                    slowest
                        .with_label_values(&[&space, &id, &name, frontier, &table.to_string()])
                        .set((ts >> 18) as f64);
                }
            }
        }
        Ok([
            spans,
            manager,
            checkpoint,
            lag,
            resolved,
            resolved_lag,
            pending,
            slowest,
        ]
        .into_iter()
        .flat_map(|metric| metric.collect())
        .filter(|metric| !metric.get_metric().is_empty())
        .collect())
    }

    fn coordinator_metrics(
        &self,
        feeds: &[FeedSample],
        scheduling: usize,
    ) -> Result<Vec<MetricFamily>> {
        let state = GaugeVec::new(
            self.opts(
                "ticdc_coordinator_changefeed_state",
                "Changefeed count by coordinator scheduling state.",
            ),
            &["state"],
        )?;
        let working = feeds
            .iter()
            .filter(|feed| feed.worker_up && feed.running)
            .count();
        let absent = feeds
            .iter()
            .filter(|feed| feed.running && !feed.worker_up && !feed.scheduling)
            .count();
        let stopped = feeds
            .iter()
            .filter(|feed| matches!(feed.state.as_str(), "failed" | "stopped" | "finished"))
            .count();
        for (name, total) in [
            ("Total", feeds.len()),
            ("Working", working),
            ("Scheduling", scheduling),
            ("Absent", absent),
            ("Stopped", stopped),
        ] {
            state.with_label_values(&[name]).set(total as f64);
        }
        let mut families = state.collect();
        let downstream = GaugeVec::new(
            self.opts(
                "ticdc_owner_changefeed_downstream_info",
                "Configured changefeed downstream type.",
            ),
            &[
                "namespace",
                "keyspace",
                "keyspace_name",
                "keyspace_id",
                "changefeed",
                "downstream_type",
            ],
        )?;
        let table_count = GaugeVec::new(
            self.opts(
                "ticdc_scheduler_table_count",
                "Physical data tables selected by the maintainer.",
            ),
            &[
                "namespace",
                "keyspace",
                "keyspace_name",
                "keyspace_id",
                "changefeed",
                "mode",
            ],
        )?;
        let errors = GaugeVec::new(
            self.opts(
                "ticdc_owner_changefeed_error_info",
                "Current changefeed error code and time.",
            ),
            &[
                "namespace",
                "keyspace",
                "keyspace_name",
                "keyspace_id",
                "changefeed",
                "state",
                "error_time",
                "code",
            ],
        )?;
        let memory = GaugeVec::new(
            self.opts(
                "ticdc_dynamic_stream_memory_usage",
                "Receive queue budget and charged bytes for the changefeed collector.",
            ),
            &[
                "namespace",
                "keyspace",
                "keyspace_name",
                "keyspace_id",
                "changefeed",
                "module",
                "area",
                "type",
            ],
        )?;
        let redo_rows = GaugeVec::new(
            self.opts(
                "ticdc_redo_total_rows_count",
                "Rows accepted by the redo writer for the current worker.",
            ),
            &[
                "namespace",
                "keyspace",
                "keyspace_name",
                "keyspace_id",
                "changefeed",
                "type",
            ],
        )?;
        for feed in feeds {
            let [ns, space, space_name, id, name] = feed.labels();
            downstream
                .with_label_values(&[ns, space, space_name, id, name, &feed.downstream])
                .set(1.0);
            if let Some(tables) = feed.tables {
                table_count
                    .with_label_values(&[ns, space, space_name, id, name, "default"])
                    .set(tables as f64);
            }
            if let Some(queued) = feed.queue_bytes {
                for (kind, bytes) in [("used", queued), ("max", feed.queue_quota)] {
                    memory
                        .with_label_values(&[
                            ns,
                            space,
                            space_name,
                            id,
                            name,
                            "event-collector",
                            name,
                            kind,
                        ])
                        .set(bytes as f64);
                }
            }
            if let Some(sample) = feed
                .worker
                .as_ref()
                .and_then(|worker| worker.stages.get("redo_append"))
            {
                redo_rows
                    .with_label_values(&[ns, space, space_name, id, name, "row"])
                    .set(sample.rows as f64);
            }
            if let Some(error) = &feed.error {
                errors
                    .with_label_values(&[
                        ns,
                        space,
                        space_name,
                        id,
                        name,
                        &feed.state,
                        &feed.error_time,
                        error,
                    ])
                    .set(1.0);
            }
        }
        for metrics in [downstream, table_count, errors, memory, redo_rows] {
            families.extend(
                metrics
                    .collect()
                    .into_iter()
                    .filter(|family| !family.get_metric().is_empty()),
            );
        }
        Ok(families)
    }

    fn worker_metrics(&self, feeds: &[FeedSample]) -> Vec<MetricFamily> {
        let mut retries = Vec::new();
        let mut batches = Vec::new();
        let mut rows = Vec::new();
        let mut bytes = Vec::new();
        let mut errors = Vec::new();
        let mut timings = Vec::new();
        for feed in feeds {
            let Some(worker) = &feed.worker else { continue };
            let mut labels: Vec<_> = FEED_LABELS
                .into_iter()
                .zip(feed.labels())
                .map(|(name, value)| label(name, value))
                .collect();
            labels.push(label("cdc_cluster", &self.cluster));
            retries.push(counter(labels.clone(), worker.retries));
            batches.push(counter(labels.clone(), worker.collector_batches));
            for (stage, sample) in &worker.stages {
                let mut labels = labels.clone();
                labels.push(label("stage", stage));
                if stage != "sorter_write" {
                    rows.push(counter(labels.clone(), sample.rows));
                }
                if matches!(
                    stage.as_str(),
                    "puller" | "snapshot" | "sorter_read" | "sorter_write" | "dispatcher_write"
                ) {
                    bytes.push(counter(labels.clone(), sample.bytes));
                }
                if matches!(
                    stage.as_str(),
                    "puller"
                        | "sorter_read"
                        | "sorter_write"
                        | "sql_write"
                        | "message_sink"
                        | "dispatcher_write"
                        | "dispatcher_ddl"
                ) {
                    errors.push(counter(labels.clone(), sample.errors));
                }
                let mut cumulative = 0;
                let buckets = LIMITS_MS
                    .iter()
                    .zip(&sample.bins)
                    .map(|(ms, count)| {
                        cumulative += count;
                        let mut bucket = Bucket::default();
                        bucket.set_upper_bound(*ms as f64 / 1000.0);
                        bucket.set_cumulative_count(cumulative);
                        bucket
                    })
                    .collect();
                let mut histogram = Histogram::default();
                histogram.set_bucket(buckets);
                histogram.set_sample_count(sample.count);
                histogram.set_sample_sum(sample.elapsed_ns as f64 / 1e9);
                let mut metric = Metric::default();
                metric.set_label(labels);
                metric.set_histogram(histogram);
                timings.push(metric);
            }
        }
        [
            (
                "ticdc_changefeed_retries_total",
                "Retry decisions made by the current changefeed worker.",
                MetricType::COUNTER,
                retries,
            ),
            (
                "ticdc_collector_batches_total",
                "Batches assembled by the source collector.",
                MetricType::COUNTER,
                batches,
            ),
            (
                "ticdc_pipeline_rows_total",
                "Rows observed in successful operations of each stage.",
                MetricType::COUNTER,
                rows,
            ),
            (
                "ticdc_pipeline_bytes_total",
                "Bytes charged to puller input, processed by sorter or snapshot batches, or reported by dispatchers.",
                MetricType::COUNTER,
                bytes,
            ),
            (
                "ticdc_pipeline_errors_total",
                "Observed errors by replication pipeline stage.",
                MetricType::COUNTER,
                errors,
            ),
            (
                "ticdc_pipeline_batch_duration_seconds",
                "Operation duration by replication pipeline stage in seconds.",
                MetricType::HISTOGRAM,
                timings,
            ),
        ]
        .into_iter()
        .filter(|(_, _, _, samples)| !samples.is_empty())
        .map(|(name, help, kind, samples)| {
            let mut family = MetricFamily::default();
            family.set_name(name.into());
            family.set_help(help.into());
            family.set_field_type(kind);
            family.set_metric(samples);
            family
        })
        .collect()
    }
}

fn label(name: &str, value: &str) -> LabelPair {
    let mut label = LabelPair::default();
    label.set_name(name.into());
    label.set_value(value.into());
    label
}

fn counter(labels: Vec<LabelPair>, value: u64) -> Metric {
    let mut counter = Counter::default();
    counter.set_value(value as f64);
    let mut metric = Metric::default();
    metric.set_label(labels);
    metric.set_counter(counter);
    metric
}

const FEED_LABELS: [&str; 5] = [
    "namespace",
    "keyspace",
    "keyspace_name",
    "keyspace_id",
    "changefeed",
];
const FEED_METRICS: [(&str, &str); 25] = [
    (
        "ticdc_owner_status",
        "State of the changefeed using the TiCDC status codes.",
    ),
    (
        "ticdc_owner_checkpoint_ts",
        "Physical part of the coordinator checkpoint TSO in Unix milliseconds.",
    ),
    (
        "ticdc_owner_checkpoint_ts_lag",
        "Age of the coordinator checkpoint in seconds.",
    ),
    (
        "ticdc_owner_resolved_ts",
        "Physical part of the source resolved TSO in Unix milliseconds.",
    ),
    (
        "ticdc_owner_resolved_ts_lag",
        "Age of the source resolved timestamp in seconds.",
    ),
    (
        "ticdc_sorter_queued_bytes",
        "Bytes queued for the changefeed sorter.",
    ),
    (
        "ticdc_sorter_pending_rows",
        "Rows pending in the changefeed sorter.",
    ),
    (
        "ticdc_sorter_disk_bytes",
        "Disk bytes used by the changefeed sorter.",
    ),
    (
        "ticdc_sorter_pending_bytes",
        "Logical bytes of pending rows in the changefeed sorter.",
    ),
    (
        "ticdc_sorter_peak_queued_bytes",
        "Peak queued bytes observed by the current worker.",
    ),
    (
        "ticdc_sorter_peak_disk_bytes",
        "Peak sorter disk bytes observed by the current worker.",
    ),
    (
        "ticdc_sorter_max_batch_rows",
        "Largest batch in rows observed by the current worker.",
    ),
    (
        "ticdc_sorter_max_batch_bytes",
        "Largest batch in bytes observed by the current worker.",
    ),
    (
        "ticdc_sorter_memory_quota_bytes",
        "Configured changefeed sorter memory quota in bytes.",
    ),
    (
        "ticdc_sorter_disk_quota_bytes",
        "Configured changefeed sorter disk quota in bytes.",
    ),
    (
        "ticdc_puller_active_subscriptions",
        "Number of TiKV regions or upstream-side ranges subscribed by the root puller.",
    ),
    (
        "ticdc_collector_max_batch_frames",
        "Largest collector batch in frames observed by the current worker.",
    ),
    (
        "ticdc_collector_max_batch_bytes",
        "Largest collector batch in bytes observed by the current worker.",
    ),
    (
        "ticdc_maintainer_checkpoint_ts",
        "Physical part of the worker sink checkpoint TSO in Unix milliseconds.",
    ),
    (
        "ticdc_maintainer_checkpoint_ts_lag",
        "Age of the worker sink checkpoint in seconds.",
    ),
    (
        "ticdc_sink_last_synced_ts",
        "Physical timestamp of the last acknowledged data change in Unix milliseconds.",
    ),
    (
        "ticdc_changefeed_worker_up",
        "Whether the coordinator has acknowledged a running changefeed worker.",
    ),
    (
        "ticdc_owner_target_ts",
        "Physical part of the changefeed target TSO in Unix milliseconds.",
    ),
    (
        "ticdc_maintainer_resolved_ts",
        "Physical part of the maintainer resolved TSO in Unix milliseconds.",
    ),
    (
        "ticdc_maintainer_resolved_ts_lag",
        "Age of the maintainer source resolved timestamp in seconds.",
    ),
];

struct FeedSample {
    keyspace: String,
    keyspace_id: String,
    name: String,
    state: String,
    error: Option<String>,
    error_time: String,
    downstream: String,
    running: bool,
    worker_up: bool,
    scheduling: bool,
    tables: Option<u64>,
    queue_bytes: Option<u64>,
    queue_quota: u64,
    values: [Option<f64>; FEED_METRICS.len()],
    worker: Option<WorkerSample>,
}

struct WorkerSample {
    retries: u64,
    collector_batches: u64,
    stages: Snapshot,
}

impl FeedSample {
    fn labels(&self) -> [&str; FEED_LABELS.len()] {
        [
            &self.keyspace,
            &self.keyspace,
            &self.keyspace,
            &self.keyspace_id,
            &self.name,
        ]
    }
}

fn feed_samples(manager: &Manager, now_ms: i64) -> Vec<FeedSample> {
    manager
        .manifest
        .feeds
        .iter()
        .map(|(id, entry)| {
            let running = entry.state == "normal";
            let worker_stats = manager.stats.get(id);
            let stats = worker_stats.filter(|_| running);
            let (warning, warning_code, warning_time) =
                stats.map_or((false, None, None), |stats| {
                    let value = stats.warning.lock().unwrap();
                    (
                        !value.is_null(),
                        value["code"].as_str().map(str::to_owned),
                        value["time"].as_str().map(str::to_owned),
                    )
                });
            let (checkpoint, checkpoint_lag) = timestamps(
                if running {
                    manager.coordinator_checkpoint(id)
                } else {
                    0
                },
                now_ms,
            );
            let (resolved, resolved_lag) = timestamps(
                stats.map_or(0, |stats| stats.source_resolved_ts.load(Ordering::Relaxed)),
                now_ms,
            );
            let (worker_checkpoint, worker_lag) = timestamps(
                stats.map_or(0, |stats| stats.sink_checkpoint_ts.load(Ordering::Relaxed)),
                now_ms,
            );
            let last_synced = stats.and_then(|stats| {
                timestamps(stats.last_synced_ts.load(Ordering::Relaxed), now_ms).0
            });
            let worker_up = manager
                .workers
                .get(id)
                .is_some_and(|worker| worker.acknowledged());
            FeedSample {
                keyspace: entry.keyspace_name().into(),
                keyspace_id: entry.keyspace_id().to_string(),
                name: entry.id.clone(),
                state: if warning {
                    "warning".into()
                } else {
                    entry.state.clone()
                },
                error: warning_code
                    .or_else(|| entry.last_error.as_ref().map(|error| error.code.clone())),
                error_time: warning_time
                    .or_else(|| entry.last_error.as_ref().map(|error| error.time.clone()))
                    .unwrap_or_default(),
                downstream: downstream_type(entry, &manager.base.downstream),
                running,
                worker_up,
                scheduling: manager.coordinator_operations.ticket(id).is_some(),
                tables: stats
                    .filter(|_| worker_up)
                    .map(|stats| stats.source_tables.load(Ordering::Relaxed)),
                queue_bytes: stats.map(|stats| stats.queued_bytes.load(Ordering::Relaxed)),
                queue_quota: u64::from(entry.sorter.queue_bytes()),
                values: [
                    Some(status_code(&entry.state, warning)),
                    checkpoint,
                    checkpoint_lag,
                    resolved,
                    resolved_lag,
                    stats.map(|stats| stats.queued_bytes.load(Ordering::Relaxed) as f64),
                    stats.map(|stats| stats.pending_rows.load(Ordering::Relaxed) as f64),
                    stats.map(|stats| stats.disk_bytes.load(Ordering::Relaxed) as f64),
                    stats.map(|stats| stats.pending_bytes.load(Ordering::Relaxed) as f64),
                    stats.map(|stats| stats.peak_queued_bytes.load(Ordering::Relaxed) as f64),
                    stats.map(|stats| stats.peak_disk_bytes.load(Ordering::Relaxed) as f64),
                    stats.map(|stats| stats.max_batch_rows.load(Ordering::Relaxed) as f64),
                    stats.map(|stats| stats.max_batch_bytes.load(Ordering::Relaxed) as f64),
                    Some(entry.sorter.memory_quota_bytes as f64),
                    (entry.sorter.disk_quota_bytes != 0)
                        .then_some(entry.sorter.disk_quota_bytes as f64),
                    stats.map(|stats| stats.source_subscriptions.load(Ordering::Relaxed) as f64),
                    stats.map(|stats| {
                        stats.collector_max_batch_frames.load(Ordering::Relaxed) as f64
                    }),
                    stats.map(|stats| {
                        stats.collector_max_batch_bytes.load(Ordering::Relaxed) as f64
                    }),
                    worker_checkpoint,
                    worker_lag,
                    last_synced,
                    Some(u8::from(worker_up).into()),
                    timestamps(entry.target_ts, now_ms).0,
                    resolved,
                    resolved_lag,
                ],
                worker: worker_stats.map(|stats| WorkerSample {
                    retries: stats.retries.load(Ordering::Relaxed),
                    collector_batches: stats.collector_batches.load(Ordering::Relaxed),
                    stages: stats.telemetry.snapshot(),
                }),
            }
        })
        .collect()
}

fn downstream_type(entry: &super::Entry, default: &str) -> String {
    let url = entry
        .native
        .as_ref()
        .map_or(entry.downstream(default), |native| native.sink_uri.as_str());
    let scheme = url
        .split_once("://")
        .map_or("", |(scheme, _)| scheme)
        .to_ascii_lowercase();
    match scheme.as_str() {
        "mysql+ssl" => "mysql".into(),
        "tidb+ssl" => "tidb".into(),
        "kafka+ssl" => "kafka".into(),
        "pulsar+ssl" | "pulsar+http" | "pulsar+https" => "pulsar".into(),
        "gs" => "gcs".into(),
        "azure" => "azblob".into(),
        "" => "unknown".into(),
        _ => scheme,
    }
}

fn timestamps(tso: u64, now_ms: i64) -> (Option<f64>, Option<f64>) {
    if tso == 0 {
        return (None, None);
    }
    let physical_ms = (tso >> 18) as i64;
    let lag = (now_ms - physical_ms).max(0) as f64 / 1000.0;
    (Some(physical_ms as f64), Some(lag))
}

fn status_code(state: &str, warning: bool) -> f64 {
    match state {
        "normal" if warning => 6.0,
        "normal" => 0.0,
        "pending" => 1.0,
        "failed" => 2.0,
        "stopped" => 3.0,
        "finished" => 4.0,
        "removing" => 5.0,
        _ => -1.0,
    }
}
