//! TiCDC's exponential retry interval, including backoff/v4's nanosecond
//! rounding and its prospective elapsed-time limit. Only durable progress resets it.
use serde::{Deserialize, Serialize};
use std::time::{Duration, Instant};

pub(crate) const DEFAULT_LIMIT: Duration = Duration::from_secs(30 * 60);
const INITIAL: Duration = Duration::from_secs(10);
const MAXIMUM: Duration = Duration::from_secs(10 * 60);
pub(crate) struct Attempt {
    pub(crate) checkpoint: u64,
    pub(crate) until: tokio::time::Instant,
}

pub(crate) struct State {
    pub(crate) limit: Duration,
    checkpoint: u64,
    started: Option<Instant>,
    interval: Duration,
    failed: bool,
    pending: Option<Instant>,
    request: Option<(u64, u64)>,
    pub(crate) failure: Option<Failure>,
}
impl Default for State {
    fn default() -> Self {
        Self {
            limit: DEFAULT_LIMIT,
            checkpoint: 0,
            started: None,
            interval: INITIAL,
            failed: false,
            pending: None,
            request: None,
            failure: None,
        }
    }
}
impl State {
    pub(crate) fn progress(&mut self, checkpoint: u64) {
        if !self.failed && checkpoint > self.checkpoint {
            self.checkpoint = checkpoint;
            self.started = None;
            self.interval = INITIAL;
            self.pending = None;
        }
    }
    pub(crate) fn next(&mut self, now: Instant, draw: f64) -> Option<Duration> {
        if self.failed {
            return None;
        }
        let started = *self.started.get_or_insert(now);
        let delay = jitter(self.interval, draw);
        self.interval = (self.interval * 2).min(MAXIMUM);
        if !self.limit.is_zero() && now.duration_since(started).saturating_add(delay) > self.limit {
            self.failed = true;
            self.pending = None;
            return None;
        }
        self.pending = Some(now + delay);
        Some(delay)
    }
    pub(crate) fn remaining(&self, now: Instant) -> Duration {
        self.pending
            .map_or(Duration::ZERO, |until| until.saturating_duration_since(now))
    }
    pub(crate) fn retrying(&self) -> bool {
        self.started.is_some()
    }
    pub(crate) fn decide(
        &mut self,
        request: &Request,
        now: Instant,
        draw: f64,
    ) -> anyhow::Result<Reply> {
        let key = (request.revision, request.sequence);
        if let Some(previous) = self.request {
            anyhow::ensure!(key >= previous, "retry request is stale");
            if key == previous {
                return Ok(self.reply(now));
            }
        }
        self.progress(request.checkpoint);
        if self.next(now, draw).is_none() && self.failure.is_none() {
            self.failure = Some(request.error.clone());
        }
        self.request = Some(key);
        Ok(self.reply(now))
    }
    fn reply(&self, now: Instant) -> Reply {
        Reply {
            delay: (!self.failed).then(|| self.remaining(now)),
        }
    }
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Failure {
    pub(crate) code: String,
    pub(crate) message: String,
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Request {
    pub(crate) feed: String,
    pub(crate) revision: u64,
    pub(crate) sequence: u64,
    pub(crate) checkpoint: u64,
    pub(crate) error: Failure,
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Reply {
    pub(crate) delay: Option<Duration>,
}
pub(crate) struct Remote {
    peer: Option<(crate::presence::Authority, String)>,
    client: reqwest::Client,
    url: String,
    feed: String,
    revision: u64,
    sequence: std::sync::atomic::AtomicU64,
}
impl Remote {
    pub(crate) fn new(
        tls: &crate::tls::Transport,
        address: &str,
        feed: String,
        revision: u64,
    ) -> anyhow::Result<Self> {
        Ok(Self {
            peer: None,
            client: tls
                .http()
                .connect_timeout(Duration::from_secs(2))
                .timeout(Duration::from_secs(3))
                .redirect(reqwest::redirect::Policy::none())
                .build()?,
            url: tls.uri(address, "/api/rust/maintainers/retry"),
            feed,
            revision,
            sequence: std::sync::atomic::AtomicU64::new(0),
        })
    }
    pub(crate) fn request(&self, checkpoint: u64, error: &anyhow::Error) -> Request {
        Request {
            feed: self.feed.clone(),
            revision: self.revision,
            sequence: self
                .sequence
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed)
                + 1,
            checkpoint,
            error: Failure {
                code: code(error).into(),
                message: format!("{error:#}"),
            },
        }
    }
    pub(crate) fn peer(mut self, authority: crate::presence::Authority, target: String) -> Self {
        self.peer = Some((authority, target));
        self
    }
    pub(crate) async fn send(&self, request: &Request) -> anyhow::Result<Reply> {
        let outgoing = self.client.post(&self.url).json(request);
        let reply = if let Some((authority, target)) = &self.peer {
            crate::messaging::command(outgoing, authority, target, "maintainer/retry").await?
        } else {
            crate::messaging::Reply::read(outgoing.send().await?).await?
        };
        reply.error_for_status()?.json()
    }
}
fn jitter(interval: Duration, draw: f64) -> Duration {
    let interval = interval.as_nanos() as f64;
    let delta = 0.1 * interval;
    let minimum = interval - delta;
    let maximum = interval + delta;
    // Keep the +1 from Go: the largest Float64 draw can round to one
    // nanosecond above the nominal upper bound.
    Duration::from_nanos((minimum + draw * (maximum - minimum + 1.0)) as u64)
}
pub(crate) fn code(error: &anyhow::Error) -> &'static str {
    if crate::avro::unavailable(error) {
        "CDC:ErrAvroSchemaAPIError"
    } else {
        crate::pulsar::warning_code(error).unwrap_or("CDC:ErrOwnerUnknown")
    }
}
const GO_UNRETRYABLE_RFC_CODES: &[&str] = &[
    "CDC:ErrExpressionColumnNotFound",
    "CDC:ErrInvalidFilterExpression",
    "CDC:ErrSchemaSnapshotNotFound",
    "CDC:ErrSyncRenameTableFailed",
    "CDC:ErrChangefeedUnretryable",
    "CDC:ErrCorruptedDataMutation",
    "CDC:ErrDispatcherFailed",
    "CDC:ErrColumnSelectorFailed",
    "CDC:ErrSinkURIInvalid",
    "CDC:ErrKafkaInvalidConfig",
    "CDC:ErrMySQLInvalidConfig",
    "CDC:ErrStorageSinkInvalidConfig",
    "CDC:ErrInvalidTableRoutingRule",
    "CDC:ErrTableRoutingFailed",
    "CDC:ErrTableRouteConflict",
    "CDC:ErrGCTTLExceeded",
    "CDC:ErrSnapshotLostByGC",
    "CDC:ErrStartTsBeforeGC",
    "CDC:ErrTableAfterNotSplitable",
];

pub(crate) fn should_fail_changefeed(error: Option<&anyhow::Error>) -> bool {
    let Some(error) = error else {
        return false;
    };
    let code = crate::server::running_error_code(error);
    let message = format!("{error:#}");
    GO_UNRETRYABLE_RFC_CODES
        .iter()
        .any(|candidate| *candidate == code || message.contains(*candidate))
}

pub(crate) fn terminal(error: &anyhow::Error) -> bool {
    error.is::<crate::ddl::Fatal>()
        || error.is::<crate::span_sink::NotSplittable>()
        || error.is::<crate::dispatcher::RemoteFatal>()
        || error.is::<crate::catalog::SnapshotLostByGc>()
        || error.is::<crate::source::BeforeGc>()
        || error.is::<crate::catalog::SyncRenameTableFailed>()
        || error.is::<crate::mq_route::DispatchError>()
        || error.is::<crate::large_message::TooLarge>()
        || error.is::<Exhausted>()
        || crate::sql_timeout::terminal(error)
        || should_fail_changefeed(Some(error))
}
pub(crate) fn same_cluster(expected: u64, actual: u64) -> anyhow::Result<()> {
    if expected != actual {
        return Err(crate::ddl::Fatal(format!(
            "source cluster changed during retry: expected {expected}, got {actual}"
        ))
        .into());
    }
    Ok(())
}
#[derive(Debug)]
pub(crate) struct Exhausted {
    pub(crate) code: &'static str,
    message: String,
}
impl Exhausted {
    pub(crate) fn new(error: &anyhow::Error) -> Self {
        Self {
            code: code(error),
            message: format!("{error:#}"),
        }
    }
}
impl std::fmt::Display for Exhausted {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)
    }
}
impl std::error::Error for Exhausted {}

#[cfg(test)]
#[path = "retry/tests.rs"]
mod tests;

#[cfg(test)]
#[path = "retry/pinned_go_failure_tests.rs"]
mod pinned_go_failure_tests;
