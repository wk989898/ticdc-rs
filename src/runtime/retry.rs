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
mod tests {
    use super::*;
    use std::future::IntoFuture;
    fn request(revision: u64, sequence: u64, checkpoint: u64) -> Request {
        Request {
            feed: "test".into(),
            revision,
            sequence,
            checkpoint,
            error: Failure {
                code: "CDC:ErrOwnerUnknown".into(),
                message: "temporary source failure".into(),
            },
        }
    }
    #[test]
    fn coordinator_retains_deadline_intervals_and_elapsed_budget_across_assignments() {
        let now = Instant::now();
        let mut state = State {
            limit: Duration::from_secs(35),
            ..Default::default()
        };
        assert_eq!(
            state.decide(&request(1, 1, 42), now, 0.5).unwrap().delay,
            Some(INITIAL)
        );
        assert_eq!(
            state.remaining(now + Duration::from_secs(3)),
            Duration::from_secs(7)
        );
        assert_eq!(
            state
                .decide(&request(2, 1, 42), now + INITIAL, 0.5)
                .unwrap()
                .delay,
            Some(INITIAL * 2)
        );
        assert!(state
            .decide(&request(3, 1, 42), now + INITIAL * 3, 0.5)
            .unwrap()
            .delay
            .is_none());
        assert_eq!(
            state.failure.as_ref().unwrap().message,
            "temporary source failure"
        );
        state.progress(43);
        assert!(state
            .decide(&request(4, 1, 43), now + INITIAL * 4, 0.5)
            .unwrap()
            .delay
            .is_none());
    }
    #[test]
    fn repeated_retry_decisions_do_not_spend_budget_and_durable_progress_resets_it() {
        let now = Instant::now();
        let mut state = State::default();
        let first = request(10, 1, 42);
        state.decide(&first, now, 0.5).unwrap();
        assert_eq!(
            state
                .decide(&first, now + Duration::from_secs(3), 0.0)
                .unwrap()
                .delay,
            Some(Duration::from_secs(7))
        );
        assert_eq!(
            state
                .decide(&request(10, 2, 42), now + INITIAL, 0.5)
                .unwrap()
                .delay,
            Some(INITIAL * 2)
        );
        assert!(state.decide(&first, now + INITIAL, 0.5).is_err());
        state.progress(41);
        assert_eq!(state.remaining(now + INITIAL), INITIAL * 2);
        state.progress(43);
        assert_eq!(state.remaining(now + INITIAL), Duration::ZERO);
        assert_eq!(
            state
                .decide(&request(11, 1, 43), now + INITIAL, 0.5)
                .unwrap()
                .delay,
            Some(INITIAL)
        );
    }
    #[tokio::test]
    async fn remote_retry_reuses_the_sequence_after_an_accepted_reply_is_lost() {
        use axum::{extract::State as HttpState, routing::post, Json, Router};
        use std::sync::{
            atomic::{AtomicU64, Ordering},
            Arc, Mutex,
        };
        let policy = Arc::new(Mutex::new(State::default()));
        let calls = Arc::new(AtomicU64::new(0));
        async fn decide(
            HttpState((policy, calls)): HttpState<(Arc<Mutex<State>>, Arc<AtomicU64>)>,
            Json(request): Json<Request>,
        ) -> axum::response::Response {
            use axum::response::IntoResponse;
            let reply = policy
                .lock()
                .unwrap()
                .decide(&request, Instant::now(), 0.5)
                .unwrap();
            if calls.fetch_add(1, Ordering::Relaxed) == 0 {
                return axum::http::StatusCode::SERVICE_UNAVAILABLE.into_response();
            }
            Json(reply).into_response()
        }
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap().to_string();
        let service = tokio::spawn(
            axum::serve(
                listener,
                Router::new()
                    .route("/api/rust/maintainers/retry", post(decide))
                    .with_state((policy.clone(), calls.clone())),
            )
            .into_future(),
        );
        let (_stop, mut control) = crate::worker::Control::new(String::new());
        control.retry_remote =
            Some(Remote::new(&Default::default(), &address, "test".into(), 1).unwrap());
        let attempt = tokio::time::timeout(
            Duration::from_secs(5),
            control.retry_delay(anyhow::anyhow!("temporary source failure")),
        )
        .await
        .unwrap()
        .unwrap();
        assert!((Duration::from_secs(7)..=INITIAL).contains(
            &attempt
                .until
                .saturating_duration_since(tokio::time::Instant::now())
        ));
        assert_eq!(calls.load(Ordering::Relaxed), 2);
        assert_eq!(policy.lock().unwrap().interval, INITIAL * 2);
        service.abort();
        let _ = service.await;
    }
    #[tokio::test]
    async fn pause_cancels_a_retry_rpc_waiting_for_the_coordinator() {
        use axum::{routing::post, Router};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap().to_string();
        let entered = std::sync::Arc::new(tokio::sync::Notify::new());
        let ready = entered.clone();
        let service = tokio::spawn(
            axum::serve(
                listener,
                Router::new().route(
                    "/api/rust/maintainers/retry",
                    post(move || {
                        let entered = entered.clone();
                        async move {
                            entered.notify_one();
                            std::future::pending::<()>().await;
                            axum::http::StatusCode::OK
                        }
                    }),
                ),
            )
            .into_future(),
        );
        let (stop, mut control) = crate::worker::Control::new(String::new());
        control.retry_remote =
            Some(Remote::new(&Default::default(), &address, "test".into(), 1).unwrap());
        let run = tokio::spawn(async move {
            control
                .retry_delay(anyhow::anyhow!("temporary failure"))
                .await
        });
        tokio::time::timeout(Duration::from_secs(2), ready.notified())
            .await
            .unwrap();
        stop.send_replace(true);
        assert!(tokio::time::timeout(Duration::from_secs(1), run)
            .await
            .unwrap()
            .unwrap()
            .err()
            .unwrap()
            .is::<crate::worker::Stopped>());
        service.abort();
        let _ = service.await;
    }
    #[test]
    fn pinned_go_jitter_intervals_and_elapsed_boundaries_match() {
        let native: serde_json::Value = serde_json::from_str(include_str!(
            "../../tests/fixtures/retry-backoff-native.json"
        ))
        .unwrap();
        assert_eq!(
            native["initial_ns"].as_u64().unwrap(),
            INITIAL.as_nanos() as u64
        );
        assert_eq!(
            native["maximum_ns"].as_u64().unwrap(),
            MAXIMUM.as_nanos() as u64
        );
        for row in native["jitter"].as_array().unwrap() {
            assert_eq!(
                jitter(
                    Duration::from_nanos(row["interval_ns"].as_u64().unwrap()),
                    row["draw"].as_f64().unwrap()
                )
                .as_nanos(),
                u128::from(row["delay_ns"].as_u64().unwrap())
            );
        }
        let now = Instant::now();
        for row in native["series"].as_array().unwrap() {
            let mut state = State {
                limit: Duration::from_nanos(row["limit_ns"].as_u64().unwrap()),
                ..Default::default()
            };
            for step in row["steps"].as_array().unwrap() {
                let next = state.next(
                    now + Duration::from_nanos(step["elapsed_ns"].as_u64().unwrap()),
                    0.5,
                );
                assert_eq!(
                    next.map(|n| n.as_nanos() as i64).unwrap_or(-1),
                    step["delay_ns"].as_i64().unwrap()
                );
            }
            // An explicit resume creates a new policy, like Reset.
            let mut reset = State {
                limit: state.limit,
                ..Default::default()
            };
            assert_eq!(
                reset.next(now, 0.5).unwrap().as_nanos(),
                u128::from(row["after_reset_ns"].as_u64().unwrap())
            );
        }
        for row in native["boundaries"].as_array().unwrap() {
            let mut state = State {
                started: Some(now),
                ..Default::default()
            };
            let result = state.next(
                now + Duration::from_nanos(row["elapsed_ns"].as_u64().unwrap()),
                0.5,
            );
            assert_eq!(
                result.map(|n| n.as_nanos() as i64).unwrap_or(-1),
                row["delay_ns"].as_i64().unwrap()
            );
        }
    }
    #[test]
    fn only_forward_durable_progress_resets_a_retrying_policy() {
        let now = Instant::now();
        let mut state = State::default();
        state.progress(42);
        assert_eq!(state.next(now, 0.5), Some(INITIAL));
        for checkpoint in [41, 42] {
            state.progress(checkpoint);
        }
        assert_eq!(state.next(now, 0.5), Some(INITIAL * 2));
        state.progress(43);
        assert_eq!(state.next(now, 0.5), Some(INITIAL));
        assert!(state.next(now + DEFAULT_LIMIT, 0.5).is_none());
        state.progress(44);
        assert!(state.next(now + DEFAULT_LIMIT, 0.5).is_none());
    }
    #[test]
    fn exhausted_error_preserves_the_last_warning_code_and_message() {
        let error = anyhow::anyhow!("temporary source failure");
        let exhausted = Exhausted::new(&error);
        assert_eq!(exhausted.code, "CDC:ErrOwnerUnknown");
        assert_eq!(exhausted.to_string(), error.to_string());
    }
    #[tokio::test]
    async fn control_stops_at_budget_and_fast_fail_never_enters_backoff() {
        let (_stop, control) = crate::worker::Control::new(String::new());
        control.stats.retry.lock().unwrap().limit = Duration::from_nanos(1);
        let error = control
            .retry_delay(anyhow::anyhow!("temporary source failure"))
            .await
            .err()
            .unwrap();
        assert!(error.is::<Exhausted>());
        assert_eq!(error.to_string(), "temporary source failure");
        assert_eq!(
            control.stats.snapshot()["warning"]["code"],
            "CDC:ErrOwnerUnknown"
        );
        let (_stop, healthy) = crate::worker::Control::new(String::new());
        let error = healthy
            .retry_delay(crate::ddl::Fatal("terminal schema mismatch".into()).into())
            .await
            .err()
            .unwrap();
        assert!(error.is::<crate::ddl::Fatal>());
        assert!(healthy.stats.retry.lock().unwrap().started.is_none());
        assert!(healthy.stats.snapshot()["warning"].is_null());
    }
    #[tokio::test]
    async fn reconnect_identity_change_is_terminal_before_retry_budget_is_used() {
        same_cluster(7, 7).unwrap();
        let error = same_cluster(7, 8).unwrap_err();
        assert!(terminal(&error));
        let (_stop, control) = crate::worker::Control::new(String::new());
        let result = control.retry_delay(error).await.err().unwrap();
        assert!(result.is::<crate::ddl::Fatal>());
        assert!(control.stats.retry.lock().unwrap().started.is_none());
        assert!(control.stats.snapshot()["warning"].is_null());
    }
}

#[cfg(test)]
mod pinned_go_failure_tests {
    use super::*;

    fn original_root(name: &str) {
        let fixture: serde_json::Value = serde_json::from_str(r#"{"original_roots":{"TestShouldFailChangefeed":[{"actual":false,"expected":false,"expression":"nil","has_rfc_code":false,"is_nil":true,"kind":"nil","message":"","name":"nil error should return false","rfc_code":"","rust_cause_message":"","rust_context":null},{"actual":true,"expected":true,"expression":"ErrGCTTLExceeded.GenWithStackByArgs(12345, \"test-changefeed\")","has_rfc_code":true,"is_nil":false,"kind":"normalized","message":"[CDC:ErrGCTTLExceeded]the checkpoint-ts(12345) lag of the changefeed(test-changefeed) has exceeded the GC TTL and the changefeed is blocking global GC progression","name":"ErrGCTTLExceeded should return true","rfc_code":"CDC:ErrGCTTLExceeded","rust_cause_message":"[CDC:ErrGCTTLExceeded]the checkpoint-ts(12345) lag of the changefeed(test-changefeed) has exceeded the GC TTL and the changefeed is blocking global GC progression","rust_context":null},{"actual":true,"expected":true,"expression":"ErrSnapshotLostByGC.GenWithStackByArgs(12345, 67890)","has_rfc_code":true,"is_nil":false,"kind":"normalized","message":"[CDC:ErrSnapshotLostByGC]fail to create or maintain changefeed due to snapshot loss caused by GC. checkpoint-ts 12345 is earlier than or equal to GC safepoint at 67890","name":"ErrSnapshotLostByGC should return true","rfc_code":"CDC:ErrSnapshotLostByGC","rust_cause_message":"[CDC:ErrSnapshotLostByGC]fail to create or maintain changefeed due to snapshot loss caused by GC. checkpoint-ts 12345 is earlier than or equal to GC safepoint at 67890","rust_context":null},{"actual":true,"expected":true,"expression":"ErrStartTsBeforeGC.GenWithStackByArgs(12345, 67890)","has_rfc_code":true,"is_nil":false,"kind":"normalized","message":"[CDC:ErrStartTsBeforeGC]fail to create or maintain changefeed because start-ts 12345 is earlier than or equal to GC safepoint at 67890","name":"ErrStartTsBeforeGC should return true","rfc_code":"CDC:ErrStartTsBeforeGC","rust_cause_message":"[CDC:ErrStartTsBeforeGC]fail to create or maintain changefeed because start-ts 12345 is earlier than or equal to GC safepoint at 67890","rust_context":null},{"actual":true,"expected":true,"expression":"ErrExpressionColumnNotFound.GenWithStackByArgs(\"test-column\")","has_rfc_code":true,"is_nil":false,"kind":"normalized","message":"[CDC:ErrExpressionColumnNotFound]invalid filter expression(s). Cannot find column 'test-column' from table '%!s(MISSING)' in: %!s(MISSING)","name":"ErrExpressionColumnNotFound should return true","rfc_code":"CDC:ErrExpressionColumnNotFound","rust_cause_message":"[CDC:ErrExpressionColumnNotFound]invalid filter expression(s). Cannot find column 'test-column' from table '%!s(MISSING)' in: %!s(MISSING)","rust_context":null},{"actual":true,"expected":true,"expression":"ErrExpressionParseFailed.GenWithStackByArgs(\"invalid expression\")","has_rfc_code":true,"is_nil":false,"kind":"normalized","message":"[CDC:ErrInvalidFilterExpression]invalid filter expressions. There is a syntax error in: 'invalid expression'","name":"ErrExpressionParseFailed should return true","rfc_code":"CDC:ErrInvalidFilterExpression","rust_cause_message":"[CDC:ErrInvalidFilterExpression]invalid filter expressions. There is a syntax error in: 'invalid expression'","rust_context":null},{"actual":true,"expected":true,"expression":"ErrSchemaSnapshotNotFound.GenWithStackByArgs(12345)","has_rfc_code":true,"is_nil":false,"kind":"normalized","message":"[CDC:ErrSchemaSnapshotNotFound]can not found schema snapshot, ts: 12345","name":"ErrSchemaSnapshotNotFound should return true","rfc_code":"CDC:ErrSchemaSnapshotNotFound","rust_cause_message":"[CDC:ErrSchemaSnapshotNotFound]can not found schema snapshot, ts: 12345","rust_context":null},{"actual":true,"expected":true,"expression":"ErrSyncRenameTableFailed.GenWithStackByArgs(\"old-table\", \"new-table\")","has_rfc_code":true,"is_nil":false,"kind":"normalized","message":"[CDC:ErrSyncRenameTableFailed]table's old name is not in filter rule, and its new name in filter rule table id '%!d(string=old-table)', ddl query: [new-table], it's an unexpected behavior, if you want to replicate this table, please add its old name to filter rule.","name":"ErrSyncRenameTableFailed should return true","rfc_code":"CDC:ErrSyncRenameTableFailed","rust_cause_message":"[CDC:ErrSyncRenameTableFailed]table's old name is not in filter rule, and its new name in filter rule table id '%!d(string=old-table)', ddl query: [new-table], it's an unexpected behavior, if you want to replicate this table, please add its old name to filter rule.","rust_context":null},{"actual":true,"expected":true,"expression":"ErrChangefeedUnretryable.GenWithStackByArgs(\"test error\")","has_rfc_code":true,"is_nil":false,"kind":"normalized","message":"[CDC:ErrChangefeedUnretryable]changefeed is in unretryable state, please check the error message, and you should manually handle it%!(EXTRA string=test error)","name":"ErrChangefeedUnretryable should return true","rfc_code":"CDC:ErrChangefeedUnretryable","rust_cause_message":"[CDC:ErrChangefeedUnretryable]changefeed is in unretryable state, please check the error message, and you should manually handle it%!(EXTRA string=test error)","rust_context":null},{"actual":true,"expected":true,"expression":"ErrCorruptedDataMutation.GenWithStackByArgs(\"test mutation\")","has_rfc_code":true,"is_nil":false,"kind":"normalized","message":"[CDC:ErrCorruptedDataMutation]Changefeed test mutation.%!s(MISSING) stopped due to corrupted data mutation received","name":"ErrCorruptedDataMutation should return true","rfc_code":"CDC:ErrCorruptedDataMutation","rust_cause_message":"[CDC:ErrCorruptedDataMutation]Changefeed test mutation.%!s(MISSING) stopped due to corrupted data mutation received","rust_context":null},{"actual":true,"expected":true,"expression":"ErrDispatcherFailed.GenWithStackByArgs()","has_rfc_code":true,"is_nil":false,"kind":"normalized","message":"[CDC:ErrDispatcherFailed]dispatcher failed","name":"ErrDispatcherFailed should return true","rfc_code":"CDC:ErrDispatcherFailed","rust_cause_message":"[CDC:ErrDispatcherFailed]dispatcher failed","rust_context":null},{"actual":true,"expected":true,"expression":"ErrColumnSelectorFailed.GenWithStackByArgs()","has_rfc_code":true,"is_nil":false,"kind":"normalized","message":"[CDC:ErrColumnSelectorFailed]column selector failed","name":"ErrColumnSelectorFailed should return true","rfc_code":"CDC:ErrColumnSelectorFailed","rust_cause_message":"[CDC:ErrColumnSelectorFailed]column selector failed","rust_context":null},{"actual":true,"expected":true,"expression":"ErrSinkURIInvalid.GenWithStackByArgs(\"invalid-uri\")","has_rfc_code":true,"is_nil":false,"kind":"normalized","message":"[CDC:ErrSinkURIInvalid]sink uri invalid 'invalid-uri'","name":"ErrSinkURIInvalid should return true","rfc_code":"CDC:ErrSinkURIInvalid","rust_cause_message":"[CDC:ErrSinkURIInvalid]sink uri invalid 'invalid-uri'","rust_context":null},{"actual":true,"expected":true,"expression":"ErrKafkaInvalidConfig.GenWithStackByArgs(\"invalid config\")","has_rfc_code":true,"is_nil":false,"kind":"normalized","message":"[CDC:ErrKafkaInvalidConfig]kafka config invalid%!(EXTRA string=invalid config)","name":"ErrKafkaInvalidConfig should return true","rfc_code":"CDC:ErrKafkaInvalidConfig","rust_cause_message":"[CDC:ErrKafkaInvalidConfig]kafka config invalid%!(EXTRA string=invalid config)","rust_context":null},{"actual":false,"expected":false,"expression":"ErrNewKafkaSink.GenWithStackByArgs()","has_rfc_code":true,"is_nil":false,"kind":"normalized","message":"[CDC:ErrNewKafkaSink]new kafka sink","name":"ErrNewKafkaSink should return false","rfc_code":"CDC:ErrNewKafkaSink","rust_cause_message":"[CDC:ErrNewKafkaSink]new kafka sink","rust_context":null},{"actual":false,"expected":false,"expression":"ErrKafkaAdminAPI.GenWithStackByArgs(\"describe-topic\", \"test-topic\")","has_rfc_code":true,"is_nil":false,"kind":"normalized","message":"[CDC:ErrKafkaAdminAPI]kafka admin API describe-topic failed: test-topic","name":"ErrKafkaAdminAPI should return false","rfc_code":"CDC:ErrKafkaAdminAPI","rust_cause_message":"[CDC:ErrKafkaAdminAPI]kafka admin API describe-topic failed: test-topic","rust_context":null},{"actual":false,"expected":false,"expression":"ErrKafkaSendMessage.GenWithStackByArgs()","has_rfc_code":true,"is_nil":false,"kind":"normalized","message":"[CDC:ErrKafkaSendMessage]kafka send message failed","name":"ErrKafkaSendMessage should return false","rfc_code":"CDC:ErrKafkaSendMessage","rust_cause_message":"[CDC:ErrKafkaSendMessage]kafka send message failed","rust_context":null},{"actual":false,"expected":false,"expression":"ErrKafkaSinkClosed.GenWithStackByArgs()","has_rfc_code":true,"is_nil":false,"kind":"normalized","message":"[CDC:ErrKafkaSinkClosed]kafka sink closed","name":"ErrKafkaSinkClosed should return false","rfc_code":"CDC:ErrKafkaSinkClosed","rust_cause_message":"[CDC:ErrKafkaSinkClosed]kafka sink closed","rust_context":null},{"actual":true,"expected":true,"expression":"ErrMySQLInvalidConfig.GenWithStackByArgs(\"invalid config\")","has_rfc_code":true,"is_nil":false,"kind":"normalized","message":"[CDC:ErrMySQLInvalidConfig]MySQL config invalid%!(EXTRA string=invalid config)","name":"ErrMySQLInvalidConfig should return true","rfc_code":"CDC:ErrMySQLInvalidConfig","rust_cause_message":"[CDC:ErrMySQLInvalidConfig]MySQL config invalid%!(EXTRA string=invalid config)","rust_context":null},{"actual":true,"expected":true,"expression":"ErrStorageSinkInvalidConfig.GenWithStackByArgs(\"invalid config\")","has_rfc_code":true,"is_nil":false,"kind":"normalized","message":"[CDC:ErrStorageSinkInvalidConfig]storage sink config invalid%!(EXTRA string=invalid config)","name":"ErrStorageSinkInvalidConfig should return true","rfc_code":"CDC:ErrStorageSinkInvalidConfig","rust_cause_message":"[CDC:ErrStorageSinkInvalidConfig]storage sink config invalid%!(EXTRA string=invalid config)","rust_context":null},{"actual":true,"expected":true,"expression":"ErrInvalidTableRoutingRule.GenWithStackByArgs(\"invalid matcher\")","has_rfc_code":true,"is_nil":false,"kind":"normalized","message":"[CDC:ErrInvalidTableRoutingRule]invalid table routing rule%!(EXTRA string=invalid matcher)","name":"ErrInvalidTableRoutingRule should return true","rfc_code":"CDC:ErrInvalidTableRoutingRule","rust_cause_message":"[CDC:ErrInvalidTableRoutingRule]invalid table routing rule%!(EXTRA string=invalid matcher)","rust_context":null},{"actual":true,"expected":true,"expression":"ErrTableRoutingFailed.GenWithStackByArgs(\"failed to rewrite ddl\")","has_rfc_code":true,"is_nil":false,"kind":"normalized","message":"[CDC:ErrTableRoutingFailed]table routing failed%!(EXTRA string=failed to rewrite ddl)","name":"ErrTableRoutingFailed should return true","rfc_code":"CDC:ErrTableRoutingFailed","rust_cause_message":"[CDC:ErrTableRoutingFailed]table routing failed%!(EXTRA string=failed to rewrite ddl)","rust_context":null},{"actual":true,"expected":true,"expression":"errors.New(\"CDC:ErrGCTTLExceeded some error message\")","has_rfc_code":false,"is_nil":false,"kind":"plain","message":"CDC:ErrGCTTLExceeded some error message","name":"Error with RFC code matching should return true","rfc_code":"","rust_cause_message":"CDC:ErrGCTTLExceeded some error message","rust_context":null},{"actual":true,"expected":true,"expression":"errors.New(\"some error CDC:ErrSnapshotLostByGC happened\")","has_rfc_code":false,"is_nil":false,"kind":"plain","message":"some error CDC:ErrSnapshotLostByGC happened","name":"Error message containing RFC code should return true","rfc_code":"","rust_cause_message":"some error CDC:ErrSnapshotLostByGC happened","rust_context":null},{"actual":false,"expected":false,"expression":"errors.New(\"regular error\")","has_rfc_code":false,"is_nil":false,"kind":"plain","message":"regular error","name":"Regular error should return false","rfc_code":"","rust_cause_message":"regular error","rust_context":null},{"actual":false,"expected":false,"expression":"ErrChangeFeedNotExists.GenWithStackByArgs(\"test-changefeed\")","has_rfc_code":true,"is_nil":false,"kind":"normalized","message":"[CDC:ErrChangeFeedNotExists]changefeed not exists, test-changefeed","name":"ErrChangeFeedNotExists should return false (not in unretryable list)","rfc_code":"CDC:ErrChangeFeedNotExists","rust_cause_message":"[CDC:ErrChangeFeedNotExists]changefeed not exists, test-changefeed","rust_context":null},{"actual":false,"expected":false,"expression":"ErrChangeFeedAlreadyExists.GenWithStackByArgs(\"test-changefeed\")","has_rfc_code":true,"is_nil":false,"kind":"normalized","message":"[CDC:ErrChangeFeedAlreadyExists]changefeed already exists, test-changefeed","name":"ErrChangeFeedAlreadyExists should return false (not in unretryable list)","rfc_code":"CDC:ErrChangeFeedAlreadyExists","rust_cause_message":"[CDC:ErrChangeFeedAlreadyExists]changefeed already exists, test-changefeed","rust_context":null}],"TestShouldFailChangefeedWithWrappedErrors":[{"actual":true,"expected":true,"expression":"errors.Wrap(ErrGCTTLExceeded.GenWithStackByArgs(12345, \"test-changefeed\"), \"wrapped error\")","has_rfc_code":true,"is_nil":false,"kind":"wrapped","message":"wrapped error: [CDC:ErrGCTTLExceeded]the checkpoint-ts(12345) lag of the changefeed(test-changefeed) has exceeded the GC TTL and the changefeed is blocking global GC progression","name":"Wrapped ErrGCTTLExceeded should return true","rfc_code":"CDC:ErrGCTTLExceeded","rust_cause_message":"[CDC:ErrGCTTLExceeded]the checkpoint-ts(12345) lag of the changefeed(test-changefeed) has exceeded the GC TTL and the changefeed is blocking global GC progression","rust_context":"wrapped error"},{"actual":true,"expected":true,"expression":"errors.Wrap(ErrSnapshotLostByGC.GenWithStackByArgs(12345, 67890), \"wrapped error\")","has_rfc_code":true,"is_nil":false,"kind":"wrapped","message":"wrapped error: [CDC:ErrSnapshotLostByGC]fail to create or maintain changefeed due to snapshot loss caused by GC. checkpoint-ts 12345 is earlier than or equal to GC safepoint at 67890","name":"Wrapped ErrSnapshotLostByGC should return true","rfc_code":"CDC:ErrSnapshotLostByGC","rust_cause_message":"[CDC:ErrSnapshotLostByGC]fail to create or maintain changefeed due to snapshot loss caused by GC. checkpoint-ts 12345 is earlier than or equal to GC safepoint at 67890","rust_context":"wrapped error"},{"actual":false,"expected":false,"expression":"errors.Wrap(errors.New(\"regular error\"), \"wrapped error\")","has_rfc_code":false,"is_nil":false,"kind":"wrapped","message":"wrapped error: regular error","name":"Wrapped regular error should return false","rfc_code":"","rust_cause_message":"regular error","rust_context":"wrapped error"}]},"unretryable_rfc_codes":["CDC:ErrExpressionColumnNotFound","CDC:ErrInvalidFilterExpression","CDC:ErrSchemaSnapshotNotFound","CDC:ErrSyncRenameTableFailed","CDC:ErrChangefeedUnretryable","CDC:ErrCorruptedDataMutation","CDC:ErrDispatcherFailed","CDC:ErrColumnSelectorFailed","CDC:ErrSinkURIInvalid","CDC:ErrKafkaInvalidConfig","CDC:ErrMySQLInvalidConfig","CDC:ErrStorageSinkInvalidConfig","CDC:ErrInvalidTableRoutingRule","CDC:ErrTableRoutingFailed","CDC:ErrTableRouteConflict","CDC:ErrGCTTLExceeded","CDC:ErrSnapshotLostByGC","CDC:ErrStartTsBeforeGC","CDC:ErrTableAfterNotSplitable"]}"#).unwrap();
        for row in fixture["original_roots"][name].as_array().unwrap() {
            let wanted = row["expected"].as_bool().unwrap();
            if row["is_nil"] == true {
                assert!(!should_fail_changefeed(None), "{row}");
                continue;
            }
            let mut error = anyhow::anyhow!(row["rust_cause_message"].as_str().unwrap().to_owned());
            if let Some(context) = row["rust_context"].as_str() {
                error = error.context(context.to_owned());
            }
            assert_eq!(format!("{error:#}"), row["message"], "{row}");
            assert_eq!(should_fail_changefeed(Some(&error)), wanted, "{row}");
            assert_eq!(terminal(&error), wanted, "{row}");
        }
    }

    #[test]
    fn pinned_go_should_fail_changefeed_exact_original_cases() {
        original_root("TestShouldFailChangefeed");
    }

    #[test]
    fn pinned_go_should_fail_changefeed_wrapped_exact_original_cases() {
        original_root("TestShouldFailChangefeedWithWrappedErrors");
    }

    #[test]
    fn pinned_go_failure_detection_preserves_report_code_authority() {
        let ordinary = anyhow::anyhow!("ordinary message containing CDC:ErrGCTTLExceeded");
        assert!(should_fail_changefeed(Some(&ordinary)));
        assert!(terminal(&ordinary));
        assert_eq!(
            crate::server::running_error_code(&ordinary),
            "CDC:ErrRustWorkerFailed"
        );
        let transient = anyhow::anyhow!("temporary source connection failure");
        assert!(!should_fail_changefeed(Some(&transient)));
        assert!(!terminal(&transient));
    }
}
