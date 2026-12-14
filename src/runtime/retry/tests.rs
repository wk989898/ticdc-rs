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
        let native: serde_json::Value =
            serde_json::from_str(include_str!("../../../tests/fixtures/retry-backoff-native.json"))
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
