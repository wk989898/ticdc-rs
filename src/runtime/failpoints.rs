//! CDC test instrumentation backed by fail-rs. The debug API is available in
//! both builds. Default builds ignore the environment and never inject faults.

pub(crate) use enabled::{active, configured, disable, enable, init, list, value, Info};

pub(crate) async fn admitted() {
    use std::sync::atomic::{AtomicBool, Ordering};
    static LOGGED: AtomicBool = AtomicBool::new(false);
    if let Some(value) = value("ticdc-rs/collector/FailpointAPITestValue").await {
        if LOGGED
            .compare_exchange(false, true, Ordering::Relaxed, Ordering::Relaxed)
            .is_ok()
        {
            log::info!("failpoint api test value: {value}");
        }
    }
}

pub(crate) async fn mysql_delay(
    name: &str,
    stop: &tokio::sync::watch::Receiver<bool>,
) -> anyhow::Result<()> {
    mysql_delay_with(name, stop, value(name)).await
}

async fn mysql_delay_with(
    name: &str,
    stop: &tokio::sync::watch::Receiver<bool>,
    lookup: impl std::future::Future<Output = Option<serde_json::Value>>,
) -> anyhow::Result<()> {
    let mut stop = stop.clone();
    if *stop.borrow() || stop.has_changed().is_err() {
        return Err(crate::worker::Stopped.into());
    }
    let Some(value) = (tokio::select! {
        value = lookup => value,
        _ = stop.changed() => return Err(crate::worker::Stopped.into()),
    }) else {
        return Ok(());
    };
    // The DML failpoint ignores its return value; only DDL accepts seconds.
    let seconds = if name.ends_with("/MySQLSinkExecDDLDelay") {
        value
            .as_str()
            .and_then(|s| s.trim().parse::<u64>().ok())
            .filter(|n| *n > 0)
            .unwrap_or(3600)
    } else {
        3600
    };
    if *stop.borrow() || stop.has_changed().is_err() {
        return Err(crate::worker::Stopped.into());
    }
    let label = name.rsplit('/').next().unwrap_or(name);
    log::warn!(
        "inject {label} seconds={seconds} pid={} failpoint={name}",
        std::process::id()
    );
    tokio::select! {
        _ = stop.changed() => Err(crate::worker::Stopped.into()),
        _ = tokio::time::sleep(std::time::Duration::from_secs(seconds)) => Ok(()),
    }
}

mod enabled {
    use anyhow::{ensure, Context, Result};
    use serde_json::{json, Value};
    use std::{
        collections::BTreeMap,
        sync::{Arc, OnceLock, RwLock},
    };
    use tokio::sync::Mutex;
    use tokio_util::sync::CancellationToken;

    // A backpressured stream can stop polling a lookup while waiting for a
    // write lease. A queued Tokio mutex waiter can then own the next permit,
    // blocking the coordinator's lease lookup and the debug API. Only protect
    // the synchronous map operations here. Async actions serialize per point.
    static REGISTRY: OnceLock<RwLock<Registry>> = OnceLock::new();

    pub(crate) fn init() -> Result<()> {
        if cfg!(feature = "failpoints") && REGISTRY.get().is_none() {
            let environment = std::env::var("TICDC_RS_FAILPOINTS").unwrap_or_default();
            let registry = Registry::parse(&environment)?;
            let _ = REGISTRY.set(RwLock::new(registry));
        }
        Ok(())
    }

    pub(crate) async fn active(name: &str) -> bool {
        value(name).await.is_some()
    }

    /// Inspect registration without consuming a count or probability action.
    pub(crate) async fn configured(name: &str) -> bool {
        cfg!(feature = "failpoints") && fail::list().iter().any(|(key, _)| key == name)
    }

    pub(crate) async fn value(name: &str) -> Option<Value> {
        if !cfg!(feature = "failpoints") {
            return None;
        }
        let point = {
            let registry = registry().read().unwrap();
            // Also honor native fail::cfg and FailGuard registrations in tests.
            let Some(point) = registry.point(name) else {
                return selected(name).map(decode);
            };
            point
        };
        point.eval(name).await
    }

    fn registry() -> &'static RwLock<Registry> {
        REGISTRY.get_or_init(RwLock::default)
    }

    pub(crate) async fn enable(name: &str, expr: &str) -> Result<()> {
        registry().write().unwrap().enable(name, expr)
    }

    pub(crate) async fn disable(name: &str) -> Result<()> {
        registry().write().unwrap().disable(name)
    }

    pub(crate) async fn list() -> Vec<Info> {
        registry().read().unwrap().list()
    }

    #[derive(serde::Serialize)]
    pub(crate) struct Info {
        pub name: String,
        pub expr: String,
    }

    // fail-rs owns the actions and their counters. Keep the original HTTP
    // expressions for GET, which excludes environment-only registrations.
    #[derive(Default)]
    struct Registry {
        // A disabled name remains known for idempotent HTTP DELETE.
        points: BTreeMap<String, Option<Arc<Point>>>,
        api: BTreeMap<String, String>,
    }

    #[derive(Default)]
    struct Point {
        serial: Mutex<()>,
        // Keep fail-rs selection atomic with replacement, without holding
        // the registry lock or this synchronous lock across async waits.
        released: std::sync::Mutex<CancellationToken>,
    }

    fn selected(_name: &str) -> Option<String> {
        fail::fail_point!(_name, |arg| Some(arg.unwrap_or_default()));
        None
    }

    fn decode(arg: String) -> Value {
        if arg.is_empty() {
            return json!({});
        }
        serde_json::from_str(&arg).unwrap_or(Value::String(arg))
    }

    impl Point {
        async fn eval(&self, name: &str) -> Option<Value> {
            // Serialize callers of this point across async waits. A cancelled
            // caller drops the guard but has already spent its fail-rs action.
            let _guard = self.serial.lock().await;
            let (arg, released) = {
                let released = self.released.lock().unwrap();
                if released.is_cancelled() {
                    return None;
                }
                (selected(name)?, released.clone())
            };
            let label = name.rsplit('/').next().unwrap_or(name);
            if arg == "pause" {
                log::warn!(
                    "inject {label} pause pid={} failpoint={name}",
                    std::process::id()
                );
                released.cancelled().await;
            } else if let Some(nanos) = arg.strip_prefix("sleep:") {
                let nanos = nanos.parse::<i64>().ok()?;
                log::warn!(
                    "inject {label} sleep_ns={nanos} pid={} failpoint={name}",
                    std::process::id()
                );
                if nanos > 0 {
                    tokio::time::sleep(std::time::Duration::from_nanos(nanos as u64)).await;
                }
                log::debug!("completed {label} sleep_ns={nanos} failpoint={name}");
            } else {
                return Some(decode(arg));
            }
            Some(Value::Null)
        }
    }

    impl Registry {
        fn point(&self, name: &str) -> Option<Arc<Point>> {
            self.points.get(name)?.clone()
        }

        fn parse(environment: &str) -> Result<Self> {
            let mut registry = Self::default();
            if !environment.is_empty() {
                for binding in environment.split(';') {
                    let (name, expr) = binding
                        .split_once('=')
                        .context("bad TICDC_RS_FAILPOINTS binding")?;
                    ensure!(!expr.contains('='), "bad TICDC_RS_FAILPOINTS binding");
                    registry.configure(name, expr)?;
                }
            }
            Ok(registry)
        }

        fn configure(&mut self, name: &str, expr: &str) -> Result<()> {
            let actions = actions(expr).with_context(|| format!("failpoint {name}"))?;
            let old = self.point(name);
            let released = old.as_ref().map(|point| point.released.lock().unwrap());
            fail::cfg(name, &actions)
                .map_err(|error| anyhow::anyhow!("failpoint {name}: {error}"))?;
            if let Some(released) = released {
                released.cancel();
            }
            self.points.insert(name.to_owned(), Some(Arc::default()));
            Ok(())
        }

        fn enable(&mut self, name: &str, expr: &str) -> Result<()> {
            self.configure(name, expr)?;
            self.api.insert(name.to_owned(), expr.to_owned());
            Ok(())
        }

        fn disable(&mut self, name: &str) -> Result<()> {
            let slot = self
                .points
                .get_mut(name)
                .with_context(|| format!("error on {name}: failpoint: failpoint does not exist"))?;
            if let Some(point) = slot.take() {
                point.released.lock().unwrap().cancel();
                fail::remove(name);
            }
            self.api.remove(name);
            Ok(())
        }

        fn list(&self) -> Vec<Info> {
            self.api
                .iter()
                .map(|(name, expr)| Info {
                    name: name.clone(),
                    expr: expr.clone(),
                })
                .collect()
        }
    }

    impl Drop for Registry {
        fn drop(&mut self) {
            for (name, point) in &self.points {
                if let Some(point) = point {
                    point.released.lock().unwrap().cancel();
                    fail::remove(name);
                }
            }
        }
    }

    // Forward probability/count prefixes and chains to fail-rs. Its native
    // sleep/pause block an OS thread, and off skips the callback. Translate
    // those actions to returns so Tokio can wait and CDC can observe null.
    fn actions(mut input: &str) -> Result<String> {
        let mut actions = String::new();
        loop {
            let start = input
                .find(|c: char| !matches!(c, '0'..='9' | '.' | '%' | '*'))
                .context("missing failpoint action")?;
            actions.push_str(&input[..start]);
            input = &input[start..];
            let action = ["return", "off", "pause", "sleep"]
                .into_iter()
                .find(|action| input.starts_with(action))
                .context("unsupported failpoint action")?;
            input = &input[action.len()..];
            let mut value = json!({});
            if let Some(rest) = input.strip_prefix('(') {
                if let Some(rest) = rest.strip_prefix(')') {
                    input = rest;
                } else if rest.starts_with('"') {
                    let mut stream = serde_json::Deserializer::from_str(rest).into_iter::<String>();
                    value = json!(stream.next().context("missing failpoint string")??);
                    input = rest[stream.byte_offset()..]
                        .strip_prefix(')')
                        .context("unclosed failpoint value")?;
                } else {
                    let (literal, rest) =
                        rest.split_once(')').context("unclosed failpoint value")?;
                    value = match literal {
                        "true" => json!(true),
                        "false" => json!(false),
                        _ => json!(literal
                            .parse::<i64>()
                            .context("unsupported failpoint value")?),
                    };
                    input = rest;
                }
            }
            match action {
                "off" => actions.push_str("return(null)"),
                "pause" => actions.push_str("return(pause)"),
                "sleep" => {
                    let nanos = match value {
                        // Duration multiplication wraps at 64 bits.
                        Value::Number(n) => n.as_i64().map(|n| n.wrapping_mul(1_000_000)),
                        Value::String(s) => crate::config_binding::parse_duration(&s).ok(),
                        _ => None,
                    };
                    match nanos {
                        Some(n) => actions.push_str(&format!("return(sleep:{n})")),
                        None => actions.push_str("off"),
                    }
                }
                _ => {
                    // fail-rs splits on every arrow, including inside strings.
                    let arg = value.to_string().replace("->", r"-\u003e");
                    actions.push_str(&format!("return({arg})"));
                }
            }
            if input.is_empty() {
                return Ok(actions);
            }
            input = input
                .strip_prefix("->")
                .context("expected failpoint chain separator")?;
            actions.push_str("->");
        }
    }

    #[cfg(test)]
    mod tests {
        use super::*;

        #[cfg(feature = "failpoints")]
        use tokio::sync::watch;

        #[cfg(feature = "failpoints")]
        impl Registry {
            async fn eval(&self, name: &str) -> Option<Value> {
                self.point(name)?.eval(name).await
            }
        }

        #[tokio::test]
        async fn inspecting_slow_event_configuration_preserves_counted_actions() {
            let name = format!("slow-configuration-{}", uuid::Uuid::new_v4());
            enable(&name, "2*return(true)").await.unwrap();
            assert_eq!(configured(&name).await, cfg!(feature = "failpoints"));
            assert_eq!(configured(&name).await, cfg!(feature = "failpoints"));
            if cfg!(feature = "failpoints") {
                assert!(active(&name).await);
                assert!(active(&name).await);
            }
            assert!(!active(&name).await);
            disable(&name).await.unwrap();
        }

        #[cfg(feature = "failpoints")]
        #[tokio::test]
        async fn stalled_failpoint_action_does_not_block_lease_renewal_or_listing() {
            use std::time::Duration;

            let name = format!("ticdc-rs/test/paused-stream-{}", uuid::Uuid::new_v4());
            enable(&name, "pause").await.unwrap();
            let mut first = std::pin::pin!(value(&name));
            let mut stalled = std::pin::pin!(value(&name));
            assert!(futures_util::poll!(&mut first).is_pending());
            assert!(futures_util::poll!(&mut stalled).is_pending());

            // Releasing the first call wakes the second. Leave that caller unpolled
            // while the coordinator evaluates its own point and the API lists points.
            disable(&name).await.unwrap();
            assert_eq!(first.await, Some(Value::Null));
            tokio::time::timeout(Duration::from_secs(1), async {
                assert!(!active("ticdc-rs/coordinator/DropCaptureWriteLeaseResponse").await);
                assert!(!list().await.iter().any(|point| point.name == name));
            })
            .await
            .unwrap();
            assert_eq!(stalled.await, None);
        }

        #[cfg(feature = "failpoints")]
        #[tokio::test]
        async fn inactive_failpoint_lookups_cannot_park_a_stream() {
            // A stream can be left unpolled while its sink waits for a write lease.
            // An absent injection point must never enqueue the stream on a global
            // async lock, including when it has used up Tokio's cooperative budget.
            tokio::spawn(async {
                for _ in 0..512 {
                    let lookup = active("ticdc-rs/test/absent-stream-action");
                    tokio::pin!(lookup);
                    assert_eq!(
                        futures_util::poll!(&mut lookup),
                        std::task::Poll::Ready(false)
                    );
                }
            })
            .await
            .unwrap();
        }

        #[cfg(feature = "failpoints")]
        #[tokio::test]
        async fn mysql_hang_is_cancellable_and_counted() {
            use super::super::mysql_delay_with;
            use std::time::Duration;
            use tokio::time::timeout;

            let canonical = "ticdc-rs/sql/MySQLSinkHangLongTime";
            let mut registry = Registry::parse(&format!("{canonical}=0*return(true)")).unwrap();
            let (_sender, stop) = watch::channel(false);
            timeout(
                Duration::from_millis(100),
                mysql_delay_with(canonical, &stop, registry.eval(canonical)),
            )
            .await
            .unwrap()
            .unwrap();
            registry.disable(canonical).unwrap();
            timeout(
                Duration::from_millis(100),
                mysql_delay_with(canonical, &stop, registry.eval(canonical)),
            )
            .await
            .unwrap()
            .unwrap();
            registry.enable(canonical, "off").unwrap();
            assert_eq!(registry.eval(canonical).await, Some(Value::Null));
            // Native off is active/null; the DML callback ignores its value.
            {
                let (sender, stop) = watch::channel(false);
                let pending = mysql_delay_with(canonical, &stop, registry.eval(canonical));
                tokio::pin!(pending);
                assert!(timeout(Duration::from_millis(25), &mut pending)
                    .await
                    .is_err());
                sender.send(true).unwrap();
                assert!(timeout(Duration::from_millis(100), &mut pending)
                    .await
                    .unwrap()
                    .unwrap_err()
                    .is::<crate::worker::Stopped>());
            }

            drop(registry);
            let registry = Registry::parse(&format!("{canonical}=1*return(true)")).unwrap();
            let (_cancelled, stopped) = watch::channel(true);
            assert!(
                mysql_delay_with(canonical, &stopped, registry.eval(canonical))
                    .await
                    .unwrap_err()
                    .is::<crate::worker::Stopped>()
            );
            {
                let (sender, stop) = watch::channel(false);
                let pending = mysql_delay_with(canonical, &stop, registry.eval(canonical));
                tokio::pin!(pending);
                assert!(timeout(Duration::from_millis(25), &mut pending)
                    .await
                    .is_err());
                sender.send(true).unwrap();
                assert!(timeout(Duration::from_millis(100), &mut pending)
                    .await
                    .unwrap()
                    .unwrap_err()
                    .is::<crate::worker::Stopped>());
            }
            timeout(
                Duration::from_millis(100),
                mysql_delay_with(canonical, &stop, registry.eval(canonical)),
            )
            .await
            .unwrap()
            .unwrap();
            drop(registry);
            let registry = Registry::parse(&format!("{canonical}Unknown=return(true)")).unwrap();
            timeout(
                Duration::from_millis(100),
                mysql_delay_with(canonical, &stop, registry.eval(canonical)),
            )
            .await
            .unwrap()
            .unwrap();
        }

        #[cfg(feature = "failpoints")]
        #[tokio::test]
        async fn sleep_evaluation_matches_the_pinned_native_library() {
            let cases: Vec<Value> = serde_json::from_str(include_str!(
                "../../tests/fixtures/failpoint-sleep-native.json"
            ))
            .unwrap();
            assert_eq!(cases.len(), 28);
            for case in cases {
                let term = case["term"].as_str().unwrap();
                let parsed = Registry::parse(&format!("sleep-fixture={term}"));
                assert_eq!(parsed.is_ok(), case["enabled"], "{term}");
                let Ok(registry) = parsed else { continue };
                for expected in case["calls"].as_array().unwrap() {
                    let actual = registry.eval("sleep-fixture").await;
                    assert_eq!(actual.is_some(), expected["active"], "{term}");
                    if let Some(actual) = actual {
                        assert_eq!(actual, expected["value"], "{term}");
                    }
                }
            }
        }

        #[cfg(feature = "failpoints")]
        #[tokio::test]
        async fn sleep_yields_and_cancellation_keeps_the_remaining_count() {
            let mut registry =
                Registry::parse("sleep-cancel=2*sleep(40)->return(9);sleep-cancel-other=return(7)")
                    .unwrap();
            let point = registry.point("sleep-cancel").unwrap();
            let first = tokio::spawn(async move { point.eval("sleep-cancel").await });
            tokio::task::yield_now().await;
            assert!(!first.is_finished());
            assert_eq!(registry.eval("sleep-cancel-other").await, Some(json!(7)));
            first.abort();
            assert!(first.await.unwrap_err().is_cancelled());
            let begin = std::time::Instant::now();
            assert_eq!(registry.eval("sleep-cancel").await, Some(Value::Null));
            assert!(begin.elapsed() >= std::time::Duration::from_millis(40));
            assert_eq!(registry.eval("sleep-cancel").await, Some(json!(9)));
            registry.disable("sleep-cancel").unwrap();
            assert_eq!(registry.eval("sleep-cancel").await, None);
        }

        #[cfg(feature = "failpoints")]
        #[tokio::test]
        async fn api_replacement_and_disable_share_runtime_counts_without_listing_environment_points(
        ) {
            let mut registry = Registry::parse("env=2*return(13)").unwrap();
            assert!(registry.list().is_empty());
            assert_eq!(registry.eval("env").await, Some(json!(13)));
            registry.enable("z", "2*return(7)").unwrap();
            registry.enable("a", "return(false)").unwrap();
            assert_eq!(
                serde_json::to_value(registry.list()).unwrap(),
                json!([
                    {"name":"a","expr":"return(false)"},{"name":"z","expr":"2*return(7)"}
                ])
            );
            assert_eq!(registry.eval("z").await, Some(json!(7)));
            assert!(registry.enable("z", "return(nil)").is_err());
            assert_eq!(registry.eval("z").await, Some(json!(7)));
            assert_eq!(registry.eval("z").await, None);
            registry.enable("z", "1*return(9)").unwrap();
            assert_eq!(registry.eval("z").await, Some(json!(9)));
            assert_eq!(registry.eval("z").await, None);
            registry.disable("z").unwrap();
            registry.disable("z").unwrap();
            assert!(registry.disable("missing").is_err());
            registry.enable("env", "return(42)").unwrap();
            assert_eq!(registry.eval("env").await, Some(json!(42)));
            registry.disable("env").unwrap();
            assert_eq!(registry.eval("env").await, None);
            assert_eq!(registry.list().len(), 1);
        }

        #[cfg(feature = "failpoints")]
        #[tokio::test]
        async fn counted_callbacks_run_for_the_configured_evaluations() {
            let cases: Vec<Value> = serde_json::from_str(include_str!(
                "../../tests/fixtures/failpoint-terms-native.json"
            ))
            .unwrap();
            assert_eq!(cases.len(), 21);
            for case in cases {
                let term = case["term"].as_str().unwrap();
                let registry = Registry::parse(&format!("callback-fixture={term}"));
                assert_eq!(
                    registry.is_ok(),
                    case["enabled"].as_bool().unwrap(),
                    "{term}"
                );
                let Ok(registry) = registry else { continue };
                for expected in case["calls"].as_array().unwrap() {
                    let actual = registry.eval("callback-fixture").await;
                    assert_eq!(
                        actual.is_some(),
                        expected["active"].as_bool().unwrap(),
                        "{term}"
                    );
                    if let Some(value) = actual {
                        assert_eq!(value, expected["value"], "{term}");
                    }
                }
            }
        }

        #[cfg(feature = "failpoints")]
        #[tokio::test]
        async fn names_and_replacements_keep_independent_counts() {
            let registry = Registry::parse(
        "replacement-a=1*return(true);replacement-b=2*return(false);replacement-a=3*return(7)",
    )
    .unwrap();
            assert_eq!(registry.eval("missing").await, None);
            for _ in 0..3 {
                assert_eq!(registry.eval("replacement-a").await, Some(json!(7)));
            }
            assert_eq!(registry.eval("replacement-a").await, None);
            assert_eq!(registry.eval("replacement-b").await, Some(json!(false)));
            assert_eq!(registry.eval("replacement-b").await, Some(json!(false)));
            assert_eq!(registry.eval("replacement-b").await, None);
            assert!(Registry::parse("replacement=return(nil)").is_err());
            assert!(Registry::parse("replacement=1πreturn(true)").is_err());
            assert!(Registry::parse("replacement=panic(1)").is_err());
            assert!(Registry::parse("replacement=1*return(true);").is_err());
        }

        #[cfg(feature = "failpoints")]
        #[tokio::test]
        async fn concurrent_calls_consume_one_shared_count() {
            let registry = Arc::new(Registry::parse("concurrent=7*return(true)").unwrap());
            let tasks = (0..64)
                .map(|_| {
                    let registry = registry.clone();
                    tokio::spawn(async move { registry.eval("concurrent").await.is_some() })
                })
                .collect::<Vec<_>>();
            let mut active = 0;
            for task in tasks {
                active += usize::from(task.await.unwrap());
            }
            assert_eq!(active, 7);
        }

        #[cfg(feature = "failpoints")]
        #[tokio::test]
        async fn pause_results_match_the_pinned_native_library() {
            let cases: Vec<Value> = serde_json::from_str(include_str!(
                "../../tests/fixtures/failpoint-pause-native.json"
            ))
            .unwrap();
            assert_eq!(cases.len(), 16);
            let result =
                |value: Option<Value>| serde_json::json!({"active":value.is_some(),"value":value});
            for case in cases {
                let parsed =
                    Registry::parse(&format!("pause-fixture={}", case["term"].as_str().unwrap()));
                assert_eq!(parsed.is_ok(), case["enabled"], "{case}");
                let Ok(mut registry) = parsed else { continue };
                if let Some(prefix) = case["prefix"].as_array() {
                    for expected in prefix {
                        assert_eq!(
                            result(registry.eval("pause-fixture").await),
                            *expected,
                            "{case}"
                        );
                    }
                }
                let point = registry.point("pause-fixture").unwrap();
                let task = tokio::spawn(async move { point.eval("pause-fixture").await });
                // This test uses one runtime thread: an immediate action runs
                // to completion, while pause yields with the point lock held.
                tokio::task::yield_now().await;
                assert_eq!(!task.is_finished(), case["blocked"], "{case}");
                registry.disable("pause-fixture").unwrap();
                assert_eq!(result(task.await.unwrap()), case["released"], "{case}");
                assert_eq!(
                    result(registry.eval("pause-fixture").await),
                    case["disabled"],
                    "{case}"
                );
            }
        }

        #[cfg(feature = "failpoints")]
        #[tokio::test]
        async fn cancelling_one_pause_preserves_the_point_and_other_waiters() {
            let mut registry =
                Registry::parse("pause-cancel=2*pause->return(9);pause-cancel-other=return(7)")
                    .unwrap();
            let point = registry.point("pause-cancel").unwrap();
            let first = tokio::spawn(async move { point.eval("pause-cancel").await });
            tokio::task::yield_now().await;
            assert!(!first.is_finished());
            assert_eq!(registry.eval("pause-cancel-other").await, Some(json!(7)));
            first.abort();
            assert!(first.await.unwrap_err().is_cancelled());
            let point = registry.point("pause-cancel").unwrap();
            let second = tokio::spawn(async move { point.eval("pause-cancel").await });
            tokio::task::yield_now().await;
            assert!(!second.is_finished());
            registry.disable("pause-cancel").unwrap();
            assert_eq!(second.await.unwrap(), Some(Value::Null));
            assert_eq!(registry.eval("pause-cancel").await, None);
        }

        #[tokio::test]
        async fn runtime_uses_the_fail_rs_registry_and_build_feature() {
            assert_eq!(fail::has_failpoints(), cfg!(feature = "failpoints"));
            let name = "ticdc-rs/test/shared-counter";
            let _guard = fail::FailGuard::new(name, "2*return(17)").unwrap();
            assert_eq!(configured(name).await, fail::has_failpoints());
            if fail::has_failpoints() {
                assert_eq!(value(name).await, Some(json!(17)));
                assert_eq!(selected(name).as_deref(), Some("17"));
            }
            assert_eq!(value(name).await, None);
        }

        #[cfg(feature = "failpoints")]
        #[tokio::test]
        async fn api_and_fail_rs_share_counts_and_handle_quoted_action_separators() {
            let name = "ticdc-rs/test/shared-actions";
            let expr = r#"100%2*return("a->b")->return(false)"#;
            let mut registry = Registry::default();
            registry.enable(name, expr).unwrap();
            assert_eq!(registry.list()[0].expr, expr);
            assert_eq!(registry.eval(name).await, Some(json!("a->b")));
            assert_eq!(selected(name).map(decode), Some(json!("a->b")));
            assert_eq!(registry.eval(name).await, Some(json!(false)));
            registry.disable(name).unwrap();
            assert!(!configured(name).await);
        }

        #[cfg(feature = "failpoints")]
        #[tokio::test]
        async fn replacing_pause_releases_old_waiters_without_spending_the_new_action() {
            let name = "ticdc-rs/test/replace-pause";
            let mut registry = Registry::default();
            registry.enable(name, "pause").unwrap();
            let old = registry.point(name).unwrap();
            let waiting = old.eval(name);
            tokio::pin!(waiting);
            assert!(futures_util::poll!(&mut waiting).is_pending());
            assert!(registry.enable(name, "1.5*return(42)").is_err());
            assert!(futures_util::poll!(&mut waiting).is_pending());
            registry.enable(name, "1*return(42)").unwrap();
            assert_eq!(waiting.await, Some(Value::Null));
            assert_eq!(old.eval(name).await, None);
            assert_eq!(registry.eval(name).await, Some(json!(42)));
            assert_eq!(registry.eval(name).await, None);
        }
    }
}
