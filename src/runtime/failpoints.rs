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
                        // Go time.Duration's integer multiplication wraps.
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
        include!("failpoints/enabled/tests.rs");
    }
}
