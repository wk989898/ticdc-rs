//! Opt-in test instrumentation for the CDC runtime.
//! Supported actions are `return`, `off`, `pause` and `sleep`, with counts, probabilities and
//! chains. Other actions fail explicitly. The debug API is available in both
//! builds; default builds ignore the environment and never execute injections.

pub(crate) use enabled::{active, configured, disable, enable, init, list, value, Info};

pub(crate) async fn admitted() {
    use std::sync::atomic::{AtomicBool, Ordering};
    static LOGGED: AtomicBool = AtomicBool::new(false);
    if let Some(value) =
        value("ticdc-rs/collector/FailpointAPITestValue").await
    {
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
    use anyhow::{bail, ensure, Context, Result};
    use serde_json::{json, Value};
    use std::{
        collections::BTreeMap,
        sync::{Arc, OnceLock},
    };

    use tokio::sync::{watch, Mutex};

    static REGISTRY: OnceLock<Mutex<Registry>> = OnceLock::new();

    pub(crate) fn init() -> Result<()> {
        let environment = if cfg!(feature = "failpoints") {
            std::env::var("TICDC_RS_FAILPOINTS").unwrap_or_default()
        } else {
            String::new()
        };
        let registry = Registry::parse(&environment)?;
        let _ = REGISTRY.set(Mutex::new(registry));
        Ok(())
    }

    pub(crate) async fn active(name: &str) -> bool {
        value(name).await.is_some()
    }

    /// Inspect registration without consuming a count or probability action.
    pub(crate) async fn configured(name: &str) -> bool {
        if !cfg!(feature = "failpoints") {
            return false;
        }
        match REGISTRY.get() {
            Some(registry) => registry.lock().await.point(name).is_some(),
            None => false,
        }
    }

    pub(crate) async fn value(name: &str) -> Option<Value> {
        if !cfg!(feature = "failpoints") {
            return None;
        }
        let point = {
            let registry = REGISTRY.get()?.lock().await;
            registry.point(name)?
        };
        point.eval(name).await
    }

    fn registry() -> &'static Mutex<Registry> {
        REGISTRY.get_or_init(|| Mutex::new(Registry::default()))
    }
    pub(crate) async fn enable(name: &str, expr: &str) -> Result<()> {
        registry().lock().await.enable(name, expr).await
    }
    pub(crate) async fn disable(name: &str) -> Result<()> {
        registry().lock().await.disable(name).await
    }
    pub(crate) async fn list() -> Vec<Info> {
        registry().lock().await.list()
    }
    #[derive(serde::Serialize)]
    pub(crate) struct Info {
        pub name: String,
        pub expr: String,
    }

    #[derive(Default)]
    struct Registry {
        points: BTreeMap<String, Arc<Point>>,
        api: BTreeMap<String, String>,
    }
    struct Term {
        modifiers: Vec<Modifier>,
        value: Value,
        pause: bool,
        sleep: bool,
    }
    enum Modifier {
        Count(u64),
        Probability(f64),
    }

    struct Point {
        terms: Mutex<Option<Vec<Term>>>,
        released: watch::Sender<bool>,
    }
    impl Point {
        fn new(terms: Vec<Term>) -> Self {
            Self {
                terms: Mutex::new(Some(terms)),
                released: watch::channel(false).0,
            }
        }
        async fn eval(&self, name: &str) -> Option<Value> {
            let mut terms = self.terms.lock().await;
            for term in terms.as_mut()? {
                let allowed = term.modifiers.iter_mut().all(|modifier| match modifier {
                    Modifier::Count(count) if *count > 0 => {
                        *count -= 1;
                        true
                    }
                    Modifier::Count(_) => false,
                    Modifier::Probability(probability) => rand::random::<f64>() <= *probability,
                });
                if allowed {
                    if term.sleep {
                        let nanos = match &term.value {
                            // time.Duration's integer multiplication wraps in Go.
                            Value::Number(n) => n.as_i64()?.wrapping_mul(1_000_000),
                            Value::String(s) => crate::config_binding::parse_duration(s).ok()?,
                            _ => return None,
                        };
                        let label = name.rsplit('/').next().unwrap_or(name);
                        log::warn!(
                            "inject {label} sleep_ns={nanos} pid={} failpoint={name}",
                            std::process::id()
                        );
                        if nanos > 0 {
                            tokio::time::sleep(std::time::Duration::from_nanos(nanos as u64)).await;
                        }
                        log::debug!("completed {label} sleep_ns={nanos} failpoint={name}");
                        return Some(Value::Null);
                    }
                    if term.pause {
                        let label = name.rsplit('/').next().unwrap_or(name);
                        log::warn!(
                            "inject {label} pause pid={} failpoint={name}",
                            std::process::id()
                        );
                        // Keep this point's evaluation lock, as native terms.eval
                        // does. Other points and the debug API remain runnable.
                        let mut released = self.released.subscribe();
                        while !*released.borrow_and_update() {
                            if released.changed().await.is_err() {
                                return None;
                            }
                        }
                    }
                    return Some(term.value.clone());
                }
            }
            None
        }
    }
    impl Registry {
        fn point(&self, name: &str) -> Option<Arc<Point>> {
            self.points.get(name).cloned()
        }

        fn parse(environment: &str) -> Result<Self> {
            let mut registry = Registry::default();
            if !environment.is_empty() {
                for binding in environment.split(';') {
                    let (name, terms) = binding
                        .split_once('=')
                        .context("bad TICDC_RS_FAILPOINTS binding")?;
                    ensure!(!terms.contains('='), "bad TICDC_RS_FAILPOINTS binding");
                    registry.points.insert(
                        name.to_string(),
                        Arc::new(Point::new(
                            parse_terms(terms).with_context(|| format!("failpoint {name}"))?,
                        )),
                    );
                }
            }
            Ok(registry)
        }
        async fn enable(&mut self, name: &str, expr: &str) -> Result<()> {
            let terms = parse_terms(expr)?;
            if let Some(point) = self.points.get(name) {
                let mut current = point.terms.lock().await;
                point.released.send_replace(false);
                *current = Some(terms);
            } else {
                self.points
                    .insert(name.to_owned(), Arc::new(Point::new(terms)));
            }
            self.api.insert(name.to_owned(), expr.to_owned());
            Ok(())
        }
        async fn disable(&mut self, name: &str) -> Result<()> {
            let point = self
                .points
                .get(name)
                .with_context(|| format!("error on {name}: failpoint: failpoint does not exist"))?;
            point.released.send_replace(true);
            *point.terms.lock().await = None;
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
    #[cfg(test)]
    include!("failpoints/failpoints_inline_tests.rs");


    fn parse_terms(mut input: &str) -> Result<Vec<Term>> {
        let mut terms = Vec::new();
        while !input.is_empty() {
            let mut modifiers = Vec::new();
            while input.starts_with(|c: char| c.is_ascii_digit()) {
                let end = input
                    .find(|c: char| !c.is_ascii_digit() && c != '.')
                    .context("failpoint modifier has no action")?;
                let number = &input[..end];
                let suffix = input.as_bytes()[end];
                ensure!(
                    matches!(suffix, b'*' | b'%'),
                    "unsupported failpoint modifier"
                );
                let rest = &input[end + 1..];
                modifiers.push(match suffix {
                    b'*' => {
                        ensure!(
                            number.bytes().all(|b| b.is_ascii_digit()),
                            "invalid failpoint count"
                        );
                        let count: u64 = number.parse()?;
                        ensure!(
                            count <= i64::MAX as u64,
                            "failpoint count exceeds native int"
                        );
                        Modifier::Count(count)
                    }
                    b'%' => {
                        let probability: f64 = number.parse()?;
                        ensure!(probability.is_finite(), "invalid failpoint probability");
                        Modifier::Probability(probability / 100.0)
                    }
                    _ => bail!("unsupported failpoint modifier"),
                });
                input = rest;
            }
            let pause = input.starts_with("pause");
            let sleep = input.starts_with("sleep");
            let off = input.starts_with("off");
            input = if off {
                &input[3..]
            } else if pause || sleep {
                &input[5..]
            } else {
                input
                    .strip_prefix("return")
                    .context("unsupported failpoint action; expected return, off, pause or sleep")?
            };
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
                            .context("unsupported failpoint return value")?),
                    };
                    input = rest;
                }
            }
            terms.push(Term {
                modifiers,
                value: if off || pause { Value::Null } else { value },
                pause,
                sleep,
            });
            if input.is_empty() {
                break;
            }
            input = input
                .strip_prefix("->")
                .context("expected failpoint chain separator")?;
        }
        Ok(terms)
    }

    #[cfg(test)]
    mod tests {
        include!("failpoints/enabled/tests.rs");
    }
}
