//! Capture-local options for the raw TiKV subscription request queue.
use crate::compat::collections::BTreeMap;
use anyhow::{ensure, Context, Result};
use std::sync::{Arc, Mutex, OnceLock, Weak};
use tokio::sync::Semaphore;

#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize)]
pub(crate) struct Spec {
    #[serde(skip_serializing_if = "Split::is_default")]
    span_split: Split,
    // Bound under [kv-client], outside the debug.puller wire format.
    #[serde(skip)]
    pub(crate) advance_interval_ms: u64,
    pending: i64,
    stuck_detection: bool,
    stuck_interval_ns: i64,
    log_regions: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize)]
pub(super) struct Split {
    pub enabled: bool,
    pub region_threshold: usize,
    pub region_count_per_span: usize,
}

impl Default for Split {
    fn default() -> Self {
        Self {
            enabled: true,
            region_threshold: 500_000,
            region_count_per_span: 100_000,
        }
    }
}

impl Split {
    pub(super) fn may_split(self, regions: usize) -> bool {
        self.enabled && regions > self.region_threshold.max(self.region_count_per_span)
    }

    fn is_default(&self) -> bool {
        *self == Self::default()
    }

    fn apply(&mut self, item: &toml_edit::Item) -> Result<()> {
        let table = item
            .as_table_like()
            .context("debug.puller.span-split must be a table")?;
        for (key, value) in table.iter() {
            let path = format!("debug.puller.span-split.{key}");
            let count = |min| -> Result<usize> {
                let n = value
                    .as_integer()
                    .with_context(|| format!("{path} must be an integer"))?;
                ensure!(n >= min, "{path} must be at least {min}");
                Ok(usize::try_from(n)?)
            };
            match key.to_ascii_lowercase().as_str() {
                "enabled" => {
                    self.enabled = value
                        .as_bool()
                        .with_context(|| format!("{path} must be a boolean"))?
                }
                "region-threshold" => self.region_threshold = count(200_000)?,
                "region-count-per-span" => self.region_count_per_span = count(100_000)?,
                _ => {}
            }
        }
        Ok(())
    }
}

pub(super) async fn split() -> Split {
    let mut spec = CONFIG.get().copied().unwrap_or_default().span_split;
    if crate::failpoints::active("ticdc-rs/logpuller/scaleDownSpanSplitRegionCounts").await {
        spec.region_threshold /= 50_000;
        spec.region_count_per_span /= 50_000;
    }
    spec
}

impl Default for Spec {
    fn default() -> Self {
        Self {
            span_split: Split::default(),
            advance_interval_ms: 100,
            pending: 32,
            stuck_detection: false,
            stuck_interval_ns: 300_000_000_000,
            log_regions: false,
        }
    }
}

static CONFIG: OnceLock<Spec> = OnceLock::new();
static STORES: OnceLock<Mutex<BTreeMap<String, Weak<Semaphore>>>> = OnceLock::new();

impl Spec {
    pub(crate) fn apply_toml(&mut self, item: &toml_edit::Item) -> Result<()> {
        let table = item
            .as_table_like()
            .context("debug.puller must be a table")?;
        for (key, value) in table.iter() {
            let path = format!("debug.puller.{key}");
            match key.to_ascii_lowercase().as_str() {
                "span-split" => self.span_split.apply(value)?,
                "pending-region-request-queue-size" => {
                    self.pending = value
                        .as_integer()
                        .with_context(|| format!("{path} must be an integer"))?;
                }
                "enable-resolved-ts-stuck-detection" => {
                    self.stuck_detection = value
                        .as_bool()
                        .with_context(|| format!("{path} must be a boolean"))?;
                }
                "log-region-details" => {
                    self.log_regions = value
                        .as_bool()
                        .with_context(|| format!("{path} must be a boolean"))?;
                }
                "resolved-ts-stuck-interval" => {
                    let text = if let Some(text) = value.as_str() {
                        text.to_owned()
                    } else {
                        value
                            .as_integer()
                            .with_context(|| format!("{path} must be a duration"))?
                            .to_string()
                    };
                    self.stuck_interval_ns = crate::config_binding::parse_duration(&text)
                        .map_err(anyhow::Error::msg)
                        .with_context(|| path.clone())?;
                }
                // Native StrictDecodeFile exempts unknown debug keys.
                _ => {}
            }
        }
        Ok(())
    }

    pub(crate) fn install(self) -> Result<()> {
        self.capacity()?;
        if let Err(value) = CONFIG.set(self) {
            ensure!(
                CONFIG.get() == Some(&value),
                "capture puller configuration is already initialized"
            );
        }
        Ok(())
    }

    fn capacity(self) -> Result<usize> {
        // The store budget is shared by all source streams in this capture.
        // Like the native per-worker queue, nonpositive sizes become one.
        let capacity = usize::try_from(self.pending.max(1))?;
        ensure!(
            capacity <= tokio::sync::Semaphore::MAX_PERMITS,
            "debug.puller.pending-region-request-queue-size exceeds request channel capacity"
        );
        Ok(capacity)
    }
}

pub(super) fn advance_interval() -> std::time::Duration {
    std::time::Duration::from_millis(
        CONFIG
            .get()
            .copied()
            .unwrap_or_default()
            .advance_interval_ms,
    )
}

pub(super) fn request_capacity() -> Result<usize> {
    CONFIG.get().copied().unwrap_or_default().capacity()
}

pub(super) fn store_budget(address: &str) -> Result<Arc<Semaphore>> {
    let capacity = request_capacity()?;
    let mut stores = STORES.get_or_init(Default::default).lock().unwrap();
    stores.retain(|_, budget| budget.strong_count() != 0);
    if let Some(budget) = stores.get(address).and_then(Weak::upgrade) {
        return Ok(budget);
    }
    let budget = Arc::new(Semaphore::new(capacity));
    stores.insert(address.to_owned(), Arc::downgrade(&budget));
    Ok(budget)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn span_split_requires_native_minimum_region_counts_and_a_boolean_switch() {
        fn parse(options: &str) -> Result<Split> {
            let doc = format!("[debug.puller.span-split]\n{options}")
                .parse::<toml_edit::DocumentMut>()?;
            let mut spec = Spec::default();
            spec.apply_toml(&doc["debug"]["puller"])?;
            Ok(spec.span_split)
        }
        assert_eq!(parse("").unwrap(), Split::default());
        assert_eq!(
            parse("region-threshold=200000").unwrap().region_threshold,
            200_000
        );
        assert_eq!(
            parse("region-count-per-span=100000")
                .unwrap()
                .region_count_per_span,
            100_000
        );
        assert_eq!(
            parse("enabled=false\nregion-threshold=200000\nregion-count-per-span=100000").unwrap(),
            Split {
                enabled: false,
                region_threshold: 200_000,
                region_count_per_span: 100_000
            }
        );
        for options in [
            "enabled=1",
            "region-threshold=199999",
            "region-count-per-span=99999",
            "region-count-per-span='100000'",
        ] {
            assert!(parse(options).is_err(), "{options}");
        }
    }
}
