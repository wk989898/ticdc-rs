//! Capture-local options for the raw TiKV subscription request queue.
use anyhow::{ensure, Context, Result};
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex, OnceLock, Weak},
};
use tokio::sync::Semaphore;

#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize)]
pub(crate) struct Spec {
    #[serde(skip_serializing_if = "Split::is_default")]
    span_split: Split,
    pending: i64,
    stuck_detection: bool,
    stuck_interval_ns: i64,
    log_regions: bool,
}

impl Default for Spec {
    fn default() -> Self {
        Self {
            span_split: Split::default(),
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

type Bounds = (Vec<u8>, Vec<u8>);

#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize)]
struct Split {
    enabled: bool,
    region_threshold: usize,
    region_count_per_span: usize,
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
    fn is_default(&self) -> bool {
        *self == Self::default()
    }

    fn apply(&mut self, item: &toml_edit::Item) -> Result<()> {
        for (key, value) in item
            .as_table_like()
            .context("debug.puller.span-split must be a table")?
            .iter()
        {
            let path = format!("debug.puller.span-split.{key}");
            let number = |minimum: i64| -> Result<usize> {
                let n = value
                    .as_integer()
                    .with_context(|| format!("{path} must be an integer"))?;
                ensure!(n >= minimum, "{path} must be at least {minimum}");
                Ok(usize::try_from(n)?)
            };
            match key.to_ascii_lowercase().as_str() {
                "enabled" => {
                    self.enabled = value
                        .as_bool()
                        .with_context(|| format!("{path} must be a boolean"))?
                }
                "region-threshold" => self.region_threshold = number(200_000)?,
                "region-count-per-span" => self.region_count_per_span = number(100_000)?,
                _ => {}
            }
        }
        Ok(())
    }

    // Fix boundaries at subscription creation. The physical Region subscriptions
    // already advance independently. The parent still uses Pipeline::frontier.
    fn plan(&self, spans: &[Bounds], regions: &[super::Subscription]) -> Option<Vec<Bounds>> {
        let limit = self.region_threshold.max(self.region_count_per_span);
        if !self.enabled || regions.len() <= limit {
            return None;
        }
        let mut sorted = regions.iter().collect::<Vec<_>>();
        sorted.sort_unstable_by(|a, b| a.start.cmp(&b.start));
        let mut parts = Vec::new();
        for (start, end) in spans {
            let first = sorted.partition_point(|r| &r.end <= start);
            let last = sorted.partition_point(|r| &r.start < end);
            let mut left = start;
            if last.saturating_sub(first) > limit {
                for chunk in sorted[first..last]
                    .chunks(self.region_count_per_span)
                    .skip(1)
                {
                    let right = &chunk[0].start;
                    parts.push((left.clone(), right.clone()));
                    left = right;
                }
            }
            parts.push((left.clone(), end.clone()));
        }
        (parts.len() > spans.len()).then_some(parts)
    }
}

pub(super) fn split(spans: &[Bounds], regions: &[super::Subscription]) -> Option<Vec<Bounds>> {
    CONFIG
        .get()
        .copied()
        .unwrap_or_default()
        .span_split
        .plan(spans, regions)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn split_keeps_outer_bounds_and_counts_each_parent_separately() {
        let mut regions = (0..7)
            .rev()
            .map(|i| super::super::Subscription {
                region: Default::default(),
                address: String::new(),
                start: vec![i],
                end: vec![i + 1],
            })
            .collect::<Vec<_>>();
        let mut split = Split {
            enabled: true,
            region_threshold: 3,
            region_count_per_span: 2,
        };
        let spans = [(vec![0], vec![5]), (vec![5], vec![7])];
        let parts = split.plan(&spans, &regions).unwrap();
        assert_eq!(
            parts,
            [
                (vec![0], vec![2]),
                (vec![2], vec![4]),
                (vec![4], vec![5]),
                (vec![5], vec![7])
            ]
        );
        regions.truncate(3);
        assert!(split.plan(&spans, &regions).is_none());
        split.enabled = false;
        assert!(split.plan(&spans, &regions).is_none());
    }

    #[test]
    fn split_validates_native_minimums() {
        for (input, valid) in [
            ("enabled=false", true),
            ("region-threshold=200000", true),
            ("region-count-per-span=100000", true),
            ("region-threshold=199999", false),
            ("region-count-per-span=99999", false),
            ("enabled=1", false),
        ] {
            let doc = format!("[puller.span-split]\n{input}")
                .parse::<toml_edit::DocumentMut>()
                .unwrap();
            assert_eq!(Spec::default().apply_toml(&doc["puller"]).is_ok(), valid);
        }
    }
}
