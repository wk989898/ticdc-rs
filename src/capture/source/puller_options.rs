//! Capture-local options for the raw TiKV subscription request queue.
use anyhow::{ensure, Context, Result};
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex, OnceLock, Weak},
};
use tokio::sync::Semaphore;

#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize)]
pub(crate) struct Spec {
    pending: i64,
    stuck_detection: bool,
    stuck_interval_ns: i64,
    log_regions: bool,
}

impl Default for Spec {
    fn default() -> Self {
        Self {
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
                // Native StrictDecodeFile exempts unknown debug keys. The
                // reference currently only consumes the pending-queue field;
                // the other declared fields are retained and type checked.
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
