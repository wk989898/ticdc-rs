//! Capture-local event-store compression policy from the native server config.
use anyhow::{ensure, Context, Result};
use std::sync::OnceLock;

#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize)]
pub(crate) struct Spec {
    pub compression_threshold: i64,
    pub enable_zstd_compression: bool,
    pub enable_data_sharing: bool,
}

impl Default for Spec {
    fn default() -> Self {
        Self {
            compression_threshold: 16_384,
            enable_zstd_compression: false,
            enable_data_sharing: false,
        }
    }
}

static CONFIG: OnceLock<Spec> = OnceLock::new();

impl Spec {
    pub(crate) fn apply_toml(&mut self, item: &toml_edit::Item) -> Result<()> {
        for (name, value) in item
            .as_table_like()
            .context("debug.event-store must be a table")?
            .iter()
        {
            let path = format!("debug.event-store.{name}");
            match name.to_ascii_lowercase().as_str() {
                "compression-threshold" => {
                    self.compression_threshold = value
                        .as_integer()
                        .with_context(|| format!("{path} must be an integer"))?
                }
                "enable-zstd-compression" => {
                    self.enable_zstd_compression = value
                        .as_bool()
                        .with_context(|| format!("{path} must be a boolean"))?
                }
                "enable-data-sharing" => {
                    self.enable_data_sharing = value
                        .as_bool()
                        .with_context(|| format!("{path} must be a boolean"))?
                }
                _ => {}
            }
        }
        Ok(())
    }

    pub(crate) fn install(self) -> Result<()> {
        if let Err(value) = CONFIG.set(self) {
            ensure!(
                CONFIG.get() == Some(&value),
                "capture event-store configuration is already initialized"
            );
        }
        Ok(())
    }

    pub(super) fn compress(self, row: &super::EventRow) -> bool {
        // Native common.RawKVEntry.GetSize includes the fixed wire header,
        // key and both values. The comparison is strictly greater than.
        let size = 40usize
            .saturating_add(row.key.len())
            .saturating_add(row.value.len())
            .saturating_add(row.old_value.len());
        self.enable_zstd_compression
            && (size as u128 > self.compression_threshold.max(0) as u128
                || self.compression_threshold < 0)
    }
}

pub(crate) fn configured() -> Spec {
    CONFIG.get().copied().unwrap_or_default()
}

#[cfg(test)]
#[path = "event_store_options/tests.rs"]
mod tests;
