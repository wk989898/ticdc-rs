//! Declared debug options with no production consumers in the pinned server.
//! Retain their typed values and native validation rules.
use anyhow::{ensure, Context, Result};

#[derive(Debug, serde::Serialize)]
#[serde(rename_all = "kebab-case")]
pub(super) struct Db {
    count: i64,
    max_open_files: i64,
    block_size: i64,
    writer_buffer_size: i64,
    compression: String,
    write_l0_pause_trigger: i64,
    compaction_l0_trigger: i64,
}

impl Default for Db {
    fn default() -> Self {
        Self {
            count: 8,
            max_open_files: 10_000,
            block_size: 65_536,
            writer_buffer_size: 8_388_608,
            compression: "snappy".into(),
            write_l0_pause_trigger: i32::MAX.into(),
            compaction_l0_trigger: 16,
        }
    }
}

fn integer(value: &toml_edit::Item, path: &str) -> Result<i64> {
    value
        .as_integer()
        .with_context(|| format!("{path} must be an integer"))
}

fn duration(value: &toml_edit::Item, path: &str) -> Result<i64> {
    let text = if let Some(text) = value.as_str() {
        text.to_owned()
    } else {
        integer(value, path)?.to_string()
    };
    crate::config_binding::parse_duration(&text)
        .map_err(anyhow::Error::msg)
        .with_context(|| path.to_owned())
}

impl Db {
    pub(super) fn apply_toml(&mut self, item: &toml_edit::Item) -> Result<()> {
        for (key, value) in item
            .as_table_like()
            .context("debug.db must be a table")?
            .iter()
        {
            let path = format!("debug.db.{key}");
            let slot = match key.to_ascii_lowercase().as_str() {
                "count" => &mut self.count,
                "max-open-files" => &mut self.max_open_files,
                "block-size" => &mut self.block_size,
                "writer-buffer-size" => &mut self.writer_buffer_size,
                "write-l0-pause-trigger" => &mut self.write_l0_pause_trigger,
                "compaction-l0-trigger" => &mut self.compaction_l0_trigger,
                "compression" => {
                    self.compression = value
                        .as_str()
                        .with_context(|| format!("{path} must be a string"))?
                        .into();
                    continue;
                }
                // StrictDecodeFile exempts unknown lower-case debug keys.
                _ => continue,
            };
            *slot = integer(value, &path)?;
        }
        Ok(())
    }

    pub(super) fn validate(&self) -> Result<()> {
        ensure!(matches!(self.compression.as_str(), "none" | "snappy"),
            "[CDC:ErrIllegalSorterParameter]illegal parameter for sorter: sorter.leveldb.compression must be \"none\" or \"snappy\"");
        Ok(())
    }
}

#[derive(Debug, serde::Serialize)]
#[serde(rename_all = "kebab-case")]
pub(super) struct Messages {
    client_max_batch_interval: i64,
    client_max_batch_size: i64,
    client_max_batch_count: i64,
    client_retry_rate_limit: f64,
    server_max_pending_message_count: i64,
    server_ack_interval: i64,
    server_worker_pool_size: i64,
    max_recv_msg_size: i64,
    keep_alive_time: i64,
    keep_alive_timeout: i64,
}

impl Default for Messages {
    fn default() -> Self {
        Self {
            client_max_batch_interval: 10_000_000,
            client_max_batch_size: 64 * 1024 * 1024,
            client_max_batch_count: 1024,
            client_retry_rate_limit: 1.0,
            server_max_pending_message_count: 102_400,
            server_ack_interval: 100_000_000,
            server_worker_pool_size: 8,
            max_recv_msg_size: 256 * 1024 * 1024,
            keep_alive_time: 30_000_000_000,
            keep_alive_timeout: 10_000_000_000,
        }
    }
}

impl Messages {
    pub(super) fn apply_toml(&mut self, item: &toml_edit::Item) -> Result<()> {
        for (key, value) in item
            .as_table_like()
            .context("debug.messages must be a table")?
            .iter()
        {
            let path = format!("debug.messages.{key}");
            let (slot, is_duration) = match key.to_ascii_lowercase().as_str() {
                "client-max-batch-interval" => (&mut self.client_max_batch_interval, true),
                "client-max-batch-size" => (&mut self.client_max_batch_size, false),
                "client-max-batch-count" => (&mut self.client_max_batch_count, false),
                "server-max-pending-message-count" => {
                    (&mut self.server_max_pending_message_count, false)
                }
                "server-ack-interval" => (&mut self.server_ack_interval, true),
                "server-worker-pool-size" => (&mut self.server_worker_pool_size, false),
                "max-recv-msg-size" => (&mut self.max_recv_msg_size, false),
                "keep-alive-time" => (&mut self.keep_alive_time, true),
                "keep-alive-timeout" => (&mut self.keep_alive_timeout, true),
                "client-retry-rate-limit" => {
                    self.client_retry_rate_limit = if let Some(number) = value.as_float() {
                        number
                    } else {
                        let number = integer(value, &path)?;
                        // BurntSushi TOML only coerces integers in its safe
                        // float64 interval, even for exactly representable 2^53.
                        ensure!(
                            (-9_007_199_254_740_991..=9_007_199_254_740_991).contains(&number),
                            "{path} integer is out of the safe float64 range"
                        );
                        number as f64
                    };
                    continue;
                }
                _ => continue,
            };
            *slot = if is_duration {
                duration(value, &path)?
            } else {
                integer(value, &path)?
            };
        }
        Ok(())
    }

    pub(super) fn validate_and_adjust(&mut self) -> Result<()> {
        // Preserve the pinned native errors, including its extra-format-arg
        // suffix (ErrInvalidServerOption's template has no format directive).
        let defaults = Self::default();
        if self.client_max_batch_interval == 0 {
            self.client_max_batch_interval = defaults.client_max_batch_interval;
        }
        ensure!(
            self.client_max_batch_interval <= 10_000_000_000,
            "[CDC:ErrInvalidServerOption]invalid server option%!(EXTRA string=client-max-batch-interval is larger than 10s)"
        );
        if self.client_max_batch_size <= 0 {
            self.client_max_batch_size = defaults.client_max_batch_size;
        }
        if self.client_max_batch_count <= 0 {
            self.client_max_batch_count = defaults.client_max_batch_count;
        }
        if self.client_retry_rate_limit <= 0.0 {
            self.client_retry_rate_limit = defaults.client_retry_rate_limit;
        }
        if self.server_max_pending_message_count <= 0 {
            self.server_max_pending_message_count = defaults.server_max_pending_message_count;
        }
        if self.server_ack_interval == 0 {
            self.server_ack_interval = defaults.server_ack_interval;
        }
        if self.keep_alive_time == 0 {
            self.keep_alive_time = defaults.keep_alive_time;
        }
        if self.keep_alive_timeout == 0 {
            self.keep_alive_timeout = defaults.keep_alive_timeout;
        }
        ensure!(
            self.server_ack_interval <= 10_000_000_000,
            "[CDC:ErrInvalidServerOption]invalid server option%!(EXTRA string=server-ack-interval is larger than 10s)"
        );
        if self.server_worker_pool_size <= 0 {
            self.server_worker_pool_size = defaults.server_worker_pool_size;
        }
        ensure!(
            self.server_worker_pool_size <= 32,
            "[CDC:ErrInvalidServerOption]invalid server option%!(EXTRA string=server-worker-pool-size is larger than 32)"
        );
        if self.max_recv_msg_size == 0 {
            self.max_recv_msg_size = defaults.max_recv_msg_size;
        }
        ensure!(
            self.max_recv_msg_size >= 0,
            "[CDC:ErrInvalidServerOption]invalid server option%!(EXTRA string=max-recv-msg-size must be larger than 0)"
        );
        Ok(())
    }

}

#[cfg(test)]
impl Messages {
    pub(super) fn normalized(&self) -> serde_json::Value {
        let mut value = serde_json::to_value(self).unwrap();
        let retry = self.client_retry_rate_limit;
        if !retry.is_finite() {
            value["client-retry-rate-limit"] = if retry.is_nan() {
                "NaN"
            } else if retry > 0.0 {
                "+Inf"
            } else {
                "-Inf"
            }
            .into();
        }
        value
    }
}
