//! Lease transport and heartbeat work must progress while data workers are busy.
use anyhow::{anyhow, Result};
use std::sync::OnceLock;
use tokio::runtime::{Builder, Handle, Runtime};

pub(super) fn handle() -> Result<&'static Handle> {
    static IO: OnceLock<Result<Runtime, String>> = OnceLock::new();
    IO.get_or_init(|| {
        Builder::new_multi_thread()
            .worker_threads(1)
            .max_blocking_threads(2)
            .thread_name("ticdc-lease-io")
            .enable_all()
            .build()
            .map_err(|error| error.to_string())
    })
    .as_ref()
    .map(Runtime::handle)
    .map_err(|error| anyhow!("cannot start lease I/O runtime: {error}"))
}

#[cfg(test)]
#[path = "lease_io/tests.rs"]
mod tests;
