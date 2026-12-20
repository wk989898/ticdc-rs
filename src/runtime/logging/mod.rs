//! Process-wide application logging. CLI results continue to use stdout.
use anyhow::{Context, Result};
use log::{LevelFilter, Log, Metadata, Record};
use std::{
    fs::{self, OpenOptions},
    io::{self, Write},
    path::Path,
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc, Mutex,
    },
};

static LEVEL: Mutex<Option<Arc<AtomicUsize>>> = Mutex::new(None);

pub(crate) fn quiet_sql_debug() -> bool {
    static QUIET: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *QUIET.get_or_init(|| std::env::var("TICDC_RS_QUIET_SQL_DEBUG").as_deref() == Ok("1"))
}

pub(crate) fn scenario_diagnostics() -> bool {
    static ENABLED: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *ENABLED.get_or_init(|| std::env::var_os("TICDC_RS_SCENARIO_DIAGNOSTICS").is_some())
}

pub(crate) fn level(value: &str) -> Result<LevelFilter> {
    Ok(match crate::filter::go_lowercase(value).as_ref() {
        "debug" => LevelFilter::Debug,
        "" | "info" => LevelFilter::Info,
        "warn" | "warning" => LevelFilter::Warn,
        "error" => LevelFilter::Error,
        // Native zap levels above Error suppress all ordinary application
        // records. Process failures still exit unsuccessfully.
        "dpanic" | "panic" | "fatal" => LevelFilter::Off,
        _ => anyhow::bail!("unrecognized log level: {value:?}"),
    })
}

struct Logger {
    level: Arc<AtomicUsize>,
    quiet_sql_debug: bool,
    output: Mutex<Box<dyn Write + Send>>,
}
impl Logger {
    fn open(path: Option<&Path>, level: LevelFilter) -> Result<Self> {
        let output: Box<dyn Write + Send> = if let Some(path) = path {
            if let Some(parent) = path.parent().filter(|p| !p.as_os_str().is_empty()) {
                fs::create_dir_all(parent).context("create log directory")?;
            }
            Box::new(
                OpenOptions::new()
                    .create(true)
                    .append(true)
                    .open(path)
                    .context("open log file")?,
            )
        } else {
            Box::new(io::stderr())
        };
        Ok(Self {
            level: Arc::new(AtomicUsize::new(level as usize)),
            quiet_sql_debug: quiet_sql_debug(),
            output: Mutex::new(output),
        })
    }
}
impl Log for Logger {
    fn enabled(&self, metadata: &Metadata<'_>) -> bool {
        if metadata.level() as usize > self.level.load(Ordering::Relaxed) {
            return false;
        }
        // Integration cases rely on application debug logs for DML assertions.
        // Suppress only driver queries and parser traces, keeping slow-query warnings.
        if self.quiet_sql_debug
            && metadata.level() == log::Level::Debug
            && (metadata.target().starts_with("sqlx::query")
                || metadata.target().starts_with("sqlparser::"))
        {
            return false;
        }
        // SQLx sees literal statements, including user values. Application DML
        // logs below separate the schema template from redacted parameters.
        if metadata.target().starts_with("sqlx::query")
            && crate::redaction::current() != crate::redaction::Mode::Off
        {
            return false;
        }
        // The native application's debug level is used by integration tests
        // and operators. Per-frame transport traces synchronously contend on
        // this logger for every CDC/PD/etcd RPC, overwhelming useful records.
        metadata.level() <= log::Level::Info
            || !matches!(
                metadata.target().split("::").next().unwrap_or(""),
                "h2" | "hyper" | "hyper_util" | "tower" | "reqwest"
            )
    }

    fn log(&self, record: &Record<'_>) {
        if !self.enabled(record.metadata()) {
            return;
        }
        let line = format!(
            "{} {:>5} {}: {}\n",
            chrono::DateTime::<chrono::Utc>::from(std::time::SystemTime::now())
                .to_rfc3339_opts(chrono::SecondsFormat::Millis, true),
            record.level(),
            record.target(),
            record.args()
        );
        let result = self
            .output
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .write_all(line.as_bytes());
        if let Err(error) = result {
            // A failed log destination must not recursively call this logger.
            let _ = writeln!(io::stderr(), "log write failed: {error}; {line}");
        } else {
            crate::ticdc_metrics::pipeline::log_written(line.len());
        }
    }

    fn flush(&self) {
        let _ = self
            .output
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .flush();
    }
}

pub(crate) fn init(path: Option<&Path>, level: LevelFilter) -> Result<()> {
    let logger = Logger::open(path, level)?;
    let mut current = LEVEL.lock().unwrap_or_else(|e| e.into_inner());
    let control = logger.level.clone();
    log::set_boxed_logger(Box::new(logger)).context("initialize process logger")?;
    *current = Some(control);
    if let Some(path) = path {
        crate::ticdc_metrics::pipeline::log_file(path);
    }
    log::set_max_level(level);
    Ok(())
}

fn api_level(value: &str) -> Result<LevelFilter> {
    // The CLI accepts the legacy "warning" alias. Native SetLogLevel uses
    // zapcore.Level.UnmarshalText, whose accepted spelling is "warn".
    anyhow::ensure!(
        !value.eq_ignore_ascii_case("warning"),
        "unrecognized log level: {value:?}"
    );
    level(value)
}

pub(crate) fn set_level(value: &str) -> Result<()> {
    let next = api_level(value)?;
    let current = LEVEL.lock().unwrap_or_else(|e| e.into_inner());
    let control = current
        .as_ref()
        .context("process logger is not initialized")?;
    // Serialize the logger's filter and the log facade's fast-path filter so
    // concurrent requests cannot leave different effective levels behind.
    control.store(next as usize, Ordering::Relaxed);
    log::set_max_level(next);
    Ok(())
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod large_budget_test;
