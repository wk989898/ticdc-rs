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
    Ok(match crate::filter::simple_lowercase(value).as_ref() {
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
mod tests {
    use super::*;

    #[test]
    fn dynamic_level_uses_native_zap_spellings_without_changing_cli_aliases() {
        for (text, expected) in [
            ("", LevelFilter::Info),
            ("dEbUg", LevelFilter::Debug),
            ("INFO", LevelFilter::Info),
            ("Warn", LevelFilter::Warn),
            ("error", LevelFilter::Error),
            ("DPANIC", LevelFilter::Off),
            ("panic", LevelFilter::Off),
            ("fatal", LevelFilter::Off),
        ] {
            assert_eq!(api_level(text).unwrap(), expected);
        }
        for text in ["warning", "WARNING", "trace", "off", " debug "] {
            assert!(api_level(text).is_err());
        }
        assert_eq!(level("warning").unwrap(), LevelFilter::Warn);
    }

    #[test]
    fn debug_logging_keeps_application_diagnostics_and_transport_operational_records() {
        let logger = Logger::open(None, LevelFilter::Debug).unwrap();
        let enabled = |target, level| {
            logger.enabled(&Metadata::builder().target(target).level(level).build())
        };
        for target in [
            "h2::codec",
            "hyper",
            "hyper_util::client",
            "tower::buffer",
            "reqwest::connect",
        ] {
            assert!(!enabled(target, log::Level::Debug));
            for level in [log::Level::Info, log::Level::Warn, log::Level::Error] {
                assert!(enabled(target, level));
            }
        }
        for target in [
            "ticdc_rs::source",
            "ticdc_rs::redo::capture",
            "sqlx::query",
            "h2_application",
        ] {
            assert!(enabled(target, log::Level::Debug));
        }
        assert!(!enabled("ticdc_rs::source", log::Level::Trace));
    }

    #[test]
    fn quiet_sql_debug_keeps_application_logs_and_slow_queries() {
        let mut logger = Logger::open(None, LevelFilter::Debug).unwrap();
        logger.quiet_sql_debug = true;
        let enabled = |target, level| {
            logger.enabled(&Metadata::builder().target(target).level(level).build())
        };
        for target in ["sqlx::query", "sqlparser::parser", "sqlparser::dialect"] {
            assert!(!enabled(target, log::Level::Debug));
            assert!(enabled(target, log::Level::Warn));
            assert!(enabled(target, log::Level::Error));
        }
        assert!(enabled("ticdc_rs::sql_transport", log::Level::Debug));
        assert!(enabled("ticdc_rs::dispatcher", log::Level::Debug));
    }

    #[test]
    fn file_logs_filter_append_and_keep_concurrent_records_intact() {
        let dir = std::env::temp_dir().join(format!("ticdc-log-{}", uuid::Uuid::new_v4()));
        let path = dir.join("nested/cdc.log");
        let logger = Logger::open(Some(&path), LevelFilter::Warn).unwrap();
        logger.log(
            &Record::builder()
                .level(log::Level::Info)
                .args(format_args!("hidden"))
                .build(),
        );
        std::thread::scope(|scope| {
            for worker in 0..8 {
                let logger = &logger;
                scope.spawn(move || {
                    for row in 0..20 {
                        logger.log(
                            &Record::builder()
                                .level(log::Level::Warn)
                                .args(format_args!("worker={worker} row={row}"))
                                .build(),
                        );
                    }
                });
            }
        });
        logger.flush();
        drop(logger);
        let logger = Logger::open(Some(&path), LevelFilter::Error).unwrap();
        logger.log(
            &Record::builder()
                .level(log::Level::Error)
                .target("ticdc_rs::server")
                .args(format_args!("reopened"))
                .build(),
        );
        logger.flush();
        let data = fs::read_to_string(&path).unwrap();
        let lines = data.lines().collect::<Vec<_>>();
        assert_eq!(lines.len(), 161);
        assert!(!data.contains("hidden"));
        for worker in 0..8 {
            for row in 0..20 {
                assert_eq!(
                    lines
                        .iter()
                        .filter(|line| line.ends_with(&format!("worker={worker} row={row}")))
                        .count(),
                    1
                );
            }
        }
        let last = lines.last().unwrap();
        let timestamp = last
            .strip_suffix(" ERROR ticdc_rs::server: reopened")
            .unwrap();
        assert!(chrono::DateTime::parse_from_rfc3339(timestamp).is_ok());
        assert!(Logger::open(Some(&dir), LevelFilter::Info).is_err());
        drop(logger);
        fs::remove_dir_all(dir).unwrap();
    }
}

#[cfg(test)]
mod large_budget_test {
    use super::*;
    use sqlx::{sqlite::SqliteConnectOptions, ConnectOptions, Connection};
    use std::time::Duration;

    fn exercise(case: &str, name: &str) {
        if std::env::var("TICDC_SQL_LOG_BUDGET_CHILD").ok().as_deref() != Some(case) {
            let dir = std::env::temp_dir().join(format!("sql-log-budget-{}", uuid::Uuid::new_v4()));
            fs::create_dir(&dir).unwrap();
            let output = std::process::Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    &format!("logging::large_budget_test::{name}"),
                    "--nocapture",
                    "--test-threads=1",
                ])
                .env("TICDC_SQL_LOG_BUDGET_CHILD", case)
                .env("TICDC_SQL_LOG_BUDGET_FILE", dir.join("query.log"))
                .output()
                .unwrap();
            print!("{}", String::from_utf8_lossy(&output.stdout));
            assert!(
                output.status.success(),
                "SQL_LOG_CHILD {case}: {}\n{}",
                output.status,
                String::from_utf8_lossy(&output.stderr)
            );
            return;
        }
        let path = std::env::var("TICDC_SQL_LOG_BUDGET_FILE").unwrap();
        init(Some(Path::new(&path)), LevelFilter::Debug).unwrap();
        let slow = case == "slow";
        let payload = if case == "utf8" {
            "界🙂".repeat(100_000)
        } else {
            "a".repeat(256 << 10)
        } + "SQL_LITERAL_END_MUST_NOT_BE_LOGGED";
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let query_bytes = runtime.block_on(async {
            let options = SqliteConnectOptions::new()
                .in_memory(true)
                .log_statements(LevelFilter::Debug)
                .log_slow_statements(
                    LevelFilter::Warn,
                    if slow {
                        Duration::ZERO
                    } else {
                        Duration::from_secs(60)
                    },
                );
            let mut down = sqlx::SqliteConnection::connect_with(&options)
                .await
                .unwrap();
            let bytes;
            if case == "utf8" {
                let query = format!("SELECT '{payload}' AS value");
                bytes = query.len();
                let actual: String = sqlx::query_scalar(&query)
                    .fetch_one(&mut down)
                    .await
                    .unwrap();
                assert_eq!(actual, payload);
            } else {
                sqlx::query("CREATE TABLE items(id INTEGER PRIMARY KEY,v BLOB)")
                    .execute(&mut down)
                    .await
                    .unwrap();
                let query = format!(
                    "INSERT INTO items (id,v) VALUES (1,{})",
                    crate::codec::hex_literal(payload.as_bytes())
                );
                bytes = query.len();
                sqlx::query(&query).execute(&mut down).await.unwrap();
                let actual: Vec<u8> = sqlx::query_scalar("SELECT v FROM items WHERE id=1")
                    .fetch_one(&mut down)
                    .await
                    .unwrap();
                assert_eq!(actual, payload.as_bytes());
            }
            down.close().await.unwrap();
            bytes
        });
        log::logger().flush();
        let text = fs::read_to_string(&path).unwrap();
        println!(
            "SQL_LOG_BUDGET {}",
            serde_json::json!({"case":case,"query_bytes":query_bytes,"log_bytes":text.len(),"payload_bytes":payload.len(),"driver_values_unchanged":true})
        );
        assert!(
            text.len() <= 16 << 10,
            "unbounded SQL log: {} bytes",
            text.len()
        );
        assert!(!text.contains("SQL_LITERAL_END_MUST_NOT_BE_LOGGED"));
        assert!(text.contains(&format!("statement_bytes={query_bytes}")));
        assert!(text.contains("statement_truncated=true"));
        assert!(text.contains("rows_affected=") && text.contains("elapsed_secs="));
        assert!(text.contains(if slow {
            " WARN sqlx::query:"
        } else {
            " DEBUG sqlx::query:"
        }));
        if slow {
            assert!(text.contains("slow_threshold=0ns"));
        }
    }
    #[test]
    fn normal_sql_logs_bound_literal_previews_without_changing_driver_values() {
        exercise(
            "normal",
            "normal_sql_logs_bound_literal_previews_without_changing_driver_values",
        );
    }
    #[test]
    fn slow_sql_logs_keep_latency_diagnostics_without_copying_full_literals() {
        exercise(
            "slow",
            "slow_sql_logs_keep_latency_diagnostics_without_copying_full_literals",
        );
    }
    #[test]
    fn multibyte_sql_summaries_are_bounded_on_character_boundaries() {
        exercise(
            "utf8",
            "multibyte_sql_summaries_are_bounded_on_character_boundaries",
        );
    }
}
