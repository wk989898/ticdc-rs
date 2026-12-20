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
        let timestamp = last.strip_suffix(" ERROR ticdc_rs::server: reopened").unwrap();
        assert!(chrono::DateTime::parse_from_rfc3339(timestamp).is_ok());
        assert!(Logger::open(Some(&dir), LevelFilter::Info).is_err());
        drop(logger);
        fs::remove_dir_all(dir).unwrap();
    }
