    #[test]
    fn coordinator_balance_interval_uses_native_duration_validation() {
        let mut options = super::Options::parse(&[]).unwrap().unwrap();
        assert_eq!(
            options.coordinator_check_balance_interval,
            std::time::Duration::from_secs(15)
        );
        options
            .apply_config("[debug.scheduler]\ncheck-balance-interval='1.5s'")
            .unwrap();
        assert_eq!(
            options.coordinator_check_balance_interval,
            std::time::Duration::from_millis(1500)
        );
        for value in ["'1s'", "'0'", "'-2s'", "'invalid'", "'999999999999999h'", "2", "true"] {
            assert!(
                options.apply_config(&format!("[debug.scheduler]\ncheck-balance-interval={value}")).is_err(),
                "{value}"
            );
        }
    }

    #[test]
    fn server_timezone_flags_override_config_without_hiding_type_errors() {
        let path = std::env::temp_dir().join(format!("server-tz-{}.toml", uuid::Uuid::new_v4()));
        let parse = |text: &str, extra: &[&str], config_first: bool| {
            std::fs::write(&path, text).unwrap();
            let config = vec!["--config".to_owned(), path.display().to_string()];
            let flags = extra.iter().map(|s| s.to_string()).collect::<Vec<_>>();
            let args = if config_first {
                [config, flags].concat()
            } else {
                [flags, config].concat()
            };
            super::Options::parse(&args)
        };
        for first in [true, false] {
            assert_eq!(
                parse("tz='Asia/Shanghai'", &["--tz=UTC"], first)
                    .unwrap()
                    .unwrap()
                    .timezone,
                "UTC"
            );
            assert_eq!(
                parse("tz='UTC'", &["--tz", "Asia/Shanghai"], first)
                    .unwrap()
                    .unwrap()
                    .timezone,
                "Asia/Shanghai"
            );
            assert_eq!(
                parse("tz='Invalid/Zone'", &["--tz=UTC"], first)
                    .unwrap()
                    .unwrap()
                    .timezone,
                "UTC"
            );
            assert!(parse("tz=42", &["--tz=UTC"], first).is_err());
            assert!(parse("tz='UTC'", &["--tz=Invalid/Zone"], first).is_err());
        }
        assert!(parse("tz='Invalid/Zone'", &[], true).is_err());
        assert_eq!(
            parse("tz='UTC'", &["--tz=UTC", "--tz=America/New_York"], true)
                .unwrap()
                .unwrap()
                .timezone,
            "America/New_York"
        );
        assert_eq!(
            parse("tz='Asia/Shanghai'", &["--tz="], true)
                .unwrap()
                .unwrap()
                .timezone,
            super::Options::parse(&[]).unwrap().unwrap().timezone
        );
        assert!(super::Options::parse(&["--tz".into()]).is_err());
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn server_cli_overrides_basic_toml_fields() {
        let path = std::env::temp_dir().join(format!("server-flags-{}.toml", uuid::Uuid::new_v4()));
        let config = "addr='127.0.0.1:8400'\nadvertise-addr='config.example:8400'\ndata-dir='config-data'\ncluster-id='config-cluster'\nlog-file='config.log'\nlog-level='debug'\n";
        let parse = |text: &str, extra: &[&str], config_first: bool| {
            std::fs::write(&path, text).unwrap();
            let file = vec!["--config".to_owned(), path.display().to_string()];
            let flags = extra.iter().map(|s| s.to_string()).collect::<Vec<_>>();
            super::Options::parse(&if config_first {
                [file, flags].concat()
            } else {
                [flags, file].concat()
            })
        };
        let configured = parse(config, &[], true).unwrap().unwrap();
        assert_eq!(configured.listen, "127.0.0.1:8400");
        assert_eq!(configured.advertise.as_deref(), Some("config.example:8400"));
        assert_eq!(configured.directory, std::path::Path::new("config-data"));
        assert_eq!(configured.cluster_id, "config-cluster");
        assert_eq!(
            configured.log_file.as_deref(),
            Some(std::path::Path::new("config.log"))
        );
        assert_eq!(configured.log_level, log::LevelFilter::Debug);
        let overrides = [
            "--listen=127.0.0.1:8500",
            "--addr=127.0.0.1:8600",
            "--advertise-addr=flag.example:8600",
            "--data-dir=flag-data",
            "--cluster-id=flag-cluster",
            "--log-file=",
            "--log-level=warn",
        ];
        for first in [true, false] {
            let options = parse(config, &overrides, first).unwrap().unwrap();
            assert_eq!(options.listen, "127.0.0.1:8600");
            assert_eq!(options.advertise.as_deref(), Some("flag.example:8600"));
            assert_eq!(options.directory, std::path::Path::new("flag-data"));
            assert_eq!(options.cluster_id, "flag-cluster");
            assert!(options.log_file.is_none());
            assert_eq!(options.log_level, log::LevelFilter::Warn);
            assert!(parse(
                "addr=''\nadvertise-addr='0.0.0.0:1'\ncluster-id='bad_id'\nlog-level='invalid'",
                &overrides,
                first
            )
            .is_ok());
        }
        assert_eq!(
            parse(
                "",
                &["--addr=127.0.0.1:8600", "--listen=127.0.0.1:8500"],
                true
            )
            .unwrap()
            .unwrap()
            .listen,
            "127.0.0.1:8500"
        );
        for key in [
            "addr",
            "advertise-addr",
            "data-dir",
            "cluster-id",
            "log-file",
            "log-level",
        ] {
            assert!(
                parse(&format!("{key}=42"), &overrides, true).is_err(),
                "{key}"
            );
        }
        assert_eq!(
            parse("data-dir=''", &[], true).unwrap().unwrap().directory,
            super::Options::parse(&[]).unwrap().unwrap().directory
        );
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn gc_ttl_native_default_validation_and_cli_override() {
        assert_eq!(super::Options::parse(&[]).unwrap().unwrap().gc_ttl, 86400);
        let path = std::env::temp_dir().join(format!("gc-ttl-{}.toml", uuid::Uuid::new_v4()));
        let parse = |text: &str, flags: &[&str]| {
            std::fs::write(&path, text).unwrap();
            let mut args = vec!["--config".into(), path.display().to_string()];
            args.extend(flags.iter().map(|s| s.to_string()));
            super::Options::parse(&args)
        };
        assert_eq!(parse("gc-ttl=3600", &[]).unwrap().unwrap().gc_ttl, 3600);
        assert_eq!(parse("gc-ttl=3600", &["--gc-ttl=120"]).unwrap().unwrap().gc_ttl, 120);
        assert_eq!(parse("gc-ttl=3600", &["--gc-ttl", "60"]).unwrap().unwrap().gc_ttl, 60);
        // Native validation rejects zero only, including when it came from a flag.
        assert!(parse("gc-ttl=0", &[]).is_err());
        assert!(parse("gc-ttl=3600", &["--gc-ttl=0"]).is_err());
        assert_eq!(parse("gc-ttl=0", &["--gc-ttl=60"]).unwrap().unwrap().gc_ttl, 60);
        assert_eq!(parse("gc-ttl=-1", &[]).unwrap().unwrap().gc_ttl, -1);
        for value in ["true", "1.5", "'60'"] {
            assert!(parse(&format!("gc-ttl={value}"), &[]).is_err());
        }
        assert!(parse("", &["--gc-ttl=bad"]).is_err());
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn capture_session_ttl_matches_native_configuration_validation() {
        assert_eq!(
            super::Options::parse(&[])
                .unwrap()
                .unwrap()
                .capture_session_ttl,
            10
        );
        let parse = |value: &str| {
            let path =
                std::env::temp_dir().join(format!("capture-ttl-{}.toml", uuid::Uuid::new_v4()));
            std::fs::write(&path, format!("capture-session-ttl = {value}\n")).unwrap();
            let result = super::Options::parse(&["--config".into(), path.display().to_string()]);
            std::fs::remove_file(path).unwrap();
            result
        };
        for (value, expected) in [
            ("20", 20),
            ("5", 5),
            ("120", 120),
            ("4", 10),
            ("0", 10),
            ("-1", 10),
        ] {
            assert_eq!(parse(value).unwrap().unwrap().capture_session_ttl, expected);
        }
        for value in ["'20'", "true", "20.5"] {
            assert!(parse(value).is_err());
        }
    }

    #[test]
    fn pinned_changefeed_read_mode_is_explicit_and_classic_only() {
        let parse = |arg: &str| super::Options::parse(&[arg.to_string()]);
        assert!(parse("--changefeed-read-compatibility=latest").is_err());
        assert!(
            !super::Options::parse(&[])
                .unwrap()
                .unwrap()
                .security
                .legacy_metadata_reads
        );
        let legacy = parse("--changefeed-read-compatibility=legacy");
        if crate::kernel::Kind::compiled().classic() {
            assert!(
                legacy
                    .unwrap()
                    .unwrap()
                    .security
                    .legacy_metadata_reads
            );
        } else {
            assert!(legacy.is_err());
        }
    }

    #[test]
    fn default_balance_batch_matches_native_validation() {
        let mut options = super::Options::parse(&[]).unwrap().unwrap();
        assert_eq!(options.balance_move_batch_size, 1024);
        options
            .apply_config("[scheduler]\nbalance-move-batch-size = 3\n")
            .unwrap();
        assert_eq!(options.balance_move_batch_size, 3);
        for value in ["0", "-1", "'3'", "3.5", "true"] {
            assert!(options
                .apply_config(&format!("[scheduler]\nbalance-move-batch-size = {value}\n"))
                .is_err());
        }
        assert!(options.apply_config("[scheduler]\nunknown = 1\n").is_err());
    }

    #[test]
    fn native_boolean_and_string_redaction_config() {
        let samples: serde_json::Value =
            serde_json::from_str(include_str!("../../../tests/fixtures/log-redaction-native.json"))
                .unwrap();
        for sample in samples["config"].as_array().unwrap() {
            let input = &sample["input"];
            let value = if let Some(text) = input.as_str() {
                serde_json::to_string(text).unwrap()
            } else {
                input.to_string()
            };
            let path =
                std::env::temp_dir().join(format!("redact-config-{}.toml", uuid::Uuid::new_v4()));
            std::fs::write(&path, format!("[security]\nredact-info-log = {value}\n")).unwrap();
            let parsed = super::Options::parse(&["--config".into(), path.display().to_string()]);
            std::fs::remove_file(path).unwrap();
            assert_eq!(
                parsed.is_ok(),
                sample["valid"].as_bool().unwrap(),
                "{sample}"
            );
            if let Ok(Some(options)) = parsed {
                assert_eq!(
                    options.redact.name(),
                    sample["mode"]
                        .as_str()
                        .filter(|s| !s.is_empty())
                        .unwrap_or("OFF")
                );
            }
        }
    }

    use super::*;

    #[test]
    fn tls_flags_override_config_and_validate_pd_scheme() {
        let path = std::env::temp_dir().join(format!("tls-server-{}.toml", uuid::Uuid::new_v4()));
        std::fs::write(&path,"[security]\nca-path='config-ca'\ncert-path='config-cert'\nkey-path='config-key'\ncert-allowed-cn=['fake_cn']\nmtls=true\n").unwrap();
        let parse = |extra: &[&str]| {
            let mut args = vec!["--config".to_owned(), path.to_string_lossy().into_owned()];
            args.extend(extra.iter().map(|s| s.to_string()));
            Options::parse(&args)
        };
        let options = parse(&[
            "--pd=https://127.0.0.1:2379",
            "--ca=flag-ca",
            "--cert=flag-cert",
            "--key=flag-key",
            "--cert-allowed-cn=client, peer ",
        ])
        .unwrap()
        .unwrap();
        assert_eq!(options.tls.ca, "flag-ca");
        assert_eq!(options.tls.cert, "flag-cert");
        assert_eq!(options.tls.key, "flag-key");
        assert_eq!(options.tls.allowed, ["client", " peer "]);
        assert!(options.tls.mtls);
        assert!(parse(&["--pd=http://127.0.0.1:2379"]).is_err());
        assert!(parse(&["--pd=https://127.0.0.1:2379", "--ca="]).is_err());
        let options = parse(&[
            "--pd=http://127.0.0.1:2379",
            "--ca=",
            "--cert=",
            "--key=",
            "--cert-allowed-cn=",
        ])
        .unwrap()
        .unwrap();
        assert!(!options.tls.enabled());
        assert!(options.tls.allowed.is_empty());
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn removed_debug_flags_do_not_change_server_options() {
        let original =
            include_str!("../../../tests/integration_tests/server_config_compatibility/conf/server.toml");
        for text in [
            original,
            "[debug]\nretired = [true, false]\n[debug.retired-group]\nvalue = 42\n",
            "debug = { retired = { value = 'unused' } }\n",
        ] {
            let mut options = Options::parse(&[]).unwrap().unwrap();
            options.apply_config(text).unwrap();
            assert_eq!(
                options.timezone,
                Options::parse(&[]).unwrap().unwrap().timezone
            );
            assert_eq!(options.listen, "127.0.0.1:8300");
            assert_eq!(options.cluster_id, "default");
            assert!(options.pd.is_none());
        }
        let mut options = Options::parse(&[]).unwrap().unwrap();
        options
            .apply_config(&format!("tz = 'Asia/Shanghai'\n{original}"))
            .unwrap();
        assert_eq!(options.timezone, "Asia/Shanghai");
    }

    #[test]
    fn debug_puller_binding_matches_pinned_go_types() {
        let cases: Vec<serde_json::Value> = serde_json::from_str(
            include_str!("../../capture/source/puller_native_cases.json"),
        ).unwrap();
        assert_eq!(cases.len(), 25);
        for case in cases {
            let mut options = Options::parse(&[]).unwrap().unwrap();
            let result = options.apply_config(case["input"].as_str().unwrap());
            assert_eq!(result.is_ok(), case["ok"].as_bool().unwrap(), "{case}: {result:?}");
            if result.is_ok() {
                assert_eq!(serde_json::to_value(options.puller).unwrap(), case["value"], "{case}");
            }
        }
    }

    #[test]
    fn debug_db_and_messages_match_native_defaults_types_and_validation() {
        let cases: Vec<serde_json::Value> = serde_json::from_str(
            include_str!("debug_db_messages_native_cases.json"),
        ).unwrap();
        assert_eq!(cases.len(), 192);
        for case in cases {
            let mut options = Options::parse(&[]).unwrap().unwrap();
            let result = options.apply_config(case["input"].as_str().unwrap());
            assert_eq!(result.is_ok(), case["ok"].as_bool().unwrap(), "{case}: {result:?}");
            if result.is_ok() {
                assert_eq!(serde_json::to_value(&options.debug_db).unwrap(), case["value"]["db"], "{case}");
                let mut actual = options.debug_messages.normalized();
                let mut expected = case["value"]["messages"].clone();
                let actual_rate = actual.as_object_mut().unwrap().remove("client-retry-rate-limit").unwrap();
                let expected_rate = expected.as_object_mut().unwrap().remove("client-retry-rate-limit").unwrap();
                if expected_rate.is_number() {
                    assert_eq!(actual_rate.as_f64(), expected_rate.as_f64(), "{case}");
                } else {
                    assert_eq!(actual_rate, expected_rate, "{case}");
                }
                assert_eq!(actual, expected, "{case}");
            } else if case["error"].as_str().unwrap().starts_with("[CDC:") {
                assert_eq!(result.unwrap_err().to_string(), case["error"].as_str().unwrap(), "{case}");
            }
        }
    }

    #[test]
    fn debug_compatibility_preserves_active_config_and_syntax_guards() {
        let mut options = Options::parse(&[]).unwrap().unwrap();
        options
            .apply_config("[debug.Event-Service]\nlarge-txn-threshold-in-bytes = 4096")
            .unwrap();
        assert_eq!(options.large_txn_threshold, 4096);
        for text in [
            "[debug.event-service]\nlarge-txn-threshold-in-bytes = 0",
            "[debug.event-service]\nlarge-txn-threshold-in-bytes = 'invalid'",
            "[debug.event-service]\nunsupported = true",
            "debug = true",
            "debug = []",
            "[unrecognized]\nretired = true",
            "enable-db-sorter = true",
            "[debug\nretired = true",
            "tz = 42\n[debug]\nretired = true",
            "tz = 'Invalid/Zone'\n[debug]\nretired = true",
        ] {
            let mut options = Options::parse(&[]).unwrap().unwrap();
            assert!(options.apply_config(text).is_err(), "{text}");
        }
    }

    #[test]
    fn debug_event_store_binding_matches_native_types_with_node_sharing_default() {
        let cases: Vec<serde_json::Value> = serde_json::from_str(include_str!("../../capture/sorter/event_store_native_cases.json")).unwrap();
        for case in cases {
            let mut options = Options::parse(&[]).unwrap().unwrap();
            let result = options.apply_config(case["input"].as_str().unwrap());
            assert_eq!(result.is_ok(), case["ok"].as_bool().unwrap(), "{case}");
            if result.is_ok() {
                // A capture reuses compatible subscriptions by default. An
                // explicit true/false still follows the native TOML binding.
                let mut expected = case["value"].clone();
                if !case["input"].as_str().unwrap().to_ascii_lowercase().contains("enable-data-sharing") {
                    expected["enable_data_sharing"] = serde_json::json!(true);
                }
                assert_eq!(serde_json::to_value(options.event_store).unwrap(), expected, "{case}");
            }
        }
    }

    #[test]
    fn debug_schema_store_binding_matches_native_defaults_and_types() {
        let cases: Vec<serde_json::Value> = serde_json::from_str(include_str!("../../schema/ddl/schema_store_native_cases.json")).unwrap();
        for case in cases {
            let mut options = Options::parse(&[]).unwrap().unwrap();
            let result = options.apply_config(case["input"].as_str().unwrap());
            assert_eq!(result.is_ok(), case["ok"].as_bool().unwrap(), "{case}");
            if result.is_ok() {
                assert_eq!(serde_json::to_value(options.schema_store).unwrap(), case["value"], "{case}");
            }
        }
    }

    #[test]
    fn native_cluster_ids_and_log_levels() {
        let fixture: serde_json::Value =
            serde_json::from_str(include_str!("../../../tests/fixtures/server-options-native.json"))
                .unwrap();
        let cases = fixture["outcomes"].as_array().unwrap();
        assert_eq!(cases.len(), 371);
        for case in cases {
            let value = case["value"].as_str().unwrap();
            let valid = case["valid"].as_bool().unwrap();
            match case["kind"].as_str().unwrap() {
                "cluster" => assert_eq!(cluster_id_valid(value), valid, "{case}"),
                "log" => {
                    let level = crate::logging::level(value);
                    assert_eq!(level.is_ok(), valid, "{case}");
                    if let Ok(level) = level {
                        let native = case["level"].as_str().unwrap();
                        let expected = if matches!(native, "dpanic" | "panic" | "fatal") {
                            "off"
                        } else {
                            native
                        };
                        assert_eq!(level.to_string().to_ascii_lowercase(), expected, "{case}");
                    }
                }
                _ => panic!("unknown fixture case: {case}"),
            }
        }
    }

    #[test]
    fn native_debug_scheduler_balance_batch_keeps_type_and_active_field_guards() {
        for section in ["scheduler", "SCHEDULER"] {
            let mut options = Options::parse(&[]).unwrap().unwrap();
            options
                .apply_config(&format!("[debug.{section}]\n"))
                .unwrap();
            assert_eq!(options.balance_move_batch_size, 1024);
            options
                .apply_config(&format!(
                    "[debug.{section}]\nbalance-move-batch-size = 3\n"
                ))
                .unwrap();
            assert_eq!(options.balance_move_batch_size, 3);
        }
        for value in ["0", "-1", "'3'", "3.5", "true"] {
            let mut options = Options::parse(&[]).unwrap().unwrap();
            assert!(options
                .apply_config(&format!(
                    "[debug.scheduler]\nbalance-move-batch-size = {value}\n"
                ))
                .is_err());
        }
        for text in [
            "debug.scheduler = 3",
            "debug.scheduler = []",
            "[debug.scheduler]\nheartbeat-tick = 2",
        ] {
            let mut options = Options::parse(&[]).unwrap().unwrap();
            assert!(options.apply_config(text).is_err(), "{text}");
        }
    }

    #[test]
    fn max_task_concurrency_validates_native_positive_integer_and_default() {
        assert_eq!(Options::parse(&[]).unwrap().unwrap().coordinator_max_task_concurrency, 10);
        for section in ["scheduler", "debug.scheduler"] {
            let mut options = Options::parse(&[]).unwrap().unwrap();
            options.apply_config(&format!("[{section}]\nmax-task-concurrency = 1")).unwrap();
            assert_eq!(options.coordinator_max_task_concurrency, 1);
            for value in ["0", "-1", "'2'", "2.5", "true"] {
                assert!(options.apply_config(&format!("[{section}]\nmax-task-concurrency = {value}")).is_err());
            }
        }
    }

    #[test]
    fn sorter_layout_cannot_be_overridden_at_runtime() {
        for flag in ["--sorter-txn", "--sorter-txn=false"] {
            assert!(super::Options::parse(&[flag.into()]).is_err());
        }
        let mut options = super::Options::parse(&[]).unwrap().unwrap();
        assert!(options.apply_config("sorter-txn = true").is_err());
    }
