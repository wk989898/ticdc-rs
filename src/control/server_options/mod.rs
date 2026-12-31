use crate::compat::collections::BTreeMap;
use anyhow::{bail, ensure, Context, Result};
use std::{net::IpAddr, path::PathBuf};

mod debug_compat;

pub(crate) fn default_cluster_id() -> String {
    "default".into()
}

pub(crate) fn cluster_id_valid(id: &str) -> bool {
    !id.is_empty()
        && id.len() <= 128
        && !matches!(
            id,
            "owner" | "capture" | "task" | "changefeed" | "job" | "meta"
        )
        && id
            .split('-')
            .all(|part| !part.is_empty() && part.bytes().all(|b| b.is_ascii_alphanumeric()))
}

pub(crate) struct Options {
    debug_db: debug_compat::Db,
    debug_messages: debug_compat::Messages,
    pub large_txn_threshold: usize,
    pub event_store: crate::sorter::event_store_options::Spec,
    pub schema_store: crate::ddl::schema_store_options::Spec,
    pub puller: crate::source::puller_options::Spec,
    pub balance_move_batch_size: usize,
    pub coordinator_check_balance_interval: std::time::Duration,
    pub coordinator_max_task_concurrency: usize,
    pub timezone: String,
    pub listen: String,
    pub advertise: Option<String>,
    pub directory: PathBuf,
    pub cluster_id: String,
    pub capture_session_ttl: i64,
    pub gc_ttl: i64,
    pub pd: Option<String>,
    pub log_file: Option<PathBuf>,
    pub log_level: log::LevelFilter,
    pub redact: crate::redaction::Mode,
    pub security: crate::api_auth::Policy,
    pub tls: crate::tls::Spec,
    pub encryption: Option<crate::encryption::Config>,
}
impl Options {
    pub fn parse(args: &[String]) -> Result<Option<Self>> {
        let mut result = Self {
            debug_db: Default::default(),
            debug_messages: Default::default(),
            large_txn_threshold: 1 << 20,
            event_store: Default::default(),
            schema_store: Default::default(),
            puller: Default::default(),
            timezone: "SYSTEM".into(),
            balance_move_batch_size: 1024,
            coordinator_check_balance_interval: std::time::Duration::from_secs(15),
            coordinator_max_task_concurrency: 10,
            listen: "127.0.0.1:8300".into(),
            advertise: None,
            directory: ".ticdc-rs".into(),
            cluster_id: default_cluster_id(),
            capture_session_ttl: 10,
            gc_ttl: crate::source::gc_compat::TTL,
            pd: None,
            log_file: None,
            log_level: log::LevelFilter::Info,
            redact: Default::default(),
            security: Default::default(),
            tls: Default::default(),
            encryption: Some(Default::default()),
        };
        let mut config = None;
        let mut flags = BTreeMap::new();
        let mut args = args.iter();
        while let Some(arg) = args.next() {
            let (key, inline) = arg
                .split_once('=')
                .map_or((arg.as_str(), None), |(k, v)| (k, Some(v)));
            if matches!(key, "--help" | "-h") && inline.is_none() {
                return Ok(None);
            }
            ensure!(
                matches!(
                    key,
                    "--addr"
                        | "--listen"
                        | "--advertise-addr"
                        | "--data-dir"
                        | "--cluster-id"
                        | "--tz"
                        | "--gc-ttl"
                        | "--pd"
                        | "--log-file"
                        | "--log-level"
                        | "--ca"
                        | "--cert"
                        | "--key"
                        | "--cert-allowed-cn"
                        | "--changefeed-read-compatibility"
                        | "--config"
                ),
                "unsupported option {key} for server"
            );
            let value = match inline {
                Some(v) => v,
                None => args
                    .next()
                    .with_context(|| format!("missing {key} value"))?,
            };
            match key {
                "--gc-ttl" => {
                    // Cobra validates integer flags before reading the file.
                    value.parse::<i64>().context("invalid --gc-ttl integer")?;
                }
                "--config" => config = Some(PathBuf::from(value)),
                "--changefeed-read-compatibility" => {
                    ensure!(
                        value == "legacy",
                        "expected legacy changefeed read compatibility"
                    );
                    ensure!(
                        crate::kernel::Kind::compiled().classic(),
                        "legacy changefeed read compatibility requires Classic"
                    );
                    result.security.legacy_metadata_reads = true;
                }
                _ => {}
            }
            if !matches!(key, "--config" | "--changefeed-read-compatibility") {
                let key = if key == "--listen" { "--addr" } else { key };
                flags.insert(key.to_owned(), value.to_owned());
            }
        }
        if let Some(config) = config {
            let text = std::fs::read_to_string(&config)
                .with_context(|| format!("read server config {}", config.display()))?;
            result.apply_config_with_flags(&text, &flags)?;
        }
        // Apply explicitly supplied flags after TOML, independent of their
        // position relative to --config. --listen shares --addr's last value.
        for (key, value) in flags {
            match key.as_str() {
                "--addr" => result.listen = value,
                "--advertise-addr" => result.advertise = (!value.is_empty()).then_some(value),
                "--data-dir" => result.directory = value.into(),
                "--cluster-id" => result.cluster_id = value,
                "--tz" => result.timezone = value,
                "--gc-ttl" => result.gc_ttl = value.parse()?,
                "--pd" => result.pd = Some(value),
                "--log-file" => result.log_file = (!value.is_empty()).then(|| value.into()),
                "--log-level" => result.log_level = crate::logging::level(&value)?,
                "--ca" => result.tls.ca = value,
                "--cert" => result.tls.cert = value,
                "--key" => result.tls.key = value,
                "--cert-allowed-cn" => {
                    result.tls.allowed = if value.is_empty() {
                        vec![]
                    } else {
                        value.split(',').map(str::to_owned).collect()
                    }
                }
                _ => unreachable!(),
            }
        }
        if result.directory.as_os_str().is_empty() {
            result.directory = ".ticdc-rs".into();
        }
        ensure!(
            result.gc_ttl != 0,
            "[CDC:ErrInvalidServerOption]empty GC TTL is not allowed"
        );
        result.normalize_encryption();
        if result.capture_session_ttl < 5 {
            result.capture_session_ttl = 10;
        }
        result.timezone = crate::sql_timestamp::zone(&result.timezone)?.name().into();
        result.security.validate()?;
        ensure!(cluster_id_valid(&result.cluster_id), "[CDC:ErrInvalidServerOption]bad cluster-id: expected up to 128 ASCII letters/digits separated by single hyphens, excluding reserved IDs");
        ensure!(
            !result.listen.is_empty(),
            "[CDC:ErrInvalidServerOption]empty address"
        );
        let advertise = result.advertise.as_deref().unwrap_or(&result.listen);
        let (host, _) = advertise.rsplit_once(':').context(
            "[CDC:ErrInvalidServerOption]advertise address or address does not contain a port",
        )?;
        ensure!(
            !host.parse::<IpAddr>().is_ok_and(|ip| ip.is_unspecified()),
            "[CDC:ErrInvalidServerOption]advertise address must be specified as a valid IP"
        );
        if let Some(pd) = &result.pd {
            crate::source::endpoints::parse(pd, result.tls.enabled())?;
        }
        Ok(Some(result))
    }

    fn normalize_encryption(&mut self) {
        crate::encryption::Config::normalize(&mut self.encryption);
    }

    fn apply_config_with_flags(
        &mut self,
        text: &str,
        flags: &BTreeMap<String, String>,
    ) -> Result<()> {
        let document = text
            .parse::<toml_edit::DocumentMut>()
            .context("invalid server TOML")?;
        for (key, value) in document.as_table().iter() {
            match key {
                "addr" => {
                    self.listen = value
                        .as_str()
                        .context("server addr must be a string")?
                        .into()
                }
                "advertise-addr" => {
                    let text = value.as_str().context("advertise-addr must be a string")?;
                    self.advertise = (!text.is_empty()).then(|| text.into());
                }
                "data-dir" => {
                    self.directory = value.as_str().context("data-dir must be a string")?.into()
                }
                "cluster-id" => {
                    self.cluster_id = value
                        .as_str()
                        .context("cluster-id must be a string")?
                        .into()
                }
                "log-file" => {
                    let text = value.as_str().context("log-file must be a string")?;
                    self.log_file = (!text.is_empty()).then(|| text.into());
                }
                "log-level" => {
                    let text = value.as_str().context("log-level must be a string")?;
                    self.log_level = crate::logging::level(
                        flags.get("--log-level").map_or(text, String::as_str),
                    )?;
                }
                "gc-ttl" => {
                    self.gc_ttl = value.as_integer().context("gc-ttl must be an integer")?;
                }
                "capture-session-ttl" => {
                    self.capture_session_ttl = value
                        .as_integer()
                        .context("capture-session-ttl must be an integer")?;
                }
                key if key.eq_ignore_ascii_case("encryption") => {
                    self.encryption
                        .get_or_insert_with(Default::default)
                        .apply_toml(
                            value
                                .as_table_like()
                                .context("server encryption must be a table")?,
                        )?;
                }
                "security" => {
                    let table = value
                        .as_table_like()
                        .context("server security must be a table")?;
                    for (field, item) in table.iter() {
                        match field {
                            "ca-path" | "cert-path" | "key-path" => {
                                let text = item
                                    .as_str()
                                    .context("TLS path must be a string")?
                                    .to_owned();
                                match field {
                                    "ca-path" => self.tls.ca = text,
                                    "cert-path" => self.tls.cert = text,
                                    _ => self.tls.key = text,
                                }
                            }
                            "cert-allowed-cn" => {
                                self.tls.allowed = item
                                    .as_array()
                                    .context("cert-allowed-cn must be an array")?
                                    .iter()
                                    .map(|v| {
                                        v.as_str()
                                            .map(str::to_owned)
                                            .context("cert-allowed-cn entries must be strings")
                                    })
                                    .collect::<Result<_>>()?
                            }
                            "redact-info-log" => {
                                self.redact = if let Some(value) = item.as_bool() {
                                    if value {
                                        crate::redaction::Mode::On
                                    } else {
                                        crate::redaction::Mode::Off
                                    }
                                } else {
                                    crate::redaction::Mode::parse(item.as_str().context("invalid redact-info-log value type: expected bool or string")?)?.unwrap_or_default()
                                };
                            }
                            "mtls" => {
                                self.tls.mtls = item.as_bool().context("mtls must be a boolean")?
                            }
                            "client-user-required" => {
                                self.security.required = item
                                    .as_bool()
                                    .context("client-user-required must be a boolean")?
                            }
                            "client-allowed-user" => {
                                self.security.allowed = item
                                    .as_array()
                                    .context("client-allowed-user must be an array")?
                                    .iter()
                                    .map(|v| {
                                        v.as_str()
                                            .map(str::to_owned)
                                            .context("client-allowed-user entries must be strings")
                                    })
                                    .collect::<Result<_>>()?
                            }
                            _ => bail!("unsupported server security field {field}"),
                        }
                    }
                }
                "tz" => {
                    let text = value.as_str().context("server tz must be a string")?;
                    self.timezone =
                        crate::sql_timestamp::zone(flags.get("--tz").map_or(text, String::as_str))?
                            .name()
                            .into();
                }
                "kv-client" => {
                    let kv = value.as_table_like().context("kv-client must be a table")?;
                    for (field, item) in kv.iter() {
                        ensure!(
                            field.eq_ignore_ascii_case("advance-interval-in-ms"),
                            "unsupported kv-client option {field}"
                        );
                        self.puller.advance_interval_ms = item
                            .as_integer()
                            .and_then(|n| u64::try_from(n).ok())
                            .context(
                                "kv-client.advance-interval-in-ms must be a nonnegative integer",
                            )?;
                    }
                }
                "scheduler" => self.apply_scheduler(value)?,
                "debug" => {
                    let debug = value
                        .as_table_like()
                        .context("server debug must be a table")?;
                    for (field, item) in debug.iter() {
                        if field.eq_ignore_ascii_case("scheduler") {
                            self.apply_scheduler(item)?;
                            continue;
                        }
                        if field.eq_ignore_ascii_case("puller") {
                            self.puller.apply_toml(item)?;
                            continue;
                        }
                        if field.eq_ignore_ascii_case("db") {
                            self.debug_db.apply_toml(item)?;
                            continue;
                        }
                        if field.eq_ignore_ascii_case("messages") {
                            self.debug_messages.apply_toml(item)?;
                            continue;
                        }
                        if field.eq_ignore_ascii_case("event-store") {
                            self.event_store.apply_toml(item)?;
                            continue;
                        }
                        if field.eq_ignore_ascii_case("schema-store") {
                            self.schema_store.apply_toml(item)?;
                            continue;
                        }
                        if field.eq_ignore_ascii_case("event-service") {
                            let service = item
                                .as_table_like()
                                .context("debug.event-service must be a table")?;
                            for (name, value) in service.iter() {
                                ensure!(
                                    name.eq_ignore_ascii_case("large-txn-threshold-in-bytes"),
                                    "unsupported server config field debug.event-service.{name}"
                                );
                                self.large_txn_threshold = value.as_integer().filter(|n| *n > 0)
                                    .context("debug.event-service.large-txn-threshold-in-bytes must be positive")?
                                    .try_into()?;
                            }
                        }
                    }
                }
                _ => bail!("unsupported server config field {key}"),
            }
        }
        self.debug_messages.validate_and_adjust()?;
        self.debug_db.validate()?;
        Ok(())
    }

    fn apply_scheduler(&mut self, value: &toml_edit::Item) -> Result<()> {
        let scheduler = value
            .as_table_like()
            .context("server scheduler must be a table")?;
        for (field, item) in scheduler.iter() {
            match field {
                "max-task-concurrency" => {
                    let size = item
                        .as_integer()
                        .context("max-task-concurrency must be an integer")?;
                    ensure!(size > 0, "max-task-concurrency must be larger than 0");
                    self.coordinator_max_task_concurrency = usize::try_from(size)?;
                }
                "balance-move-batch-size" => {
                    let size = item
                        .as_integer()
                        .context("balance-move-batch-size must be an integer")?;
                    ensure!(size > 0, "balance-move-batch-size must be larger than 0");
                    self.balance_move_batch_size = usize::try_from(size)?;
                }
                "check-balance-interval" => {
                    let text = item
                        .as_str()
                        .context("check-balance-interval must be a duration string")?;
                    let nanos = crate::compat::duration::parse(text.as_bytes())?;
                    ensure!(
                        nanos > 1_000_000_000,
                        "check-balance-interval must be larger than 1s"
                    );
                    self.coordinator_check_balance_interval =
                        std::time::Duration::from_nanos(nanos as u64);
                }
                _ => bail!("unsupported server scheduler field {field}"),
            }
        }
        Ok(())
    }
}

#[cfg(test)]
impl Options {
    fn apply_config(&mut self, text: &str) -> Result<()> {
        self.apply_config_with_flags(text, &Default::default())
    }
}

#[cfg(test)]
mod tests {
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
        for value in [
            "'1s'",
            "'0'",
            "'-2s'",
            "'invalid'",
            "'999999999999999h'",
            "2",
            "true",
        ] {
            assert!(
                options
                    .apply_config(&format!(
                        "[debug.scheduler]\ncheck-balance-interval={value}"
                    ))
                    .is_err(),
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
        assert_eq!(
            parse("gc-ttl=3600", &["--gc-ttl=120"])
                .unwrap()
                .unwrap()
                .gc_ttl,
            120
        );
        assert_eq!(
            parse("gc-ttl=3600", &["--gc-ttl", "60"])
                .unwrap()
                .unwrap()
                .gc_ttl,
            60
        );
        // Native validation rejects zero only, including when it came from a flag.
        assert!(parse("gc-ttl=0", &[]).is_err());
        assert!(parse("gc-ttl=3600", &["--gc-ttl=0"]).is_err());
        assert_eq!(
            parse("gc-ttl=0", &["--gc-ttl=60"]).unwrap().unwrap().gc_ttl,
            60
        );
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
            assert!(legacy.unwrap().unwrap().security.legacy_metadata_reads);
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
        let samples: serde_json::Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/log-redaction-native.json"
        ))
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
        let original = include_str!(
            "../../../tests/integration_tests/server_config_compatibility/conf/server.toml"
        );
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
    fn kv_client_resolved_interval_accepts_zero_and_rejects_invalid_values() {
        let mut options = Options::parse(&[]).unwrap().unwrap();
        assert_eq!(options.puller.advance_interval_ms, 100);
        for ms in [0, 37] {
            options
                .apply_config(&format!("[kv-client]\nadvance-interval-in-ms = {ms}"))
                .unwrap();
            assert_eq!(options.puller.advance_interval_ms, ms);
        }
        for bad in ["-1", "1.5", "'100'", "true"] {
            assert!(options
                .apply_config(&format!("[kv-client]\nadvance-interval-in-ms = {bad}"))
                .is_err());
        }
        assert!(options.apply_config("[kv-client]\nunknown = 1").is_err());
    }

    #[test]
    fn debug_puller_options_preserve_declared_types() {
        let cases: Vec<serde_json::Value> = serde_json::from_str(include_str!(
            "../../capture/source/puller_native_cases.json"
        ))
        .unwrap();
        assert_eq!(cases.len(), 25);
        for case in cases {
            let mut options = Options::parse(&[]).unwrap().unwrap();
            let result = options.apply_config(case["input"].as_str().unwrap());
            assert_eq!(
                result.is_ok(),
                case["ok"].as_bool().unwrap(),
                "{case}: {result:?}"
            );
            if result.is_ok() {
                assert_eq!(
                    serde_json::to_value(options.puller).unwrap(),
                    case["value"],
                    "{case}"
                );
            }
        }
    }

    #[test]
    fn debug_db_and_messages_match_native_defaults_types_and_validation() {
        let cases: Vec<serde_json::Value> =
            serde_json::from_str(include_str!("debug_db_messages_native_cases.json")).unwrap();
        assert_eq!(cases.len(), 192);
        for case in cases {
            let mut options = Options::parse(&[]).unwrap().unwrap();
            let result = options.apply_config(case["input"].as_str().unwrap());
            assert_eq!(
                result.is_ok(),
                case["ok"].as_bool().unwrap(),
                "{case}: {result:?}"
            );
            if let Err(error) = result {
                if case["error"].as_str().unwrap().starts_with("[CDC:") {
                    assert_eq!(error.to_string(), case["error"].as_str().unwrap(), "{case}");
                }
            } else {
                assert_eq!(
                    serde_json::to_value(&options.debug_db).unwrap(),
                    case["value"]["db"],
                    "{case}"
                );
                let mut actual = options.debug_messages.normalized();
                let mut expected = case["value"]["messages"].clone();
                let actual_rate = actual
                    .as_object_mut()
                    .unwrap()
                    .remove("client-retry-rate-limit")
                    .unwrap();
                let expected_rate = expected
                    .as_object_mut()
                    .unwrap()
                    .remove("client-retry-rate-limit")
                    .unwrap();
                if expected_rate.is_number() {
                    assert_eq!(actual_rate.as_f64(), expected_rate.as_f64(), "{case}");
                } else {
                    assert_eq!(actual_rate, expected_rate, "{case}");
                }
                assert_eq!(actual, expected, "{case}");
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
        let cases: Vec<serde_json::Value> = serde_json::from_str(include_str!(
            "../../capture/sorter/event_store_native_cases.json"
        ))
        .unwrap();
        for case in cases {
            let mut options = Options::parse(&[]).unwrap().unwrap();
            let result = options.apply_config(case["input"].as_str().unwrap());
            assert_eq!(result.is_ok(), case["ok"].as_bool().unwrap(), "{case}");
            if result.is_ok() {
                // A capture reuses compatible subscriptions by default. An
                // explicit true/false still follows the native TOML binding.
                let mut expected = case["value"].clone();
                if !case["input"]
                    .as_str()
                    .unwrap()
                    .to_ascii_lowercase()
                    .contains("enable-data-sharing")
                {
                    expected["enable_data_sharing"] = serde_json::json!(true);
                }
                assert_eq!(
                    serde_json::to_value(options.event_store).unwrap(),
                    expected,
                    "{case}"
                );
            }
        }
    }

    #[test]
    fn debug_schema_store_binding_matches_native_defaults_and_types() {
        let cases: Vec<serde_json::Value> = serde_json::from_str(include_str!(
            "../../schema/ddl/schema_store_native_cases.json"
        ))
        .unwrap();
        for case in cases {
            let mut options = Options::parse(&[]).unwrap().unwrap();
            let result = options.apply_config(case["input"].as_str().unwrap());
            assert_eq!(result.is_ok(), case["ok"].as_bool().unwrap(), "{case}");
            if result.is_ok() {
                assert_eq!(
                    serde_json::to_value(options.schema_store).unwrap(),
                    case["value"],
                    "{case}"
                );
            }
        }
    }

    #[test]
    fn native_cluster_ids_and_log_levels() {
        let fixture: serde_json::Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/server-options-native.json"
        ))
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
                .apply_config(&format!("[debug.{section}]\nbalance-move-batch-size = 3\n"))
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
        assert_eq!(
            Options::parse(&[])
                .unwrap()
                .unwrap()
                .coordinator_max_task_concurrency,
            10
        );
        for section in ["scheduler", "debug.scheduler"] {
            let mut options = Options::parse(&[]).unwrap().unwrap();
            options
                .apply_config(&format!("[{section}]\nmax-task-concurrency = 1"))
                .unwrap();
            assert_eq!(options.coordinator_max_task_concurrency, 1);
            for value in ["0", "-1", "'2'", "2.5", "true"] {
                assert!(options
                    .apply_config(&format!("[{section}]\nmax-task-concurrency = {value}"))
                    .is_err());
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
}

#[cfg(test)]
mod encryption_tests {
    use super::Options;

    fn defaults() -> Options {
        Options::parse(&[]).unwrap().unwrap()
    }

    #[test]
    fn original_server_config_exposes_encryption_at_root_and_leaves_debug_without_it() {
        // Accessing this typed field checks the upstream reflection "field exists" case;
        // actual TOML decoding checks the tag's root placement.
        let mut options = defaults();
        assert!(options.encryption.is_some());
        options
            .apply_config("[encryption]\nenable-encryption = true\n")
            .unwrap();
        assert!(options.encryption.as_ref().unwrap().enable_encryption);
        options
            .apply_config("[debug.encryption]\nenable-encryption = false\n")
            .unwrap();
        assert!(options.encryption.as_ref().unwrap().enable_encryption);
    }

    #[test]
    fn original_server_config_decodes_encryption_and_aws_kms_at_root() {
        let directory =
            std::env::temp_dir().join(format!("encryption-config-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir(&directory).unwrap();
        let path = directory.join("server.toml");
        std::fs::write(&path, "[encryption]\nenable-encryption = true\nmeta-refresh-interval = \"2h\"\nmeta-cache-ttl = \"30m\"\nallow-degrade-on-error = false\n\n[encryption.kms.aws]\nregion = \"us-west-2\"\n").unwrap();
        let options = Options::parse(&["--config".into(), path.to_str().unwrap().into()]);
        std::fs::remove_dir_all(directory).unwrap();
        let config = options.unwrap().unwrap().encryption.unwrap();
        assert!(config.enable_encryption);
        assert_eq!(config.meta_refresh_interval, 7_200_000_000_000);
        assert_eq!(config.meta_cache_ttl, 1_800_000_000_000);
        assert!(!config.allow_degrade_on_error);
        assert_eq!(config.kms.unwrap().aws.unwrap().region, "us-west-2");
    }

    #[test]
    fn original_server_config_restores_default_encryption_when_absent() {
        let mut options = defaults();
        let expected = options.encryption.clone();
        assert!(expected.is_some());
        options.encryption = None;
        options.normalize_encryption();
        assert_eq!(options.encryption, expected);
        let config = options.encryption.unwrap();
        assert!(!config.enable_encryption);
        assert_eq!(config.meta_refresh_interval, 3_600_000_000_000);
        assert_eq!(config.meta_cache_ttl, 3_600_000_000_000);
        assert!(config.allow_degrade_on_error);
        let kms = config.kms.unwrap();
        assert!(kms.aws.is_some() && kms.gcp.is_some());
    }

    #[test]
    fn root_encryption_decodes_casefolded_provider_fields_and_keeps_secrets_out_of_debug() {
        let mut options = defaults();
        options.apply_config("[ENCRYPTION]\nMETA-REFRESH-INTERVAL = \"-1s\"\n[ENCRYPTION.\"KMſ\".\"AWſ\"]\nREGION = \"mock-region\"\n\"ſecret-access-Key\" = \"mock-secret\"\naccess-key = \"mock-access\"\nsession-token = \"mock-token\"\n[ENCRYPTION.kms.gcp]\ncredentials-json = \"mock-json\"\n").unwrap();
        let config = options.encryption.as_ref().unwrap();
        assert_eq!(config.meta_refresh_interval, -1_000_000_000);
        let kms = config.kms.as_ref().unwrap();
        assert_eq!(kms.aws.as_ref().unwrap().region, "mock-region");
        assert_eq!(kms.aws.as_ref().unwrap().secret_access_key, "mock-secret");
        assert_eq!(kms.gcp.as_ref().unwrap().credentials_json, "mock-json");
        let debug = format!("{config:?}");
        for secret in ["mock-secret", "mock-access", "mock-token", "mock-json"] {
            assert!(!debug.contains(secret));
        }
        assert!(options
            .apply_config("[encryption]\nunknown = true\n")
            .is_err());
        assert!(options
            .apply_config("[encryption]\nmeta-cache-ttl = \"bad duration\"\n")
            .is_err());
        assert!(options
            .apply_config("[encryption]\nenable-encryption = 1\n")
            .is_err());
    }

    #[test]
    fn cmek_server_config_accepts_event_service_threshold_with_kms_settings() {
        let mut options = defaults();
        options
            .apply_config(include_str!(
                "../../../tests/integration_tests/cmek_keyspace/conf/cdc_valid.toml"
            ))
            .unwrap();
        assert_eq!(options.large_txn_threshold, 1 << 20);
        assert!(options.encryption.unwrap().enable_encryption);
    }
}
