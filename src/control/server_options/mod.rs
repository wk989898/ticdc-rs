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
        let mut flags = std::collections::BTreeMap::new();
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
                        | "--newarch"
                        | "-x"
                ),
                "unsupported option {key} for server"
            );
            let value = match inline {
                Some(v) => v,
                None if matches!(key, "--newarch" | "-x") => "true",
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
                "--newarch" | "-x" => match value {
                    "1" | "t" | "T" | "TRUE" | "true" | "True" => {}
                    "0" | "f" | "F" | "FALSE" | "false" | "False" => {
                        bail!("only the managed capture architecture is supported")
                    }
                    _ => bail!("invalid boolean value for {key}: {value}"),
                },
                _ => {}
            }
            if !matches!(
                key,
                "--config" | "--newarch" | "-x" | "--changefeed-read-compatibility"
            ) {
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
        ensure!(result.gc_ttl != 0, "[CDC:ErrInvalidServerOption]empty GC TTL is not allowed");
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
        flags: &std::collections::BTreeMap<String, String>,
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
                        // Go's StrictDecodeFile exempts unknown debug fields from
                        // its undecoded-key check, including removed feature flags.
                        // Its active DebugConfig sections still affect execution.
                        ensure!(
                            !matches!(
                                field.to_ascii_lowercase().as_str(),
                                "event-service"
                            ),
                            "unsupported server config field debug.{field}"
                        );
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
                    let size = item.as_integer().context("max-task-concurrency must be an integer")?;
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
                    let nanos = crate::go_duration::parse(text.as_bytes())?;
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
include!("inline_tests.rs");


#[cfg(test)]
mod tests;

#[cfg(test)]
mod encryption_tests;
