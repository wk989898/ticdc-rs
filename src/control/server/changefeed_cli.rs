//! Native changefeed CLI policy with the API calls of the pinned Go CLI.
use anyhow::{anyhow, bail, ensure, Context, Result};
use reqwest::{Client as HttpClient, Method, Url};
use serde_json::{json, Value};
use std::{
    collections::{BTreeMap, BTreeSet},
    io::{BufRead, Write},
};

#[cfg(test)]
#[path = "changefeed_cli/original_tests.rs"]
mod original_tests;

#[derive(Clone, Debug)]
pub(super) struct Options {
    pub action: String,
    pub values: BTreeMap<String, String>,
    pub changed: BTreeSet<String>,
    /// Loaded TOML content, not a public replica configuration field.
    pub config: Option<String>,
}

impl Options {
    pub fn parsed(action: &str, supplied: BTreeMap<String, String>) -> Self {
        let changed = supplied.keys().cloned().collect();
        let mut values: BTreeMap<String, String> = [
            ("no-confirm", "false"),
            ("target-ts", "0"),
            ("start-ts", "0"),
            ("sink-uri", ""),
            ("schema-registry", ""),
            ("config", ""),
            ("sort-engine", "unified"),
            ("sort-dir", ""),
            ("upstream-pd", ""),
            ("upstream-ca", ""),
            ("upstream-cert", ""),
            ("upstream-key", ""),
            ("changefeed-id", ""),
            ("overwrite-checkpoint-ts", ""),
            ("disable-gc-check", "false"),
            ("verbose", "false"),
            ("tz", "SYSTEM"),
            ("simple", "false"),
            ("all", "false"),
            (
                "keyspace",
                if matches!(action, "create" | "pause") {
                    ""
                } else {
                    "default"
                },
            ),
        ]
        .into_iter()
        .map(|(k, v)| (format!("--{k}"), v.into()))
        .collect();
        values.extend(supplied);
        Self {
            action: action.into(),
            values,
            changed,
            config: None,
        }
    }
    pub fn get(&self, key: &str) -> &str {
        self.values.get(key).map(String::as_str).unwrap_or("")
    }
    pub fn flag(&self, key: &str) -> Result<bool> {
        super::cli_bool(if self.get(key).is_empty() {
            "false"
        } else {
            self.get(key)
        })
    }
    pub fn unsigned(&self, key: &str) -> Result<u64> {
        parse_unsigned_flag(if self.get(key).is_empty() {
            "0"
        } else {
            self.get(key)
        })
        .with_context(|| format!("invalid value for {key}"))
    }
    fn has(&self, key: &str) -> bool {
        self.changed.contains(key)
    }
    fn contents(&self) -> Result<String> {
        if let Some(content) = &self.config {
            return Ok(content.clone());
        }
        std::fs::read_to_string(self.get("--config")).context("read changefeed configuration")
    }
}

fn parse_unsigned_flag(raw: &str) -> Result<u64> {
    ensure!(
        !raw.is_empty() && !raw.starts_with(['+', '-']),
        "invalid unsigned integer"
    );
    let (base, digits) = if let Some(v) = raw.strip_prefix("0x").or_else(|| raw.strip_prefix("0X"))
    {
        (16, v)
    } else if let Some(v) = raw.strip_prefix("0b").or_else(|| raw.strip_prefix("0B")) {
        (2, v)
    } else if let Some(v) = raw.strip_prefix("0o").or_else(|| raw.strip_prefix("0O")) {
        (8, v)
    } else if raw.len() > 1 && raw.starts_with('0') {
        (8, &raw[1..])
    } else {
        (10, raw)
    };
    for (index, byte) in digits.bytes().enumerate() {
        if byte != b'_' {
            continue;
        }
        let valid = |byte: u8| (byte as char).to_digit(base).is_some();
        let previous = if index == 0 {
            raw.starts_with('0') && raw.len() > digits.len()
        } else {
            valid(digits.as_bytes()[index - 1])
        };
        let next = digits
            .as_bytes()
            .get(index + 1)
            .is_some_and(|byte| valid(*byte));
        ensure!(previous && next, "invalid underscore in unsigned integer");
    }
    let digits = digits.replace('_', "");
    ensure!(!digits.is_empty(), "empty unsigned integer");
    Ok(u64::from_str_radix(&digits, base)?)
}

pub(super) struct Io<'a> {
    pub input: &'a mut (dyn BufRead + Send),
    pub output: &'a mut (dyn Write + Send),
    pub warnings: &'a mut (dyn Write + Send),
}
pub(super) struct Client {
    pub http: HttpClient,
    pub base: Url,
    pub credentials: crate::api_auth::Credentials,
}
impl Client {
    async fn request(
        &self,
        method: Method,
        path: &str,
        keyspace: Option<&str>,
        state: bool,
        body: Option<Value>,
    ) -> Result<Value> {
        Ok(self.request_with_format(method, path, keyspace, state, body).await?.0)
    }

    async fn request_with_format(
        &self,
        method: Method,
        path: &str,
        keyspace: Option<&str>,
        state: bool,
        body: Option<Value>,
    ) -> Result<(Value, bool)> {
        let mut url = self.base.clone();
        url.set_path(path);
        url.set_query(None);
        if let Some(value) = keyspace {
            url.query_pairs_mut().append_pair("keyspace", value);
        }
        if state {
            url.query_pairs_mut().append_pair("state", "all");
        }
        let void =
            method == Method::DELETE || path.ends_with("/pause") || path.ends_with("/resume");
        let mut request = self.http.request(method, url);
        if let Some(body) = body {
            request = request.json(&body);
        }
        let response = self.credentials.apply(request).send().await?;
        let status = response.status();
        let rust_output = response.headers().get(super::RUST_OUTPUT_HEADER)
            .is_some_and(|value| value == "rust");
        let bytes = response.bytes().await?;
        if !status.is_success() {
            let error: Value = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
            let message = error["error_msg"]
                .as_str()
                .unwrap_or_else(|| std::str::from_utf8(&bytes).unwrap_or("invalid API error"));
            let code = error["error_code"].as_str().unwrap_or("");
            if code.is_empty() || message.starts_with(&format!("[{code}]")) {
                bail!("{message}");
            }
            bail!("[{code}]{message}");
        }
        if void {
            return Ok((Value::Null, rust_output));
        }
        Ok((serde_json::from_slice(&bytes)?, rust_output))
    }
    async fn get(&self, options: &Options) -> Result<Value> {
        let (mut raw, rust_output) = self
            .request_with_format(
                Method::GET,
                &format!("/api/v2/changefeeds/{}", options.get("--changefeed-id")),
                Some(options.get("--keyspace")),
                false,
                None,
            )
            .await?;
        if rust_output {
            raw["checkpoint_ts"] = raw["checkpoint_tso"].clone();
        }
        Ok(crate::config_binding::bind_cli(
            &serde_json::to_vec(&raw)?,
            true,
        )?)
    }
    async fn tso(&self, upstream: Value) -> Result<(i64, u64)> {
        let value = self
            .request(Method::POST, "/api/v2/tso", None, false, Some(upstream))
            .await?;
        let signed = |key: &str| -> Result<i64> {
            if value[key].is_null() {
                Ok(0)
            } else {
                value[key]
                    .as_i64()
                    .with_context(|| format!("invalid TSO {key}"))
            }
        };
        let physical = signed("timestamp")?;
        let logical = signed("logic_time")?;
        Ok((
            physical,
            (physical as u64)
                .wrapping_shl(18)
                .wrapping_add(logical as u64),
        ))
    }
    async fn tables(&self, options: &Options, path: &str, request: Value) -> Result<Value> {
        self.request(
            Method::POST,
            path,
            Some(options.get("--keyspace")),
            false,
            Some(request),
        )
        .await
    }
}
fn pd_config(options: &Options, update: bool) -> Value {
    let mut result = json!({"ca_path":"","cert_path":"","key_path":""});
    let pd = options.get("--upstream-pd");
    if (!update && !pd.is_empty()) || (update && options.has("--upstream-pd")) {
        result["pd_addrs"] = json!(pd.split(',').collect::<Vec<_>>());
    }
    for (flag, key) in [
        ("--upstream-ca", "ca_path"),
        ("--upstream-cert", "cert_path"),
        ("--upstream-key", "key_path"),
    ] {
        if (!update && !pd.is_empty()) || (update && options.has(flag)) {
            result[key] = json!(options.get(flag));
        }
    }
    result
}
fn merge(target: &mut Value, fields: Value) {
    for (key, value) in fields.as_object().unwrap() {
        target[key] = value.clone();
    }
}
fn api_replica(value: &Value) -> Result<Value> {
    let bound =
        crate::config_binding::bind_update(&serde_json::to_vec(&json!({"replica_config":value}))?)?;
    Ok(bound["replica_config"].clone())
}
fn internal_replica(value: &Value) -> Result<Value> {
    if value.is_null() {
        return Ok(crate::config_binding::replica_defaults());
    }
    let bound =
        crate::config_binding::bind_cli(&serde_json::to_vec(&json!({"config":value}))?, true)?;
    let requested = &bound["config"];
    let mut replica = crate::replica_validation::normalize(&json!({"replica_config":requested}))?;
    for key in ["enable_sync_point", "enable_table_monitor"] {
        if requested[key].is_null() {
            replica.as_object_mut().unwrap().remove(key);
        }
    }
    Ok(replica)
}
fn verify_filter(replica: &Value) -> Result<()> {
    let rules = replica["filter"]["rules"]
        .as_array()
        .map(|values| {
            values
                .iter()
                .map(|v| v.as_str().unwrap_or("").to_owned())
                .collect()
        })
        .unwrap_or_default();
    crate::filter::Spec {
        rules,
        case_sensitive: replica["case_sensitive"].as_bool().unwrap_or(false),
    }
    .compile()
    .map_err(|error| anyhow!("[CDC:ErrFilterRuleInvalid]{error}"))?;
    Ok(())
}
pub(super) fn strict_config(content: &str, previous: Option<&Value>) -> Result<Value> {
    let replica = match previous {
        Some(value) => crate::native_toml::update(content, value)?,
        None => crate::native_toml::replica(content)?,
    };
    verify_filter(&replica)?;
    Ok(replica)
}

pub(super) fn normalize_sort_engine(engine: &str) -> &str {
    match engine {
        "memory" | "file" | "unified" => engine,
        _ => "unified",
    }
}
pub(super) fn validate_create(options: &mut Options, io: &mut Io<'_>) -> Result<()> {
    if options.get("--tz") != "SYSTEM" {
        writeln!(
            io.output,
            "[WARN] --tz is deprecated in changefeed settings."
        )?;
    }
    if !options.get("--sort-dir").is_empty() {
        writeln!(io.output, "[WARN] --sort-dir is deprecated in changefeed settings. Please use `cdc server --data-dir` to start the cdc server if possible, sort-dir will be set automatically. The --sort-dir here will be no-op")?;
        bail!("creating changefeed with `--sort-dir`, it's invalid");
    }
    let engine = options.get("--sort-engine");
    let normalized = normalize_sort_engine(engine).to_owned();
    if engine != normalized {
        writeln!(
            io.warnings,
            "invalid sort-engine, use Unified Sorter by default; invalidSortEngine={engine}"
        )?;
    }
    options.values.insert("--sort-engine".into(), normalized);
    Ok(())
}

fn read_y_or_n(io: &mut Io<'_>) -> Result<bool> {
    io.output.flush()?;
    let mut token = Vec::new();
    loop {
        let buffer = io.input.fill_buf()?;
        if buffer.is_empty() {
            break;
        }
        let mut count = 0;
        let mut done = false;
        for byte in buffer {
            count += 1;
            if byte.is_ascii_whitespace() {
                if !token.is_empty() {
                    done = true;
                    break;
                }
            } else {
                token.push(*byte);
            }
        }
        io.input.consume(count);
        if done {
            break;
        }
    }
    if token.is_empty() {
        writeln!(io.output, "Received invalid input: EOF, abort the command.")?;
        return Ok(false);
    }
    Ok(token.eq_ignore_ascii_case(b"y"))
}
fn aborted(command: &str) -> anyhow::Error {
    anyhow!("[CDC:ErrCliAborted]command 'cli changefeed {command}' is aborted by user")
}
pub(super) fn duration_string(nanos: i64) -> String {
    if nanos == 0 {
        return "0s".into();
    }
    let negative = if nanos < 0 { "-" } else { "" };
    let n = nanos.unsigned_abs();
    if n < 1_000_000_000 {
        let (divisor, width, unit) = if n < 1000 {
            (1, 0, "ns")
        } else if n < 1_000_000 {
            (1000, 3, "µs")
        } else {
            (1_000_000, 6, "ms")
        };
        let remainder = n % divisor;
        let fraction = if remainder == 0 {
            String::new()
        } else {
            format!(".{:0width$}", remainder, width = width)
                .trim_end_matches('0')
                .into()
        };
        return format!("{negative}{}{fraction}{unit}", n / divisor);
    }
    let mut seconds = n / 1_000_000_000;
    let hours = seconds / 3600;
    seconds %= 3600;
    let minutes = seconds / 60;
    seconds %= 60;
    let fraction = n % 1_000_000_000;
    let fraction = if fraction == 0 {
        String::new()
    } else {
        format!(".{fraction:09}").trim_end_matches('0').into()
    };
    let prefix = if hours != 0 {
        format!("{hours}h{minutes}m")
    } else if minutes != 0 {
        format!("{minutes}m")
    } else {
        String::new()
    };
    format!("{negative}{prefix}{seconds}{fraction}s")
}
pub(super) fn confirm_large_gap(
    current: i64,
    start: u64,
    command: &str,
    io: &mut Io<'_>,
) -> Result<()> {
    let gap = current.wrapping_sub((start >> 18) as i64);
    if gap > 86_400_000 {
        writeln!(io.output, "Replicate lag ({}) is larger than 1 days, large data may cause OOM, confirm to continue at your own risk [Y/N]",
            duration_string(gap.wrapping_mul(1_000_000)))?;
        if !read_y_or_n(io)? {
            writeln!(io.output, "Abort changefeed {command}.")?;
            return Err(aborted(command));
        }
    }
    Ok(())
}
pub(super) fn confirm_ineligible(io: &mut Io<'_>) -> Result<bool> {
    writeln!(io.output, "Could you agree to ignore those tables, and continue to replicate [Y/N]\nNote: If you don't want to ignore those tables, please set `force-replicate to` true in the changefeed config file.")?;
    if !read_y_or_n(io)? {
        writeln!(
            io.output,
            "No changefeed is created because you don't want to ignore some tables."
        )?;
        return Err(aborted("create"));
    }
    Ok(true)
}
pub(super) fn format_tables(tables: &Value) -> String {
    let values: Vec<String> = tables
        .as_array()
        .map(|rows| {
            rows.iter()
                .map(|row| {
                    let schema = row["database_name"].as_str().unwrap_or("");
                    let table = row["table_name"].as_str().unwrap_or("");
                    if schema.is_empty() {
                        table.into()
                    } else {
                        format!("{schema}.{table}")
                    }
                })
                .collect()
        })
        .unwrap_or_default();
    format!("[{}]", values.join(", "))
}

fn count(tables: &Value, name: &str) -> usize {
    tables[name].as_array().map(Vec::len).unwrap_or(0)
}
fn debug_tables(tables: &Value) -> String {
    let Some(tables) = tables.as_array() else {
        return "[]v2.TableName(nil)".into();
    };
    let values: Vec<_> = tables
        .iter()
        .map(|row| {
            let quote = |key: &str| {
                crate::replica_validation::go_quote::quote_bytes(
                    row[key].as_str().unwrap_or("").as_bytes(),
                )
            };
            format!(
                "v2.TableName{{Schema:{}, Table:{}, TableID:{}, IsPartition:{}}}",
                quote("database_name"),
                quote("table_name"),
                row["table_id"].as_i64().unwrap_or_default(),
                row["is_partition"].as_bool().unwrap_or(false)
            )
        })
        .collect();
    format!("[]v2.TableName{{{}}}", values.join(", "))
}
fn eligibility_warning(tables: &Value, force: bool, io: &mut Io<'_>) -> Result<()> {
    if force {
        writeln!(io.output, "[WARN] Force to replicate some ineligible tables, these tables do not have a primary key or a not-null unique key: {}\n[WARN] This may cause data redundancy, please refer to the official documentation for details.",
            debug_tables(&tables["ineligible_tables"]))?;
    } else {
        writeln!(io.output, "[WARN] Some tables are not eligible to replicate, because they do not have a primary key or a not-null unique key: {}",
            debug_tables(&tables["ineligible_tables"]))?;
    }
    Ok(())
}
fn table_summary(
    tables: &Value,
    warning: Option<&str>,
    verbose: bool,
    io: &mut Io<'_>,
) -> Result<()> {
    writeln!(
        io.output,
        "IneligibleTablesCount: {}\nEligibleTablesCount: {}\nAllTablesCount: {}",
        count(tables, "ineligible_tables"),
        count(tables, "eligible_tables"),
        count(tables, "all_tables")
    )?;
    if let Some(warning) = warning {
        writeln!(io.output, "Warning: {warning}")?;
    }
    if verbose {
        for (label, key) in [
            ("EligibleTables", "eligible_tables"),
            ("IneligibleTables", "ineligible_tables"),
            ("AllTables", "all_tables"),
        ] {
            writeln!(io.output, "{label}: {}", format_tables(&tables[key]))?;
        }
    }
    Ok(())
}
fn verify_request(replica: Value, start: u64, sink: &str, upstream: Value) -> Value {
    let mut request = json!({"replica_config":replica,"start_ts":start,"sink_uri":sink});
    merge(&mut request, upstream);
    request
}

pub(super) async fn prepare_create(options: &mut Options, io: &mut Io<'_>) -> Result<Value> {
    let content = if options.config.is_some() || !options.get("--config").is_empty() {
        options.contents()?
    } else {
        String::new()
    };
    let (mut replica, pause) = crate::native_toml::create_options(&content)?;
    verify_filter(&replica)?;
    options.values.insert("pause".into(), pause.to_string());
    for (flag, key) in [
        ("--force-replicate", "force_replicate"),
        ("--case-sensitive", "case_sensitive"),
    ] {
        if options.has(flag) {
            replica[key] = json!(options.flag(flag)?);
        }
    }
    replica = crate::native_toml::complete_create(
        replica,
        options.get("--sink-uri"),
        options.get("--schema-registry"),
    )
    .await?;
    let engine = options.get("--sort-engine");
    let normalized = normalize_sort_engine(engine).to_owned();
    if engine != normalized {
        writeln!(
            io.warnings,
            "invalid sort-engine, use Unified Sorter by default; invalidSortEngine={engine}"
        )?;
    }
    options.values.insert("--sort-engine".into(), normalized);
    if options.flag("--disable-gc-check")? {
        replica["check_gc_safe_point"] = json!(false);
    }
    Ok(replica)
}

pub(super) fn apply_changes(previous: &Value, options: &Options, io: &mut Io<'_>) -> Result<Value> {
    let mut next = previous.clone();
    next["sink_uri"] = json!("");
    let mut decode_error = None;
    for flag in &options.changed {
        match flag.as_str() {
            "--target-ts" => next["target_ts"] = json!(options.unsigned("--target-ts")?),
            "--sink-uri" => next["sink_uri"] = json!(options.get("--sink-uri")),
            "--config" => {
                let before = internal_replica(&next["config"])?;
                match strict_config(&options.contents()?, Some(&before)) {
                    Ok(value) => next["config"] = api_replica(&value)?,
                    Err(error) => decode_error = Some(error),
                }
            }
            "--schema-registry" => {
                if !next["config"].is_object() {
                    next["config"] = json!({});
                }
                if !next["config"]["sink"].is_object() {
                    next["config"]["sink"] = json!({});
                }
                next["config"]["sink"]["schema_registry"] = json!(options.get("--schema-registry"));
            }
            "--sort-engine" => {}
            "--sort-dir" => writeln!(
                io.warnings,
                "this flag cannot be updated and will be ignored; flagName=sort-dir"
            )?,
            "--changefeed-id" | "--no-confirm" | "--pd" | "--log-level" | "--log-file"
            | "--key" | "--cert" | "--ca" | "--server" | "--user" | "--password"
            | "--upstream-pd" | "--upstream-ca" | "--upstream-cert" | "--upstream-key"
            | "--keyspace" => {}
            _ => writeln!(
                io.warnings,
                "unsupported flag, please report a bug; flagName={}",
                flag.trim_start_matches('-')
            )?,
        }
    }
    if let Some(error) = decode_error {
        return Err(error);
    }
    Ok(next)
}

async fn create(client: &Client, options: &mut Options, io: &mut Io<'_>) -> Result<()> {
    let replica = prepare_create(options, io).await?;
    validate_create(options, io)?;
    let upstream = pd_config(options, false);
    let mut query = upstream.clone();
    query["id"] = json!(0);
    let (physical, now) = client.tso(query).await?;
    let mut start = options.unsigned("--start-ts")?;
    if start == 0 {
        start = now;
        options
            .values
            .insert("--start-ts".into(), start.to_string());
    }
    if !options.flag("--no-confirm")? {
        confirm_large_gap(physical, start, "create", io)?;
    }
    let mut replica = api_replica(&replica)?;
    let tables = client
        .tables(
            options,
            "/api/v2/verify_table",
            verify_request(
                replica.clone(),
                start,
                options.get("--sink-uri"),
                upstream.clone(),
            ),
        )
        .await?;
    let mut ignore = false;
    if count(&tables, "ineligible_tables") != 0 {
        let force = replica["force_replicate"].as_bool().unwrap_or(false);
        eligibility_warning(&tables, force, io)?;
        if !force && !options.flag("--no-confirm")? {
            ignore = confirm_ineligible(io)?;
        }
    }
    if options.flag("--no-confirm")? {
        ignore = true;
    }
    replica["ignore_ineligible_table"] = json!(ignore);
    let mut request = json!({"keyspace":options.get("--keyspace"),"changefeed_id":options.get("--changefeed-id"),
        "start_ts":start,"target_ts":options.unsigned("--target-ts")?,"sink_uri":options.get("--sink-uri"),"replica_config":replica});
    if options.get("pause") == "true" {
        request["pause"] = json!(true);
    }
    merge(&mut request, upstream);
    let info = client
        .request(
            Method::POST,
            "/api/v2/changefeeds",
            Some(options.get("--keyspace")),
            false,
            Some(request),
        )
        .await?;
    writeln!(
        io.output,
        "Create changefeed successfully!\nID: {}\nInfo: {}",
        info["id"].as_str().unwrap_or(""),
        serde_json::to_string(&info)?
    )?;
    table_summary(&tables, None, options.flag("--verbose")?, io)
}

async fn update(client: &Client, options: &Options, io: &mut Io<'_>) -> Result<()> {
    let mut previous = client.get(options).await?;
    let next = apply_changes(&previous, options, io)?;
    if next["sink_uri"] == "" {
        previous["sink_uri"] = json!("");
    }
    if previous == next {
        writeln!(
            io.output,
            "changefeed config is the same with the old one, do nothing"
        )?;
        return Ok(());
    }
    writeln!(io.output, "Diff of changefeed config:")?;
    writeln!(io.output, "{}", serde_json::to_string_pretty(&next)?)?;
    if !options.flag("--no-confirm")? {
        writeln!(
            io.output,
            "Could you agree to apply changes above to changefeed [Y/N]"
        )?;
        if !read_y_or_n(io)? {
            writeln!(io.output, "No update to changefeed.")?;
            return Ok(());
        }
    }
    let mut request = json!({"keyspace":"","changefeed_id":"","start_ts":0,
        "target_ts":next["target_ts"].as_u64().unwrap_or_default(),"sink_uri":next["sink_uri"],"replica_config":next["config"]});
    merge(&mut request, pd_config(options, true));
    let table_result = client
        .tables(
            options,
            "/api/v2/get_all_tables",
            verify_request(
                request["replica_config"].clone(),
                next["checkpoint_ts"].as_u64().unwrap_or_default(),
                "",
                json!({"ca_path":"","cert_path":"","key_path":""}),
            ),
        )
        .await;
    let (tables, warning) = match table_result {
        Ok(tables) => {
            let mut ignore = false;
            if count(&tables, "ineligible_tables") != 0 {
                let force = next["config"]["force_replicate"].as_bool().unwrap_or(false);
                eligibility_warning(&tables, force, io)?;
                if !force && !options.flag("--no-confirm")? {
                    ignore = confirm_ineligible(io)?;
                }
            }
            if options.flag("--no-confirm")? {
                ignore = true;
            }
            if request["replica_config"].is_null() {
                request["replica_config"] = json!({});
            }
            request["replica_config"]["ignore_ineligible_table"] = json!(ignore);
            (tables, "%!s(<nil>)".to_owned())
        }
        Err(error) => (Value::Null, error.to_string()),
    };
    let info = client
        .request(
            Method::PUT,
            &format!("/api/v2/changefeeds/{}", options.get("--changefeed-id")),
            Some(options.get("--keyspace")),
            false,
            Some(request),
        )
        .await?;
    writeln!(
        io.output,
        "Update changefeed config successfully! \nID: {}\nInfo: {}",
        info["id"].as_str().unwrap_or(""),
        serde_json::to_string(&info)?
    )?;
    table_summary(&tables, Some(&warning), options.flag("--verbose")?, io)
}

async fn resume(client: &Client, options: &mut Options, io: &mut Io<'_>) -> Result<()> {
    let detail = client.get(options).await?;
    let state = detail["state"].as_str().unwrap_or("");
    ensure!(matches!(state,"stopped"|"failed"|"finished"),
        "[CDC:ErrChangefeedUpdateRefused]changefeed update error: can only resume changefeed when it is stopped, failed, or finished, but current state is {state}");
    let (physical, now) = client
        .tso(
            json!({"id":detail["upstream_id"].as_u64().unwrap_or_default(),
        "ca_path":"","cert_path":"","key_path":""}),
        )
        .await?;
    let overwrite = options.get("--overwrite-checkpoint-ts");
    let point = if overwrite.is_empty() {
        0
    } else if overwrite.eq_ignore_ascii_case("now") {
        now
    } else {
        let value = overwrite.parse::<u64>().ok().filter(|n| *n != 0 && overwrite.bytes().all(|b| b.is_ascii_digit()))
            .ok_or_else(|| anyhow!("[CDC:ErrCliInvalidCheckpointTs]invalid overwrite-checkpoint-ts {overwrite}, overwrite-checkpoint-ts only accept 'now' or a valid timestamp in integer"))?;
        ensure!(value<=now,"[CDC:ErrCliCheckpointTsIsInFuture]the overwrite-checkpoint-ts {value} must be smaller than current TSO");
        value
    };
    if !options.flag("--no-confirm")? {
        if overwrite.is_empty() {
            confirm_large_gap(
                physical,
                detail["checkpoint_ts"].as_u64().unwrap_or_default(),
                "resume",
                io,
            )?;
        } else {
            write!(io.output,"You are overwriting the checkpoint of changefeed({}) to {point}, which may lead to data loss or data duplication.\nConfirm that you know what this command will do and use it at your own risk [Y/N]",
                options.get("--changefeed-id"))?;
            if !read_y_or_n(io)? {
                writeln!(io.output, "Abort changefeed resume.")?;
                return Err(aborted("resume"));
            }
        }
    }
    let mut tables = Value::Null;
    let mut warning = "%!s(<nil>)".to_owned();
    if point != 0 {
        let current = client.get(options).await?;
        match client
            .tables(
                options,
                "/api/v2/get_all_tables",
                verify_request(
                    current["config"].clone(),
                    current["checkpoint_ts"].as_u64().unwrap_or_default(),
                    "",
                    json!({"ca_path":"","cert_path":"","key_path":""}),
                ),
            )
            .await
        {
            Ok(value) => {
                if count(&value, "ineligible_tables") != 0 {
                    eligibility_warning(
                        &value,
                        current["config"]["force_replicate"]
                            .as_bool()
                            .unwrap_or(false),
                        io,
                    )?;
                }
                tables = value;
            }
            Err(error) => warning = error.to_string(),
        }
    }
    let mut request = pd_config(options, false);
    request["overwrite_checkpoint_ts"] = json!(point);
    client
        .request(
            Method::POST,
            &format!(
                "/api/v2/changefeeds/{}/resume",
                options.get("--changefeed-id")
            ),
            Some(options.get("--keyspace")),
            false,
            Some(request),
        )
        .await?;
    writeln!(
        io.output,
        "Resume changefeed successfully! \nID: {}",
        options.get("--changefeed-id")
    )?;
    if point != 0 {
        table_summary(&tables, Some(&warning), options.flag("--verbose")?, io)?;
    }
    Ok(())
}

async fn remove(client: &Client, options: &Options, io: &mut Io<'_>) -> Result<()> {
    let id = options.get("--changefeed-id");
    let detail = match client.get(options).await {
        Ok(value) => value,
        Err(error) if error.to_string().contains("ErrChangeFeedNotExists") => {
            writeln!(io.output, "Changefeed not found.\nID: {id}")?;
            return Ok(());
        }
        Err(error) => {
            writeln!(
                io.output,
                "Changefeed remove failed.\nID: {id}\nError: {error}"
            )?;
            return Err(error);
        }
    };
    if let Err(error) = client
        .request(
            Method::DELETE,
            &format!("/api/v2/changefeeds/{id}"),
            Some(options.get("--keyspace")),
            false,
            None,
        )
        .await
    {
        writeln!(
            io.output,
            "Changefeed remove failed.\nID: {id}\nError: {error}"
        )?;
        return Err(error);
    }
    let result = match client.get(options).await {
        Ok(_) => Err(anyhow!(
            "[CDC:ErrChangeFeedDeletionUnfinished]changefeed exists after deletion, {id}"
        )),
        Err(error) if error.to_string().contains("ErrChangeFeedNotExists") => Ok(()),
        Err(error) => Err(error),
    };
    if let Err(error) = result {
        writeln!(
            io.output,
            "Changefeed remove failed.\nID: {id}\nError: {error}"
        )?;
        return Err(error);
    }
    writeln!(
        io.output,
        "Changefeed remove successfully.\nID: {id}\nCheckpointTs: {}\nSinkURI: {}",
        detail["checkpoint_ts"].as_u64().unwrap_or_default(),
        detail["sink_uri"].as_str().unwrap_or("")
    )?;
    Ok(())
}

pub(super) async fn execute(client: &Client, options: &mut Options, io: &mut Io<'_>) -> Result<()> {
    match options.action.as_str() {
        "create" => create(client, options, io).await,
        "update" => update(client, options, io).await,
        "resume" => resume(client, options, io).await,
        "remove" => remove(client, options, io).await,
        "pause" => {
            client
                .request(
                    Method::POST,
                    &format!(
                        "/api/v2/changefeeds/{}/pause",
                        options.get("--changefeed-id")
                    ),
                    Some(options.get("--keyspace")),
                    false,
                    None,
                )
                .await?;
            Ok(())
        }
        "list" => {
            let raw = client
                .request(
                    Method::GET,
                    "/api/v2/changefeeds",
                    Some(options.get("--keyspace")),
                    true,
                    None,
                )
                .await?;
            let value = crate::cli_output::render(
                "list",
                &serde_json::to_vec(&raw)?,
                "",
                options.flag("--all")?,
            )?;
            writeln!(io.output, "{}", serde_json::to_string_pretty(&value)?)?;
            Ok(())
        }
        "query" => {
            let simple = options.flag("--simple")?;
            let path = if simple {
                "/api/v2/changefeeds".to_owned()
            } else {
                format!("/api/v2/changefeeds/{}", options.get("--changefeed-id"))
            };
            let (raw, rust_output) = client
                .request_with_format(Method::GET, &path, Some(options.get("--keyspace")), simple, None)
                .await?;
            let value = if !simple && rust_output {
                raw
            } else {
                crate::cli_output::render(
                    if simple { "simple" } else { "query" },
                    &serde_json::to_vec(&raw)?,
                    options.get("--changefeed-id"),
                    false,
                )?
            };
            writeln!(io.output, "{}", serde_json::to_string_pretty(&value)?)?;
            Ok(())
        }
        action => bail!("unsupported native changefeed command {action}"),
    }
}

pub(super) async fn command(action: &str, supplied: BTreeMap<String, String>) -> Result<()> {
    let mut transport_options = supplied.clone();
    let tls = crate::tls::Transport::new(crate::tls::Spec::cli(&mut transport_options), false)?;
    let credentials = crate::api_auth::Credentials::from_options(&mut transport_options);
    let server = supplied.get("--server").map(String::as_str).unwrap_or("");
    let pd = supplied.get("--pd").map(String::as_str).unwrap_or("");
    ensure!(server.is_empty() || pd.is_empty(),
        "Parameter --pd is deprecated, please use parameter --server instead. These two parameters cannot be specified at the same time.");
    let server = if !pd.is_empty() {
        crate::discovery::validate_cli_pd(pd, tls.cli_tls_enabled())?;
        crate::discovery::server_with(pd, tls.clone()).await?
    } else if server.is_empty() {
        "127.0.0.1:8300".into()
    } else {
        server.into()
    };
    let client = Client {
        http: tls.http().build()?,
        base: Url::parse(&tls.uri(&server, ""))?,
        credentials,
    };
    let mut options = Options::parsed(action, supplied);
    for flag in ["--target-ts", "--start-ts"] {
        options.unsigned(flag)?;
    }
    for flag in [
        "--no-confirm",
        "--simple",
        "--all",
        "--verbose",
        "--disable-gc-check",
    ] {
        options.flag(flag)?;
    }
    if action != "list" && action != "create" {
        ensure!(
            !options.get("--changefeed-id").is_empty(),
            "required flag changefeed-id is not set"
        );
    }
    let stdin = std::io::stdin();
    let mut input = std::io::BufReader::new(stdin);
    let mut output = std::io::stdout();
    let mut stderr = std::io::stderr();
    let mut file = if options.get("--log-file").is_empty() {
        None
    } else {
        Some(
            std::fs::OpenOptions::new()
                .create(true)
                .append(true)
                .open(options.get("--log-file"))?,
        )
    };
    let warnings: &mut (dyn Write + Send) = match file.as_mut() {
        Some(file) => file,
        None => &mut stderr,
    };
    let mut io = Io {
        input: &mut input,
        output: &mut output,
        warnings,
    };
    execute(&client, &mut options, &mut io).await
}
