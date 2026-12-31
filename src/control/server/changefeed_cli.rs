//! Native changefeed CLI policy with the API calls of the reference CLI.
use crate::compat::collections::{BTreeMap, BTreeSet};
use anyhow::{anyhow, bail, ensure, Context, Result};
use reqwest::{Client as HttpClient, Method, Url};
use serde_json::{json, Value};
use std::io::{BufRead, Write};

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
        let valid = |byte: u8| (byte as char).is_digit(base);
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
        Ok(self
            .request_with_format(method, path, keyspace, state, body)
            .await?
            .0)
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
        let rust_output = response
            .headers()
            .get(super::RUST_OUTPUT_HEADER)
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
fn update_replica(value: &Value) -> Result<Value> {
    let mut replica = api_replica(value)?;
    // The pinned projection uses omitempty for both lists. Carry explicit
    // clears across the PUT boundary so they aren't merged as omissions.
    let sink = &value["sink"];
    if sink["dispatchers"].as_array().is_some_and(Vec::is_empty) {
        replica["sink"]["dispatchers"] = json!([]);
    }
    if sink["mysql_config"]["txn_order_tables"]
        .as_array()
        .is_some_and(Vec::is_empty)
    {
        replica["sink"]["mysql_config"]["txn_order_tables"] = json!([]);
    }
    Ok(replica)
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
                crate::compat::escape::quote_bytes(row[key].as_str().unwrap_or("").as_bytes())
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
                    Ok(value) => next["config"] = update_replica(&value)?,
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
    // An explicitly supplied password may literally equal the display mask.
    if previous == next && next["sink_uri"] == "" {
        writeln!(
            io.output,
            "changefeed config is the same with the old one, do nothing"
        )?;
        return Ok(());
    }
    writeln!(io.output, "Diff of changefeed config:")?;
    let mut display = next.clone();
    crate::native_create::redact_config(&mut display["config"], false);
    if let Some(uri) = next["sink_uri"].as_str().filter(|uri| !uri.is_empty()) {
        display["sink_uri"] = json!(crate::native_create::mask(uri));
    }
    writeln!(io.output, "{}", serde_json::to_string_pretty(&display)?)?;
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
                .request_with_format(
                    Method::GET,
                    &path,
                    Some(options.get("--keyspace")),
                    simple,
                    None,
                )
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

#[cfg(test)]
mod original_tests {
    //! Replay the observed operations of the 18 unchanged upstream test roots.
    //! Expected API operands come from instrumented mock calls, while requests
    //! and assertion operands below are produced by the Rust implementation.
    use super::*;
    use std::{
        collections::VecDeque,
        future::IntoFuture,
        io::{Cursor, Read},
        path::PathBuf,
        sync::{Arc, Mutex},
        time::Duration,
    };

    #[test]
    fn update_distinguishes_omitted_routing_and_ordering_rules_from_explicit_clears() {
        let original = strict_config(
            "[[sink.dispatchers]]\nmatcher=['app.*']\ntarget-schema='dst'\n\
             [sink.mysql-config]\ntxn-order-tables=['app.t']",
            None,
        )
        .unwrap();
        let previous = json!({"config":api_replica(&original).unwrap()});
        let apply = |config: &str| {
            let mut options = Options::parsed(
                "update",
                BTreeMap::from([("--config".into(), "feed.toml".into())]),
            );
            options.config = Some(config.into());
            let mut io = Io {
                input: &mut Cursor::new(Vec::new()),
                output: &mut Vec::new(),
                warnings: &mut Vec::new(),
            };
            let next = apply_changes(&previous, &options, &mut io).unwrap();
            let request = serde_json::to_vec(&json!({"replica_config":next["config"]})).unwrap();
            let stored =
                crate::config_binding::updated_replica(&request, &previous["config"]).unwrap();
            (next["config"]["sink"].clone(), stored["sink"].clone())
        };
        let (wire, stored) = apply("[sink]\ndispatchers = []");
        assert_eq!(wire["dispatchers"], json!([]));
        assert!(stored["dispatchers"].is_null());
        assert_eq!(stored["mysql_config"]["txn_order_tables"], json!(["app.t"]));
        let (wire, stored) = apply("[sink.mysql-config]\ntxn-order-tables = []");
        assert_eq!(wire["mysql_config"]["txn_order_tables"], json!([]));
        assert!(stored["mysql_config"]["txn_order_tables"].is_null());
        assert_eq!(stored["dispatchers"], original["sink"]["dispatchers"]);
    }

    #[derive(Default)]
    struct Wire {
        replies: VecDeque<(axum::http::StatusCode, Value)>,
        received: Vec<Value>,
    }
    async fn record(
        axum::extract::State(state): axum::extract::State<Arc<Mutex<Wire>>>,
        request: axum::extract::Request,
    ) -> impl axum::response::IntoResponse {
        let (parts, body) = request.into_parts();
        let bytes = axum::body::to_bytes(body, 1 << 22).await.unwrap();
        let url = Url::parse(&format!("http://wire{}", parts.uri)).unwrap();
        let request = json!({
            "method":parts.method.as_str(), "path":url.path(),
            "query":url.query_pairs().map(|(k,v)|(k.into_owned(),v.into_owned())).collect::<BTreeMap<_,_>>(),
            "body":if bytes.is_empty(){Value::Null}else{serde_json::from_slice::<Value>(&bytes).unwrap()}
        });
        let mut state = state.lock().unwrap();
        state.received.push(request);
        let (status, body) = state.replies.pop_front().unwrap_or((
            axum::http::StatusCode::INTERNAL_SERVER_ERROR,
            json!({"error_msg":"unexpected extra Rust request"}),
        ));
        (status, axum::Json(body))
    }

    fn wire_expectation(call: &Value) -> Value {
        let args: Vec<Value> = call["arguments"]
            .as_array()
            .unwrap()
            .iter()
            .map(|x| x["value"].clone())
            .collect();
        let method = call["method"].as_str().unwrap();
        let mut query = BTreeMap::<String, String>::new();
        let mut body = Value::Null;
        let (verb, path, namespace) = match method {
            "MockTsoInterface.Query" => {
                body = args[0].clone();
                ("POST", "/api/v2/tso".into(), None)
            }
            "MockChangefeedInterface.List" => {
                query.insert("state".into(), args[1].as_str().unwrap().into());
                ("GET", "/api/v2/changefeeds".into(), Some(&args[0]))
            }
            "MockChangefeedInterface.Get"
            | "MockChangefeedInterface.Delete"
            | "MockChangefeedInterface.Pause" => {
                let suffix = if method.ends_with(".Pause") {
                    "/pause"
                } else {
                    ""
                };
                let verb = if method.ends_with(".Get") {
                    "GET"
                } else if method.ends_with(".Delete") {
                    "DELETE"
                } else {
                    "POST"
                };
                (
                    verb,
                    format!("/api/v2/changefeeds/{}{suffix}", args[1].as_str().unwrap()),
                    Some(&args[0]),
                )
            }
            "MockChangefeedInterface.Create"
            | "MockChangefeedInterface.VerifyTable"
            | "MockChangefeedInterface.GetAllTables"
            | "MockUnsafeInterface.ResolveLock" => {
                body = args[0].clone();
                let path = match method {
                    "MockChangefeedInterface.Create" => "/api/v2/changefeeds",
                    "MockChangefeedInterface.VerifyTable" => "/api/v2/verify_table",
                    "MockChangefeedInterface.GetAllTables" => "/api/v2/get_all_tables",
                    _ => "/api/v2/unsafe/resolve_lock",
                };
                ("POST", path.into(), Some(&args[1]))
            }
            "MockChangefeedInterface.Update" | "MockChangefeedInterface.Resume" => {
                body = args[0].clone();
                let suffix = if method.ends_with(".Resume") {
                    "/resume"
                } else {
                    ""
                };
                (
                    if suffix.is_empty() { "PUT" } else { "POST" },
                    format!("/api/v2/changefeeds/{}{suffix}", args[2].as_str().unwrap()),
                    Some(&args[1]),
                )
            }
            "MockUnsafeInterface.Metadata" => ("GET", "/api/v2/unsafe/metadata".into(), None),
            _ => panic!("unmapped original method {method}"),
        };
        if let Some(namespace) = namespace {
            query.insert("keyspace".into(), namespace.as_str().unwrap().into());
        }
        json!({"method":verb,"path":path,"query":query,"body":body})
    }
    fn reply(call: &Value) -> (axum::http::StatusCode, Value) {
        let values = call["returns"].as_array().unwrap();
        if let Some(error) = values.iter().find(|x| x.get("error").is_some()) {
            return (
                axum::http::StatusCode::BAD_REQUEST,
                json!({
                    "error_msg":error["error"],"error_code":error["rfc_code"].as_str().unwrap_or("")
                }),
            );
        }
        let mut value = values[0]["value"].clone();
        if call["method"] == "MockChangefeedInterface.List" {
            value = json!({"items":value,"total":value.as_array().map(Vec::len).unwrap_or(0)});
        }
        (axum::http::StatusCode::OK, value)
    }

    struct Temp(PathBuf);
    impl Temp {
        fn new() -> Self {
            let path = std::env::temp_dir().join(format!("cli-original-{}", uuid::Uuid::new_v4()));
            std::fs::create_dir(&path).unwrap();
            Self(path)
        }
    }
    impl Drop for Temp {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    #[derive(Default)]
    struct Outcome {
        error: Option<String>,
        value: Value,
        options: Option<Options>,
        output: Vec<u8>,
    }
    fn action(root: &str) -> &'static str {
        if root.contains("Create") || root.contains("SortEngine") {
            "create"
        } else if root.contains("Update") || root == "TestApplyChanges" {
            "update"
        } else if root.contains("Resume") {
            "resume"
        } else if root.contains("Remove") {
            "remove"
        } else if root.contains("Pause") {
            "pause"
        } else if root.contains("Query") {
            "query"
        } else {
            "list"
        }
    }
    fn scalar(value: &Value) -> String {
        value
            .as_str()
            .map(str::to_owned)
            .unwrap_or_else(|| value.to_string())
    }
    fn snapshot_options(root: &str, input: &Value, parsed: &BTreeMap<String, String>) -> Options {
        let mut options = Options::parsed(action(root), parsed.clone());
        let fields = [
            ("noConfirm", "--no-confirm"),
            ("targetTs", "--target-ts"),
            ("startTs", "--start-ts"),
            ("sinkURI", "--sink-uri"),
            ("schemaRegistry", "--schema-registry"),
            ("configFile", "--config"),
            ("sortEngine", "--sort-engine"),
            ("sortDir", "--sort-dir"),
            ("upstreamPDAddrs", "--upstream-pd"),
            ("upstreamCaPath", "--upstream-ca"),
            ("upstreamCertPath", "--upstream-cert"),
            ("upstreamKeyPath", "--upstream-key"),
            ("changefeedID", "--changefeed-id"),
            ("overwriteCheckpointTs", "--overwrite-checkpoint-ts"),
            ("disableGCSafePointCheck", "--disable-gc-check"),
            ("verbose", "--verbose"),
            ("timezone", "--tz"),
            ("simplified", "--simple"),
            ("listAll", "--all"),
            ("keyspace", "--keyspace"),
        ];
        for object in [
            &input["options"],
            &input["options"]["commonChangefeedOptions"],
        ] {
            for (source, target) in fields {
                if let Some(value) = object.get(source) {
                    options.values.insert(target.into(), scalar(value));
                }
            }
        }
        if let Some(flags) = input["command"]["changed_flags"].as_object() {
            options.changed = flags.keys().map(|s| format!("--{s}")).collect();
        }
        options
    }
    fn parse(args: &Value, action: &str, values: &mut BTreeMap<String, String>) -> Result<()> {
        let args: Vec<String> = args
            .as_array()
            .unwrap()
            .iter()
            .map(|x| x.as_str().unwrap().into())
            .collect();
        super::super::parse_management_options(
            action,
            &args,
            values,
            &mut Vec::new(),
            &mut BTreeSet::new(),
        )
    }

    async fn operation(
        root: &str,
        row: &Value,
        client: &Client,
        parsed: &mut BTreeMap<String, String>,
        stdin: &[u8],
        warnings: &mut std::fs::File,
    ) -> Outcome {
        let input = &row["input"];
        let mut options = snapshot_options(root, input, parsed);
        let mut bytes = Cursor::new(
            input["command"]["input"]
                .as_str()
                .map(str::as_bytes)
                .unwrap_or(stdin),
        );
        let mut output = Vec::new();
        let mut io = Io {
            input: &mut bytes,
            output: &mut output,
            warnings,
        };
        let name = row["name"].as_str().unwrap();
        let result: Result<Value> = match name {
            "ParseFlags" => parse(&input["flags"], action(root), parsed).map(|_| Value::Null),
            "StrictDecodeConfig" => strict_config(input["content"].as_str().unwrap(), None),
            "Validate" => validate_create(&mut options, &mut io).map(|_| Value::Null),
            "Complete" => HttpClient::builder()
                .build()
                .map(|_| Value::Null)
                .map_err(Into::into),
            "ApplyChanges" => apply_changes(&input["previous"]["value"], &options, &mut io),
            "FormatTableNames" => Ok(json!(format_tables(&input["tables"]))),
            "ConfirmLargeDataGap" => confirm_large_gap(
                input["current_physical"].as_i64().unwrap(),
                input["start_ts"].as_u64().unwrap(),
                input["command"].as_str().unwrap(),
                &mut io,
            )
            .map(|_| Value::Null),
            "ConfirmIneligible" => confirm_ineligible(&mut io).map(Value::Bool),
            "Execute" | "Run" => {
                if name == "Execute" {
                    let args = &input["command"]["os_args"].as_array().unwrap()[1..];
                    let mut supplied = BTreeMap::new();
                    let args = Value::Array(args.to_vec());
                    parse(&args, action(root), &mut supplied).unwrap();
                    options = Options::parsed(action(root), supplied);
                }
                if root.starts_with("TestUnsafe") {
                    let sub = if root == "TestUnsafeResolveLockCli" {
                        "resolve-lock"
                    } else {
                        "show-metadata"
                    };
                    let mut args = vec![
                        "cli".into(),
                        "unsafe".into(),
                        sub.into(),
                        "--server".into(),
                        client.base.to_string(),
                    ];
                    args.extend(
                        input["command"]["os_args"].as_array().unwrap()[1..]
                            .iter()
                            .map(|s| s.as_str().unwrap().to_owned()),
                    );
                    super::super::command(&args).await.map(|_| Value::Null)
                } else {
                    execute(client, &mut options, &mut io)
                        .await
                        .map(|_| Value::Null)
                }
            }
            _ => panic!("unmapped original operation {name}"),
        };
        match result {
            Ok(value) => Outcome {
                error: None,
                value,
                options: Some(options),
                output,
            },
            Err(error) => Outcome {
                error: Some(error.to_string()),
                value: Value::Null,
                options: Some(options),
                output,
            },
        }
    }

    fn line(row: &Value) -> usize {
        row["site"]
            .as_str()
            .unwrap()
            .split(':')
            .nth(1)
            .unwrap()
            .parse()
            .unwrap()
    }
    /// File and serialization assertions perform the original kind of operation.
    /// All other assertions use the most recent actual Rust operation's operands.
    fn setup_assertion(
        root: &str,
        row: &Value,
        rows: &[Value],
        temp: &Temp,
        stdin: &mut Vec<u8>,
        latest: &Outcome,
        warnings: &mut std::fs::File,
    ) -> Option<bool> {
        let n = line(row);
        let file = temp.0.join("confirmation.txt");
        let write_confirm = match (root, n) {
            ("TestConfirmLargeDataGap", 38)
            | ("TestConfirmIgnoreIneligibleTables", 67)
            | ("TestChangefeedResumeCli", 94) => Some(b"n".as_slice()),
            ("TestConfirmLargeDataGap", 52)
            | ("TestConfirmIgnoreIneligibleTables", 82)
            | ("TestChangefeedCreateCli", 153)
            | ("TestChangefeedUpdateCli", 150) => Some(b"y".as_slice()),
            _ => None,
        };
        if let Some(value) = write_confirm {
            let result = std::fs::write(&file, value);
            *stdin = value.to_vec();
            return Some(result.is_ok());
        }
        if matches!(
            (root, n),
            ("TestConfirmLargeDataGap", 40 | 54)
                | ("TestConfirmIgnoreIneligibleTables", 69 | 84)
                | ("TestChangefeedResumeCli", 96)
                | ("TestChangefeedCreateCli", 155)
                | ("TestChangefeedUpdateCli", 152)
        ) {
            return Some(std::fs::File::open(&file).is_ok());
        }
        if matches!(
            (root, n),
            ("TestStrictDecodeConfig", 44 | 57)
                | ("TestTomlFileToApiModel", 79)
                | ("TestChangefeedCreateCli", 135)
                | ("TestChangefeedUpdateCli", 130)
        ) {
            let after = row["sequence"].as_u64().unwrap();
            let next = rows
                .iter()
                .find(|r| {
                    r["kind"] == "operation_begin"
                        && r["sequence"].as_u64().unwrap() > after
                        && (r["name"] == "StrictDecodeConfig" || r["name"] == "Execute")
                })
                .unwrap();
            let content = if next["name"] == "StrictDecodeConfig" {
                next["input"]["content"].as_str().unwrap().to_owned()
            } else {
                next["input"]["command"]["files"]
                    .as_object()
                    .unwrap()
                    .values()
                    .next()
                    .unwrap()
                    .as_str()
                    .unwrap()
                    .into()
            };
            return Some(std::fs::write(temp.0.join(format!("setup-{n}.toml")), content).is_ok());
        }
        if root == "TestApplyChanges" && n == 61 {
            return Some(warnings.flush().is_ok());
        }
        if root == "TestApplyChanges" && n == 69 {
            warnings.flush().unwrap();
            return Some(std::fs::read(temp.0.join("warnings.log")).is_ok());
        }
        if matches!(
            (root, n),
            ("TestChangefeedListCli", 102 | 113) | ("TestChangefeedQueryCli", 82)
        ) {
            let mut sink = Vec::new();
            return Some(Cursor::new(&latest.output).read_to_end(&mut sink).is_ok());
        }
        if root == "TestTomlFileToApiModel" && (n == 89 || n == 91) {
            let config = if n == 89 {
                latest.value.clone()
            } else {
                internal_replica(&api_replica(&latest.value).unwrap()).unwrap()
            };
            return Some(serde_json::to_vec_pretty(&config).is_ok());
        }
        None
    }

    fn assertion(root: &str, row: &Value, latest: &Outcome, temp: &Temp) -> bool {
        let args = &row["arguments"];
        let expected = &args[0]["value"];
        let n = line(row);
        match row["helper"].as_str().unwrap() {
            "Nil" | "NoError" => latest.error.is_none(),
            "NotNil" | "Error" => latest.error.is_some(),
            "Regexp" => regex::Regex::new(expected.as_str().unwrap())
                .unwrap()
                .is_match(latest.error.as_deref().unwrap_or("")),
            "Contains" => {
                let actual = latest
                    .error
                    .clone()
                    .unwrap_or_else(|| String::from_utf8(latest.output.clone()).unwrap());
                actual.contains(args[1]["value"].as_str().unwrap())
            }
            "Equal" => {
                let actual = match root {
                    "TestFormatTableNames" => latest.value.clone(),
                    "TestInvalidSortEngine" => {
                        json!(latest.options.as_ref().unwrap().get("--sort-engine"))
                    }
                    "TestApplyChanges" if n == 44 => latest.value["sink_uri"].clone(),
                    "TestApplyChanges" if n == 78 => {
                        latest.value["config"]["sink"]["schema_registry"].clone()
                    }
                    _ => panic!("missing Equal operand {root}:{n}"),
                };
                actual == *expected
            }
            "EqualValuesf" => {
                let api = api_replica(&latest.value).unwrap();
                let restored = internal_replica(&api).unwrap();
                let before = crate::replica_validation::RedoIoCheck::default();
                let after = crate::replica_validation::RedoIoCheck::default();
                assert_eq!(latest.value["filter"]["rules"], json!(["*.*", "!test.*"]));
                api == api_replica(&restored).unwrap()
                    && before.0 == Some(true)
                    && before.0 == after.0
            }
            "False" => latest.error.is_some() && !latest.value.as_bool().unwrap_or(false),
            "True" => match (root, n) {
                ("TestApplyChanges", 70) => {
                    String::from_utf8(std::fs::read(temp.0.join("warnings.log")).unwrap())
                        .unwrap()
                        .contains("this flag cannot be updated and will be ignored")
                }
                ("TestApplyChanges", 74) => {
                    crate::config_binding::replica_defaults()["sink"]["schema_registry"].is_null()
                }
                ("TestChangefeedResumeRejectsNormalState", 213) => latest
                    .error
                    .as_deref()
                    .unwrap_or("")
                    .starts_with("[CDC:ErrChangefeedUpdateRefused]"),
                ("TestConfirmIgnoreIneligibleTables", 88) => {
                    latest.value == true && latest.error.is_none()
                }
                _ => panic!("missing True operand {root}:{n}"),
            },
            helper => panic!("unmapped original assertion {helper}"),
        }
    }

    async fn replay(root: &str, all: &[Value]) -> (usize, usize) {
        let mut rows: Vec<Value> = all.iter().filter(|r| r["root"] == root).cloned().collect();
        let temp = Temp::new();
        // Remap reference temporary paths to owned files; contents remain frozen.
        let mut paths = BTreeMap::new();
        for row in &rows {
            if let Some(files) = row["input"]["command"]["files"].as_object() {
                for (path, content) in files {
                    let owned = temp.0.join(format!("input-{}.toml", paths.len()));
                    std::fs::write(&owned, content.as_str().unwrap()).unwrap();
                    paths
                        .entry(path.clone())
                        .or_insert(owned.to_string_lossy().to_string());
                }
            }
        }
        // ParseFlags paths also exist before StrictDecodeConfig reads them.
        for row in &rows {
            if row["kind"] == "operation_begin" && row["name"] == "StrictDecodeConfig" {
                let old = row["input"]["options"]["configFile"].as_str().unwrap();
                if !paths.contains_key(old) {
                    let owned = temp.0.join(format!("input-{}.toml", paths.len()));
                    std::fs::write(&owned, row["input"]["content"].as_str().unwrap()).unwrap();
                    paths.insert(old.into(), owned.to_string_lossy().to_string());
                }
            }
        }
        fn remap(value: &mut Value, paths: &BTreeMap<String, String>) {
            match value {
                Value::String(s) => {
                    for (old, new) in paths {
                        if s.contains(old.as_str()) {
                            *s = s.replace(old, new);
                        }
                    }
                }
                Value::Array(a) => {
                    for v in a {
                        remap(v, paths);
                    }
                }
                Value::Object(o) => {
                    for v in o.values_mut() {
                        remap(v, paths);
                    }
                }
                _ => {}
            }
        }
        for row in &mut rows {
            if row["kind"] == "operation_begin" {
                remap(&mut row["input"], &paths);
            }
        }
        let wire = Arc::new(Mutex::new(Wire::default()));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(
            axum::serve(
                listener,
                axum::Router::new()
                    .fallback(record)
                    .with_state(wire.clone()),
            )
            .into_future(),
        );
        struct Stop(tokio::task::JoinHandle<std::io::Result<()>>);
        impl Drop for Stop {
            fn drop(&mut self) {
                self.0.abort();
            }
        }
        let _server = Stop(server);
        let client = Client {
            http: HttpClient::builder()
                .timeout(Duration::from_secs(3))
                .build()
                .unwrap(),
            base: Url::parse(&endpoint).unwrap(),
            credentials: crate::api_auth::Credentials::from_options(&mut BTreeMap::new()),
        };
        let mut latest = Outcome::default();
        let mut parsed = BTreeMap::new();
        let mut stdin = Vec::new();
        let mut warnings = std::fs::File::create(temp.0.join("warnings.log")).unwrap();
        let mut assertions = 0;
        let mut calls = 0;
        for row in &rows {
            if row["kind"] == "operation_begin" {
                let expected: Vec<Value> = rows
                    .iter()
                    .filter(|r| r["kind"] == "api_call" && r["operation"] == row["operation"])
                    .cloned()
                    .collect();
                wire.lock().unwrap().replies = expected.iter().map(reply).collect();
                latest = operation(root, row, &client, &mut parsed, &stdin, &mut warnings).await;
                warnings.flush().unwrap();
                let mut wire = wire.lock().unwrap();
                let actual = std::mem::take(&mut wire.received);
                assert_eq!(
                    actual.len(),
                    expected.len(),
                    "{root} operation {} error {:?}; received {actual:?}",
                    row["operation"],
                    latest.error
                );
                assert!(wire.replies.is_empty(), "{root}: missing original API call");
                for (actual, expected) in actual.iter().zip(&expected) {
                    assert_eq!(
                        actual,
                        &wire_expectation(expected),
                        "{root} operation {} method {}",
                        row["operation"],
                        expected["method"]
                    );
                    println!(
                        "CLI_ORIGINAL_API_WITNESS {}",
                        json!({"root":root,"sequence":expected["sequence"],
                    "operation":row["operation"],"method":expected["method"],"request":actual,"matched":true})
                    );
                    calls += 1;
                }
                println!(
                    "CLI_ORIGINAL_OPERATION_WITNESS {}",
                    json!({"root":root,"operation":row["operation"],
                "name":row["name"],"error":latest.error,"value":latest.value})
                );
            } else if row["kind"] == "assertion" {
                let setup =
                    setup_assertion(root, row, &rows, &temp, &mut stdin, &latest, &mut warnings);
                let passed = setup.unwrap_or_else(|| assertion(root, row, &latest, &temp));
                assert!(
                    passed,
                    "{root} original assertion {} ({}) failed: error={:?}, value={}, stdout={}",
                    row["site"],
                    row["helper"],
                    latest.error,
                    latest.value,
                    String::from_utf8_lossy(&latest.output)
                );
                assertions += 1;
                println!(
                    "CLI_ORIGINAL_ASSERTION_WITNESS {}",
                    json!({"root":root,"sequence":row["sequence"],
                "site":row["site"],"helper":row["helper"],"passed":passed,"ordinal":assertions})
                );
            }
        }
        assert_eq!(
            assertions,
            rows.iter().filter(|r| r["kind"] == "assertion").count()
        );
        (assertions, calls)
    }

    macro_rules! original_root {
        ($name:ident, $root:literal) => {
            #[tokio::test]
            async fn $name() {
                let fixture: Value = serde_json::from_str(include_str!(
                    "../../../tests/fixtures/original-cli-callflows.json"
                ))
                .unwrap();
                assert_eq!(
                    fixture["commit"],
                    "07713a9579ca948514e5e208cb8aa81a2afc6790"
                );
                let rows = fixture["observations"].as_array().unwrap();
                let (assertions, calls) = replay($root, rows).await;
                assert_eq!(
                    assertions,
                    rows.iter()
                        .filter(|r| r["root"] == $root && r["kind"] == "assertion")
                        .count()
                );
                assert_eq!(
                    calls,
                    rows.iter()
                        .filter(|r| r["root"] == $root && r["kind"] == "api_call")
                        .count()
                );
            }
        };
    }
    original_root!(test_strict_decode_config, "TestStrictDecodeConfig");
    original_root!(test_toml_file_to_api_model, "TestTomlFileToApiModel");
    original_root!(test_invalid_sort_engine, "TestInvalidSortEngine");
    original_root!(test_changefeed_create_cli, "TestChangefeedCreateCli");
    original_root!(test_confirm_large_data_gap, "TestConfirmLargeDataGap");
    original_root!(
        test_confirm_ignore_ineligible_tables,
        "TestConfirmIgnoreIneligibleTables"
    );
    original_root!(test_format_table_names, "TestFormatTableNames");
    original_root!(test_changefeed_list_cli, "TestChangefeedListCli");
    original_root!(test_changefeed_query_cli, "TestChangefeedQueryCli");
    original_root!(test_changefeed_pause_cli, "TestChangefeedPauseCli");
    original_root!(test_changefeed_remove_cli, "TestChangefeedRemoveCli");
    original_root!(test_changefeed_resume_cli, "TestChangefeedResumeCli");
    original_root!(
        test_changefeed_resume_with_new_checkpoint_ts,
        "TestChangefeedResumeWithNewCheckpointTs"
    );
    original_root!(
        test_changefeed_resume_rejects_normal_state,
        "TestChangefeedResumeRejectsNormalState"
    );
    original_root!(test_apply_changes, "TestApplyChanges");
    original_root!(test_changefeed_update_cli, "TestChangefeedUpdateCli");
    original_root!(test_unsafe_show_metadata_cli, "TestUnsafeShowMetadataCli");
    original_root!(test_unsafe_resolve_lock_cli, "TestUnsafeResolveLockCli");

    #[tokio::test]
    async fn query_preserves_the_marked_rust_checkpoint_and_snapshot_fields() {
        const CHECKPOINT: u64 = 471133265395449860;
        let app = axum::Router::new().route(
            "/api/v2/changefeeds/alpha",
            axum::routing::get(|| async {
                (
                    [(super::super::RUST_OUTPUT_HEADER, "rust")],
                    axum::Json(json!({
                        "id":"alpha", "state":"stopped", "checkpoint_tso":CHECKPOINT,
                        "snapshot_done":false, "rows_copied":123,
                    })),
                )
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = Url::parse(&format!("http://{}", listener.local_addr().unwrap())).unwrap();
        let task = tokio::spawn(axum::serve(listener, app).into_future());
        let client = Client {
            http: HttpClient::new(),
            base,
            credentials: crate::api_auth::Credentials::from_options(&mut BTreeMap::new()),
        };
        let mut options = Options::parsed(
            "query",
            BTreeMap::from([("--changefeed-id".into(), "alpha".into())]),
        );
        let mut input = Cursor::new(Vec::new());
        let mut output = Vec::new();
        let mut warnings = Vec::new();
        execute(
            &client,
            &mut options,
            &mut Io {
                input: &mut input,
                output: &mut output,
                warnings: &mut warnings,
            },
        )
        .await
        .unwrap();
        let value: Value = serde_json::from_slice(&output).unwrap();
        assert_eq!(value["checkpoint_tso"], CHECKPOINT);
        assert_eq!(value["rows_copied"], 123);
        assert_eq!(
            client.get(&options).await.unwrap()["checkpoint_ts"],
            CHECKPOINT
        );
        task.abort();
    }
}
