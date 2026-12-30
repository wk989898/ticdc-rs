use super::*;

const USAGE: &str = "ticdc-rs version
ticdc-rs decode-open [--compression none|snappy|lz4]
ticdc-rs decode-canal [--compression none|snappy|lz4] [--extension true|false] [--claim-storage URI] [--upstream MYSQL_URI]
ticdc-rs decode-debezium [--extension true|false] [--disable-schema true|false] [--time-zone ZONE]
ticdc-rs decode-simple [--encoding-format json|avro] [--compression none|snappy|lz4] [--claim-storage URI] [--upstream MYSQL_URI]
ticdc-rs decode-avro [--schema-registry URL] [--config AVRO.json]
ticdc-rs decode-csv --table-info TABLE.json --schema DATABASE [--config CSV.json]
ticdc-rs migrate-sql-metadata --downstream MYSQL_URI
ticdc-rs [server --listen 127.0.0.1:8300 --data-dir .ticdc-rs]
ticdc-rs cli tso query --pd http://127.0.0.1:2379
ticdc-rs cli changefeed move-table -c ID -t TABLE_ID -d CAPTURE_ID [--mode 0] [--wait=true]
ticdc-rs cli changefeed <create|update|list|query|pause|resume|remove> [--server URL] [--changefeed-id ID] [--table DB.TABLE | --filter RULE ...] [--case-sensitive true|false] [--sink-uri kafka://HOST:9092/TOPIC | pulsar://HOST:6650/TOPIC | s3://BUCKET/PREFIX] [--routes JSON] [--schema-registry URL] [--start-ts N] [--snapshot 0|1] [--force-replicate true|false] [--snapshot-batch-size N] [--sorter-memory-quota-bytes N] [--sorter-disk-quota-bytes N] [--redo-storage file:///ABS/BASE] [--redo-disk-quota-bytes N] [--redo-retention-seconds N|none] [--paused]
No subcommand: standalone replication using UPSTREAM/DOWNSTREAM/PD/STATUS/TABLE.";

pub async fn command(args: &[String]) -> Result<()> {
    let (command, rest) = args.split_first().context("missing command")?;
    match command.as_str() {
        "decode-csv" => crate::storage::csv::decoder::command(rest),
        "decode-open" => crate::open::decoder::command(rest),
        "decode-debezium" => crate::debezium::decoder::command(rest),
        "decode-canal" => crate::canal::decoder::command(rest).await,
        "decode-simple" => crate::simple::decoder::command(rest).await,
        "decode-avro" => crate::avro::decoder::command(rest).await,
        "migrate-sql-metadata" => crate::sql_metadata_migration::command(rest).await,
        "redo" => crate::redo::command(rest).await,
        "version" => version(rest),
        "server" => start_server(rest).await,
        "--help" | "-h" => {
            println!("{USAGE}");
            Ok(())
        }
        _ => management(args).await,
    }
}

fn version(args: &[String]) -> Result<()> {
    let mut help = false;
    let mut flags = true;
    let mut positional = false;
    for arg in args {
        if flags && arg == "--" {
            flags = false;
            continue;
        }
        if flags {
            let (key, value) = arg.split_once('=').unwrap_or((arg, "true"));
            let help_flag = key == "--help"
                || key.strip_prefix('-').is_some_and(|short| {
                    !short.is_empty() && short.bytes().all(|byte| byte == b'h')
                });
            if help_flag {
                help = cli_bool(value)?;
                continue;
            }
            ensure!(!arg.starts_with('-') || arg == "-", "unknown flag {arg}");
        }
        positional = true;
    }
    if help {
        println!("Output version information\n\nUsage:\n  ticdc-rs version [flags]\n\nFlags:\n  -h, --help   help for version");
        return Ok(());
    }
    ensure!(!positional, "version accepts no arguments");
    println!(
        "Release Version: {}\nGit Commit Hash: {}\nGit Branch: {}\nUTC Build Time: {}\nFailpoint Build: {}\nKernel Type: {}\nImplementation: Rust",
        crate::native_create::VERSION,
        env!("TICDC_RS_GIT_COMMIT_HASH"),
        env!("TICDC_RS_GIT_BRANCH"),
        env!("TICDC_RS_UTC_BUILD_TIME"),
        cfg!(feature = "failpoints"),
        crate::kernel::Kind::compiled().name()
    );
    if let Some(source) = option_env!("TICDC_RS_INTEGRATION_SOURCE") {
        println!("Integration Source SHA-256: {source}");
    }
    Ok(())
}

async fn start_server(args: &[String]) -> Result<()> {
    let Some(mut options) =
        crate::server_options::Options::parse(args).inspect_err(|_| eprintln!("{SERVER_USAGE}"))?
    else {
        println!("{SERVER_USAGE}");
        return Ok(());
    };
    crate::redaction::initialize(options.redact);
    crate::logging::init(options.log_file.as_deref(), options.log_level)?;
    options.puller.install()?;
    crate::sorter::set_large_txn_threshold(options.large_txn_threshold)?;
    options.event_store.install()?;
    options.schema_store.clone().install()?;
    if options.security.required && options.security.legacy_metadata_reads {
        log::info!("Classic legacy changefeed metadata reads enabled");
    }
    crate::sql_timestamp::initialize(&options.timezone)?;
    let mut base = Config::from_env_with_sorter(crate::sorter::Spec::managed())?;
    base.tls = crate::tls::Transport::new(options.tls.clone(), true)?;
    if let Some(pd) = options.pd.take() {
        let changed = pd != base.pd;
        base.pd = pd;
        if crate::kernel::Kind::compiled().classic() && (changed || base.tls.active()) {
            base.bind_source().await?;
        }
    }
    log::info!(
        "starting control server cluster-id={} pd={}",
        options.cluster_id,
        base.pd
    );
    serve(base, options).await
}

fn validate_options(
    action_name: &str,
    options: &BTreeMap<String, String>,
    filters: &[String],
) -> Result<()> {
    ensure!(
        filters.is_empty() || action_name == "create",
        "--filter is only valid for create"
    );
    for option in options.keys() {
        let allowed = matches!(
            option.as_str(),
            "--server"
                | "--pd"
                | "--keyspace"
                | "--user"
                | "--password"
                | "--ca"
                | "--cert"
                | "--key"
                | "--log-level"
                | "--log-file"
        ) || (action_name == "query" && option == "--simple")
            || (action_name == "list" && option == "--all")
            || (table_command(action_name) && matches!(option.as_str(), "--table-id" | "--mode"))
            || (matches!(action_name, "move-table" | "move-split-table")
                && option == "--target-node-id")
            || (action_name == "move-table" && option == "--wait")
            || (action_name == "update"
                && matches!(option.as_str(), "--sink-uri" | "--no-confirm" | "--config"))
            || (action_name == "resume"
                && matches!(
                    option.as_str(),
                    "--overwrite-checkpoint-ts"
                        | "--no-confirm"
                        | "--upstream-pd"
                        | "--upstream-ca"
                        | "--upstream-cert"
                        | "--upstream-key"
                        | "--verbose"
                ))
            || (action_name != "list" && option == "--changefeed-id")
            || (matches!(action_name, "create" | "update")
                && matches!(
                    option.as_str(),
                    "--sorter-memory-quota-bytes"
                        | "--target-ts"
                        | "--sorter-disk-quota-bytes"
                        | "--redo-disk-quota-bytes"
                        | "--redo-retention-seconds"
                        | "--integrity-check-level"
                        | "--corruption-handle-level"
                        | "--schema-registry"
                        | "--sort-engine"
                        | "--sort-dir"
                        | "--upstream-pd"
                        | "--upstream-ca"
                        | "--upstream-cert"
                        | "--upstream-key"
                        | "--verbose"
                ))
            || (action_name == "create"
                && matches!(
                    option.as_str(),
                    "--table"
                        | "--config"
                        | "--start-ts"
                        | "--snapshot"
                        | "--snapshot-batch-size"
                        | "--paused"
                        | "--case-sensitive"
                        | "--sink-uri"
                        | "--routes"
                        | "--redo-storage"
                        | "--force-replicate"
                        | "--tz"
                        | "--no-confirm"
                        | "--disable-gc-check"
                ));
        ensure!(allowed, "unsupported option {option} for {action_name}");
    }
    Ok(())
}

async fn management(args: &[String]) -> Result<()> {
    let normalized = management_cli_args(args)?;
    let args = normalized.as_slice();
    if args[1] == "tso" {
        return query_tso(&args[2..]).await;
    }
    if args[1] == "unsafe" {
        return unsafe_ops::command(&args[2..]).await;
    }
    let action = args[2].as_str();
    if args[1] == "capture" {
        ensure!(action == "list", "unsupported capture command {action}");
    }
    let mut options = BTreeMap::new();
    let mut filters = Vec::new();
    let mut duplicate_options = BTreeSet::new();
    parse_management_options(
        action,
        &args[3..],
        &mut options,
        &mut filters,
        &mut duplicate_options,
    )?;
    validate_options(action, &options, &filters)?;
    let legacy_create = !filters.is_empty()
        || options.keys().any(|key| {
            matches!(
                key.as_str(),
                "--table"
                    | "--snapshot"
                    | "--snapshot-batch-size"
                    | "--paused"
                    | "--routes"
                    | "--redo-storage"
                    | "--redo-disk-quota-bytes"
                    | "--redo-retention-seconds"
                    | "--sorter-memory-quota-bytes"
                    | "--sorter-disk-quota-bytes"
            )
        });
    let native_changefeed = args[1] == "changefeed"
        && matches!(
            action,
            "create" | "update" | "resume" | "remove" | "pause" | "list" | "query"
        )
        && !legacy_create
        && options
            .get("--changefeed-id")
            .is_none_or(|id| id.is_empty() || crate::native_create::valid_id(id));
    if native_changefeed {
        return changefeed_cli::command(action, options).await;
    }
    ensure!(
        duplicate_options.is_empty() || matches!(action, "list" | "query") || table_command(action),
        "duplicate option {}",
        duplicate_options.first().map_or("", String::as_str)
    );
    request(
        action,
        args[1] == "capture",
        options,
        filters,
        legacy_create,
    )
    .await
}

async fn list_captures(
    url: &str,
    tls: &crate::tls::Transport,
    credentials: &crate::api_auth::Credentials,
) -> Result<()> {
    let response = tls
        .http()
        .timeout(Duration::from_secs(30))
        .build()?
        .get(format!("{}/api/v2/captures", url.trim_end_matches('/')));
    let response = credentials.apply(response).send().await?;
    let status = response.status();
    let value: Value = response.json().await?;
    ensure!(status.is_success(), "HTTP {status}: {value}");
    let items = value["items"].as_array().context("missing capture list")?;
    let captures = items
        .iter()
        .map(|item| {
            json!({
                "id": item["id"], "is-owner": item["is_owner"],
                "address": item["address"], "cluster-id": item["cluster_id"]
            })
        })
        .collect::<Vec<_>>();
    println!("{}", serde_json::to_string_pretty(&captures)?);
    Ok(())
}

fn parse_filter(filters: Vec<String>, case_sensitive: &str) -> Result<Value> {
    let mut rules = Vec::new();
    for rule in filters {
        if let Some(path) = rule.strip_prefix('@') {
            for line in fs::read_to_string(path)?.lines() {
                ensure!(
                    !line.trim_start().starts_with('@'),
                    "recursive filter file imports are unsupported"
                );
                rules.push(line.to_string());
            }
        } else {
            rules.push(rule);
        }
    }
    let filter = crate::filter::Spec {
        rules,
        case_sensitive: case_sensitive.parse()?,
    };
    filter.compile()?;
    Ok(serde_json::to_value(filter)?)
}

fn set_redo_limits(
    consistent: &mut crate::redo::managed::Consistent,
    redo_disk: &str,
    redo_retention: &str,
) -> Result<()> {
    if !redo_disk.is_empty() {
        consistent.disk_quota_bytes = redo_disk.parse()?;
    }
    if !redo_retention.is_empty() {
        consistent.retention_seconds = if redo_retention == "none" {
            None
        } else {
            Some(redo_retention.parse()?)
        };
    }
    consistent.enabled()?;
    Ok(())
}

fn set_integrity(
    integrity: &mut crate::integrity::Spec,
    integrity_level: &str,
    corruption_level: &str,
) -> Result<()> {
    if !integrity_level.is_empty() {
        integrity.integrity_check_level = integrity_level.to_owned();
    }
    if !corruption_level.is_empty() {
        integrity.corruption_handle_level = corruption_level.to_owned();
    }
    integrity.validate()?;
    Ok(())
}

fn confirm(prompt: String, action: &str) -> Result<()> {
    eprint!("{prompt} [y/N] ");
    let mut answer = String::new();
    std::io::stdin().read_line(&mut answer)?;
    let answer = answer.trim();
    ensure!(
        answer.eq_ignore_ascii_case("y") || answer.eq_ignore_ascii_case("yes"),
        "{action} cancelled"
    );
    Ok(())
}

async fn resume_checkpoint(
    client: &reqwest::Client,
    endpoint: &reqwest::Url,
    overwrite: &str,
) -> Result<u64> {
    let mut tso = endpoint.clone();
    tso.set_path("/api/v2/tso");
    let response = client.post(tso).json(&json!({})).send().await?;
    let status = response.status();
    let value: Value = response.json().await?;
    ensure!(status.is_success(), "HTTP {status}: {value}");
    let now = (value["timestamp"]
        .as_u64()
        .context("missing TSO timestamp")?
        << 18)
        | value["logic_time"]
            .as_u64()
            .context("missing TSO logical time")?;
    let point = if overwrite.eq_ignore_ascii_case("now") {
        now
    } else {
        overwrite
            .parse::<u64>()
            .ok()
            .filter(|v| *v != 0 && overwrite.bytes().all(|b| b.is_ascii_digit()))
            .with_context(|| {
                format!("[CDC:ErrCliInvalidCheckpointTs]invalid checkpoint-ts {overwrite}")
            })?
    };
    ensure!(
        point <= now,
        "[CDC:ErrCliCheckpointTsIsInFuture]checkpoint {point} is greater than current TSO {now}"
    );
    Ok(point)
}

async fn request(
    action: &str,
    capture: bool,
    mut options: BTreeMap<String, String>,
    filters: Vec<String>,
    legacy_create: bool,
) -> Result<()> {
    let force_replicate_requested = options.contains_key("--force-replicate");
    let id_requested = options.contains_key("--changefeed-id");
    let case_sensitive_requested = options.contains_key("--case-sensitive");
    let schema_registry_requested = options.contains_key("--schema-registry");
    if options.remove("--tz").is_some_and(|tz| tz != "SYSTEM") {
        println!("[WARN] --tz is deprecated in changefeed settings.");
    }
    let tls = crate::tls::Transport::new(crate::tls::Spec::cli(&mut options), false)?;
    let credentials = crate::api_auth::Credentials::from_options(&mut options);
    let mut take = |key: &str, default: &str| options.remove(key).unwrap_or_else(|| default.into());
    let server = take("--server", "");
    let pd = take("--pd", "");
    ensure!(server.is_empty() || pd.is_empty(), "Parameter --pd is deprecated, please use parameter --server instead. These two parameters cannot be specified at the same time.");
    let url = if !pd.is_empty() {
        crate::discovery::validate_cli_pd(&pd, tls.cli_tls_enabled())?;
        crate::discovery::server_with(&pd, tls.clone()).await?
    } else if !server.is_empty() {
        server
    } else {
        "127.0.0.1:8300".into()
    };
    let url = tls.uri(&url, "");
    if capture {
        ensure!(
            options.is_empty() && filters.is_empty(),
            "capture list accepts only --server or --pd"
        );
        return list_captures(&url, &tls, &credentials).await;
    }
    if table_command(action) {
        return move_table_command(action, &url, &mut options, &credentials, &tls).await;
    }
    let id = take("--changefeed-id", "");
    // TiCDC defaults pause/create to an empty keyspace. Rust extension
    // endpoints retain their existing default selector.
    let native_selector = (id.is_empty() || crate::native_create::valid_id(&id))
        && (action != "create" || !legacy_create);
    let keyspace = take(
        "--keyspace",
        if native_selector && matches!(action, "pause" | "create") {
            ""
        } else {
            "default"
        },
    );
    let overwrite = take("--overwrite-checkpoint-ts", "");
    let no_confirm = cli_bool(&take("--no-confirm", "false"))?;
    let simple = cli_bool(&take("--simple", "false"))?;
    let all = cli_bool(&take("--all", "false"))?;
    let resume_pd = take("--upstream-pd", "");
    let resume_ca = take("--upstream-ca", "");
    let resume_cert = take("--upstream-cert", "");
    let resume_key = take("--upstream-key", "");
    let table = take("--table", "");
    let config_file = take("--config", "");
    ensure!(config_file.is_empty() || !legacy_create, "--config requires native changefeed configuration; choose native configuration or Rust extension flags");
    let snapshot = take("--snapshot", "1");
    let start_ts = take("--start-ts", "");
    let target_ts = take("--target-ts", "");
    let batch_size = take("--snapshot-batch-size", "256");
    let paused = take("--paused", "false");
    let force_replicate = take("--force-replicate", "false").parse::<bool>()?;
    let integrity_level = take("--integrity-check-level", "");
    let corruption_level = take("--corruption-handle-level", "");
    let case_sensitive = take("--case-sensitive", "true");
    let sink_uri = take("--sink-uri", "");
    let schema_registry = take("--schema-registry", "");
    ensure!(
        schema_registry.is_empty() || !legacy_create,
        "--schema-registry requires a native changefeed"
    );
    let routes = take("--routes", "[]");
    let memory = take("--sorter-memory-quota-bytes", "");
    let disk = take("--sorter-disk-quota-bytes", "");
    let redo_storage = take("--redo-storage", "");
    let redo_disk = take("--redo-disk-quota-bytes", "");
    let redo_retention = take("--redo-retention-seconds", "");
    ensure!(
        options.is_empty(),
        "unknown CLI options: {:?}",
        options.keys()
    );
    ensure!(
        start_ts.is_empty() || action == "create",
        "--start-ts is only valid for create"
    );
    ensure!(
        matches!(
            action,
            "create" | "update" | "list" | "query" | "pause" | "resume" | "remove"
        ),
        "unknown changefeed action {action}"
    );
    if action == "query" && simple {
        ensure!(id_requested, "required flag changefeed-id is not set");
    } else if action != "list" && !(action == "create" && id.is_empty() && !legacy_create) {
        validate_id(&id)?;
    }
    let path = if action == "create" && legacy_create {
        "/api/rust/changefeeds".into()
    } else if action == "list" || action == "create" || (action == "query" && simple) {
        "/api/v2/changefeeds".into()
    } else if matches!(action, "pause" | "resume") {
        format!("/api/v2/changefeeds/{id}/{action}")
    } else {
        format!("/api/v2/changefeeds/{id}")
    };
    let mut endpoint = reqwest::Url::parse(&url)?;
    let path = if !simple && !id.is_empty() && !crate::native_create::valid_id(&id) {
        path.replace("/api/v2/", "/api/rust/")
    } else {
        path
    };
    endpoint.set_path(&path);
    endpoint.set_query(None);
    endpoint
        .query_pairs_mut()
        .append_pair("keyspace", &keyspace);
    if simple || action == "list" {
        endpoint.query_pairs_mut().append_pair("state", "all");
    }
    let client = tls.http().build()?;
    let rust_endpoint = endpoint.path().starts_with("/api/rust/");
    if action == "remove" && !rust_endpoint {
        let response = credentials
            .apply(client.get(endpoint.clone()))
            .send()
            .await?;
        let status = response.status();
        let body = response.bytes().await?;
        if !status.is_success()
            && serde_json::from_slice::<Value>(&body)
                .is_ok_and(|value| value["error_code"] == "CDC:ErrChangeFeedNotExists")
        {
            println!("Changefeed not found.\nID: {id}");
            return Ok(());
        }
        ensure!(
            status.is_success(),
            "HTTP {status}: {}",
            String::from_utf8_lossy(&body)
        );
    }
    let sorter = |mut spec: crate::sorter::Spec| -> Result<crate::sorter::Spec> {
        if !memory.is_empty() {
            spec.memory_quota_bytes = memory.parse()?;
        }
        if !disk.is_empty() {
            spec.disk_quota_bytes = disk.parse()?;
        }
        spec.validate()?;
        Ok(spec)
    };
    let request = match action {
        "create" => {
            ensure!(
                matches!(snapshot.as_str(), "0" | "1"),
                "snapshot must be 0 or 1"
            );
            let mut request = json!({"changefeed_id":id,"table":table,"snapshot":snapshot=="1","snapshot_batch_size":batch_size.parse::<usize>()?,"pause":paused=="true"});
            if !start_ts.is_empty() {
                request["start_ts"] = json!(start_ts.parse::<u64>()?);
            }
            if !target_ts.is_empty() {
                request["target_ts"] = json!(target_ts.parse::<u64>()?);
            }
            request["replica_config"] = if legacy_create {
                json!({"force_replicate":force_replicate})
            } else {
                crate::native_toml::replica("")?
            };
            request["replica_config"]["force_replicate"] = json!(force_replicate);
            if !integrity_level.is_empty() || !corruption_level.is_empty() {
                let mut integrity = crate::integrity::Spec::default();
                set_integrity(&mut integrity, &integrity_level, &corruption_level)?;
                request["replica_config"]["integrity"] = json!(integrity);
            }
            if !memory.is_empty() || !disk.is_empty() {
                request["sorter"] = json!(sorter(crate::sorter::Spec::managed())?);
            }
            if !redo_storage.is_empty() {
                let mut consistent: crate::redo::managed::Consistent =
                    serde_json::from_value(json!({"level":"eventual","storage":redo_storage}))?;
                set_redo_limits(&mut consistent, &redo_disk, &redo_retention)?;
                request["replica_config"]["consistent"] = json!(consistent);
            } else {
                ensure!(
                    redo_disk.is_empty(),
                    "--redo-disk-quota-bytes requires --redo-storage for create"
                );
                ensure!(
                    redo_retention.is_empty(),
                    "--redo-retention-seconds requires --redo-storage for create"
                );
            }
            if !sink_uri.is_empty() {
                let routes: Vec<crate::mq::Route> = serde_json::from_str(&routes)?;
                if crate::sql_sink::is_sql(&sink_uri) {
                    crate::sql_sink::connection_uri(&sink_uri)?;
                } else {
                    crate::mq::Spec::parse(&sink_uri, routes.clone())?;
                }
                request["sink_uri"] = json!(sink_uri);
                request["routes"] = json!(routes);
            } else {
                ensure!(routes == "[]", "--routes requires --sink-uri");
            }
            if !filters.is_empty() {
                ensure!(table.is_empty(), "choose --table or --filter");
                request["filter"] = parse_filter(filters, &case_sensitive)?;
            }
            if !legacy_create {
                if !config_file.is_empty() {
                    let integrity = request["replica_config"].get("integrity").cloned();
                    request["replica_config"] =
                        crate::native_toml::replica(&fs::read_to_string(&config_file)?)?;
                    if let Some(integrity) = integrity {
                        request["replica_config"]["integrity"] = integrity;
                    }
                    if force_replicate_requested {
                        request["replica_config"]["force_replicate"] = json!(force_replicate);
                    }
                }
                if !force_replicate_requested && config_file.is_empty() {
                    request["replica_config"]
                        .as_object_mut()
                        .unwrap()
                        .remove("force_replicate");
                }
                if case_sensitive_requested {
                    request["replica_config"]["case_sensitive"] =
                        json!(case_sensitive.parse::<bool>()?);
                }
                request["replica_config"] = crate::native_toml::complete_create(
                    request["replica_config"].take(),
                    &sink_uri,
                    &schema_registry,
                )
                .await?;
                request.as_object_mut().unwrap().retain(|key, _| {
                    matches!(
                        key.as_str(),
                        "changefeed_id" | "sink_uri" | "start_ts" | "target_ts" | "replica_config"
                    )
                });
                if !rust_endpoint {
                    request["keyspace"] = json!(keyspace);
                }
            }
            client.post(endpoint).json(&request)
        }
        "update" => {
            ensure!(
                !sink_uri.is_empty()
                    || !config_file.is_empty()
                    || !memory.is_empty()
                    || !target_ts.is_empty()
                    || !disk.is_empty()
                    || !redo_disk.is_empty()
                    || !redo_retention.is_empty()
                    || !integrity_level.is_empty()
                    || !corruption_level.is_empty()
                    || schema_registry_requested,
                "provide sink URI, sorter, redo, schema registry or integrity configuration to update"
            );
            let current = credentials
                .apply(client.get(endpoint.clone()))
                .send()
                .await?
                .error_for_status()?
                .json::<Value>()
                .await?;
            let mut update = json!({});
            if !config_file.is_empty() || schema_registry_requested {
                ensure!(
                    !rust_endpoint,
                    "--config and --schema-registry require a native changefeed"
                );
                update["replica_config"] = if config_file.is_empty() {
                    current["config"].clone()
                } else {
                    crate::native_toml::update(
                        &fs::read_to_string(&config_file)?,
                        &current["config"],
                    )?
                };
                if schema_registry_requested {
                    update["replica_config"]["sink"]["schema_registry"] = json!(schema_registry);
                }
                if !no_confirm && sink_uri.is_empty() {
                    confirm(format!("Update changefeed {id} configuration?"), "update")?;
                }
            }
            if !sink_uri.is_empty() {
                if !no_confirm {
                    confirm(format!("Update changefeed {id}?"), "update")?;
                }
                update["sink_uri"] = json!(sink_uri);
            }
            if !target_ts.is_empty() {
                update["target_ts"] = json!(target_ts.parse::<u64>()?);
            }
            if !memory.is_empty() || !disk.is_empty() {
                let spec = sorter(serde_json::from_value(current["sorter"].clone())?)?;
                update["sorter"] = json!(spec);
            }
            if !redo_disk.is_empty() || !redo_retention.is_empty() {
                let mut consistent: crate::redo::managed::Consistent =
                    serde_json::from_value(current["replica_config"]["consistent"].clone())
                        .context("changefeed has no redo configuration")?;
                set_redo_limits(&mut consistent, &redo_disk, &redo_retention)?;
                update["replica_config"] = json!({"consistent":consistent});
            }
            if !integrity_level.is_empty() || !corruption_level.is_empty() {
                let mut integrity: crate::integrity::Spec =
                    serde_json::from_value(current["replica_config"]["integrity"].clone())?;
                set_integrity(&mut integrity, &integrity_level, &corruption_level)?;
                if update.get("replica_config").is_none() {
                    update["replica_config"] = json!({});
                }
                update["replica_config"]["integrity"] = json!(integrity);
            }
            client.put(endpoint).json(&update)
        }
        "resume" => {
            let mut body = json!({});
            if !overwrite.is_empty() {
                let point = resume_checkpoint(&client, &endpoint, &overwrite).await?;
                if !no_confirm {
                    confirm(
                        format!("Overwrite checkpoint for changefeed {id} with {point}?"),
                        "resume",
                    )?;
                }
                body["overwrite_checkpoint_ts"] = json!(point);
            }
            if !resume_pd.is_empty() {
                body["pd_addrs"] = json!(resume_pd.split(',').collect::<Vec<_>>());
                body["ca_path"] = json!(resume_ca);
                body["cert_path"] = json!(resume_cert);
                body["key_path"] = json!(resume_key);
            }
            client.post(endpoint).json(&body)
        }
        "pause" => client.post(endpoint).json(&json!({})),
        "remove" => client.delete(endpoint),
        _ => client.get(endpoint),
    };
    let response = credentials.apply(request).send().await?;
    print_response(
        response,
        action,
        &id,
        simple,
        all,
        rust_endpoint,
        legacy_create,
    )
    .await
}

async fn print_response(
    response: reqwest::Response,
    action: &str,
    id: &str,
    simple: bool,
    all: bool,
    rust_endpoint: bool,
    legacy_create: bool,
) -> Result<()> {
    let status = response.status();
    let rust_output = response
        .headers()
        .get(RUST_OUTPUT_HEADER)
        .is_some_and(|value| value == "rust")
        || rust_endpoint;
    let body = response.bytes().await?;
    if !status.is_success() {
        bail!("HTTP {status}: {}", String::from_utf8_lossy(&body));
    }
    let value: Value = if action == "list" || (action == "query" && !rust_output) {
        crate::cli_output::render(if simple { "simple" } else { action }, &body, id, all)?
    } else {
        serde_json::from_slice(&body)?
    };
    if action == "create" && !legacy_create {
        println!(
            "Create changefeed successfully!\nID: {}\nInfo: {}",
            value["id"].as_str().context("missing created feed ID")?,
            serde_json::to_string(&value)?
        );
    } else {
        println!("{}", serde_json::to_string_pretty(&value)?);
    }
    Ok(())
}
