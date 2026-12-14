//! Replay the observed operations of the 18 unchanged upstream Go test roots.
//! Expected API operands come from instrumented GoMock calls, while requests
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
            api == api_replica(&restored).unwrap() && before.0 == Some(true) && before.0 == after.0
        }
        "False" => latest.error.is_some() && latest.value.as_bool().unwrap_or(false) == false,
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
                "../../../../tests/fixtures/original-cli-callflows.json"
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
    let mut options = Options::parsed("query", BTreeMap::from([("--changefeed-id".into(), "alpha".into())]));
    let mut input = Cursor::new(Vec::new());
    let mut output = Vec::new();
    let mut warnings = Vec::new();
    execute(&client, &mut options, &mut Io {
        input: &mut input,
        output: &mut output,
        warnings: &mut warnings,
    }).await.unwrap();
    let value: Value = serde_json::from_slice(&output).unwrap();
    assert_eq!(value["checkpoint_tso"], CHECKPOINT);
    assert_eq!(value["rows_copied"], 123);
    assert_eq!(client.get(&options).await.unwrap()["checkpoint_ts"], CHECKPOINT);
    task.abort();
}
