//! Exact original URI inputs through the real projection and configuration parsers.
use serde_json::{json, Value};

#[test]
fn original_mysql_uri_overrides_preserve_all_eleven_config_inputs() {
    let cases = [
        (
            "mysql://127.0.0.1:3306/",
            json!({
                "MultiStmtEnable":true,"BatchDMLEnable":true,"CachePrepStmts":true,
                "EnableDDLTs":true,"HasVectorType":false
            }),
        ),
        (
            "mysql://127.0.0.1:3306/?worker-count=2147483648",
            json!({"WorkerCount":1024}),
        ),
        (
            "mysql://127.0.0.1:3306/?max-txn-row=2147483648",
            json!({"MaxTxnRow":2048}),
        ),
        (
            "mysql://127.0.0.1:3306/?max-multi-update-row=2147483648",
            json!({"MaxMultiUpdateRowCount":256}),
        ),
        (
            "mysql://127.0.0.1:3306/?max-multi-update-row-size=2147483648",
            json!({"MaxMultiUpdateRowSize":8192}),
        ),
        (
            "mysql://127.0.0.1:3306/?tidb-txn-mode=badmode",
            json!({"TidbTxnMode":"optimistic"}),
        ),
        (
            "mysql://127.0.0.1:3306/?multi-stmt-enable=false",
            json!({"MultiStmtEnable":false}),
        ),
        (
            "mysql://127.0.0.1:3306/?batch-dml-enable=false",
            json!({"BatchDMLEnable":false}),
        ),
        (
            "mysql://127.0.0.1:3306/?cache-prep-stmts=false",
            json!({"CachePrepStmts":false}),
        ),
        (
            "mysql://127.0.0.1:3306/?enable-ddl-ts=false",
            json!({"EnableDDLTs":false}),
        ),
        (
            "mysql://127.0.0.1:3306/?has-vector-type=true",
            json!({"HasVectorType":true}),
        ),
    ];
    for (index, (uri, expected)) in cases.into_iter().enumerate() {
        let parsed = crate::go_uri::Uri::parse(uri).unwrap();
        assert_eq!(parsed.scheme, "mysql");
        let projected =
            crate::sql_batch::project(uri, &json!({"sink":{"tidb_source_id":1}})).unwrap();
        let transport = crate::sql_transport::Spec::parse(&projected).unwrap();
        let batch = crate::sql_batch::Spec::parse(&projected).unwrap();
        let actual = json!({
            "MultiStmtEnable":transport.multi,"BatchDMLEnable":batch.enabled,
            "CachePrepStmts":transport.cache,"EnableDDLTs":crate::ddl_ts::enabled(&projected).unwrap(),
            "HasVectorType":crate::vector::requested(&projected).unwrap(),
            "WorkerCount":transport.workers,"MaxTxnRow":batch.max_rows,
            "MaxMultiUpdateRowCount":batch.max_updates,"MaxMultiUpdateRowSize":batch.update_size,
            "TidbTxnMode":super::transaction_mode(&projected).unwrap()
        });
        for (name, value) in expected.as_object().unwrap() {
            assert_eq!(&actual[name], value, "{uri}: {name}");
        }
        println!(
            "ORIGINAL_MYSQL_URI_OVERRIDE {}",
            json!({
                "index":index,"uri":uri,"expected":expected,"actual":actual
            })
        );
    }
}

#[test]
fn original_mysql_bad_uri_queries_preserve_all_fourteen_rejections() {
    let uris = [
        "",
        "postgre://127.0.0.1:3306",
        "mysql://127.0.0.1:3306/?worker-count=not-number",
        "mysql://127.0.0.1:3306/?worker-count=-1",
        "mysql://127.0.0.1:3306/?worker-count=0",
        "mysql://127.0.0.1:3306/?max-txn-row=not-number",
        "mysql://127.0.0.1:3306/?max-txn-row=-1",
        "mysql://127.0.0.1:3306/?max-txn-row=0",
        "mysql://127.0.0.1:3306/?ssl-ca=only-ca-exists",
        "mysql://127.0.0.1:3306/?safe-mode=not-bool",
        "mysql://127.0.0.1:3306/?time-zone=badtz",
        "mysql://127.0.0.1:3306/?write-timeout=badduration",
        "mysql://127.0.0.1:3306/?read-timeout=badduration",
        "mysql://127.0.0.1:3306/?timeout=badduration",
    ];
    let replica: Value = json!({"sink":{"protocol":"canal-json","tidb_source_id":1},"filter":{}});
    assert!(crate::sql_batch::project("mysql://127.0.0.1:3306/", &replica).is_ok());
    for (index, uri) in uris.into_iter().enumerate() {
        if !uri.is_empty() {
            crate::go_uri::Uri::parse(uri).unwrap();
        }
        let result = crate::sql_batch::project(uri, &replica);
        assert!(result.is_err(), "{uri}: {result:?}");
        println!(
            "ORIGINAL_MYSQL_BAD_URI {}",
            json!({"index":index,"uri":uri,"rejected":true})
        );
    }
}

#[test]
fn original_mysql_timezone_inputs_preserve_location_names_and_errors() {
    const CHILD_CASE: &str = "TICDC_RS_ORIGINAL_MYSQL_TIMEZONE_CASE";
    const TEST: &str = "sql_sink::original_uri_tests::original_mysql_timezone_inputs_preserve_location_names_and_errors";
    const MARKER: &str = "ORIGINAL_MYSQL_TIMEZONE ";
    if let Ok(input) = std::env::var(CHILD_CASE) {
        let case: Value = serde_json::from_str(&input).unwrap();
        let local = case["local"].as_str().unwrap();
        assert_eq!(crate::sql_timestamp::zone("Local").unwrap().name(), local);
        crate::sql_timestamp::initialize(case["server"].as_str().unwrap()).unwrap();
        let uri = case["uri"].as_str().unwrap();
        crate::go_uri::Uri::parse(uri).unwrap();
        let result = crate::sql_batch::project(uri, &json!({"sink":{"tidb_source_id":1}}))
            .and_then(|projected| {
                super::check_server_timezone(&projected)?;
                let parsed = reqwest::Url::parse(&projected)?;
                let zone = parsed
                    .query_pairs()
                    .find(|(k, _)| k == "time-zone")
                    .map(|(_, v)| v.into_owned())
                    .filter(|s| !s.is_empty());
                Ok(zone.map(|s| format!("\"{s}\"")).unwrap_or_default())
            });
        let expected_error = case["error"].as_bool().unwrap();
        assert_eq!(result.is_err(), expected_error, "{case}: {result:?}");
        let (timezone, error) = match result {
            Ok(timezone) => {
                assert_eq!(timezone, case["expected"].as_str().unwrap(), "{case}");
                (Some(timezone), None)
            }
            Err(error) => {
                let error = format!("{error:#}");
                assert!(
                    error.contains(case["fragment"].as_str().unwrap()),
                    "{case}: {error}"
                );
                (None, Some(error))
            }
        };
        println!(
            "{MARKER}{}",
            json!({"case":case,"timezone":timezone,"error":error})
        );
        return;
    }
    // Keep each OnceLock and process-local timezone independent, as in Go's two reference runs.
    for local in ["Asia/Shanghai", "Etc/UTC"] {
        let cases = [
            (
                "no changefeed timezone",
                "UTC",
                "mysql://127.0.0.1:3306",
                false,
                "".to_owned(),
                "",
            ),
            (
                "empty changefeed timezone",
                "UTC",
                "mysql://127.0.0.1:3306?time-zone=",
                false,
                "".to_owned(),
                "",
            ),
            (
                "normal changefeed timezone",
                "UTC",
                "mysql://127.0.0.1:3306?time-zone=UTC",
                false,
                "\"UTC\"".to_owned(),
                "",
            ),
            (
                "local timezone",
                local,
                "mysql://127.0.0.1:3306?time-zone=Local",
                false,
                format!("\"{local}\""),
                "",
            ),
            (
                "sink-uri timezone different from server timezone",
                local,
                "mysql://127.0.0.1:3306?time-zone=UTC",
                true,
                "".to_owned(),
                "Please make sure that the timezone of the TiCDC server",
            ),
            (
                "unsupported timezone format",
                "UTC",
                "mysql://127.0.0.1:3306?time-zone=%2B08%3A00",
                true,
                "".to_owned(),
                "unknown time zone +08:00",
            ),
        ];
        for (name, server, uri, error, expected, fragment) in cases {
            let case = json!({"name":name,"local":local,"server":server,"uri":uri,
                "error":error,"expected":expected,"fragment":fragment});
            let output = std::process::Command::new(std::env::current_exe().unwrap())
                .args([TEST, "--exact", "--test-threads=1", "--show-output"])
                .env("TZ", local)
                .env(CHILD_CASE, case.to_string())
                .output()
                .unwrap();
            assert!(
                output.status.success(),
                "{case}: {} {}",
                String::from_utf8_lossy(&output.stdout),
                String::from_utf8_lossy(&output.stderr)
            );
            let stdout = String::from_utf8(output.stdout).unwrap();
            let markers: Vec<_> = stdout
                .lines()
                .filter_map(|s| s.strip_prefix(MARKER))
                .collect();
            assert_eq!(markers.len(), 1, "{case}: {stdout}");
            let actual: Value = serde_json::from_str(markers[0]).unwrap();
            assert_eq!(actual["case"], case);
            println!("{MARKER}{}", markers[0]);
        }
    }
    for name in ["../UTC", "/UTC", "\\UTC"] {
        assert_eq!(
            crate::sql_timestamp::zone(name).unwrap_err().to_string(),
            "time: invalid location name"
        );
    }
}

#[tokio::test]
async fn original_mysql_dml_pool_preserves_worker_budget_under_control_failpoint() {
    crate::failpoints::init().unwrap();
    let name = "ticdc-rs/sql/MySQLSinkForceSingleConnection";
    crate::failpoints::enable(name, "return(true)")
        .await
        .unwrap();
    let active = crate::failpoints::active(name).await;
    let uri = "mysql://root@127.0.0.1:3306/?worker-count=3";
    let spec = crate::sql_transport::Spec::parse(uri).unwrap();
    let configured = spec.dml_connections(false);
    let pool = crate::sql_pool::Pool::new(uri, configured, 16 * 1024).unwrap();
    let actual = pool.capacity();
    let closed = pool.close().await;
    let disabled = crate::failpoints::disable(name).await;
    closed.unwrap();
    disabled.unwrap();
    assert_eq!(active, cfg!(feature = "failpoints"));
    assert_eq!(actual, spec.workers.unwrap() + 1);
    assert_eq!(actual, 4);
    println!(
        "ORIGINAL_MYSQL_DML_POOL {}",
        serde_json::json!({
            "worker_count":spec.workers.unwrap(),"dml_prepare_extra_connections":1,
            "configured_capacity":configured,"actual_pool_capacity":actual,
            "control_failpoint_active":active,"factory_ok":true,"disable_ok":true,"close_ok":true
        })
    );
}
