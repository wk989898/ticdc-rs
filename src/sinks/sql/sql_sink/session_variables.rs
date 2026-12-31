//! Probe native session variables before applying any CDC write settings.
use sqlx::{Executor, MySqlConnection, Row};

pub(crate) async fn check<'a>(
    connection: &mut MySqlConnection,
    name: &str,
    desired: &'a str,
) -> sqlx::Result<&'a str> {
    let query = format!("show session variables like '{name}';");
    let Some(row) = connection.fetch_optional(query.as_str()).await? else {
        return Ok("");
    };
    // QueryRow.Scan reads both columns even though the inherited value
    // does not determine the CDC override. Preserve scan errors as errors.
    let _: String = row.try_get(0)?;
    let _: String = row.try_get(1)?;
    Ok(desired)
}

pub(super) struct Variables {
    pub(super) auto_random: bool,
    pub(super) txn_mode: String,
    pub(super) isolation: &'static str,
    pub(super) placement: bool,
    pub(super) external_read: bool,
}
impl Variables {
    pub(super) async fn probe(connection: &mut MySqlConnection, mode: &str) -> sqlx::Result<Self> {
        // Keep the native GenerateDSN probe order, including early failure.
        let auto_random = !check(connection, "allow_auto_random_explicit_insert", "1")
            .await?
            .is_empty();
        let txn_mode = check(connection, "tidb_txn_mode", mode).await?.to_owned();
        let isolation = if check(connection, "transaction_isolation", "READ-COMMITTED")
            .await?
            .is_empty()
        {
            "tx_isolation"
        } else {
            "transaction_isolation"
        };
        let placement = !check(connection, "tidb_placement_mode", "ignore")
            .await?
            .is_empty();
        let external_read = !check(connection, "tidb_enable_external_ts_read", "OFF")
            .await?
            .is_empty();
        Ok(Self {
            auto_random,
            txn_mode,
            isolation,
            placement,
            external_read,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::compat::collections::BTreeMap;
    use serde_json::{json, Value};
    use sqlx::Connection;
    use std::path::Path;

    fn fixture() -> Value {
        serde_json::from_str(include_str!(
            "../../../../tests/fixtures/mysql-writer-original-native.json"
        ))
        .unwrap()
    }
    fn uri(raw: &Value) -> String {
        format!(
            "{}://{}{}?{}",
            raw["Scheme"].as_str().unwrap(),
            raw["Host"].as_str().unwrap(),
            raw["Path"].as_str().unwrap(),
            raw["RawQuery"].as_str().unwrap()
        )
    }
    fn parameters(dsn: &str) -> BTreeMap<String, String> {
        reqwest::Url::parse(&format!(
            "https://test.invalid/?{}",
            dsn.split_once('?').unwrap().1
        ))
        .unwrap()
        .query_pairs()
        .map(|(key, value)| (key.into_owned(), value.into_owned()))
        .collect()
    }
    fn profile(cfg: &Value) -> String {
        let mut url = reqwest::Url::parse("mysql://root:123456@127.0.0.1:4000/").unwrap();
        for (key, field) in [
            ("read-timeout", "ReadTimeout"),
            ("write-timeout", "WriteTimeout"),
            ("timeout", "DialTimeout"),
            ("tidb-txn-mode", "TidbTxnMode"),
        ] {
            url.query_pairs_mut()
                .append_pair(key, cfg[field].as_str().unwrap());
        }
        if !cfg["Timezone"].as_str().unwrap().is_empty() {
            url.query_pairs_mut().append_pair(
                "time-zone",
                cfg["Timezone"].as_str().unwrap().trim_matches('"'),
            );
        }
        crate::sql_batch::project(url.as_str(), &Value::Null).unwrap()
    }

    #[test]
    fn original_apply_uri_fields_reach_production_config_parsers_without_changing_inputs() {
        let native = fixture();
        let mut count = 0;
        for call in native["records"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|row| row["kind"] == "operation_Config.Apply")
        {
            let args = &call["data"]["arguments"]["items"];
            let before = args.clone();
            let uri = uri(&args[1]["value"]);
            let projected =
                crate::sql_batch::project(&uri, &json!({"sink":{"tidb_source_id":1}})).unwrap();
            let batch = crate::sql_batch::Spec::parse(&projected).unwrap();
            let transport = crate::sql_transport::Spec::parse(&projected).unwrap();
            let after = &call["data"]["after"]["value"];
            let expected = &after["exported"];
            for (actual, key) in [
                (batch.max_rows, "MaxTxnRow"),
                (batch.max_updates, "MaxMultiUpdateRowCount"),
                (batch.update_size, "MaxMultiUpdateRowSize"),
            ] {
                assert_eq!(actual as u64, expected[key].as_u64().unwrap());
            }
            assert_eq!(
                transport.workers.is_some(),
                after["worker_count_specified"].as_bool().unwrap()
            );
            if let Some(workers) = transport.workers {
                assert_eq!(workers, expected["WorkerCount"].as_u64().unwrap());
            }
            for (actual, key) in [
                (batch.enabled, "BatchDMLEnable"),
                (transport.multi, "MultiStmtEnable"),
                (transport.cache, "CachePrepStmts"),
                (crate::sql_sink::safe_mode(&projected).unwrap(), "SafeMode"),
                (crate::ddl_ts::enabled(&projected).unwrap(), "EnableDDLTs"),
                (
                    crate::vector::requested(&projected).unwrap(),
                    "HasVectorType",
                ),
            ] {
                assert_eq!(actual, expected[key].as_bool().unwrap(), "{key}");
            }
            assert_eq!(
                crate::sql_sink::transaction_mode(&projected).unwrap(),
                expected["TidbTxnMode"].as_str().unwrap()
            );
            let explicit = crate::compat::uri::Uri::parse(&projected).unwrap();
            let zone = std::str::from_utf8(explicit.get("time-zone")).unwrap();
            assert_eq!(
                if zone.is_empty() {
                    String::new()
                } else {
                    format!("\"{zone}\"")
                },
                expected["Timezone"].as_str().unwrap()
            );
            assert_eq!(batch.where_v2, after["where_clause"] == "v2");
            assert_eq!(args, &before);
            count += 1;
        }
        assert_eq!(count, 2);
    }

    #[test]
    fn original_dsn_timeouts_charset_and_timezone_reach_real_driver_options() {
        let native = fixture();
        let mut count = 0;
        for call in native["records"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|row| row["kind"] == "operation_generateDSNByConfig")
        {
            let cfg = &call["data"]["arguments"]["items"][1]["value"]["exported"];
            let projected = profile(cfg);
            let spec = crate::sql_timeout::Spec::parse(&projected).unwrap();
            for (actual, key) in [
                (spec.read, "ReadTimeout"),
                (spec.write, "WriteTimeout"),
                (spec.dial, "DialTimeout"),
            ] {
                let expected = match cfg[key].as_str().unwrap() {
                    "2m" => 120_000_000_000,
                    "3m" => 180_000_000_000,
                    "4m" => 240_000_000_000,
                    "5m" => 300_000_000_000,
                    other => panic!("unobserved duration {other}"),
                };
                assert_eq!(actual, expected);
            }
            let driver: sqlx::mysql::MySqlConnectOptions = crate::sql_sink::driver_uri(&projected)
                .unwrap()
                .parse()
                .unwrap();
            let driver = spec.options(driver);
            assert_eq!(driver.get_charset(), "utf8mb4");
            assert_eq!(driver.get_username(), "root");
            assert_eq!(driver.get_host(), "127.0.0.1");
            assert_eq!(driver.get_port(), 4000);
            assert!(driver.get_database().is_none());
            let dsn = call["data"]["returns"]["items"][0]["value"]
                .as_str()
                .unwrap();
            if !dsn.is_empty() {
                let expected = parameters(dsn);
                assert_eq!(expected["charset"], driver.get_charset());
                assert_eq!(expected["interpolateParams"], "true");
                assert_eq!(expected["multiStatements"], "true");
                assert_eq!(
                    expected["readTimeout"],
                    cfg["ReadTimeout"].as_str().unwrap()
                );
                assert_eq!(
                    expected["writeTimeout"],
                    cfg["WriteTimeout"].as_str().unwrap()
                );
                assert_eq!(expected["timeout"], cfg["DialTimeout"].as_str().unwrap());
                assert_eq!(
                    expected.get("time_zone").map(String::as_str).unwrap_or(""),
                    cfg["Timezone"].as_str().unwrap()
                );
            }
            count += 1;
        }
        assert_eq!(count, 6);
    }

    fn responses(native: &Value, call: &Value, after: u64) -> Vec<Value> {
        let records = native["records"].as_array().unwrap();
        records.iter().filter(|row|row["kind"]=="sqlmock_driver_begin" && row["test"]==call["test"]
        && row["sequence"].as_u64().unwrap()>after && row["sequence"].as_u64().unwrap()<call["sequence"].as_u64().unwrap()
        && row["data"]["operation"]=="QueryContext").map(|begin| {
        let data=&begin["data"];
        let end=records.iter().find(|row|row["kind"]=="sqlmock_driver_end" && row["data"]["id"]==data["id"]
            && row["data"]["dsn"]==data["dsn"] && row["data"]["operation"]=="QueryContext").unwrap();
        let ret=&end["data"]["returns"]["items"];
        let mut reply=json!({"match":data["arguments"]["items"][1]["value"],"columns":["Variable_name","Value"],"rows":[]});
        if ret[1]["go_type"]!="<nil>" {
            let error=&ret[1];
            if error["value"]!="sql: no rows in result set" {
                reply["error"]=json!({"code":error["native_json"]["Number"].as_u64().unwrap_or(9997),"message":error["value"]});
            }
        } else {
            let sets=ret[0]["value"]["sets"].as_array().unwrap();assert_eq!(sets.len(),1);
            reply["columns"]=sets[0]["columns"].clone();
            reply["rows"]=Value::Array(sets[0]["rows"].as_array().unwrap().iter().map(|row|Value::Array(row["items"].as_array().unwrap().iter().map(|value|value["value"].clone()).collect())).collect());
        }
        reply
    }).collect()
    }
    fn arm(path: &Path, replies: &[Value]) {
        std::fs::write(
            path,
            json!({"mode":"mysql_writer_reference","responses":replies}).to_string(),
        )
        .unwrap();
    }
    fn consumed(path: &Path) {
        let state: Value = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
        assert_eq!(state["responses"], json!([]));
    }

    #[tokio::test]
    #[ignore = "requires owned MYSQL_WRITER_CONFIG_TARGET, CONTROL and WIRE relay; failpoints build"]
    async fn original_native_config_probes_and_control_pool_limits_use_actual_sqlx(
    ) -> anyhow::Result<()> {
        anyhow::ensure!(cfg!(feature = "failpoints"), "requires failpoints build");
        let target = std::env::var("MYSQL_WRITER_CONFIG_TARGET").unwrap();
        let control =
            std::path::PathBuf::from(std::env::var("MYSQL_WRITER_CONFIG_CONTROL").unwrap());
        let native = fixture();
        let records = native["records"].as_array().unwrap();
        let mut connection = MySqlConnection::connect(&target).await.unwrap();
        let mut previous = BTreeMap::new();
        let mut observations = Vec::new();
        for call in records.iter().filter(|row| {
            matches!(
                row["kind"].as_str(),
                Some("operation_generateDSNByConfig" | "operation_checkTiDBVariable")
            )
        }) {
            let key = call["test"].as_str().unwrap();
            let before = previous
                .insert(key, call["sequence"].as_u64().unwrap())
                .unwrap_or(0);
            let replies = responses(&native, call, before);
            assert!(!replies.is_empty());
            arm(&control, &replies);
            let args = &call["data"]["arguments"]["items"];
            let ret = &call["data"]["returns"]["items"];
            if call["kind"] == "operation_generateDSNByConfig" {
                let cfg = &args[1]["value"]["exported"];
                let result =
                    Variables::probe(&mut connection, cfg["TidbTxnMode"].as_str().unwrap()).await;
                assert_eq!(
                    result.is_err(),
                    ret[1]["go_type"] != "<nil>",
                    "{}",
                    call["site"]
                );
                let mut selected = Value::Null;
                if let Ok(values) = result {
                    let params = parameters(ret[0]["value"].as_str().unwrap());
                    assert_eq!(
                        values.auto_random,
                        params.contains_key("allow_auto_random_explicit_insert")
                    );
                    assert_eq!(
                        values.txn_mode,
                        params.get("tidb_txn_mode").cloned().unwrap_or_default()
                    );
                    assert_eq!(params[values.isolation], "\"READ-COMMITTED\"");
                    let modern = reply_row_present(
                        &replies,
                        "show session variables like 'transaction_isolation';",
                    );
                    assert_eq!(
                        values.isolation,
                        if modern {
                            "transaction_isolation"
                        } else {
                            "tx_isolation"
                        }
                    );
                    assert_eq!(values.placement, params.contains_key("tidb_placement_mode"));
                    assert_eq!(
                        values.external_read,
                        params.contains_key("tidb_enable_external_ts_read")
                    );
                    selected = json!({"auto_random":values.auto_random,"txn_mode":values.txn_mode,"isolation":values.isolation,"placement":values.placement,"external_read":values.external_read});
                }
                observations.push(json!({"kind":call["kind"],"site":call["site"],"sequence":call["sequence"],"selected":selected,"probes":replies.len(),"expected_error":ret[1]["go_type"]!="<nil>"}));
            } else {
                let result = check(
                    &mut connection,
                    args[1]["value"].as_str().unwrap(),
                    args[2]["value"].as_str().unwrap(),
                )
                .await;
                assert_eq!(result.is_err(), ret[1]["go_type"] != "<nil>");
                if let Ok(value) = &result {
                    assert_eq!(*value, ret[0]["value"].as_str().unwrap());
                }
                if let Err(error) = &result {
                    assert!(error
                        .to_string()
                        .contains("sql: connection is already closed"));
                }
                observations.push(json!({"kind":call["kind"],"site":call["site"],"sequence":call["sequence"],"value":result.ok(),"probes":replies.len(),"expected_error":ret[1]["go_type"]!="<nil>"}));
            }
            consumed(&control);
        }
        std::fs::remove_file(&control).unwrap();
        connection.close().await.unwrap();
        let enable = records
            .iter()
            .find(|row| row["kind"] == "failpoint_enable")
            .unwrap();
        let name = enable["data"]["name"].as_str().unwrap();
        let term = enable["data"]["term"].as_str().unwrap();
        assert!(!crate::failpoints::configured(name).await);
        for (position, call) in records
            .iter()
            .filter(|row| row["kind"] == "operation_configureControlDBConn")
            .enumerate()
        {
            if position == 1 {
                crate::failpoints::enable(name, term).await.unwrap();
            }
            let pool = crate::sql_control::open(&target).await.unwrap();
            let expected = call["data"]["after"]["max_open_connections"]
                .as_u64()
                .unwrap();
            assert_eq!(pool.capacity(), expected);
            observations
                .push(json!({"kind":call["kind"],"site":call["site"],"capacity":pool.capacity()}));
            pool.close().await.unwrap();
        }
        crate::failpoints::disable(name).await.unwrap();
        assert_eq!(observations.len(), 11);
        println!("MYSQL_WRITER_NATIVE_CONFIG {}", json!(observations));
        Ok(())
    }
    fn reply_row_present(replies: &[Value], query: &str) -> bool {
        let reply = replies
            .iter()
            .find(|reply| reply["match"] == query)
            .unwrap();
        !reply["rows"].as_array().unwrap().is_empty()
    }
}
