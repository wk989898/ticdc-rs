    use serde_json::{json, Value};
    use sqlx::{ConnectOptions, Connection, Row};

    #[tokio::test]
    #[ignore = "requires an owned MySQL TLS server, native Go observations and a TLS fixture controller"]
    async fn real_mysql_tls_matches_native_configuration_and_identity_rotation() {
        let plan: Value =
            serde_json::from_slice(&std::fs::read(std::env::var("SQL_TLS_PLAN").unwrap()).unwrap())
                .unwrap();
        let expected: Value = serde_json::from_slice(
            &std::fs::read(std::env::var("SQL_TLS_NATIVE").unwrap()).unwrap(),
        )
        .unwrap();
        let proof = std::path::PathBuf::from(std::env::var("SQL_TLS_PROOF").unwrap());
        let client = reqwest::Client::builder()
            .timeout(std::time::Duration::from_secs(10))
            .build()
            .unwrap();
        let mut rows = Vec::new();
        let mut retained = None;
        assert_eq!(
            plan["cases"].as_array().unwrap().len(),
            expected["results"].as_array().unwrap().len()
        );
        for (case, native) in plan["cases"]
            .as_array()
            .unwrap()
            .iter()
            .zip(expected["results"].as_array().unwrap())
        {
            assert_eq!(case["name"], native["name"]);
            client
                .post(plan["control"].as_str().unwrap())
                .json(&json!({"server":case["server"],"identity":case["identity"]}))
                .send()
                .await
                .unwrap()
                .error_for_status()
                .unwrap();
            let uri = case["uri"].as_str().unwrap();
            let retained_case = case["retain_options"].as_bool().unwrap_or(false);
            let source_case = case["source_options"].as_bool().unwrap_or(false);
            let mut result = async {
                let projected = crate::sql_sink::connection_uri(uri)?;
                if retained_case {
                    if retained.is_none() {
                        let raw = crate::sql_sink::driver_uri(&projected)?;
                        let options = crate::sql_tls::options(&projected, raw.parse()?)?;
                        retained = Some(options);
                    }
                    return Ok::<_, anyhow::Error>(retained.as_ref().unwrap().connect().await?);
                }
                if source_case {
                    let parsed = crate::go_uri::Uri::parse(uri)?;
                    let tls = crate::tls::Transport::new(
                        crate::tls::Spec {
                            ca: std::str::from_utf8(parsed.get("ssl-ca"))?.into(),
                            cert: String::new(),
                            key: String::new(),
                            ..Default::default()
                        },
                        false,
                    )?;
                    return Ok(tls
                        .sql_options(&crate::sql_sink::driver_uri(&projected)?)?
                        .connect()
                        .await?);
                }
                Ok(crate::sql_sink::connect(&projected).await?)
            }
            .await;
            let mut record =
                json!({"name":case["name"],"ok":result.is_ok(),"native_ok":native["ok"]});
            assert_eq!(
                result.is_ok(),
                native["ok"].as_bool().unwrap(),
                "{}: {:?}",
                case["name"],
                result.as_ref().err()
            );
            if let Ok(conn) = &mut result {
                let cipher = sqlx::query("SHOW SESSION STATUS LIKE 'Ssl_cipher'")
                    .fetch_one(&mut *conn)
                    .await
                    .unwrap()
                    .get::<String, _>(1);
                let version = sqlx::query("SHOW SESSION STATUS LIKE 'Ssl_version'")
                    .fetch_one(&mut *conn)
                    .await
                    .unwrap()
                    .get::<String, _>(1);
                record["cipher"] = json!(cipher);
                record["version"] = json!(version);
                assert_eq!(
                    cipher.is_empty(),
                    native["cipher"].as_str().unwrap().is_empty(),
                    "{}",
                    case["name"]
                );
                if !cipher.is_empty() {
                    assert!(matches!(version.as_str(), "TLSv1.2" | "TLSv1.3"));
                }
                if case["dml"].as_bool().unwrap_or(false) {
                    for query in [
                        "CREATE DATABASE mysql_tls_rust",
                        "CREATE TABLE mysql_tls_rust.probe(id BIGINT PRIMARY KEY,v VARCHAR(100))",
                        "INSERT INTO mysql_tls_rust.probe VALUES (1,'encrypted')",
                        "UPDATE mysql_tls_rust.probe SET v='committed' WHERE id=1",
                    ] {
                        sqlx::query(query).execute(&mut *conn).await.unwrap();
                    }
                    let value: String =
                        sqlx::query_scalar("SELECT v FROM mysql_tls_rust.probe WHERE id=1")
                            .fetch_one(&mut *conn)
                            .await
                            .unwrap();
                    assert_eq!(value, "committed");
                    assert_eq!(native["dml_verified"], true);
                    record["dml_verified"] = json!(true);
                }
            }
            if let Err(error) = &result {
                let message = format!("{error:#}");
                if case["tls_error"].as_bool().unwrap_or(false) {
                    assert!(
                        message.to_lowercase().contains("certificate"),
                        "{}: {message}",
                        case["name"]
                    );
                }
                if let Some(number) = native["mysql_error"].as_u64() {
                    let error = error
                        .downcast_ref::<sqlx::Error>()
                        .and_then(sqlx::Error::as_database_error)
                        .and_then(|e| e.try_downcast_ref::<sqlx::mysql::MySqlDatabaseError>())
                        .unwrap();
                    assert_eq!(u64::from(error.number()), number);
                    record["mysql_error"] = json!(error.number());
                }
                record["error"] = json!(message);
            }
            rows.push(record);
            std::fs::write(
                &proof,
                serde_json::to_vec_pretty(&json!({"completed":false,"cases":rows})).unwrap(),
            )
            .unwrap();

            if let Ok(conn) = result {
                conn.close().await.unwrap();
            }
        }
        std::fs::write(&proof, serde_json::to_vec_pretty(&json!({"completed":true,"cases":rows,"real_mysql":true,"native_go_reference":true})).unwrap()).unwrap();
    }
