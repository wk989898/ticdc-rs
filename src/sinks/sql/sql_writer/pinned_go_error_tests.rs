    use super::*;
    use serde_json::Value;
    use tokio::io::AsyncWriteExt;

    pub(crate) fn fixture() -> Value {
        serde_json::from_str(r#"{"ignorable_ddl_numbers":[1007,1008,1050,1051,1054,1060,1061,1068,1091,1176,1507,1517,1831],"nonretryable_ddl_numbers":[1044,1045,1046,1049,1064,1066,1072,1082,1146,1149,1166,1505,3750],"numeric_inputs_checked":65536,"original_roots":{"TestIgnoreMysqlDDLError":[{"actual":false,"expected":false,"expression":"errors.New(\"raw error\")","kind":"plain","message":"raw error","mysql_message":"","mysql_number":null},{"actual":true,"expected":true,"expression":"newMysqlErr(tmysql.ErrDupKeyName, \"Error: Duplicate key name 'some_key'\")","kind":"mysql","message":"Error 1061: Error: Duplicate key name 'some_key'","mysql_message":"Error: Duplicate key name 'some_key'","mysql_number":1061},{"actual":true,"expected":true,"expression":"newMysqlErr(uint16(infoschema.ErrDatabaseExists.Code()), \"Can't create database\")","kind":"mysql","message":"Error 1007: Can't create database","mysql_message":"Can't create database","mysql_number":1007},{"actual":false,"expected":false,"expression":"newMysqlErr(uint16(infoschema.ErrAccessDenied.Code()), \"Access denied for user\")","kind":"mysql","message":"Error 1045: Access denied for user","mysql_message":"Access denied for user","mysql_number":1045}],"TestIsRetryableDDLError":[{"actual":false,"expected":false,"expression":"errors.New(\"raw error\")","kind":"plain","message":"raw error","mysql_message":"","mysql_number":null},{"actual":false,"expected":false,"expression":"newMysqlErr(tmysql.ErrNoDB, \"Error: Duplicate key name 'some_key'\")","kind":"mysql","message":"Error 1046: Error: Duplicate key name 'some_key'","mysql_message":"Error: Duplicate key name 'some_key'","mysql_number":1046},{"actual":false,"expected":false,"expression":"newMysqlErr(tmysql.ErrParse, \"Can't create database\")","kind":"mysql","message":"Error 1064: Can't create database","mysql_message":"Can't create database","mysql_number":1064},{"actual":false,"expected":false,"expression":"newMysqlErr(tmysql.ErrAccessDenied, \"Access denied for user\")","kind":"mysql","message":"Error 1045: Access denied for user","mysql_message":"Access denied for user","mysql_number":1045},{"actual":false,"expected":false,"expression":"newMysqlErr(tmysql.ErrDBaccessDenied, \"Access denied for db\")","kind":"mysql","message":"Error 1044: Access denied for db","mysql_message":"Access denied for db","mysql_number":1044},{"actual":false,"expected":false,"expression":"newMysqlErr(tmysql.ErrNoSuchTable, \"table not exist\")","kind":"mysql","message":"Error 1146: table not exist","mysql_message":"table not exist","mysql_number":1146},{"actual":false,"expected":false,"expression":"newMysqlErr(tmysql.ErrNoSuchIndex, \"index not exist\")","kind":"mysql","message":"Error 1082: index not exist","mysql_message":"index not exist","mysql_number":1082},{"actual":false,"expected":false,"expression":"newMysqlErr(tmysql.ErrWrongColumnName, \"wrong column name'\")","kind":"mysql","message":"Error 1166: wrong column name'","mysql_message":"wrong column name'","mysql_number":1166},{"actual":true,"expected":true,"expression":"newMysqlErr(tmysql.ErrDupKeyName, \"Duplicate key name 'some_key'\")","kind":"mysql","message":"Error 1061: Duplicate key name 'some_key'","mysql_message":"Duplicate key name 'some_key'","mysql_number":1061},{"actual":false,"expected":false,"expression":"newMysqlErr(tmysql.ErrPartitionMgmtOnNonpartitioned, \"xx\")","kind":"mysql","message":"Error 1505: xx","mysql_message":"xx","mysql_number":1505},{"actual":false,"expected":false,"expression":"newMysqlErr(tmysql.ErrNonuniqTable, \"xx\")","kind":"mysql","message":"Error 1066: xx","mysql_message":"xx","mysql_number":1066},{"actual":false,"expected":false,"expression":"newMysqlErr(tmysql.ErrBadDB, \"xx\")","kind":"mysql","message":"Error 1049: xx","mysql_message":"xx","mysql_number":1049},{"actual":false,"expected":false,"expression":"newMysqlErr(errno.ErrTableWithoutPrimaryKey, \"Unable to create or change a table without a primary key\")","kind":"mysql","message":"Error 3750: Unable to create or change a table without a primary key","mysql_message":"Unable to create or change a table without a primary key","mysql_number":3750},{"actual":true,"expected":true,"expression":"mysql.ErrInvalidConn","kind":"invalid_connection","message":"invalid connection","mysql_message":"","mysql_number":null},{"actual":true,"expected":true,"expression":"ErrDDLStateNotFound.GenWithStackByArgs(\"none\")","kind":"ddl_state_not_found","message":"[CDC:ErrDDLStateNotFound]DDL state not found none","mysql_message":"","mysql_number":null}],"TestIsRetryableDMLError":[{"actual":false,"expected":false,"expression":"nil","kind":"nil","message":"","mysql_message":"","mysql_number":null},{"actual":false,"expected":false,"expression":"errors.New(\"raw error\")","kind":"plain","message":"raw error","mysql_message":"","mysql_number":null},{"actual":false,"expected":false,"expression":"newMysqlErr(tmysql.ErrDupKeyName, \"Error: Duplicate key name 'some_key'\")","kind":"mysql","message":"Error 1061: Error: Duplicate key name 'some_key'","mysql_message":"Error: Duplicate key name 'some_key'","mysql_number":1061},{"actual":true,"expected":true,"expression":"tmysql.ErrBadConn","kind":"bad_connection","message":"connection was bad","mysql_message":"","mysql_number":null},{"actual":false,"expected":false,"expression":"newMysqlErr(tmysql.ErrLockWaitTimeout, \"Lock wait timeout exceeded\")","kind":"mysql","message":"Error 1205: Lock wait timeout exceeded","mysql_message":"Lock wait timeout exceeded","mysql_number":1205},{"actual":true,"expected":true,"expression":"newMysqlErr(tmysql.ErrLockDeadlock, \"Deadlock found when trying to get lock\")","kind":"mysql","message":"Error 1213: Deadlock found when trying to get lock","mysql_message":"Deadlock found when trying to get lock","mysql_number":1213}],"TestIsSyncPointIgnoreError":[{"actual":false,"expected":false,"expression":"errors.New(\"raw error\")","kind":"plain","message":"raw error","mysql_message":"","mysql_number":null},{"actual":false,"expected":false,"expression":"newMysqlErr(tmysql.ErrDupKeyName, \"Error: Duplicate key name 'some_key'\")","kind":"mysql","message":"Error 1061: Error: Duplicate key name 'some_key'","mysql_message":"Error: Duplicate key name 'some_key'","mysql_number":1061},{"actual":false,"expected":false,"expression":"newMysqlErr(tmysql.ErrNoDB, \"Error: Duplicate key name 'some_key'\")","kind":"mysql","message":"Error 1046: Error: Duplicate key name 'some_key'","mysql_message":"Error: Duplicate key name 'some_key'","mysql_number":1046},{"actual":false,"expected":false,"expression":"newMysqlErr(tmysql.ErrParse, \"Can't create database\")","kind":"mysql","message":"Error 1064: Can't create database","mysql_message":"Can't create database","mysql_number":1064},{"actual":true,"expected":true,"expression":"newMysqlErr(tmysql.ErrUnknownSystemVariable, \"Unknown system variable\")","kind":"mysql","message":"Error 1193: Unknown system variable","mysql_message":"Unknown system variable","mysql_number":1193}]},"retryable_1105_fragments":["Information schema is out of date","Information schema is changed"],"retryable_dml_numbers":[1213,8005,8022,8027,8028,8245,9001,9003,9004,9007],"supplemental_message_cases":[{"ddl":true,"dml":true,"message":"Information schema is out of date","number":1105},{"ddl":true,"dml":true,"message":"prefix: Information schema is out of date suffix","number":1105},{"ddl":true,"dml":false,"message":"information schema is changed","number":1105},{"ddl":true,"dml":false,"message":"unrelated error","number":1105},{"ddl":true,"dml":true,"message":"Information schema is changed","number":1105},{"ddl":true,"dml":true,"message":"prefix: Information schema is changed suffix","number":1105},{"ddl":true,"dml":false,"message":"information schema is changed","number":1105},{"ddl":true,"dml":false,"message":"unrelated error","number":1105}],"syncpoint_ignore_numbers":[1193]}"#).unwrap()
    }

    pub(crate) async fn error(row: &Value) -> Option<anyhow::Error> {
        let message = row["message"].as_str().unwrap().to_owned();
        Some(match row["kind"].as_str().unwrap() {
            "nil" => return None,
            "plain" => anyhow::anyhow!(message),
            "bad_connection" | "invalid_connection" => sqlx::Error::Io(std::io::Error::new(
                std::io::ErrorKind::ConnectionAborted,
                message,
            ))
            .into(),
            "ddl_state_not_found" => crate::ddl_job::Pending(message).into(),
            "mysql" => {
                let number = u16::try_from(row["mysql_number"].as_u64().unwrap()).unwrap();
                let message = row["mysql_message"].as_str().unwrap().to_owned();
                let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
                let address = listener.local_addr().unwrap();
                let sent = message.clone();
                let server = tokio::spawn(async move {
                    let (mut socket, _) = listener.accept().await.unwrap();
                    let mut packet = vec![0xff];
                    packet.extend_from_slice(&number.to_le_bytes());
                    packet.extend_from_slice(b"#HY000");
                    packet.extend_from_slice(sent.as_bytes());
                    let length = packet.len();
                    let mut frame =
                        vec![length as u8, (length >> 8) as u8, (length >> 16) as u8, 0];
                    frame.extend_from_slice(&packet);
                    socket.write_all(&frame).await.unwrap();
                    socket.shutdown().await.unwrap();
                });
                let options = sqlx::mysql::MySqlConnectOptions::new()
                    .host("127.0.0.1")
                    .port(address.port())
                    .username("policy-test")
                    .ssl_mode(sqlx::mysql::MySqlSslMode::Disabled);
                let result = tokio::time::timeout(
                    Duration::from_secs(3),
                    MySqlConnection::connect_with(&options),
                )
                .await
                .unwrap();
                let error = result.err().expect("ERR packet must reject the connection");
                tokio::time::timeout(Duration::from_secs(3), server)
                    .await
                    .unwrap()
                    .unwrap();
                let database = error
                    .as_database_error()
                    .unwrap()
                    .try_downcast_ref::<sqlx::mysql::MySqlDatabaseError>()
                    .unwrap();
                assert_eq!(database.number(), number);
                assert_eq!(database.message(), message);
                assert_eq!(database.code(), Some("HY000"));
                error.into()
            }
            other => panic!("unhandled actual Go error kind: {other}"),
        })
    }

    #[tokio::test]
    async fn pinned_go_retryable_dml_exact_original_cases() {
        let data = fixture();
        for row in data["original_roots"]["TestIsRetryableDMLError"]
            .as_array()
            .unwrap()
        {
            let expected = row["expected"].as_bool().unwrap();
            let error = error(row).await;
            assert_eq!(error.as_ref().is_some_and(retryable), expected, "{row}");
            if let Some(error) = error {
                assert_eq!(
                    retryable(&error.context("DML transaction")),
                    expected,
                    "{row}"
                );
            }
        }
    }

    #[test]
    fn pinned_go_retryable_dml_numeric_and_message_witnesses() {
        let data = fixture();
        let actual: Vec<u16> = (0..=u16::MAX)
            .filter(|n| retryable_number(*n, ""))
            .collect();
        assert_eq!(
            serde_json::to_value(actual).unwrap(),
            data["retryable_dml_numbers"]
        );
        for row in data["supplemental_message_cases"].as_array().unwrap() {
            assert_eq!(
                retryable_number(1105, row["message"].as_str().unwrap()),
                row["dml"].as_bool().unwrap(),
                "{row}"
            );
        }
    }
