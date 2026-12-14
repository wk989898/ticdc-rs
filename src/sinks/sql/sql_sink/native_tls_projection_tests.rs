    use serde_json::Value;
    use std::{fs, path::PathBuf};

    struct Files(PathBuf);
    impl Drop for Files {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    fn substitute(value: &mut Value, directory: &str) {
        match value {
            Value::String(s) => *s = s.replace("$CERTS", directory),
            Value::Object(o) => {
                for v in o.values_mut() {
                    substitute(v, directory);
                }
            }
            Value::Array(a) => {
                for v in a {
                    substitute(v, directory);
                }
            }
            _ => {}
        }
    }

    #[tokio::test]
    async fn native_sql_tls_projection_matches_complete_go_chain() {
        use sha2::{Digest, Sha256};
        use x509_cert::der::{Decode, Encode};
        let directory =
            std::env::temp_dir().join(format!("ticdc-sql-tls-{}", uuid::Uuid::new_v4()));
        fs::create_dir(&directory).unwrap();
        let files = Files(directory);
        let tls: Value =
            serde_json::from_str(include_str!("../../../../tests/fixtures/tls-native.json")).unwrap();
        for (name, id) in tls["identities"].as_object().unwrap() {
            fs::write(
                files.0.join(format!("{name}.pem")),
                id["cert"].as_str().unwrap(),
            )
            .unwrap();
            fs::write(
                files.0.join(format!("{name}-key.pem")),
                id["key"].as_str().unwrap(),
            )
            .unwrap();
        }
        fs::write(files.0.join("invalid.pem"), "not a certificate\n").unwrap();
        let mut fixture: Value =
            serde_json::from_str(include_str!("../../../../tests/fixtures/native-sql-tls.json")).unwrap();
        substitute(&mut fixture, files.0.to_str().unwrap());
        let cases = fixture["cases"].as_array().unwrap();
        assert_eq!(cases.len(), 33);
        for case in cases {
            let request =
                serde_json::json!({"sink_uri":case["uri"],"replica_config":case["replica_config"]});
            let bound =
                crate::config_binding::bind(&serde_json::to_vec(&request).unwrap()).unwrap();
            let prepared = crate::replica_validation::prepare(&bound, |_| async { Ok(()) })
                .await
                .unwrap();
            let result =
                crate::sql_batch::project(case["uri"].as_str().unwrap(), &prepared.replica);
            assert_eq!(
                result.is_ok(),
                case["config_ok"].as_bool().unwrap(),
                "native SQL TLS {}: {result:?}",
                case["name"]
            );
            let Ok(projected) = result else { continue };
            crate::native_create::runtime_guard(&prepared.replica, case["uri"].as_str().unwrap())
                .await
                .unwrap();
            let options: sqlx::mysql::MySqlConnectOptions =
                super::driver_uri(&projected).unwrap().parse().unwrap();
            let projected = crate::go_uri::Uri::parse(&projected).unwrap();
            let enabled = !projected.get("ssl-ca").is_empty();
            assert_eq!(
                enabled,
                case["tls_enabled"].as_bool().unwrap(),
                "TLS enablement {}",
                case["name"]
            );
            assert_eq!(
                matches!(
                    options.get_ssl_mode(),
                    sqlx::mysql::MySqlSslMode::VerifyIdentity
                ),
                enabled
            );
            assert!(
                enabled || matches!(options.get_ssl_mode(), sqlx::mysql::MySqlSslMode::Disabled)
            );
            if enabled {
                let certs = crate::tls::certificates(
                    &fs::read(std::str::from_utf8(projected.get("ssl-ca")).unwrap()).unwrap(),
                );
                let subjects = certs
                    .into_iter()
                    .map(|der| {
                        let cert = x509_cert::Certificate::from_der(&der).unwrap();
                        format!(
                            "{:x}",
                            Sha256::digest(cert.tbs_certificate.subject.to_der().unwrap())
                        )
                    })
                    .collect::<Vec<_>>();
                assert_eq!(
                    serde_json::json!(subjects),
                    case["root_subject_sha256"],
                    "selected CA {}",
                    case["name"]
                );
                let paired =
                    !projected.get("ssl-cert").is_empty() && !projected.get("ssl-key").is_empty();
                assert_eq!(
                    paired,
                    case["client_callback"]["present"].as_bool().unwrap(),
                    "client pair {}",
                    case["name"]
                );
            }
        }
    }
