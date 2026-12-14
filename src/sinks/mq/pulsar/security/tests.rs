    use super::*;
    use serde_json::json;
    use std::time::Duration;

    struct TokenDirectory(PathBuf);

    impl Drop for TokenDirectory {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    #[test]
    #[ignore = "requires the native Pulsar mTLS fixture's generated certificates"]
    fn legacy_pulsar_client_certificate_requires_matching_key() -> Result<()> {
        use x509_cert::der::Decode;

        let directory = PathBuf::from(std::env::var("PULSAR_LEGACY_TLS_FIXTURE")?);
        let path = |name| directory.join(name).to_string_lossy().into_owned();
        let certificate = path("broker_client.cert.pem");
        let client_key = path("broker_client.key-pk8.pem");
        let different_key = path("server.key-pk8.pem");
        let [leaf]: [rustls::pki_types::CertificateDer<'static>; 1] =
            crate::tls::certificates(&fs::read(&certificate)?)
                .try_into()
                .unwrap();
        assert_eq!(
            x509_cert::Certificate::from_der(leaf.as_ref())?
                .tbs_certificate
                .version,
            x509_cert::Version::V1
        );
        let loaded = crate::tls::load_client_identity(&certificate, &client_key)?;
        assert_eq!(loaded.end_entity_cert()?, &leaf);
        let error = crate::tls::load_client_identity(&certificate, &different_key).unwrap_err();
        assert!(error
            .to_string()
            .contains("TLS private key does not match client certificate"));
        Ok(())
    }

    #[tokio::test]
    async fn native_pulsar_token_and_basic_auth_follow_configured_priority() -> Result<()> {
        let uri = "pulsar://localhost/events?protocol=canal-json";
        let cases = [
            (
                "authentication-token='inline-fixture-token'\ntoken-from-file=''\n\
                 basic-user-name='unused'\nbasic-password=''\nauth-tls-certificate-path='/unused'",
                "token",
                b"inline-fixture-token".as_slice(),
            ),
            (
                "basic-user-name='fixture-user'\nbasic-password='basic-fixture-password'",
                "basic",
                b"fixture-user:basic-fixture-password".as_slice(),
            ),
        ];
        for (settings, method, expected) in cases {
            let toml = format!("[sink.pulsar-config]\n{settings}\n");
            let replica = crate::native_toml::replica(&toml)?;
            let prepared = crate::replica_validation::prepare(
                &json!({"sink_uri":uri,"replica_config":replica}),
                |_| async { Ok(()) },
            )
            .await?;
            crate::native_create::runtime_guard(&prepared.replica, uri).await?;
            let crate::mq::Spec::Pulsar(spec) = crate::mq::Spec::native(uri, &prepared.replica)?
            else {
                unreachable!()
            };
            let persisted = serde_json::to_value(spec)?;
            let reopened: crate::pulsar::Spec = serde_json::from_value(persisted)?;
            let mut auth = reopened.authentication(Duration::from_secs(2))?.unwrap();
            assert_eq!(auth.auth_method_name(), method);
            auth.initialize().await?;
            assert_eq!(auth.auth_data().await?, expected);
            let trace = format!("{reopened:?}");
            assert!(!trace.contains("inline-fixture-token"));
            assert!(!trace.contains("basic-fixture-password"));
        }
        Ok(())
    }

    #[tokio::test]
    async fn native_pulsar_token_file_reloads_credentials_for_challenges() -> Result<()> {
        let directory = TokenDirectory(
            std::env::temp_dir().join(format!("pulsar-token-{}", uuid::Uuid::new_v4())),
        );
        fs::create_dir(&directory.0)?;
        let token = directory.0.join("pulsar.jwt");
        fs::write(&token, b" \ninitial-fixture-token\n ")?;
        let toml = format!(
            "[sink.pulsar-config]\n\
             token-from-file='{}'\n\
             [sink.pulsar-config.oauth2]\n\
             oauth2-issuer-url='http://localhost:9931'\n\
             oauth2-audience='unused'\n\
             oauth2-client-id='unused'\n\
             oauth2-private-key='/unused/credentials.json'\n",
            token.display()
        );
        let uri = "pulsar://localhost/events?protocol=canal-json";
        let replica = crate::native_toml::replica(&toml)?;
        let prepared = crate::replica_validation::prepare(
            &json!({"sink_uri":uri,"replica_config":replica}),
            |_| async { Ok(()) },
        )
        .await?;
        crate::native_create::runtime_guard(&prepared.replica, uri).await?;
        let crate::mq::Spec::Pulsar(spec) = crate::mq::Spec::native(uri, &prepared.replica)? else {
            unreachable!()
        };
        let binding = serde_json::to_value(spec)?;
        assert_eq!(binding["token_file"].as_str(), token.to_str());
        assert!(!binding.to_string().contains("initial-fixture-token"));
        let spec: crate::pulsar::Spec = serde_json::from_value(binding)?;
        let mut auth = spec.authentication(Duration::from_secs(2))?.unwrap();
        assert_eq!(auth.auth_method_name(), "token");
        auth.initialize().await?;
        assert_eq!(auth.auth_data().await?, b"initial-fixture-token");

        let next = directory.0.join("rotated.jwt");
        fs::write(&next, b"\nrotated-fixture-token ")?;
        fs::rename(next, &token)?;
        assert_eq!(auth.auth_data().await?, b"rotated-fixture-token");
        fs::write(&token, b" \n")?;
        assert!(matches!(
            auth.auth_data().await,
            Err(AuthenticationError::Custom(_))
        ));
        let legacy = crate::pulsar::Spec::parse(uri, vec![])?;
        assert!(serde_json::to_value(legacy)?.get("token_file").is_none());
        Ok(())
    }
