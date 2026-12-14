    use super::*;
    use axum::{
        body::Bytes,
        extract::State,
        routing::{get, post},
        Json, Router,
    };
    use serde_json::json;
    use std::{
        collections::BTreeMap,
        sync::{
            atomic::{AtomicUsize, Ordering},
            Arc,
        },
    };

    struct CredentialsFile(PathBuf);

    impl Drop for CredentialsFile {
        fn drop(&mut self) {
            let _ = std::fs::remove_file(&self.0);
        }
    }

    #[tokio::test]
    async fn native_pulsar_oauth_loads_rotated_credentials_when_token_expires() -> Result<()> {
        let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0)).await?;
        let issuer = format!("http://{}", listener.local_addr()?);
        let metadata = json!({"issuer":issuer,"token_endpoint":format!("{issuer}/token")});
        let requests = Arc::new(AtomicUsize::new(0));
        let routes = Router::new()
            .route(
                "/.well-known/openid-configuration",
                get(move || {
                    let metadata = metadata.clone();
                    async move { Json(metadata) }
                }),
            )
            .route(
                "/token",
                post(
                    |State(requests): State<Arc<AtomicUsize>>, body: Bytes| async move {
                        let mut encoded = Url::parse("http://localhost/").unwrap();
                        encoded.set_query(Some(std::str::from_utf8(&body).unwrap()));
                        let form: BTreeMap<String, String> =
                            encoded.query_pairs().into_owned().collect();
                        let attempt = requests.fetch_add(1, Ordering::Relaxed);
                        assert_eq!(form["grant_type"], "client_credentials");
                        assert_eq!(form["client_id"], "fixture");
                        assert_eq!(form["audience"], "cdc");
                        assert_eq!(form["scope"], "write");
                        assert_eq!(form["client_secret"], ["initial", "rotated"][attempt]);
                        Json(json!({
                            "access_token":format!("issued-{attempt}"),
                            "token_type":"Bearer","expires_in":1
                        }))
                    },
                ),
            )
            .with_state(requests.clone());
        let server = tokio::spawn(async move { axum::serve(listener, routes).await });
        let credentials = CredentialsFile(
            std::env::temp_dir().join(format!("pulsar-oauth2-{}.json", uuid::Uuid::new_v4())),
        );
        let store_secret = |secret: &str| {
            std::fs::write(
                &credentials.0,
                json!({"client_id":"fixture","client_secret":secret}).to_string(),
            )
        };
        store_secret("initial")?;
        let toml = format!(
            "[sink.pulsar-config.oauth2]\n\
             oauth2-issuer-url='{issuer}'\n\
             oauth2-audience='cdc'\n\
             oauth2-client-id='fixture'\n\
             oauth2-scope='write'\n\
             oauth2-private-key='{}'\n",
            credentials.0.display()
        );
        let config = crate::native_toml::replica(&toml)?;
        let uri = "pulsar://localhost/events?protocol=canal-json";
        let prepared = crate::replica_validation::prepare(
            &json!({"sink_uri":uri,"replica_config":config}),
            |_| async { Ok(()) },
        )
        .await?;
        crate::native_create::runtime_guard(&prepared.replica, uri).await?;
        let crate::mq::Spec::Pulsar(spec) = crate::mq::Spec::native(uri, &prepared.replica)? else {
            unreachable!()
        };
        assert!(!serde_json::to_string(&spec)?.contains("client_secret"));
        let mut auth = spec.oauth2.unwrap().provider(Duration::from_secs(2))?;
        auth.initialize().await?;
        assert_eq!(auth.auth_method_name(), "token");
        assert_eq!(auth.auth_data().await?, b"issued-0");
        assert_eq!(auth.auth_data().await?, b"issued-0");
        assert_eq!(requests.load(Ordering::Relaxed), 1);
        store_secret("rotated")?;
        tokio::time::sleep(Duration::from_millis(1100)).await;
        assert_eq!(auth.auth_data().await?, b"issued-1");
        assert_eq!(requests.load(Ordering::Relaxed), 2);
        server.abort();
        let _ = server.await;
        Ok(())
    }
