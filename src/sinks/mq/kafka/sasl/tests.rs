use super::*;
use serde_json::json;

fn fixture() -> Value {
    serde_json::from_str(include_str!(
        "../../../../../tests/fixtures/kafka-sasl-options-native.json"
    ))
    .unwrap()
}
fn authentication_fixture() -> Value {
    serde_json::from_str(include_str!(
        "../../../../../tests/fixtures/kafka-sasl-authentication-native.json"
    ))
    .unwrap()
}
fn hex(raw: &str) -> Vec<u8> {
    raw.as_bytes()
        .chunks_exact(2)
        .map(|v| u8::from_str_radix(std::str::from_utf8(v).unwrap(), 16).unwrap())
        .collect()
}
#[test]
fn scram_conversations_match_the_actual_native_factory_for_both_hashes() {
    let fixture = authentication_fixture();
    let rows = fixture["rows"].as_array().unwrap();
    assert_eq!(rows.len(), 43);
    let mut observations = Vec::new();
    for row in &rows[..42] {
        let mut conversation = scram::Conversation::with_nonce(
            &hex(row["user_hex"].as_str().unwrap()),
            &hex(row["password_hex"].as_str().unwrap()),
            row["mechanism"] == "SCRAM-SHA-512",
            row["nonce"].as_str().unwrap().into(),
        );
        let begin_error = conversation
            .as_ref()
            .err()
            .map(ToString::to_string)
            .unwrap_or_default();
        assert_eq!(
            begin_error, row["begin_error"],
            "{} {}",
            row["mechanism"], row["name"]
        );
        let mut steps = Vec::new();
        if let Ok(conversation) = &mut conversation {
            for expected in row["steps"].as_array().unwrap() {
                let result = conversation.step(expected["challenge"].as_str().unwrap().as_bytes());
                let actual = match result {
                    Ok(response) => {
                        json!({"response":String::from_utf8(response).unwrap(),"error":"","challenge":expected["challenge"]})
                    }
                    Err(error) => {
                        json!({"response":"","error":error.to_string(),"challenge":expected["challenge"]})
                    }
                };
                assert_eq!(&actual, expected, "{} {}", row["mechanism"], row["name"]);
                steps.push(actual);
            }
        }
        observations.push(json!({"index":row["index"],"begin_error":begin_error,"steps":steps}));
    }
    println!("SASL_SCRAM_RECEIPT {}", json!({"rows":observations}));
}
#[tokio::test]
async fn oauth_requests_fallback_refresh_and_cache_match_executed_native_provider() {
    use axum::{
        extract::State,
        http::{HeaderMap, StatusCode},
        routing::post,
        Router,
    };
    use std::sync::{Arc, Mutex};
    async fn endpoint(
        State(requests): State<Arc<Mutex<Vec<Value>>>>,
        headers: HeaderMap,
        body: String,
    ) -> (StatusCode, [(&'static str, &'static str); 1], &'static str) {
        let mut requests = requests.lock().unwrap();
        requests.push(json!({"method":"POST","path":"/token","authorization":headers.get("authorization").map(|v|v.to_str().unwrap()).unwrap_or_default(),"content_type":headers.get("content-type").unwrap().to_str().unwrap(),"body":body}));
        let (status, body) = match requests.len() {
            1 => (StatusCode::UNAUTHORIZED, r#"{"error":"invalid_client"}"#),
            2 => (StatusCode::OK, r#"{"access_token":"short","expires_in":1}"#),
            _ => (
                StatusCode::OK,
                r#"{"access_token":"long","expires_in":"3600"}"#,
            ),
        };
        (status, [("content-type", "application/json")], body)
    }
    let requests = Arc::new(Mutex::new(Vec::new()));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/token", listener.local_addr().unwrap());
    let app = Router::new()
        .route("/token", post(endpoint))
        .with_state(requests.clone());
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let provider = oauth::Provider::new(Oauth {
        client_id: Bytes(b"a:b +/~".to_vec()),
        client_secret: Bytes(b"s:e&+ cret".to_vec()),
        token_url: url,
        scopes: Some(vec!["read".into(), "write".into()]),
        grant_type: "custom".into(),
        audience: "broker audience".into(),
    })
    .unwrap();
    let mut tokens = Vec::new();
    for _ in 0..3 {
        tokens.push(provider.token().await.unwrap());
    }
    let actual = json!({"kind":"oauth","requests":*requests.lock().unwrap(),"tokens":tokens});
    assert_eq!(actual, authentication_fixture()["rows"][42]);
    println!("SASL_OAUTH_RECEIPT {actual}");
    server.abort();
    let _ = server.await;
}
fn shape(options: &Options) -> Value {
    let gss = &options.gssapi;
    let oauth = &options.oauth;
    json!({
        "SASLUser":options.user.text(),"SASLPassword":options.password.text(),"SASLMechanism":options.mechanism,
        "GSSAPI":{
            "sasl-gssapi-auth-type":gss.auth_type,"sasl-gssapi-keytab-path":gss.keytab.text(),
            "sasl-gssapi-kerberos-config-path":gss.config.text(),"sasl-gssapi-service-name":gss.service.text(),
            "sasl-gssapi-user":gss.username.text(),"sasl-gssapi-password":gss.password.text(),
            "sasl-gssapi-realm":gss.realm.text(),"sasl-gssapi-disable-pafxfast":gss.disable_pafxfast
        },
        "OAuth2":{"ClientID":oauth.client_id.text(),"ClientSecret":oauth.client_secret.text(),"TokenURL":oauth.token_url,"Scopes":oauth.scopes,"GrantType":oauth.grant_type,"Audience":oauth.audience}
    })
}
#[test]
fn original_apply_sasl_assertions_match_pinned_go() {
    let fixture = fixture();
    let rows = fixture["rows"].as_array().unwrap();
    let rows = rows
        .iter()
        .filter(|v| v["kind"] == "options")
        .collect::<Vec<_>>();
    assert_eq!(rows.len(), 13);
    let mut observations = Vec::new();
    for row in rows {
        let configured = row["file_before"].as_object().map(|fields| {
            Value::Object(
                fields
                    .iter()
                    .map(|(key, value)| (key.replace('-', "_"), value.clone()))
                    .collect(),
            )
        });
        let uri = Uri::parse(row["uri"].as_str().unwrap()).unwrap();
        let mut options = Options::default();
        let error = options
            .apply(&uri, configured.as_ref())
            .err()
            .map(|v| v.to_string())
            .unwrap_or_default();
        assert_eq!(error, row["error"], "{}", row["name"]);
        assert_eq!(shape(&options), row["sasl"], "{}", row["name"]);
        let secret_hex = options
            .oauth
            .client_secret
            .0
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect::<String>();
        assert_eq!(secret_hex, row["oauth_secret_hex"]);
        observations.push(json!({"index":row["index"],"sasl":shape(&options),"error":error,"oauth_secret_hex":secret_hex}));
    }
    println!("SASL_OPTIONS_RECEIPT {}", json!({"rows":observations}));
}
#[test]
fn original_complete_sarama_sasl_factory_assertions_match_pinned_go() {
    let fixture = fixture();
    let rows = fixture["rows"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|v| v["kind"] == "factory")
        .collect::<Vec<_>>();
    assert_eq!(rows.len(), 4);
    let mut target = Options::default();
    for (index, mechanism) in ["", "plain", "plain", "SCRAM-SHA-512"]
        .into_iter()
        .enumerate()
    {
        if index == 2 {
            target = Options::default();
        }
        let options = Options {
            mechanism: mechanism.into(),
            user: Bytes(b"user".to_vec()),
            password: Bytes(b"password".to_vec()),
            ..Default::default()
        };
        options.complete(&mut target);
        let actual = json!({"kind":"factory","index":index,"enabled":target.enabled(),"mechanism":target.mechanism,"user":target.user.text(),"password":target.password.text(),"scram_generator_present":matches!(target.mechanism.as_str(),"SCRAM-SHA-256"|"SCRAM-SHA-512")});
        assert_eq!(&actual, rows[index]);
        println!("SASL_FACTORY_RECEIPT {actual}");
    }
}
#[tokio::test]
async fn native_merge_persistence_and_binding_keep_credentials_scoped_to_the_feed() {
    let uri = "kafka://127.0.0.1:1/events?sasl-mechanism=plain&sasl-user=%E2%82&sasl-password=next&sasl-gssapi-disable-pafxfast=false";
    let mut replica = crate::config_binding::replica_defaults();
    replica["sink"]["protocol"] = json!("open-protocol");
    replica["sink"]["kafka_config"] = json!({"sasl_mechanism":"SCRAM-SHA-256","sasl_user":"file","sasl_password":"old","sasl_gssapi_disable_pafxfast":true});
    let spec = super::super::Spec::parse_native(uri, &replica).unwrap();
    let sasl = spec.sasl.as_ref().unwrap();
    assert_eq!(sasl.mechanism, "PLAIN");
    assert_eq!(sasl.user.0, [0xe2, 0x82]);
    assert_eq!(sasl.password.0, b"next");
    assert!(sasl.gssapi.disable_pafxfast);
    assert!(!format!("{sasl:?}").contains("next"));
    let restored: super::super::Spec =
        serde_json::from_slice(&serde_json::to_vec(&spec).unwrap()).unwrap();
    assert_eq!(restored.sasl, spec.sasl);
    preserve_file_overrides(uri, &mut replica).unwrap();
    assert_eq!(
        replica["sink"]["kafka_config"]["sasl_user"],
        "\u{fffd}\u{fffd}"
    );
    assert_eq!(replica["sink"]["kafka_config"]["sasl_password"], "next");
    assert_eq!(replica["sink"]["kafka_config"]["sasl_mechanism"], "plain");
    assert_eq!(
        replica["sink"]["kafka_config"]["sasl_gssapi_disable_pafxfast"],
        true
    );
    let before = super::super::Kafka::shared_topic_format(&spec).unwrap();
    let mut changed = spec.clone();
    changed.sasl.as_mut().unwrap().password.0 = b"other".to_vec();
    assert_eq!(
        before,
        super::super::Kafka::shared_topic_format(&changed).unwrap()
    );
    let disabled = super::super::Spec::parse(
        "kafka://127.0.0.1:1/events?sasl-user=u&sasl-password=p",
        vec![],
    )
    .unwrap();
    assert!(disabled.sasl.is_none());
    for key in [
        "sasl-gssapi-disable-pafxfast",
        "enable-tls",
        "insecure-skip-verify",
    ] {
        let uri = format!("kafka://127.0.0.1:1/events?partition-num=-1&{key}=bad");
        let error = super::super::Spec::parse(&uri, vec![])
            .unwrap_err()
            .to_string();
        assert!(error.contains("strconv.ParseBool"), "{error}");
    }
}

#[test]
fn original_token_provider_url_assertions_preserve_the_escape_error_cause() {
    let mut config = Oauth {
        client_id: Bytes(b"client-id".to_vec()),
        client_secret: Bytes(b"client-secret".to_vec()),
        token_url: "http://localhost:8080/oauth2/token".into(),
        scopes: Some(vec!["scope1".into(), "scope2".into()]),
        grant_type: "client_credentials".into(),
        ..Default::default()
    };
    assert!(oauth::Provider::new(config.clone()).is_ok());
    config.token_url = "http://test.com/Segment%%2815197306101420000%29".into();
    let error = oauth::Provider::new(config).err().unwrap();
    assert!(format!("{error:#}").contains("[CDC:ErrKafkaInvalidConfig]"));
    assert!(format!("{error:#}").contains("invalid URL escape"));
    assert!(error.chain().any(|cause| cause.is::<oauth::EscapeError>()));
}

#[test]
fn original_new_sarama_config_invalid_oauth_url_assertions_reach_the_transport_factory() {
    let mut spec = super::super::Spec::parse("kafka://127.0.0.1:1/events", vec![]).unwrap();
    spec.sasl = Some(Options {
        mechanism: "OAUTHBEARER".into(),
        oauth: Oauth {
            token_url: "http://test.com/Segment%%2815197306101420000%29".into(),
            ..Default::default()
        },
        ..Default::default()
    });
    let error = crate::kafka_wire::Client::automatic(&spec).err().unwrap();
    assert!(error.to_string().starts_with("[CDC:ErrKafkaInvalidConfig]"));
    assert!(error.chain().any(|cause| cause.is::<oauth::EscapeError>()));
}
