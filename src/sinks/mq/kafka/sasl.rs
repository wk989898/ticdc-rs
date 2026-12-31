//! Kafka SASL configuration and credentials remain scoped to one sink.
pub(crate) mod gssapi;
pub(crate) mod oauth;
pub(crate) mod scram;
use super::retry::Error;
use crate::compat::uri::Uri;
use base64::{
    engine::{
        general_purpose::{GeneralPurpose, GeneralPurposeConfig},
        DecodePaddingMode,
    },
    Engine,
};
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use serde_json::Value;
use std::fmt;

pub(crate) const KEYS: [&str; 11] = [
    "sasl-user",
    "sasl-password",
    "sasl-mechanism",
    "sasl-gssapi-auth-type",
    "sasl-gssapi-keytab-path",
    "sasl-gssapi-kerberos-config-path",
    "sasl-gssapi-service-name",
    "sasl-gssapi-user",
    "sasl-gssapi-password",
    "sasl-gssapi-realm",
    "sasl-gssapi-disable-pafxfast",
];
pub(crate) const OAUTH_FIELDS: [&str; 9] = [
    "sasl_oauth_ca",
    "sasl_oauth_provider",
    "aws_msk_iam",
    "sasl_oauth_client_id",
    "sasl_oauth_client_secret",
    "sasl_oauth_token_url",
    "sasl_oauth_scopes",
    "sasl_oauth_grant_type",
    "sasl_oauth_audience",
];

/// Private bindings preserve arbitrary credential bytes without logging them.
#[derive(Clone, Default, PartialEq, Eq)]
pub(crate) struct Bytes(pub(crate) Vec<u8>);
impl Bytes {
    pub(crate) fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
    #[cfg(test)]
    pub(crate) fn text(&self) -> String {
        super::string_options::json_string(&self.0)
    }
}
impl fmt::Debug for Bytes {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("<redacted>")
    }
}
impl Serialize for Bytes {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        s.serialize_str(&base64::engine::general_purpose::STANDARD.encode(&self.0))
    }
}
impl<'de> Deserialize<'de> for Bytes {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        let text = String::deserialize(d)?;
        base64::engine::general_purpose::STANDARD
            .decode(text)
            .map(Self)
            .map_err(serde::de::Error::custom)
    }
}

#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(default, deny_unknown_fields)]
pub(crate) struct Gssapi {
    pub auth_type: u8,
    pub keytab: Bytes,
    pub config: Bytes,
    pub service: Bytes,
    pub username: Bytes,
    pub password: Bytes,
    pub realm: Bytes,
    pub disable_pafxfast: bool,
}
#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(default, deny_unknown_fields)]
pub(crate) struct Msk {
    region: String,
    role_arn: String,
    role_session_name: String,
    external_id: String,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(default, deny_unknown_fields)]
pub(crate) struct Oauth {
    #[serde(skip_serializing_if = "String::is_empty")]
    pub ca: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub msk: Option<Msk>,
    pub client_id: Bytes,
    pub client_secret: Bytes,
    pub token_url: String,
    pub scopes: Option<Vec<String>>,
    pub grant_type: String,
    pub audience: String,
}
impl Oauth {
    fn enabled(&self) -> bool {
        !self.client_id.is_empty() || !self.client_secret.is_empty() || !self.token_url.is_empty()
    }
}
#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(default, deny_unknown_fields)]
pub(crate) struct Options {
    pub user: Bytes,
    pub password: Bytes,
    pub mechanism: String,
    pub gssapi: Gssapi,
    pub oauth: Oauth,
}

pub(crate) fn decode_base64(value: &[u8]) -> Result<Vec<u8>, base64::DecodeError> {
    let filtered = value
        .iter()
        .copied()
        .filter(|byte| !matches!(byte, b'\r' | b'\n'))
        .collect::<Vec<_>>();
    GeneralPurpose::new(
        &base64::alphabet::STANDARD,
        GeneralPurposeConfig::new()
            .with_decode_allow_trailing_bits(true)
            .with_decode_padding_mode(DecodePaddingMode::RequireCanonical),
    )
    .decode(filtered)
}

fn file<'a>(configured: Option<&'a Value>, field: &str) -> Option<&'a Value> {
    configured
        .and_then(|v| v.get(field))
        .filter(|v| !v.is_null())
}
fn file_text<'a>(configured: Option<&'a Value>, field: &str) -> Result<Option<&'a str>, Error> {
    file(configured, field)
        .map(|v| {
            v.as_str()
                .ok_or_else(|| Error::wrapped(format!("{field} must be a string")))
        })
        .transpose()
}
fn merged(uri: &Uri, configured: Option<&Value>, key: &str) -> Result<Option<Vec<u8>>, Error> {
    let value = uri.query.get(key.as_bytes()).and_then(|v| v.first());
    let field = key.replace('-', "_");
    match value {
        Some(value) if !value.is_empty() || file(configured, &field).is_none() => {
            Ok(Some(value.clone()))
        }
        _ => Ok(file_text(configured, &field)?.map(|v| v.as_bytes().to_vec())),
    }
}

/// Gin binds all booleans before options.Apply validates any semantic fields.
pub(crate) fn bind(uri: &Uri) -> Result<(), Error> {
    for key in [
        "sasl-gssapi-disable-pafxfast",
        "enable-tls",
        "insecure-skip-verify",
    ] {
        if let Some(value) = uri.query.get(key.as_bytes()).and_then(|v| v.first()) {
            super::acks::boolean(value)?;
        }
    }
    Ok(())
}
impl Options {
    /// Apply the case-sensitive native factory switch to the transport config.
    pub(crate) fn complete(&self, target: &mut Self) {
        if !self.enabled() {
            return;
        }
        target.mechanism.clone_from(&self.mechanism);
        match self.mechanism.as_str() {
            "PLAIN" | "SCRAM-SHA-256" | "SCRAM-SHA-512" => {
                target.user.clone_from(&self.user);
                target.password.clone_from(&self.password);
            }
            "GSSAPI" => {
                target.gssapi.auth_type = self.gssapi.auth_type;
                target.gssapi.config.clone_from(&self.gssapi.config);
                target.gssapi.service.clone_from(&self.gssapi.service);
                target.gssapi.username.clone_from(&self.gssapi.username);
                target.gssapi.realm.clone_from(&self.gssapi.realm);
                target.gssapi.disable_pafxfast = self.gssapi.disable_pafxfast;
                match self.gssapi.auth_type {
                    1 => target.gssapi.password.clone_from(&self.gssapi.password),
                    2 => target.gssapi.keytab.clone_from(&self.gssapi.keytab),
                    _ => {}
                }
            }
            "OAUTHBEARER" => target.oauth = self.oauth.clone(),
            _ => {}
        }
    }
    pub(crate) fn runtime(&self) -> anyhow::Result<Option<Runtime>> {
        if !self.enabled() {
            return Ok(None);
        }
        let mut options = Self::default();
        self.complete(&mut options);
        options.validate_runtime()?;
        if options.mechanism == "GSSAPI" {
            gssapi::validate(&options.gssapi)?;
        }
        let oauth = (options.mechanism == "OAUTHBEARER")
            .then(|| oauth::Provider::new(options.oauth.clone()))
            .transpose()?;
        Ok(Some(Runtime { options, oauth }))
    }
    pub(crate) fn configured(uri: &Uri, configured: Option<&Value>) -> Result<Self, Error> {
        let mut options = Self::default();
        options.apply(uri, configured)?;
        Ok(options)
    }
    pub(crate) fn enabled(&self) -> bool {
        !self.mechanism.is_empty()
    }
    pub(crate) fn apply(&mut self, uri: &Uri, configured: Option<&Value>) -> Result<(), Error> {
        let assign = |target: &mut Bytes, key: &str| -> Result<(), Error> {
            if let Some(value) = merged(uri, configured, key)?.filter(|value| !value.is_empty()) {
                target.0 = value;
            }
            Ok(())
        };
        assign(&mut self.user, "sasl-user")?;
        assign(&mut self.password, "sasl-password")?;
        if let Some(value) = merged(uri, configured, "sasl-mechanism")?.filter(|v| !v.is_empty()) {
            let raw = super::string_options::json_string(&value);
            self.mechanism = match crate::filter::simple_lowercase(&raw).as_ref() {
                "plain" => "PLAIN",
                "scram-sha-256" => "SCRAM-SHA-256",
                "scram-sha-512" => "SCRAM-SHA-512",
                "gssapi" => "GSSAPI",
                "oauthbearer" => "OAUTHBEARER",
                _ => return Err(Error::wrapped(format!("unknown {raw} SASL mechanism"))),
            }
            .into();
        }
        if let Some(value) =
            merged(uri, configured, "sasl-gssapi-auth-type")?.filter(|v| !v.is_empty())
        {
            let raw = super::string_options::json_string(&value);
            self.gssapi.auth_type = match crate::filter::simple_lowercase(&raw).as_ref() {
                "user" => 1,
                "keytab" => 2,
                _ => return Err(Error::wrapped(format!("unknown {raw} auth type"))),
            };
        }
        assign(&mut self.gssapi.keytab, "sasl-gssapi-keytab-path")?;
        assign(&mut self.gssapi.config, "sasl-gssapi-kerberos-config-path")?;
        assign(&mut self.gssapi.service, "sasl-gssapi-service-name")?;
        assign(&mut self.gssapi.username, "sasl-gssapi-user")?;
        assign(&mut self.gssapi.password, "sasl-gssapi-password")?;
        assign(&mut self.gssapi.realm, "sasl-gssapi-realm")?;
        let query = uri
            .query
            .get(b"sasl-gssapi-disable-pafxfast".as_slice())
            .and_then(|v| v.first())
            .map(|v| super::acks::boolean(v))
            .transpose()?;
        let field = file(configured, "sasl_gssapi_disable_pafxfast");
        if let Some(value) = query.filter(|v| *v || field.is_none()).or(field
            .map(|v| {
                v.as_bool()
                    .ok_or_else(|| Error::wrapped("sasl_gssapi_disable_pafxfast must be a boolean"))
            })
            .transpose()?)
        {
            self.gssapi.disable_pafxfast = value;
        }
        let provider = file_text(configured, "sasl_oauth_provider")?.map(str::trim);
        let iam = file(configured, "aws_msk_iam");
        if provider.is_some() || iam.is_some() {
            if provider != Some("AWS_MSK_IAM") || self.mechanism != "OAUTHBEARER" {
                return Err(Error::invalid(
                    "AWS_MSK_IAM requires SASL OAUTHBEARER and provider AWS_MSK_IAM",
                ));
            }
            if OAUTH_FIELDS
                .iter()
                .filter(|k| !matches!(**k, "sasl_oauth_provider" | "aws_msk_iam"))
                .any(|key| file(configured, key).is_some())
            {
                return Err(Error::invalid(
                    "AWS_MSK_IAM cannot be combined with OAuth2 options",
                ));
            }
            let mut config: Msk = serde_json::from_value(iam.cloned().unwrap_or_default())
                .map_err(|_| Error::invalid("invalid aws_msk_iam configuration"))?;
            for field in [
                &mut config.region,
                &mut config.role_arn,
                &mut config.role_session_name,
                &mut config.external_id,
            ] {
                *field = field.trim().to_owned();
            }
            if config.region.is_empty()
                || !config
                    .region
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b == b'-')
            {
                return Err(Error::invalid("invalid AWS MSK IAM region"));
            }
            if config.role_arn.is_empty()
                && (!config.role_session_name.is_empty() || !config.external_id.is_empty())
            {
                return Err(Error::invalid(
                    "AWS role ARN required for role session name or external ID",
                ));
            }
            self.oauth.msk = Some(config);
        }
        if let Some(value) = file_text(configured, "sasl_oauth_ca")? {
            if value.is_empty() {
                return Err(Error::invalid("OAuth2 CA cannot be empty"));
            }
            self.oauth.ca = value.to_owned();
        }
        if let Some(value) = file_text(configured, "sasl_oauth_client_id")? {
            if value.is_empty() {
                return Err(Error::invalid("OAuth2 client ID cannot be empty"));
            }
            self.oauth.client_id.0 = value.as_bytes().to_vec();
        }
        if let Some(value) = file_text(configured, "sasl_oauth_client_secret")? {
            if value.is_empty() {
                return Err(Error::invalid("OAuth2 client secret cannot be empty"));
            }
            self.oauth.client_secret.0 = decode_base64(value.as_bytes())
                .map_err(|_| Error::invalid("OAuth2 client secret is not base64 encoded"))?;
        }
        if let Some(value) = file_text(configured, "sasl_oauth_token_url")? {
            if value.is_empty() {
                return Err(Error::invalid("OAuth2 token URL cannot be empty"));
            }
            self.oauth.token_url = value.into();
        }
        if self.oauth.enabled() || !self.oauth.ca.is_empty() {
            if self.mechanism != "OAUTHBEARER" {
                return Err(Error::invalid(format!(
                    "OAuth2 is only supported with SASL mechanism type OAUTHBEARER, but got {}",
                    self.mechanism
                )));
            }
            for (empty, message) in [
                (self.oauth.client_id.is_empty(), "OAuth2 client id is empty"),
                (
                    self.oauth.client_secret.is_empty(),
                    "OAuth2 client secret is empty",
                ),
                (self.oauth.token_url.is_empty(), "OAuth2 token url is empty"),
            ] {
                if empty {
                    return Err(Error::wrapped(message));
                }
            }
            self.oauth.grant_type = "client_credentials".into();
        }
        if let Some(value) = file(configured, "sasl_oauth_scopes") {
            let values = value
                .as_array()
                .ok_or_else(|| Error::wrapped("sasl_oauth_scopes must be a string array"))?;
            self.oauth.scopes = Some(
                values
                    .iter()
                    .map(|v| {
                        v.as_str().map(str::to_owned).ok_or_else(|| {
                            Error::wrapped("sasl_oauth_scopes must be a string array")
                        })
                    })
                    .collect::<Result<_, _>>()?,
            );
        }
        if let Some(value) = file_text(configured, "sasl_oauth_grant_type")? {
            self.oauth.grant_type = value.into();
        }
        if let Some(value) = file_text(configured, "sasl_oauth_audience")? {
            self.oauth.audience = value.into();
        }
        Ok(())
    }
    pub(crate) fn validate_runtime(&self) -> anyhow::Result<()> {
        if !self.enabled() {
            return Ok(());
        }
        let invalid = |message: &str| anyhow::anyhow!("kafka: invalid configuration ({message})");
        match self.mechanism.as_str() {
            "PLAIN"|"SCRAM-SHA-256"|"SCRAM-SHA-512"=> {
                if self.user.is_empty() {return Err(invalid("Net.SASL.User must not be empty when SASL is enabled"));}
                if self.password.is_empty() {return Err(invalid("Net.SASL.Password must not be empty when SASL is enabled"));}
            }
            "OAUTHBEARER"=>{},
            "GSSAPI"=> {
                if self.gssapi.service.is_empty() {return Err(invalid("Net.SASL.GSSAPI.ServiceName must not be empty when GSS-API mechanism is used"));}
                match self.gssapi.auth_type {
                    1 if self.gssapi.password.is_empty()=>return Err(invalid("Net.SASL.GSSAPI.Password must not be empty when GSS-API mechanism is used and Net.SASL.GSSAPI.AuthType = KRB5_USER_AUTH")),
                    2 if self.gssapi.keytab.is_empty()=>return Err(invalid("Net.SASL.GSSAPI.KeyTabPath must not be empty when GSS-API mechanism is used and Net.SASL.GSSAPI.AuthType = KRB5_KEYTAB_AUTH")),
                    1|2=>{},
                    _=>return Err(invalid("Net.SASL.GSSAPI.AuthType is invalid. Possible values are KRB5_USER_AUTH, KRB5_KEYTAB_AUTH, and KRB5_CCACHE_AUTH")),
                }
                for (empty,message) in [
                    (self.gssapi.config.is_empty(),"Net.SASL.GSSAPI.KerberosConfigPath must not be empty when GSS-API mechanism is used"),
                    (self.gssapi.username.is_empty(),"Net.SASL.GSSAPI.Username must not be empty when GSS-API mechanism is used"),
                    (self.gssapi.realm.is_empty(),"Net.SASL.GSSAPI.Realm must not be empty when GSS-API mechanism is used"),
                ] {if empty {return Err(invalid(message));}}
            }
            _=>return Err(invalid("The SASL mechanism configuration is invalid. Possible values are `OAUTHBEARER`, `PLAIN`, `SCRAM-SHA-256`, `SCRAM-SHA-512` and `GSSAPI`")),
        }
        Ok(())
    }
}

pub(crate) struct Runtime {
    pub(crate) options: Options,
    pub(crate) oauth: Option<oauth::Provider>,
}

/// Persist nonzero URI overrides to existing file pointers after admission.
pub(crate) fn preserve_file_overrides(uri: &str, replica: &mut Value) -> anyhow::Result<()> {
    let parsed = Uri::parse(uri)?;
    bind(&parsed)?;
    if let Some(file) = replica.pointer_mut("/sink/kafka_config") {
        for key in KEYS {
            let Some(value) = parsed.query.get(key.as_bytes()).and_then(|v| v.first()) else {
                continue;
            };
            let field = key.replace('-', "_");
            let Some(target) = file.get_mut(&field).filter(|v| !v.is_null()) else {
                continue;
            };
            if key == "sasl-gssapi-disable-pafxfast" {
                if super::acks::boolean(value)? {
                    *target = Value::Bool(true);
                }
            } else if !value.is_empty() {
                *target = Value::String(super::string_options::json_string(value));
            }
        }
    }
    super::string_options::preserve_file_overrides(uri, replica)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn fixture() -> Value {
        serde_json::from_str(include_str!(
            "../../../../tests/fixtures/kafka-sasl-options-native.json"
        ))
        .unwrap()
    }
    fn authentication_fixture() -> Value {
        serde_json::from_str(include_str!(
            "../../../../tests/fixtures/kafka-sasl-authentication-native.json"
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
                    let result =
                        conversation.step(expected["challenge"].as_str().unwrap().as_bytes());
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
            observations
                .push(json!({"index":row["index"],"begin_error":begin_error,"steps":steps}));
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
            ..Default::default()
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
    fn sasl_options_match_reference_cases() {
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
    fn sasl_factory_matches_reference_settings() {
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
}
