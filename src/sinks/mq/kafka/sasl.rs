//! Kafka SASL configuration and credentials remain scoped to one sink.
pub(crate) mod gssapi;
pub(crate) mod oauth;
pub(crate) mod scram;
use super::retry::Error;
use crate::go_uri::Uri;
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
pub(crate) const OAUTH_FIELDS: [&str; 6] = [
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
pub(crate) struct Oauth {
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
            self.mechanism = match crate::filter::go_lowercase(&raw).as_ref() {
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
            self.gssapi.auth_type = match crate::filter::go_lowercase(&raw).as_ref() {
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
        if self.oauth.enabled() {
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
#[path = "sasl/tests.rs"]
mod tests;
