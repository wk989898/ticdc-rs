//! Kerberos is implemented in Rust; each exchange stays in its isolated worker.
use super::*;
use rskrb5::{
    client::{KdcProtocol, Principal, TokioClient, TokioKdcTransport},
    keytab::{EncryptionKey, Keytab},
    spnego::{self, InitiatorContextOptions, WrapToken},
    Config,
};
use std::{
    collections::BTreeMap,
    os::unix::ffi::OsStringExt,
    time::{Duration, SystemTime},
};

pub(super) struct Session {
    key: EncryptionKey,
    finished: bool,
}
impl Session {
    pub(super) fn new(options: &Gssapi, broker: &str) -> Result<(Self, Vec<u8>)> {
        super::validate(options)?;
        let text = std::fs::read_to_string(std::ffi::OsString::from_vec(options.config.0.clone()))
            .context("load Kerberos configuration")?;
        let config = Config::parse(&text).context("parse Kerberos configuration")?;
        let skew = config.libdefaults.clockskew;
        // Preserve Sarama's SplitN(addr, ":", 2), including its IPv6 behavior.
        let host = broker.split(':').next().unwrap_or_default();
        let realm = resolve_realm(&text, host)?
            .filter(|v| !v.is_empty())
            .unwrap_or_else(|| options.realm.0.clone());
        let user = principal(&options.username.0, &options.realm.0)?;
        let mut service = options.service.0.clone();
        service.push(b'/');
        service.extend_from_slice(host.as_bytes());
        let service = principal(&service, &realm)?;
        let mut client = match options.auth_type {
            1 => TokioClient::with_password(
                config,
                KdcProtocol::Auto,
                user,
                options.password.0.clone(),
            ),
            2 => TokioClient::with_keytab(
                config,
                KdcProtocol::Auto,
                user,
                Keytab::parse(
                    &std::fs::read(std::ffi::OsString::from_vec(options.keytab.0.clone()))
                        .context("load Kerberos keytab")?,
                )
                .context("parse Kerberos keytab")?,
            ),
            _ => anyhow::bail!("invalid Kerberos authentication type"),
        }
        .with_fast_negotiation(!options.disable_pafxfast)
        .with_transport(TokioKdcTransport::new().with_tcp_response_limit(LIMIT));
        // main dispatches this worker before the application's Tokio runtime starts.
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?;
        let ticket = runtime.block_on(async {
            let tgt = client.login().await.context("obtain Kerberos TGT")?;
            validate_as_time(tgt.auth_time, SystemTime::now(), skew)?;
            let ticket = client
                .get_service_ticket(service)
                .await
                .context("obtain Kerberos service ticket")?;
            validate_tgs_time(ticket.start_time, ticket.auth_time, SystemTime::now(), skew)?;
            Ok::<_, anyhow::Error>(ticket)
        })?;
        let context = spnego::init_sec_context(&ticket, InitiatorContextOptions::new())?;
        // Kafka requires the raw Kerberos GSS token, not the SPNEGO/HTTP wrapper.
        let token = context.krb5_token.encode()?;
        ensure!(
            !token.is_empty() && token.len() <= LIMIT,
            "invalid Kerberos initial token length"
        );
        Ok((
            Self {
                key: context.session_key,
                finished: false,
            },
            token,
        ))
    }
    pub(super) fn finish(&mut self, token: &[u8]) -> Result<Vec<u8>> {
        ensure!(!self.finished, "Kerberos exchange already finished");
        ensure!(token.len() <= LIMIT, "Kerberos server token too large");
        let offer = WrapToken::decode(token, true)?;
        ensure!(
            offer.verify(&self.key, spnego::GSSAPI_ACCEPTOR_SEAL_USAGE)?,
            "invalid Kerberos server integrity"
        );
        let payload = offer
            .payload
            .context("missing Kerberos server security layer")?;
        // Sarama signs the exact verified offer payload as its layer selection.
        let response = WrapToken::new_initiator(payload, &self.key)?.encode()?;
        self.finished = true;
        Ok(response)
    }
}

fn principal(name: &[u8], realm: &[u8]) -> Result<Principal> {
    Ok(Principal::new_bytes(realm, 1, name.split(|b| *b == b'/')))
}

fn within_skew(value: SystemTime, now: SystemTime, allowed: Duration) -> bool {
    value
        .duration_since(now)
        .unwrap_or_else(|_| now.duration_since(value).unwrap())
        <= allowed
}
fn validate_as_time(auth_time: SystemTime, now: SystemTime, allowed: Duration) -> Result<()> {
    ensure!(
        within_skew(auth_time, now, allowed),
        "AS-REP clock skew exceeds configured limit"
    );
    Ok(())
}
fn validate_tgs_time(
    start: SystemTime,
    auth: SystemTime,
    now: SystemTime,
    allowed: Duration,
) -> Result<()> {
    ensure!(
        within_skew(start, now, allowed) || within_skew(auth, now, allowed),
        "TGS-REP clock skew exceeds configured limit"
    );
    Ok(())
}

fn resolve_realm(config: &str, host: &str) -> Result<Option<Vec<u8>>> {
    let mut in_section = false;
    let mut map = BTreeMap::new();
    for line in config.lines() {
        let line = line.trim();
        if line.is_empty() || line.starts_with(['#', ';']) {
            continue;
        }
        if line.starts_with('[') {
            in_section = line
                .strip_prefix("[domain_realm]")
                .is_some_and(|rest| rest.is_empty() || rest.starts_with(char::is_whitespace));
            continue;
        }
        if !in_section {
            continue;
        }
        let line = line.split(['#', ';']).next().unwrap_or_default().trim();
        if line.is_empty() {
            continue;
        }
        let mut parts = line.split('=');
        let domain =
            crate::filter::go_lowercase(parts.next().unwrap_or_default().trim()).into_owned();
        let realm = parts
            .next()
            .context("invalid Kerberos domain_realm entry")?
            .trim();
        map.insert(domain, realm.as_bytes().to_vec());
    }
    let host = host.strip_suffix('.').unwrap_or(host);
    if let Some(realm) = map.get(host) {
        return Ok(Some(realm.clone()));
    }
    for (i, b) in host.bytes().enumerate() {
        if b == b'.' {
            if let Some(realm) = map.get(&host[i..]) {
                return Ok(Some(realm.clone()));
            }
        }
    }
    Ok(None)
}

#[cfg(test)]
mod tests {
    use super::*;
    use base64::{engine::general_purpose::STANDARD, Engine};
    use rskrb5::client::{self, AsRepSession, AsReqOptions, TgsReqOptions};
    #[test]
    fn native_principal_components_and_realm_lookup_preserve_literal_names() {
        let name = principal(b"u@literal/a\\b/\0\n\t\x08", b"R@A/L\\M").unwrap();
        assert_eq!(name.components, ["u@literal", "a\\b", "\0\n\t\u{8}"]);
        assert_eq!(name.realm, "R@A/L\\M");
        let config = "[libdefaults]\n default_realm = IGNORED\n[domain_realm]\n .com = ROOT\n .example.com = DOMAIN\n Host.Example.Com = EXACT ; comment\n .example.com = REPLACED\n empty =\n[unknown]\n other = IGNORED\n";
        for (host, expected) in [
            ("host.example.com", Some("EXACT")),
            ("host.example.com.", Some("EXACT")),
            ("other.example.com", Some("REPLACED")),
            ("other.com", Some("ROOT")),
            ("Host.Example.Com", None),
            ("unknown", None),
            ("empty", Some("")),
        ] {
            assert_eq!(
                resolve_realm(config, host).unwrap(),
                expected.map(|v| v.as_bytes().to_vec()),
                "{host}"
            );
        }
        assert!(resolve_realm("[domain_realm]\nmissing-equals", "host").is_err());
    }
    #[test]
    fn configuration_accepts_both_native_fast_flags_and_complete_password_bytes() {
        for disabled in [false, true] {
            let options = Gssapi {
                auth_type: 1,
                password: Bytes(b"prefix\0suffix\xff".to_vec()),
                disable_pafxfast: disabled,
                ..Default::default()
            };
            assert!(super::super::validate(&options).is_ok());
            let restored: Gssapi =
                serde_json::from_slice(&serde_json::to_vec(&options).unwrap()).unwrap();
            assert_eq!(restored.password.0, b"prefix\0suffix\xff");
            assert_eq!(restored.disable_pafxfast, disabled);
        }
    }
    #[test]
    fn as_rep_time_accepts_the_boundary_and_rejects_both_skew_directions() {
        let now = SystemTime::UNIX_EPOCH + Duration::from_secs(1000);
        let allowed = Duration::from_secs(300);
        for delta in [0, 300] {
            assert!(validate_as_time(now + Duration::from_secs(delta), now, allowed).is_ok());
            assert!(validate_as_time(now - Duration::from_secs(delta), now, allowed).is_ok());
        }
        for value in [
            now + Duration::from_secs(301),
            now - Duration::from_secs(301),
        ] {
            assert!(validate_as_time(value, now, allowed).is_err());
        }
    }
    #[test]
    fn tgs_rep_time_uses_start_or_auth_time_as_in_the_pinned_go_verifier() {
        let now = SystemTime::UNIX_EPOCH + Duration::from_secs(1000);
        let allowed = Duration::from_secs(300);
        let stale = now - Duration::from_secs(301);
        assert!(validate_tgs_time(stale, now, now, allowed).is_ok());
        assert!(validate_tgs_time(now, stale, now, allowed).is_ok());
        assert!(validate_tgs_time(stale, now + Duration::from_secs(301), now, allowed).is_err());
    }
    #[test]
    fn zero_skew_requires_an_exact_clock_match() {
        let now = SystemTime::UNIX_EPOCH + Duration::from_secs(1000);
        assert!(validate_as_time(now, now, Duration::ZERO).is_ok());
        assert!(validate_as_time(now + Duration::from_nanos(1), now, Duration::ZERO).is_err());
    }
    fn key() -> EncryptionKey {
        EncryptionKey {
            etype: 18,
            value: vec![0x42; 32],
        }
    }
    fn offer(key: &EncryptionKey) -> Vec<u8> {
        let mut token = WrapToken::new(1, 0);
        token.ec = 12;
        token.payload = Some(vec![1, 0, 0, 0]);
        token
            .set_checksum(key, spnego::GSSAPI_ACCEPTOR_SEAL_USAGE)
            .unwrap();
        token.encode().unwrap()
    }
    #[test]
    fn security_layer_echoes_the_verified_payload_only_once() {
        let key = key();
        let wire = offer(&key);
        let mut session = Session {
            key: key.clone(),
            finished: false,
        };
        let response = session.finish(&wire).unwrap();
        let token = WrapToken::decode(&response, false).unwrap();
        assert!(token
            .verify(&key, spnego::GSSAPI_INITIATOR_SEAL_USAGE)
            .unwrap());
        assert_eq!(token.payload.unwrap(), [1, 0, 0, 0]);
        assert!(session
            .finish(&wire)
            .unwrap_err()
            .to_string()
            .contains("already finished"));
    }
    #[test]
    fn security_layer_rejects_wrong_direction_and_corrupted_integrity() {
        let key = key();
        let mut wire = offer(&key);
        let last = wire.len() - 1;
        wire[last] ^= 1;
        let mut session = Session {
            key: key.clone(),
            finished: false,
        };
        assert!(session.finish(&wire).is_err());
        let wrong = WrapToken::new_initiator(vec![1, 0, 0, 0], &key)
            .unwrap()
            .encode()
            .unwrap();
        assert!(session.finish(&wrong).is_err());
        assert!(!session.finished);
    }
    #[test]
    fn unicode_kerberos_principals_round_trip_without_losing_utf8_octets() {
        let user = principal("用户/部门".as_bytes(), b"RUST.TEST").unwrap();
        let built = client::build_as_req(
            user,
            Principal::tgt_service("RUST.TEST"),
            AsReqOptions::new(SystemTime::UNIX_EPOCH + Duration::from_secs(1000), 17),
        )
        .unwrap();
        let decoded = rskrb5::kdc_req::decode_as_req(&built.der).unwrap();
        let name = decoded.0.req_body.cname.unwrap();
        assert_eq!(name.string[0].as_bytes(), "用户".as_bytes());
        assert_eq!(name.string[1].as_bytes(), "部门".as_bytes());
    }
    #[test]
    fn principal_wire_and_password_salt_preserve_every_byte_and_literal_escape_prefixes() {
        let all: Vec<u8> = (0..=255).collect();
        for bytes in [
            all.as_slice(),
            b"\0ticdc-krb5-bytes:v1:ff".as_slice(),
            b"\0ticdc-krb5-bytes:v1:".as_slice(),
            b"\0ticdc-krb5-bytes:v1:invalid".as_slice(),
        ] {
            let user = principal(bytes, b"RUST.TEST").unwrap();
            let request = client::build_as_req(
                user.clone(),
                Principal::tgt_service("RUST.TEST"),
                AsReqOptions::new(SystemTime::UNIX_EPOCH + Duration::from_secs(1000), 17),
            )
            .unwrap();
            let decoded = rskrb5::kdc_req::decode_as_req(&request.der).unwrap();
            let components = decoded.0.req_body.cname.unwrap().string;
            let expected: Vec<&[u8]> = bytes.split(|b| *b == b'/').collect();
            assert_eq!(components.len(), expected.len());
            for (actual, expected) in components.iter().zip(&expected) {
                assert_eq!(actual.as_bytes(), *expected);
            }
            let mut keytab = Keytab::new();
            keytab
                .add_entry_from_password(
                    rskrb5::keytab::Principal::new(
                        &user.realm,
                        user.name_type,
                        user.components.clone(),
                    ),
                    b"owned-password",
                    SystemTime::UNIX_EPOCH + Duration::from_secs(1000),
                    1,
                    18,
                )
                .unwrap();
            let restored = Keytab::parse(&keytab.to_bytes().unwrap()).unwrap();
            assert_eq!(
                restored.entries()[0].principal,
                keytab.entries()[0].principal
            );
            let mut salt = b"RUST.TEST".to_vec();
            for part in expected {
                salt.extend_from_slice(part);
            }
            let expected_key = rskrb5::crypto::KerberosEtype::from_etype_id(18)
                .unwrap()
                .string_to_key(b"owned-password", &salt, "00001000")
                .unwrap();
            assert_eq!(restored.entries()[0].key.value, expected_key);
        }
    }
    #[test]
    fn native_password_reply_keys_match_go_for_all_supported_enctypes_and_raw_bytes() {
        let fixture: serde_json::Value = serde_json::from_str(include_str!(
            "../../../../../../tests/fixtures/original-kerberos-password-keys.json"
        ))
        .unwrap();
        for case in fixture["cases"].as_array().unwrap() {
            let password = STANDARD
                .decode(case["password_b64"].as_str().unwrap())
                .unwrap();
            let salt = STANDARD.decode(case["salt_b64"].as_str().unwrap()).unwrap();
            let info = client::PreauthKeyInfo {
                etype: case["etype"].as_i64().unwrap() as i32,
                salt: None,
                s2kparams: None,
            };
            assert_eq!(
                rskrb5::crypto::KerberosEtype::from_etype_id(info.etype)
                    .unwrap()
                    .default_s2kparams(),
                case["params"].as_str().unwrap()
            );
            // An empty component leaves the explicitly supplied realm as salt.
            let user = principal(b"", &salt).unwrap();
            let result = client::derive_password_reply_key(&user, &password, &info);
            assert_eq!(
                result.is_ok(),
                case["accepted"].as_bool().unwrap(),
                "{}",
                case
            );
            if let Ok(key) = result {
                let hex = case["key_hex"].as_str().unwrap();
                let expected: Vec<u8> = (0..hex.len())
                    .step_by(2)
                    .map(|i| u8::from_str_radix(&hex[i..i + 2], 16).unwrap())
                    .collect();
                assert_eq!(key.etype, info.etype);
                assert_eq!(key.value, expected, "{}", case);
            }
        }
    }
    fn oracle() -> serde_json::Value {
        serde_json::from_str(include_str!(
            "../../../../../../tests/fixtures/original-kerberos-protocol.json"
        ))
        .unwrap()
    }
    #[test]
    fn original_go_principal_der_bytes_match_for_unicode_controls_and_literal_names() {
        let fixture = oracle();
        for case in fixture["principal_cases"].as_array().unwrap() {
            let bytes = STANDARD.decode(case["name_b64"].as_str().unwrap()).unwrap();
            let result = (|| -> Result<Vec<u8>> {
                let user = principal(&bytes, b"RUST.TEST")?;
                let request = client::build_as_req(
                    user,
                    Principal::tgt_service("RUST.TEST"),
                    AsReqOptions::new(SystemTime::UNIX_EPOCH + Duration::from_secs(1000), 17),
                )?;
                Ok(rskrb5::messages::encode_der(
                    "PrincipalName",
                    request.message.0.req_body.cname.as_ref().unwrap(),
                )?)
            })();
            assert_eq!(result.is_ok(), case["accepted"].as_bool().unwrap());
            if let Ok(bytes) = result {
                assert_eq!(STANDARD.encode(bytes), case["der_b64"].as_str().unwrap());
            }
        }
    }
    #[test]
    fn outer_tgs_client_realm_does_not_replace_the_authenticated_credential_identity() {
        let fixture = oracle();
        let now =
            SystemTime::UNIX_EPOCH + Duration::from_secs(fixture["time_unix"].as_u64().unwrap());
        let key = EncryptionKey {
            etype: 18,
            value: STANDARD
                .decode(fixture["session_key_b64"].as_str().unwrap())
                .unwrap(),
        };
        let tgt = AsRepSession {
            client: principal(b"user", b"RUST.TEST").unwrap(),
            service: Principal::tgt_service("RUST.TEST"),
            session_key: key.clone(),
            ticket: STANDARD
                .decode(fixture["tgt_b64"].as_str().unwrap())
                .unwrap(),
            ticket_flags: [0; 4],
            auth_time: now,
            start_time: now,
            end_time: now + Duration::from_secs(3600),
            renew_till: None,
            key_expiration: None,
        };
        let request = client::build_tgs_req(
            &tgt,
            principal(b"kafka/alias", b"RUST.TEST").unwrap(),
            TgsReqOptions::new(now, 17),
        )
        .unwrap();
        let mut reply = rskrb5::kdc_rep::decode_tgs_rep(
            &STANDARD
                .decode(fixture["tgs_cases"][0]["reply_b64"].as_str().unwrap())
                .unwrap(),
        )
        .unwrap();
        reply.0.crealm = b"UNAUTHENTICATED.TEST".as_slice().try_into().unwrap();
        let wire = rskrb5::kdc_rep::encode_tgs_rep(&reply).unwrap();
        let verified = client::process_tgs_rep_with_referral(&request, &wire, &key).unwrap();
        assert_eq!(verified.client.realm, "RUST.TEST");
        assert_eq!(verified.client.components, ["user"]);
    }
    #[test]
    fn native_tgs_canonicalization_keeps_realm_client_nonce_and_cipher_integrity_checks() {
        let fixture = oracle();
        let now =
            SystemTime::UNIX_EPOCH + Duration::from_secs(fixture["time_unix"].as_u64().unwrap());
        let key = EncryptionKey {
            etype: 18,
            value: STANDARD
                .decode(fixture["session_key_b64"].as_str().unwrap())
                .unwrap(),
        };
        let tgt = AsRepSession {
            client: principal(b"user", b"RUST.TEST").unwrap(),
            service: Principal::tgt_service("RUST.TEST"),
            session_key: key.clone(),
            ticket: STANDARD
                .decode(fixture["tgt_b64"].as_str().unwrap())
                .unwrap(),
            ticket_flags: [0; 4],
            auth_time: now,
            start_time: now,
            end_time: now + Duration::from_secs(3600),
            renew_till: None,
            key_expiration: None,
        };
        let request = client::build_tgs_req(
            &tgt,
            principal(b"kafka/alias", b"RUST.TEST").unwrap(),
            TgsReqOptions::new(now, 17),
        )
        .unwrap();
        for case in fixture["tgs_cases"].as_array().unwrap() {
            let wire = STANDARD
                .decode(case["reply_b64"].as_str().unwrap())
                .unwrap();
            let result = client::process_tgs_rep_with_referral(&request, &wire, &key);
            assert_eq!(
                result.is_ok(),
                case["accepted"].as_bool().unwrap(),
                "{}",
                case["name"]
            );
            if let Ok(ticket) = result {
                assert_eq!(ticket.client.components, ["user"]);
                assert_eq!(ticket.service.realm, "RUST.TEST");
                assert_eq!(ticket.session_key.etype, 18);
                assert_eq!(ticket.session_key.value.len(), 32);
            }
        }
    }
}
