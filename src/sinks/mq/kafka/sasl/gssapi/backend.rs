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
#[path = "backend/tests.rs"]
mod tests;
