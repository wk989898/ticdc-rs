//! Go net/url.Parse and URL.Query semantics needed by native preflight. Decoded
//! components stay as bytes: percent-encoded invalid UTF-8 must not be replaced
//! before configuration or topic validation. No network connection is made.
#[path = "masking.rs"]
mod masking;
pub(crate) use masking::{mask_public_sink, mask_sensitive_for_error};
use std::{collections::BTreeMap, fmt, net::Ipv6Addr};

#[derive(Default, Debug)]
pub(crate) struct Uri {
    pub scheme: String,
    pub opaque: String,
    pub host: Vec<u8>,
    pub path: Vec<u8>,
    #[cfg_attr(not(test), allow(dead_code))] // Parsed and checked by the URI contract oracle.
    pub fragment: Vec<u8>,
    raw_path: String,
    raw_fragment: String,
    pub raw_query: String,
    pub force_query: bool,
    pub omit_host: bool,
    pub user: Option<User>,
    pub query: BTreeMap<Vec<u8>, Vec<Vec<u8>>>,
}
#[derive(Debug)]
#[cfg_attr(not(test), allow(dead_code))] // Userinfo is validated, not used for preflight connections.
pub(crate) struct User {
    pub username: Vec<u8>,
    pub password: Option<Vec<u8>>,
}
#[derive(Debug)]
pub(crate) enum Error {
    Message(String),
    InvalidEscape(Vec<u8>),
}
impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Message(message) => message.fmt(f),
            Self::InvalidEscape(_) => f.write_str("invalid URL escape"),
        }
    }
}
impl std::error::Error for Error {}
type Result<T> = std::result::Result<T, Error>;

#[derive(Clone, Copy, PartialEq)]
enum Mode {
    Path,
    Host,
    Zone,
    User,
    Query,
    Fragment,
}

fn host_char(byte: u8) -> bool {
    byte.is_ascii_alphanumeric() || b"!$&'()*+,;=:[]<>\"-_.~".contains(&byte)
}
fn hex(byte: u8) -> Option<u8> {
    match byte {
        b'0'..=b'9' => Some(byte - b'0'),
        b'a'..=b'f' => Some(byte - b'a' + 10),
        b'A'..=b'F' => Some(byte - b'A' + 10),
        _ => None,
    }
}
fn decode(text: &str, mode: Mode) -> Result<Vec<u8>> {
    let bytes = text.as_bytes();
    let mut output = Vec::with_capacity(bytes.len());
    let mut cursor = 0;
    while cursor < bytes.len() {
        let byte = bytes[cursor];
        match byte {
            b'%' => {
                let invalid_escape = || {
                    Error::InvalidEscape(bytes[cursor..bytes.len().min(cursor + 3)].to_vec())
                };
                let escaped = bytes
                    .get(cursor..cursor + 3)
                    .ok_or_else(invalid_escape)?;
                let value = hex(escaped[1])
                    .zip(hex(escaped[2]))
                    .map(|(h, l)| h * 16 + l)
                    .ok_or_else(invalid_escape)?;
                if mode == Mode::Host && value < 128 && escaped != b"%25" {
                    return Err(Error::Message("invalid percent escape in host".into()));
                }
                if mode == Mode::Zone && escaped != b"%25" && value != b' ' && !host_char(value) {
                    return Err(Error::Message("invalid percent escape in IPv6 zone".into()));
                }
                output.push(value);
                cursor += 3;
            }
            b'+' if mode == Mode::Query => {
                output.push(b' ');
                cursor += 1;
            }
            _ => {
                if matches!(mode, Mode::Host | Mode::Zone) && byte < 128 && !host_char(byte) {
                    return Err(Error::Message("invalid character in host name".into()));
                }
                output.push(byte);
                cursor += 1;
            }
        }
    }
    Ok(output)
}

fn optional_port(port: &str) -> bool {
    port.is_empty()
        || port
            .strip_prefix(':')
            .is_some_and(|p| p.bytes().all(|b| b.is_ascii_digit()))
}

fn parse_host(host: &str) -> Result<Vec<u8>> {
    match host.rfind('[') {
        Some(0) => {
            let close = host
                .rfind(']')
                .ok_or_else(|| Error::Message("missing ']' in host".into()))?;
            let port = &host[close + 1..];
            if !optional_port(port) {
                return Err(Error::Message("invalid port after host".into()));
            }
            let name = &host[1..close];
            let decoded = match name.find("%25") {
                Some(zone) => {
                    let mut decoded = decode(&name[..zone], Mode::Host)?;
                    decoded.extend(decode(&name[zone..], Mode::Zone)?);
                    decoded
                }
                None => decode(name, Mode::Host)?,
            };
            let address = match decoded.iter().position(|b| *b == b'%') {
                Some(zone) if zone + 1 < decoded.len() => &decoded[..zone],
                Some(_) => return Err(Error::Message("empty IPv6 zone".into())),
                None => &decoded,
            };
            std::str::from_utf8(address)
                .ok()
                .and_then(|s| s.parse::<Ipv6Addr>().ok())
                .ok_or_else(|| Error::Message("invalid IP-literal".into()))?;
            let mut output = vec![b'['];
            output.extend(decoded);
            output.push(b']');
            output.extend(decode(port, Mode::Host)?);
            Ok(output)
        }
        Some(_) => Err(Error::Message("invalid IP-literal".into())),
        None => {
            if host.rfind(':').is_some_and(|p| !optional_port(&host[p..])) {
                return Err(Error::Message("invalid port after host".into()));
            }
            decode(host, Mode::Host)
        }
    }
}

fn authority(text: &str) -> Result<(Option<User>, Vec<u8>)> {
    let Some((user, host)) = text.rsplit_once('@') else {
        return Ok((None, parse_host(text)?));
    };
    // Go validates the host before userinfo; keep this order for callers' errors.
    let host = parse_host(host)?;
    if !user
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || b"-._:~!$&'()*+,;=%@".contains(&b))
    {
        return Err(Error::Message("invalid userinfo".into()));
    }
    let (name, password) = match user.split_once(':') {
        Some((name, password)) => (name, Some(decode(password, Mode::User)?)),
        None => (user, None),
    };
    Ok((
        Some(User {
            username: decode(name, Mode::User)?,
            password,
        }),
        host,
    ))
}

fn query(raw: &str) -> BTreeMap<Vec<u8>, Vec<Vec<u8>>> {
    let mut values = BTreeMap::<Vec<u8>, Vec<Vec<u8>>>::new();
    // Pinned Go 1.25.12 default. URL.Query intentionally ignores ParseQuery's
    // error and retains the valid pairs unless the parameter count is exceeded.
    if raw.bytes().filter(|b| *b == b'&').count() + 1 > 10_000 {
        return values;
    }
    for pair in raw.split('&').filter(|p| !p.is_empty() && !p.contains(';')) {
        let (key, value) = pair.split_once('=').unwrap_or((pair, ""));
        if let (Ok(key), Ok(value)) = (decode(key, Mode::Query), decode(value, Mode::Query)) {
            values.entry(key).or_default().push(value);
        }
    }
    values
}

impl Uri {
    pub(crate) fn parse(raw: &str) -> Result<Self> {
        let (base, fragment) = raw.split_once('#').unwrap_or((raw, ""));
        if base.bytes().any(|b| b < 32 || b == 127) {
            return Err(Error::Message("invalid control character in URL".into()));
        }
        let mut uri = Self {
            fragment: decode(fragment, Mode::Fragment)?,
            raw_fragment: fragment.into(),
            ..Self::default()
        };
        if base == "*" {
            uri.path = b"*".to_vec();
            return Ok(uri);
        }
        let mut rest = base;
        for (position, byte) in base.bytes().enumerate() {
            match byte {
                b'a'..=b'z' | b'A'..=b'Z' => {}
                b'0'..=b'9' | b'+' | b'-' | b'.' if position > 0 => {}
                b':' => {
                    if position == 0 {
                        return Err(Error::Message("missing protocol scheme".into()));
                    }
                    uri.scheme = base[..position].to_ascii_lowercase();
                    rest = &base[position + 1..];
                    break;
                }
                _ => break,
            }
        }
        if rest.ends_with('?') && rest.bytes().filter(|b| *b == b'?').count() == 1 {
            uri.force_query = true;
            rest = &rest[..rest.len() - 1];
        } else if let Some((path, raw_query)) = rest.split_once('?') {
            rest = path;
            uri.raw_query = raw_query.into();
        }
        uri.query = query(&uri.raw_query);
        if !rest.starts_with('/') {
            if !uri.scheme.is_empty() {
                uri.opaque = rest.into();
                return Ok(uri);
            }
            if rest.split('/').next().unwrap_or_default().contains(':') {
                return Err(Error::Message("first path segment cannot contain colon".into()));
            }
        }
        if rest.starts_with("//") && (!uri.scheme.is_empty() || !rest.starts_with("///")) {
            let (auth, path) = rest[2..]
                .split_once('/')
                .map(|(a, _)| (a, &rest[2 + a.len()..]))
                .unwrap_or((&rest[2..], ""));
            (uri.user, uri.host) = authority(auth)?;
            rest = path;
        } else if !uri.scheme.is_empty() && rest.starts_with('/') {
            uri.omit_host = true;
        }
        uri.raw_path = rest.into();
        uri.path = decode(rest, Mode::Path)?;
        Ok(uri)
    }

    pub(crate) fn get(&self, name: &str) -> &[u8] {
        self.query
            .get(name.as_bytes())
            .and_then(|values| values.first())
            .map(Vec::as_slice)
            .unwrap_or_default()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use base64::{engine::general_purpose::STANDARD, Engine};
    use serde_json::{json, Value};

    #[test]
    fn native_go_uri_parse_and_query_outcomes() {
        let cases: Value =
            serde_json::from_str(include_str!("../../../tests/fixtures/go-uri-native.json"))
                .unwrap();
        assert_eq!(cases.as_array().unwrap().len(), 1820);
        let mut failures = Vec::new();
        for case in cases.as_array().unwrap() {
            let result = Uri::parse(case["uri"].as_str().unwrap());
            if result.is_ok() != (case["stage"] == "valid") {
                failures.push(format!(
                    "{}: expected {}, got {:?}",
                    case["name"], case["stage"], result
                ));
                continue;
            }
            let Ok(uri) = result else {
                continue;
            };
            let pairs:Vec<_> = uri.query.iter().map(|(key,values)| json!({"key":STANDARD.encode(key),"values":values.iter().map(|v| STANDARD.encode(v)).collect::<Vec<_>>()})).collect();
            let user = uri.user.as_ref().map(|u| json!({"username":STANDARD.encode(&u.username),"password":STANDARD.encode(u.password.as_deref().unwrap_or_default()),"password_set":u.password.is_some()}));
            let actual = json!({"scheme":uri.scheme,"opaque":uri.opaque,"host":STANDARD.encode(&uri.host),"path":STANDARD.encode(&uri.path),"fragment":STANDARD.encode(&uri.fragment),"raw_query":uri.raw_query,"force_query":uri.force_query,"omit_host":uri.omit_host,"user":user,"query":pairs});
            if actual != case["parsed"] {
                failures.push(format!(
                    "{}: parsed URI mismatch\nactual={}\nnative={}",
                    case["name"], actual, case["parsed"]
                ));
            }
        }
        assert!(
            failures.is_empty(),
            "{} URI mismatches:\n{}",
            failures.len(),
            failures
                .iter()
                .take(10)
                .cloned()
                .collect::<Vec<_>>()
                .join("\n")
        );
        println!(
            "matched {} native Go URI parsing outcomes",
            cases.as_array().unwrap().len()
        );
    }
}
