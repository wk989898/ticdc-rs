//! Go URL.String, URL.Redacted and query masking over the byte-preserving parser.
use super::{decode, Mode, Uri};
use std::collections::BTreeMap;

fn should_escape(byte: u8, mode: Mode) -> bool {
    if byte.is_ascii_alphanumeric() || b"-_.~".contains(&byte) {
        return false;
    }
    if matches!(mode, Mode::Host | Mode::Zone) && b"!$&'()*+,;=:[]<>\"".contains(&byte) {
        return false;
    }
    if b"$&+,/:;=?@".contains(&byte) {
        return match mode {
            Mode::Path => byte == b'?',
            Mode::User => b"@/?:".contains(&byte),
            Mode::Fragment => false,
            _ => true,
        };
    }
    !(mode == Mode::Fragment && b"!()*".contains(&byte))
}

fn escape(bytes: &[u8], mode: Mode) -> String {
    const HEX: &[u8; 16] = b"0123456789ABCDEF";
    let mut output = String::new();
    for &byte in bytes {
        if !should_escape(byte, mode) {
            output.push(char::from(byte));
        } else if byte == b' ' && mode == Mode::Query {
            output.push('+');
        } else {
            output.push('%');
            output.push(char::from(HEX[(byte >> 4) as usize]));
            output.push(char::from(HEX[(byte & 15) as usize]));
        }
    }
    output
}

fn escaped_component(raw: &str, decoded: &[u8], mode: Mode) -> String {
    let valid = !raw.is_empty()
        && raw
            .bytes()
            .all(|byte| b"!$&'()*+,;=:@[]%".contains(&byte) || !should_escape(byte, mode))
        && decode(raw, mode).is_ok_and(|value| value == decoded);
    if valid {
        raw.to_owned()
    } else if mode == Mode::Path && decoded == b"*" {
        "*".into()
    } else {
        escape(decoded, mode)
    }
}

fn format_uri(uri: &Uri, redact: bool) -> String {
    let mut output = String::new();
    if !uri.scheme.is_empty() {
        output.push_str(&uri.scheme);
        output.push(':');
    }
    if !uri.opaque.is_empty() {
        output.push_str(&uri.opaque);
    } else {
        if (!uri.scheme.is_empty() || !uri.host.is_empty() || uri.user.is_some())
            && !(uri.omit_host && uri.host.is_empty() && uri.user.is_none())
        {
            if !uri.host.is_empty() || !uri.path.is_empty() || uri.user.is_some() {
                output.push_str("//");
            }
            if let Some(user) = &uri.user {
                output.push_str(&escape(&user.username, Mode::User));
                if let Some(password) = &user.password {
                    output.push(':');
                    output.push_str(&escape(
                        if redact { b"xxxxx" } else { password },
                        Mode::User,
                    ));
                }
                output.push('@');
            }
            output.push_str(&escape(&uri.host, Mode::Host));
        }
        let path = escaped_component(&uri.raw_path, &uri.path, Mode::Path);
        if !path.is_empty() && !path.starts_with('/') && !uri.host.is_empty() {
            output.push('/');
        }
        if output.is_empty() && path.split('/').next().unwrap_or_default().contains(':') {
            output.push_str("./");
        }
        output.push_str(&path);
    }
    if uri.force_query || !uri.raw_query.is_empty() {
        output.push('?');
        output.push_str(&uri.raw_query);
    }
    if !uri.fragment.is_empty() {
        output.push('#');
        output.push_str(&escaped_component(
            &uri.raw_fragment,
            &uri.fragment,
            Mode::Fragment,
        ));
    }
    output
}

impl Uri {
    #[cfg(test)]
    pub(crate) fn string(&self) -> String {
        format_uri(self, false)
    }

    pub(crate) fn redacted(&self) -> String {
        format_uri(self, true)
    }
}

fn encode_query(query: &BTreeMap<Vec<u8>, Vec<Vec<u8>>>) -> String {
    let mut pairs = Vec::new();
    for (key, values) in query {
        let key = escape(key, Mode::Query);
        for value in values {
            pairs.push(format!("{key}={}", escape(value, Mode::Query)));
        }
    }
    pairs.join("&")
}

pub(crate) fn mask_sink(raw: &str) -> super::Result<String> {
    let mut uri = Uri::parse(raw)?;
    if uri.query.contains_key(b"sasl-password".as_slice()) {
        uri.query
            .insert(b"sasl-password".to_vec(), vec![b"xxxxx".to_vec()]);
        uri.raw_query = encode_query(&uri.query);
    }
    Ok(uri.redacted())
}

/// Preserve the pinned URI normalization for non-sensitive query options.
/// Public responses additionally hide credentials accepted by newer sinks.
pub(crate) fn mask_public_sink(raw: &str) -> super::Result<String> {
    let mut uri = Uri::parse(raw)?;
    let mut changed = false;
    for (key, values) in &mut uri.query {
        if [
            b"password".as_slice(),
            b"access-key",
            b"secret-access-key",
            b"session-token",
            b"sasl-oauth-client-secret",
            b"sasl-gssapi-password",
            b"authentication-token",
            b"basic-password",
            b"token",
        ]
        .iter()
        .any(|s| key.eq_ignore_ascii_case(s))
        {
            *values = vec![b"xxxxx".to_vec()];
            changed = true;
        }
    }
    if changed {
        uri.raw_query = encode_query(&uri.query);
        mask_sink(&format_uri(&uri, false))
    } else {
        mask_sink(raw)
    }
}

fn sensitive_key(key: &[u8]) -> bool {
    // Go simple lowercase maps only these two non-ASCII code points into
    // ASCII. Other non-ASCII characters separate the ASCII secret tokens.
    let lower = String::from_utf8_lossy(key)
        .chars()
        .map(|character| match character {
            'İ' => b'i',
            'K' => b'k',
            character if character.is_ascii() => character.to_ascii_lowercase() as u8,
            _ => 0,
        })
        .collect::<Vec<_>>();
    [
        "password",
        "passwd",
        "pwd",
        "access",
        "token",
        "secret",
        "key",
        "signature",
        "credential",
        "private",
        "client",
    ]
    .iter()
    .any(|token| {
        lower
            .windows(token.len())
            .any(|part| part == token.as_bytes())
    })
}

pub(crate) fn mask_sensitive(raw: &str) -> String {
    let Ok(mut uri) = Uri::parse(raw) else {
        return String::new();
    };
    for (key, values) in &mut uri.query {
        if sensitive_key(key) {
            *values = vec![b"xxxxx".to_vec()];
        }
    }
    uri.raw_query = encode_query(&uri.query);
    uri.redacted()
}

pub(crate) fn mask_sensitive_for_error(raw: &str) -> String {
    let masked = mask_sensitive(raw);
    if masked.is_empty() && !raw.is_empty() {
        "<invalid uri>".into()
    } else {
        masked
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::Value;

    fn cases() -> Value {
        serde_json::from_str(include_str!(
            "../../../tests/fixtures/full-uri-masking-native.json"
        ))
        .unwrap()
    }

    #[test]
    fn pinned_go_uri_strings_and_masks_cover_complete_1849_case_corpus() {
        let input = cases();
        assert_eq!(
            input["lower_ascii_mappings"],
            serde_json::json!([{"from":"İ","to":"i"},{"from":"K","to":"k"}])
        );
        let corpus = input["corpus"].as_array().unwrap();
        assert_eq!(corpus.len(), 1849);
        let mut counts = [0; 2];
        for case in corpus {
            let raw = case["uri"].as_str().unwrap();
            let valid = case["valid"].as_bool().unwrap();
            let parsed = Uri::parse(raw);
            assert_eq!(parsed.is_ok(), valid, "{}", case["name"]);
            counts[usize::from(valid)] += 1;
            if let Ok(uri) = parsed {
                assert_eq!(uri.string(), case["string"], "{}", case["name"]);
                assert_eq!(uri.redacted(), case["redacted"], "{}", case["name"]);
            }
            let sink = mask_sink(raw);
            assert_eq!(sink.is_ok(), valid, "{}", case["name"]);
            if let Ok(masked) = sink {
                assert_eq!(masked, case["sink"], "{}", case["name"]);
            }
            assert_eq!(mask_sensitive(raw), case["sensitive"], "{}", case["name"]);
            assert_eq!(
                mask_sensitive_for_error(raw),
                case["for_error"],
                "{}",
                case["name"]
            );
        }
        assert!(counts.into_iter().all(|count| count > 0));
    }

    #[test]
    fn pinned_go_mask_sensitive_data_in_uri_exact_original_cases() {
        let input = cases();
        let cases = input["original_sensitive"].as_array().unwrap();
        assert_eq!(cases.len(), 17);
        for case in cases {
            assert_eq!(
                mask_sensitive(case["uri"].as_str().unwrap()),
                case["masked"]
            );
        }
    }

    #[test]
    fn pinned_go_mask_sensitive_data_for_error_exact_original_cases() {
        let input = cases();
        let cases = input["original_for_error"].as_array().unwrap();
        assert_eq!(cases.len(), 4);
        for case in cases {
            assert_eq!(
                mask_sensitive_for_error(case["uri"].as_str().unwrap()),
                case["masked"]
            );
        }
    }
}
