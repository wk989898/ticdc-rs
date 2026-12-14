//! Lossless internal representation for Go Kerberos strings that are not UTF-8.
//!
//! The Kafka boundary uses `Principal::new_bytes`. Ordinary UTF-8 is unchanged;
//! invalid bytes and literal marker prefixes are escaped injectively. This
//! representation never changes the wire bytes or the persisted sink options.
use std::borrow::Cow;

const PREFIX: &str = "\0ticdc-krb5-bytes:v1:";

pub(crate) fn from_bytes(bytes: &[u8]) -> String {
    if let Ok(value) = std::str::from_utf8(bytes) {
        if !value.starts_with(PREFIX) {
            return value.to_owned();
        }
    }
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut encoded = String::with_capacity(PREFIX.len() + bytes.len() * 2);
    encoded.push_str(PREFIX);
    for &byte in bytes {
        encoded.push(HEX[(byte >> 4) as usize] as char);
        encoded.push(HEX[(byte & 15) as usize] as char);
    }
    encoded
}

pub(crate) fn bytes(value: &str) -> Cow<'_, [u8]> {
    if let Some(hex) = value.strip_prefix(PREFIX) {
        if hex.len() % 2 == 0 && hex.bytes().all(|b| b.is_ascii_hexdigit()) {
            let decoded = hex
                .as_bytes()
                .chunks_exact(2)
                .map(|pair| {
                    let digit = |b: u8| {
                        if b <= b'9' {
                            b - b'0'
                        } else {
                            b.to_ascii_lowercase() - b'a' + 10
                        }
                    };
                    digit(pair[0]) * 16 + digit(pair[1])
                })
                .collect();
            return Cow::Owned(decoded);
        }
    }
    Cow::Borrowed(value.as_bytes())
}
