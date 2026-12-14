//! Text handling shared by consumers of Go encoding/json.
use std::borrow::Cow;
#[path = "tape.rs"]
pub(crate) mod tape;

pub(crate) fn folded(name: &str) -> impl Iterator<Item = char> + '_ {
    name.chars().map(|c| match c {
        'ſ' => 's',
        'K' => 'k',
        c => c.to_ascii_lowercase(),
    })
}

pub(crate) fn repair_json(raw: &[u8]) -> Cow<'_, [u8]> {
    // Go's JSON decoder replaces each invalid UTF-8 byte, including truncated
    // multi-byte sequences, with U+FFFD. Preserve valid bytes without allocating.
    let utf8 = match std::str::from_utf8(raw) {
        Ok(_) => Cow::Borrowed(raw),
        Err(_) => {
            let mut fixed = Vec::with_capacity(raw.len());
            let mut tail = raw;
            while !tail.is_empty() {
                match std::str::from_utf8(tail) {
                    Ok(_) => {
                        fixed.extend_from_slice(tail);
                        break;
                    }
                    Err(error) => {
                        let valid = error.valid_up_to();
                        fixed.extend_from_slice(&tail[..valid]);
                        fixed.extend_from_slice("\u{fffd}".as_bytes());
                        tail = &tail[valid + 1..];
                    }
                }
            }
            Cow::Owned(fixed)
        }
    };
    let bytes = utf8.as_ref();
    let hex = |start: usize| -> Option<u16> {
        if bytes.get(start..start + 2)? != b"\\u" {
            return None;
        }
        let digits = std::str::from_utf8(bytes.get(start + 2..start + 6)?).ok()?;
        u16::from_str_radix(digits, 16).ok()
    };
    let mut quoted = false;
    let mut offset = 0;
    let mut copied = 0;
    let mut fixed = Vec::new();
    while offset < bytes.len() {
        match bytes[offset] {
            b'"' => {
                quoted = !quoted;
                offset += 1;
            }
            b'\\' if quoted => {
                if let Some(surrogate) = hex(offset).filter(|v| (0xd800..=0xdfff).contains(v)) {
                    if surrogate <= 0xdbff
                        && hex(offset + 6).is_some_and(|v| (0xdc00..=0xdfff).contains(&v))
                    {
                        offset += 12; // Keep a well-formed surrogate pair.
                    } else {
                        fixed.extend_from_slice(&bytes[copied..offset]);
                        fixed.extend_from_slice(b"\\ufffd");
                        offset += 6;
                        copied = offset;
                    }
                } else {
                    offset += 2;
                } // Skip escaped quotes and backslashes.
            }
            _ => offset += 1,
        }
    }
    if copied == 0 {
        utf8
    } else {
        fixed.extend_from_slice(&bytes[copied..]);
        Cow::Owned(fixed)
    }
}
