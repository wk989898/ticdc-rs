//! Go time.ParseDuration values and diagnostics, including raw query bytes.
//! Algorithm follows the Go time package. See NOTICE.
use std::fmt;

#[derive(Debug)]
pub(crate) struct Error(String);
impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}
impl std::error::Error for Error {}

fn quote(bytes: &[u8]) -> String {
    // time.quote differs from strconv.Quote: every non-ASCII or low control
    // byte is escaped as hex, including each byte of a valid Unicode rune.
    let mut out = String::from("\"");
    for &byte in bytes {
        if byte < b' ' || byte >= 0x80 {
            use fmt::Write;
            write!(out, "\\x{byte:02x}").unwrap();
        } else {
            if matches!(byte, b'"' | b'\\') {
                out.push('\\');
            }
            out.push(char::from(byte));
        }
    }
    out.push('"');
    out
}

pub(crate) fn parse(original: &[u8]) -> Result<i64, Error> {
    let invalid = || Error(format!("time: invalid duration {}", quote(original)));
    let (negative, mut text) = match original.first() {
        Some(b'-') => (true, &original[1..]),
        Some(b'+') => (false, &original[1..]),
        _ => (false, original),
    };
    if text == b"0" {
        return Ok(0);
    }
    if text.is_empty() {
        return Err(invalid());
    }
    let limit = 1u64 << 63;
    let mut total = 0u64;
    while !text.is_empty() {
        let before = text.len();
        let mut whole = 0u64;
        while let Some(digit) = text.first().filter(|c| c.is_ascii_digit()) {
            whole = whole
                .checked_mul(10)
                .and_then(|v| v.checked_add((*digit - b'0').into()))
                .filter(|v| *v <= limit)
                .ok_or_else(&invalid)?;
            text = &text[1..];
        }
        let pre = before != text.len();
        let mut fraction = 0u64;
        let mut scale = 1.0f64;
        let mut post = false;
        if text.first() == Some(&b'.') {
            text = &text[1..];
            let mut overflow = false;
            while let Some(digit) = text.first().filter(|c| c.is_ascii_digit()) {
                post = true;
                if !overflow {
                    if fraction > i64::MAX as u64 / 10 {
                        overflow = true;
                    } else {
                        let next = fraction * 10 + u64::from(*digit - b'0');
                        if next > limit {
                            overflow = true;
                        } else {
                            fraction = next;
                            scale *= 10.0;
                        }
                    }
                }
                text = &text[1..];
            }
        }
        if !pre && !post {
            return Err(invalid());
        }
        let end = text
            .iter()
            .position(|c| c.is_ascii_digit() || *c == b'.')
            .unwrap_or(text.len());
        if end == 0 {
            return Err(Error(format!(
                "time: missing unit in duration {}",
                quote(original)
            )));
        }
        let unit = match &text[..end] {
            b"ns" => 1,
            b"us" | b"\xc2\xb5s" | b"\xce\xbcs" => 1_000,
            b"ms" => 1_000_000,
            b"s" => 1_000_000_000,
            b"m" => 60_000_000_000,
            b"h" => 3_600_000_000_000,
            unknown => {
                return Err(Error(format!(
                    "time: unknown unit {} in duration {}",
                    quote(unknown),
                    quote(original)
                )))
            }
        };
        text = &text[end..];
        let value = whole
            .checked_mul(unit)
            .filter(|v| *v <= limit)
            .ok_or_else(&invalid)?
            .checked_add((fraction as f64 * (unit as f64 / scale)) as u64)
            .filter(|v| *v <= limit)
            .ok_or_else(&invalid)?;
        total = total.wrapping_add(value);
        if total > limit {
            return Err(invalid());
        }
    }
    if negative {
        Ok((total as i64).wrapping_neg())
    } else {
        i64::try_from(total).map_err(|_| invalid())
    }
}
