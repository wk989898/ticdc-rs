//! Quote text and byte strings for configuration diagnostics.
use std::fmt::Write;

mod printable;
use printable::PRINTABLE_RANGES;

fn push_rune(output: &mut String, value: char) {
    match value {
        '"' => output.push_str("\\\""),
        '\\' => output.push_str("\\\\"),
        '\u{07}' => output.push_str("\\a"),
        '\u{08}' => output.push_str("\\b"),
        '\u{0c}' => output.push_str("\\f"),
        '\n' => output.push_str("\\n"),
        '\r' => output.push_str("\\r"),
        '\t' => output.push_str("\\t"),
        '\u{0b}' => output.push_str("\\v"),
        ' '..='~' => output.push(value),
        _ => {
            let scalar = value as u32;
            let index = PRINTABLE_RANGES.partition_point(|&(_, end)| end < scalar);
            if PRINTABLE_RANGES
                .get(index)
                .is_some_and(|&(start, _)| start <= scalar)
            {
                output.push(value);
            } else if scalar < 0x20 || scalar == 0x7f {
                write!(output, "\\x{scalar:02x}").unwrap();
            } else if scalar < 0x10000 {
                write!(output, "\\u{scalar:04x}").unwrap();
            } else {
                write!(output, "\\U{scalar:08x}").unwrap();
            }
        }
    }
}

pub(crate) fn quote_bytes(mut bytes: &[u8]) -> String {
    let mut output = String::with_capacity(bytes.len() + 2);
    output.push('"');
    while !bytes.is_empty() {
        match std::str::from_utf8(bytes) {
            Ok(text) => {
                for value in text.chars() {
                    push_rune(&mut output, value);
                }
                break;
            }
            Err(error) => {
                let valid = error.valid_up_to();
                for value in std::str::from_utf8(&bytes[..valid]).unwrap().chars() {
                    push_rune(&mut output, value);
                }
                // TiCDC consumes one byte for an invalid UTF-8 rune, including
                // each byte of a truncated sequence.
                write!(output, "\\x{:02x}", bytes[valid]).unwrap();
                bytes = &bytes[valid + 1..];
            }
        }
    }
    output.push('"');
    output
}

pub(crate) fn quote(value: &str) -> String {
    quote_bytes(value.as_bytes())
}
