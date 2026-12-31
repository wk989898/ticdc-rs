//! Serialization shared by the JSON wire protocols.
use crate::codec::{Table, WireCell};
use anyhow::Result;
use serde::Serialize;
use std::borrow::Cow;

// Go JSON escaping used by TiCDC. Escaping during serialization avoids
// copying the entire message once for every special character.
struct JsonFormatter;
impl serde_json::ser::Formatter for JsonFormatter {
    fn write_string_fragment<W: std::io::Write + ?Sized>(
        &mut self,
        writer: &mut W,
        fragment: &str,
    ) -> std::io::Result<()> {
        let bytes = fragment.as_bytes();
        // Skip UTF-8 decoding on long fragments without HTML escapes or the
        // leading byte of U+2028/U+2029. Short keys use the scalar loop below.
        if bytes.len() >= 32
            && !bytes.contains(&b'&')
            && !bytes.contains(&b'<')
            && !bytes.contains(&b'>')
            && !bytes.contains(&0xe2)
        {
            return writer.write_all(bytes);
        }
        let mut start = 0;
        for (index, c) in fragment.char_indices() {
            let escaped = match c {
                '&' => b"\\u0026",
                '<' => b"\\u003c",
                '>' => b"\\u003e",
                '\u{2028}' => b"\\u2028",
                '\u{2029}' => b"\\u2029",
                _ => continue,
            };
            writer.write_all(&bytes[start..index])?;
            writer.write_all(escaped)?;
            start = index + c.len_utf8();
        }
        writer.write_all(&bytes[start..])
    }
}

pub(crate) fn bytes(value: &impl Serialize) -> Result<Vec<u8>> {
    bytes_with_capacity(value, 512)
}

pub(crate) fn bytes_with_capacity(value: &impl Serialize, capacity: usize) -> Result<Vec<u8>> {
    let mut out = super::buffer::take(capacity);
    value.serialize(&mut serde_json::Serializer::with_formatter(
        &mut out,
        JsonFormatter,
    ))?;
    Ok(out)
}

/// Canal and Simple use JSON strings even for integral datums. Keep the
/// number on the stack until the serializer writes its decimal digits.
pub(crate) enum Text<'a> {
    Null,
    Integer(i128),
    String(Cow<'a, str>),
}
impl PartialEq for Text<'_> {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Null, Self::Null) => true,
            (Self::Integer(a), Self::Integer(b)) => a == b,
            (Self::String(a), Self::String(b)) => a == b,
            (Self::Integer(n), Self::String(s)) | (Self::String(s), Self::Integer(n)) => {
                n.to_string() == s.as_ref()
            }
            _ => false,
        }
    }
}

impl Serialize for Text<'_> {
    fn serialize<S: serde::Serializer>(
        &self,
        serializer: S,
    ) -> std::result::Result<S::Ok, S::Error> {
        match self {
            Self::Null => serializer.serialize_none(),
            Self::Integer(n) => serializer.collect_str(n),
            Self::String(s) => serializer.serialize_str(s),
        }
    }
}

pub(crate) fn plain_text(value: &impl WireCell) -> Option<Text<'_>> {
    if let Some(s) = value.text() {
        Some(Text::String(Cow::Borrowed(s)))
    } else if let Some(n) = value.signed() {
        Some(Text::Integer(n.into()))
    } else {
        value.unsigned().map(|n| Text::Integer(n.into()))
    }
}

/// Match the order and last-write behavior of the original BTreeMap.
pub(crate) fn offsets(table: &Table, selector: Option<&crate::filter::ColumnFilter>) -> Vec<usize> {
    table
        .columns
        .iter()
        .enumerate()
        .filter(|(_, c)| !c.virtual_generated() && selector.is_none_or(|s| s.matches(&c.name)))
        .map(|(i, c)| (c.name.as_str(), i))
        .collect::<crate::compat::collections::BTreeMap<_, _>>()
        .into_values()
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn long_fragments_preserve_go_escaping_at_byte_boundaries() -> Result<()> {
        for len in [0, 30, 31, 32, 33, 128] {
            let prefix = "x".repeat(len);
            for (input, expected) in [
                ("文字", "文字"),
                ("€", "€"),
                ("<&>", r"\u003c\u0026\u003e"),
                ("\u{2028}\u{2029}", r"\u2028\u2029"),
            ] {
                let text = format!("{prefix}{input}\\\"{prefix}");
                assert_eq!(
                    String::from_utf8(bytes(&text)?)?,
                    format!(r#""{prefix}{expected}\\\"{prefix}""#)
                );
            }
        }
        Ok(())
    }
}
