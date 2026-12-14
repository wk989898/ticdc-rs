//! Text fallback for native TiCDC sessions when server-side prepare is denied.
use crate::error::Error;
use crate::protocol::text::{ColumnFlags, ColumnType};
use crate::MySqlArguments;

fn take<'a>(data: &mut &'a [u8], n: usize) -> Result<&'a [u8], Error> {
    if data.len() < n {
        return Err(Error::Protocol("truncated MySQL argument".into()));
    }
    let (head, tail) = data.split_at(n);
    *data = tail;
    Ok(head)
}
fn uint(data: &mut &[u8], n: usize) -> Result<u64, Error> {
    let mut bytes = [0; 8];
    bytes[..n].copy_from_slice(take(data, n)?);
    Ok(u64::from_le_bytes(bytes))
}
fn lenenc<'a>(data: &mut &'a [u8]) -> Result<&'a [u8], Error> {
    let first = uint(data, 1)?;
    let n = match first {
        0..=250 => first,
        252 => uint(data, 2)?,
        253 => uint(data, 3)?,
        254 => uint(data, 8)?,
        _ => return Err(Error::Protocol("invalid MySQL argument length".into())),
    };
    take(
        data,
        usize::try_from(n).map_err(|_| Error::Protocol("MySQL argument length overflow".into()))?,
    )
}
fn hex(data: &[u8], text: bool) -> String {
    let mut value = String::from("X'");
    const DIGITS: &[u8] = b"0123456789abcdef";
    for &b in data {
        value.push(DIGITS[(b >> 4) as usize] as char);
        value.push(DIGITS[(b & 15) as usize] as char);
    }
    value.push('\'');
    if text {
        format!("CONVERT({value} USING utf8mb4)")
    } else {
        value
    }
}

impl MySqlArguments {
    pub(crate) fn interpolate(&self, sql: &str, no_backslash: bool) -> Result<String, Error> {
        let mut data = self.values.as_slice();
        let mut values = Vec::with_capacity(self.types.len());
        for (index, ty) in self.types.iter().enumerate() {
            if self.null_bitmap[index / 8] & (1 << (index % 8)) != 0 {
                values.push("NULL".into());
                continue;
            }
            let value = match ty.r#type {
                ColumnType::Null => "NULL".into(),
                ColumnType::Tiny
                | ColumnType::Short
                | ColumnType::Long
                | ColumnType::Int24
                | ColumnType::LongLong
                | ColumnType::Year => {
                    let width = match ty.r#type {
                        ColumnType::Tiny => 1,
                        ColumnType::Short | ColumnType::Year => 2,
                        ColumnType::Long | ColumnType::Int24 => 4,
                        _ => 8,
                    };
                    let bits = uint(&mut data, width)?;
                    if ty.flags.contains(ColumnFlags::UNSIGNED) {
                        bits.to_string()
                    } else {
                        let shift = (8 - width) * 8;
                        (((bits << shift) as i64) >> shift).to_string()
                    }
                }
                ColumnType::Float | ColumnType::Double => {
                    let n = if ty.r#type == ColumnType::Float {
                        f32::from_bits(uint(&mut data, 4)? as u32) as f64
                    } else {
                        f64::from_bits(uint(&mut data, 8)?)
                    };
                    if !n.is_finite() {
                        return Err(Error::Protocol("non-finite MySQL argument".into()));
                    }
                    format!("{n:e}")
                }
                ColumnType::Decimal | ColumnType::NewDecimal => {
                    let bytes = lenenc(&mut data)?;
                    if bytes.is_empty()
                        || !bytes
                            .iter()
                            .all(|b| b.is_ascii_digit() || b"+-.eE".contains(b))
                    {
                        return Err(Error::Protocol("invalid MySQL decimal argument".into()));
                    }
                    String::from_utf8(bytes.to_vec()).map_err(|e| Error::Protocol(e.to_string()))?
                }
                ColumnType::Date | ColumnType::Timestamp | ColumnType::Datetime => {
                    let n = uint(&mut data, 1)? as usize;
                    let bytes = take(&mut data, n)?;
                    if n == 0 {
                        if ty.r#type == ColumnType::Date {
                            "'0000-00-00'".into()
                        } else {
                            "'0000-00-00 00:00:00'".into()
                        }
                    } else {
                        if ![4, 7, 11].contains(&n) {
                            return Err(Error::Protocol("invalid MySQL temporal argument".into()));
                        }
                        let date = format!(
                            "{:04}-{:02}-{:02}",
                            u16::from_le_bytes(bytes[..2].try_into().unwrap()),
                            bytes[2],
                            bytes[3]
                        );
                        if n == 4 {
                            format!("'{date}'")
                        } else {
                            let fraction = if n == 11 {
                                format!(
                                    ".{:06}",
                                    u32::from_le_bytes(bytes[7..11].try_into().unwrap())
                                )
                            } else {
                                String::new()
                            };
                            format!(
                                "'{date} {:02}:{:02}:{:02}{fraction}'",
                                bytes[4], bytes[5], bytes[6]
                            )
                        }
                    }
                }
                ColumnType::Time => {
                    let n = uint(&mut data, 1)? as usize;
                    let bytes = take(&mut data, n)?;
                    if n == 0 {
                        "'00:00:00'".into()
                    } else {
                        if ![8, 12].contains(&n) {
                            return Err(Error::Protocol("invalid MySQL TIME argument".into()));
                        }
                        let hours = u64::from(u32::from_le_bytes(bytes[1..5].try_into().unwrap()))
                            * 24
                            + u64::from(bytes[5]);
                        let fraction = if n == 12 {
                            format!(
                                ".{:06}",
                                u32::from_le_bytes(bytes[8..12].try_into().unwrap())
                            )
                        } else {
                            String::new()
                        };
                        format!(
                            "'{}{hours:02}:{:02}:{:02}{fraction}'",
                            if bytes[0] == 0 { "" } else { "-" },
                            bytes[6],
                            bytes[7]
                        )
                    }
                }
                _ => hex(lenenc(&mut data)?, !ty.flags.contains(ColumnFlags::BINARY)),
            };
            values.push(value);
        }
        if !data.is_empty() {
            return Err(Error::Protocol("unused MySQL argument bytes".into()));
        }
        let mut output = Vec::with_capacity(sql.len());
        let input = sql.as_bytes();
        let mut i = 0;
        let mut index = 0;
        let mut quote = None;
        while i < input.len() {
            let b = input[i];
            if let Some(q) = quote {
                output.push(b);
                i += 1;
                if b == b'\\' && q != b'`' && !no_backslash && i < input.len() {
                    output.push(input[i]);
                    i += 1;
                } else if b == q {
                    if input.get(i) == Some(&q) {
                        output.push(q);
                        i += 1;
                    } else {
                        quote = None;
                    }
                }
            } else if matches!(b, b'\'' | b'"' | b'`') {
                quote = Some(b);
                output.push(b);
                i += 1;
            } else if b == b'#'
                || b == b'-'
                    && input.get(i + 1) == Some(&b'-')
                    && input.get(i + 2).is_some_and(|b| *b <= b' ')
            {
                while i < input.len() && input[i] != b'\n' {
                    output.push(input[i]);
                    i += 1;
                }
            } else if b == b'/' && input.get(i + 1) == Some(&b'*') {
                output.extend_from_slice(&input[i..i + 2]);
                i += 2;
                while i < input.len() {
                    let end = input[i] == b'*' && input.get(i + 1) == Some(&b'/');
                    output.push(input[i]);
                    i += 1;
                    if end {
                        output.push(b'/');
                        i += 1;
                        break;
                    }
                }
            } else if b == b'?' {
                let value = values
                    .get(index)
                    .ok_or_else(|| Error::Protocol("too few MySQL arguments".into()))?;
                output.extend_from_slice(value.as_bytes());
                index += 1;
                i += 1;
            } else {
                output.push(b);
                i += 1;
            }
        }
        if index != values.len() {
            return Err(Error::Protocol("too many MySQL arguments".into()));
        }
        String::from_utf8(output).map_err(|e| Error::Protocol(e.to_string()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn interpolate_preserves_protocol_types_and_ignores_quoted_questions() {
        let mut args = MySqlArguments::default();
        args.add(i64::MIN).unwrap();
        args.add(u64::MAX).unwrap();
        args.add(-0.0f64).unwrap();
        args.add(vec![0, 39, 92, 255]).unwrap();
        args.add("?'\\\0").unwrap();
        args.add(Option::<String>::None).unwrap();
        let sql = "SELECT '?', `?`, ?, ?, ?, ?, ?, ? /* ? */ -- ?\n";
        let value = args.interpolate(sql, false).unwrap();
        assert_eq!(value, "SELECT '?', `?`, -9223372036854775808, 18446744073709551615, -0e0, X'00275cff', CONVERT(X'3f275c00' USING utf8mb4), NULL /* ? */ -- ?\n");
        assert!(args.interpolate("SELECT ?", false).is_err());
    }
}
