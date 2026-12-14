// Copyright 2015 PingCAP, Inc.
// Licensed under the Apache License, Version 2.0. See LICENSE.
// Native TiDB ParseDuration grammar and fallback at dc0024f088cb.
use super::*;

fn space(raw: &[u8]) -> &[u8] {
    let count = raw
        .iter()
        .take_while(|&&b| matches!(b, 9..=13 | 32 | 0x85 | 0xa0))
        .count();
    &raw[count..]
}
fn number(raw: &[u8]) -> Result<(i64, &[u8])> {
    let n = raw.iter().take_while(|b| b.is_ascii_digit()).count();
    if n == 0 {
        return Err(INVALID);
    }
    Ok((integer(&raw[..n])?, &raw[n..]))
}
fn delimited(raw: &[u8], require_colon: bool) -> Result<([i64; 3], &[u8])> {
    let (hour, mut rest) = number(raw)?;
    let mut hms = [hour, 0, 0];
    for (i, slot) in hms.iter_mut().enumerate().skip(1) {
        let stripped = space(rest);
        if stripped.first() != Some(&b':') {
            if i == 1 && require_colon {
                return Err(INVALID);
            }
            break;
        }
        let (value, tail) = number(space(&stripped[1..]))?;
        *slot = value;
        rest = tail;
    }
    Ok((hms, rest))
}
fn day(raw: &[u8]) -> Result<([i64; 3], &[u8])> {
    let (days, rest) = number(raw)?;
    let stripped = space(rest);
    if stripped.len() == rest.len() {
        return Err(INVALID);
    }
    let (mut hms, rest) = delimited(stripped, false)?;
    hms[0] = hms[0].wrapping_add(days.wrapping_mul(24));
    Ok((hms, rest))
}
fn compact(raw: &[u8]) -> Result<([i64; 3], &[u8])> {
    let (value, rest) = number(raw)?;
    Ok(([value / 10000, value / 100 % 100, value % 100], rest))
}
fn direct(text: &str, fsp: usize) -> Result<i64> {
    let negative = text.starts_with('-');
    let raw = space(text.strip_prefix('-').unwrap_or(text).as_bytes());
    let (mut hms, rest) = day(raw)
        .or_else(|_| delimited(raw, true))
        .or_else(|_| compact(raw))?;
    let rest = space(rest);
    let (micro, overflow, rest) = if let Some(after_dot) = rest.strip_prefix(b".") {
        let digits = after_dot.iter().take_while(|b| b.is_ascii_digit()).count();
        let (micro, overflow) = fraction(&after_dot[..digits], fsp)?;
        (micro, overflow, &after_dot[digits..])
    } else {
        (0, false, rest)
    };
    if !rest.is_empty() {
        return Err(INVALID);
    }
    if overflow {
        hms[2] += 1;
        if hms[2] == 60 {
            hms[2] = 0;
            hms[1] += 1;
            if hms[1] == 60 {
                hms[1] = 0;
                hms[0] = hms[0].wrapping_add(1);
            }
        }
    }
    if hms[1] >= 60 || hms[2] >= 60 || hms[0] > 838 {
        return Err(INVALID);
    }
    let nanos = hms[0]
        .wrapping_mul(3600)
        .wrapping_add(hms[1] * 60 + hms[2])
        .wrapping_mul(1_000_000_000)
        .wrapping_add(micro * 1000);
    let nanos = if negative {
        nanos.wrapping_neg()
    } else {
        nanos
    };
    if !(-3_020_399_000_000_000..=3_020_399_000_000_000).contains(&nanos) {
        return Err(INVALID);
    }
    Ok(nanos / 1000)
}
fn fallback(raw: &[u8]) -> bool {
    let digits = |r: &[u8]| r.iter().take_while(|b| b.is_ascii_digit()).count();
    let first = digits(raw);
    if first == 0 {
        return false;
    }
    if matches!(first, 12 | 14) {
        return true;
    }
    let mut rest = &raw[first..];
    for _ in 0..2 {
        // Go unicode.IsPunct over one byte, unlike datetime's ASCII symbol set.
        if !rest.first().is_some_and(|b| {
            matches!(
                b,
                b'!' | b'"'
                    | b'#'
                    | b'%'
                    | b'&'
                    | b'\''
                    | b'('
                    | b')'
                    | b'*'
                    | b','
                    | b'-'
                    | b'.'
                    | b'/'
                    | b':'
                    | b';'
                    | b'?'
                    | b'@'
                    | b'['
                    | b'\\'
                    | b']'
                    | b'_'
                    | b'{'
                    | b'}'
            )
        }) {
            return false;
        }
        rest = &rest[1..];
        let n = digits(rest);
        if n == 0 {
            return false;
        }
        rest = &rest[n..];
    }
    matches!(rest.first(), Some(b' ' | b'T'))
}
pub(super) fn parse(text: &str) -> Result<i64> {
    let text = text.trim();
    if let Ok(value) = direct(text, 6) {
        return Ok(value);
    }
    if !fallback(text.as_bytes()) {
        return Err(INVALID);
    }
    let fsp = fraction_index(text.as_bytes()).map_or(0, |index| (text.len() - index - 1).min(6));
    let time = datetime_fsp(text, 12, fsp)?;
    Ok((time[3] * 3600 + time[4] * 60 + time[5]) * 1_000_000 + time[6])
}

pub(super) fn parse_with_precision(text: &str, fsp: usize) -> Result<i64> {
    let text = text.trim();
    if let Ok(value) = direct(text, fsp) {
        return Ok(value);
    }
    if !fallback(text.as_bytes()) {
        return Err(INVALID);
    }
    // Native ParseDuration first parses fallback datetimes at their own input
    // precision, then rounds the resulting duration to the requested precision.
    let micros = parse(text)?;
    let unit = 10i64.pow((6 - fsp) as u32);
    Ok((micros + unit / 2) / unit * unit)
}
