// Copyright 2015 PingCAP, Inc.
// Licensed under the Apache License, Version 2.0. See LICENSE.
// Adapted from TiDB time, CoreTime and precision handling at dc0024f088cb.

//! Native CSV temporal conversion in DefaultStmtNoWarningContext (UTC).
type Result<T> = std::result::Result<T, &'static str>;
const INVALID: &str = "invalid CSV temporal value";
mod duration;

#[derive(Clone, Copy)]
struct Zone<'a> {
    index: usize,
    sign: bool,
    negative: bool,
    colon: bool,
    hour: &'a [u8],
    minute: &'a [u8],
}
fn punctuation(b: u8) -> bool {
    matches!(b, 0x21..=0x2f | 0x3a..=0x40 | 0x5b..=0x60 | 0x7b..=0x7e)
}
fn timezone(raw: &[u8]) -> Option<Zone<'_>> {
    let (mut z, mut sign, mut colon) = (-1isize, -1isize, -1isize);
    for i in (0..raw.len()).rev() {
        if raw[i] == b'Z' {
            z = i as isize;
            break;
        }
        if sign < 0 && matches!(raw[i], b'+' | b'-') {
            sign = i as isize;
        }
        if colon < 0 && raw[i] == b':' {
            colon = i as isize;
        }
    }
    let len = raw.len() as isize;
    let key = if len - z == 1 { 100 } else { 0 }
        + if matches!(len - sign, 3 | 5 | 6) {
            (len - sign) * 10
        } else {
            0
        }
        + if len - colon == 3 { 3 } else { 0 };
    let (h, m) = match key {
        100 => (0, 0),
        30 => (2, 0),
        50 => (4, 2),
        63 => (5, 2),
        _ => return None,
    };
    let index = if z >= 0 { z } else { sign };
    if index < 0 {
        return None;
    }
    let hour = if h == 0 {
        &raw[0..0]
    } else {
        raw.get(raw.len().checked_sub(h)?..raw.len().checked_sub(h)? + 2)?
    };
    let minute = if m == 0 {
        &raw[0..0]
    } else {
        raw.get(raw.len().checked_sub(m)?..raw.len().checked_sub(m)? + 2)?
    };
    if !hour.iter().chain(minute).all(u8::is_ascii_digit) {
        return None;
    }
    Some(Zone {
        index: index as usize,
        sign: sign >= 0,
        negative: sign >= 0 && raw[sign as usize] == b'-',
        colon: len - colon == 3,
        hour,
        minute,
    })
}
fn fraction_index(raw: &[u8]) -> Option<usize> {
    let end = timezone(raw).map_or(raw.len(), |zone| zone.index);
    (0..end)
        .rev()
        .find(|&i| !matches!(raw[i], b'+' | b'-') && punctuation(raw[i]))
        .filter(|&i| raw[i] == b'.')
}
fn separator(b: u8, parts: usize) -> bool {
    punctuation(b)
        || parts == 2 && matches!(b, b'T' | b' ' | 9..=13)
        || parts > 4 && !b.is_ascii_digit()
}
fn date_parts(format: &[u8]) -> Result<Vec<&[u8]>> {
    let text = std::str::from_utf8(format).map_err(|_| INVALID)?.trim();
    let format = text.as_bytes();
    if !format.first().is_some_and(u8::is_ascii_digit) {
        return Err(INVALID);
    }
    let (mut start, mut i) = (0, 1);
    let mut parts = Vec::with_capacity(7);
    while i < format.len().saturating_sub(1) {
        if separator(format[i], parts.len()) {
            let previous = parts.len();
            parts.push(&format[start..i]);
            start = i + 1;
            while i + 1 < format.len() && separator(format[i + 1], previous) {
                i += 1;
                start += 1;
            }
            // Further fields only generate ignored warnings in this context.
            // At this point every later non-digit is a separator as well.
            if parts.len() == 7 {
                return Ok(parts);
            }
        } else if !format[i].is_ascii_digit() {
            return Err(INVALID);
        }
        i += 1;
    }
    parts.push(&format[start..]);
    Ok(parts)
}
fn integer(raw: &[u8]) -> Result<i64> {
    std::str::from_utf8(raw)
        .map_err(|_| INVALID)?
        .parse()
        .map_err(|_| INVALID)
}
fn year(y: i64) -> i64 {
    match y {
        0..=69 => y + 2000,
        70..=99 => y + 1900,
        _ => y,
    }
}
fn scan_widths(raw: &[u8], widths: &[usize], output: &mut [i64]) -> bool {
    let mut cursor = 0;
    for (&width, slot) in widths.iter().zip(output) {
        let limit = (cursor + width).min(raw.len());
        let start = cursor;
        while cursor < limit && raw[cursor].is_ascii_digit() {
            cursor += 1;
        }
        if start == cursor {
            return false;
        }
        let Ok(value) = integer(&raw[start..cursor]) else {
            return false;
        };
        *slot = value;
    }
    true
}
fn fraction(raw: &[u8], fsp: usize) -> Result<(i64, bool)> {
    if raw.is_empty() {
        return Ok((0, false));
    }
    let used = raw.len().min(fsp + 1);
    let digits = &raw[..used];
    if !digits.iter().all(u8::is_ascii_digit) {
        return Err(INVALID);
    }
    let mut value = integer(digits)?;
    if raw.len() > fsp {
        value = (value + 5) / 10;
        if value >= 10i64.pow(fsp as u32) {
            return Ok((0, true));
        }
        Ok((value * 10i64.pow((6 - fsp) as u32), false))
    } else {
        Ok((value * 10i64.pow((6 - raw.len()) as u32), false))
    }
}
fn leap(y: i64) -> bool {
    y % 4 == 0 && (y % 100 != 0 || y % 400 == 0)
}
fn month_days(y: i64, m: i64) -> i64 {
    match m {
        2 => {
            if leap(y) {
                29
            } else {
                28
            }
        }
        4 | 6 | 9 | 11 => 30,
        _ => 31,
    }
}
fn calendar(t: &[i64; 7]) -> bool {
    t[0] >= 0
        && (1..=12).contains(&t[1])
        && (1..=month_days(t[0], t[1])).contains(&t[2])
        && (0..24).contains(&t[3])
        && (0..60).contains(&t[4])
        && (0..60).contains(&t[5])
        && (0..1_000_000).contains(&t[6])
}
fn shifted(t: &mut [i64; 7], offset: i64) -> Result<()> {
    if !calendar(t) {
        return Err(INVALID);
    }
    let mut seconds = t[3] * 3600 + t[4] * 60 + t[5] + offset;
    while seconds < 0 {
        seconds += 86400;
        t[2] -= 1;
        if t[2] == 0 {
            t[1] -= 1;
            if t[1] == 0 {
                t[0] -= 1;
                t[1] = 12;
            }
            t[2] = month_days(t[0], t[1]);
        }
    }
    while seconds >= 86400 {
        seconds -= 86400;
        t[2] += 1;
        if t[2] > month_days(t[0], t[1]) {
            t[2] = 1;
            t[1] += 1;
            if t[1] == 13 {
                t[0] += 1;
                t[1] = 1;
            }
        }
    }
    // The timestamp converter packs the year into the native 14-bit CoreTime field.
    t[0] &= 16383;
    t[3] = seconds / 3600;
    t[4] = seconds / 60 % 60;
    t[5] = seconds % 60;
    Ok(())
}
fn checked(t: &[i64; 7], tp: u8) -> Result<()> {
    if tp == 7 {
        if t.iter().all(|x| *x == 0) {
            return Ok(());
        }
        if !calendar(t) || *t < [1970, 1, 1, 0, 0, 1, 0] || *t > [2038, 1, 19, 3, 14, 7, 999999] {
            return Err(INVALID);
        }
    } else {
        let zero_date = t[..3] == [0, 0, 0];
        if !zero_date && !calendar(t)
            || t[0] > 9999
            || !(0..24).contains(&t[3])
            || !(0..60).contains(&t[4])
            || !(0..60).contains(&t[5])
        {
            return Err(INVALID);
        }
    }
    Ok(())
}
fn datetime_fsp(original: &str, tp: u8, fsp: usize) -> Result<[i64; 7]> {
    let mut raw = original.as_bytes();
    let mut zone = timezone(raw).filter(|z| z.index > 0);
    if let Some(z) = zone {
        let mut index = z.index;
        while index > 0 && punctuation(raw[index - 1]) {
            index -= 1;
        }
        raw = &raw[..index];
    }
    let mut frac: &[u8] = &[];
    let mut truncated = false;
    if let Some(mut index) = fraction_index(raw).filter(|i| *i > 0) {
        let mut end = index + 1;
        while end < raw.len() && raw[end].is_ascii_digit() {
            end += 1;
        }
        truncated = end != raw.len();
        frac = &raw[index + 1..end];
        while index > 0 && punctuation(raw[index - 1]) {
            index -= 1;
        }
        raw = &raw[..index];
    }
    let mut parts = date_parts(raw)?;
    let no_absorb = |parts: &[&[u8]]| parts.len() > 5 || parts.len() == 1 && parts[0].len() > 4;
    if !frac.is_empty() && !no_absorb(&parts) {
        parts.push(frac);
        frac = &[];
    }
    if let Some(z) = zone {
        if z.sign && !no_absorb(&parts) && (z.minute.is_empty() || z.colon) {
            if !z.hour.is_empty() {
                parts.push(z.hour);
            }
            if !z.minute.is_empty() {
                parts.push(z.minute);
            }
            zone = None;
        }
    }
    let mut t = [0i64; 7];
    let mut hms = false;
    match parts.len() {
        1 => {
            let raw = parts[0];
            let widths: &[usize] = match raw.len() {
                14 => {
                    hms = true;
                    &[4, 2, 2, 2, 2, 2]
                }
                12 => {
                    hms = true;
                    &[2, 2, 2, 2, 2, 2]
                }
                11 => {
                    hms = true;
                    &[2, 2, 2, 2, 2, 1]
                }
                10 => &[2, 2, 2, 2, 2],
                9 => &[2, 2, 2, 2, 1],
                8 => &[4, 2, 2],
                7 => &[2, 2, 2, 1],
                5 | 6 => &[2, 2, 2],
                _ => return Err(INVALID),
            };
            let mut scanned = scan_widths(raw, widths, &mut t[..6]);
            if !matches!(raw.len(), 8 | 14) {
                t[0] = year(t[0]);
            }
            if matches!(raw.len(), 5 | 6 | 8) {
                let widths: &[usize] = match frac.len() {
                    0 => &[],
                    1 | 2 => &[2],
                    3 | 4 => &[2, 2],
                    _ => &[2, 2, 2],
                };
                scan_widths(frac, widths, &mut t[3..6]);
                scanned = true; // Native scan warnings are ignored by this context.
            }
            if matches!(raw.len(), 9 | 10) {
                scan_widths(frac, &[2], &mut t[5..6]);
                scanned = true;
            }
            if !scanned && !truncated {
                return Err(INVALID);
            }
        }
        0 | 2 => return Err(INVALID),
        count => {
            hms = count >= 6;
            for (slot, part) in t[..6].iter_mut().zip(&parts) {
                *slot = integer(part)?;
            }
        }
    }
    if parts[0].len() <= 2 && !(t[..6] == [0, 0, 0, 0, 0, 0] && frac.is_empty()) {
        t[0] = year(t[0]);
    }
    let overflow;
    (t[6], overflow) = if hms {
        fraction(frac, fsp)?
    } else {
        (0, false)
    };
    if t.iter()
        .zip([16384, 16, 32, 32, 64, 64, 1048576])
        .any(|(&v, bound)| v < 0 || v >= bound)
    {
        return Err(INVALID);
    }
    if overflow {
        shifted(&mut t, 1)?;
    }
    if let Some(z) = zone {
        if !hms {
            return Err(INVALID);
        }
        let hour = if z.hour.is_empty() {
            0
        } else {
            integer(z.hour)?
        };
        let minute = if z.minute.is_empty() {
            0
        } else {
            integer(z.minute)?
        };
        if hour > 14
            || minute > 59
            || hour == 14 && minute != 0
            || z.negative && hour == 0 && minute == 0
        {
            return Err(INVALID);
        }
        let offset = (hour * 3600 + minute * 60) * if z.negative { 1 } else { -1 };
        shifted(&mut t, offset)?;
    }
    checked(&t, tp)?;
    Ok(t)
}

pub(super) fn source_fsp(text: &str) -> u8 {
    fraction_index(text.as_bytes()).map_or(0, |index| (text.len() - index - 1).min(6) as u8)
}

pub(super) fn datetime(text: &str, tp: u8) -> Result<[u32; 7]> {
    Ok(datetime_fsp(text, tp, 6)?.map(|v| v as u32))
}
pub(super) fn duration(text: &str) -> Result<i64> {
    duration::parse(text)
}

fn precision(value: i64) -> Result<usize> {
    match value {
        -1 => Ok(0),
        0.. => Ok(value.min(6) as usize),
        _ => Err(INVALID),
    }
}

pub(super) fn datetime_with_precision(text: &str, tp: u8, fsp: i64) -> Result<[u32; 7]> {
    Ok(datetime_fsp(text, tp, precision(fsp)?)?.map(|v| v as u32))
}

pub(super) fn duration_with_precision(text: &str, fsp: i64) -> Result<i64> {
    duration::parse_with_precision(text, precision(fsp)?)
}
