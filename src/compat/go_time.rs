//! Time decoding used by the pinned Go API/CLI JSON types. Go's custom time
//! unmarshallers consume the raw JSON token (they do not unescape strings).
use chrono::NaiveDate;

#[derive(Clone, Copy)]
pub(crate) enum Style {
    Standard,
    Wall,
    Milliseconds,
}

pub(crate) fn bind(raw: &str, style: Style) -> Result<String, &'static str> {
    let invalid = "invalid Go JSON timestamp";
    let text = raw
        .strip_prefix('"')
        .and_then(|text| text.strip_suffix('"'))
        .filter(|text| text.is_ascii() && !text.contains('\\'))
        .ok_or(invalid)?;
    let number = |text: &str| -> Result<u32, &'static str> {
        if text.is_empty() || !text.bytes().all(|c| c.is_ascii_digit()) {
            return Err(invalid);
        }
        text.parse().map_err(|_| invalid)
    };
    if text.len() < 19 || &text[4..5] != "-" || &text[7..8] != "-" {
        return Err(invalid);
    }
    let year = number(&text[..4])?;
    let month = number(&text[5..7])?;
    let day = number(&text[8..10])?;
    NaiveDate::from_ymd_opt(year as i32, month, day).ok_or(invalid)?;
    let milliseconds = matches!(style, Style::Milliseconds);
    let mut rest = if milliseconds {
        text[10..]
            .strip_prefix(' ')
            .ok_or(invalid)?
            .trim_start_matches(' ')
    } else {
        text[10..].strip_prefix('T').ok_or(invalid)?
    };
    // Go's fallback layout parser also accepts a single-digit hour.
    let (hour, tail) = rest.split_once(':').ok_or(invalid)?;
    if !(1..=2).contains(&hour.len()) || tail.len() < 5 || &tail[2..3] != ":" {
        return Err(invalid);
    }
    let hour = number(hour)?;
    let minute = number(&tail[..2])?;
    let second = number(&tail[3..5])?;
    if hour > 23 || minute > 59 || second > 59 {
        return Err(invalid);
    }
    rest = &tail[5..];
    let mut nanos = 0u32;
    if rest.starts_with(['.', ',']) {
        rest = &rest[1..];
        let end = rest
            .find(|c: char| !c.is_ascii_digit())
            .unwrap_or(rest.len());
        if end == 0 || (milliseconds && end != 3) {
            return Err(invalid);
        }
        let digits = end.min(9);
        nanos = number(&rest[..digits])? * 10u32.pow(9 - digits as u32);
        rest = &rest[end..];
    } else if milliseconds {
        return Err(invalid);
    }
    let offset = if milliseconds {
        if !rest.is_empty() {
            return Err(invalid);
        }
        0
    } else if rest == "Z" {
        0
    } else {
        if rest.len() != 6 || !rest.starts_with(['+', '-']) || &rest[3..4] != ":" {
            return Err(invalid);
        }
        let hours = number(&rest[1..3])?;
        let minutes = number(&rest[4..6])?;
        if hours > 24 || minutes > 60 {
            return Err(invalid);
        }
        (hours as i32 * 3600 + minutes as i32 * 60) * if rest.starts_with('-') { -1 } else { 1 }
    };
    if matches!(style, Style::Wall | Style::Milliseconds) {
        return Ok(format!(
            "{year:04}-{month:02}-{day:02} {hour:02}:{minute:02}:{second:02}.{:03}",
            nanos / 1_000_000
        ));
    }
    let mut result = format!("{year:04}-{month:02}-{day:02}T{hour:02}:{minute:02}:{second:02}");
    if nanos != 0 {
        result.push('.');
        result.push_str(format!("{nanos:09}").trim_end_matches('0'));
    }
    if offset == 0 {
        result.push('Z');
    } else {
        result.push_str(&format!(
            "{}{:02}:{:02}",
            if offset < 0 { '-' } else { '+' },
            offset.abs() / 3600,
            offset.abs() % 3600 / 60
        ));
    }
    Ok(result)
}

/// time.Time accepts offset 24:00 while decoding, but rejects it when marshaled.
/// Defer this check until after native list filtering/error suppression.
pub(crate) fn check_marshal(time: &str) -> Result<(), &'static str> {
    if !time.ends_with('Z') {
        let hour: u32 = time[time.len() - 5..time.len() - 3]
            .parse()
            .map_err(|_| "invalid Go timestamp offset")?;
        if hour >= 24 {
            return Err("Time.MarshalJSON: timezone hour outside of range [0,23]");
        }
    }
    Ok(())
}
