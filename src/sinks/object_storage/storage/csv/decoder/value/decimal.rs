//! MyDecimal.FromString semantics used by TiCDC's CSV consumer.
//!
//! TiDB stores nine groups of nine digits. Integer and fraction groups occupy
//! separate words, including leading and trailing zeroes in the original input.
//! The native CSV helper rejects any truncation or overflow from this parser.

type Result<T> = std::result::Result<T, &'static str>;
const INVALID: &str = "invalid CSV DECIMAL";
const CAPACITY: &str = "CSV DECIMAL exceeds native decimal capacity";

fn words(digits: usize) -> usize {
    digits.div_ceil(9)
}

pub(super) fn parse(original: &str) -> Result<String> {
    // The native leading-space scan accepts only space/tab. Its trailing-space
    // and exponent scans use Source strings.TrimSpace.
    let original = original.trim_start_matches([' ', '\t']);
    let negative = original.starts_with('-');
    let text = original.strip_prefix(['+', '-']).unwrap_or(original);
    let bytes = text.as_bytes();
    let integer_len = bytes.iter().take_while(|b| b.is_ascii_digit()).count();
    let fraction_start = integer_len + usize::from(bytes.get(integer_len) == Some(&b'.'));
    let fraction_len = if fraction_start != integer_len {
        bytes[fraction_start..]
            .iter()
            .take_while(|b| b.is_ascii_digit())
            .count()
    } else {
        0
    };
    if integer_len + fraction_len == 0 {
        return Err(INVALID);
    }
    // Check before copying any digits. Large inputs use constant parser state
    // and cannot allocate an exponent-sized coefficient.
    if words(integer_len) + words(fraction_len) > 9 {
        return Err(CAPACITY);
    }
    let remainder = &text[fraction_start + fraction_len..];
    let exponent = if let Some(rest) = remainder.strip_prefix(['e', 'E']) {
        let value = rest.trim().parse::<i64>().map_err(|_| INVALID)?;
        // MyDecimal checks this range even for a zero coefficient.
        if !(-1_073_741_824..=1_073_741_823).contains(&value) {
            return Err(CAPACITY);
        }
        value
    } else {
        if !remainder.trim().is_empty() {
            return Err(INVALID);
        }
        0
    };
    let integer = &text[..integer_len];
    let fraction = &text[fraction_start..fraction_start + fraction_len];
    let mut digits = String::with_capacity(integer_len + fraction_len);
    digits.push_str(integer);
    digits.push_str(fraction);
    let first = digits.bytes().position(|b| b != b'0');
    if exponent == 0 {
        // Shift(0) is a no-op: preserve the complete original fraction, even
        // with an explicit e0. MyDecimal still removes the sign of zero.
        let whole = integer.trim_start_matches('0');
        return Ok(format!(
            "{}{}{}",
            if negative && first.is_some() { "-" } else { "" },
            if whole.is_empty() { "0" } else { whole },
            if fraction.is_empty() {
                String::new()
            } else {
                format!(".{fraction}")
            }
        ));
    }
    let Some(first) = first else {
        // Any nonzero shift resets a zero MyDecimal, including its scale.
        return Ok("0".into());
    };
    let end = digits.bytes().rposition(|b| b != b'0').unwrap() + 1;
    let point = integer_len as i64 + exponent;
    let whole_len = (point - first as i64).max(0) as usize;
    let fraction_len = (end as i64 - point).max(0) as usize;
    if words(whole_len) + words(fraction_len) > 9 {
        return Err(CAPACITY);
    }
    let mut result = String::with_capacity(whole_len + fraction_len + 3);
    if negative {
        result.push('-');
    }
    if point <= first as i64 {
        result.push_str("0.");
        result.extend(std::iter::repeat_n('0', (first as i64 - point) as usize));
        result.push_str(&digits[first..end]);
    } else if point >= end as i64 {
        result.push_str(&digits[first..end]);
        result.extend(std::iter::repeat_n('0', (point - end as i64) as usize));
    } else {
        result.push_str(&digits[first..point as usize]);
        result.push('.');
        result.push_str(&digits[point as usize..end]);
    }
    Ok(result)
}
