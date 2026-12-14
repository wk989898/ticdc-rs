// strconv.ParseUint rules used by CSV integers and numeric ENUM/SET fallbacks.
pub(super) fn unsigned(text: &[u8], base_zero: bool) -> Result<u64, &'static str> {
    let prefixed = base_zero && text.first() == Some(&b'0') && text.len() > 1;
    let (radix, digits) = if prefixed {
        match text[1] {
            b'x' | b'X' => (16, &text[2..]),
            b'b' | b'B' => (2, &text[2..]),
            b'o' | b'O' => (8, &text[2..]),
            _ => (8, &text[1..]),
        }
    } else {
        (10, text)
    };
    let digit = |b: u8| {
        match b {
            b'0'..=b'9' => Some((b - b'0') as u64),
            b'a'..=b'f' => Some((b - b'a' + 10) as u64),
            b'A'..=b'F' => Some((b - b'A' + 10) as u64),
            _ => None,
        }
        .filter(|&v| v < radix)
    };
    if digits.is_empty() {
        return Err("invalid unsigned CSV integer");
    }
    let mut value = 0u64;
    for (index, &b) in digits.iter().enumerate() {
        if b == b'_' && base_zero {
            if !(index == 0 && prefixed || index > 0 && digit(digits[index - 1]).is_some())
                || !digits.get(index + 1).is_some_and(|&b| digit(b).is_some())
            {
                return Err("invalid CSV integer separator");
            }
        } else {
            value = value
                .checked_mul(radix)
                .and_then(|v| v.checked_add(digit(b)?))
                .ok_or("invalid or overflowing unsigned CSV integer")?;
        }
    }
    Ok(value)
}
