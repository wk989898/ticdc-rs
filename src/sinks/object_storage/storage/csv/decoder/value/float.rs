//! CSV floating-point syntax and bit patterns used by TiCDC.

use regex::Regex;
use std::{borrow::Cow, sync::LazyLock};

type Result<T> = std::result::Result<T, &'static str>;
const SYNTAX: &str = "invalid CSV floating point syntax";
const RANGE: &str = "CSV floating point value out of range";

static DECIMAL: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(
        r"(?x)\A [+-]?
        (?: [0-9](?:_?[0-9])* (?:\.(?:[0-9](?:_?[0-9])*)?)? | \.[0-9](?:_?[0-9])* )
        (?: [eE] [+-]? [0-9](?:_?[0-9])* )? \z",
    )
    .unwrap()
});

static HEX: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(
        r"(?x)\A [+-]? 0[xX]
        (?: _?[0-9a-fA-F](?:_?[0-9a-fA-F])* (?:\.(?:[0-9a-fA-F](?:_?[0-9a-fA-F])*)?)?
          | \.[0-9a-fA-F](?:_?[0-9a-fA-F])* )
        [pP] [+-]? [0-9](?:_?[0-9])* \z",
    )
    .unwrap()
});

pub(super) fn bits(original: &str, single: bool) -> Result<u64> {
    if original.eq_ignore_ascii_case("nan") {
        return Ok(if single {
            0x7fc0_0000
        } else {
            0x7ff8_0000_0000_0001
        });
    }
    let unsigned = original.strip_prefix(['+', '-']).unwrap_or(original);
    if unsigned.eq_ignore_ascii_case("inf") || unsigned.eq_ignore_ascii_case("infinity") {
        return Ok(match (single, original.starts_with('-')) {
            (true, false) => u64::from(f32::INFINITY.to_bits()),
            (true, true) => u64::from(f32::NEG_INFINITY.to_bits()),
            (false, false) => f64::INFINITY.to_bits(),
            (false, true) => f64::NEG_INFINITY.to_bits(),
        });
    }

    let hexadecimal = unsigned
        .get(..2)
        .is_some_and(|prefix| prefix.eq_ignore_ascii_case("0x"));
    let grammar = if hexadecimal { &HEX } else { &DECIMAL };
    if !grammar.is_match(original) {
        return Err(SYNTAX);
    }

    let text = if original.contains('_') {
        Cow::Owned(original.replace('_', ""))
    } else {
        Cow::Borrowed(original)
    };
    let mut consumed = text.len();
    let (bits, is_infinite) = if single {
        let value = if hexadecimal {
            xj_atone::strtof_u_e(text.as_ref(), &mut consumed).0
        } else {
            text.parse::<f32>().map_err(|_| SYNTAX)?
        };
        (u64::from(value.to_bits()), value.is_infinite())
    } else {
        let value = if hexadecimal {
            xj_atone::strtod_u_e(text.as_ref(), &mut consumed).0
        } else {
            text.parse::<f64>().map_err(|_| SYNTAX)?
        };
        (value.to_bits(), value.is_infinite())
    };

    if consumed != text.len() {
        return Err(SYNTAX);
    }
    if is_infinite {
        return Err(RANGE);
    }
    Ok(bits)
}
