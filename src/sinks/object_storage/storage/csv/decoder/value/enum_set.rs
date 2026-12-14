// Preserve TiDB's first ENUM match and schema-ordered SET key consumption.
use super::{collation::Collation, integer};
use std::collections::HashSet;

pub(super) fn parse(
    elems: &[&[u8]],
    raw: &[u8],
    name: &str,
    set: bool,
) -> Result<u64, &'static str> {
    if set && elems.len() > 64 {
        return Err("too many CSV SET elements");
    }
    if set && raw.is_empty() {
        return Ok(0);
    }
    let collation = Collation::new(name);
    if !set {
        for (i, elem) in elems.iter().enumerate() {
            if collation.equal(elem, raw)? {
                return Ok(i as u64 + 1);
            }
        }
        let n = integer::unsigned(raw, true)?;
        return if n > 0 && n <= elems.len() as u64 {
            Ok(n)
        } else {
            Err("invalid CSV ENUM value")
        };
    }
    let mut marked = raw
        .split(|&b| b == b',')
        .map(|part| collation.key(part))
        .collect::<Result<HashSet<_>, _>>()?;
    let mut value = 0u64;
    for (i, elem) in elems.iter().enumerate() {
        if marked.remove(&collation.key(elem)?) {
            value |= 1u64 << i;
        }
    }
    if marked.is_empty() {
        return Ok(value);
    }
    let n = integer::unsigned(raw, true)?;
    if elems.len() == 64 || n >> elems.len() == 0 {
        Ok(n)
    } else {
        Err("invalid CSV SET value")
    }
}
