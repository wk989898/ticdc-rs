//! TiDB's binary JSON uses large containers, inline literals and LE scalars.
use crate::ddl::Fatal;
use anyhow::{bail, ensure, Context, Result};
use serde_json::Value;

fn bytes(raw: &[u8], offset: usize, length: usize) -> Result<&[u8]> {
    raw.get(offset..offset.checked_add(length).context("JSON offset overflow")?)
        .context("truncated binary JSON")
}
fn uint(raw: &[u8], offset: usize, length: usize) -> Result<u64> {
    Ok(bytes(raw, offset, length)?
        .iter()
        .rev()
        .fold(0, |n, b| n << 8 | u64::from(*b)))
}
fn string_bytes(raw: &[u8]) -> Result<(&[u8], usize)> {
    let mut length = 0u64;
    for i in 0..10 {
        let byte = bytes(raw, i, 1)?[0];
        ensure!(i < 9 || byte <= 1, "JSON string length overflow");
        length |= u64::from(byte & 127) << (i * 7);
        if byte < 128 {
            let length: usize = length.try_into()?;
            return Ok((bytes(raw, i + 1, length)?, i + 1 + length));
        }
    }
    bail!("invalid JSON string length")
}
fn string(raw: &[u8]) -> Result<(&str, usize)> {
    let (text, size) = string_bytes(raw)?;
    Ok((std::str::from_utf8(text)?, size))
}

fn value(
    tp: u8,
    raw: &[u8],
    depth: usize,
    path: &str,
    patches: &mut Vec<(String, String)>,
    checksum: bool,
) -> Result<(String, usize)> {
    ensure!(depth <= 100, "JSON exceeds 100 levels");
    match tp {
        1 | 3 => {
            let count = uint(raw, 0, 4)? as usize;
            let size = uint(raw, 4, 4)? as usize;
            let raw = bytes(raw, 0, size)?;
            let entry_size = if tp == 1 { 11 } else { 5 };
            ensure!(
                size >= 8 && count <= (size - 8) / entry_size,
                "invalid JSON container header"
            );
            let header = 8 + count * entry_size;
            let values = if tp == 1 { 8 + count * 6 } else { 8 };
            let mut elements = Vec::with_capacity(count);
            for i in 0..count {
                let entry = values + i * 5;
                let kind = raw[entry];
                let offset = uint(raw, entry + 1, 4)? as usize;
                let child = if kind == 4 {
                    bytes(raw, entry + 1, 1)?
                } else {
                    ensure!(offset >= header, "JSON value overlaps header");
                    raw.get(offset..).context("invalid JSON value offset")?
                };
                if tp == 1 {
                    let offset = uint(raw, 8 + i * 6, 4)? as usize;
                    let length = uint(raw, 12 + i * 6, 2)? as usize;
                    ensure!(offset >= header, "JSON key overlaps header");
                    let key = std::str::from_utf8(bytes(raw, offset, length)?)?;
                    let (text, _) = value(
                        kind,
                        child,
                        depth + 1,
                        &format!("{path}.{}", serde_json::to_string(key)?),
                        patches,
                        checksum,
                    )?;
                    elements.push(format!("{}:{text}", serde_json::to_string(key)?));
                } else {
                    let (text, _) = value(
                        kind,
                        child,
                        depth + 1,
                        &format!("{path}[{i}]"),
                        patches,
                        checksum,
                    )?;
                    elements.push(text);
                }
            }
            Ok((
                format!(
                    "{}{}{}",
                    if tp == 1 { "{" } else { "[" },
                    elements.join(","),
                    if tp == 1 { "}" } else { "]" }
                ),
                size,
            ))
        }
        4 => Ok((
            match bytes(raw, 0, 1)?[0] {
                0 => "null",
                1 => "true",
                2 => "false",
                _ => bail!("invalid JSON literal"),
            }
            .into(),
            1,
        )),
        9 => {
            let number = uint(raw, 0, 8)? as i64;
            // MySQL's text parser calls Uint64 above UINT32_MAX, even for
            // signed TiDB JSON integers. Keep the source scalar type too.
            if number > u32::MAX as i64 {
                patches.push((path.into(), format!("CAST({number} AS SIGNED)")));
            }
            Ok((number.to_string(), 8))
        }
        10 => {
            let number = uint(raw, 0, 8)?;
            if number <= i64::MAX as u64 {
                patches.push((path.into(), format!("CAST({number} AS UNSIGNED)")));
            }
            Ok((number.to_string(), 8))
        }
        11 => {
            let number = f64::from_bits(uint(raw, 0, 8)?);
            ensure!(number.is_finite(), "non-finite JSON number");
            patches.push((path.into(), format!("{number:e}")));
            // An exponent retains DOUBLE's type even for integral values.
            Ok((format!("{number:e}"), 8))
        }
        12 => {
            let (text, length) = string(raw)?;
            Ok((serde_json::to_string(text)?, length))
        }
        13 if checksum => {
            use base64::{engine::general_purpose::STANDARD, Engine};
            let code = *raw.first().context("missing opaque JSON type")?;
            let (data, size) = string_bytes(&raw[1..])?;
            Ok((
                serde_json::to_string(&format!("base64:type{code}:{}", STANDARD.encode(data)))?,
                size + 1,
            ))
        }
        // Native TiCDC sends BinaryJSON.String(), which projects these
        // typed TiDB scalars to JSON strings with six fractional digits.
        14..=16 => {
            let value = uint(raw, 0, 8)?;
            let (year, month, day) = (value >> 50, (value >> 46) & 15, (value >> 41) & 31);
            let (hour, minute, second, micro) = (
                (value >> 36) & 31,
                (value >> 30) & 63,
                (value >> 24) & 63,
                (value >> 4) & 0xfffff,
            );
            ensure!(
                year <= 9999
                    && month <= 12
                    && hour <= 23
                    && minute <= 59
                    && second <= 59
                    && micro <= 999999,
                "invalid JSON time"
            );
            let mut text = format!("{year:04}-{month:02}-{day:02}");
            if tp != 14 {
                text += &format!(" {hour:02}:{minute:02}:{second:02}.{micro:06}");
            }
            Ok((serde_json::to_string(&text)?, 8))
        }
        17 => {
            let nanos = uint(raw, 0, 8)? as i64;
            let fsp = uint(raw, 8, 4)?;
            ensure!(
                nanos % 1000 == 0 && nanos.unsigned_abs() <= 3_020_399_999_999_000 && fsp <= 6,
                "invalid JSON duration"
            );
            let value = nanos.unsigned_abs();
            let sec = value / 1_000_000_000;
            let micro = value / 1000 % 1_000_000;
            let text = format!(
                "{}{:02}:{:02}:{:02}.{micro:06}",
                if nanos < 0 { "-" } else { "" },
                sec / 3600,
                sec / 60 % 60,
                sec % 60
            );
            Ok((serde_json::to_string(&text)?, 12))
        }
        _ => Err(Fatal(format!("unsupported TiDB JSON extension/type code {tp}")).into()),
    }
}

fn decode(raw: &[u8]) -> Result<(String, Vec<(String, String)>)> {
    decode_mode(raw, false)
}
fn decode_mode(raw: &[u8], checksum: bool) -> Result<(String, Vec<(String, String)>)> {
    let (&tp, raw) = raw.split_first().context("empty binary JSON")?;
    let mut patches = Vec::new();
    let (text, length) = value(tp, raw, 1, "$", &mut patches, checksum)?;
    ensure!(length == raw.len(), "binary JSON has trailing data");
    Ok((text, patches))
}

pub fn binary_text(raw: &[u8]) -> Result<String> {
    Ok(decode(raw)?.0)
}

/// BinaryJSON.String is CRC input: spaces, DOUBLE notation and escaping are
/// observable bytes, independently of the compact JSON used in wire records.
pub fn checksum_text(raw: &[u8]) -> Result<String> {
    checksum_from_text(&decode_mode(raw, true)?.0)
}
pub fn checksum_from_text(text: &str) -> Result<String> {
    format_text(text, false)
}

/// A JSON consumer infers the numeric type from the token. The legacy
/// checksum spelling of integral doubles would turn them into integers.
pub(crate) fn wire_text(text: &str) -> Result<String> {
    format_text(text, true)
}

fn format_text(text: &str, preserve_double: bool) -> Result<String> {
    fn string(text: &str) -> String {
        let mut out = String::from("\"");
        for c in text.chars() {
            match c {
                '"' => out.push_str("\\\""),
                '\\' => out.push_str("\\\\"),
                '\n' => out.push_str("\\n"),
                '\r' => out.push_str("\\r"),
                '\t' => out.push_str("\\t"),
                '\u{0}'..='\u{1f}' | '\u{2028}' | '\u{2029}' => {
                    out.push_str(&format!("\\u{:04x}", c as u32))
                }
                _ => out.push(c),
            }
        }
        out.push('"');
        out
    }
    fn render(value: &Value, preserve_double: bool) -> String {
        match value {
            Value::String(text) => string(text),
            Value::Number(n) if n.is_f64() => {
                let f = n.as_f64().unwrap();
                let abs = f.abs();
                if abs != 0.0 && !(1e-6..1e21).contains(&abs) {
                    let text = format!("{f:e}");
                    let (m, e) = text.split_once('e').unwrap();
                    let e = e.parse::<i32>().unwrap();
                    format!("{m}e{e:+}")
                } else if preserve_double && f.fract() == 0.0 {
                    format!("{f}.0")
                } else {
                    f.to_string()
                }
            }
            Value::Array(values) => format!(
                "[{}]",
                values
                    .iter()
                    .map(|v| render(v, preserve_double))
                    .collect::<Vec<_>>()
                    .join(", ")
            ),
            Value::Object(values) => format!(
                "{{{}}}",
                values
                    .iter()
                    .map(|(k, v)| format!("{}: {}", string(k), render(v, preserve_double)))
                    .collect::<Vec<_>>()
                    .join(", ")
            ),
            _ => value.to_string(),
        }
    }
    Ok(render(&serde_json::from_str(text)?, preserve_double))
}

pub fn binary_sql(raw: &[u8]) -> Result<String> {
    let (text, patches) = decode(raw)?;
    Ok(with_values(sql(&text)?, &patches))
}

pub fn utf8(text: &str) -> String {
    format!(
        "CONVERT({} USING utf8mb4)",
        crate::codec::hex_literal(text.as_bytes())
    )
}

// MySQL's JSON text parser can round a DOUBLE to an adjacent value (1.25e-200).
// Set native SQL doubles and signed/unsigned integers after parsing to preserve
// both their exact value and scalar type.
fn with_values(sql: String, patches: &[(String, String)]) -> String {
    if patches.is_empty() {
        return sql;
    }
    let updates = patches
        .iter()
        .map(|(path, expression)| format!("{},{expression}", utf8(path)))
        .collect::<Vec<_>>()
        .join(",");
    format!("JSON_SET({sql},{updates})")
}

pub fn sql(text: &str) -> Result<String> {
    let _: Value = serde_json::from_str(text)?;
    // JSON accepts UTF-8 text, not a MySQL binary-character-set hex literal.
    Ok(format!("CAST({} AS JSON)", utf8(text)))
}

fn visit(
    value: &mut Value,
    path: String,
    f: &mut impl FnMut(&str, &mut Value) -> Result<()>,
) -> Result<()> {
    match value {
        Value::String(_) | Value::Number(_) => f(&path, value)?,
        Value::Array(array) => {
            for (i, value) in array.iter_mut().enumerate() {
                visit(value, format!("{path}[{i}]"), f)?;
            }
        }
        Value::Object(object) => {
            for (key, value) in object {
                visit(value, format!("{path}.{}", serde_json::to_string(key)?), f)?;
            }
        }
        _ => {}
    }
    Ok(())
}

/// Probe rendered scalar types: text can lose integral DOUBLE and small UINT,
/// while non-standard TiDB DATE/TIME/OPAQUE values render as ordinary strings.
pub fn scalar_paths(text: &str) -> Result<Vec<String>> {
    let mut paths = Vec::new();
    visit(
        &mut serde_json::from_str(text)?,
        "$".into(),
        &mut |path, _| {
            paths.push(path.into());
            Ok(())
        },
    )?;
    Ok(paths)
}

/// Only native temporal extensions change type during delivery. Ordinary
/// strings and numeric kinds still have to match exactly in row proofs.
pub fn projected_kind(kind: &str) -> &str {
    match kind {
        "DATE" | "DATETIME" | "TIME" => "STRING",
        _ => kind,
    }
}

fn snapshot_parts(
    text: &str,
    kinds: &[String],
    source: bool,
) -> Result<(Value, Vec<(String, String)>)> {
    let mut value: Value = serde_json::from_str(text)?;
    let mut kinds = kinds.iter();
    let mut patches = Vec::new();
    visit(&mut value, "$".into(), &mut |path, value| {
        let kind = kinds.next().context("missing snapshot JSON type")?;
        match (kind.as_str(), &value) {
            ("STRING", Value::String(_)) => {}
            ("DATE" | "DATETIME" | "TIME", Value::String(text)) => {
                if source {
                    let tp = match kind.as_str() {
                        "DATE" => "DATE",
                        "DATETIME" => "DATETIME(6)",
                        _ => "TIME(6)",
                    };
                    patches.push((path.into(), format!("CAST({} AS {tp})", utf8(text))));
                }
            }
            ("DOUBLE", Value::Number(n)) => {
                let number = n.as_f64().context("invalid JSON double")?;
                patches.push((path.into(), format!("{number:e}")));
                *value = Value::from(number)
            }
            ("INTEGER", Value::Number(n)) => {
                let n = n.as_i64().context("invalid signed JSON integer")?;
                if n > u32::MAX as i64 {
                    patches.push((path.into(), format!("CAST({n} AS SIGNED)")));
                }
            }
            ("UNSIGNED INTEGER", Value::Number(n)) => {
                let n = n.as_u64().context("invalid unsigned JSON integer")?;
                if n <= i64::MAX as u64 {
                    patches.push((path.into(), format!("CAST({n} AS UNSIGNED)")));
                }
            }
            _ => {
                return Err(Fatal(format!(
                    "unsupported TiDB JSON extension at path={path}: {kind}"
                ))
                .into())
            }
        }
        Ok(())
    })?;
    ensure!(kinds.next().is_none(), "extra snapshot JSON types");
    Ok((value, patches))
}

pub fn snapshot_sql(text: &str, kinds: &[String]) -> Result<String> {
    let (value, patches) = snapshot_parts(text, kinds, false)?;
    Ok(with_values(sql(&serde_json::to_string(&value)?)?, &patches))
}
/// Source occurrence counts must reconstruct typed scalars, rather than the
/// string projection expected on SQL sinks and in native redo records.
pub fn source_sql(text: &str, kinds: &[String]) -> Result<String> {
    let (value, patches) = snapshot_parts(text, kinds, true)?;
    Ok(with_values(sql(&serde_json::to_string(&value)?)?, &patches))
}
pub fn snapshot_text(text: &str, kinds: &[String]) -> Result<String> {
    Ok(serde_json::to_string(
        &snapshot_parts(text, kinds, false)?.0,
    )?)
}

#[cfg(test)]
mod tests {
    use super::*;
    use base64::{engine::general_purpose::STANDARD, Engine};

    #[test]
    fn wire_json_preserves_nested_integral_doubles_without_changing_checksums() {
        let input = r#"{"n":[2500,2500.0,1.5,-0.0,1e21]}"#;
        let wire = wire_text(input).unwrap();
        assert_eq!(wire, r#"{"n": [2500, 2500.0, 1.5, -0.0, 1e+21]}"#);
        assert_eq!(wire_text(&wire).unwrap(), wire);
        assert_eq!(
            checksum_from_text(input).unwrap(),
            r#"{"n": [2500, 2500, 1.5, -0, 1e+21]}"#
        );
    }

    #[test]
    fn real_tikv_json_preserves_nested_values_and_numeric_extremes() {
        let fixture: Value =
            serde_json::from_str(include_str!("../../tests/fixtures/json-rows.json")).unwrap();
        let table = crate::codec::Table::from_value(&fixture["table_info"], "test", "json_fixture")
            .unwrap();
        for row in fixture["rows"].as_array().unwrap() {
            let raw = STANDARD.decode(row["row"].as_str().unwrap()).unwrap();
            let cells = crate::codec::decode_row(&raw).unwrap();
            for (i, col) in table.columns.iter().enumerate().skip(1) {
                let expected = row["json"][i - 1].as_str().unwrap();
                if expected == "NULL" {
                    assert!(cells.get(&col.id).copied().flatten().is_none());
                    continue;
                }
                let raw = cells[&col.id].unwrap();
                let (text, _) = decode(raw).unwrap();
                assert_eq!(
                    serde_json::from_str::<Value>(&text).unwrap(),
                    serde_json::from_str::<Value>(expected).unwrap()
                );
                for end in 0..raw.len() {
                    assert!(decode(&raw[..end]).is_err());
                }
                let mut trailing = raw.to_vec();
                trailing.push(0);
                assert!(decode(&trailing).is_err());
            }
            let sql = table
                .decode(&raw, vec![Some(row["handle"].as_str().unwrap().into())])
                .unwrap();
            if row["handle"] == "1" {
                assert_eq!(sql, ["1", "NULL", "NULL"]);
            }
        }
        assert!(table
            .create_sql(0)
            .unwrap()
            .contains("json NULL DEFAULT (json_object("));
        for number in [f64::MAX, f64::from_bits(1), -0.0, 1.0] {
            let mut raw = vec![11];
            raw.extend_from_slice(&number.to_le_bytes());
            let (text, _) = decode(&raw).unwrap();
            assert_eq!(text.parse::<f64>().unwrap().to_bits(), number.to_bits());
        }
    }

    #[test]
    fn snapshot_retains_integral_double_unsigned_and_rejects_opaque() {
        assert_eq!(
            snapshot_sql("-0", &["DOUBLE".into()]).unwrap(),
            with_values(sql("-0.0").unwrap(), &[("$".into(), "-0e0".into())])
        );
        let mut number = vec![11];
        number.extend_from_slice(&1.25e-200f64.to_le_bytes());
        assert_eq!(
            binary_sql(&number).unwrap(),
            snapshot_sql("1.25e-200", &["DOUBLE".into()]).unwrap()
        );
        assert!(binary_sql(&number).unwrap().ends_with(",1.25e-200)"));
        let mut raw = vec![10];
        raw.extend_from_slice(&7u64.to_le_bytes());
        let snapshot = snapshot_sql("7", &["UNSIGNED INTEGER".into()]).unwrap();
        assert_eq!(binary_sql(&raw).unwrap(), snapshot);
        assert!(snapshot.contains("CAST(7 AS UNSIGNED)"));
        assert!(snapshot_sql("\"base64:type15:VQ==\"", &["STRING".into()]).is_ok());
        for kind in ["BLOB", "BIT", "OPAQUE"] {
            assert!(snapshot_sql("\"v\"", &[kind.into()])
                .unwrap_err()
                .is::<Fatal>());
        }
        assert!(binary_sql(&[13, 0]).unwrap_err().is::<Fatal>());
    }

    #[test]
    fn native_temporal_json_projects_to_strings_and_retains_source_proof_types() {
        let fixture: Value = serde_json::from_str(include_str!(
            "../../tests/fixtures/json-temporal-native.json"
        ))
        .unwrap();
        for sample in fixture.as_array().unwrap() {
            let raw = STANDARD.decode(sample["binary"].as_str().unwrap()).unwrap();
            let text = sample["text"].as_str().unwrap();
            let kinds: Vec<String> = serde_json::from_value(sample["kinds"].clone()).unwrap();
            assert_eq!(checksum_text(&raw).unwrap(), text, "{}", sample["name"]);
            assert_eq!(
                serde_json::from_str::<Value>(&binary_text(&raw).unwrap()).unwrap(),
                serde_json::from_str::<Value>(&snapshot_text(text, &kinds).unwrap()).unwrap(),
                "{}",
                sample["name"]
            );
            assert_eq!(
                decode(&raw).unwrap().1,
                snapshot_parts(text, &kinds, false).unwrap().1
            );
            assert_eq!(scalar_paths(text).unwrap().len(), kinds.len());
            if matches!(sample["kind"].as_str(), Some("DATE" | "DATETIME" | "TIME")) {
                assert_eq!(snapshot_sql(text, &kinds).unwrap(), sql(text).unwrap());
                assert!(source_sql(text, &kinds).unwrap().contains("JSON_SET("));
                assert_eq!(projected_kind(kinds[0].as_str()), "STRING");
            }
            for end in 0..raw.len() {
                assert!(binary_sql(&raw[..end]).is_err(), "{}:{end}", sample["name"]);
            }
            let mut trailing = raw;
            trailing.push(0);
            assert!(binary_sql(&trailing).is_err());
        }
        for kind in ["STRING", "INTEGER", "UNSIGNED INTEGER", "DOUBLE", "BLOB"] {
            assert_eq!(projected_kind(kind), kind);
        }
        for raw in [
            [&[17][..], &1i64.to_le_bytes(), &6u32.to_le_bytes()].concat(),
            [&[17][..], &0i64.to_le_bytes(), &7u32.to_le_bytes()].concat(),
            [&[17][..], &i64::MAX.to_le_bytes(), &6u32.to_le_bytes()].concat(),
        ] {
            assert!(binary_sql(&raw).is_err());
        }
    }

    #[test]
    fn json_checks_offsets_literals_varints_and_recursion() {
        for raw in [
            vec![],
            vec![4, 3],
            vec![12, 255, 255, 255, 255, 255, 255, 255, 255, 255, 2],
            vec![3, 1, 0, 0, 0, 13, 0, 0, 0, 3, 0, 0, 0, 0],
            vec![1, 255, 255, 255, 255, 8, 0, 0, 0],
        ] {
            assert!(decode(&raw).is_err());
        }
        let mut raw = vec![12, 0];
        for _ in 0..99 {
            let mut next = vec![3, 1, 0, 0, 0];
            next.extend_from_slice(&(12u32 + raw.len() as u32).to_le_bytes());
            next.push(raw[0]);
            next.extend_from_slice(&13u32.to_le_bytes());
            next.extend_from_slice(&raw[1..]);
            raw = next;
        }
        assert!(decode(&raw).is_ok());
        let mut next = vec![3, 1, 0, 0, 0];
        next.extend_from_slice(&(12u32 + raw.len() as u32).to_le_bytes());
        next.push(raw[0]);
        next.extend_from_slice(&13u32.to_le_bytes());
        next.extend_from_slice(&raw[1..]);
        assert!(decode(&next).is_err());
    }
}
