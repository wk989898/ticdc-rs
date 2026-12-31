//! Evaluate predicates whose MySQL semantics are known from the row image.
//! None requests TiDB evaluation. SQL NULL is a distinct, successful result.
use crate::codec::Table;
use base64::{engine::general_purpose::STANDARD, Engine};
use chrono::{NaiveDate, NaiveDateTime};
use serde_json::Value;
use sqlparser::ast::{
    BinaryOperator as Op, CastKind, DataType, Expr, FunctionArg, FunctionArgExpr,
    FunctionArguments, UnaryOperator, Value as Literal,
};
use std::{borrow::Cow, cmp::Ordering};

#[derive(Clone)]
enum Cell<'a> {
    Null,
    Bool(bool),
    Int(i128),
    Decimal(i128, u32),
    DateTime(&'a str),
    Json(Value),
    Text(Cow<'a, str>),
}

impl<'a> Cell<'a> {
    fn numeric(s: &str) -> Option<Self> {
        if let Some((whole, frac)) = s.split_once('.') {
            Some(Self::Decimal(
                format!("{whole}{frac}").parse().ok()?,
                frac.len().try_into().ok()?,
            ))
        } else {
            Some(Self::Int(s.parse().ok()?))
        }
    }

    // TiDB marks boolean expressions specially when casting to JSON.
    // Numeric operators still see ordinary 0/1 integers.
    fn integer(self) -> Self {
        match self {
            Self::Bool(b) => Self::Int(i128::from(b)),
            value => value,
        }
    }

    fn truth(self) -> Option<Option<bool>> {
        match self {
            Self::Null => Some(None),
            Self::Bool(b) => Some(Some(b)),
            Self::Int(v) | Self::Decimal(v, _) => Some(Some(v != 0)),
            _ => None,
        }
    }

    fn logic(self, op: &Op, other: Self) -> Option<Self> {
        let a = self.truth()?;
        let b = other.truth()?;
        let decisive = matches!(op, Op::Or);
        Some(if a == Some(decisive) || b == Some(decisive) {
            Self::Bool(decisive)
        } else if a.is_none() || b.is_none() {
            Self::Null
        } else {
            Self::Bool(!decisive)
        })
    }

    fn compare(self, rhs: Self) -> Option<Ordering> {
        match (&self, &rhs) {
            // cmd/cdc disables new collations. Even _ci and PAD SPACE columns
            // use the legacy binary comparison, including trailing spaces.
            (Self::Text(a), Self::Text(b)) => return Some(a.cmp(b)),
            (Self::DateTime(a), Self::DateTime(b)) => return Some(calendar(a)?.cmp(&calendar(b)?)),
            (Self::DateTime(a), Self::Text(b)) => return Some(calendar(a)?.cmp(&calendar(b)?)),
            (Self::Text(a), Self::DateTime(b)) => return Some(calendar(a)?.cmp(&calendar(b)?)),
            (Self::Json(v), other) => return compare_json(v, other),
            (other, Self::Json(v)) => return Some(compare_json(v, other)?.reverse()),
            _ => {}
        }
        let parts = |v| match v {
            Self::Int(v) => Some((v, 0)),
            Self::Decimal(v, scale) => Some((v, scale)),
            _ => None,
        };
        let (a, sa) = parts(self.integer())?;
        let (b, sb) = parts(rhs.integer())?;
        let scale = sa.max(sb);
        Some(
            a.checked_mul(10i128.checked_pow(scale - sa)?)?
                .cmp(&b.checked_mul(10i128.checked_pow(scale - sb)?)?),
        )
    }

    fn binary(self, op: &Op, rhs: Self) -> Option<Self> {
        if matches!(op, Op::And | Op::Or) {
            return self.logic(op, rhs);
        }
        let (a, b) = (matches!(self, Self::Null), matches!(rhs, Self::Null));
        if a || b {
            return Some(if *op == Op::Spaceship {
                Self::Bool(a == b)
            } else {
                Self::Null
            });
        }
        if let (Self::Json(doc), Self::Text(path)) = (&self, &rhs) {
            match op {
                Op::Arrow => return extract(doc, path),
                Op::LongArrow => return unquote(&extract(doc, path)?),
                _ => {}
            }
        }
        if matches!(op, Op::Plus | Op::Minus | Op::Multiply | Op::Modulo) {
            let (Self::Int(a), Self::Int(b)) = (self.integer(), rhs.integer()) else {
                return None;
            };
            let a = i64::try_from(a).ok()?;
            let b = i64::try_from(b).ok()?;
            let result = match op {
                Op::Plus => a.checked_add(b),
                Op::Minus => a.checked_sub(b),
                Op::Multiply => a.checked_mul(b),
                Op::Modulo => a.checked_rem(b),
                _ => None,
            }?;
            return Some(Self::Int(result.into()));
        }
        let cmp = self.compare(rhs)?;
        Some(Self::Bool(match op {
            Op::Eq | Op::Spaceship => cmp.is_eq(),
            Op::NotEq => cmp.is_ne(),
            Op::Gt => cmp.is_gt(),
            Op::GtEq => cmp.is_ge(),
            Op::Lt => cmp.is_lt(),
            Op::LtEq => cmp.is_le(),
            _ => return None,
        }))
    }
}

// Accept calendar literals only. Other temporal formats, zero dates,
// invalid dates and fractional second rounding need TiDB's conversion.
fn calendar(s: &str) -> Option<NaiveDateTime> {
    if s.get(..4)? < "1000" || !s.get(..4)?.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    if s.len() == 10 {
        return NaiveDate::parse_from_str(s, "%Y-%m-%d")
            .ok()?
            .and_hms_opt(0, 0, 0);
    }
    if (s.len() != 19 && !(21..=26).contains(&s.len())) || s.get(17..19)? >= "60" {
        return None;
    }
    NaiveDateTime::parse_from_str(s, "%Y-%m-%d %H:%M:%S%.f").ok()
}

// TiDB compares JSON by type precedence. In particular, JSON null sorts
// below numbers and a JSON string containing digits still sorts above them.
fn compare_json(v: &Value, rhs: &Cell<'_>) -> Option<Ordering> {
    Some(match rhs {
        Cell::Int(n) if (i64::MIN as i128..=u64::MAX as i128).contains(n) => match v {
            Value::Null => Ordering::Less,
            Value::Number(x) => x
                .as_i64()
                .map(i128::from)
                .or_else(|| x.as_u64().map(i128::from))?
                .cmp(n),
            _ => Ordering::Greater,
        },
        Cell::Text(s) => match v {
            Value::Null | Value::Number(_) => Ordering::Less,
            Value::String(x) => x.as_str().cmp(s),
            _ => Ordering::Greater,
        },
        Cell::Bool(b) => match v {
            Value::Bool(x) => x.cmp(b),
            _ => Ordering::Less,
        },
        _ => return None,
    })
}

// The native LIKE operator matches one UTF-8 character for each underscore.
// Leave ESCAPE and unusually expensive patterns to TiDB.
fn like(text: &str, pattern: &str) -> Option<bool> {
    if pattern.contains('\\') {
        return None;
    }
    if !pattern.contains('_') {
        let literal = pattern.trim_matches('%');
        if !literal.contains('%') {
            return Some(match (pattern.starts_with('%'), pattern.ends_with('%')) {
                (true, true) => text.contains(literal),
                (true, false) => text.ends_with(literal),
                (false, true) => text.starts_with(literal),
                (false, false) => text == literal,
            });
        }
    }
    if (text.len() + 1).checked_mul(pattern.len() + 1)? > 65536 {
        return None;
    }
    let pattern: Vec<_> = pattern.chars().collect();
    let mut state = vec![false; pattern.len() + 1];
    state[0] = true;
    for (i, c) in pattern.iter().enumerate() {
        state[i + 1] = *c == '%' && state[i];
    }
    for ch in text.chars() {
        let mut prev = std::mem::replace(&mut state[0], false);
        for (i, c) in pattern.iter().enumerate() {
            let hit = match *c {
                '%' => state[i] || state[i + 1],
                '_' => prev,
                c => prev && ch == c,
            };
            prev = std::mem::replace(&mut state[i + 1], hit);
        }
    }
    state.last().copied()
}

// Only unambiguous single-result paths. Validate the complete path even
// when a key is missing. JSON null remains a JSON value, not SQL NULL.
fn extract<'a>(doc: &Value, path: &str) -> Option<Cell<'a>> {
    let mut path = path.strip_prefix('$')?;
    let mut value = Some(doc);
    while !path.is_empty() {
        if let Some(rest) = path.strip_prefix('.') {
            let (key, rest) = if let Some(quoted) = rest.strip_prefix('"') {
                let (key, rest) = quoted.split_once('"')?;
                if key.contains('\\') || key == "*" {
                    return None;
                }
                (key, rest)
            } else {
                let n = rest
                    .bytes()
                    .take_while(|b| b.is_ascii_alphanumeric() || *b == b'_')
                    .count();
                let (key, rest) = rest.split_at(n);
                if key.is_empty() || key.as_bytes()[0].is_ascii_digit() {
                    return None;
                }
                (key, rest)
            };
            value = value.and_then(|v| v.get(key));
            path = rest;
        } else {
            let (index, rest) = path.strip_prefix('[')?.split_once(']')?;
            let index = index.trim();
            let (last, digits) = match index.strip_prefix("last") {
                Some("") => (true, "0"),
                Some(offset) => (true, offset.trim_start().strip_prefix('-')?.trim_start()),
                None => (false, index),
            };
            if !digits.bytes().all(|b| b.is_ascii_digit()) {
                return None;
            }
            let i = digits.parse::<u32>().ok()? as usize;
            // Scalars and objects are singletons for [0] and [last].
            value = value.and_then(|v| match v {
                Value::Array(a) if last => a.get(a.len().checked_sub(i + 1)?),
                Value::Array(a) => a.get(i),
                _ if i == 0 => Some(v),
                _ => None,
            });
            path = rest;
        }
    }
    Some(value.map_or(Cell::Null, |v| Cell::Json(v.clone())))
}

fn unquote<'a>(cell: &Cell<'_>) -> Option<Cell<'a>> {
    let text = match cell {
        Cell::Null => return Some(Cell::Null),
        Cell::Json(Value::String(s)) => s.clone(),
        Cell::Json(v) if v.is_null() || v.is_boolean() || v.is_i64() || v.is_u64() => v.to_string(),
        _ => return None,
    };
    Some(Cell::Text(text.into()))
}

fn substring<'a>(text: &str, start: i128, length: i128) -> Option<Cell<'a>> {
    let offset = if start < 0 {
        (text.chars().count() as i128).checked_add(start)?
    } else {
        start - 1
    };
    if offset < 0 || length <= 0 || offset >= text.len() as i128 {
        return Some(Cell::Text("".into()));
    }
    let length = length.min(text.len() as i128) as usize;
    let s: String = text.chars().skip(offset as usize).take(length).collect();
    Some(Cell::Text(s.into()))
}

fn function<'a>(name: &str, args: &[Cell<'a>]) -> Option<Cell<'a>> {
    use Cell::*;
    Some(match (name, args) {
        ("json_extract", [Json(v), Text(path)]) => extract(v, path)?,
        ("json_unquote", [x]) => unquote(x)?,
        ("json_length", [Json(v), Text(path)]) => function(name, &[extract(v, path)?])?,
        ("json_length", [Json(v)]) => Int(match v {
            Value::Array(a) => a.len() as i128,
            Value::Object(o) => o.len() as i128,
            _ => 1,
        }),
        ("json_type", [Json(v)]) => Text(
            match v {
                Value::Array(_) => "ARRAY",
                Value::Object(_) => "OBJECT",
                Value::Null => "NULL",
                Value::Bool(_) => "BOOLEAN",
                Value::String(_) => "STRING",
                Value::Number(_) => return None,
            }
            .into(),
        ),
        ("year" | "month" | "day" | "dayofmonth" | "hour" | "minute" | "second", [DateTime(s)]) => {
            // DATE and DATETIME are already calendar values. TIMESTAMP
            // needs the feed time zone and is never decoded as DateTime.
            let digits = match name {
                "year" => s.get(0..4),
                "month" => s.get(5..7),
                "day" | "dayofmonth" => s.get(8..10),
                "hour" => s.get(11..13),
                "minute" => s.get(14..16),
                _ => s.get(17..19),
            }?;
            Int(digits.parse().ok()?)
        }
        ("left", [Text(s), Int(len)]) => substring(s, 1, *len)?,
        ("right", [Text(s), Int(len)]) => {
            let start = (s.chars().count() as i128 - (*len).max(0)).max(0) + 1;
            substring(s, start, *len)?
        }
        ("substring" | "substr", [Text(s), Int(start)]) => substring(s, *start, s.len() as i128)?,
        ("substring" | "substr", [Text(s), Int(start), Int(len)]) => substring(s, *start, *len)?,
        (
            "left" | "right" | "json_extract" | "json_length" | "substring" | "substr" | "concat",
            _,
        ) if args.iter().any(|v| matches!(v, Null)) => Null,
        ("abs", [Int(x)]) => Int(i64::try_from(*x).ok()?.checked_abs()?.into()),
        ("abs", [Decimal(x, s)]) => Decimal(x.checked_abs()?, *s),
        ("mod", [a, b]) => a.clone().binary(&Op::Modulo, b.clone())?,
        ("length" | "octet_length", [Text(x)]) => Int(x.len() as i128),
        ("char_length" | "character_length", [Text(x)]) => Int(x.chars().count() as i128),
        ("lower" | "lcase", [Text(x)]) if x.is_ascii() => Text(x.to_ascii_lowercase().into()),
        ("upper" | "ucase", [Text(x)]) if x.is_ascii() => Text(x.to_ascii_uppercase().into()),
        ("concat", [_, ..]) => {
            let mut out = String::new();
            for arg in args {
                let Text(s) = arg else { return None };
                out.push_str(s);
            }
            Text(out.into())
        }
        ("if", [condition, a, b]) if compatible_results([a, b]) => {
            if condition.clone().truth()? == Some(true) {
                a.clone()
            } else {
                b.clone()
            }
        }
        ("isnull", [x]) => Cell::Bool(matches!(x, Null)),
        (
            "abs" | "lower" | "upper" | "lcase" | "ucase" | "length" | "octet_length" | "year"
            | "month" | "day" | "dayofmonth" | "hour" | "minute" | "second" | "json_type"
            | "char_length" | "character_length",
            [Null],
        ) => Null,
        ("ifnull", [_, _]) | ("coalesce", [_, ..]) if compatible_results(args) => args
            .iter()
            .find(|a| !matches!(a, Null))
            .cloned()
            .unwrap_or(Null),
        _ => return None,
    })
}

// Mixed branch types can change the SQL result type even if that branch
// was not taken. Only select values whose conversion is unambiguous.
fn compatible_results<'a, 'b: 'a>(values: impl IntoIterator<Item = &'a Cell<'b>>) -> bool {
    let mut text = None;
    for v in values {
        let is_text = match v {
            Cell::Null => continue,
            Cell::Int(_) => false,
            Cell::Text(_) => true,
            _ => return false,
        };
        if text.replace(is_text).is_some_and(|prev| prev != is_text) {
            return false;
        }
    }
    true
}

pub(super) fn matches(table: &Table, values: &[Value], expr: &Expr) -> Option<bool> {
    let result = eval(table, values, expr, 0)?;
    // The native filter checks Datum.GetInt64() == 1.
    Some(matches!(
        result,
        Cell::Bool(true) | Cell::Int(1) | Cell::Json(Value::Object(_))
    ))
}

fn eval<'a>(
    table: &'a Table,
    values: &'a [Value],
    expr: &'a Expr,
    depth: usize,
) -> Option<Cell<'a>> {
    if depth > 64 {
        return None;
    }
    let sub = |e| eval(table, values, e, depth + 1);
    Some(match expr {
        Expr::Identifier(id) => {
            let (index, col) = table
                .columns
                .iter()
                .enumerate()
                .find(|(_, c)| c.name.eq_ignore_ascii_case(&id.value))?;
            if col.virtual_generated() {
                // Generated boolean columns have no stored image. Do not
                // approximate other generated-column casts or rounding.
                if col.tp != 1 || depth > 8 {
                    return None;
                }
                let generated = crate::expression::parse(col.generated_expression()?).ok()?;
                let v = eval(table, values, &generated, depth + 1)?;
                return match v.integer() {
                    Cell::Int(n @ 0..=1) => Some(Cell::Int(n)),
                    Cell::Null => Some(Cell::Null),
                    _ => None,
                };
            }
            let value = values.get(index)?;
            if value.is_null() {
                return Some(Cell::Null);
            }
            match col.tp {
                1 | 2 | 3 | 8 | 9 | 13 => Cell::Int(
                    value
                        .as_i64()
                        .map(i128::from)
                        .or_else(|| value.as_u64().map(i128::from))?,
                ),
                10 | 12 => Cell::DateTime(value.as_str()?),
                245 => Cell::Json(serde_json::from_str(value.as_str()?).ok()?),
                246 => Cell::numeric(value.as_str()?)?,
                15 | 249..=254 if matches!(col.collation()?.0, "utf8mb4" | "utf8" | "ascii") => {
                    // The shared wire representation encodes TEXT and BLOB
                    // alike. Decode only non-binary text with a known charset.
                    let s = value.as_str()?;
                    if matches!(col.tp, 249..=252) {
                        Cell::Text(String::from_utf8(STANDARD.decode(s).ok()?).ok()?.into())
                    } else if col.flag & 128 == 0 {
                        Cell::Text(s.into())
                    } else {
                        return None;
                    }
                }
                _ => return None,
            }
        }
        Expr::Value(literal) => match &literal.value {
            Literal::Number(n, _) => Cell::numeric(n)?,
            Literal::SingleQuotedString(s) if !s.contains('\\') => Cell::Text(s.as_str().into()),
            Literal::Boolean(v) => Cell::Bool(*v),
            Literal::Null => Cell::Null,
            _ => return None,
        },
        Expr::Nested(e) => sub(e)?,
        Expr::Cast {
            kind: CastKind::Cast,
            expr,
            data_type,
            format: None,
        } => {
            let n = match sub(expr)?.integer() {
                Cell::Null => return Some(Cell::Null),
                Cell::Text(s) => s.trim_matches(' ').parse::<i128>().ok()?,
                Cell::Int(n) => n,
                _ => return None,
            };
            match data_type {
                DataType::Signed | DataType::SignedInteger => {
                    Cell::Int(i64::try_from(n).ok()?.into())
                }
                DataType::Unsigned | DataType::UnsignedInteger => {
                    Cell::Int(u64::try_from(n).ok()?.into())
                }
                _ => return None,
            }
        }
        Expr::Trim {
            expr,
            trim_where: None,
            trim_what: None,
            trim_characters: None,
        } => match sub(expr)? {
            Cell::Null => Cell::Null,
            Cell::Text(s) => Cell::Text(s.trim_matches(' ').to_owned().into()),
            _ => return None,
        },
        Expr::Case {
            operand: None,
            conditions,
            else_result,
            ..
        } => {
            let mut results = conditions
                .iter()
                .map(|c| sub(&c.result).map(Cell::integer))
                .collect::<Option<Vec<_>>>()?;
            results.push(match else_result {
                Some(e) => sub(e)?.integer(),
                None => Cell::Null,
            });
            if !compatible_results(&results) {
                return None;
            }
            for (index, branch) in conditions.iter().enumerate() {
                if sub(&branch.condition)?.truth()? == Some(true) {
                    return Some(results.swap_remove(index));
                }
            }
            results.pop()?
        }
        Expr::Substring {
            expr,
            substring_from: Some(start),
            substring_for,
            ..
        } => {
            let mut args = vec![sub(expr)?, sub(start)?.integer()];
            if let Some(len) = substring_for {
                args.push(sub(len)?.integer());
            }
            function("substring", &args)?
        }
        Expr::Function(f)
            if f.name.0.len() == 1
                && f.filter.is_none()
                && f.over.is_none()
                && f.null_treatment.is_none()
                && f.within_group.is_empty()
                && !f.uses_odbc_syntax
                && matches!(f.parameters, FunctionArguments::None) =>
        {
            let FunctionArguments::List(list) = &f.args else {
                return None;
            };
            if !list.clauses.is_empty() || list.duplicate_treatment.is_some() {
                return None;
            }
            let args = list
                .args
                .iter()
                .map(|arg| match arg {
                    FunctionArg::Unnamed(FunctionArgExpr::Expr(x)) => sub(x).map(Cell::integer),
                    _ => None,
                })
                .collect::<Option<Vec<_>>>()?;
            function(&f.name.0[0].as_ident()?.value.to_ascii_lowercase(), &args)?
        }
        Expr::Like {
            negated,
            any: false,
            expr,
            pattern,
            escape_char: None,
        } => match (sub(expr)?, sub(pattern)?) {
            (Cell::Null, _) | (_, Cell::Null) => Cell::Null,
            (Cell::Text(text), Cell::Text(pattern)) => Cell::Bool(like(&text, &pattern)? ^ negated),
            _ => return None,
        },
        Expr::IsNull(e) => Cell::Bool(matches!(sub(e)?, Cell::Null)),
        Expr::IsNotNull(e) => Cell::Bool(!matches!(sub(e)?, Cell::Null)),
        Expr::IsTrue(e) => Cell::Bool(sub(e)?.truth()? == Some(true)),
        Expr::IsNotTrue(e) => Cell::Bool(sub(e)?.truth()? != Some(true)),
        Expr::IsNotFalse(e) => Cell::Bool(sub(e)?.truth()? != Some(false)),
        Expr::IsFalse(e) => Cell::Bool(sub(e)?.truth()? == Some(false)),
        Expr::UnaryOp { op, expr } => match (op, sub(expr)?.integer()) {
            (_, Cell::Null) => Cell::Null,
            (UnaryOperator::Not, v) => Cell::Bool(!v.truth()??),
            (UnaryOperator::Minus, Cell::Int(v)) => Cell::Int(v.checked_neg()?),
            (UnaryOperator::Minus, Cell::Decimal(v, s)) => Cell::Decimal(v.checked_neg()?, s),
            _ => return None,
        },
        Expr::BinaryOp { left, op, right } => sub(left)?.binary(op, sub(right)?)?,
        Expr::Between {
            expr,
            negated,
            low,
            high,
        } => {
            let x = sub(expr)?;
            let v = x
                .clone()
                .binary(&Op::GtEq, sub(low)?)?
                .logic(&Op::And, x.binary(&Op::LtEq, sub(high)?)?)?;
            v.truth()?.map_or(Cell::Null, |v| Cell::Bool(v ^ negated))
        }
        Expr::InList {
            expr,
            list,
            negated,
        } => {
            let x = sub(expr)?;
            let mut result = Cell::Bool(false);
            for item in list {
                result = result.logic(&Op::Or, x.clone().binary(&Op::Eq, sub(item)?)?)?;
            }
            result
                .truth()?
                .map_or(Cell::Null, |v| Cell::Bool(v ^ negated))
        }
        _ => return None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn binary_like_matches_characters_and_trailing_spaces() {
        for (text, pattern, expected) in [
            ("Ab中", "A%_", true),
            ("Ab中", "A__", true),
            ("A ", "A", false),
            ("Ab", "a%", false),
            ("", "%%", true),
            ("x", "", false),
            ("xyz", "%y%", true),
        ] {
            assert_eq!(like(text, pattern), Some(expected));
        }
    }

    #[test]
    fn json_paths_distinguish_absence_from_json_null() {
        let doc = serde_json::json!({"data":[{"v":"中"}, null], "number":10});
        assert!(matches!(
            extract(&doc, "$.data[1]"),
            Some(Cell::Json(Value::Null))
        ));
        for path in ["$.data[2]", "$.number[1]", "$.missing.name", "$.data[0].k"] {
            assert!(matches!(extract(&doc, path), Some(Cell::Null)));
        }
        for path in ["$.*", "$.data[*]", "$.missing[", "$.k..x"] {
            assert!(extract(&doc, path).is_none(), "{path}");
        }
        for (path, expected) in [
            ("$.number", "10"),
            ("$.number[0]", "10"),
            ("$.data[1][0]", "null"),
            ("$.data[0].v", "中"),
            ("$.data[1]", "null"),
        ] {
            let result = Cell::Json(doc.clone()).binary(&Op::LongArrow, Cell::Text(path.into()));
            assert!(matches!(result, Some(Cell::Text(text)) if text == expected));
        }
        assert!(matches!(
            function("hour", &[Cell::DateTime("2026-03-01 13:10:00.123")]),
            Some(Cell::Int(13))
        ));
    }

    #[test]
    fn native_json_type_precedence_and_last_index() {
        use serde_json::json;
        let doc = json!({"a.b":[true,1,"1",null]});
        let at = |path| extract(&doc, path).unwrap();
        let yes = at(r#"$."a.b"[last-3]"#);
        let one = at(r#"$."a.b"[last - 2]"#);
        let text = at(r#"$."a.b"[last-1]"#);
        let null = at(r#"$."a.b"[last]"#);
        assert!(matches!(at(r#"$."a.b"[last-4]"#), Cell::Null));
        assert!(matches!(
            at(r#"$."a.b"[last][last]"#),
            Cell::Json(Value::Null)
        ));
        assert_eq!(yes.clone().compare(Cell::Bool(true)), Some(Ordering::Equal));
        assert_eq!(yes.compare(Cell::Int(1)), Some(Ordering::Greater));
        assert_eq!(one.compare(Cell::Bool(true)), Some(Ordering::Less));
        assert_eq!(
            text.clone().compare(Cell::Text("1".into())),
            Some(Ordering::Equal)
        );
        assert_eq!(text.compare(Cell::Int(1)), Some(Ordering::Greater));
        assert_eq!(null.compare(Cell::Int(1)), Some(Ordering::Less));
        assert_eq!(Cell::Json(json!(1.25)).compare(Cell::Int(1)), None);
        for path in [r#"$."a.b"[last-]"#, r#"$."a.b"[last+1]"#, r#"$."broken"#] {
            assert!(extract(&doc, path).is_none());
        }
    }

    #[test]
    fn native_calendar_comparisons_respect_fractional_seconds() {
        let time = Cell::DateTime("2026-03-02 00:00:00.100000");
        for (literal, expected) in [
            ("2026-03-02 00:00:00.1", Some(Ordering::Equal)),
            ("2026-03-02 00:00:00.100001", Some(Ordering::Less)),
            ("2026-03-02", Some(Ordering::Greater)),
            ("2026-02-30", None),
            ("0000-00-00", None),
            ("2026-03-02 00:00:00.1000001", None),
        ] {
            assert_eq!(time.clone().compare(Cell::Text(literal.into())), expected);
        }
    }

    #[test]
    fn native_expression_images_match_without_a_snapshot_connection() {
        use serde_json::json;
        let table = Table::from_metadata(
            &json!({
                "id": 20, "name": {"O":"events","L":"events"}, "state":5,
                "cols": [
                    {"id":1,"offset":0,"name":{"O":"doc","L":"doc"},"state":5,
                     "type":{"Tp":245,"Flag":128,"Charset":"binary","Collate":"binary"}},
                    {"id":2,"offset":1,"name":{"O":"created","L":"created"},"state":5,
                     "type":{"Tp":12,"Flag":128,"Decimal":0,"Charset":"binary","Collate":"binary"}},
                    {"id":3,"offset":2,"name":{"O":"label","L":"label"},"state":5,
                     "type":{"Tp":15,"Flag":0,"Charset":"utf8mb4","Collate":"utf8mb4_bin"}}
                ]
            }),
            "expr_filter",
            "events",
        )
        .unwrap();
        let values = [
            json!(r#"{"score":"10","kind":null}"#),
            json!("2026-03-02 14:10:00"),
            json!("old-保"),
        ];
        for (sql, expected) in [
            ("JSON_UNQUOTE(JSON_EXTRACT(doc, '$.kind[0]')) = 'skip' AND YEAR(created) = 2026 AND MONTH(created) = 3",false),
            ("CAST(doc->>'$.score' AS SIGNED) >= 10",true),
            ("LEFT(label, 3) = 'old'",true),
            ("RIGHT(label, 1) = '保' OR JSON_EXTRACT(doc, '$.kind') IS NULL",true),
            ("JSON_EXTRACT(doc, '$.kind') IS NULL",false),
            ("JSON_TYPE(doc->'$.kind') = 'NULL' AND JSON_LENGTH(doc) = 2",true),
            ("JSON_EXTRACT(doc, '$.other') IS NULL",true),
        ] {
            let expr = crate::expression::parse(sql).unwrap();
            assert_eq!(matches(&table, &values, &expr), Some(expected), "{sql}: {expr:?}");
        }
    }

    #[test]
    fn exact_numeric_and_three_valued_logic() {
        let table = Table::absent("d", "t");
        for (sql, expected) in [
            ("null is null", Some(true)),
            ("NULL OR TRUE", Some(true)),
            ("NOT (NULL AND FALSE)", Some(true)),
            ("NOT (NULL = 0)", Some(false)),
            ("1 NOT IN (NULL, 2)", Some(false)),
            ("1.000 = 1", Some(true)),
            ("1.0", Some(false)),
            ("18446744073709551615 > 18446744073709551614", Some(true)),
            ("11 % 3 BETWEEN 2 AND 4", Some(true)),
            ("MOD(ABS(-11), 2) = 1", Some(true)),
            ("COALESCE(NULL, 2) > IFNULL(NULL, 1)", Some(true)),
            ("LENGTH('中') = 3 AND CHAR_LENGTH('中') = 1", Some(true)),
            ("CHAR_LENGTH(UPPER('foo')) = 3", Some(true)),
            ("ABS(NULL) IS NULL", Some(true)),
            ("CAST('18446744073709551615' AS UNSIGNED) > 3", Some(true)),
            ("CAST('18446744073709551615' AS SIGNED) > 3", None),
            ("CAST('12abc' AS SIGNED) > 3", None),
            ("CHAR_LENGTH(LEFT('中文茶',2))=2", Some(true)),
            ("LENGTH(RIGHT('a中',1))=3", Some(true)),
            ("LENGTH(SUBSTRING('a中b',-2,1))=3", Some(true)),
            ("LENGTH(SUBSTRING('a中b',0))=0", Some(true)),
            ("JSON_EXTRACT(NULL,'$.k') IS NULL", Some(true)),
            ("unrecognized = 1", None),
            ("lower('x') = 'x'", Some(true)),
            ("'Ab ' = 'Ab'", Some(false)),
            ("'Ab' = 'ab'", Some(false)),
            ("'A中' LIKE 'A_'", Some(true)),
            (
                "CONCAT(TRIM(COALESCE(NULL, ' 跳过 ')), '!') = '跳过!'",
                Some(true),
            ),
            ("IF(NULL, 0, 1)", Some(true)),
            (
                "CASE WHEN NULL THEN 1 ELSE IF(2 > 0, 0, 1) END = 1",
                Some(false),
            ),
            ("CASE WHEN TRUE THEN 1 ELSE 'a' END", None),
        ] {
            let expr = crate::expression::parse(sql).unwrap();
            assert_eq!(matches(&table, &[], &expr), expected, "{sql}");
        }
    }
}
