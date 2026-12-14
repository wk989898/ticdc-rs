//! Streaming CLI projections retain scalar type tags and all floating-point bits.
use super::*;
use crate::open::decoder::Scalar;
use serde::{Serialize, Serializer};
use std::io::Write;

#[derive(Serialize)]
#[serde(untagged)]
enum FloatValue<T> {
    Number(T),
    Text(&'static str),
}
#[derive(Serialize)]
struct Floating<T> {
    kind: &'static str,
    value: FloatValue<T>,
    bits: u64,
}
struct ScalarRef<'a>(&'a Scalar);
impl Serialize for ScalarRef<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        fn category(n: f64) -> &'static str {
            if n.is_nan() {
                "NaN"
            } else if n.is_sign_negative() {
                "-Inf"
            } else {
                "+Inf"
            }
        }
        match self.0 {
            Scalar::Float32(n) => Floating {
                kind: "float32",
                value: if n.is_finite() {
                    FloatValue::Number(*n)
                } else {
                    FloatValue::Text(category(f64::from(*n)))
                },
                bits: u64::from(n.to_bits()),
            }
            .serialize(serializer),
            Scalar::Float64(n) => Floating {
                kind: "float64",
                value: if n.is_finite() {
                    FloatValue::Number(*n)
                } else {
                    FloatValue::Text(category(*n))
                },
                bits: n.to_bits(),
            }
            .serialize(serializer),
            value => value.serialize(serializer),
        }
    }
}
#[derive(Serialize)]
struct ColumnRef<'a> {
    name: &'a str,
    mysql_type: u64,
    flags: u64,
    handle_key: bool,
    value: ScalarRef<'a>,
}
fn columns(values: &Option<Vec<Column>>) -> Option<Vec<ColumnRef<'_>>> {
    values.as_ref().map(|columns| {
        columns
            .iter()
            .map(|c| ColumnRef {
                name: &c.name,
                mysql_type: c.mysql_type,
                flags: c.flags,
                handle_key: c.handle_key,
                value: ScalarRef(&c.value),
            })
            .collect()
    })
}
#[derive(Serialize)]
struct Row<'a> {
    r#type: &'static str,
    table_id: i64,
    commit_ts: u64,
    schema: &'a str,
    table: &'a str,
    kind: RowKind,
    partial: bool,
    columns: Option<Vec<ColumnRef<'a>>>,
    before: Option<Vec<ColumnRef<'a>>>,
    table_info: &'a Value,
}
fn write(output: &mut impl Write, event: &impl Serialize) -> Result<()> {
    serde_json::to_writer(&mut *output, event)?;
    output.write_all(b"\n")?;
    Ok(())
}
pub(super) fn row(output: &mut impl Write, event: &DmlEvent) -> Result<()> {
    write(
        output,
        &Row {
            r#type: "row",
            table_id: event.table_id,
            commit_ts: event.commit_ts,
            schema: &event.schema,
            table: &event.table,
            kind: event.kind,
            partial: event.partial,
            columns: columns(&event.columns),
            before: columns(&event.before),
            table_info: event.table_info(),
        },
    )
}
pub(super) fn ddl(output: &mut impl Write, event: &DdlEvent) -> Result<()> {
    #[derive(Serialize)]
    struct Event<'a> {
        r#type: &'static str,
        #[serde(flatten)]
        event: &'a DdlEvent,
    }
    write(
        output,
        &Event {
            r#type: "ddl",
            event,
        },
    )
}
pub(super) fn resolved(output: &mut impl Write, ts: u64) -> Result<()> {
    #[derive(Serialize)]
    struct Event {
        r#type: &'static str,
        ts: u64,
    }
    write(
        output,
        &Event {
            r#type: "resolved",
            ts,
        },
    )
}
