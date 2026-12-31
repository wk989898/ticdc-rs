use super::{schema, value, wire};
use crate::compat::collections::BTreeMap;
use crate::open::decoder::Scalar;
use anyhow::Result;
use serde_json::Value;

#[derive(Clone)]
pub(super) enum Cell {
    Json(Value),
    Text(Vec<u8>),
    Latin1(Vec<u8>),
    NonScalar,
}
pub(super) type Data = BTreeMap<String, Cell>;

pub(super) fn from_json(data: wire::Data) -> Data {
    data.into_iter()
        .map(|(name, value)| {
            (
                name,
                match value {
                    wire::InputValue::Null => Cell::Json(Value::Null),
                    wire::InputValue::String(s) => Cell::Json(Value::String(s)),
                    _ => Cell::NonScalar,
                },
            )
        })
        .collect()
}

pub(super) fn parse(field: &schema::Field, cell: Option<&Cell>) -> Result<Scalar> {
    match cell {
        None | Some(Cell::Json(Value::Null)) => Ok(Scalar::Null),
        Some(Cell::Json(value)) => value::parse(field, value),
        Some(Cell::NonScalar) => anyhow::bail!("Canal scalar must be a string"),
        // Snapshot driver text is a byte string. In particular, VARCHAR and
        // downgraded ENUM/SET may contain bytes that JSON strings cannot carry.
        Some(Cell::Latin1(bytes)) if field.flags & 128 != 0 => Ok(Scalar::Bytes(bytes.clone())),
        Some(Cell::Latin1(bytes)) => value::parse(
            field,
            &Value::String(bytes.iter().copied().map(char::from).collect()),
        ),
        Some(Cell::Text(bytes))
            if field.flags & 128 == 0 && matches!(field.tp, 15 | 253 | 254 | 249..=252) =>
        {
            Ok(Scalar::Bytes(bytes.clone()))
        }
        Some(Cell::Text(bytes)) => value::parse(
            field,
            &Value::String(std::str::from_utf8(bytes)?.to_owned()),
        ),
    }
}
