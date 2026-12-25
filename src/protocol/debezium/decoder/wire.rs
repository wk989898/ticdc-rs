use crate::compat::json::tape::{Node, Tape};
use anyhow::{bail, Context, Result};
use std::sync::Arc;

#[derive(Clone)]
pub(super) struct Document {
    pub tape: Arc<Tape>,
    pub payload: usize,
    pub schema: usize,
}
impl Document {
    pub fn parse(raw: &[u8]) -> Result<Self> {
        let raw = crate::compat::json::repair_json(raw);
        // encoding/json.Decoder.Decode consumes one value; trailing values are
        // deliberately left unread by the original decoder.
        let (tape, _) = Tape::parse(&raw, true)
            .map_err(|error| anyhow::anyhow!("invalid Debezium JSON: {error:?}"))?;
        let payload = required(&tape, tape.root, "payload")?;
        let schema = required(&tape, tape.root, "schema")?;
        object(&tape, payload)?;
        object(&tape, schema)?;
        Ok(Self {
            tape: Arc::new(tape),
            payload,
            schema,
        })
    }
    pub fn source(&self, name: &str) -> Result<usize> {
        required(
            &self.tape,
            required(&self.tape, self.payload, "source")?,
            name,
        )
    }
    pub fn name(&self, name: &str) -> Result<&str> {
        string(&self.tape, self.source(name)?)
    }
    pub fn commit_ts(&self) -> Result<u64> {
        let text = number(&self.tape, self.source("commit_ts")?)?;
        // TiCDC logs an Int64 parsing error but still returns strconv's result:
        // zero for syntax errors, saturated int64 for range errors.
        Ok(match text.parse::<i64>() {
            Ok(value) => value,
            Err(error) => match error.kind() {
                std::num::IntErrorKind::PosOverflow => i64::MAX,
                std::num::IntErrorKind::NegOverflow => i64::MIN,
                _ => 0,
            },
        } as u64)
    }
}
pub(super) fn object(tape: &Tape, index: usize) -> Result<&[(String, usize)]> {
    match &tape.nodes[index] {
        Node::Object(values) => Ok(values),
        _ => bail!("Debezium value must be an object"),
    }
}
pub(super) fn member(tape: &Tape, index: usize, name: &str) -> Option<usize> {
    let Node::Object(values) = &tape.nodes[index] else {
        return None;
    };
    values
        .iter()
        .rev()
        .find(|(key, _)| key == name)
        .map(|(_, value)| *value)
}
pub(super) fn required(tape: &Tape, index: usize, name: &str) -> Result<usize> {
    member(tape, index, name).with_context(|| format!("missing Debezium member {name}"))
}
pub(super) fn array(tape: &Tape, index: usize) -> Result<&[usize]> {
    match &tape.nodes[index] {
        Node::Array(values) => Ok(values),
        _ => bail!("Debezium value must be an array"),
    }
}
pub(super) fn string(tape: &Tape, index: usize) -> Result<&str> {
    match &tape.nodes[index] {
        Node::String(value) => Ok(value),
        _ => bail!("Debezium value must be a string"),
    }
}
pub(super) fn boolean(tape: &Tape, index: usize) -> Result<bool> {
    match tape.nodes[index] {
        Node::Bool(value) => Ok(value),
        _ => bail!("Debezium value must be a bool"),
    }
}
pub(super) fn number(tape: &Tape, index: usize) -> Result<&str> {
    match tape.nodes[index] {
        Node::Number(..) => Ok(tape.number(index)),
        _ => bail!("Debezium value must be a JSON number"),
    }
}
pub(super) fn signed(tape: &Tape, index: usize) -> Result<i64> {
    Ok(number(tape, index)?.parse()?)
}
