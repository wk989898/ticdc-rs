use super::*;
use crate::go_json::{
    folded,
    tape::{Node, Tape},
};
use std::sync::Arc;

#[derive(Clone)]
pub(crate) enum InputValue {
    Null,
    Bool(bool),
    Number(f64),
    String(String),
    Compound(Arc<Tape>, usize),
}
impl InputValue {
    pub fn display(&self, number: impl Fn(f64) -> String) -> Result<String> {
        Ok(match self {
            Self::Null => "<nil>".into(),
            Self::Bool(v) => v.to_string(),
            Self::Number(v) => number(*v),
            Self::String(v) => v.clone(),
            Self::Compound(tape, index) => tape.display(*index, number)?,
        })
    }
}

#[derive(Default)]
struct Slice<T> {
    backing: Vec<T>,
    len: Option<usize>,
}
impl<T: Default + Clone> Slice<T> {
    fn update(
        &mut self,
        tape: &Arc<Tape>,
        index: usize,
        mut element: impl FnMut(T, usize) -> Result<T>,
    ) -> Result<()> {
        match &tape.nodes[index] {
            Node::Null => {
                self.backing.clear();
                self.len = None;
            }
            Node::Array(values) => {
                if values.is_empty() {
                    self.backing.clear();
                }
                for (at, value) in values.iter().enumerate() {
                    if at == self.backing.len() {
                        self.backing.push(T::default());
                    }
                    let previous = std::mem::take(&mut self.backing[at]);
                    self.backing[at] = element(previous, *value)?;
                }
                self.len = Some(values.len());
            }
            _ => bail!("incompatible Go JSON slice"),
        }
        Ok(())
    }
    fn finish(mut self) -> Option<Vec<T>> {
        let len = self.len?;
        self.backing.truncate(len);
        Some(self.backing)
    }
}
fn name(key: &str, expected: &str) -> bool {
    folded(key).eq(folded(expected))
}
fn string(tape: &Tape, index: usize, previous: String) -> Result<String> {
    match &tape.nodes[index] {
        Node::Null => Ok(previous),
        Node::String(v) => Ok(v.clone()),
        _ => bail!("incompatible Go JSON string"),
    }
}
fn boolean(tape: &Tape, index: usize, previous: bool) -> Result<bool> {
    match tape.nodes[index] {
        Node::Null => Ok(previous),
        Node::Bool(v) => Ok(v),
        _ => bail!("incompatible Go JSON boolean"),
    }
}
fn unsigned(tape: &Tape, index: usize, previous: u64) -> Result<u64> {
    match tape.nodes[index] {
        Node::Null => Ok(previous),
        Node::Number(..) => Ok(tape.number(index).parse()?),
        _ => bail!("incompatible Go JSON uint64"),
    }
}
fn signed(tape: &Tape, index: usize, bits: u32) -> Result<()> {
    match tape.nodes[index] {
        Node::Null => Ok(()),
        Node::Number(..) => {
            let n = tape.number(index).parse::<i64>()?;
            ensure!(
                bits == 64 || i32::try_from(n).is_ok(),
                "Go JSON integer overflow"
            );
            Ok(())
        }
        _ => bail!("incompatible Go JSON integer"),
    }
}
fn map_strings(
    tape: &Tape,
    index: usize,
    previous: &mut Option<BTreeMap<String, String>>,
) -> Result<()> {
    match &tape.nodes[index] {
        Node::Null => *previous = None,
        Node::Object(values) => {
            let map = previous.get_or_insert_with(BTreeMap::new);
            for (key, index) in values {
                map.insert(key.clone(), string(tape, *index, String::new())?);
            }
        }
        _ => bail!("incompatible Go JSON map"),
    }
    Ok(())
}
fn row(tape: &Arc<Tape>, index: usize, mut previous: Data) -> Result<Data> {
    match &tape.nodes[index] {
        Node::Null => previous.clear(),
        Node::Object(values) => {
            for (key, index) in values {
                let value = match &tape.nodes[*index] {
                    Node::Null => InputValue::Null,
                    Node::Bool(v) => InputValue::Bool(*v),
                    Node::String(v) => InputValue::String(v.clone()),
                    Node::Number(..) => InputValue::Number(tape.float(*index)?),
                    _ => {
                        tape.validate_interface(*index)?;
                        InputValue::Compound(Arc::clone(tape), *index)
                    }
                };
                previous.insert(key.clone(), value);
            }
        }
        _ => bail!("incompatible Go JSON row map"),
    }
    Ok(previous)
}
fn extension(tape: &Tape, index: usize, previous: &mut Option<Extension>) -> Result<()> {
    match &tape.nodes[index] {
        Node::Null => *previous = None,
        Node::Object(values) => {
            let ext = previous.get_or_insert_with(Extension::default);
            for (key, index) in values {
                if name(key, "commitTs") {
                    ext.commit_ts = unsigned(tape, *index, ext.commit_ts)?;
                } else if name(key, "watermarkTs") {
                    ext.watermark_ts = unsigned(tape, *index, ext.watermark_ts)?;
                } else if name(key, "onlyHandleKey") {
                    ext.only_handle_key = boolean(tape, *index, ext.only_handle_key)?;
                } else if name(key, "claimCheckLocation") {
                    ext.claim_check_location =
                        string(tape, *index, std::mem::take(&mut ext.claim_check_location))?;
                } else if name(key, "rowkey") {
                    string(tape, *index, String::new())?;
                }
            }
        }
        _ => bail!("incompatible Go JSON TiDB extension"),
    }
    Ok(())
}
pub(super) fn message(tape: Tape, enabled: bool, initialize: bool) -> Result<Message> {
    let tape = Arc::new(tape);
    let mut message = Message {
        extension_enabled: enabled,
        base_initialized: initialize,
        extension: (enabled && initialize).then(Extension::default),
        ..Default::default()
    };
    let values = match &tape.nodes[tape.root] {
        Node::Null => return Ok(message),
        Node::Object(values) => values,
        _ => bail!("incompatible Go JSON message"),
    };
    let mut keys = Slice::<String>::default();
    let mut data = Slice::<Data>::default();
    let mut old = Slice::<Data>::default();
    for (key, index) in values {
        let mut base_field = true;
        if name(key, "database") {
            message.schema = string(&tape, *index, std::mem::take(&mut message.schema))?;
        } else if name(key, "table") {
            message.table = string(&tape, *index, std::mem::take(&mut message.table))?;
        } else if name(key, "type") {
            message.event_type = string(&tape, *index, std::mem::take(&mut message.event_type))?;
        } else if name(key, "sql") {
            message.query = string(&tape, *index, std::mem::take(&mut message.query))?;
        } else if name(key, "isDdl") {
            message.ddl = boolean(&tape, *index, message.ddl)?;
        } else if name(key, "id") || name(key, "es") || name(key, "ts") {
            signed(&tape, *index, 64)?;
        } else if name(key, "sqlType") {
            match &tape.nodes[*index] {
                Node::Null => {}
                Node::Object(values) => {
                    for (_, index) in values {
                        signed(&tape, *index, 32)?;
                    }
                }
                _ => bail!("incompatible Go JSON sqlType map"),
            }
        } else if name(key, "pkNames") {
            keys.update(&tape, *index, |previous, index| {
                string(&tape, index, previous)
            })?;
        } else if name(key, "mysqlType") {
            map_strings(&tape, *index, &mut message.mysql_types)?;
        } else if name(key, "data") {
            data.update(&tape, *index, |previous, index| row(&tape, index, previous))?;
        } else if name(key, "old") {
            old.update(&tape, *index, |previous, index| row(&tape, index, previous))?;
        } else if enabled && name(key, "_tidb") {
            base_field = false;
            extension(&tape, *index, &mut message.extension)?;
        } else {
            base_field = false;
        }
        message.base_initialized |= base_field;
    }
    message.primary_keys = keys.finish();
    message.data = data.finish();
    message.old = old.finish();
    Ok(message)
}
