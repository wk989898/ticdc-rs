//! Iterative JSON syntax tape: preserve duplicate members and number lexemes
//! without a recursive value tree or recursive destruction at TiCDC's depth limit.
use crate::compat::collections::BTreeMap;
use anyhow::{ensure, Result};

pub(crate) enum Node {
    Null,
    Bool(bool),
    Number(usize, usize),
    String(String),
    Array(Vec<usize>),
    Object(Vec<(String, usize)>),
}
pub(crate) struct Tape {
    raw: Vec<u8>,
    pub nodes: Vec<Node>,
    pub root: usize,
}
#[derive(Debug)]
pub(crate) enum ScanError {
    More,
    Syntax(String),
}
type Scan<T> = std::result::Result<T, ScanError>;
struct Frame {
    node: usize,
    state: u8,
    key: Option<String>,
}
struct Parser<'a> {
    raw: &'a [u8],
    at: usize,
    nodes: Vec<Node>,
    stack: Vec<Frame>,
    root: Option<usize>,
    eof: bool,
}

impl Tape {
    pub fn parse(raw: &[u8], eof: bool) -> Scan<(Self, usize)> {
        let mut p = Parser {
            raw,
            at: 0,
            nodes: Vec::new(),
            stack: Vec::new(),
            root: None,
            eof,
        };
        loop {
            if p.stack.is_empty() {
                if let Some(root) = p.root {
                    return Ok((
                        Self {
                            raw: raw[..p.at].to_vec(),
                            nodes: p.nodes,
                            root,
                        },
                        p.at,
                    ));
                }
            }
            p.space();
            if p.stack.is_empty() {
                p.value()?;
                continue;
            }
            let top = p.stack.len() - 1;
            let frame = &p.stack[top];
            let object = matches!(p.nodes[frame.node], Node::Object(_));
            let state = frame.state;
            let Some(&byte) = p.raw.get(p.at) else {
                return Err(ScanError::More);
            };
            if object {
                match state {
                    0 | 1 => {
                        if state == 0 && byte == b'}' {
                            p.at += 1;
                            p.stack.pop();
                            continue;
                        }
                        if byte != b'"' {
                            return p.bad("expected object member name");
                        }
                        let key = p.string()?;
                        p.stack[top].key = Some(key);
                        p.stack[top].state = 2;
                    }
                    2 => {
                        if byte != b':' {
                            return p.bad("expected colon");
                        };
                        p.at += 1;
                        p.stack[top].state = 3;
                    }
                    3 => {
                        p.value()?;
                    }
                    _ => match byte {
                        b',' => {
                            p.at += 1;
                            p.stack[top].state = 1
                        }
                        b'}' => {
                            p.at += 1;
                            p.stack.pop();
                        }
                        _ => return p.bad("expected object delimiter"),
                    },
                }
            } else {
                match state {
                    0 | 1 => {
                        if state == 0 && byte == b']' {
                            p.at += 1;
                            p.stack.pop();
                            continue;
                        }
                        p.value()?;
                    }
                    _ => match byte {
                        b',' => {
                            p.at += 1;
                            p.stack[top].state = 1
                        }
                        b']' => {
                            p.at += 1;
                            p.stack.pop();
                        }
                        _ => return p.bad("expected array delimiter"),
                    },
                }
            }
        }
    }
    pub fn number(&self, index: usize) -> &str {
        let Node::Number(start, end) = self.nodes[index] else {
            panic!("JSON tape number")
        };
        std::str::from_utf8(&self.raw[start..end]).expect("ASCII number lexeme")
    }
    pub fn float(&self, index: usize) -> Result<f64> {
        let value = self.number(index).parse::<f64>()?;
        ensure!(value.is_finite(), "JSON number overflows float64");
        Ok(value)
    }
    pub fn validate_interface(&self, index: usize) -> Result<()> {
        let mut pending = vec![index];
        while let Some(index) = pending.pop() {
            match &self.nodes[index] {
                Node::Number(..) => {
                    self.float(index)?;
                }
                Node::Array(values) => pending.extend(values),
                Node::Object(values) => pending.extend(values.iter().map(|(_, v)| v)),
                _ => {}
            }
        }
        Ok(())
    }
    pub fn display(&self, index: usize, number: impl Fn(f64) -> String) -> Result<String> {
        enum Emit<'a> {
            Value(usize),
            Text(&'a str),
        }
        let mut stack = vec![Emit::Value(index)];
        let mut out = String::new();
        while let Some(next) = stack.pop() {
            match next {
                Emit::Text(text) => out.push_str(text),
                Emit::Value(index) => match &self.nodes[index] {
                    Node::Null => out.push_str("<nil>"),
                    Node::Bool(value) => out.push_str(if *value { "true" } else { "false" }),
                    Node::Number(..) => out.push_str(&number(self.float(index)?)),
                    Node::String(value) => out.push_str(value),
                    Node::Array(values) => {
                        out.push('[');
                        stack.push(Emit::Text("]"));
                        for (at, value) in values.iter().enumerate().rev() {
                            stack.push(Emit::Value(*value));
                            if at > 0 {
                                stack.push(Emit::Text(" "));
                            }
                        }
                    }
                    Node::Object(values) => {
                        out.push_str("map[");
                        stack.push(Emit::Text("]"));
                        let values: BTreeMap<_, _> =
                            values.iter().map(|(k, v)| (k.as_str(), *v)).collect();
                        for (at, (key, value)) in values.into_iter().enumerate().rev() {
                            stack.push(Emit::Value(value));
                            stack.push(Emit::Text(":"));
                            stack.push(Emit::Text(key));
                            if at > 0 {
                                stack.push(Emit::Text(" "));
                            }
                        }
                    }
                },
            }
        }
        Ok(out)
    }
}
impl Parser<'_> {
    fn bad<T>(&self, message: &str) -> Scan<T> {
        Err(ScanError::Syntax(format!("{message} at byte {}", self.at)))
    }
    fn space(&mut self) {
        while self
            .raw
            .get(self.at)
            .is_some_and(|b| matches!(b, b' ' | b'\t' | b'\r' | b'\n'))
        {
            self.at += 1
        }
    }
    fn string(&mut self) -> Scan<String> {
        let start = self.at;
        self.at += 1;
        loop {
            let Some(&byte) = self.raw.get(self.at) else {
                return Err(ScanError::More);
            };
            match byte {
                b'"' => {
                    self.at += 1;
                    let fixed = super::repair_json(&self.raw[start..self.at]);
                    return serde_json::from_slice(&fixed)
                        .map_err(|e| ScanError::Syntax(e.to_string()));
                }
                0..=31 => return self.bad("unescaped control character"),
                b'\\' => {
                    let Some(&escape) = self.raw.get(self.at + 1) else {
                        return Err(ScanError::More);
                    };
                    if escape == b'u' {
                        for at in self.at + 2..self.at + 6 {
                            let Some(byte) = self.raw.get(at) else {
                                return Err(ScanError::More);
                            };
                            if !byte.is_ascii_hexdigit() {
                                return self.bad("invalid Unicode escape");
                            }
                        }
                        self.at += 6;
                    } else if matches!(
                        escape,
                        b'"' | b'\\' | b'/' | b'b' | b'f' | b'n' | b'r' | b't'
                    ) {
                        self.at += 2
                    } else {
                        return self.bad("invalid string escape");
                    }
                }
                _ => self.at += 1,
            }
        }
    }
    fn value(&mut self) -> Scan<()> {
        let Some(&byte) = self.raw.get(self.at) else {
            return Err(ScanError::More);
        };
        let (node, container) = match byte {
            b'{' => {
                self.at += 1;
                (Node::Object(Vec::new()), true)
            }
            b'[' => {
                self.at += 1;
                (Node::Array(Vec::new()), true)
            }
            b'"' => (Node::String(self.string()?), false),
            b't' | b'f' | b'n' => {
                let literal: &[u8] = match byte {
                    b't' => b"true",
                    b'f' => b"false",
                    _ => b"null",
                };
                for (i, expected) in literal.iter().enumerate() {
                    match self.raw.get(self.at + i) {
                        None => return Err(ScanError::More),
                        Some(actual) if actual != expected => return self.bad("invalid literal"),
                        _ => {}
                    }
                }
                self.at += literal.len();
                (
                    match byte {
                        b't' => Node::Bool(true),
                        b'f' => Node::Bool(false),
                        _ => Node::Null,
                    },
                    false,
                )
            }
            b'-' | b'0'..=b'9' => {
                let start = self.at;
                if byte == b'-' {
                    self.at += 1
                }
                match self.raw.get(self.at) {
                    None => return Err(ScanError::More),
                    Some(b'0') => self.at += 1,
                    Some(b'1'..=b'9') => {
                        while self.raw.get(self.at).is_some_and(u8::is_ascii_digit) {
                            self.at += 1
                        }
                    }
                    _ => return self.bad("invalid number"),
                }
                if self.raw.get(self.at) == Some(&b'.') {
                    self.at += 1;
                    self.digits()?;
                }
                if self
                    .raw
                    .get(self.at)
                    .is_some_and(|b| matches!(b, b'e' | b'E'))
                {
                    self.at += 1;
                    if self
                        .raw
                        .get(self.at)
                        .is_some_and(|b| matches!(b, b'+' | b'-'))
                    {
                        self.at += 1;
                    }
                    self.digits()?;
                }
                (Node::Number(start, self.at), false)
            }
            _ => return self.bad("invalid JSON value"),
        };
        if !container && self.stack.is_empty() && self.at == self.raw.len() && !self.eof {
            return Err(ScanError::More);
        }
        let id = self.nodes.len();
        self.nodes.push(node);
        if let Some(parent) = self.stack.last_mut() {
            match &mut self.nodes[parent.node] {
                Node::Object(values) => values.push((parent.key.take().expect("object key"), id)),
                Node::Array(values) => values.push(id),
                _ => unreachable!(),
            };
            parent.state = 4;
        } else {
            self.root = Some(id)
        }
        if container {
            if self.stack.len() >= 10_000 {
                return self.bad("exceeded JSON maximum nesting depth");
            };
            self.stack.push(Frame {
                node: id,
                state: 0,
                key: None,
            });
        }
        Ok(())
    }
    fn digits(&mut self) -> Scan<()> {
        match self.raw.get(self.at) {
            None => return Err(ScanError::More),
            Some(b'0'..=b'9') => {}
            _ => return self.bad("invalid number digit"),
        }
        while self.raw.get(self.at).is_some_and(u8::is_ascii_digit) {
            self.at += 1
        }
        Ok(())
    }
}
