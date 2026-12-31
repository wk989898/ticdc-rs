//! JSON binding for the pinned API structs. The generated field
//! contract describes field types, integer widths, nullability and omission rules.
//! Semantic ReplicaConfig validation and sink/storage probes are separate steps.
use crate::compat::collections::BTreeMap;
use crate::compat::json::{folded, repair_json};
use serde::{
    de::{self, DeserializeSeed, MapAccess, SeqAccess, Visitor},
    Deserialize,
};
use serde_json::{Map, Value};
use std::{fmt, sync::OnceLock};

#[derive(Clone, Deserialize, PartialEq, Debug)]
#[serde(rename_all = "lowercase")]
enum Kind {
    Object,
    Array,
    String,
    Bool,
    Integer,
    Unsigned,
    Float,
    Duration,
    Map,
    Time,
    Walltime,
    Jsontime,
}

#[derive(Clone, Deserialize)]
struct Schema {
    kind: Kind,
    #[serde(default)]
    nullable: bool,
    #[serde(default)]
    pointer: bool,
    #[serde(default)]
    bits: u32,
    #[serde(default)]
    fields: Vec<Field>,
    element: Option<Box<Schema>>,
    #[serde(default)]
    key_bits: u32,
}
#[derive(Clone, Deserialize)]
struct Field {
    name: String,
    #[serde(default)]
    omit_empty: bool,
    schema: Schema,
}

fn contract() -> &'static (Schema, Value) {
    static CONTRACT: OnceLock<(Schema, Value)> = OnceLock::new();
    CONTRACT.get_or_init(|| {
        (
            serde_json::from_str(include_str!("preflight_config_schema.json"))
                .expect("embedded API field schema"),
            serde_json::from_str(include_str!("preflight_config_defaults.json"))
                .expect("embedded API defaults"),
        )
    })
}

pub(crate) fn replica_defaults() -> Value {
    contract().1["replica_config"].clone()
}

impl Schema {
    fn zero(&self) -> Value {
        if self.nullable {
            return Value::Null;
        }
        match self.kind {
            Kind::Object => Value::Object(
                self.fields
                    .iter()
                    .map(|f| (f.name.clone(), f.schema.zero()))
                    .collect(),
            ),
            Kind::Array => Value::Array(Vec::new()),
            Kind::String => Value::String(String::new()),
            Kind::Bool => Value::Bool(false),
            Kind::Float | Kind::Integer | Kind::Unsigned | Kind::Duration => Value::from(0),
            Kind::Time => Value::String("0001-01-01T00:00:00Z".into()),
            Kind::Walltime | Kind::Jsontime => Value::String("0001-01-01 00:00:00.000".into()),
            Kind::Map => Value::Object(Map::new()),
        }
    }

    fn project(&self, value: &mut Value) {
        match value {
            Value::Object(object) => {
                if self.kind == Kind::Map {
                    for value in object.values_mut() {
                        self.element
                            .as_ref()
                            .expect("map element schema")
                            .project(value);
                    }
                    return;
                }
                for field in &self.fields {
                    if let Some(value) = object.get_mut(&field.name) {
                        field.schema.project(value);
                        if field.omit_empty && field.schema.empty(value) {
                            object.remove(&field.name);
                        }
                    }
                }
            }
            Value::Array(elements) => {
                if let Some(schema) = &self.element {
                    for value in elements {
                        schema.project(value);
                    }
                }
            }
            _ => {}
        }
    }

    fn empty(&self, value: &Value) -> bool {
        if self.pointer {
            return value.is_null();
        }
        match value {
            Value::Null => true,
            Value::Bool(value) => !value,
            Value::Number(value) => value.as_f64() == Some(0.0),
            Value::String(value) => value.is_empty(),
            Value::Array(value) => value.is_empty(),
            Value::Object(values) => self.kind == Kind::Map && values.is_empty(),
        }
    }
}

// All declared JSON tags are ASCII. TiCDC's Unicode simple folding can additionally
// match long-s to S and Kelvin-sign to K; other non-ASCII runes cannot match them.

type Slices = BTreeMap<Vec<String>, Vec<Value>>;

fn clear_slices(slices: &mut Slices, prefix: &[String]) {
    let keys: Vec<_> = slices
        .range(prefix.to_vec()..)
        .take_while(|(path, _)| path.starts_with(prefix))
        .map(|(path, _)| path.clone())
        .collect();
    for path in keys {
        slices.remove(&path);
    }
}

struct Seed<'a, 'h> {
    schema: &'a Schema,
    previous: Value,
    path: Vec<String>,
    slices: &'h mut Slices,
}
impl<'de> DeserializeSeed<'de> for Seed<'_, '_> {
    type Value = Value;
    fn deserialize<D: de::Deserializer<'de>>(self, decoder: D) -> Result<Value, D::Error> {
        if matches!(
            self.schema.kind,
            Kind::Time | Kind::Walltime | Kind::Jsontime
        ) {
            let raw = Box::<serde_json::value::RawValue>::deserialize(decoder)?;
            if raw.get() == "null" {
                return self.visit_unit();
            }
            let style = match self.schema.kind {
                Kind::Time => crate::compat::time::Style::Standard,
                Kind::Walltime => crate::compat::time::Style::Wall,
                _ => crate::compat::time::Style::Milliseconds,
            };
            return crate::compat::time::bind(raw.get(), style)
                .map(Value::from)
                .map_err(de::Error::custom);
        }
        if matches!(self.schema.kind, Kind::Integer | Kind::Unsigned) {
            // Preserve lexical integer syntax. In particular, a signed integer accepts
            // -0 but rejects -0.0 and exponent notation; uint also rejects -0.
            let raw = Box::<serde_json::value::RawValue>::deserialize(decoder)?;
            if raw.get() == "null" {
                return self.visit_unit();
            }
            return match self.schema.kind {
                Kind::Integer => raw
                    .get()
                    .parse::<i64>()
                    .map_err(de::Error::custom)
                    .and_then(|n| self.integer(n.into())),
                Kind::Unsigned => raw
                    .get()
                    .parse::<u64>()
                    .map_err(de::Error::custom)
                    .and_then(|n| self.integer(n.into())),
                _ => unreachable!(),
            };
        }
        decoder.deserialize_any(self)
    }
}
impl Seed<'_, '_> {
    fn mismatch<E: de::Error>(&self) -> E {
        E::custom(format!(
            "incompatible JSON value for {:?}",
            self.schema.kind
        ))
    }

    fn integer<E: de::Error>(&self, number: i128) -> Result<Value, E> {
        match self.schema.kind {
            Kind::Integer
                if number >= -(1i128 << (self.schema.bits - 1))
                    && number < 1i128 << (self.schema.bits - 1) =>
            {
                Ok(Value::from(number as i64))
            }
            Kind::Unsigned if number >= 0 && number < 1i128 << self.schema.bits => {
                Ok(Value::from(number as u64))
            }
            Kind::Float | Kind::Duration => self.float(number as f64),
            _ => Err(self.mismatch()),
        }
    }

    fn float<E: de::Error>(&self, number: f64) -> Result<Value, E> {
        match self.schema.kind {
            Kind::Duration => {
                // The x86-64 float64 to int64 conversion truncates fractions and returns
                // MIN_INT64 for either overflow direction, rather than saturating.
                let ns = if !(-9_223_372_036_854_775_808.0..9_223_372_036_854_775_808.0)
                    .contains(&number)
                {
                    i64::MIN
                } else {
                    number as i64
                };
                Ok(Value::from(ns))
            }
            Kind::Float => {
                let text = if self.schema.bits == 32 {
                    (number as f32).to_string()
                } else {
                    number.to_string()
                };
                serde_json::from_str(&text).map_err(E::custom)
            }
            _ => Err(self.mismatch()),
        }
    }
}

impl<'de> Visitor<'de> for Seed<'_, '_> {
    type Value = Value;
    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{:?}", self.schema.kind)
    }

    fn visit_unit<E: de::Error>(self) -> Result<Value, E> {
        if self.schema.nullable {
            clear_slices(self.slices, &self.path);
            Ok(Value::Null)
        } else if matches!(self.schema.kind, Kind::Duration | Kind::Jsontime) {
            Err(self.mismatch())
        } else {
            Ok(self.previous)
        } // encoding/json leaves non-pointer scalars and structs unchanged on null.
    }
    fn visit_bool<E: de::Error>(self, value: bool) -> Result<Value, E> {
        if self.schema.kind == Kind::Bool {
            Ok(Value::Bool(value))
        } else {
            Err(self.mismatch())
        }
    }
    fn visit_i64<E: de::Error>(self, value: i64) -> Result<Value, E> {
        self.integer(value.into())
    }
    fn visit_u64<E: de::Error>(self, value: u64) -> Result<Value, E> {
        self.integer(value.into())
    }
    fn visit_f64<E: de::Error>(self, value: f64) -> Result<Value, E> {
        self.float(value)
    }
    fn visit_str<E: de::Error>(self, value: &str) -> Result<Value, E> {
        match self.schema.kind {
            Kind::String => Ok(Value::String(value.into())),
            Kind::Duration => parse_duration(value).map(Value::from).map_err(E::custom),
            _ => Err(self.mismatch()),
        }
    }

    fn visit_map<M: MapAccess<'de>>(self, mut entries: M) -> Result<Value, M::Error> {
        if self.schema.kind == Kind::Map {
            let mut values = match self.previous {
                Value::Object(values) => values,
                _ => Map::new(),
            };
            let schema = self.schema.element.as_ref().expect("map element schema");
            while let Some(name) = entries.next_key::<String>()? {
                let key: i64 = name.parse().map_err(de::Error::custom)?;
                if self.schema.key_bits < 64
                    && !(-(1i64 << (self.schema.key_bits - 1))
                        ..(1i64 << (self.schema.key_bits - 1)))
                        .contains(&key)
                {
                    return Err(de::Error::custom("map key overflows integer type"));
                }
                let name = key.to_string();
                let mut path = self.path.clone();
                path.push(name.clone());
                clear_slices(self.slices, &path);
                let value = entries.next_value_seed(Seed {
                    schema,
                    previous: schema.zero(),
                    path,
                    slices: &mut *self.slices,
                })?;
                values.insert(name, value);
            }
            return Ok(Value::Object(values));
        }
        if self.schema.kind != Kind::Object {
            return Err(self.mismatch());
        }
        let mut values = match self.previous {
            Value::Object(values) => values,
            _ => Map::new(),
        };
        for field in &self.schema.fields {
            values
                .entry(field.name.clone())
                .or_insert_with(|| field.schema.zero());
        }
        while let Some(name) = entries.next_key::<String>()? {
            // Keep the old stored spelling readable across rolling upgrades.
            let name = if self.path.last().is_some_and(|p| p == "sink") {
                match name.to_ascii_lowercase().as_str() {
                    "advance_timeout_in_sec" => "advance_timeout".to_owned(),
                    "send_all_bootstrap_at_start" => "send-all-bootstrap-at-start".to_owned(),
                    _ => name,
                }
            } else {
                name
            };
            let field = self
                .schema
                .fields
                .iter()
                .find(|f| f.name == name)
                .or_else(|| {
                    self.schema
                        .fields
                        .iter()
                        .find(|f| folded(&f.name).eq(folded(&name)))
                });
            match field {
                Some(field) => {
                    let previous = values
                        .remove(&field.name)
                        .unwrap_or_else(|| field.schema.zero());
                    let mut path = self.path.clone();
                    path.push(field.name.clone());
                    let value = entries.next_value_seed(Seed {
                        schema: &field.schema,
                        previous,
                        path,
                        slices: &mut *self.slices,
                    })?;
                    values.insert(field.name.clone(), value);
                }
                None => {
                    let raw = entries.next_value::<&serde_json::value::RawValue>()?;
                    if !valid_depth(raw.get().as_bytes(), self.path.len() + 1) {
                        return Err(de::Error::custom("exceeded JSON maximum nesting depth"));
                    }
                }
            }
        }
        Ok(Value::Object(values))
    }

    fn visit_seq<S: SeqAccess<'de>>(self, mut elements: S) -> Result<Value, S::Error> {
        if self.schema.kind != Kind::Array {
            return Err(self.mismatch());
        }
        let schema = self.schema.element.as_ref().expect("array element schema");
        // encoding/json resets a slice's length while reusing its backing
        // storage. A null scalar therefore retains the old slot, including
        // slots beyond a length shortened by an earlier duplicate field.
        let mut backing = self
            .slices
            .remove(&self.path)
            .unwrap_or_else(|| match self.previous {
                Value::Array(values) => values,
                _ => Vec::new(),
            });
        let mut len = 0;
        loop {
            let mut path = self.path.clone();
            path.push(len.to_string());
            let next = elements.next_element_seed(Seed {
                schema,
                previous: backing.get(len).cloned().unwrap_or_else(|| schema.zero()),
                path,
                slices: &mut *self.slices,
            })?;
            let Some(value) = next else {
                break;
            };
            if len < backing.len() {
                backing[len] = value;
            } else {
                backing.push(value);
            }
            len += 1;
        }
        let values = backing[..len].to_vec();
        if len == 0 {
            clear_slices(self.slices, &self.path);
        } else {
            self.slices.insert(self.path, backing);
        }
        Ok(Value::Array(values))
    }
}

pub(crate) fn parse_duration(original: &str) -> Result<i64, &'static str> {
    let invalid = "invalid duration";
    let (negative, mut text) = match original.as_bytes().first() {
        Some(b'-') => (true, &original[1..]),
        Some(b'+') => (false, &original[1..]),
        _ => (false, original),
    };
    if text == "0" {
        return Ok(0);
    }
    if text.is_empty() {
        return Err(invalid);
    }
    let limit = 1u64 << 63;
    let mut total = 0u64;
    while !text.is_empty() {
        let before = text.len();
        let mut whole = 0u64;
        while let Some(digit) = text.as_bytes().first().filter(|c| c.is_ascii_digit()) {
            whole = whole
                .checked_mul(10)
                .and_then(|v| v.checked_add((*digit - b'0').into()))
                .filter(|v| *v <= limit)
                .ok_or(invalid)?;
            text = &text[1..];
        }
        let pre = before != text.len();
        let mut fraction = 0u64;
        let mut scale = 1.0f64;
        let mut post = false;
        if let Some(rest) = text.strip_prefix('.') {
            text = rest;
            let mut overflow = false;
            while let Some(digit) = text.as_bytes().first().filter(|c| c.is_ascii_digit()) {
                post = true;
                if !overflow {
                    if fraction > i64::MAX as u64 / 10 {
                        overflow = true;
                    } else {
                        let next = fraction * 10 + u64::from(*digit - b'0');
                        if next > limit {
                            overflow = true;
                        } else {
                            fraction = next;
                            scale *= 10.0;
                        }
                    }
                }
                text = &text[1..];
            }
        }
        if !pre && !post {
            return Err(invalid);
        }
        let end = text
            .bytes()
            .position(|c| c.is_ascii_digit() || c == b'.')
            .unwrap_or(text.len());
        let unit = match &text[..end] {
            "ns" => 1,
            "us" | "µs" | "μs" => 1_000,
            "ms" => 1_000_000,
            "s" => 1_000_000_000,
            "m" => 60_000_000_000,
            "h" => 3_600_000_000_000,
            _ => return Err(invalid),
        };
        text = &text[end..];
        let value = whole
            .checked_mul(unit)
            .filter(|v| *v <= limit)
            .ok_or(invalid)?
            .checked_add((fraction as f64 * (unit as f64 / scale)) as u64)
            .filter(|v| *v <= limit)
            .ok_or(invalid)?;
        // Preserve time.ParseDuration's uint64 accumulation, including its
        // observable wrap when two exactly-2^63 components sum to zero.
        total = total.wrapping_add(value);
        if total > limit {
            return Err(invalid);
        }
    }
    if negative {
        Ok((total as i64).wrapping_neg())
    } else {
        i64::try_from(total).map_err(|_| invalid)
    }
}

fn valid_depth(raw: &[u8], mut depth: usize) -> bool {
    let mut quoted = false;
    let mut offset = 0;
    while offset < raw.len() {
        match raw[offset] {
            b'"' => quoted = !quoted,
            b'\\' if quoted => offset += 1,
            b'[' | b'{' if !quoted => {
                depth += 1;
                if depth > 10_000 {
                    return false;
                }
            }
            b']' | b'}' if !quoted => depth -= 1,
            _ => {}
        }
        offset += 1;
    }
    true
}

pub(crate) fn bind(raw: &[u8]) -> Result<Value, serde_json::Error> {
    let (schema, defaults) = contract();
    bind_seed(raw, schema, defaults, false)
}

/// UpdateChangefeed binds into an existing zero-value struct, unlike create /
/// preflight's pointer initialized with GetDefaultReplicaConfig. Root null is a
/// no-op; an omitted replica_config stays nil and means preserve stored config.
pub(crate) fn bind_update(raw: &[u8]) -> Result<Value, serde_json::Error> {
    static UPDATE: OnceLock<(Schema, Value)> = OnceLock::new();
    let (schema, defaults) = UPDATE.get_or_init(|| {
        let mut schema = contract().0.clone();
        schema.nullable = false;
        schema.pointer = false;
        let defaults = schema.zero();
        (schema, defaults)
    });
    bind_seed(raw, schema, defaults, false)
}

/// A v2 PUT that includes replica_config decodes it into the stored API
/// configuration. Only use this after bind_update established its presence:
/// omitting the object entirely must not trigger a configuration update.
pub(crate) fn updated_replica(raw: &[u8], previous: &Value) -> Result<Value, serde_json::Error> {
    let defaults = serde_json::json!({"replica_config": previous});
    Ok(bind_seed(raw, &contract().0, &defaults, false)?["replica_config"].take())
}

pub(crate) fn bind_redact(raw: &[u8]) -> Result<Value, serde_json::Error> {
    static SCHEMA: OnceLock<Schema> = OnceLock::new();
    let schema = SCHEMA.get_or_init(|| {
        serde_json::from_str(r#"{"kind":"object","nullable":true,"pointer":true,"fields":[{"name":"redact_info_log","schema":{"kind":"string"}}]}"#)
            .expect("native RedactModeReq schema")
    });
    bind_seed(
        raw,
        schema,
        &serde_json::json!({"redact_info_log":""}),
        false,
    )
}

pub(crate) fn bind_log(raw: &[u8]) -> Result<Value, serde_json::Error> {
    static SCHEMA: OnceLock<Schema> = OnceLock::new();
    let schema = SCHEMA.get_or_init(|| {
        serde_json::from_str(r#"{"kind":"object","nullable":true,"pointer":true,"fields":[{"name":"log_level","schema":{"kind":"string"}}]}"#)
            .expect("native LogLevelReq schema")
    });
    bind_seed(raw, schema, &serde_json::json!({"log_level":"info"}), false)
}

pub(crate) fn bind_capture_drain(raw: &[u8]) -> Result<Value, serde_json::Error> {
    static SCHEMA: OnceLock<Schema> = OnceLock::new();
    let schema = SCHEMA.get_or_init(|| {
        serde_json::from_str(r#"{"kind":"object","nullable":false,"pointer":false,"fields":[{"name":"capture_id","schema":{"kind":"string"}}]}"#)
            .expect("native drainCaptureRequest schema")
    });
    bind_seed(raw, schema, &serde_json::json!({"capture_id":""}), false)
}

pub(crate) fn bind_resume(raw: &[u8]) -> Result<Value, serde_json::Error> {
    static RESUME: OnceLock<(Schema, Value)> = OnceLock::new();
    let (schema, defaults) = RESUME.get_or_init(|| {
        let mut schema = contract().0.clone();
        schema.nullable = false;
        schema.pointer = false;
        schema.fields.retain(|f| {
            matches!(
                f.name.as_str(),
                "pd_addrs" | "ca_path" | "cert_path" | "key_path" | "cert_allowed_cn"
            )
        });
        schema.fields.push(Field {
            name: "overwrite_checkpoint_ts".into(),
            omit_empty: false,
            schema: Schema {
                kind: Kind::Unsigned,
                nullable: false,
                pointer: false,
                bits: 64,
                fields: vec![],
                element: None,
                key_bits: 0,
            },
        });
        let zero = schema.zero();
        (schema, zero)
    });
    bind_seed(raw, schema, defaults, true)
}

fn upstream_schema() -> Schema {
    let mut schema = contract().0.clone();
    schema.nullable = false;
    schema.pointer = false;
    schema.fields.retain(|f| {
        matches!(
            f.name.as_str(),
            "pd_addrs" | "ca_path" | "cert_path" | "key_path" | "cert_allowed_cn"
        )
    });
    schema
}
pub(crate) fn bind_upstream(raw: &[u8]) -> Result<Value, serde_json::Error> {
    static SCHEMA: OnceLock<(Schema, Value)> = OnceLock::new();
    let (schema, zero) = SCHEMA.get_or_init(|| {
        let mut schema = upstream_schema();
        schema.fields.push(Field {
            name: "id".into(),
            omit_empty: false,
            schema: Schema {
                kind: Kind::Unsigned,
                nullable: false,
                pointer: false,
                bits: 64,
                fields: vec![],
                element: None,
                key_bits: 0,
            },
        });
        let zero = schema.zero();
        (schema, zero)
    });
    bind_seed(raw, schema, zero, false)
}
pub(crate) fn bind_unsafe_lock(raw: &[u8]) -> Result<Value, serde_json::Error> {
    static SCHEMA: OnceLock<(Schema, Value)> = OnceLock::new();
    let (schema, zero) = SCHEMA.get_or_init(|| {
        let mut schema = upstream_schema();
        for name in ["region_id", "ts"] {
            schema.fields.push(Field {
                name: name.into(),
                omit_empty: true,
                schema: Schema {
                    kind: Kind::Unsigned,
                    nullable: false,
                    pointer: false,
                    bits: 64,
                    fields: vec![],
                    element: None,
                    key_bits: 0,
                },
            });
        }
        let zero = schema.zero();
        (schema, zero)
    });
    bind_seed(raw, schema, zero, false)
}

fn bind_seed(
    raw: &[u8],
    schema: &Schema,
    defaults: &Value,
    require_end: bool,
) -> Result<Value, serde_json::Error> {
    let repaired = repair_json(raw);
    let mut decoder = serde_json::Deserializer::from_slice(&repaired);
    let mut value = Seed {
        schema,
        previous: defaults.clone(),
        path: Vec::new(),
        slices: &mut Slices::new(),
    }
    .deserialize(&mut decoder)?;
    if require_end {
        decoder.end()?;
    }
    // Gin decodes exactly one top-level value, even when more data follows it.
    schema.project(&mut value);
    Ok(value)
}

pub(crate) fn bind_capture(raw: &[u8]) -> Result<Value, serde_json::Error> {
    static SCHEMA: OnceLock<Schema> = OnceLock::new();
    let schema = SCHEMA.get_or_init(|| Schema {
        kind: Kind::Object,
        nullable: false,
        pointer: false,
        bits: 0,
        element: None,
        key_bits: 0,
        fields: [
            ("id", Kind::String, 0),
            ("address", Kind::String, 0),
            ("version", Kind::String, 0),
            ("git-hash", Kind::String, 0),
            ("deploy-path", Kind::String, 0),
            ("start-timestamp", Kind::Integer, 64),
            ("is-new-arch", Kind::Bool, 0),
        ]
        .into_iter()
        .map(|(name, kind, bits)| Field {
            name: name.into(),
            omit_empty: false,
            schema: Schema {
                kind,
                nullable: false,
                pointer: false,
                bits,
                fields: vec![],
                element: None,
                key_bits: 0,
            },
        })
        .collect(),
    });
    bind_seed(raw, schema, &schema.zero(), true)
}

pub(crate) fn bind_failpoint(raw: &[u8]) -> Result<Value, serde_json::Error> {
    static SCHEMA: OnceLock<Schema> = OnceLock::new();
    let schema = SCHEMA.get_or_init(|| Schema {
        kind: Kind::Object,
        nullable: false,
        pointer: false,
        bits: 0,
        element: None,
        key_bits: 0,
        fields: ["name", "expr"]
            .into_iter()
            .map(|name| Field {
                name: name.into(),
                omit_empty: false,
                schema: Schema {
                    kind: Kind::String,
                    nullable: false,
                    pointer: false,
                    bits: 0,
                    fields: vec![],
                    element: None,
                    key_bits: 0,
                },
            })
            .collect(),
    });
    bind_seed(raw, schema, &schema.zero(), false)
}

pub(crate) fn bind_cli(raw: &[u8], detail: bool) -> Result<Value, serde_json::Error> {
    static SCHEMAS: OnceLock<BTreeMap<String, Schema>> = OnceLock::new();
    let schemas = SCHEMAS.get_or_init(|| {
        serde_json::from_str(include_str!("cli_output_schema.json"))
            .expect("reference CLI API input schema")
    });
    let schema = &schemas[if detail { "detail" } else { "list" }];
    bind_seed(raw, schema, &schema.zero(), true)
}

#[cfg(test)]
mod tests {
    #[test]
    fn current_replica_options_survive_create_update_and_toml() {
        let fields = serde_json::json!({
            "performance_mode":"low-latency","enable_active_active": false,
            "active_active_progress_interval":1800000000000_i64,"active_active_sync_stats_interval":60000000000_i64,
            "consistent":{"spool_disk_quota":4294967296_i64},
            "sink":{"mysql_config":{"async_ddl_timeout":"3m"},
            "kafka_config":{"aws_msk_iam":{"region":"test","role_arn":"arn","role_session_name":"role","external_id":"id"},"sasl_oauth_ca":"cert","sasl_oauth_provider":"default"},
            "debezium":{"include_start_ts":true},"advance_timeout_in_sec":181,"send_all_bootstrap_at_start":true}
        });
        let raw = serde_json::to_vec(&serde_json::json!({"replica_config":fields})).unwrap();
        let toml = crate::native_toml::replica(
            r#"
performance-mode = "low-latency"
enable-active-active = false
active-active-progress-interval = "30m"
active-active-sync-stats-interval = "1m"
[consistent]
spool-disk-quota = 4294967296
[sink]
advance-timeout-in-sec = 181
send-all-bootstrap-at-start = true
[sink.mysql-config]
async-ddl-timeout = "3m"
[sink.debezium]
include-start-ts = true
[sink.kafka-config]
sasl-oauth-ca = "cert"
sasl-oauth-provider = "default"
[sink.kafka-config.aws-msk-iam]
region = "test"
role-arn = "arn"
role-session-name = "role"
external-id = "id"
"#,
        )
        .unwrap();
        let expected = &bind_update(&raw).unwrap()["replica_config"];
        for cfg in [
            &bind(&raw).unwrap()["replica_config"],
            expected,
            &updated_replica(&raw, &replica_defaults()).unwrap(),
            &toml,
        ] {
            for key in [
                "enable_active_active",
                "performance_mode",
                "active_active_progress_interval",
                "active_active_sync_stats_interval",
            ] {
                assert_eq!(cfg[key], fields[key], "{key}");
            }
            assert_eq!(cfg["consistent"]["spool_disk_quota"], 4294967296_i64);
            let sink = &cfg["sink"];
            assert_eq!(sink["advance_timeout"], 181);
            assert_eq!(sink["send-all-bootstrap-at-start"], true);
            assert_eq!(sink["mysql_config"]["async_ddl_timeout"], "3m");
            assert_eq!(sink["debezium"]["include_start_ts"], true);
            for key in ["aws_msk_iam", "sasl_oauth_ca", "sasl_oauth_provider"] {
                assert_eq!(
                    sink["kafka_config"][key],
                    fields["sink"]["kafka_config"][key]
                );
            }
        }
    }

    #[test]
    fn redact_request_uses_native_string_and_null_binding() {
        for (input, expected) in [
            (br#"{}"#.as_slice(), ""),
            (br#"{"redact_info_log":null}"#.as_slice(), ""),
            (
                br#"{"REDACT_INFO_LOG":"on","redact_info_log":"marker"} {}"#.as_slice(),
                "marker",
            ),
        ] {
            assert_eq!(
                super::bind_redact(input).unwrap()["redact_info_log"],
                expected
            );
        }
        assert!(super::bind_redact(br#"{"redact_info_log":true}"#).is_err());
        assert!(super::bind_redact(br#"{"redact_info_log":1}"#).is_err());
        assert!(super::bind_redact(b"null").unwrap()["redact_info_log"].is_null());
    }

    use super::*;

    #[test]
    fn native_log_binding_preserves_defaults_null_case_and_duplicate_order() {
        for raw in [
            br#"{}"#.as_slice(),
            br#"{"log_level":null}"#,
            br#"{"unknown":true}"#,
        ] {
            assert_eq!(
                bind_log(raw).unwrap(),
                serde_json::json!({"log_level":"info"})
            );
        }
        assert_eq!(
            bind_log(br#"{"LOG_LEVEL":"warn","log_level":"debug"} {}"#).unwrap(),
            serde_json::json!({"log_level":"debug"})
        );
        assert_eq!(bind_log(b"null").unwrap(), Value::Null);
        for raw in [
            b"".as_slice(),
            b"[]",
            br#"{"log_level":1}"#,
            br#"{"log_level":true}"#,
            br#"{"log_level":{}}"#,
        ] {
            assert!(bind_log(raw).is_err());
        }
    }

    #[test]
    fn native_resume_binding_uses_zero_values_and_rejects_trailing_json() {
        let cases: Value = serde_json::from_str(include_str!(
            "../../tests/fixtures/resume-binding-native.json"
        ))
        .unwrap();
        assert_eq!(cases.as_array().unwrap().len(), 439);
        for case in cases.as_array().unwrap() {
            let raw: Vec<u8> = if let Some(h) = case["raw_hex"].as_str() {
                (0..h.len())
                    .step_by(2)
                    .map(|i| u8::from_str_radix(&h[i..i + 2], 16).unwrap())
                    .collect()
            } else {
                case["raw"].as_str().unwrap().as_bytes().to_vec()
            };
            let actual = bind_resume(&raw);
            if case["error"].is_string() {
                assert!(actual.is_err(), "{}: {actual:?}", case["raw"]);
            } else {
                assert_eq!(actual.unwrap(), case["bound"], "{}", case["raw"]);
            }
        }
    }

    #[test]
    fn native_v858_update_zero_value_binding_outcomes() {
        let cases: Value = serde_json::from_str(include_str!(
            "../../tests/fixtures/update-binding-native.json"
        ))
        .unwrap();
        assert_eq!(cases.as_array().unwrap().len(), 2555);
        for case in cases.as_array().unwrap() {
            let raw = case["raw"].as_str().unwrap();
            let bytes = match case["raw_hex"].as_str() {
                Some(hex) => (0..hex.len())
                    .step_by(2)
                    .map(|i| u8::from_str_radix(&hex[i..i + 2], 16).unwrap())
                    .collect(),
                None => raw.as_bytes().to_vec(),
            };
            let actual = bind_update(&bytes);
            assert_eq!(
                actual.is_ok(),
                case["stage"] == "valid",
                "{}: {actual:?}",
                case["name"]
            );
            if let Ok(value) = actual {
                assert_eq!(value, case["bound"], "{}", case["name"]);
            }
        }
    }

    #[test]
    fn native_v858_json_binding_outcomes() {
        let cases: Value = serde_json::from_str(include_str!(
            "../../tests/fixtures/config-binding-native.json"
        ))
        .unwrap();
        assert_eq!(cases.as_array().unwrap().len(), 2548);
        let mut failures = Vec::new();
        for case in cases.as_array().unwrap() {
            let raw = case["raw"].as_str().unwrap();
            let bytes: Vec<u8> = match case["raw_hex"].as_str() {
                Some(hex) => (0..hex.len())
                    .step_by(2)
                    .map(|i| u8::from_str_radix(&hex[i..i + 2], 16).unwrap())
                    .collect(),
                None => raw.as_bytes().to_vec(),
            };
            let actual = bind(&bytes);
            let valid = case["stage"] == "valid";
            if actual.is_ok() != valid {
                failures.push(format!(
                    "{}: expected {}, got {:?}",
                    case["name"], case["stage"], actual
                ));
            } else if let Ok(value) = actual {
                let mut expected = contract().1.clone();
                for op in case["bound_delta"].as_array().unwrap() {
                    let path = op["path"].as_str().unwrap();
                    if path.is_empty() {
                        expected = op["value"].clone();
                        continue;
                    }
                    let (parent, name) = path.rsplit_once('/').unwrap();
                    let name = name.replace("~1", "/").replace("~0", "~");
                    let object = expected
                        .pointer_mut(parent)
                        .unwrap()
                        .as_object_mut()
                        .unwrap();
                    if op["op"] == "remove" {
                        object.remove(&name);
                    } else {
                        object.insert(name, op["value"].clone());
                    }
                }
                if value != expected {
                    failures.push(format!(
                        "{}: bound JSON mismatch\nactual={}\nnative={}",
                        case["name"], value, expected
                    ));
                }
            }
        }
        assert!(
            failures.is_empty(),
            "{} binding mismatches:\n{}",
            failures.len(),
            failures
                .iter()
                .take(12)
                .cloned()
                .collect::<Vec<_>>()
                .join("\n")
        );
        println!(
            "matched {} native HTTP JSON binding outcomes",
            cases.as_array().unwrap().len()
        );
    }
}
