//! Debezium envelopes with captured lazy DML payloads and native TiDB metadata.
use super::Config;
use crate::go_json::tape::Node;
use crate::open::decoder::Tables;
pub use crate::open::decoder::{Blocked, DateTime, MessageType, RowKind, Scalar, SharedTables};
use anyhow::{bail, ensure, Context, Result};
use serde::Serialize;
use serde_json::Value;

mod command;
mod schema;
mod value;
mod wire;
pub(crate) use command::command;

pub struct Decoder {
    next: Option<(wire::Document, wire::Document)>,
    config: Config,
    zone: chrono_tz::Tz,
    index: usize,
    tables: SharedTables,
    limit: usize,
}
#[cfg_attr(
    not(test),
    expect(dead_code, reason = "lazy metadata is checked by decoder tests")
)]
pub struct DmlMessage {
    pub table_id: i64,
    pub schema: String,
    pub table: String,
    pub commit_ts: u64,
    pub kind: RowKind,
    key: wire::Document,
    value: wire::Document,
    zone: chrono_tz::Tz,
    tables: SharedTables,
}
#[derive(Debug, Serialize)]
pub struct Column {
    pub name: String,
    pub mysql_type: u64,
    pub flags: u64,
    pub handle_key: bool,
    pub value: Scalar,
    /// Go's BinaryLiteral retains its byte width independently of FieldType.Flen.
    pub bit_literal: Option<Vec<u8>>,
    /// Native value precision can differ from the synthetic column precision.
    pub time_fsp: Option<u8>,
    /// Duration arithmetic wraps in nanoseconds before native chunk storage.
    pub duration_nanos: Option<i64>,
}
pub struct DmlEvent {
    pub table_id: i64,
    pub schema: String,
    pub table: String,
    pub start_ts: u64,
    pub commit_ts: u64,
    pub kind: RowKind,
    pub columns: Option<Vec<Column>>,
    pub before: Option<Vec<Column>>,
    metadata: schema::Schema,
}
impl DmlEvent {
    pub fn table_info(&self) -> &Value {
        &self.metadata.native
    }
    #[cfg(test)]
    pub fn pre_insert_sql(&self) -> &str {
        &self.metadata.sqls()[0]
    }
    #[cfg(test)]
    pub fn pre_replace_sql(&self) -> &str {
        &self.metadata.sqls()[1]
    }
    #[cfg(test)]
    pub fn pre_update_sql(&self) -> &str {
        &self.metadata.sqls()[2]
    }
}
#[derive(Debug, Serialize)]
pub struct DdlEvent {
    pub schema: String,
    pub table: String,
    pub commit_ts: u64,
    pub query: String,
    pub action: u64,
    pub blocked: Option<Blocked>,
    pub extra_schema: Option<String>,
    pub extra_table: Option<String>,
}
impl Decoder {
    #[cfg(test)]
    pub fn new(config: Config, zone: chrono_tz::Tz, limit: usize) -> Result<Self> {
        Self::with_tables(config, zone, limit, 0, SharedTables::default())
    }
    pub fn with_tables(
        config: Config,
        zone: chrono_tz::Tz,
        limit: usize,
        index: usize,
        tables: SharedTables,
    ) -> Result<Self> {
        ensure!(limit > 0, "Debezium message limit must be positive");
        *tables
            .lock()
            .map_err(|_| anyhow::anyhow!("Debezium table state lock poisoned"))? =
            Tables::default();
        Ok(Self {
            next: None,
            config,
            zone,
            index,
            tables,
            limit,
        })
    }
    pub fn add_key_value(&mut self, key: &[u8], value: &[u8]) -> Result<()> {
        ensure!(
            self.next.is_none(),
            "previous Debezium record is not consumed"
        );
        ensure!(
            key.len()
                .checked_add(value.len())
                .is_some_and(|n| n <= self.limit),
            "Debezium record exceeds message limit"
        );
        let key = wire::Document::parse(key)?;
        let value = wire::Document::parse(value)?;
        self.next = Some((key, value));
        Ok(())
    }
    pub fn has_next(&self) -> Result<Option<MessageType>> {
        let Some((_, value)) = &self.next else {
            return Ok(None);
        };
        ensure!(
            !wire::object(&value.tape, value.payload)?.is_empty(),
            "empty Debezium payload"
        );
        let Some(op) = wire::member(&value.tape, value.payload, "op") else {
            return Ok(Some(MessageType::Ddl));
        };
        Ok(Some(match wire::string(&value.tape, op)? {
            "c" | "u" | "d" => MessageType::Row,
            "m" => MessageType::Resolved,
            _ => bail!("unknown Debezium operation"),
        }))
    }
    pub fn next_resolved_event(&mut self) -> Result<u64> {
        let (_, value) = self.next.as_ref().context("empty Debezium payload")?;
        let ts = value.commit_ts()?;
        self.next = None;
        Ok(ts)
    }
    pub fn next_ddl_event(&mut self) -> Result<DdlEvent> {
        let (_, pending) = self.next.as_ref().context("empty Debezium payload")?;
        ensure!(
            !wire::object(&pending.tape, pending.payload)?.is_empty(),
            "empty Debezium payload"
        );
        // The native DDL method defers clear even when parsing/barriers fail.
        let (_, value) = self.next.take().context("empty Debezium payload")?;
        let schema = value.name("db")?.to_owned();
        let table = value.name("table")?.to_owned();
        let commit_ts = value.commit_ts()?;
        let query = wire::string(
            &value.tape,
            wire::required(&value.tape, value.payload, "ddl")?,
        )?
        .to_owned();
        let (action, barrier_query) = crate::canal::decoder::action::parse_query(&query)?;
        let (blocked, extra) = if self.index == 0 {
            let (blocked, extra) = self
                .tables
                .lock()
                .map_err(|_| anyhow::anyhow!("Debezium table state lock poisoned"))?
                .ddl(&schema, &table, action, &barrier_query)?;
            (Some(blocked), extra)
        } else {
            (None, None)
        };
        let (extra_schema, extra_table) = match extra {
            Some((s, t)) => (Some(s), Some(t)),
            None => (None, None),
        };
        Ok(DdlEvent {
            schema,
            table,
            commit_ts,
            query,
            action,
            blocked,
            extra_schema,
            extra_table,
        })
    }
    pub fn next_dml_message(&mut self) -> Result<DmlMessage> {
        ensure!(!self.config.disable_schema, "Debezium DML requires schema");
        ensure!(
            self.config.extension,
            "Debezium DML requires TiDB extension"
        );
        let (key, value) = self.next.as_ref().context("empty Debezium payload")?;
        let commit_ts = value.commit_ts()?;
        let schema = value.name("db")?.to_owned();
        let table = value.name("table")?.to_owned();
        let op = wire::string(
            &value.tape,
            wire::required(&value.tape, value.payload, "op")?,
        )?;
        let kind = match op {
            "c" => RowKind::Insert,
            "u" => RowKind::Update,
            "d" => RowKind::Delete,
            _ => bail!("unknown Debezium DML operation"),
        };
        let table_id = self
            .tables
            .lock()
            .map_err(|_| anyhow::anyhow!("Debezium table state lock poisoned"))?
            .allocate(&schema, &table)?;
        let key = key.clone();
        let value = value.clone();
        self.next = None;
        Ok(DmlMessage {
            table_id,
            schema,
            table,
            commit_ts,
            kind,
            key,
            value,
            zone: self.zone,
            tables: self.tables.clone(),
        })
    }
}
impl DmlMessage {
    pub fn materialize(&self) -> Result<DmlEvent> {
        let table_id = self
            .tables
            .lock()
            .map_err(|_| anyhow::anyhow!("Debezium table state lock poisoned"))?
            .track(&self.schema, &self.table)?;
        let metadata = schema::Schema::build(table_id, &self.key, &self.value)?;
        let columns = |side: &str| -> Result<Option<Vec<Column>>> {
            let tape = &self.value.tape;
            let Some(index) = wire::member(tape, self.value.payload, side) else {
                return Ok(None);
            };
            if !matches!(tape.nodes[index], Node::Object(_)) {
                return Ok(None);
            }
            Ok(Some(
                metadata
                    .fields
                    .iter()
                    .map(|field| {
                        value::column(
                            field,
                            tape,
                            wire::member(tape, index, &field.name),
                            self.zone,
                        )
                    })
                    .collect::<Result<Vec<_>>>()?,
            ))
        };
        let before = columns("before")?;
        let columns = columns("after")?;
        let kind = match (before.is_some(), columns.is_some()) {
            (true, true) => RowKind::Update,
            (true, false) => RowKind::Delete,
            (false, true) => RowKind::Insert,
            _ => bail!("Debezium row has no before or after object"),
        };
        Ok(DmlEvent {
            table_id,
            schema: self.schema.clone(),
            table: self.table.clone(),
            start_ts: self.commit_ts,
            commit_ts: self.commit_ts,
            kind,
            columns,
            before,
            metadata,
        })
    }
}

#[cfg(test)]
#[path = "decoder/native_tests.rs"]
mod native_tests;

#[cfg(test)]
#[path = "decoder/original_routed_tests.rs"]
mod original_routed_tests;
