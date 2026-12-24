//! Native TiCDC v8.5.8 redo v2 records. The optional `_ticdc_rs` field carries
//! full schema and exact SQL literals for Rust replay; Go decoders skip it.
use super::msgpack::{self, Value as M};
mod literal_refs;
use crate::{
    cdcpb::event::Row,
    codec::{Column, Table},
};
use anyhow::{ensure, Context, Result};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::io::{Read, Write};
pub const MAX_RECORD: usize = 64 << 20;
pub const META_VERSION: u64 = 1;
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Extension {
    pub schema: Option<Value>,
    pub values: Option<Vec<String>>,
    pub old_keys: Option<Vec<String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub source_key: Option<Vec<u8>>,
    pub before: Vec<Value>,
    pub after: Vec<Value>,
    pub sql_mode: u64,
    pub job: Option<Value>,
    #[serde(skip_serializing_if = "crate::table_route::Spec::is_empty")]
    pub table_route: crate::table_route::Spec,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub char_values: Option<crate::audit::Values>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ddl_totals: Option<Vec<Option<u64>>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ddl_rows: Option<crate::ddl_audit::Chunk>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub native_timezone: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub canonical_query: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub literal_refs_v1: Option<Vec<usize>>,
}
impl Extension {
    pub(crate) fn target_name(&self, schema: &Value) -> Result<crate::table_route::Name> {
        let db = schema["db_name"]
            .as_str()
            .context("missing redo source database")?;
        let table = schema["table_name"]
            .as_str()
            .context("missing redo source table")?;
        let stored = schema
            .get("ticdc_rs_target")
            .map(|value| serde_json::from_value::<crate::table_route::Name>(value.clone()))
            .transpose()?;
        if self.table_route.is_empty() {
            return Ok(stored.unwrap_or_else(|| crate::table_route::Name::new(db, table)));
        }
        let routed = self.table_route.compile()?.route(db, table)?;
        ensure!(
            stored.as_ref().is_none_or(|name| name == &routed),
            "redo target overlay differs from immutable routing rules"
        );
        Ok(routed)
    }

    pub(crate) fn target_names(&self) -> Result<std::collections::BTreeSet<(String, String)>> {
        self.before
            .iter()
            .chain(&self.after)
            .filter(|s| s["db_name"].is_string() && s["table_name"].is_string())
            .map(|schema| {
                self.target_name(schema)
                    .map(|name| (name.schema, name.table))
            })
            .collect()
    }

    /// CDC source identity is independent of SQL values, particularly for
    /// duplicate keyless rows. Snapshots and older archives have no such key.
    pub fn row_key(&self, record: &Record) -> Result<Option<&[u8]>> {
        checked_row_key(self.source_key.as_deref(), record)
    }
}
fn checked_row_key<'a>(key: Option<&'a [u8]>, record: &Record) -> Result<Option<&'a [u8]>> {
    let Some(key) = key else {
        return Ok(None);
    };
    ensure!(
        record.kind()? == 1 && key.len() > 11 && key[0] == b't' && &key[9..11] == b"_r",
        "invalid redo source row key"
    );
    let physical = (u64::from_be_bytes(key[1..9].try_into()?) ^ (1 << 63)) as i64;
    ensure!(
        physical > 0
            && record
                .value
                .get("row")
                .get("row")
                .get("table")
                .get("tbl-id")
                .int()?
                == physical,
        "redo source key belongs to another physical table"
    );
    Ok(Some(key))
}

pub(super) struct RowIdentity {
    pub schema: Option<Value>,
    source_key: Option<Vec<u8>>,
}
impl RowIdentity {
    pub fn row_key(&self, record: &Record) -> Result<Option<&[u8]>> {
        checked_row_key(self.source_key.as_deref(), record)
    }
}
#[derive(Clone, Debug)]
pub struct Record {
    pub value: M,
}
impl Record {
    /// Native Go stores TIMESTAMP text in the capture time zone. Rust's exact
    /// row literals and schema extension remain UTC for independent replay.
    pub fn for_timezone(mut self, zone: chrono_tz::Tz) -> Result<Self> {
        if zone == chrono_tz::UTC {
            return Ok(self);
        }
        let Some(mut ext) = self.stored_extension()? else {
            return Ok(self);
        };
        if let Some(previous) = &ext.native_timezone {
            ensure!(
                previous == zone.name(),
                "redo record native time zone changed"
            );
            return Ok(self);
        }
        if self.kind()? == 1 {
            let body = self.value.get("row").get("row");
            let types = ["columns", "pre-columns"].map(|key| {
                body.get(key).array().map(|cols| {
                    cols.iter()
                        .map(|c| c.get("type").uint().unwrap_or(0))
                        .collect::<Vec<_>>()
                })
            });
            let row = field_mut(&mut self.value, "row").context("missing redo row")?;
            for (key, types) in ["columns", "pre-columns"].into_iter().zip(types) {
                let values = field_mut(row, key).context("missing redo values")?;
                let M::Array(values) = values else {
                    anyhow::bail!("invalid redo values");
                };
                for (tp, value) in types?.into_iter().zip(values) {
                    if tp == 7 {
                        if let Some(M::String(text)) = field_mut(value, "column") {
                            *text = crate::sql_timestamp::utc_to_local(text, zone);
                        }
                    }
                }
            }
        } else if let Some(schema) = ext.after.first() {
            let query = self.value.get("ddl").get("ddl").get("query").text()?;
            let table = Table::from_value(schema, "", "")?;
            let ddl = crate::ddl::Ddl {
                ts: self.ts()?,
                job: ext.job.clone().unwrap_or_default(),
                target_job: None,
                table,
                query: query.into(),
                sql_mode: ext.sql_mode,
                renamed_from: None,
            };
            let projected = crate::sql_timestamp::project_in_zone(&ddl, zone)?;
            if projected.query != query {
                ext.canonical_query = Some(query.into());
                *field_mut(
                    field_mut(field_mut(&mut self.value, "ddl").unwrap(), "ddl").unwrap(),
                    "query",
                )
                .unwrap() = M::String(projected.query);
            }
        }
        ext.native_timezone = Some(zone.name().into());
        *field_mut(&mut self.value, "_ticdc_rs").context("missing Rust redo metadata")? =
            M::String(serde_json::to_string(&ext)?);
        Ok(self)
    }

    pub fn ddl_proof(table: &Table, ts: u64, chunk: crate::ddl_audit::Chunk) -> Result<Self> {
        Self::ddl(
            table.target_db(),
            table.target_name(),
            table.id,
            ts,
            0,
            "",
            Extension {
                schema: Some(serde_json::from_str(&table.fingerprint)?),
                ddl_rows: Some(chunk),
                ..Default::default()
            },
        )
    }
    pub fn with_char_values(mut self, values: Option<crate::audit::Values>) -> Result<Self> {
        if values.is_none() {
            return Ok(self);
        }
        let mut ext = self
            .stored_extension()?
            .context("CHAR verification requires Rust redo metadata")?;
        ext.char_values = values;
        if let M::Map(fields) = &mut self.value {
            let value = &mut fields
                .iter_mut()
                .find(|(key, _)| matches!(key,M::String(s) if s=="_ticdc_rs"))
                .context("missing Rust redo metadata")?
                .1;
            *value = M::String(serde_json::to_string(&ext)?);
        }
        Ok(self)
    }
    pub fn ts(&self) -> Result<u64> {
        match self.kind()? {
            1 => self.value.get("row").get("row").get("commit-ts").uint(),
            2 => self.value.get("ddl").get("ddl").get("commit-ts").uint(),
            _ => anyhow::bail!("unknown redo record type"),
        }
    }
    pub fn kind(&self) -> Result<u64> {
        self.value.get("type").uint()
    }
    /// Validate compact references without exposing or rendering SQL values.
    /// Range routing and receipt scans need only immutable source identity.
    pub(super) fn row_identity(&self) -> Result<Option<RowIdentity>> {
        let Some(ext) = self.stored_extension()? else {
            return Ok(None);
        };
        literal_refs::validate(self, &ext)?;
        Ok(Some(RowIdentity {
            schema: ext.schema,
            source_key: ext.source_key,
        }))
    }
    pub fn extension(&self) -> Result<Option<Extension>> {
        let mut extension = self.stored_extension()?;
        if let Some(ext) = &mut extension {
            literal_refs::restore(self, ext)?;
        }
        Ok(extension)
    }
    fn stored_extension(&self) -> Result<Option<Extension>> {
        if self.value.get("_ticdc_rs").is_nil() {
            Ok(None)
        } else {
            Ok(Some(serde_json::from_str(
                self.value.get("_ticdc_rs").text()?,
            )?))
        }
    }
    pub fn encode(&self) -> Result<Vec<u8>> {
        let mut bytes = vec![255, 255, 0, 2];
        self.value.encode(&mut bytes)?;
        ensure!(bytes.len() <= MAX_RECORD, "redo record exceeds 64 MiB");
        Ok(bytes)
    }
    pub fn decode(raw: &[u8]) -> Result<Self> {
        ensure!(
            raw.starts_with(&[255, 255, 0, 2]),
            "unsupported redo codec version (expected v2)"
        );
        let value = msgpack::decode(&raw[4..])?;
        let record = Self { value };
        record.ts()?;
        Ok(record)
    }
    pub fn row(table: &Table, row: &Row, old_keys: Option<Vec<String>>) -> Result<Option<Self>> {
        Self::row_with_table(Some(table), row, old_keys)
    }
    /// Native event producers may not yet have table metadata. Such an event
    /// retains timestamps and a nil table. Go encodes nil slices as empty arrays.
    pub fn row_with_table(
        table: Option<&Table>,
        row: &Row,
        old_keys: Option<Vec<String>>,
    ) -> Result<Option<Self>> {
        let Some(table) = table else {
            return Ok(Some(Self {
                value: M::map([
                    (
                        "row",
                        M::map([
                            (
                                "row",
                                M::map([
                                    ("start-ts", M::UInt(row.start_ts)),
                                    ("commit-ts", M::UInt(row.commit_ts)),
                                    ("table", M::Nil),
                                    ("columns", M::Array(Vec::new())),
                                    ("pre-columns", M::Array(Vec::new())),
                                    ("index-columns", M::Array(Vec::new())),
                                ]),
                            ),
                            ("columns", M::Array(Vec::new())),
                            ("pre-columns", M::Array(Vec::new())),
                        ]),
                    ),
                    ("ddl", M::Nil),
                    ("type", M::UInt(1)),
                ]),
            }));
        };
        if row.op_type == 2 && row.old_value.is_empty() {
            return Ok(None);
        }
        let before = if row.old_value.is_empty() {
            None
        } else {
            Some(table.stored_values(&row.key, &row.old_value)?)
        };
        let after = if row.op_type == 2 {
            None
        } else {
            ensure!(row.op_type == 1, "unknown CDC row operation");
            Some(table.stored_values(&row.key, &row.value)?)
        };
        if before.is_some() && before == after {
            return Ok(None);
        }
        // Only JSON consumes the wire projection. In particular, avoid a
        // second row decode and base64 copy of large binary payloads.
        let needs_json = table
            .columns
            .iter()
            .any(|c| c.tp == 245 && !c.virtual_generated());
        let before_json = if needs_json && before.is_some() {
            Some(table.wire_values(&row.key, &row.old_value)?)
        } else {
            None
        };
        let after_json = if needs_json && after.is_some() {
            Some(table.wire_values(&row.key, &row.value)?)
        } else {
            None
        };
        ensure!(row.key.len() >= 9, "invalid redo row key");
        let physical = (u64::from_be_bytes(row.key[1..9].try_into()?) ^ (1 << 63)) as i64;
        Self::row_values(
            table,
            row.start_ts,
            row.commit_ts,
            physical,
            after.as_deref(),
            before.as_deref(),
            after_json.as_deref(),
            before_json.as_deref(),
            old_keys,
            Some(row.key.clone()),
        )
        .map(Some)
    }
    #[allow(clippy::too_many_arguments)]
    pub fn from_values(
        table: &Table,
        start: u64,
        ts: u64,
        physical: i64,
        after: Option<&[String]>,
        before: Option<&[String]>,
        after_json: Option<&[Value]>,
        before_json: Option<&[Value]>,
        old_keys: Option<Vec<String>>,
    ) -> Result<Self> {
        Self::row_values(
            table,
            start,
            ts,
            physical,
            after,
            before,
            after_json,
            before_json,
            old_keys,
            None,
        )
    }
    #[allow(clippy::too_many_arguments)]
    fn row_values(
        table: &Table,
        start: u64,
        ts: u64,
        physical: i64,
        after: Option<&[String]>,
        before: Option<&[String]>,
        after_json: Option<&[Value]>,
        before_json: Option<&[Value]>,
        old_keys: Option<Vec<String>>,
        source_key: Option<Vec<u8>>,
    ) -> Result<Self> {
        let schema: Value = serde_json::from_str(&table.fingerprint)?;
        let visible = table
            .columns
            .iter()
            .enumerate()
            .filter(|(_, c)| !c.virtual_generated())
            .collect::<Vec<_>>();
        let columns = M::Array(
            visible
                .iter()
                .map(|(_, c)| {
                    M::map([
                        ("name", M::String(c.name.clone())),
                        ("type", M::UInt(c.tp)),
                        (
                            "charset",
                            M::String(
                                c.metadata()["type"]["Charset"]
                                    .as_str()
                                    .unwrap_or("binary")
                                    .into(),
                            ),
                        ),
                        (
                            "collation",
                            M::String(
                                c.metadata()["type"]["Collate"]
                                    .as_str()
                                    .unwrap_or("binary")
                                    .into(),
                            ),
                        ),
                    ])
                })
                .collect(),
        );
        let values = |literals: Option<&[String]>, wire: Option<&[Value]>| -> Result<M> {
            let Some(literals) = literals else {
                return Ok(M::Array(Vec::new()));
            };
            ensure!(
                literals.len() == table.columns.len(),
                "redo value count mismatch"
            );
            ensure!(
                wire.is_none_or(|values| values.len() == table.columns.len()),
                "redo wire value count mismatch"
            );
            Ok(M::Array(
                visible
                    .iter()
                    .map(|(i, c)| {
                        let value = column_value(c, &literals[*i], wire.map(|v| &v[*i]))
                            .with_context(|| format!("encode redo column {}", c.name))?;
                        let empty = matches!(&value,M::Binary(v)if v.is_empty());
                        Ok(M::map([
                            ("column", value),
                            ("value-is-empty-bytes", M::Bool(empty)),
                            ("flag", M::UInt(flags(table, *i))),
                        ]))
                    })
                    .collect::<Result<_>>()?,
            ))
        };
        let mut indices = Vec::new();
        // Include only complete visible indexes. Virtual-only identities are
        // retained as exact preimage keys in the Rust replay extension.
        if let Some(keys) = table
            .keys
            .iter()
            .map(|(i, _)| {
                visible
                    .iter()
                    .position(|(j, _)| j == i)
                    .map(|i| M::UInt(i as u64))
            })
            .collect::<Option<Vec<_>>>()
            .filter(|keys| !keys.is_empty())
        {
            indices.push(M::Array(keys));
        }
        for index in schema["index_info"].as_array().into_iter().flatten() {
            let offsets = index["idx_cols"]
                .as_array()
                .into_iter()
                .flatten()
                .map(|col| {
                    visible
                        .iter()
                        .position(|(_, c)| col["name"]["O"] == c.name)
                        .map(|i| M::UInt(i as u64))
                })
                .collect::<Option<Vec<_>>>();
            if let Some(offsets) = offsets.filter(|v| !v.is_empty()) {
                let index = M::Array(offsets);
                if !indices.contains(&index) {
                    indices.push(index);
                }
            }
        }
        let (current_columns, previous_columns) = match (after, before) {
            (Some(_), Some(_)) => (columns.clone(), columns),
            (Some(_), None) => (columns, M::Array(Vec::new())),
            (None, Some(_)) => (M::Array(Vec::new()), columns),
            (None, None) => (M::Array(Vec::new()), M::Array(Vec::new())),
        };
        let native = M::map([
            (
                "row",
                M::map([
                    ("start-ts", M::UInt(start)),
                    ("commit-ts", M::UInt(ts)),
                    (
                        "table",
                        table_name(
                            table.target_db(),
                            table.target_name(),
                            physical,
                            table.partition.is_some(),
                        ),
                    ),
                    ("columns", current_columns),
                    ("pre-columns", previous_columns),
                    ("index-columns", M::Array(indices)),
                ]),
            ),
            ("columns", values(after, after_json)?),
            ("pre-columns", values(before, before_json)?),
        ]);
        let mut ext = Extension {
            schema: Some(schema),
            values: after.map(<[String]>::to_vec),
            old_keys,
            source_key,
            ..Default::default()
        };
        literal_refs::compact(table, &native, &mut ext)?;
        Ok(Self {
            value: M::map([
                ("row", native),
                ("ddl", M::Nil),
                ("type", M::UInt(1)),
                ("_ticdc_rs", M::String(serde_json::to_string(&ext)?)),
            ]),
        })
    }
    pub fn ddl(
        db: &str,
        table: &str,
        id: i64,
        ts: u64,
        kind: u64,
        query: &str,
        ext: Extension,
    ) -> Result<Self> {
        Self::ddl_with_partition(db, table, id, ts, kind, query, false, ext)
    }
    /// Preserve an explicit physical partition identity. Ordinary capture DDL
    /// continues to use the logical table identity through ddl().
    #[allow(clippy::too_many_arguments)]
    pub fn ddl_with_partition(
        db: &str,
        table: &str,
        id: i64,
        ts: u64,
        kind: u64,
        query: &str,
        is_partition: bool,
        ext: Extension,
    ) -> Result<Self> {
        let cols = ext
            .after
            .first()
            .and_then(|v| v["cols"].as_array())
            .map(|cols| {
                cols.iter()
                    .filter(|c| c["hidden"] != true)
                    .map(|c| {
                        Ok(M::map([
                            (
                                "name",
                                M::String(c["name"]["O"].as_str().unwrap_or("").into()),
                            ),
                            ("origin_default", origin_default(c)?),
                            ("type", M::UInt(c["type"]["Tp"].as_u64().unwrap_or(0))),
                            ("version", M::UInt(c["version"].as_u64().unwrap_or(1))),
                        ]))
                    })
                    .collect::<Result<Vec<_>>>()
            })
            .transpose()?
            .map(M::Array)
            .unwrap_or_else(|| M::Array(Vec::new()));
        let before_ids = physical_ids(&ext.before);
        let after_ids = physical_ids(&ext.after);
        let mut blocked = before_ids.clone();
        // Native recovery uses physical IDs for DML flush barriers and table
        // DDL progress. Structural DDL also advances the reserved DDL span.
        if matches!(
            kind,
            1 | 2 | 3 | 4 | 11 | 14 | 19 | 20 | 21 | 23 | 24 | 26 | 47 | 60 | 63 | 64 | 71 | 72
        ) {
            blocked.insert(0);
        }
        if blocked.is_empty() {
            blocked.insert(id);
        }
        let dropped = before_ids
            .difference(&after_ids)
            .copied()
            .collect::<Vec<_>>();
        let added = after_ids
            .difference(&before_ids)
            .map(|id| M::map([("table", M::Int(*id))]))
            .collect();
        let names = ext
            .target_names()?
            .into_iter()
            .map(|(db, table)| {
                M::map([
                    ("schema-name", M::String(db)),
                    ("table-name", M::String(table)),
                ])
            })
            .collect();
        let id = if id == 0 {
            ext.before
                .first()
                .and_then(|s| s["id"].as_i64())
                .unwrap_or(0)
        } else {
            id
        };
        let native = M::map([
            (
                "ddl",
                M::map([
                    (
                        "start-ts",
                        M::UInt(
                            ext.job
                                .as_ref()
                                .and_then(|job| job["start_ts"].as_u64())
                                .unwrap_or(0),
                        ),
                    ),
                    ("commit-ts", M::UInt(ts)),
                    ("query", M::String(query.into())),
                    ("columns", cols),
                    ("blocked-tables", influenced(blocked.into_iter().collect())),
                    ("blocked-table-names", M::Array(names)),
                    (
                        "need-dropped-tables",
                        if dropped.is_empty() {
                            M::Nil
                        } else {
                            influenced(dropped)
                        },
                    ),
                    ("need_added_tables", M::Array(added)),
                ]),
            ),
            ("type", M::UInt(kind)),
            ("table-name", table_name(db, table, id, is_partition)),
            ("table-schema-store", M::Nil),
        ]);
        Ok(Self {
            value: M::map([
                ("row", M::Nil),
                ("ddl", native),
                ("type", M::UInt(2)),
                ("_ticdc_rs", M::String(serde_json::to_string(&ext)?)),
            ]),
        })
    }
}
#[cfg(test)]
include!("codec/codec_inline_tests.rs");

fn origin_default(column: &Value) -> Result<M> {
    if column["type"]["Tp"] == 16 {
        if let Some(bits) = column["origin_default_bit"].as_str() {
            // TiDB stores BIT defaults separately because JSON text can lose
            // the bytes of a Go string. Keep the MessagePack string type.
            let bytes = base64::Engine::decode(&base64::engine::general_purpose::STANDARD, bits)
                .context("invalid native BIT origin default")?;
            return Ok(M::from_string_bytes(bytes));
        }
    }
    Ok(M::json(&column["origin_default"]))
}
fn field_mut<'a>(value: &'a mut M, key: &str) -> Option<&'a mut M> {
    let M::Map(fields) = value else {
        return None;
    };
    fields
        .iter_mut()
        .find(|(name, _)| matches!(name,M::String(name) if name==key))
        .map(|(_, value)| value)
}
fn physical_ids(schemas: &[Value]) -> std::collections::BTreeSet<i64> {
    let mut ids = std::collections::BTreeSet::new();
    for schema in schemas {
        if let Some(partitions) = schema["partition"]["definitions"]
            .as_array()
            .filter(|v| !v.is_empty())
        {
            ids.extend(
                partitions
                    .iter()
                    .filter_map(|p| p["id"].as_i64())
                    .filter(|id| *id > 0),
            );
        } else if let Some(id) = schema["id"].as_i64().filter(|id| *id > 0) {
            ids.insert(id);
        }
    }
    ids
}
fn influenced(ids: Vec<i64>) -> M {
    M::map([
        ("influence-type", M::UInt(2)),
        ("tables", M::Array(ids.into_iter().map(M::Int).collect())),
        ("schema", M::Int(0)),
    ])
}
pub fn table_name(db: &str, table: &str, id: i64, partition: bool) -> M {
    M::map([
        ("db-name", M::String(db.into())),
        ("tbl-name", M::String(table.into())),
        ("tbl-id", M::Int(id)),
        ("is-partition", M::Bool(partition)),
    ])
}
fn flags(table: &Table, index: usize) -> u64 {
    let c = &table.columns[index];
    u64::from(c.binary_charset())
        | if table.keys.iter().any(|(i, _)| *i == index) {
            2
        } else {
            0
        }
        | if c.generated() { 4 } else { 0 }
        | if c.flag & 2 != 0 { 8 } else { 0 }
        | if c.flag & 4 != 0 { 16 } else { 0 }
        | if c.flag & 8 != 0 { 32 } else { 0 }
        | if c.flag & 1 == 0 { 64 } else { 0 }
        | if c.flag & 32 != 0 { 128 } else { 0 }
}
fn column_value(col: &Column, literal: &str, wire: Option<&Value>) -> Result<M> {
    if literal == "NULL" {
        return Ok(M::Nil);
    }
    Ok(match col.tp {
        1 | 2 | 3 | 8 | 9 if col.flag & 32 == 0 => M::Int(literal.parse()?),
        1 | 2 | 3 | 8 | 9 | 16 | 247 | 248 => M::UInt(literal.parse()?),
        13 => M::Int(literal.parse()?),
        4 => M::F32(literal.parse()?),
        5 => M::F64(literal.parse()?),
        246 => M::String(literal.into()),
        225 => M::String(
            col.wire_literal(literal)?
                .as_str()
                .context("invalid redo VECTOR")?
                .into(),
        ),
        7 | 10 | 11 | 12 => M::String(
            literal
                .strip_prefix('\'')
                .and_then(|s| s.strip_suffix('\''))
                .context("invalid temporal redo literal")?
                .into(),
        ),
        245 => M::String(
            wire.and_then(Value::as_str)
                .context("missing redo JSON text")?
                .into(),
        ),
        _ => {
            let hex = literal
                .strip_prefix("X'")
                .and_then(|s| s.strip_suffix('\''))
                .context("invalid redo binary literal")?;
            ensure!(hex.len() % 2 == 0, "invalid redo HEX length");
            M::Binary(hex::decode(hex)?)
        }
    })
}
pub fn write_frame(writer: &mut impl Write, record: &Record) -> Result<usize> {
    let payload = record.encode()?;
    let padding = (8 - payload.len() % 8) % 8;
    let length = payload.len() as u64
        | if padding > 0 {
            ((0x80 | padding) as u64) << 56
        } else {
            0
        };
    writer.write_all(&length.to_le_bytes())?;
    writer.write_all(&payload)?;
    writer.write_all(&[0; 7][..padding])?;
    Ok(8 + payload.len() + padding)
}
pub fn read_frame(reader: &mut impl Read) -> Result<Option<Record>> {
    let mut header = [0; 8];
    let first = reader.read(&mut header[..1])?;
    if first == 0 {
        return Ok(None);
    }
    reader
        .read_exact(&mut header[1..])
        .context("truncated redo frame header")?;
    let length = u64::from_le_bytes(header);
    let size = (length & 0x00ff_ffff_ffff_ffff) as usize;
    let marker = (length >> 56) as u8;
    let pad = if marker & 0x80 != 0 {
        (marker & 7) as usize
    } else {
        0
    };
    ensure!(
        marker == 0 || marker == 0x80 | pad as u8,
        "invalid redo frame padding marker"
    );
    ensure!(
        (4..=MAX_RECORD).contains(&size),
        "invalid redo frame length {size}"
    );
    ensure!(pad == (8 - size % 8) % 8, "misaligned redo frame");
    let mut data = vec![0; size];
    reader
        .read_exact(&mut data)
        .context("truncated redo record")?;
    let mut padding = [0; 7];
    reader
        .read_exact(&mut padding[..pad])
        .context("truncated redo padding")?;
    ensure!(
        padding[..pad].iter().all(|b| *b == 0),
        "nonzero redo frame padding"
    );
    Ok(Some(Record::decode(&data)?))
}
pub fn meta(checkpoint: u64, resolved: u64) -> Result<Vec<u8>> {
    ensure!(checkpoint <= resolved, "redo checkpoint exceeds resolved");
    let mut bytes = Vec::new();
    M::map([
        ("checkpointTs", M::UInt(checkpoint)),
        ("resolvedTs", M::UInt(resolved)),
        ("version", M::UInt(META_VERSION)),
    ])
    .encode(&mut bytes)?;
    Ok(bytes)
}
#[cfg(test)]
#[path = "codec/tests.rs"]
mod tests;

#[cfg(test)]
#[path = "codec/compact_literal_test.rs"]
mod compact_literal_test;

#[cfg(test)]
#[path = "codec/pinned_redo_tests.rs"]
mod pinned_redo_tests;

#[cfg(test)]
#[path = "codec/bit_default_tests.rs"]
mod bit_default_tests;
