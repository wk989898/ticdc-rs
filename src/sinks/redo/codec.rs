//! Native TiCDC v8.5.8 redo v2 records. The optional `_ticdc_rs` field carries
//! full schema and exact SQL literals for Rust replay; reference decoders skip it.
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
    /// TiCDC stores TIMESTAMP text in the capture time zone. Rust's exact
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
    /// retains timestamps and a nil table. TiCDC encodes nil slices as empty arrays.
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
impl Record {
    pub(super) fn restored_literal_bytes() -> usize {
        literal_refs::restored_literal_bytes()
    }
}

fn origin_default(column: &Value) -> Result<M> {
    if column["type"]["Tp"] == 16 {
        if let Some(bits) = column["origin_default_bit"].as_str() {
            // TiDB stores BIT defaults separately because JSON text can lose
            // the bytes of a TiCDC string. Keep the MessagePack string type.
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
mod tests {
    use super::*;
    #[test]
    fn identical_weak_rows_keep_distinct_source_identities_through_native_framing() {
        let schema: Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/force-keyless-schema.json"
        ))
        .unwrap();
        let table = Table::from_value_mode(&schema, "test", "weak", true).unwrap();
        let mut records = Vec::new();
        for handle in [10_u64, 20] {
            let mut key = table.prefix.clone();
            key.extend_from_slice(&(handle ^ (1 << 63)).to_be_bytes());
            let event = Row {
                key: key.clone(),
                value: vec![0],
                start_ts: 10,
                commit_ts: 20,
                op_type: 1,
                ..Default::default()
            };
            let record = Record::row(&table, &event, None).unwrap().unwrap();
            let record = record.for_timezone(chrono_tz::Asia::Shanghai).unwrap();
            let mut framed = Vec::new();
            write_frame(&mut framed, &record).unwrap();
            let decoded = read_frame(&mut framed.as_slice()).unwrap().unwrap();
            let ext = decoded.extension().unwrap().unwrap();
            assert_eq!(ext.row_key(&decoded).unwrap(), Some(key.as_slice()));
            records.push(ext);
        }
        assert_eq!(records[0].values, records[1].values);
        assert_ne!(records[0].source_key, records[1].source_key);
        let snapshot = Record::from_values(
            &table,
            10,
            20,
            table.id,
            records[0].values.as_deref(),
            None,
            None,
            None,
            None,
        )
        .unwrap();
        assert!(snapshot
            .extension()
            .unwrap()
            .unwrap()
            .row_key(&snapshot)
            .unwrap()
            .is_none());
        assert!(!snapshot
            .value
            .get("_ticdc_rs")
            .text()
            .unwrap()
            .contains("source_key"));
    }
    #[test]
    fn corrupt_source_identity_cannot_change_its_native_physical_table_or_record_kind() {
        let schema: Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/force-keyless-schema.json"
        ))
        .unwrap();
        let table = Table::from_value_mode(&schema, "test", "weak", true).unwrap();
        let record =
            Record::from_values(&table, 10, 20, table.id, None, None, None, None, None).unwrap();
        let mut ext = record.extension().unwrap().unwrap();
        let mut key = table.prefix.clone();
        key.extend_from_slice(&(10_u64 ^ (1 << 63)).to_be_bytes());
        ext.source_key = Some(key.clone());
        assert!(ext.row_key(&record).unwrap().is_some());
        key[1..9].copy_from_slice(&((table.id as u64 + 1) ^ (1 << 63)).to_be_bytes());
        ext.source_key = Some(key);
        assert!(ext.row_key(&record).is_err());
        ext.source_key = Some(b"t_short".to_vec());
        assert!(ext.row_key(&record).is_err());
        ext.source_key = Some(table.prefix.clone());
        assert!(ext.row_key(&record).is_err());
        let ddl = Record::ddl(
            "test",
            "weak",
            table.id,
            20,
            3,
            "CREATE TABLE weak(n INT)",
            Default::default(),
        )
        .unwrap();
        let mut valid_key = table.prefix.clone();
        valid_key.extend_from_slice(&(10_u64 ^ (1 << 63)).to_be_bytes());
        ext.source_key = Some(valid_key);
        assert!(ext.row_key(&record).unwrap().is_some());
        assert!(ext.row_key(&ddl).is_err());
    }
    #[test]
    fn named_zone_native_records_keep_canonical_rust_values() {
        use super::*;
        let samples: Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/sql-timestamp-native.json"
        ))
        .unwrap();
        let mut schema = samples[1]["schema"].clone();
        schema["force_replicate"] = serde_json::json!(true);
        let table = Table::from_value_mode(&schema, "test", "t", true).unwrap();
        let literal = "'2001-09-09 01:46:40.123456'".to_owned();
        let record = Record::from_values(
            &table,
            10,
            20,
            1,
            Some(std::slice::from_ref(&literal)),
            None,
            None,
            None,
            None,
        )
        .unwrap();
        let utc = record.clone().for_timezone(chrono_tz::UTC).unwrap();
        assert_eq!(record.encode().unwrap(), utc.encode().unwrap());
        let zone = crate::sql_timestamp::zone("Asia/Shanghai").unwrap();
        let local = record.for_timezone(zone).unwrap();
        assert_eq!(
            local.value.get("row").get("columns").array().unwrap()[0]
                .get("column")
                .text()
                .unwrap(),
            "2001-09-09 09:46:40.123456"
        );
        assert_eq!(
            local.extension().unwrap().unwrap().values.unwrap(),
            vec![literal]
        );
        assert_eq!(
            local.clone().for_timezone(zone).unwrap().encode().unwrap(),
            local.encode().unwrap()
        );
        let query = "ALTER TABLE t ADD COLUMN c TIMESTAMP(6) DEFAULT '2001-09-09 01:46:40.123456'";
        let record = Record::ddl(
            "test",
            "t",
            1,
            20,
            5,
            query,
            Extension {
                after: vec![schema],
                ..Default::default()
            },
        )
        .unwrap()
        .for_timezone(zone)
        .unwrap();
        assert_eq!(
            record
                .extension()
                .unwrap()
                .unwrap()
                .canonical_query
                .as_deref(),
            Some(query)
        );
        assert!(record
            .value
            .get("ddl")
            .get("ddl")
            .get("query")
            .text()
            .unwrap()
            .contains("09:46:40.123456"));
        assert_eq!(
            record
                .value
                .get("ddl")
                .get("ddl")
                .get("columns")
                .array()
                .unwrap()[0]
                .get("origin_default")
                .text()
                .unwrap(),
            "2001-09-09 01:46:40.123456"
        );
    }
    #[test]
    fn optional_char_results_survive_native_frames_without_changing_legacy_records() {
        let record = Record::ddl(
            "db",
            "t",
            1,
            30,
            3,
            "CREATE TABLE t(id INT)",
            Extension::default(),
        )
        .unwrap();
        let legacy = record.encode().unwrap();
        assert!(!record
            .value
            .get("_ticdc_rs")
            .text()
            .unwrap()
            .contains("char_values"));
        assert_eq!(
            record
                .clone()
                .with_char_values(None)
                .unwrap()
                .encode()
                .unwrap(),
            legacy
        );
        let values = vec![
            (
                7,
                serde_json::json!({"json":{"v":"中文","n":1.0},"types":["DOUBLE","STRING"]}),
            ),
            (8, Value::Null),
        ];
        let audited = record.with_char_values(Some(values.clone())).unwrap();
        let mut frame = Vec::new();
        write_frame(&mut frame, &audited).unwrap();
        let decoded = read_frame(&mut frame.as_slice()).unwrap().unwrap();
        assert_eq!(
            decoded.extension().unwrap().unwrap().char_values,
            Some(values)
        );
        assert_eq!(decoded.ts().unwrap(), 30);
    }
    #[test]
    fn native_ddl_tracks_physical_barriers_and_partition_replacements() {
        let before = serde_json::json!({"id":7,"db_name":"db","table_name":"p","partition":{"definitions":[{"id":11},{"id":12}]}});
        let after = serde_json::json!({"id":7,"db_name":"db","table_name":"p","partition":{"definitions":[{"id":12},{"id":13}]}});
        let record = Record::ddl(
            "db",
            "p",
            7,
            30,
            23,
            "ALTER TABLE p TRUNCATE PARTITION p0",
            Extension {
                before: vec![before],
                after: vec![after],
                ..Default::default()
            },
        )
        .unwrap();
        let decoded = Record::decode(&record.encode().unwrap()).unwrap();
        let ddl = decoded.value.get("ddl").get("ddl");
        assert_eq!(
            ddl.get("blocked-tables")
                .get("tables")
                .array()
                .unwrap()
                .iter()
                .map(M::int)
                .collect::<Result<Vec<_>>>()
                .unwrap(),
            vec![0, 11, 12]
        );
        assert_eq!(
            ddl.get("need-dropped-tables")
                .get("tables")
                .array()
                .unwrap()[0]
                .int()
                .unwrap(),
            11
        );
        assert_eq!(
            ddl.get("need_added_tables").array().unwrap()[0]
                .get("table")
                .int()
                .unwrap(),
            13
        );
        assert_eq!(
            ddl.get("blocked-table-names").array().unwrap()[0]
                .get("table-name")
                .text()
                .unwrap(),
            "p"
        );
    }
    #[test]
    fn framing_and_metadata_match_etcd_alignment_and_native_version() {
        let record = Record::ddl(
            "db",
            "t",
            1,
            u64::MAX,
            3,
            "CREATE TABLE t(id INT)",
            Extension::default(),
        )
        .unwrap();
        let mut bytes = Vec::new();
        write_frame(&mut bytes, &record).unwrap();
        assert_eq!(bytes.len() % 8, 0);
        assert_eq!(&bytes[8..12], &[255, 255, 0, 2]);
        assert_eq!(
            read_frame(&mut bytes.as_slice())
                .unwrap()
                .unwrap()
                .ts()
                .unwrap(),
            u64::MAX
        );
        for end in 1..bytes.len() {
            assert!(read_frame(&mut &bytes[..end]).is_err());
        }
        let value = msgpack::decode(&meta(10, 20).unwrap()).unwrap();
        assert_eq!(value.get("checkpointTs").uint().unwrap(), 10);
        assert_eq!(value.get("resolvedTs").uint().unwrap(), 20);
        assert!(meta(20, 10).is_err());
    }
}

#[cfg(test)]
mod compact_literal_test {
    use super::*;

    fn schema(fields: usize, blob: bool) -> Value {
        let mut value: Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/redo-wide-ycsb-schema.json"
        ))
        .unwrap();
        let key = value["cols"][0].clone();
        let template = value["cols"][1].clone();
        let mut cols = vec![key];
        for index in 0..fields {
            let mut col = template.clone();
            col["id"] = ((index + 2) as u64).into();
            col["name"] =
                serde_json::json!({"O":format!("FIELD{index}"),"L":format!("field{index}")});
            col["offset"] = (index as u64 + 1).into();
            col["type"]["Flen"] = if blob { u32::MAX as u64 } else { 15000 }.into();
            if blob {
                col["type"]["Tp"] = 252.into();
                col["type"]["Charset"] = "binary".into();
                col["type"]["Collate"] = "binary".into();
                col["type"]["Flag"] = 128.into();
            }
            cols.push(col);
        }
        value["cols"] = cols.into();
        value
    }
    fn row(table: &Table, fields: usize, bytes: &[u8]) -> (Record, Vec<String>) {
        let mut values = vec![crate::codec::hex_literal(b"row-key")];
        values.extend((0..fields).map(|_| crate::codec::hex_literal(bytes)));
        let record = Record::from_values(
            table,
            10,
            20,
            table.id,
            Some(&values),
            None,
            None,
            None,
            None,
        )
        .unwrap();
        (record, values)
    }
    fn extension_json(record: &Record) -> Value {
        serde_json::from_str(record.value.get("_ticdc_rs").text().unwrap()).unwrap()
    }
    fn set_extension(record: &mut Record, value: Value) {
        *field_mut(&mut record.value, "_ticdc_rs").unwrap() = M::String(value.to_string());
    }
    #[test]
    fn wide_redo_rows_store_binary_payload_once_without_changing_replay_values() {
        let table = Table::from_value(&schema(1000, false), "", "").unwrap();
        let data: Vec<u8> = (0..15000).map(|i| b'a' + (i % 26) as u8).collect();
        let (record, expected) = row(&table, 1000, &data);
        let encoded = record.encode().unwrap();
        println!(
            "REDO_LITERAL_BUDGET {}",
            serde_json::json!({"fields":1000,"field_length":15000,"native_payload_bytes":15000000,"encoded_bytes":encoded.len()})
        );
        assert!(
            encoded.len() <= 15_000_000 + (2 << 20),
            "SQL literal copies inflate the native row: {}",
            encoded.len()
        );
        let decoded = Record::decode(&encoded).unwrap();
        // Positive signed integers normalize to unsigned MessagePack on decode.
        // Compare native wire bytes, including every descriptor and payload byte.
        let mut original_native = Vec::new();
        let mut decoded_native = Vec::new();
        record
            .value
            .get("row")
            .encode(&mut original_native)
            .unwrap();
        decoded
            .value
            .get("row")
            .encode(&mut decoded_native)
            .unwrap();
        assert_eq!(original_native, decoded_native);
        assert_eq!(
            decoded.extension().unwrap().unwrap().values.as_ref(),
            Some(&expected)
        );
        let raw = extension_json(&decoded);
        assert_eq!(raw["literal_refs_v1"].as_array().unwrap().len(), 1000);
        assert!(raw["values"].as_array().unwrap()[1..]
            .iter()
            .all(|v| v == ""));
        let framed = decoded
            .clone()
            .for_timezone(chrono_tz::Asia::Shanghai)
            .unwrap()
            .with_char_values(Some(vec![]))
            .unwrap();
        let mut bytes = Vec::new();
        write_frame(&mut bytes, &framed).unwrap();
        let restored = read_frame(&mut bytes.as_slice()).unwrap().unwrap();
        assert_eq!(
            restored.extension().unwrap().unwrap().values.as_ref(),
            Some(&expected)
        );
        assert!(restored.encode().unwrap().len() <= 15_000_000 + (2 << 20));
        assert_eq!(
            restored.encode().unwrap(),
            Record::decode(&restored.encode().unwrap())
                .unwrap()
                .encode()
                .unwrap()
        );
        // An old full extension remains readable, including an unreferenced custom literal.
        let mut old = record.clone();
        let mut ext = extension_json(&record);
        ext.as_object_mut().unwrap().remove("literal_refs_v1");
        ext["values"] = serde_json::to_value(&expected).unwrap();
        set_extension(&mut old, ext);
        let mut legacy = vec![255, 255, 0, 2];
        old.value.encode(&mut legacy).unwrap();
        assert_eq!(
            Record::decode(&legacy)
                .unwrap()
                .extension()
                .unwrap()
                .unwrap()
                .values
                .as_ref(),
            Some(&expected)
        );
    }
    #[test]
    fn native_sized_binary_redo_row_is_not_rejected_by_duplicate_literal_storage() {
        let table = Table::from_value(&schema(1, true), "", "").unwrap();
        let data: Vec<u8> = (0..24 << 20).map(|i| (i % 256) as u8).collect();
        let (record, expected) = row(&table, 1, &data);
        let encoded = record.encode().unwrap();
        println!(
            "REDO_LITERAL_BOUNDARY {}",
            serde_json::json!({"native_payload_bytes":data.len(),"encoded_bytes":encoded.len(),"native_frame_limit":MAX_RECORD})
        );
        assert!(encoded.len() <= data.len() + (1 << 20));
        assert_eq!(
            Record::decode(&encoded)
                .unwrap()
                .extension()
                .unwrap()
                .unwrap()
                .values
                .as_ref(),
            Some(&expected)
        );
    }
    #[test]
    fn compact_literal_references_validate_all_bindings_before_replay() {
        let table = Table::from_value(&schema(1, true), "", "").unwrap();
        let data: Vec<u8> = (0..4096).map(|i| (i % 256) as u8).collect();
        let (record, expected) = row(&table, 1, &data);
        let good = Record::decode(&record.encode().unwrap()).unwrap();
        assert_eq!(
            extension_json(&good)["literal_refs_v1"],
            serde_json::json!([1])
        );
        for case in [
            "duplicate",
            "outside",
            "empty",
            "missing-values",
            "missing-schema",
            "literal-present",
            "nil-native",
            "name",
            "type",
            "flags",
            "wrong-kind",
        ] {
            let mut bad = good.clone();
            let mut ext = extension_json(&bad);
            match case {
                "duplicate" => ext["literal_refs_v1"] = serde_json::json!([1, 1]),
                "outside" => ext["literal_refs_v1"] = serde_json::json!([2]),
                "empty" => ext["literal_refs_v1"] = serde_json::json!([]),
                "missing-values" => ext["values"] = Value::Null,
                "missing-schema" => ext["schema"] = Value::Null,
                "literal-present" => ext["values"][1] = "X'00'".into(),
                "wrong-kind" => *field_mut(&mut bad.value, "type").unwrap() = M::UInt(2),
                "nil-native" | "flags" => {
                    let M::Array(values) =
                        field_mut(field_mut(&mut bad.value, "row").unwrap(), "columns").unwrap()
                    else {
                        panic!()
                    };
                    *field_mut(
                        &mut values[1],
                        if case == "flags" { "flag" } else { "column" },
                    )
                    .unwrap() = if case == "flags" { M::UInt(0) } else { M::Nil };
                }
                "name" | "type" => {
                    let M::Array(cols) = field_mut(
                        field_mut(field_mut(&mut bad.value, "row").unwrap(), "row").unwrap(),
                        "columns",
                    )
                    .unwrap() else {
                        panic!()
                    };
                    *field_mut(&mut cols[1], case).unwrap() = if case == "name" {
                        M::String("other".into())
                    } else {
                        M::UInt(253)
                    };
                }
                _ => unreachable!(),
            }
            set_extension(&mut bad, ext);
            assert!(bad.extension().is_err(), "{case}");
        }
        // A literal that does not match the native bytes exactly must stay explicit.
        let mut plain = good.clone();
        let mut ext = extension_json(&plain);
        ext.as_object_mut().unwrap().remove("literal_refs_v1");
        ext["values"] = serde_json::to_value(&expected).unwrap();
        ext["values"][1] = expected[1].to_uppercase().into();
        set_extension(&mut plain, ext.clone());
        assert_eq!(
            Record::decode(&plain.encode().unwrap())
                .unwrap()
                .extension()
                .unwrap()
                .unwrap()
                .values
                .as_ref()
                .unwrap()[1],
            ext["values"][1].as_str().unwrap()
        );
    }

    #[test]
    fn redo_requires_complete_wire_projections_when_supplied() {
        let table = Table::from_value(&schema(1, true), "", "").unwrap();
        let (_, values) = row(&table, 1, b"payload");
        let result = Record::from_values(
            &table,
            10,
            20,
            table.id,
            Some(&values),
            None,
            Some(&[]),
            None,
            None,
        );
        assert!(result.is_err());
    }
}

#[cfg(test)]
mod pinned_redo_tests {
    use super::*;
    use serde_json::json;

    fn fixture() -> Value {
        serde_json::from_str(include_str!(
            "../../../tests/fixtures/original-redo-cases.json"
        ))
        .unwrap()
    }

    fn routed(row: &Value) -> crate::table_route::Spec {
        let name = &row["table_name"];
        if name["TargetSchema"].as_str().is_some_and(|s| !s.is_empty())
            || name["TargetTable"].as_str().is_some_and(|s| !s.is_empty())
        {
            crate::table_route::Spec::from_replica(&json!({"sink":{"dispatchers":[{
            "matcher":[format!("{}.{}", name["Schema"].as_str().unwrap(), name["Table"].as_str().unwrap())],
            "target-schema":name["TargetSchema"], "target-table":name["TargetTable"]
        }]}})).unwrap()
        } else {
            Default::default()
        }
    }

    fn produce(row: &Value) -> Record {
        let record = if row["kind"] == "ddl" {
            let input = &row["event"];
            let mut ext = Extension {
                job: Some(json!({"start_ts":input["start_ts"]})),
                table_route: routed(row),
                ..Default::default()
            };
            if row["has_table_info"] == true {
                let mut info = row["table_info"].clone();
                info["db_name"] = row["table_name"]["Schema"].clone();
                info["table_name"] = row["table_name"]["Table"].clone();
                ext.after.push(info);
            }
            Record::ddl_with_partition(
                row["target_schema"].as_str().unwrap(),
                row["target_table"].as_str().unwrap(),
                row["table_name"]["TableID"].as_i64().unwrap_or(0),
                input["finished_ts"].as_u64().unwrap(),
                input["type"].as_u64().unwrap(),
                input["query"].as_str().unwrap(),
                row["table_name"]["IsPartition"].as_bool().unwrap_or(false),
                ext,
            )
            .unwrap()
        } else if row["has_table_info"] == false {
            Record::row_with_table(
                None,
                &Row {
                    start_ts: row["start_ts"].as_u64().unwrap(),
                    commit_ts: row["commit_ts"].as_u64().unwrap(),
                    ..Default::default()
                },
                None,
            )
            .unwrap()
            .unwrap()
        } else {
            let info = &row["table_info"];
            let mut table = Table::from_value(
                info,
                row["table_name"]["Schema"].as_str().unwrap(),
                row["table_name"]["Table"].as_str().unwrap(),
            )
            .unwrap();
            routed(row)
                .compile()
                .unwrap()
                .project_table(&mut table)
                .unwrap();
            let values = row["values"]
                .as_array()
                .unwrap()
                .iter()
                .zip(&table.columns)
                .map(|(value, col)| {
                    let text = value["text"].as_str().unwrap();
                    if matches!(col.tp, 1 | 2 | 3 | 8 | 9) {
                        text.parse::<i64>().unwrap().to_string()
                    } else {
                        crate::codec::hex_literal(text.as_bytes())
                    }
                })
                .collect::<Vec<_>>();
            Record::from_values(
                &table,
                row["start_ts"].as_u64().unwrap(),
                row["commit_ts"].as_u64().unwrap(),
                row["physical_table_id"].as_i64().unwrap(),
                Some(&values),
                None,
                None,
                None,
                None,
            )
            .unwrap()
        };
        // Exercise the complete native framing and codec, as used by archive IO.
        let mut bytes = Vec::new();
        write_frame(&mut bytes, &record).unwrap();
        let mut input = std::io::Cursor::new(bytes);
        let decoded = read_frame(&mut input).unwrap().unwrap();
        assert!(read_frame(&mut input).unwrap().is_none());
        assert_eq!(decoded.ts().unwrap(), record.ts().unwrap());
        decoded
    }

    fn json_name(name: &M) -> Value {
        json!({"Schema":name.get("db-name").text().unwrap(),
        "Table":name.get("tbl-name").text().unwrap(),
        "TableID":name.get("tbl-id").int().unwrap(),
        "IsPartition":name.get("is-partition") == &M::Bool(true),
        "TargetSchema":name.get("target-db-name").text().unwrap_or(""),
        "TargetTable":name.get("target-tbl-name").text().unwrap_or("")})
    }

    fn check(root: &str, count: usize) {
        let fixture = fixture();
        let case = &fixture["cases"][root];
        let events = case["events"].as_array().unwrap();
        let records = events.iter().map(produce).collect::<Vec<_>>();
        let assertions = case["assertions"].as_array().unwrap();
        assert_eq!(assertions.len(), count);
        if root == "TestRedoRowEventToRedoLogHandlesNilTableInfo" {
            check_nil_row(assertions, &records[0]);
            return;
        }
        let mut column_index = 0;
        for assertion in assertions {
            let expression = assertion["expression"].as_str().unwrap();
            let stage = assertion["stage"].as_i64().unwrap();
            if stage < 0 {
                // The original TestKit setup must have yielded actual metadata.
                assert!(!events[0]["table_info"].is_null());
                if expression.starts_with("require.NotNil(t, job)") {
                    assert!(events[0]["table_info"]["id"].as_i64().unwrap() > 0);
                } else if expression.starts_with("require.True(t, ok)") {
                    assert_eq!(records[0].kind().unwrap(), 1);
                    assert!(!records[0]
                        .value
                        .get("row")
                        .get("row")
                        .get("columns")
                        .array()
                        .unwrap()
                        .is_empty());
                } else {
                    panic!("unmapped original setup assertion: {expression}");
                }
                continue;
            }
            let record = &records[stage as usize];
            let native = if record.kind().unwrap() == 2 {
                record.value.get("ddl")
            } else {
                record.value.get("row")
            };
            let name = if record.kind().unwrap() == 2 {
                native.get("table-name")
            } else {
                native.get("row").get("table")
            };
            let name = json_name(name);
            let body = native.get("ddl");
            // TiCDC's event/table structs have different field names. The adapter below
            // only reads actual encoded names, metadata and timestamps; it never
            // computes routing or manufactures production column values.
            let actual = if expression.starts_with("require.NoError(")
                || expression == "require.Empty(t, left)"
            {
                json!(true)
            } else if expression.contains("roundTripColumn.") {
                let column = &body.get("columns").array().unwrap()[column_index];
                if expression.contains("roundTripColumn.Name.O") {
                    json!(column.get("name").text().unwrap())
                } else if expression.contains("roundTripColumn.GetType()") {
                    json!(column.get("type").uint().unwrap())
                } else if expression.contains("roundTripColumn.GetOriginDefaultValue()") {
                    if column.get("origin_default").is_nil() {
                        Value::Null
                    } else {
                        json!(column.get("origin_default").text().unwrap())
                    }
                } else if expression.contains("roundTripColumn.Version") {
                    column_index += 1;
                    json!(column.get("version").uint().unwrap())
                } else {
                    panic!("unmapped column assertion: {expression}")
                }
            } else if expression == "require.Len(t, roundTripColumns, len(originalColumns))" {
                json!(body.get("columns").array().unwrap().len())
            } else if expression
                == "require.Equal(t, originalTableInfo.TableName, roundTrip.TableInfo.TableName)"
            {
                name.clone()
            } else if expression.starts_with("require.NotPanics(") {
                json!(true)
            } else if expression.contains("BlockedTableNames") {
                let names = body.get("blocked-table-names").array().unwrap();
                if names.is_empty() {
                    json!([{"SchemaName":name["Schema"],"TableName":name["Table"]}])
                } else {
                    Value::Array(names.iter().map(|name| json!({"SchemaName":name.get("schema-name").text().unwrap(),"TableName":name.get("table-name").text().unwrap()})).collect())
                }
            } else if expression.contains(".Columns") {
                if assertion["kind"] == "require.Nil" {
                    // TiCDC's zero-valued slice marshals as an empty array. The generated
                    // decoder rejects MessagePack nil at this field.
                    json!(body
                        .get("columns")
                        .array()
                        .is_ok_and(|columns| columns.is_empty()))
                } else {
                    json!(body
                        .get("columns")
                        .array()
                        .map(|v| v.is_empty())
                        .unwrap_or(true))
                }
            } else if expression.contains(".StartTs") {
                json!(body.get("start-ts").uint().unwrap())
            } else if expression.contains(".FinishedTs") || expression.contains(".CommitTs") {
                json!(body.get("commit-ts").uint().unwrap())
            } else if expression.contains(".Query") {
                json!(body.get("query").text().unwrap())
            } else if expression.contains(".IsPartition") {
                name["IsPartition"].clone()
            } else if expression.contains(".TableID") {
                name["TableID"].clone()
            } else if expression.contains("TargetSchema") || expression.contains("targetSchemaName")
            {
                if expression.contains("GetTargetSchemaName()") {
                    name["Schema"].clone()
                } else {
                    name["TargetSchema"].clone()
                }
            } else if expression.contains("TargetTable") || expression.contains("targetTableName") {
                if expression.contains("GetTargetTableName()") {
                    name["Table"].clone()
                } else {
                    name["TargetTable"].clone()
                }
            } else if expression.contains("SchemaName") || expression.contains(".Schema") {
                name["Schema"].clone()
            } else if expression.contains("TableName") || expression.contains(".Table") {
                name["Table"].clone()
            } else if expression.starts_with("require.True(t, ok)")
                || expression.starts_with("require.NotPanics(")
            {
                json!(true)
            } else {
                panic!("unmapped original assertion: {expression}");
            };
            if assertion["kind"] == "require.Empty" {
                assert!(
                    actual == "" || actual == true,
                    "{root}: {expression}: {actual}"
                );
            } else {
                assert_eq!(actual, assertion["expected"], "{root}: {expression}");
            }
        }
        if root == "TestRedoDDLEventRoundTripPreservesColumnMetadata" {
            assert_eq!(column_index, 4);
        }
    }

    fn check_nil_row(assertions: &[Value], record: &Record) {
        let native = record.value.get("row");
        let row = native.get("row");
        assert_eq!(record.kind().unwrap(), 1);
        for assertion in assertions {
            let expression = assertion["expression"].as_str().unwrap();
            let actual = match expression {
                "require.NotNil(t, redoRow)" => json!(!native.is_nil()),
                "require.NotNil(t, redoRow.Row)" => json!(!row.is_nil()),
                "require.Equal(t, uint64(100), redoRow.Row.StartTs)" => {
                    json!(row.get("start-ts").uint().unwrap())
                }
                "require.Equal(t, uint64(200), redoRow.Row.CommitTs)" => {
                    json!(row.get("commit-ts").uint().unwrap())
                }
                "require.Nil(t, redoRow.Row.Table)" => json!(row.get("table").is_nil()),
                "require.Nil(t, redoRow.Row.Columns)" => json!(row
                    .get("columns")
                    .array()
                    .is_ok_and(|columns| columns.is_empty())),
                "require.Nil(t, redoRow.Row.PreColumns)" => json!(row
                    .get("pre-columns")
                    .array()
                    .is_ok_and(|columns| columns.is_empty())),
                "require.Nil(t, redoRow.Row.IndexColumns)" => json!(row
                    .get("index-columns")
                    .array()
                    .is_ok_and(|columns| columns.is_empty())),
                "require.Nil(t, redoRow.Columns)" => json!(native
                    .get("columns")
                    .array()
                    .is_ok_and(|columns| columns.is_empty())),
                "require.Nil(t, redoRow.PreColumns)" => json!(native
                    .get("pre-columns")
                    .array()
                    .is_ok_and(|columns| columns.is_empty())),
                _ => panic!("unmapped minimal row assertion: {expression}"),
            };
            assert_eq!(actual, assertion["expected"], "{expression}");
        }
    }

    #[test]
    fn redo_routed_names() {
        check("TestRedoUsesRoutedTableNames", 27);
    }
    #[test]
    fn redo_unrouted_ddl() {
        check("TestRedoDDLEventToRedoLogWithoutRouting", 9);
    }
    #[test]
    fn redo_nil_ddl_metadata() {
        check("TestDDLEventToRedoLogHandlesNilTableInfo", 10);
    }
    #[test]
    fn redo_uninitialized_ddl_metadata() {
        check("TestDDLEventToRedoLogHandlesUninitializedTableInfo", 8);
    }
    #[test]
    fn redo_unrouted_row() {
        check("TestRedoRowEventToRedoLogWithoutRouting", 12);
    }

    #[test]
    fn redo_column_metadata() {
        check("TestRedoDDLEventRoundTripPreservesColumnMetadata", 25);
    }
    #[test]
    fn redo_nil_row_metadata() {
        check("TestRedoRowEventToRedoLogHandlesNilTableInfo", 10);
    }

    #[test]
    fn nil_redo_slices_require_empty_array_wire_values() {
        let fixture = fixture();
        for root in [
            "TestDDLEventToRedoLogHandlesNilTableInfo",
            "TestRedoRowEventToRedoLogHandlesNilTableInfo",
        ] {
            let input = &fixture["cases"][root]["events"][0];
            let record = produce(input);
            let hex = input["msgpack_hex"].as_str().unwrap();
            let bytes = hex
                .as_bytes()
                .chunks_exact(2)
                .map(|pair| u8::from_str_radix(std::str::from_utf8(pair).unwrap(), 16).unwrap())
                .collect::<Vec<_>>();
            let native = msgpack::decode(&bytes).unwrap();
            if input["kind"] == "ddl" {
                let actual = record.value.get("ddl").get("ddl").get("columns");
                assert_eq!(actual, native.get("ddl").get("ddl").get("columns"));
                assert!(actual.array().unwrap().is_empty());
            } else {
                assert_eq!(&record.encode().unwrap()[4..], bytes.as_slice());
                for key in ["columns", "pre-columns", "index-columns"] {
                    assert!(record
                        .value
                        .get("row")
                        .get("row")
                        .get(key)
                        .array()
                        .unwrap()
                        .is_empty());
                }
            }
        }
        for kind in [1, 2, 4, 24] {
            let record = Record::ddl(
                "db",
                "table",
                7,
                100,
                kind,
                "DROP DATABASE db",
                Extension::default(),
            )
            .unwrap();
            assert!(record
                .value
                .get("ddl")
                .get("ddl")
                .get("columns")
                .array()
                .unwrap()
                .is_empty());
        }
    }
}

#[cfg(test)]
mod bit_default_tests {
    use super::*;
    use serde_json::json;

    fn unhex(text: &str) -> Vec<u8> {
        assert_eq!(text.len() % 2, 0);
        text.as_bytes()
            .chunks_exact(2)
            .map(|pair| u8::from_str_radix(std::str::from_utf8(pair).unwrap(), 16).unwrap())
            .collect()
    }

    #[test]
    fn bit_defaults_preserve_raw_strings() {
        let fixture: Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/bit-ddl-redo-default-cases.json"
        ))
        .unwrap();
        let cases = fixture["cases"].as_array().unwrap();
        assert_eq!(cases.len(), 6);
        let mut invalid_utf8 = 0;
        for case in cases {
            let bytes = unhex(case["origin_default_hex"].as_str().unwrap());
            let mut reference_bytes = vec![255, 255, 0, 2];
            reference_bytes.extend(unhex(case["msgpack_hex"].as_str().unwrap()));
            let reference_record = Record::decode(&reference_bytes).unwrap();
            let reference_body = reference_record.value.get("ddl").get("ddl");
            let reference_columns = reference_body.get("columns").array().unwrap();
            let reference_value = reference_columns[1].get("origin_default");
            assert_eq!(reference_value.string_bytes().unwrap(), bytes);
            assert!(!matches!(reference_value, M::Binary(_)));
            if std::str::from_utf8(&bytes).is_err() {
                invalid_utf8 += 1;
                assert!(matches!(reference_value, M::RawString(_)));
                assert!(reference_value.text().is_err());
            }
            // Re-encoding the original record keeps every native byte and tag.
            assert_eq!(reference_record.encode().unwrap(), reference_bytes);
            let event = &case["event"];
            let name = &case["table_name"];
            let mut schema = case["table_info"].clone();
            schema["db_name"] = name["Schema"].clone();
            schema["table_name"] = name["Table"].clone();
            let record = Record::ddl_with_partition(
                name["Schema"].as_str().unwrap(),
                name["Table"].as_str().unwrap(),
                name["TableID"].as_i64().unwrap(),
                event["finished_ts"].as_u64().unwrap(),
                event["type"].as_u64().unwrap(),
                event["query"].as_str().unwrap(),
                name["IsPartition"].as_bool().unwrap(),
                Extension {
                    job: Some(json!({"start_ts":event["start_ts"]})),
                    after: vec![schema],
                    ..Default::default()
                },
            )
            .unwrap();
            let record = Record::decode(&record.encode().unwrap()).unwrap();
            let native = record.value.get("ddl");
            let body = native.get("ddl");
            for key in ["start-ts", "commit-ts", "query"] {
                assert_eq!(
                    body.get(key),
                    reference_body.get(key),
                    "{} {key}",
                    case["name"]
                );
            }
            let columns = body.get("columns").array().unwrap();
            assert_eq!(columns.len(), reference_columns.len());
            for (column, expected) in columns.iter().zip(reference_columns) {
                for key in ["name", "type", "version", "origin_default"] {
                    assert_eq!(column.get(key), expected.get(key), "{} {key}", case["name"]);
                }
            }
            assert_eq!(
                columns[1].get("origin_default").string_bytes().unwrap(),
                bytes
            );
            for key in ["db-name", "tbl-name", "tbl-id", "is-partition"] {
                assert_eq!(
                    native.get("table-name").get(key),
                    reference_record.value.get("ddl").get("table-name").get(key)
                );
            }
        }
        assert_eq!(invalid_utf8, 3);
        // The byte-string variant does not let binary values masquerade as strings.
        assert!(M::Binary(vec![0xff]).string_bytes().is_err());
    }
}
