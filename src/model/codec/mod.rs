//! TiDB record keys and row formats v1/v2 (small and large rows).
use anyhow::{bail, ensure, Context, Result};
use base64::{engine::general_purpose::STANDARD, Engine};
use serde_json::Value;
use std::{borrow::Cow, collections::HashMap};

mod column_value;
mod dml;
pub(crate) use column_value::ColumnValue;
pub(crate) mod global_index;
mod identity;
mod unique_schema;
pub(crate) use identity::schema_primary_keys;

pub fn quote(s: &str) -> String {
    format!("`{}`", s.replace('`', "``"))
}

pub fn comparable(raw: &[u8]) -> Vec<u8> {
    let mut out = Vec::new();
    for chunk in raw.chunks_exact(8) {
        out.extend_from_slice(chunk);
        out.push(255);
    }
    let rem = &raw[raw.len() / 8 * 8..];
    out.extend_from_slice(rem);
    out.resize(out.len() + 8 - rem.len(), 0);
    out.push(255 - (8 - rem.len()) as u8);
    out
}

#[derive(Clone)]
pub struct Column {
    pub id: u64,
    pub name: String,
    pub tp: u64,
    pub flag: u64,
    meta: Value,
}
#[derive(Clone)]
pub struct Table {
    pub id: i64,
    pub db: String,
    pub name: String,
    pub qualified: String,
    target: Option<Target>,
    target_fk_info: Option<Value>,
    pub columns: Vec<Column>,
    pub keys: Vec<(usize, Option<u64>)>,
    pub primary: bool,
    pub integer: bool,
    pub common: bool,
    pub force_replicate: bool,
    pub deferred_validation: bool,
    pub filtered_data: bool,
    pub fingerprint: String,
    unique_schema: std::sync::Arc<std::sync::OnceLock<unique_schema::Parsed>>,
    pub(crate) sql_info: std::sync::Arc<std::sync::OnceLock<crate::sql_batch::CachedTable>>,
    pub prefix: Vec<u8>,
    pub physical: Vec<i64>,
    pub partition: Option<crate::partition::Partition>,
    pub(crate) global_unique: bool,
    pub(crate) virtual_unique: bool,
    pub(crate) audit: Vec<crate::audit::Field>,
}

#[derive(Clone)]
struct Target {
    name: crate::table_route::Name,
    qualified: String,
}

fn fingerprint(v: &Value, db: &str, name: &str) -> String {
    // Keep the canonical map order without copying column/index JSON merely
    // to serialize it. These references cannot outlive this fingerprint call.
    let mut schema = std::collections::BTreeMap::<&str, Cow<'_, Value>>::new();
    for key in [
        "id",
        "cols",
        "index_info",
        "pk_is_handle",
        "is_common_handle",
        "common_handle_version",
        "partition",
        "update_timestamp",
        "charset",
        "collate",
        "comment",
    ] {
        schema.insert(key, Cow::Borrowed(&v[key]));
    }
    schema.insert("db_name", Cow::Owned(Value::String(db.into())));
    schema.insert("table_name", Cow::Owned(Value::String(name.into())));
    if v["force_replicate"] == true {
        schema.insert("force_replicate", Cow::Borrowed(&v["force_replicate"]));
    }
    if let Some(keys) = v.get("fk_info").filter(|v| !v.is_null()) {
        schema.insert("fk_info", Cow::Borrowed(keys));
    }
    if let Some(ttl) = v.get("ttl_info") {
        schema.insert("ttl_info", Cow::Borrowed(ttl));
    }
    if let Some(target) = v.get("ticdc_rs_target") {
        schema.insert("ticdc_rs_target", Cow::Borrowed(target));
    }
    if let Some(keys) = v.get("ticdc_rs_target_fk_info") {
        schema.insert("ticdc_rs_target_fk_info", Cow::Borrowed(keys));
    }
    for key in ["ticdc_rs_deferred_validation", "ticdc_rs_filtered_data"] {
        if v[key] == true {
            schema.insert(key, Cow::Borrowed(&v[key]));
        }
    }
    serde_json::to_string(&schema).expect("JSON schema values are serializable")
}

#[cfg(test)]
mod immutable_metadata_tests;

impl Table {
    pub(crate) fn source_table(&self) -> Result<Cow<'_, Self>> {
        if self.target.is_none() && self.target_fk_info.is_none() {
            return Ok(Cow::Borrowed(self));
        }
        let mut source = self.clone();
        source.set_target(crate::table_route::Name::default())?;
        source.set_target_fks(None)?;
        Ok(Cow::Owned(source))
    }
    pub(crate) fn set_target_fks(&mut self, keys: Option<Value>) -> Result<()> {
        let mut schema: Value = serde_json::from_str(&self.fingerprint)?;
        if let Some(keys) = &keys {
            let source = schema["fk_info"]
                .as_array()
                .context("routed foreign keys lack source metadata")?;
            let target = keys
                .as_array()
                .context("routed foreign keys must be an array")?;
            ensure!(
                source.len() == target.len(),
                "routed foreign-key count changed"
            );
            for (source, target) in source.iter().zip(target) {
                let mut retained = target.clone();
                for field in ["ref_schema", "ref_table"] {
                    ensure!(
                        target[field]["O"]
                            .as_str()
                            .is_some_and(|name| !name.is_empty()),
                        "routed foreign-key reference is incomplete"
                    );
                    retained[field] = source[field].clone();
                }
                ensure!(
                    &retained == source,
                    "routing changed foreign-key identity or columns"
                );
            }
            schema["ticdc_rs_target_fk_info"] = keys.clone();
        } else {
            schema
                .as_object_mut()
                .context("invalid table metadata")?
                .remove("ticdc_rs_target_fk_info");
        }
        self.target_fk_info = keys;
        self.fingerprint = schema.to_string();
        Ok(())
    }
    pub(crate) fn target_db(&self) -> &str {
        self.target.as_ref().map_or(&self.db, |target| {
            if target.name.schema.is_empty() {
                &self.db
            } else {
                &target.name.schema
            }
        })
    }
    pub(crate) fn target_name(&self) -> &str {
        self.target.as_ref().map_or(&self.name, |target| {
            if target.name.table.is_empty() {
                &self.name
            } else {
                &target.name.table
            }
        })
    }
    pub(crate) fn target_qualified(&self) -> &str {
        self.target
            .as_ref()
            .map_or(&self.qualified, |target| &target.qualified)
    }
    pub(crate) fn set_target(&mut self, name: crate::table_route::Name) -> Result<()> {
        let schema = if name.schema.is_empty() {
            &self.db
        } else {
            &name.schema
        };
        let table = if name.table.is_empty() {
            &self.name
        } else {
            &name.table
        };
        self.target = if schema == &self.db && table == &self.name {
            None
        } else {
            Some(Target {
                qualified: format!("{}.{}", quote(schema), quote(table)),
                name,
            })
        };
        let mut schema: Value = serde_json::from_str(&self.fingerprint)?;
        if let Some(target) = &self.target {
            schema["ticdc_rs_target"] = serde_json::to_value(&target.name)?;
        } else {
            schema
                .as_object_mut()
                .context("invalid table metadata")?
                .remove("ticdc_rs_target");
        }
        self.fingerprint = schema.to_string();
        Ok(())
    }

    /// VIEW columns may intentionally carry TypeUnspecified and have no row
    /// key. Keep their wire schema separate from physical row validation.
    pub(crate) fn from_view_metadata(v: &Value, db: &str, name: &str) -> Result<Self> {
        ensure!(
            v["view"].is_object(),
            "view metadata has no view definition"
        );
        ensure!(v["cols"].is_array(), "view metadata has no columns");
        let id = v["id"].as_i64().context("view metadata has no table ID")?;
        ensure!(id > 0, "invalid view table ID");
        let mut table = Self::absent(db, name);
        table.id = id;
        let mut schema: Value = serde_json::from_str(&fingerprint(v, db, name))?;
        schema["view"] = v["view"].clone();
        table.fingerprint = schema.to_string();
        Ok(table)
    }

    pub fn absent(db: &str, name: &str) -> Self {
        Self {
            id: 0,
            db: db.into(),
            name: name.into(),
            qualified: format!("{}.{}", quote(db), quote(name)),
            target: None,
            target_fk_info: None,
            columns: Vec::new(),
            keys: Vec::new(),
            primary: false,
            integer: false,
            common: false,
            force_replicate: false,
            deferred_validation: false,
            filtered_data: false,
            prefix: Vec::new(),
            physical: Vec::new(),
            partition: None,
            global_unique: false,
            virtual_unique: false,
            audit: Vec::new(),
            unique_schema: Default::default(),
            sql_info: Default::default(),
            fingerprint: serde_json::json!({"absent":true,"db_name":db,"table_name":name})
                .to_string(),
        }
    }

    pub fn absent_mode(db: &str, name: &str, force: bool) -> Self {
        let mut table = Self::absent(db, name);
        if force {
            table.force_replicate = true;
            let mut schema: Value = serde_json::from_str(&table.fingerprint).unwrap();
            schema["force_replicate"] = Value::Bool(true);
            table.fingerprint = schema.to_string();
        }
        table
    }

    pub fn from_value_mode(v: &Value, db: &str, name: &str, force: bool) -> Result<Self> {
        let mut schema = v.clone();
        schema
            .as_object_mut()
            .context("table schema must be an object")?
            .remove("force_replicate");
        if force {
            schema["force_replicate"] = Value::Bool(true);
        }
        Self::from_value(&schema, db, name)
    }

    pub fn keyless(&self) -> bool {
        self.present() && self.keys.is_empty()
    }

    pub fn present(&self) -> bool {
        self.id != 0
    }
    pub fn has_generated(&self) -> Result<bool> {
        let schema: Value = serde_json::from_str(&self.fingerprint)?;
        Ok(schema["cols"].as_array().into_iter().flatten().any(|c| {
            c["generated_expr_string"]
                .as_str()
                .is_some_and(|s| !s.is_empty())
        }))
    }
    pub(crate) fn record_table_id(key: &[u8]) -> Option<i64> {
        if key.len() < 11 || key[0] != b't' || &key[9..11] != b"_r" {
            return None;
        }
        Some((u64::from_be_bytes(key[1..9].try_into().ok()?) ^ (1 << 63)) as i64)
    }

    pub(crate) fn record_table_index<'a>(
        tables: impl IntoIterator<Item = &'a Table>,
    ) -> std::collections::HashMap<i64, usize> {
        let mut index = std::collections::HashMap::new();
        for (position, table) in tables.into_iter().enumerate() {
            for &id in &table.physical {
                index.entry(id).or_insert(position);
            }
        }
        index
    }

    pub fn matches_key(&self, key: &[u8]) -> bool {
        Self::record_table_id(key).is_some_and(|id| self.physical.binary_search(&id).is_ok())
    }

    pub fn spans(&self) -> Vec<(Vec<u8>, Vec<u8>)> {
        self.physical
            .iter()
            .map(|id| {
                let mut prefix = vec![b't'];
                prefix.extend_from_slice(&((*id as u64) ^ (1 << 63)).to_be_bytes());
                prefix.extend_from_slice(b"_r");
                let start = comparable(&prefix);
                *prefix.last_mut().unwrap() += 1;
                (start, comparable(&prefix))
            })
            .collect()
    }

    pub async fn load(http: &reqwest::Client, url: &str, db: &str, name: &str) -> Result<Self> {
        Self::load_mode(http, url, db, name, false).await
    }
    pub async fn load_mode(
        http: &reqwest::Client,
        url: &str,
        db: &str,
        name: &str,
        force: bool,
    ) -> Result<Self> {
        let v: Value = http
            .get(url)
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?;
        Self::from_value_mode(&v, db, name, force)
    }

    pub fn from_value(v: &Value, db: &str, name: &str) -> Result<Self> {
        Self::parse_schema(v, db, name, true)
    }

    /// Decode native metadata without deciding source replication eligibility.
    /// Partition generators also accept keyless schemas. Preserve policy fields
    /// as supplied rather than marking that metadata as force-replicated.
    pub(crate) fn from_metadata(v: &Value, db: &str, name: &str) -> Result<Self> {
        Self::parse_schema(v, db, name, false)
    }

    fn parse_schema(v: &Value, db: &str, name: &str, require_handle: bool) -> Result<Self> {
        let db = v["db_name"].as_str().unwrap_or(db);
        let name = v["table_name"].as_str().unwrap_or(name);
        if v["absent"] == true {
            let mut table = Self::absent_mode(db, name, v["force_replicate"] == true);
            table.delivery(
                v["ticdc_rs_deferred_validation"] == true,
                v["ticdc_rs_filtered_data"] == true,
            )?;
            if let Some(target) = v.get("ticdc_rs_target") {
                table.set_target(serde_json::from_value(target.clone())?)?;
            }
            ensure!(
                v.get("ticdc_rs_target_fk_info").is_none(),
                "absent table has routed foreign keys"
            );
            return Ok(table);
        }
        let partition = crate::partition::Partition::parse(&v["partition"])?;
        let mut columns = Vec::new();
        let mut virtual_unique = false;
        for col in v["cols"].as_array().context("missing columns")? {
            ensure!(col["state"] == 5, "requires public columns");
            // A virtual unique value can change without appearing in either
            // KV image. Include hidden expression columns before projection.
            if !virtual_unique
                && col["generated_stored"] != true
                && col["generated_expr_string"]
                    .as_str()
                    .is_some_and(|expr| !expr.is_empty())
            {
                let name = col["name"]["O"].as_str().context("missing column name")?;
                virtual_unique = v["index_info"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .filter(|index| index["is_unique"] == true || index["is_primary"] == true)
                    .flat_map(|index| index["idx_cols"].as_array().into_iter().flatten())
                    .any(|key| {
                        key["name"]["O"]
                            .as_str()
                            .is_some_and(|n| n.eq_ignore_ascii_case(name))
                    });
            }
            if col["hidden"] == true {
                let name = col["name"]["O"]
                    .as_str()
                    .context("missing hidden column name")?;
                ensure!(
                    col["generated_expr_string"]
                        .as_str()
                        .is_some_and(|s| !s.is_empty())
                        && col["generated_stored"] != true
                        && v["index_info"]
                            .as_array()
                            .into_iter()
                            .flatten()
                            .any(|index| {
                                index["state"] == 5
                                    && index["is_primary"] != true
                                    && (col["type"]["Array"] != true || index["mv_index"] == true)
                                    && index["vector_index"].is_null()
                                    && index["idx_cols"].as_array().into_iter().flatten().any(
                                        |key| {
                                            key["name"]["O"]
                                                .as_str()
                                                .is_some_and(|n| n.eq_ignore_ascii_case(name))
                                        },
                                    )
                            }),
                    "unsupported hidden column; requires a virtual expression index column"
                );
                crate::expression::parse(col["generated_expr_string"].as_str().unwrap())?;
                continue;
            }
            ensure!(
                col["type"]["Array"] != true,
                "ARRAY columns require a hidden multi-valued index expression"
            );
            let tp = col["type"]["Tp"].as_u64().context("missing column type")?;
            ensure!(matches!(tp, 1|2|3|4|5|7|8|9|10|11|12|13|15|16|225|245|246|247|248|249|250|251|252|253|254),
                "unsupported column type {tp}; supported: integer, float, decimal, temporal, JSON, string/blob, bit, enum, set, year, VECTOR");
            let column = Column {
                id: col["id"].as_u64().context("missing column id")?,
                name: col["name"]["O"]
                    .as_str()
                    .context("missing column name")?
                    .into(),
                tp,
                flag: col["type"]["Flag"]
                    .as_u64()
                    .context("missing column flags")?,
                meta: col.clone(),
            };
            if tp == 225 {
                column.vector_dimension()?;
            }
            if tp == 246 {
                column.decimal_spec()?;
            }
            if matches!(tp, 7 | 11 | 12) {
                column.fsp()?;
            }
            if tp == 7 && col["version"].as_u64().unwrap_or(0) == 0 {
                ensure!(
                    ["default", "origin_default"].iter().all(|field| {
                        col[field].as_str().is_none_or(|text| {
                            text.eq_ignore_ascii_case("CURRENT_TIMESTAMP")
                                || text.starts_with("0000-00-00 00:00:00")
                        })
                    }),
                    "legacy TIMESTAMP default has no UTC timezone metadata"
                );
            }
            columns.push(column);
        }
        let primary = v["index_info"]
            .as_array()
            .into_iter()
            .flatten()
            .find(|i| i["is_primary"] == true);
        let integer = v["pk_is_handle"] == true;
        // Match TiCDC's implicit key: a public UNIQUE whose visible columns
        // are all NOT NULL. Internal expression columns never identify rows.
        let index = primary.or_else(|| {
            if integer {
                return None;
            }
            v["index_info"]
                .as_array()?
                .iter()
                .filter(|index| {
                    index["is_unique"] == true
                        && index["state"] == 5
                        && index["idx_cols"].as_array().is_some_and(|keys| {
                            !keys.is_empty()
                                && keys.iter().all(|key| {
                                    columns.iter().any(|col| {
                                        key["name"]["O"].as_str().is_some_and(|name| {
                                            col.name.eq_ignore_ascii_case(name) && col.flag & 1 != 0
                                        })
                                    })
                                })
                        })
                })
                .min_by_key(|index| {
                    (
                        index["idx_cols"].as_array().unwrap().len(),
                        index["id"].as_i64().unwrap_or_default(),
                    )
                })
        });
        let keys = if let Some(index) = index {
            index["idx_cols"]
                .as_array()
                .context("missing key columns")?
                .iter()
                .map(|c| {
                    let name = c["name"]["O"].as_str().context("missing key column name")?;
                    let position = columns
                        .iter()
                        .position(|col| col.name.eq_ignore_ascii_case(name))
                        .context("key column not found")?;
                    Ok((position, c["length"].as_u64().filter(|n| *n > 0)))
                })
                .collect::<Result<Vec<_>>>()?
        } else {
            columns
                .iter()
                .enumerate()
                .filter(|(_, c)| integer && c.flag & 2 != 0)
                .map(|(i, _)| (i, None))
                .collect()
        };
        ensure!(
            !require_handle || !keys.is_empty() || v["force_replicate"] == true,
            "requires a PRIMARY KEY or a UNIQUE key with all columns NOT NULL"
        );
        ensure!(!integer || keys.len() == 1, "invalid integer primary key");
        let id = v["id"].as_i64().context("missing table id")?;
        ensure!(id > 0, "invalid table ID");
        let mut prefix = vec![b't'];
        prefix.extend_from_slice(&((id as u64) ^ (1 << 63)).to_be_bytes());
        prefix.extend_from_slice(b"_r");
        let physical = partition
            .as_ref()
            .map(|p| p.ids.clone())
            .unwrap_or_else(|| vec![id]);
        let global_unique = partition.is_some()
            && v["index_info"]
                .as_array()
                .into_iter()
                .flatten()
                .any(|index| {
                    index["is_global"] == true
                        && (index["is_unique"] == true || index["is_primary"] == true)
                });
        let mut table = Self {
            id,
            db: db.into(),
            name: name.into(),
            qualified: format!("{}.{}", quote(db), quote(name)),
            target: None,
            target_fk_info: None,
            columns,
            keys,
            primary: primary.is_some() || integer,
            integer,
            common: v["is_common_handle"] == true,
            force_replicate: v["force_replicate"] == true,
            deferred_validation: v["ticdc_rs_deferred_validation"] == true,
            filtered_data: v["ticdc_rs_filtered_data"] == true,
            unique_schema: Default::default(),
            sql_info: Default::default(),
            fingerprint: fingerprint(v, db, name),
            physical,
            partition,
            global_unique,
            virtual_unique,
            prefix,
            audit: crate::audit::fields(v)?,
        };
        if let Some(target) = v.get("ticdc_rs_target") {
            table.set_target(serde_json::from_value(target.clone())?)?;
        }
        if let Some(keys) = v.get("ticdc_rs_target_fk_info") {
            table.set_target_fks(Some(keys.clone()))?;
        }
        Ok(table)
    }

    pub fn delivery(&mut self, deferred: bool, filtered: bool) -> Result<()> {
        self.deferred_validation = deferred;
        self.filtered_data = filtered;
        let mut value: Value = serde_json::from_str(&self.fingerprint)?;
        for (key, flag) in [
            ("ticdc_rs_deferred_validation", deferred),
            ("ticdc_rs_filtered_data", filtered),
        ] {
            if flag {
                value[key] = Value::Bool(true);
            } else {
                value
                    .as_object_mut()
                    .context("invalid table metadata")?
                    .remove(key);
            }
        }
        self.fingerprint = value.to_string();
        Ok(())
    }
    pub fn key_names(&self) -> String {
        if self.keyless() {
            return "_tidb_rowid".into();
        }
        self.keys
            .iter()
            .map(|(i, _)| quote(&self.columns[*i].name))
            .collect::<Vec<_>>()
            .join(",")
    }

    pub fn primary_sql(&self) -> String {
        self.keys
            .iter()
            .map(|(i, len)| {
                format!(
                    "{}{}",
                    quote(&self.columns[*i].name),
                    len.map(|n| format!("({n})")).unwrap_or_default()
                )
            })
            .collect::<Vec<_>>()
            .join(",")
    }

    pub fn key_literals(&self, values: &[String]) -> Result<Vec<String>> {
        self.keys
            .iter()
            .map(|(i, _)| self.columns[*i].literal(&values[*i]))
            .collect()
    }

    /// A lossy conflict key can serialize extra work, but using it for
    /// compaction could discard a distinct row. Text collations may fold
    /// characters or ignore trailing spaces differently from key_bytes.
    pub(crate) fn exact_compaction_handle(&self) -> bool {
        self.keys
            .iter()
            .all(|&(i, prefix)| prefix.is_none() && self.columns[i].exact_key_bytes())
    }

    /// Keep the single-column encoding used by the native writer. Frame
    /// composite keys so a zero byte in one value cannot move a field boundary.
    pub(crate) fn compaction_key(&self, keys: &[String]) -> Result<Vec<u8>> {
        ensure!(
            keys.len() == self.keys.len(),
            "compaction key length mismatch"
        );
        let mut out = Vec::new();
        for ((i, _), literal) in self.keys.iter().zip(keys) {
            let column = &self.columns[*i];
            ensure!(literal != "NULL", "NULL compaction handle");
            let bytes = column.key_bytes(literal)?;
            if self.keys.len() > 1 {
                out.extend((bytes.len() as u64).to_be_bytes());
                out.extend(bytes);
            } else {
                out.extend(bytes);
                out.push(0);
            }
        }
        Ok(out)
    }

    pub fn key_tuple(&self, keys: &[String]) -> Result<String> {
        self.key_tuple_using(keys, &mut |_, value| Ok(value.into()))
    }

    pub(crate) fn key_tuple_using(
        &self,
        keys: &[String],
        value: &mut impl FnMut(&Column, &str) -> Result<String>,
    ) -> Result<String> {
        if self.keyless() {
            ensure!(keys.len() == 1, "hidden row handle cursor length mismatch");
            return Ok(keys[0].parse::<i64>()?.to_string());
        }
        ensure!(keys.len() == self.keys.len(), "primary key length mismatch");
        self.keys
            .iter()
            .zip(keys)
            .map(|((i, _), v)| self.columns[*i].key_literal_using(v, value))
            .collect::<Result<Vec<_>>>()
            .map(|v| v.join(","))
    }

    pub fn row_predicate(&self, values: &[String]) -> Result<String> {
        ensure!(
            values.len() == self.columns.len(),
            "row value count mismatch"
        );
        self.preimage_predicate(
            &self
                .columns
                .iter()
                .zip(values)
                .filter(|(c, _)| !c.generated())
                .map(|(_, v)| v.clone())
                .collect::<Vec<_>>(),
            &mut |_, value| Ok(value.into()),
        )
    }
    fn preimage_predicate(
        &self,
        keys: &[String],
        render: &mut impl FnMut(&Column, &str) -> Result<String>,
    ) -> Result<String> {
        let columns = self
            .columns
            .iter()
            .filter(|c| !c.generated())
            .collect::<Vec<_>>();
        ensure!(
            keys.len() == columns.len(),
            "row preimage column count mismatch"
        );
        let mut predicates = Vec::new();
        for (column, value) in columns.into_iter().zip(keys) {
            let name = quote(&column.name);
            let rendered = if value == "NULL" {
                None
            } else {
                Some(render(column, value)?)
            };
            let value = rendered.as_deref().unwrap_or("NULL");
            predicates.push(if value == "NULL" {
                format!("{name} IS NULL")
            } else if column.tp == 245 {
                format!("BINARY CAST({name} AS CHAR CHARACTER SET utf8mb4)=BINARY CAST({value} AS CHAR CHARACTER SET utf8mb4)")
            } else if matches!(column.tp, 15 | 249..=254) {
                if column.collation().is_some_and(|(charset, _)| !utf8_charset(charset)) {
                    format!("BINARY CONVERT({name} USING utf8mb4)=BINARY CONVERT({value} USING utf8mb4)")
                } else {
                    format!("BINARY {name}=BINARY {value}")
                }
            } else {
                format!("{name}={value}")
            });
        }
        // Tables containing only deterministic generated columns have no
        // writable preimage: each physical row has the same visible values.
        Ok(if predicates.is_empty() {
            "1".into()
        } else {
            predicates.join(" AND ")
        })
    }
    pub fn predicate(&self, keys: &[String]) -> Result<String> {
        self.predicate_using(keys, &mut |_, value| Ok(value.into()))
    }

    pub(crate) fn predicate_using(
        &self,
        keys: &[String],
        value: &mut impl FnMut(&Column, &str) -> Result<String>,
    ) -> Result<String> {
        if self.keyless() {
            return self.preimage_predicate(keys, value);
        }

        ensure!(keys.len() == self.keys.len(), "primary key length mismatch");
        self.keys
            .iter()
            .zip(keys)
            .map(|((i, _), v)| {
                if v == "NULL" {
                    return Ok(format!("{} IS NULL", quote(&self.columns[*i].name)));
                }
                Ok(format!(
                    "{}={}",
                    quote(&self.columns[*i].name),
                    self.columns[*i].key_literal_using(v, value)?
                ))
            })
            .collect::<Result<Vec<_>>>()
            .map(|v| v.join(" AND "))
    }

    pub fn cursor(&self, text: &str) -> Result<Vec<String>> {
        if self.keyless() {
            return Ok(vec![text.parse::<i64>()?.to_string()]);
        }
        let values = if self.integer {
            vec![text.to_string()]
        } else {
            serde_json::from_str::<Vec<String>>(text)?
        };
        ensure!(
            values.len() == self.keys.len(),
            "snapshot cursor key count mismatch"
        );
        self.keys
            .iter()
            .zip(values)
            .map(|((i, _), v)| self.columns[*i].literal(&v))
            .collect()
    }

    pub fn cursor_text(&self, values: &[String]) -> Result<String> {
        ensure!(
            !self.keyless(),
            "a keyless snapshot cursor requires its hidden row handle"
        );
        let keys = self.key_literals(values)?;
        if self.integer {
            Ok(keys[0].clone())
        } else {
            Ok(serde_json::to_string(&keys)?)
        }
    }

    pub fn replace_prefix(&self) -> String {
        format!(
            "REPLACE INTO {} ({}) VALUES",
            self.target_qualified(),
            self.columns
                .iter()
                .filter(|c| !c.generated())
                .map(|c| quote(&c.name))
                .collect::<Vec<_>>()
                .join(",")
        )
    }

    pub fn update_sql(&self, values: &[String], keys: &[String]) -> Result<String> {
        self.update_sql_using(values, keys, &mut |_, value| Ok(value.into()))
    }

    pub(crate) fn update_sql_using(
        &self,
        values: &[String],
        keys: &[String],
        render: &mut impl FnMut(&Column, &str) -> Result<String>,
    ) -> Result<String> {
        ensure!(
            values.len() == self.columns.len(),
            "row value count mismatch"
        );
        let assignments = self
            .columns
            .iter()
            .zip(values)
            .filter(|(c, _)| !c.generated())
            .map(|(c, v)| {
                Ok(format!(
                    "{}={}",
                    quote(&c.name),
                    c.sql_parameter(v, &render(c, v)?)
                ))
            })
            .collect::<Result<Vec<_>>>()?
            .join(",");
        Ok(format!(
            "UPDATE {} SET {assignments} WHERE {} LIMIT 1",
            self.target_qualified(),
            self.predicate_using(keys, render)?
        ))
    }
    pub fn delete_sql(&self, values: &[String]) -> Result<String> {
        self.delete_sql_using(values, &mut |_, value| Ok(value.into()))
    }

    pub(crate) fn delete_sql_using(
        &self,
        values: &[String],
        render: &mut impl FnMut(&Column, &str) -> Result<String>,
    ) -> Result<String> {
        Ok(format!(
            "DELETE FROM {} WHERE {}{}",
            self.target_qualified(),
            self.predicate_using(values, render)?,
            if self.keyless() { " LIMIT 1" } else { "" }
        ))
    }

    pub fn needs_value(&self, i: usize) -> bool {
        !self.columns[i].generated() || self.keys.iter().any(|(key, _)| *key == i)
    }
    pub fn virtual_key(&self) -> bool {
        self.keys
            .iter()
            .any(|(i, _)| self.columns[*i].virtual_generated())
    }
    pub fn needs_old_value(&self) -> bool {
        self.present() && (!self.integer || self.virtual_key())
    }

    pub fn values_sql(&self, values: &[String]) -> String {
        self.columns
            .iter()
            .zip(values)
            .filter(|(c, _)| !c.generated())
            .map(|(column, value)| column.sql_literal(value))
            .collect::<Vec<_>>()
            .join(",")
    }

    pub(crate) fn values_sql_using(
        &self,
        values: &[String],
        render: &mut impl FnMut(&Column, &str) -> Result<String>,
    ) -> Result<String> {
        ensure!(
            values.len() == self.columns.len(),
            "row value count mismatch"
        );
        self.columns
            .iter()
            .zip(values)
            .filter(|(c, _)| !c.generated())
            .map(|(c, v)| Ok(c.sql_parameter(v, &render(c, v)?)))
            .collect::<Result<Vec<_>>>()
            .map(|v| v.join(","))
    }

    pub fn handle(&self, key: &[u8]) -> Result<Vec<Option<String>>> {
        ensure!(self.matches_key(key), "invalid record key prefix");
        let mut raw = &key[self.prefix.len()..];
        if !self.common {
            ensure!(raw.len() == 8, "invalid integer record key");
            if !self.integer {
                return Ok(vec![None; self.keys.len()]);
            }
            let bits = u64::from_be_bytes(raw.try_into()?) ^ (1 << 63);
            let col = &self.columns[self.keys[0].0];
            return Ok(vec![Some(if col.flag & 32 != 0 {
                bits.to_string()
            } else {
                (bits as i64).to_string()
            })]);
        }
        ensure!(raw.len() >= 9, "short common handle");
        let size = raw.len();
        let mut values = Vec::new();
        for (i, prefix) in &self.keys {
            let col = &self.columns[*i];
            let flag = take(&mut raw, 1)?[0];
            ensure!(
                match flag {
                    1 => matches!(col.tp, 15 | 253 | 254 | 249 | 250 | 251 | 252),
                    3 => matches!(col.tp, 1 | 2 | 3 | 8 | 9 | 13),
                    4 => matches!(
                        col.tp,
                        1 | 2 | 3 | 8 | 9 | 13 | 7 | 10 | 12 | 16 | 247 | 248
                    ),
                    5 => matches!(col.tp, 4 | 5),
                    6 => col.tp == 246,
                    7 => col.tp == 11,
                    _ => false,
                },
                "common handle datum/type mismatch"
            );
            let value = match flag {
                1 => {
                    let value = uncomparable(&mut raw)?;
                    // Old-collation sources omit the primary value from the
                    // row. Keep its reversible key as a fallback; a restored
                    // row value takes precedence for new collations.
                    if prefix.is_some() {
                        None
                    } else {
                        Some(col.value(&value)?)
                    }
                }
                3 | 4 | 7 => {
                    let bits = u64::from_be_bytes(take(&mut raw, 8)?.try_into()?)
                        ^ if flag == 4 { 0 } else { 1 << 63 };
                    Some(col.value(&bits.to_le_bytes())?)
                }
                5 => Some(col.value(take(&mut raw, 8)?)?),
                6 => {
                    let header = raw.get(..2).context("truncated decimal handle")?;
                    let length = 2 + decimal_size(usize::from(header[0]), usize::from(header[1]))?;
                    Some(col.value(take(&mut raw, length)?)?)
                }
                _ => bail!("unsupported common handle datum flag {flag}"),
            };
            values.push(value);
        }
        ensure!(
            raw.is_empty() || size == 9 && raw.iter().all(|b| *b == 0),
            "unexpected common handle trailer"
        );
        Ok(values)
    }

    pub fn key_values(&self, key: &[u8], raw: &[u8]) -> Result<Vec<String>> {
        if self.keyless() {
            ensure!(
                !raw.is_empty(),
                "a keyless row requires its complete old value"
            );
            let values = self.decode(raw, self.handle(key)?)?;
            return Ok(self
                .columns
                .iter()
                .zip(values)
                .filter(|(c, _)| !c.generated())
                .map(|(_, v)| v)
                .collect());
        }
        let handle = self.handle(key)?;
        let row = if raw.is_empty() {
            RowValues::Current(std::collections::HashMap::new())
        } else {
            user_row(raw)?
        };
        self.keys
            .iter()
            .zip(handle)
            .map(|((i, _), fallback)| {
                let col = &self.columns[*i];
                if let Some(data) = row.get(&col.id) {
                    return col.value(data.context("NULL primary key")?);
                }
                if !self.integer && !self.common && !raw.is_empty() {
                    // A type zero can mount an omitted field, but it cannot
                    // establish snapshot/keyset identity (notably a virtual
                    // generated key). Require an actual original default.
                    ensure!(
                        !col.meta["origin_default"].is_null()
                            || col.meta["origin_default_bit"].is_string(),
                        "missing replication key {} without an original default",
                        col.name
                    );
                    let value = col.original_default()?;
                    ensure!(value != "NULL", "NULL replication key {}", col.name);
                    return Ok(value);
                }
                let fallback = if raw.is_empty() && self.common && col.needs_restored() {
                    None
                } else {
                    fallback
                };
                fallback.with_context(|| {
                    format!(
                        "missing restored primary key {}; old value is required for DELETE",
                        col.name
                    )
                })
            })
            .collect()
    }

    pub fn decode(&self, raw: &[u8], handle: Vec<Option<String>>) -> Result<Vec<String>> {
        self.decode_projected(raw, handle, false, false)
    }
    pub fn stored_values(&self, key: &[u8], raw: &[u8]) -> Result<Vec<String>> {
        self.decode_projected(raw, self.handle(key)?, true, false)
    }
    /// Native event scanning splits updates changing any unique-index column,
    /// including nullable indexes which cannot serve as replication handles.
    pub fn unique_changed(&self, row: &crate::cdcpb::event::Row) -> Result<bool> {
        if row.op_type != 1 || row.old_value.is_empty() {
            return Ok(false);
        }
        let old = user_row(&row.old_value)?;
        let new = user_row(&row.value)?;
        let mut handles = HashMap::new();
        let mut handle_kinds = HashMap::new();
        if self.common {
            let mut raw = &row.key[self.prefix.len()..];
            for (i, _) in &self.keys {
                let col = &self.columns[*i];
                let kind = *raw.first().context("missing common handle datum")?;
                let value = legacy_value(&mut raw)?;
                handle_kinds.insert(col.id, kind);
                handles.insert(col.id, value);
            }
        } else if self.integer {
            let bits = u64::from_be_bytes(row.key[self.prefix.len()..].try_into()?) ^ (1 << 63);
            let col = &self.columns[self.keys[0].0];
            handle_kinds.insert(col.id, if col.flag & 32 != 0 { 9 } else { 8 });
            handles.insert(
                col.id,
                Some(Cow::Owned(legacy_integer(bits, col.flag & 32 == 0))),
            );
        }
        let schema = self.unique_index_schema()?;
        for column in &self.columns {
            // Native decodeRow validates SET values before checking any index.
            if column.tp == 248 {
                let count = column.meta["type"]["Elems"].as_array().map_or(0, Vec::len);
                for raw in [&old, &new] {
                    if let Some(Some(bytes)) = raw.get(&column.id) {
                        ensure!(
                            count >= 64 || uint(bytes)? >> count == 0,
                            "invalid number for SET"
                        );
                    }
                }
            }
            let indexed = column.flag & 4 != 0
                || schema["index_info"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .any(|index| {
                        (index["is_unique"] == true || index["is_primary"] == true)
                            && index["idx_cols"]
                                .as_array()
                                .into_iter()
                                .flatten()
                                .any(|key| {
                                    key["name"]["O"]
                                        .as_str()
                                        .is_some_and(|name| column.name.eq_ignore_ascii_case(name))
                                })
                    });
            if !indexed {
                continue;
            }
            // decodeRow does not fill an absent ordinary column with its DDL
            // default. Only the physical primary handle can restore a Datum.
            let value = |raw: &RowValues<'_>, v2: bool| -> Result<Option<String>> {
                let stored = raw.get(&column.id);
                let restored = stored.or_else(|| handles.get(&column.id).map(|v| v.as_deref()));
                let from_v2 = v2 && stored.is_some();
                let kind = if from_v2 {
                    if column.tp == 5 {
                        5
                    } else if column.tp != 13 && column.flag & 32 != 0 {
                        9
                    } else {
                        8
                    }
                } else {
                    raw.kind(&column.id)
                        .or_else(|| handle_kinds.get(&column.id).copied())
                        .unwrap_or(0)
                };
                match restored {
                    None | Some(None) => Ok(None),
                    Some(Some(bytes)) => Ok(Some(match column.tp {
                        1 | 2 | 3 | 8 | 9 | 13 | 5 if matches!(kind, 3 | 7 | 8) => {
                            format!("int:{}", sint(bytes)?)
                        }
                        1 | 2 | 3 | 8 | 9 | 13 | 5 if matches!(kind, 4 | 9) => {
                            format!("uint:{}", uint(bytes)?)
                        }
                        // V1 IsUKChanged unflatten uses the native zero vector.
                        225 if !from_v2 => hex_literal(&[0; 4]),
                        225 | 245 => hex_literal(bytes),
                        246 => format!(
                            "{}:{}",
                            hex_literal(bytes.get(..2).context("truncated decimal")?),
                            column.value(bytes)?
                        ),
                        4 => format!(
                            "{:x}",
                            (column.value(bytes)?.parse::<f64>()? as f32).to_bits()
                        ),
                        7 | 10 | 12 => uint(bytes)?.to_string(),
                        11 => sint(bytes)?.to_string(),
                        247 => {
                            let n = uint(bytes)?;
                            if n > column.meta["type"]["Elems"].as_array().map_or(0, Vec::len)
                                as u64
                            {
                                "0".into()
                            } else {
                                n.to_string()
                            }
                        }
                        _ => column.value(bytes)?,
                    })),
                }
            };
            if value(&old, row.old_value.first() == Some(&128))?
                != value(&new, row.value.first() == Some(&128))?
            {
                return Ok(true);
            }
        }
        Ok(false)
    }
    pub(crate) fn checksum_values(&self, key: &[u8], raw: &[u8]) -> Result<Vec<String>> {
        self.decode_projected(raw, self.handle(key)?, true, true)
    }
    pub fn read_value(&self, index: usize, stored_generated: bool) -> bool {
        self.needs_value(index) || (stored_generated && !self.columns[index].virtual_generated())
    }
    fn decode_projected(
        &self,
        raw: &[u8],
        handle: Vec<Option<String>>,
        stored_generated: bool,
        checksum: bool,
    ) -> Result<Vec<String>> {
        let row = user_row(raw)?;
        self.columns
            .iter()
            .enumerate()
            .map(|(i, col)| {
                if col.virtual_generated() || !self.read_value(i, stored_generated) {
                    return Ok("NULL".into());
                }
                if checksum && col.tp == 245 {
                    return Ok(if matches!(row.get(&col.id), Some(Some(_)))
                        || row.get(&col.id).is_none()
                            && (!col.meta["origin_default"].is_null() || col.flag & 1 != 0)
                    {
                        "JSON"
                    } else {
                        "NULL"
                    }
                    .into());
                }
                // ADD COLUMN can leave existing records without the new column.
                // Its original default, not the current default, reconstructs it.
                let Some(data) = row.get(&col.id) else {
                    if let Some(position) = self
                        .keys
                        .iter()
                        .position(|(key, _)| (self.integer || self.common) && *key == i)
                    {
                        return handle
                            .get(position)
                            .cloned()
                            .flatten()
                            .with_context(|| format!("missing restored primary key {}", col.name));
                    }
                    return col.original_default();
                };
                let Some(data) = data else {
                    return col.value_optional(None);
                };
                if checksum && matches!(col.tp, 4 | 5) {
                    ensure!(
                        column_value::packed_float(data)?.is_finite(),
                        "non-finite float"
                    );
                }
                col.value(data)
            })
            .collect()
    }

    pub fn wire_values(&self, key: &[u8], raw: &[u8]) -> Result<Vec<Value>> {
        let literals = self.decode_projected(raw, self.handle(key)?, true, false)?;
        let row = user_row(raw)?;
        self.columns
            .iter()
            .zip(literals)
            .map(|(col, literal)| {
                if col.virtual_generated() {
                    return Ok(Value::Null);
                }
                if col.tp == 245 {
                    return Ok(match row.get(&col.id) {
                        Some(Some(data)) => {
                            let ColumnValue::Text(text) = col.extract_col_value(Some(data))? else {
                                bail!("invalid extracted JSON value")
                            };
                            Value::String(String::from_utf8(text)?)
                        }
                        Some(None) => Value::Null,
                        None if col.meta["origin_default"].is_null() => {
                            if col.flag & 1 != 0 {
                                Value::String("null".into())
                            } else {
                                Value::Null
                            }
                        }
                        None => {
                            let text = col.meta["origin_default"]
                                .as_str()
                                .map(str::to_owned)
                                .unwrap_or_else(|| col.meta["origin_default"].to_string());
                            let _: Value = serde_json::from_str(&text)?;
                            Value::String(text)
                        }
                    });
                }
                col.wire_literal(&literal)
                    .with_context(|| format!("decode wire column {}", col.name))
            })
            .collect()
    }
    /// Native chunk.Row.ToString uses unquoted comma-separated field values.
    pub(crate) fn log_row(&self, values: &[Value]) -> Result<String> {
        self.columns
            .iter()
            .zip(values)
            .map(|(column, value)| {
                if value.is_null() {
                    return Ok("NULL".into());
                }
                if let Some(number) = value.as_u64() {
                    return Ok(match column.tp {
                        1 | 2 | 3 | 8 | 9 | 13 => (number as i64).to_string(),
                        // Native chunk.Row.ToString reads BIT's byte-backed value
                        // through GetInt64; SQL ExtractColVal still returns its number.
                        16 => (number.swap_bytes() as i64).to_string(),
                        247 | 248 => {
                            let elements = column.meta["type"]["Elems"]
                                .as_array()
                                .context("missing enum/set elements")?;
                            if column.tp == 247 {
                                number
                                    .checked_sub(1)
                                    .and_then(|n| elements.get(n as usize))
                                    .and_then(Value::as_str)
                                    .unwrap_or("")
                                    .to_owned()
                            } else {
                                elements
                                    .iter()
                                    .take(64)
                                    .enumerate()
                                    .filter(|(i, _)| number & (1u64 << i) != 0)
                                    .map(|(_, v)| v.as_str().unwrap_or(""))
                                    .collect::<Vec<_>>()
                                    .join(",")
                            }
                        }
                        _ => number.to_string(),
                    });
                }
                if let Some(text) = value.as_str() {
                    if column.tp == 245 {
                        return crate::json::checksum_from_text(text);
                    }
                    if matches!(column.tp, 249..=252) {
                        return Ok(String::from_utf8_lossy(&STANDARD.decode(text)?).into_owned());
                    }
                    if matches!(column.tp, 15 | 253 | 254) && column.flag & 128 != 0 {
                        let bytes = text
                            .as_bytes()
                            .chunks(4)
                            .map(|chunk| {
                                ensure!(
                                    chunk.len() == 4 && &chunk[..2] == b"\\x",
                                    "invalid binary row log value"
                                );
                                Ok(u8::from_str_radix(std::str::from_utf8(&chunk[2..])?, 16)?)
                            })
                            .collect::<Result<Vec<_>>>()?;
                        return Ok(String::from_utf8_lossy(&bytes).into_owned());
                    }
                    return Ok(text.to_owned());
                }
                Ok(if matches!(column.tp, 4 | 5) {
                    value
                        .as_f64()
                        .context("invalid floating row log value")?
                        .to_string()
                } else {
                    value.to_string()
                })
            })
            .collect::<Result<Vec<_>>>()
            .map(|values| values.join(", "))
    }

    pub fn wire_flags(&self) -> Result<Vec<u64>> {
        // The full schema includes every column. Parse it once for this row's
        // flag map rather than once per column, including for old images.
        let schema: Value = serde_json::from_str(&self.fingerprint)?;
        Ok(self
            .columns
            .iter()
            .enumerate()
            .map(|(index, column)| {
                let mut flag = if column.binary_charset() { 1 } else { 0 };
                if column.generated() {
                    flag |= 4;
                }
                if column.flag & 2 != 0 {
                    flag |= 8;
                }
                if column.flag & 4 != 0 {
                    flag |= 16;
                }
                if column.flag & 8 != 0 {
                    flag |= 32;
                }
                if column.flag & 1 == 0 {
                    flag |= 64;
                }
                if column.flag & 32 != 0 {
                    flag |= 128;
                }
                if self.integer && column.flag & 2 != 0 {
                    flag |= 2;
                }
                for key in schema["index_info"].as_array().into_iter().flatten() {
                    let Some(cols) = key["idx_cols"].as_array() else {
                        continue;
                    };
                    if cols
                        .iter()
                        .any(|c| c["name"]["O"].as_str() == Some(&column.name))
                    {
                        if key["is_primary"] == true {
                            flag |= 8;
                        } else if key["is_unique"] == true
                            && cols
                                .iter()
                                .all(|key| self.columns.iter().any(|c| key["name"]["O"] == c.name))
                        {
                            // A functional UNIQUE includes columns absent from the
                            // wire layout. Its visible subset is not a UNIQUE key;
                            // advertising it lets consumers delete a different row.
                            flag |= 16;
                        }
                        if cols.len() > 1 {
                            flag |= 32;
                        }
                        if !column.generated() && self.keys.iter().any(|(i, _)| *i == index) {
                            flag |= 2;
                        }
                    }
                }
                flag
            })
            .collect())
    }

    /// Build CREATE from the completed job's metadata: CREATE LIKE/CREATE TABLES
    /// must not reference unsynchronized source tables or replay unrelated DDL.
    pub fn create_sql(&self, mode: u64) -> Result<String> {
        let schema: Value = serde_json::from_str(&self.fingerprint)?;
        let mut definitions = self
            .columns
            .iter()
            .map(|c| c.definition(mode))
            .collect::<Result<Vec<_>>>()?;
        if self.primary {
            // TiDB must preserve the source handle layout so a nonclustered
            // primary key can later be dropped. MySQL ignores this comment.
            definitions.push(format!(
                "PRIMARY KEY ({}) /*T![clustered_index] {}CLUSTERED */{}",
                self.primary_sql(),
                if self.integer || self.common {
                    ""
                } else {
                    "NON"
                },
                global_index::suffix(
                    schema["index_info"]
                        .as_array()
                        .into_iter()
                        .flatten()
                        .any(|i| i["is_primary"] == true && i["is_global"] == true)
                )
            ));
        }
        definitions.extend(self.indexes(mode)?.into_iter().map(|(_, sql)| sql));
        definitions.extend(crate::foreign_key::definitions(&schema, &self.db)?);
        Ok(format!(
            "CREATE TABLE {} ({}) ENGINE=InnoDB DEFAULT CHARSET={} COLLATE={} COMMENT={}{}{}",
            self.target_qualified(),
            definitions.join(","),
            quote(schema["charset"].as_str().unwrap_or("utf8mb4")),
            quote(schema["collate"].as_str().unwrap_or("utf8mb4_bin")),
            sql_string(schema["comment"].as_str().unwrap_or(""), mode),
            self.partition
                .as_ref()
                .map(|p| p.sql(mode))
                .unwrap_or_default(),
            crate::ttl::options(&schema, mode)?
        ))
    }

    fn indexes(&self, mode: u64) -> Result<Vec<(String, String)>> {
        let schema: Value = serde_json::from_str(&self.fingerprint)?;
        let mut definitions = Vec::new();
        for index in schema["index_info"].as_array().into_iter().flatten() {
            if index["is_primary"] == true {
                continue;
            }
            let mut columns = Vec::new();
            for col in index["idx_cols"]
                .as_array()
                .context("missing index columns")?
            {
                let raw = index_column(&schema, col)?;
                let mut value = if raw["hidden"] == true {
                    ensure!(
                        col["length"].as_i64().is_none_or(|n| n <= 0),
                        "expression index cannot have a prefix length"
                    );
                    format!("({})", crate::expression::render_index(raw, mode)?)
                } else {
                    quote(col["name"]["O"].as_str().context("missing index column")?)
                };
                if let Some(length) = col["length"].as_i64().filter(|n| *n > 0) {
                    value += &format!("({length})");
                }
                columns.push(value);
            }
            let name = index["idx_name"]["O"]
                .as_str()
                .context("missing index name")?;
            definitions.push((
                name.into(),
                format!(
                    "{}KEY {} ({}){}{}{}",
                    if index["is_unique"] == true {
                        "UNIQUE "
                    } else {
                        ""
                    },
                    quote(name),
                    columns.join(","),
                    global_index::suffix(index["is_global"] == true),
                    if index["is_invisible"] == true {
                        " INVISIBLE"
                    } else {
                        ""
                    },
                    index["partial_condition_expr_string"]
                        .as_str()
                        .filter(|s| !s.is_empty())
                        .map(|s| crate::expression::render_generated(s, mode)
                            .map(|s| format!(" WHERE {s}")))
                        .transpose()?
                        .unwrap_or_default()
                ),
            ));
        }
        Ok(definitions)
    }

    /// Column DDL uses metadata so TIMESTAMP defaults are UTC, independent of
    /// the source SQL session. One ALTER also handles column order and indexes.
    pub fn alter_sql(&self, next: &Table, mode: u64, lineage: &[(u64, u64)]) -> Result<String> {
        let old_id = |id| {
            lineage
                .iter()
                .find(|(new, _)| *new == id)
                .map(|(_, old)| *old)
                .unwrap_or(id)
        };
        let old_indexes = self.indexes(mode)?;
        let new_indexes = next.indexes(mode)?;
        let mut changes = old_indexes
            .iter()
            .filter(|index| !new_indexes.contains(index))
            .map(|(name, _)| format!("DROP INDEX {}", quote(name)))
            .collect::<Vec<_>>();
        // Keep an ordered subsequence of existing columns. Prefer retaining
        // base columns: needless CHANGE on a dependency can be rejected by TiDB.
        let candidates = next
            .columns
            .iter()
            .filter_map(|c| {
                self.columns
                    .iter()
                    .position(|old| old.id == old_id(c.id))
                    .map(|p| {
                        (
                            old_id(c.id),
                            p,
                            if self.columns[p].generated() {
                                1
                            } else {
                                next.columns.len() + 1
                            },
                        )
                    })
            })
            .collect::<Vec<_>>();
        let mut score = vec![0; candidates.len()];
        let mut previous = vec![None; candidates.len()];
        for i in 0..candidates.len() {
            score[i] = candidates[i].2;
            for j in 0..i {
                if candidates[j].1 < candidates[i].1 && score[j] + candidates[i].2 > score[i] {
                    score[i] = score[j] + candidates[i].2;
                    previous[i] = Some(j);
                }
            }
        }
        let mut stable = std::collections::HashSet::new();
        let mut cursor = (0..candidates.len()).max_by_key(|i| score[*i]);
        while let Some(i) = cursor {
            stable.insert(candidates[i].0);
            cursor = previous[i];
        }
        for old in &self.columns {
            if !next.columns.iter().any(|c| old_id(c.id) == old.id) {
                changes.push(format!("DROP COLUMN {}", quote(&old.name)));
            }
        }
        for (i, col) in next.columns.iter().enumerate() {
            let definition = col.definition(mode)?;
            let id = old_id(col.id);
            let moved = !stable.contains(&id);
            let action = if let Some(old) = self.columns.iter().find(|c| c.id == id) {
                ensure!(
                    (old.tp == 7) == (col.tp == 7),
                    "TIMESTAMP type conversion requires the source session time zone"
                );
                if old.definition(mode)? == definition && !moved {
                    continue;
                }
                format!("CHANGE COLUMN {}", quote(&old.name))
            } else {
                "ADD COLUMN".into()
            };
            // Appended new columns already follow the statement's ADD order.
            // TiDB cannot resolve AFTER against another column in this batch.
            let appended = self.columns.iter().all(|old| old.id != id)
                && next.columns[i..]
                    .iter()
                    .all(|next| self.columns.iter().all(|old| old.id != old_id(next.id)));
            let position = if !moved || appended {
                String::new()
            } else if i == 0 {
                "FIRST".into()
            } else {
                format!("AFTER {}", quote(&next.columns[i - 1].name))
            };
            changes.push(format!("{action} {definition} {position}"));
        }
        changes.extend(
            new_indexes
                .iter()
                .filter(|index| !old_indexes.contains(index))
                .map(|(_, sql)| format!("ADD {sql}")),
        );
        let old: Value = serde_json::from_str(&self.fingerprint)?;
        let schema: Value = serde_json::from_str(&next.fingerprint)?;
        if old["charset"] != schema["charset"] || old["collate"] != schema["collate"] {
            changes.push(format!(
                "DEFAULT CHARACTER SET {} COLLATE {}",
                quote(schema["charset"].as_str().unwrap_or("utf8mb4")),
                quote(schema["collate"].as_str().unwrap_or("utf8mb4_bin"))
            ));
        }
        if changes.is_empty() || old["comment"] != schema["comment"] {
            changes.push(format!(
                "COMMENT={}",
                sql_string(schema["comment"].as_str().unwrap_or(""), mode)
            ));
        }
        Ok(format!(
            "ALTER TABLE {} {}",
            self.target_qualified(),
            changes.join(",")
        ))
    }
}

/// Index offsets include internal expression columns. Resolve by name rather
/// than indexing the visible row layout with an offset from TableInfo.
pub(crate) fn index_column<'a>(schema: &'a Value, key: &Value) -> Result<&'a Value> {
    let name = key["name"]["O"].as_str().context("missing index column")?;
    schema["cols"]
        .as_array()
        .context("missing columns")?
        .iter()
        .find(|col| {
            col["name"]["O"]
                .as_str()
                .is_some_and(|n| n.eq_ignore_ascii_case(name))
        })
        .context("index column not found")
}

pub(crate) fn sql_string(text: &str, mode: u64) -> String {
    let text = if mode & (1 << 20) == 0 {
        text.replace('\\', "\\\\")
    } else {
        text.into()
    };
    format!("'{}'", text.replace('\'', "''"))
}
pub(crate) fn hex_literal(data: &[u8]) -> String {
    let mut out = String::with_capacity(data.len() * 2 + 3);
    out.push_str("X'");
    const HEX: &[u8; 16] = b"0123456789abcdef";
    for &byte in data {
        out.push(HEX[(byte >> 4) as usize] as char);
        out.push(HEX[(byte & 15) as usize] as char);
    }
    out.push('\'');
    out
}

fn utf8_charset(charset: &str) -> bool {
    matches!(charset, "utf8" | "utf8mb3" | "utf8mb4")
}

/// TiKV stores nonbinary strings as UTF-8, including GBK and latin1 columns.
/// Introduce the source encoding before MySQL converts to the target column.
pub(crate) fn charset_literal(literal: &str, charset: &str) -> String {
    if literal.starts_with("X'")
        && !charset.is_empty()
        && charset != "binary"
        && !utf8_charset(charset)
    {
        format!("CONVERT({literal} USING utf8mb4)")
    } else {
        literal.into()
    }
}

impl Column {
    pub(crate) fn metadata(&self) -> &Value {
        &self.meta
    }
    pub fn generated_expr(&self) -> &str {
        self.meta["generated_expr_string"].as_str().unwrap_or("")
    }
    pub fn generated(&self) -> bool {
        !self.generated_expr().is_empty()
    }
    pub fn virtual_generated(&self) -> bool {
        self.generated() && self.meta["generated_stored"] != true
    }
    pub fn collation(&self) -> Option<(&str, &str)> {
        let field = &self.meta["type"];
        let charset = field["Charset"].as_str()?;
        if charset == "binary" {
            None
        } else {
            Some((charset, field["Collate"].as_str()?))
        }
    }

    pub(crate) fn exact_key_bytes(&self) -> bool {
        !matches!(self.tp, 15 | 249..=254)
            || self.binary_charset()
            || self.meta["type"]["Collate"] == "utf8mb4_0900_bin"
    }

    pub(crate) fn key_bytes(&self, literal: &str) -> Result<Vec<u8>> {
        Ok(match self.tp {
            4 => (literal.parse::<f32>()?).to_string().into_bytes(),
            5 => (literal.parse::<f64>()?).to_string().into_bytes(),
            7 | 10 | 11 | 12 | 225 => literal
                .strip_prefix('\'')
                .and_then(|s| s.strip_suffix('\''))
                .context("invalid compaction literal")?
                .as_bytes()
                .to_vec(),
            15 | 249..=254 => {
                let text = literal
                    .strip_prefix("X'")
                    .and_then(|s| s.strip_suffix('\''))
                    .context("invalid compaction byte literal")?;
                ensure!(text.len() % 2 == 0, "invalid compaction HEX length");
                let bytes = (0..text.len())
                    .step_by(2)
                    .map(|i| u8::from_str_radix(&text[i..i + 2], 16))
                    .collect::<std::result::Result<Vec<_>, _>>()?;
                if self
                    .collation()
                    .is_some_and(|(_, collation)| collation.ends_with("_ci"))
                {
                    let mut lower = String::new();
                    let mut rest = bytes.as_slice();
                    while !rest.is_empty() {
                        let valid = match std::str::from_utf8(rest) {
                            Ok(_) => rest.len(),
                            Err(error) => error.valid_up_to(),
                        };
                        for c in std::str::from_utf8(&rest[..valid])?.chars() {
                            lower.push(c.to_lowercase().next().unwrap());
                        }
                        rest = &rest[valid..];
                        if !rest.is_empty() {
                            // Go DecodeRune consumes one invalid byte.
                            lower.push('\u{fffd}');
                            rest = &rest[1..];
                        }
                    }
                    lower.into_bytes()
                } else {
                    bytes
                }
            }
            _ => literal.as_bytes().to_vec(),
        })
    }

    fn needs_restored(&self) -> bool {
        self.collation().is_some_and(|(_, collation)| {
            collation != "utf8mb4_0900_bin"
                && (matches!(self.tp, 15 | 253) || !collation.ends_with("_bin"))
        })
    }

    fn literal(&self, text: &str) -> Result<String> {
        match self.tp {
            1 | 2 | 3 | 8 | 9 | 13 | 16 | 247 | 248 => Ok(text.parse::<i128>()?.to_string()),
            4 | 5 => {
                let n: f64 = text.parse()?;
                ensure!(n.is_finite(), "non-finite key");
                Ok(format!("{n:e}"))
            }
            246 => decimal_literal(text),
            225 => crate::vector::sql(
                text.strip_prefix('\'')
                    .and_then(|v| v.strip_suffix('\''))
                    .context("invalid VECTOR literal")?,
                self.vector_dimension()?,
            ),
            7 | 10 | 11 | 12 => temporal_literal(
                text.strip_prefix('\'')
                    .and_then(|v| v.strip_suffix('\''))
                    .context("invalid temporal cursor")?,
            ),
            _ => {
                let hex = text
                    .strip_prefix("X'")
                    .and_then(|v| v.strip_suffix('\''))
                    .context("invalid binary cursor")?;
                ensure!(
                    hex.len() % 2 == 0 && hex.bytes().all(|b| b.is_ascii_hexdigit()),
                    "invalid binary cursor"
                );
                Ok(format!("X'{hex}'"))
            }
        }
    }


    pub(crate) fn key_literal_using(
        &self,
        text: &str,
        render: &mut impl FnMut(&Column, &str) -> Result<String>,
    ) -> Result<String> {
        let value = self.literal(text)?;
        let literal = self.sql_parameter(&value, &render(self, &value)?);
        if let Some((charset, collation)) = self
            .collation()
            .filter(|_| matches!(self.tp, 15 | 253 | 254 | 249 | 250 | 251 | 252))
        {
            Ok(format!(
                "CONVERT({literal} USING {}) COLLATE {}",
                quote(charset),
                quote(collation)
            ))
        } else {
            Ok(literal)
        }
    }

    pub(crate) fn sql_literal(&self, literal: &str) -> String {
        self.sql_parameter(literal, literal)
    }

    pub(crate) fn sql_parameter(&self, literal: &str, parameter: &str) -> String {
        let charset = self.meta["type"]["Charset"].as_str().unwrap_or("binary");
        if matches!(self.tp, 15 | 249..=254)
            && literal.starts_with("X'")
            && !charset.is_empty()
            && charset != "binary"
            && !utf8_charset(charset)
        {
            format!("CONVERT({parameter} USING utf8mb4)")
        } else {
            parameter.into()
        }
    }

    pub fn binary_charset(&self) -> bool {
        self.meta["type"]["Charset"] == "binary"
    }
    pub fn wire_literal(&self, literal: &str) -> Result<Value> {
        if literal == "NULL" {
            return Ok(Value::Null);
        }
        Ok(match self.tp {
            1 | 2 | 3 | 8 | 9 | 13 if self.flag & 32 == 0 => Value::from(literal.parse::<i64>()?),
            1 | 2 | 3 | 8 | 9 | 13 | 16 | 247 | 248 => Value::from(literal.parse::<u64>()?),
            4 => {
                let value = literal.parse::<f32>()?;
                ensure!(value.is_finite(), "non-finite wire float");
                serde_json::from_str(&value.to_string())?
            }
            5 => {
                let value = literal.parse::<f64>()?;
                ensure!(value.is_finite(), "non-finite wire double");
                Value::from(value)
            }
            246 => Value::String(literal.into()),
            7 | 10 | 11 | 12 => Value::String(
                literal
                    .strip_prefix('\'')
                    .and_then(|s| s.strip_suffix('\''))
                    .context("invalid temporal wire literal")?
                    .into(),
            ),
            225 => Value::String(crate::vector::text(
                literal
                    .strip_prefix('\'')
                    .and_then(|s| s.strip_suffix('\''))
                    .context("invalid VECTOR wire literal")?,
                self.vector_dimension()?,
            )?),
            245 => anyhow::bail!("JSON wire values require typed source JSON"),
            _ => {
                let hex = literal
                    .strip_prefix("X'")
                    .and_then(|s| s.strip_suffix('\''))
                    .context("invalid wire byte literal")?;
                ensure!(hex.len() % 2 == 0, "invalid wire HEX length");
                let bytes = (0..hex.len())
                    .step_by(2)
                    .map(|i| u8::from_str_radix(&hex[i..i + 2], 16))
                    .collect::<std::result::Result<Vec<_>, _>>()?;
                if matches!(self.tp, 249..=252) {
                    Value::String(STANDARD.encode(bytes))
                } else if self.flag & 128 != 0 {
                    Value::String(bytes.iter().map(|b| format!("\\x{b:02x}")).collect())
                } else {
                    Value::String(String::from_utf8(bytes)?)
                }
            }
        })
    }

    /// Re-encode decoded datums for TiDB's raw checksum calculation. Unknown
    /// historical columns remain in the original row, as in ChunkDecoder.
    pub(crate) fn checksum_value(&self, literal: &str, original: &[u8]) -> Result<Vec<u8>> {
        fn integer(n: u64, signed: bool) -> Vec<u8> {
            let width = if signed {
                let n = n as i64;
                if i8::try_from(n).is_ok() {
                    1
                } else if i16::try_from(n).is_ok() {
                    2
                } else if i32::try_from(n).is_ok() {
                    4
                } else {
                    8
                }
            } else if n <= u8::MAX as u64 {
                1
            } else if n <= u16::MAX as u64 {
                2
            } else if n <= u32::MAX as u64 {
                4
            } else {
                8
            };
            n.to_le_bytes()[..width].to_vec()
        }
        Ok(match self.tp {
            225 => crate::vector::encode(
                self.wire_literal(literal)?
                    .as_str()
                    .context("invalid VECTOR checksum")?,
            )?,
            1 | 2 | 3 | 8 | 9 | 13 | 16 | 247 | 248 => integer(
                literal.parse::<i128>()? as u64,
                self.flag & 32 == 0 && !matches!(self.tp, 16 | 247 | 248),
            ),
            4 | 5 => {
                let f = if self.tp == 4 {
                    f64::from(literal.parse::<f32>()?)
                } else {
                    literal.parse::<f64>()?
                };
                ensure!(f.is_finite(), "non-finite checksum float");
                let bits = f.to_bits();
                let encoded = if bits & (1 << 63) != 0 {
                    !bits
                } else {
                    bits | (1 << 63)
                };
                encoded.to_be_bytes().to_vec()
            }
            246 => encode_decimal_checksum(literal, original)?,
            245 => original.to_vec(),
            7 | 10 | 11 | 12 => {
                let text = literal.trim_matches('\'');
                let (whole, fraction) = text.split_once('.').unwrap_or((text, ""));
                ensure!(fraction.len() <= 6, "invalid checksum temporal fraction");
                let micro = if fraction.is_empty() {
                    0
                } else {
                    fraction.parse::<u64>()? * 10u64.pow(6 - fraction.len() as u32)
                };
                let n = if self.tp == 11 {
                    let negative = whole.starts_with('-');
                    let parts = whole
                        .trim_start_matches('-')
                        .split(':')
                        .map(str::parse::<u64>)
                        .collect::<std::result::Result<Vec<_>, _>>()?;
                    ensure!(parts.len() == 3, "invalid checksum TIME");
                    let nanos =
                        ((parts[0] * 3600 + parts[1] * 60 + parts[2]) * 1_000_000 + micro) * 1000;
                    if negative {
                        (-(nanos as i64)) as u64
                    } else {
                        nanos
                    }
                } else {
                    let parts = whole
                        .split(['-', ' ', ':'])
                        .map(str::parse::<u64>)
                        .collect::<std::result::Result<Vec<_>, _>>()?;
                    ensure!(
                        parts.len() == 3 || parts.len() == 6,
                        "invalid checksum date/time"
                    );
                    let ymd = ((parts[0] * 13 + parts[1]) << 5) | parts[2];
                    let hms = if parts.len() == 6 {
                        (parts[3] << 12) | (parts[4] << 6) | parts[5]
                    } else {
                        0
                    };
                    (((ymd << 17) | hms) << 24) | micro
                };
                integer(n, self.tp == 11)
            }
            _ => {
                let hex = literal
                    .strip_prefix("X'")
                    .and_then(|s| s.strip_suffix('\''))
                    .context("invalid checksum byte literal")?;
                ensure!(hex.len() % 2 == 0, "invalid checksum HEX length");
                (0..hex.len())
                    .step_by(2)
                    .map(|i| u8::from_str_radix(&hex[i..i + 2], 16))
                    .collect::<std::result::Result<Vec<_>, _>>()?
            }
        })
    }

    fn value(&self, data: &[u8]) -> Result<String> {
        self.value_optional(Some(data))
    }

    fn original_default(&self) -> Result<String> {
        self.default_literal(true)
    }

    fn default_literal(&self, original: bool) -> Result<String> {
        let (field, bits) = if original {
            ("origin_default", "origin_default_bit")
        } else {
            ("default", "default_bit")
        };
        if let Some(bits) = self.meta[bits].as_str() {
            let bytes = STANDARD.decode(bits)?;
            ensure!(bytes.len() <= 8, "BIT default exceeds 64 bits");
            return Ok(bytes
                .iter()
                .fold(0u64, |value, byte| value << 8 | u64::from(*byte))
                .to_string());
        }
        let v = &self.meta[field];
        if v.is_null() {
            if original && self.flag & 1 != 0 {
                return self.zero_literal();
            }
            return Ok("NULL".into());
        }
        let text = v
            .as_str()
            .map(String::from)
            .unwrap_or_else(|| v.to_string());
        match self.tp {
            1 | 2 | 3 | 8 | 9 | 13 => Ok(text.parse::<i128>()?.to_string()),
            4 | 5 => {
                let number: f64 = text.parse()?;
                ensure!(number.is_finite(), "non-finite default");
                Ok(format!("{number:e}"))
            }
            246 => decimal_literal(&text),
            245 => crate::json::sql(&text),
            225 => crate::vector::sql(&text, self.vector_dimension()?),
            7 | 10 | 11 | 12 => temporal_literal(&text),
            16 => Ok(text
                .as_bytes()
                .iter()
                .fold(0u64, |value, byte| value << 8 | u64::from(*byte))
                .to_string()),
            247 if original => {
                let elems = self.meta["type"]["Elems"]
                    .as_array()
                    .context("missing ENUM elements")?;
                let value = elems
                    .iter()
                    .position(|e| e.as_str() == Some(&text))
                    .map(|i| i + 1);
                ensure!(
                    value.is_some() || text.is_empty(),
                    "unknown original ENUM default"
                );
                Ok(value.unwrap_or(0).to_string())
            }
            248 if original => {
                let elems = self.meta["type"]["Elems"]
                    .as_array()
                    .context("missing SET elements")?;
                ensure!(elems.len() <= 64, "SET exceeds 64 elements");
                let mut bits = 0u64;
                for name in text.split(',').filter(|s| !s.is_empty()) {
                    let i = elems
                        .iter()
                        .position(|e| e.as_str() == Some(name))
                        .context("unknown original SET default")?;
                    bits |= 1u64 << i;
                }
                Ok(bits.to_string())
            }
            _ => Ok(hex_literal(text.as_bytes())),
        }
    }

    // Native Mounter.getDefaultOrZeroValue uses the type zero when a field is
    // absent, NOT NULL, and has no OriginDefaultValue. DROP COLUMN can omit a
    // field while older public metadata still describes it.
    fn zero_literal(&self) -> Result<String> {
        match self.tp {
            1 | 2 | 3 | 4 | 5 | 8 | 9 | 13 | 16 | 246 | 248 => Ok("0".into()),
            15 | 249..=254 => Ok(hex_literal(b"")),
            7 | 12 => temporal_literal("0000-00-00 00:00:00"),
            10 => temporal_literal("0000-00-00"),
            11 => {
                // Bare ColumnInfo in the original scalar helper has unspecified
                // precision. Decoded chunk rows retain their declared precision.
                let precision = if self.meta["type"]["Decimal"] == -1 {
                    0
                } else {
                    self.fsp()?
                };
                let text = if precision == 0 {
                    "00:00:00".into()
                } else {
                    format!("00:00:00.{}", "0".repeat(precision as usize))
                };
                temporal_literal(&text)
            }
            // These legacy types have a NULL datum in the original helper.
            // Table admission still rejects their unsupported schemas.
            14 | 255 => Ok("NULL".into()),
            245 => crate::json::sql("null"),
            247 => {
                ensure!(
                    self.meta["type"]["Elems"]
                        .as_array()
                        .is_some_and(|elements| !elements.is_empty()),
                    "missing ENUM zero element"
                );
                Ok("1".into())
            }
            _ => bail!(
                "unsupported zero value for omitted column {} type {}",
                self.name,
                self.tp
            ),
        }
    }

    fn definition(&self, mode: u64) -> Result<String> {
        let field = &self.meta["type"];
        let mut kind = self.kind().to_string();
        if let Some(length) = self.length() {
            kind += &format!("({length})");
        }
        if matches!(self.tp, 247 | 248) {
            let elems = field["Elems"]
                .as_array()
                .context("missing enum/set values")?;
            kind += &format!(
                "({})",
                elems
                    .iter()
                    .map(|v| Ok(sql_string(
                        v.as_str().context("invalid enum/set value")?,
                        mode
                    )))
                    .collect::<Result<Vec<_>>>()?
                    .join(",")
            );
        }
        if matches!(self.tp, 4 | 5) && field["Decimal"].as_i64().is_some_and(|n| n >= 0) {
            kind += &format!("({},{})", field["Flen"], field["Decimal"]);
        }
        if self.tp == 246 {
            let (precision, scale) = self.decimal_spec()?;
            kind += &format!("({precision},{scale})");
        }
        if matches!(self.tp, 7 | 11 | 12) {
            kind += &format!("({})", self.fsp()?);
        }
        if matches!(self.tp, 1 | 2 | 3 | 8 | 9 | 4 | 5 | 246) && self.flag & 32 != 0 {
            kind += " UNSIGNED";
        }
        if let Some(charset) = field["Charset"].as_str().filter(|s| *s != "binary") {
            kind += &format!(
                " CHARACTER SET {} COLLATE {}",
                quote(charset),
                quote(
                    field["Collate"]
                        .as_str()
                        .context("missing column collation")?
                )
            );
        }
        if self.generated() {
            kind += &format!(
                " GENERATED ALWAYS AS ({}) {}",
                crate::expression::render_generated(self.generated_expr(), mode)?,
                if self.virtual_generated() {
                    "VIRTUAL"
                } else {
                    "STORED"
                }
            );
        }
        kind += if self.flag & 1 == 0 {
            " NULL"
        } else {
            " NOT NULL"
        };
        if self.generated() {
            // Generated columns have no explicit default or ON UPDATE value.
        } else if self.flag & 512 != 0 {
            kind += " AUTO_INCREMENT";
        } else if !self.meta["default"].is_null() || !self.meta["default_bit"].is_null() {
            let value = if self.meta["default_is_expr"] == true {
                self.meta["default"]
                    .as_str()
                    .context("invalid default expression")?
                    .to_string()
            } else if matches!(self.tp, 7 | 12) && self.meta["default"] == "CURRENT_TIMESTAMP" {
                format!("CURRENT_TIMESTAMP({})", self.fsp()?)
            } else if matches!(
                self.tp,
                7 | 10 | 11 | 12 | 15 | 247 | 248 | 249 | 250 | 251 | 252 | 253 | 254
            ) {
                sql_string(
                    self.meta["default"]
                        .as_str()
                        .context("invalid string default")?,
                    mode,
                )
            } else {
                self.default_literal(false)?
            };
            let expression = self.meta["default_is_expr"] == true;
            kind += &format!(
                " DEFAULT {}",
                if expression {
                    format!("({value})")
                } else {
                    value
                }
            );
        }
        if self.flag & 8192 != 0 && matches!(self.tp, 7 | 12) {
            kind += &format!(" ON UPDATE CURRENT_TIMESTAMP({})", self.fsp()?);
        }
        if let Some(comment) = self.meta["comment"].as_str().filter(|s| !s.is_empty()) {
            kind += &format!(" COMMENT {}", sql_string(comment, mode));
        }
        Ok(format!("{} {kind}", quote(&self.name)))
    }

    pub fn kind(&self) -> &str {
        let binary = self.meta["type"]["Charset"] == "binary";
        match self.tp {
            1 => "tinyint",
            2 => "smallint",
            3 => "int",
            8 => "bigint",
            9 => "mediumint",
            13 => "year",
            4 => "float",
            5 => "double",
            7 => "timestamp",
            10 => "date",
            11 => "time",
            12 => "datetime",
            246 => "decimal",
            245 => "json",
            225 => "vector",
            16 => "bit",
            247 => "enum",
            248 => "set",
            15 | 253 => {
                if binary {
                    "varbinary"
                } else {
                    "varchar"
                }
            }
            254 => {
                if binary {
                    "binary"
                } else {
                    "char"
                }
            }
            249 => {
                if binary {
                    "tinyblob"
                } else {
                    "tinytext"
                }
            }
            250 => {
                if binary {
                    "mediumblob"
                } else {
                    "mediumtext"
                }
            }
            251 => {
                if binary {
                    "longblob"
                } else {
                    "longtext"
                }
            }
            _ => {
                if binary {
                    "blob"
                } else {
                    "text"
                }
            }
        }
    }

    pub fn canal_type(&self, full: bool) -> Result<String> {
        let mut kind = self.kind().to_string();
        let field = &self.meta["type"];
        if full {
            match self.tp {
                15 | 16 | 253 | 254 => {
                    kind += &format!("({})", self.length().context("missing type length")?)
                }
                225 => {
                    if let Some(n) = self.vector_dimension()? {
                        kind += &format!("({n})");
                    }
                }
                246 => {
                    let (p, s) = self.decimal_spec()?;
                    kind += &format!("({p},{s})");
                }
                7 | 11 | 12 if self.fsp()? > 0 => kind += &format!("({})", self.fsp()?),
                4 | 5 if field["Decimal"].as_i64().is_some_and(|n| n > 0) => {
                    kind += &format!("({},{})", field["Flen"], field["Decimal"])
                }
                247 | 248 => {
                    let elems = field["Elems"]
                        .as_array()
                        .context("missing enum/set elements")?;
                    kind += &format!(
                        "({})",
                        elems
                            .iter()
                            .map(|v| {
                                let text = v.as_str().context("invalid enum/set element")?;
                                Ok(format!(
                                    "'{}'",
                                    text.replace('\0', "\\0")
                                        .replace('\n', "\\n")
                                        .replace('\r', "\\r")
                                        .replace('\'', "''")
                                ))
                            })
                            .collect::<Result<Vec<_>>>()?
                            .join(",")
                    );
                }
                1 | 2 | 3 | 8 | 9 => kind += &format!("({})", field["Flen"]),
                13 => kind += &format!("({})", field["Flen"]),
                _ => {}
            }
        }
        if self.flag & 32 != 0 && !matches!(self.tp, 13 | 16) {
            kind += " unsigned";
        }
        if self.flag & 64 != 0 && self.tp != 13 {
            kind += " zerofill";
        }
        Ok(kind)
    }

    pub fn length(&self) -> Option<u64> {
        if matches!(self.tp, 15 | 253 | 254 | 16 | 225) {
            self.meta["type"]["Flen"].as_u64()
        } else {
            None
        }
    }

    pub(crate) fn vector_dimension(&self) -> Result<Option<usize>> {
        crate::vector::dimension(
            self.meta["type"]["Flen"]
                .as_i64()
                .context("missing VECTOR dimension")?,
        )
    }

    pub fn decimal_spec(&self) -> Result<(u64, u64)> {
        let precision = self.meta["type"]["Flen"]
            .as_u64()
            .context("missing decimal precision")?;
        let scale = self.meta["type"]["Decimal"]
            .as_u64()
            .context("missing decimal scale")?;
        ensure!(
            (1..=65).contains(&precision) && scale <= 30 && scale <= precision,
            "invalid decimal precision/scale"
        );
        Ok((precision, scale))
    }

    pub fn fsp(&self) -> Result<u32> {
        let fsp = self.meta["type"]["Decimal"]
            .as_u64()
            .context("missing temporal precision")?;
        ensure!(fsp <= 6, "invalid temporal precision");
        Ok(fsp as u32)
    }
}
#[cfg(test)]
include!("inline_tests.rs");


pub fn temporal_literal(text: &str) -> Result<String> {
    ensure!(
        text.bytes().any(|b| b.is_ascii_digit())
            && text
                .bytes()
                .all(|b| b.is_ascii_digit() || b"-:. ".contains(&b)),
        "invalid temporal literal"
    );
    Ok(format!("'{text}'"))
}

fn temporal(raw: &[u8], tp: u64, fsp: u32) -> Result<String> {
    ensure!(fsp <= 6, "invalid temporal precision");
    let (text, micro) = if tp == 11 {
        let nanos = sint(raw)?;
        let value = nanos.unsigned_abs();
        ensure!(
            value % 1000 == 0 && value / 1_000_000_000 <= 838 * 3600 + 3599,
            "invalid TIME duration"
        );
        let sec = value / 1_000_000_000;
        (
            format!(
                "{}{:02}:{:02}:{:02}",
                if nanos < 0 { "-" } else { "" },
                sec / 3600,
                sec / 60 % 60,
                sec % 60
            ),
            value / 1000 % 1_000_000,
        )
    } else {
        let packed = uint(raw)?;
        let micro = packed & 0xffffff;
        let hms = packed >> 24 & 0x1ffff;
        let (hour, minute, second) = (hms >> 12, hms >> 6 & 63, hms & 63);
        let day = packed >> 41 & 31;
        let ym = packed >> 46;
        let (year, month) = (ym / 13, ym % 13);
        ensure!(
            year <= 9999 && hour <= 23 && minute <= 59 && second <= 59 && micro <= 999999,
            "invalid packed temporal value"
        );
        let mut text = format!("{year:04}-{month:02}-{day:02}");
        if tp == 10 {
            ensure!(hms == 0 && micro == 0, "DATE contains a time component");
            return temporal_literal(&text);
        }
        text += &format!(" {hour:02}:{minute:02}:{second:02}");
        (text, micro)
    };
    let fraction = if fsp == 0 {
        String::new()
    } else {
        format!(
            ".{:0width$}",
            micro / 10u64.pow(6 - fsp),
            width = fsp as usize
        )
    };
    temporal_literal(&format!("{text}{fraction}"))
}

fn sint(raw: &[u8]) -> Result<i64> {
    let bits = uint(raw)?;
    let shift = (8 - raw.len()) * 8;
    Ok(((bits << shift) as i64) >> shift)
}

pub fn decimal_literal(text: &str) -> Result<String> {
    let unsigned = text.strip_prefix('-').unwrap_or(text);
    let (whole, fraction) = unsigned.split_once('.').unwrap_or((unsigned, ""));
    ensure!(
        !whole.is_empty()
            && whole.bytes().all(|b| b.is_ascii_digit())
            && fraction.bytes().all(|b| b.is_ascii_digit()),
        "invalid decimal literal"
    );
    Ok(text.into())
}

/// TiDB codec.EncodeDecimal: precision, scale, then MySQL's packed decimal.
/// Decode base-10 groups directly so even 65 digits never pass through a float.
const DECIMAL_BYTES: [usize; 10] = [0, 1, 1, 2, 2, 3, 3, 4, 4, 4];
fn encode_decimal_checksum(text: &str, original: &[u8]) -> Result<Vec<u8>> {
    let p = usize::from(
        *original
            .first()
            .context("missing checksum decimal precision")?,
    );
    let s = usize::from(*original.get(1).context("missing checksum decimal scale")?);
    decimal_size(p, s)?;
    let negative = text.starts_with('-');
    let unsigned = text.trim_start_matches('-');
    let (whole, fraction) = unsigned.split_once('.').unwrap_or((unsigned, ""));
    let whole = whole.trim_start_matches('0');
    ensure!(
        whole.len() <= p - s && fraction.len() <= s,
        "checksum decimal exceeds source precision"
    );
    let integer = format!("{}{}", "0".repeat(p - s - whole.len()), whole);
    let fraction = format!("{}{}", fraction, "0".repeat(s - fraction.len()));
    let mut data = Vec::new();
    for (digits, leading) in [(&integer, (p - s) % 9), (&fraction, 0)] {
        let mut offset = 0;
        if leading > 0 {
            let number = digits[..leading].parse::<u32>()?;
            data.extend_from_slice(&number.to_be_bytes()[4 - DECIMAL_BYTES[leading]..]);
            offset = leading;
        }
        while offset < digits.len() {
            let count = (digits.len() - offset).min(9);
            let number = digits[offset..offset + count].parse::<u32>()?;
            data.extend_from_slice(&number.to_be_bytes()[4 - DECIMAL_BYTES[count]..]);
            offset += count;
        }
    }
    if negative {
        for b in &mut data {
            *b ^= 255;
        }
    }
    *data.first_mut().context("empty checksum decimal")? ^= 128;
    let mut out = vec![p as u8, s as u8];
    out.extend(data);
    Ok(out)
}
fn decimal_size(precision: usize, scale: usize) -> Result<usize> {
    ensure!(
        (1..=65).contains(&precision) && scale <= 30 && scale <= precision,
        "invalid encoded decimal precision/scale"
    );
    let integer = precision - scale;
    Ok(integer / 9 * 4 + DECIMAL_BYTES[integer % 9] + scale / 9 * 4 + DECIMAL_BYTES[scale % 9])
}

fn decimal(mut raw: &[u8]) -> Result<String> {
    let spec = take(&mut raw, 2)?;
    let (precision, scale) = (usize::from(spec[0]), usize::from(spec[1]));
    let size = decimal_size(precision, scale)?;
    let integer = precision - scale;
    ensure!(raw.len() == size, "invalid decimal length");
    let negative = raw[0] & 128 == 0;
    let mut bytes = raw.to_vec();
    bytes[0] ^= 128;
    if negative {
        bytes.iter_mut().for_each(|b| *b = !*b);
    }
    let mut raw = bytes.as_slice();
    let mut digits = String::new();
    for width in std::iter::once(integer % 9)
        .chain(std::iter::repeat_n(9, integer / 9 + scale / 9))
        .chain(std::iter::once(scale % 9))
        .filter(|w| *w != 0)
    {
        let value = take(&mut raw, DECIMAL_BYTES[width])?
            .iter()
            .fold(0u32, |n, b| n << 8 | u32::from(*b));
        ensure!(
            value < 10u32.pow(width as u32),
            "invalid decimal digit group"
        );
        digits += &format!("{value:0width$}");
    }
    let whole = digits[..integer].trim_start_matches('0');
    Ok(format!(
        "{}{}{}",
        if negative && digits.bytes().any(|b| b != b'0') {
            "-"
        } else {
            ""
        },
        if whole.is_empty() { "0" } else { whole },
        if scale == 0 {
            String::new()
        } else {
            format!(".{}", &digits[integer..])
        }
    ))
}

fn uint(raw: &[u8]) -> Result<u64> {
    ensure!(
        matches!(raw.len(), 1 | 2 | 4 | 8),
        "invalid integer length {}",
        raw.len()
    );
    let mut bytes = [0; 8];
    bytes[..raw.len()].copy_from_slice(raw);
    Ok(u64::from_le_bytes(bytes))
}

fn take<'a>(raw: &mut &'a [u8], n: usize) -> Result<&'a [u8]> {
    ensure!(raw.len() >= n, "truncated rowcodec data");
    let (head, tail) = raw.split_at(n);
    *raw = tail;
    Ok(head)
}

pub(crate) fn uncomparable(raw: &mut &[u8]) -> Result<Vec<u8>> {
    let mut value = Vec::new();
    loop {
        let group = take(raw, 9)?;
        let padding = 255 - usize::from(group[8]);
        ensure!(
            padding <= 8 && group[8 - padding..8].iter().all(|b| *b == 0),
            "invalid memcomparable bytes"
        );
        value.extend_from_slice(&group[..8 - padding]);
        if padding != 0 {
            return Ok(value);
        }
    }
}

pub struct RowChecksum<'a> {
    pub version: u8,
    pub prefix: &'a [u8],
    pub current: u32,
    pub extra: Option<u32>,
}
pub struct DecodedRow<'a> {
    pub values: std::collections::HashMap<u64, Option<&'a [u8]>>,
    pub checksum: Option<RowChecksum<'a>>,
}
pub fn decode_row(raw: &[u8]) -> Result<std::collections::HashMap<u64, Option<&[u8]>>> {
    Ok(decode_row_parts(raw)?.values)
}
pub fn decode_row_parts(input: &[u8]) -> Result<DecodedRow<'_>> {
    let mut raw = input;
    let header = take(&mut raw, 6)?;
    ensure!(
        header[0] == 128,
        "requires TiDB row format v2 (tidb_row_format_version=2)"
    );
    ensure!(header[1] & !3 == 0, "unknown rowcodec flags");
    let count = u16::from_le_bytes(header[2..4].try_into()?) as usize;
    let nulls = u16::from_le_bytes(header[4..6].try_into()?) as usize;
    let (id_size, offset_size) = if header[1] & 1 != 0 { (4, 4) } else { (1, 2) };
    let ids = take(&mut raw, (count + nulls) * id_size)?;
    let offsets = take(&mut raw, count * offset_size)?;
    let mut values = std::collections::HashMap::new();
    let mut start = 0;
    for i in 0..count + nulls {
        let id = uint(&ids[i * id_size..(i + 1) * id_size])?;
        let data = if i < count {
            let end = uint(&offsets[i * offset_size..(i + 1) * offset_size])? as usize;
            ensure!(end >= start && end <= raw.len(), "invalid rowcodec offset");
            let data = &raw[start..end];
            start = end;
            Some(data)
        } else {
            None
        };
        ensure!(values.insert(id, data).is_none(), "duplicate column id");
    }
    let trailer = &raw[start..];
    let checksum = if header[1] & 2 != 0 {
        ensure!(
            !trailer.is_empty() && trailer[0] & 7 <= 2,
            "invalid row checksum header"
        );
        ensure!(
            trailer.len() == if trailer[0] & 8 != 0 { 9 } else { 5 },
            "invalid row checksum length"
        );
        Some(RowChecksum {
            version: trailer[0] & 7,
            prefix: &input[..input.len() - trailer.len() + 1],
            current: u32::from_le_bytes(trailer[1..5].try_into()?),
            extra: (trailer.len() == 9)
                .then(|| u32::from_le_bytes(trailer[5..9].try_into().unwrap())),
        })
    } else {
        ensure!(trailer.is_empty(), "unexpected rowcodec trailing data");
        None
    };
    Ok(DecodedRow { values, checksum })
}

struct LegacyDatum<'a> {
    kind: u8,
    value: Option<Cow<'a, [u8]>>,
}
enum RowValues<'a> {
    Current(std::collections::HashMap<u64, Option<&'a [u8]>>),
    Legacy(std::collections::HashMap<u64, LegacyDatum<'a>>),
}
impl RowValues<'_> {
    fn kind(&self, id: &u64) -> Option<u8> {
        match self {
            Self::Current(_) => None,
            Self::Legacy(row) => row.get(id).map(|datum| datum.kind),
        }
    }
    fn get(&self, id: &u64) -> Option<Option<&[u8]>> {
        match self {
            Self::Current(row) => row.get(id).copied(),
            Self::Legacy(row) => row.get(id).map(|datum| datum.value.as_deref()),
        }
    }
}
fn user_row(raw: &[u8]) -> Result<RowValues<'_>> {
    if raw.first() == Some(&128) {
        Ok(RowValues::Current(decode_row(raw)?))
    } else {
        Ok(RowValues::Legacy(legacy_row(raw)?))
    }
}
fn legacy_varuint(raw: &mut &[u8]) -> Result<u64> {
    let mut n = 0;
    for shift in (0..70).step_by(7) {
        let b = take(raw, 1)?[0];
        ensure!(shift < 63 || b <= 1, "row v1 varint overflow");
        n |= u64::from(b & 127) << shift;
        if b < 128 {
            return Ok(n);
        }
    }
    bail!("invalid row v1 varint")
}
fn legacy_signed(n: u64) -> i64 {
    (n >> 1) as i64 ^ -((n & 1) as i64)
}
fn legacy_integer(n: u64, is_signed: bool) -> Vec<u8> {
    let width = if is_signed {
        let n = n as i64;
        if i8::try_from(n).is_ok() {
            1
        } else if i16::try_from(n).is_ok() {
            2
        } else if i32::try_from(n).is_ok() {
            4
        } else {
            8
        }
    } else if n <= u8::MAX as u64 {
        1
    } else if n <= u16::MAX as u64 {
        2
    } else if n <= u32::MAX as u64 {
        4
    } else {
        8
    };
    n.to_le_bytes()[..width].to_vec()
}
fn legacy_json_length(raw: &[u8]) -> Result<usize> {
    let (&tp, mut data) = raw.split_first().context("missing JSON type")?;
    let size = match tp {
        1 | 3 => {
            let header = take(&mut data, 8)?;
            u32::from_le_bytes(header[4..8].try_into()?) as usize
        }
        4 => 1,
        9..=11 | 14..=16 => 8,
        17 => 12,
        12 | 13 => {
            if tp == 13 {
                take(&mut data, 1)?;
            }
            let length: usize = legacy_varuint(&mut data)?.try_into()?;
            let prefix = raw.len() - 1 - data.len();
            prefix.checked_add(length).context("JSON length overflow")?
        }
        _ => bail!("unsupported binary JSON type {tp}"),
    };
    size.checked_add(1).context("JSON length overflow")
}
// V1 stores tagged datums. Reuse borrowed bytes for non-integers and
// normalize integer datums to the little-endian widths used by rowcodec v2.
fn legacy_value<'a>(raw: &mut &'a [u8]) -> Result<Option<Cow<'a, [u8]>>> {
    let flag = take(raw, 1)?[0];
    let value = match flag {
        0 => None,
        1 => {
            let mut bytes = Vec::new();
            loop {
                let chunk = take(raw, 9)?;
                let pad = 255usize - usize::from(chunk[8]);
                ensure!(pad <= 8, "invalid row v1 byte marker");
                ensure!(
                    chunk[8 - pad..8].iter().all(|b| *b == 0),
                    "invalid row v1 byte padding"
                );
                bytes.extend_from_slice(&chunk[..8 - pad]);
                if pad > 0 {
                    break;
                }
            }
            Some(Cow::Owned(bytes))
        }
        2 => {
            let n = legacy_signed(legacy_varuint(raw)?);
            ensure!(n >= 0, "negative row v1 byte length");
            Some(Cow::Borrowed(take(raw, n.try_into()?)?))
        }
        3 | 7 => {
            let n = u64::from_be_bytes(take(raw, 8)?.try_into()?) ^ (1 << 63);
            Some(Cow::Owned(legacy_integer(n, true)))
        }
        4 => Some(Cow::Owned(legacy_integer(
            u64::from_be_bytes(take(raw, 8)?.try_into()?),
            false,
        ))),
        5 => Some(Cow::Borrowed(take(raw, 8)?)),
        6 => {
            ensure!(raw.len() >= 2, "truncated row v1 decimal");
            let size = 2 + decimal_size(raw[0] as usize, raw[1] as usize)?;
            Some(Cow::Borrowed(take(raw, size)?))
        }
        8 => Some(Cow::Owned(legacy_integer(
            legacy_signed(legacy_varuint(raw)?) as u64,
            true,
        ))),
        9 => Some(Cow::Owned(legacy_integer(legacy_varuint(raw)?, false))),
        10 => {
            let n = legacy_json_length(raw)?;
            Some(Cow::Borrowed(take(raw, n)?))
        }
        20 => {
            ensure!(raw.len() >= 4, "truncated row v1 vector");
            let n = u32::from_le_bytes(raw[..4].try_into()?) as usize;
            let size = n
                .checked_mul(4)
                .and_then(|n| n.checked_add(4))
                .context("row v1 vector overflow")?;
            Some(Cow::Borrowed(take(raw, size)?))
        }
        _ => bail!("unsupported row v1 datum flag {flag}"),
    };
    Ok(value)
}

fn legacy_row(mut raw: &[u8]) -> Result<HashMap<u64, LegacyDatum<'_>>> {
    let mut values = HashMap::new();
    if raw == [0] {
        return Ok(values);
    }
    while !raw.is_empty() {
        let id = match take(&mut raw, 1)?[0] {
            8 => legacy_signed(legacy_varuint(&mut raw)?),
            3 => (u64::from_be_bytes(take(&mut raw, 8)?.try_into()?) ^ (1 << 63)) as i64,
            flag => bail!("invalid row v1 column ID flag {flag}"),
        };
        ensure!(id > 0, "invalid row v1 column ID");
        let kind = *raw.first().context("missing legacy datum flag")?;
        let value = legacy_value(&mut raw)?;
        ensure!(
            values
                .insert(id as u64, LegacyDatum { kind, value })
                .is_none(),
            "duplicate row v1 column ID"
        );
    }
    Ok(values)
}

/// TiDB's internal job table still writes row format v1 in v8.5.8.
pub fn job_meta(mut raw: &[u8], wanted: u64) -> Result<&[u8]> {
    if raw.first() == Some(&128) {
        return decode_row(raw)?
            .remove(&wanted)
            .flatten()
            .context("missing job_meta");
    }
    fn varuint(raw: &mut &[u8]) -> Result<u64> {
        let mut value = 0u64;
        for shift in (0..70).step_by(7) {
            let b = take(raw, 1)?[0];
            ensure!(shift < 63 || b <= 1, "varint overflow");
            value |= u64::from(b & 127) << shift;
            if b < 128 {
                return Ok(value);
            }
        }
        bail!("invalid varint")
    }
    while !raw.is_empty() {
        ensure!(take(&mut raw, 1)?[0] == 8, "expected v1 column-id varint");
        let id = varuint(&mut raw)?;
        ensure!(id & 1 == 0, "negative internal column id");
        let tag = take(&mut raw, 1)?[0];
        let bytes = match tag {
            0 => None,
            2 => {
                let len = varuint(&mut raw)?;
                ensure!(len & 1 == 0, "negative compact-bytes length");
                Some(take(&mut raw, (len >> 1).try_into()?)?)
            }
            8 | 9 => {
                varuint(&mut raw)?;
                None
            }
            3..=5 => {
                take(&mut raw, 8)?;
                None
            }
            _ => bail!("unsupported internal row-v1 datum tag {tag}"),
        };
        if id >> 1 == wanted {
            return bytes.context("job_meta is not bytes");
        }
    }
    bail!("missing job_meta")
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod unique_schema_tests;

#[cfg(test)]
mod mounter_default_tests;

#[cfg(test)]
mod mounter_row_tests;

#[cfg(test)]
mod pinned_mq_partition_metadata_tests;
