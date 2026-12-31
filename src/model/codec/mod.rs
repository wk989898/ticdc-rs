//! TiDB record keys and row formats v1/v2 (small and large rows).
use anyhow::{bail, ensure, Context, Result};
use base64::{engine::general_purpose::STANDARD, Engine};
use serde_json::Value;
use std::{borrow::Cow, collections::HashMap};

mod column_value;
mod images;
pub(crate) use images::{Datum, TypedBuffers, WireCell, WireImages};
mod dml;
pub(crate) mod global_index;
mod identity;
mod row_v2;
mod unique_schema;
pub(crate) use identity::schema_primary_keys;

pub fn quote(s: &str) -> String {
    format!("`{}`", s.replace('`', "``"))
}

pub fn comparable(raw: &[u8]) -> Vec<u8> {
    let mut out = vec![0; (raw.len() / 8 + 1) * 9];
    encode_comparable(raw, &mut out);
    out
}

// Each full eight-byte group is followed by 0xff. The last group
// always carries padding, even for a key with a multiple of eight bytes.
fn encode_comparable(raw: &[u8], out: &mut [u8]) {
    let mut groups = out.chunks_exact_mut(9);
    let mut chunks = raw.chunks_exact(8);
    for chunk in &mut chunks {
        let group = groups.next().unwrap();
        group[..8].copy_from_slice(chunk);
        group[8] = 255;
    }
    let rem = chunks.remainder();
    let last = groups.next().unwrap();
    last[..rem.len()].copy_from_slice(rem);
    last[rem.len()..8].fill(0);
    last[8] = 247 + rem.len() as u8;
}

pub(crate) fn comparable_in_range(raw: &[u8], start: &[u8], end: &[u8]) -> bool {
    // A record with an integer handle is 19 bytes. Keep common keys on
    // the stack while still comparing arbitrary encoded split boundaries.
    let mut scratch = [0; 27];
    let len = (raw.len() / 8 + 1) * 9;
    if let Some(key) = scratch.get_mut(..len) {
        encode_comparable(raw, key);
        start <= &*key && &*key < end
    } else {
        let key = comparable(raw);
        start <= key.as_slice() && key.as_slice() < end
    }
}

#[derive(Clone)]
pub struct Column {
    pub id: u64,
    pub name: String,
    pub tp: u64,
    pub flag: u64,
    generation: Generation,
    meta: Value,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Generation {
    Regular,
    Virtual,
    Stored,
}

impl Generation {
    fn from_meta(meta: &Value) -> Self {
        if meta["generated_expr_string"]
            .as_str()
            .unwrap_or("")
            .is_empty()
        {
            Self::Regular
        } else if meta["generated_stored"] == true {
            Self::Stored
        } else {
            Self::Virtual
        }
    }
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
    pub(crate) schema_version: u64,
    wire_indexes: std::sync::Arc<[WireIndex]>,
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
    let mut schema = crate::compat::collections::BTreeMap::<&str, Cow<'_, Value>>::new();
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
    if let Some(ids) = v.get("ticdc_rs_ignored_adds") {
        schema.insert("ticdc_rs_ignored_adds", Cow::Borrowed(ids));
    }
    for key in ["ticdc_rs_deferred_validation", "ticdc_rs_filtered_data"] {
        if v[key] == true {
            schema.insert(key, Cow::Borrowed(&v[key]));
        }
    }
    serde_json::to_string(&schema).expect("JSON schema values are serializable")
}

// Only retain index parts needed by Open. A projected clone can omit a
// column or change its offset, so resolve names against the current layout.
struct WireIndex {
    columns: Vec<Option<String>>,
    primary: bool,
    unique: bool,
}

impl WireIndex {
    fn parse(schema: &Value) -> std::sync::Arc<[Self]> {
        schema["index_info"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|idx| {
                let parts = idx["idx_cols"].as_array()?;
                Some(Self {
                    columns: parts
                        .iter()
                        .map(|c| c["name"]["O"].as_str().map(str::to_owned))
                        .collect(),
                    primary: idx["is_primary"] == true,
                    unique: idx["is_unique"] == true,
                })
            })
            .collect()
    }
}

enum WireHandle {
    Integer(usize, u64),
    Other(Vec<Option<String>>),
}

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
        table.schema_version = v["update_timestamp"].as_u64().unwrap_or(0);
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
            schema_version: 0,
            wire_indexes: Default::default(),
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
    #[cfg(test)]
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
            let generation = Generation::from_meta(col);
            if !virtual_unique && generation == Generation::Virtual {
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
                    generation == Generation::Virtual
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
                generation,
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
            schema_version: v["update_timestamp"].as_u64().unwrap_or(0),
            wire_indexes: WireIndex::parse(v),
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

    pub(crate) fn compaction_key_from_values(&self, values: &[String]) -> Result<Vec<u8>> {
        // Mounted integers are already canonical decimal. Copy their bytes
        // directly, preserving the length framing of composite keys.
        let mut capacity = 0;
        for &(i, _) in &self.keys {
            let text = &values[i];
            let digits = text.strip_prefix('-').unwrap_or(text);
            if !matches!(self.columns[i].tp, 1 | 2 | 3 | 8 | 9 | 13 | 16 | 247 | 248)
                || !(text == "0"
                    || (!digits.is_empty()
                        && digits.len() <= 20
                        && !digits.starts_with('0')
                        && digits.bytes().all(|b| b.is_ascii_digit())))
            {
                return self.compaction_key(&self.key_literals(values)?);
            }
            capacity += text.len() + if self.keys.len() == 1 { 1 } else { 8 };
        }
        let mut out = Vec::with_capacity(capacity);
        for &(i, _) in &self.keys {
            self.append_compaction_key(&mut out, values[i].as_bytes());
        }
        Ok(out)
    }

    fn append_compaction_key(&self, out: &mut Vec<u8>, bytes: &[u8]) {
        if self.keys.len() > 1 {
            out.extend_from_slice(&(bytes.len() as u64).to_be_bytes());
            out.extend_from_slice(bytes);
        } else {
            out.extend_from_slice(bytes);
            out.push(0);
        }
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
            self.append_compaction_key(&mut out, &column.key_bytes(literal)?);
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

    #[cfg(test)]
    pub fn update_sql(&self, values: &[String], keys: &[String]) -> Result<String> {
        self.update_sql_using(values, keys, &mut |_, value| Ok(value.into()))
    }

    #[cfg(test)]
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

    fn wire_handle(&self, key: &[u8]) -> Result<WireHandle> {
        if self.common {
            return Ok(WireHandle::Other(self.handle(key)?));
        }
        ensure!(self.matches_key(key), "invalid record key prefix");
        let bits = integer_handle(&key[self.prefix.len()..])?;
        Ok(if self.integer {
            WireHandle::Integer(self.keys[0].0, bits)
        } else {
            WireHandle::Other(Vec::new())
        })
    }
    pub fn handle(&self, key: &[u8]) -> Result<Vec<Option<String>>> {
        ensure!(self.matches_key(key), "invalid record key prefix");
        let mut raw = &key[self.prefix.len()..];
        if !self.common {
            let bits = integer_handle(raw)?;
            if !self.integer {
                return Ok(vec![None; self.keys.len()]);
            }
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
        self.changed_outside(row, |_| true, false)
    }

    /// Keep updates to the inputs of generated and partial keys. These
    /// inputs need not themselves be direct keys for update splitting.
    pub(crate) fn changed_outside_filter(
        &self,
        row: &crate::cdcpb::event::Row,
        ignored: impl Fn(&Column) -> bool,
    ) -> Result<bool> {
        self.changed_outside(row, ignored, true)
    }

    fn changed_outside(
        &self,
        row: &crate::cdcpb::event::Row,
        ignored: impl Fn(&Column) -> bool,
        include_inputs: bool,
    ) -> Result<bool> {
        if row.op_type != 1 || row.old_value.is_empty() {
            return Ok(false);
        }
        let old = user_row(&row.old_value)?;
        let new = user_row(&row.value)?;
        ensure!(self.matches_key(&row.key), "invalid record key prefix");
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
        let indexed = self.unique_index_columns()?;
        let mut changed = false;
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
            // Even after finding a changed index, validate later SET columns.
            if changed || (ignored(column) && !column.in_unique_index(&indexed, include_inputs)) {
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
            changed = value(&old, row.old_value.first() == Some(&128))?
                != value(&new, row.value.first() == Some(&128))?;
        }
        Ok(changed)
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
        let mut cursor = row_v2::Cursor::default();
        self.columns
            .iter()
            .enumerate()
            .map(|(i, col)| {
                if col.virtual_generated() || !self.read_value(i, stored_generated) {
                    return Ok("NULL".into());
                }
                let cell = row.next_cell(&mut cursor, col.id);
                if checksum && col.tp == 245 {
                    return Ok(if matches!(cell, Some(Some(_)))
                        || cell.is_none()
                            && (!col.meta["origin_default"].is_null() || col.flag & 1 != 0)
                    {
                        "JSON"
                    } else {
                        "NULL"
                    }
                    .into());
                }
                self.projected_literal(i, col, cell, &handle, checksum)
            })
            .collect()
    }

    fn projected_literal(
        &self,
        i: usize,
        col: &Column,
        cell: Option<Option<&[u8]>>,
        handle: &[Option<String>],
        checksum: bool,
    ) -> Result<String> {
        // ADD COLUMN can leave existing records without the new column.
        // Its original default, not the current default, reconstructs it.
        let Some(data) = cell else {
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
    }

    pub fn wire_values(&self, key: &[u8], raw: &[u8]) -> Result<Vec<Value>> {
        let mut values = Vec::with_capacity(self.columns.len());
        self.wire_into(&self.wire_handle(key)?, raw, &mut values, None)?;
        Ok(values)
    }

    fn wire_into<'a, T: From<Datum<'a>>>(
        &self,
        handle: &WireHandle,
        raw: &'a [u8],
        values: &mut Vec<T>,
        mask: Option<&[bool]>,
    ) -> Result<()> {
        let row = user_row(raw)?;
        // Apply the same projection to both images, including a V1 or
        // reordered preimage. user_row has already validated the layout.
        let mut cursor = row_v2::Cursor::default();
        values.clear();
        values.reserve(self.columns.len());
        for (i, col) in self.columns.iter().enumerate() {
            let result = (|| -> Result<Datum<'a>> {
                if mask.is_some_and(|m| !m[i]) || col.virtual_generated() {
                    return Ok(Datum::Null);
                }
                let cell = if let RowValues::View(view) = &row {
                    let cell = view.next_cell(&mut cursor, col.id);
                    if let Some(Some(data)) = cell {
                        let blob = matches!(col.tp, 249..=252);
                        if blob || (matches!(col.tp, 15 | 253 | 254) && col.flag & 128 != 0) {
                            return Ok(Datum::Bytes(images::RawBytes { data, blob }));
                        }
                        if matches!(col.tp, 15 | 253 | 254) {
                            return Ok(Datum::Text(Cow::Borrowed(std::str::from_utf8(data)?)));
                        }
                    }
                    cell
                } else {
                    row.get(&col.id)
                };
                if col.tp == 245 {
                    return Ok(match cell {
                        Some(Some(data)) => {
                            // Keep the delivery decoder's type checks, then apply
                            // native JSON formatting without building SQL.
                            let text = crate::json::binary_text(data)?;
                            Datum::Text(Cow::Owned(crate::json::wire_text(&text)?))
                        }
                        Some(None) => Datum::Null,
                        None if col.meta["origin_default"].is_null() => {
                            if col.flag & 1 != 0 {
                                Datum::Text(Cow::Borrowed("null"))
                            } else {
                                Datum::Null
                            }
                        }
                        None => {
                            let text = col.meta["origin_default"]
                                .as_str()
                                .map(str::to_owned)
                                .unwrap_or_else(|| col.meta["origin_default"].to_string());
                            let _: Value = serde_json::from_str(&text)?;
                            Datum::Text(Cow::Owned(text))
                        }
                    });
                }
                if let Some(cell) = cell {
                    let Some(data) = cell else {
                        return Ok(Datum::Null);
                    };
                    return col.wire_cell(data);
                }
                // A restored column in the image always wins over its handle.
                match handle {
                    WireHandle::Integer(index, bits) if *index == i => Ok(if col.flag & 32 != 0 {
                        Datum::Unsigned(*bits)
                    } else {
                        Datum::Signed(*bits as i64)
                    }),
                    WireHandle::Integer(..) => {
                        Datum::scalar(col, col.wire_literal(&col.original_default()?)?)
                    }
                    WireHandle::Other(values) => {
                        let literal = self.projected_literal(i, col, cell, values, false)?;
                        Datum::scalar(col, col.wire_literal(&literal)?)
                    }
                }
            })();
            values.push(
                result
                    .with_context(|| format!("decode wire column {}", col.name))?
                    .into(),
            );
        }
        Ok(())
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

    pub fn wire_flags(&self) -> Vec<u64> {
        let mut flags: Vec<_> = self
            .columns
            .iter()
            .map(|column| {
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
                flag
            })
            .collect();
        if self.wire_indexes.is_empty() {
            return flags;
        }
        let offsets: HashMap<_, _> = self
            .columns
            .iter()
            .enumerate()
            .map(|(i, c)| (c.name.as_str(), i))
            .collect();
        for key in self.wire_indexes.iter() {
            let positions = key
                .columns
                .iter()
                .map(|name| name.as_deref().and_then(|name| offsets.get(name)).copied());
            // Hidden expression columns prevent the visible subset of a
            // functional UNIQUE index from being a unique key on the wire.
            let mut bits = if key.primary {
                8
            } else if key.unique && positions.clone().all(|i| i.is_some()) {
                16
            } else {
                0
            };
            if key.columns.len() > 1 {
                bits |= 32;
            }
            for i in positions.flatten() {
                flags[i] |= bits;
                if !self.columns[i].generated() && self.keys.iter().any(|(k, _)| *k == i) {
                    flags[i] |= 2;
                }
            }
        }
        flags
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
                    index_predicate(index)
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

/// TiDB renamed the JSON field on IndexInfo. Snapshots and older DDL jobs
/// can still carry the original name, including alongside empty defaults.
pub(crate) fn index_predicate(index: &Value) -> Option<&str> {
    ["condition_expr_string", "partial_condition_expr_string"]
        .into_iter()
        .find_map(|key| index[key].as_str().filter(|expr| !expr.is_empty()))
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
const HEX: &[u8; 16] = b"0123456789abcdef";

pub(crate) fn hex_literal(data: &[u8]) -> String {
    // For short values, avoid zeroing and validating a separate byte buffer.
    if data.len() <= 4 {
        let mut out = String::with_capacity(2 * data.len() + 3);
        out.push_str("X'");
        for &byte in data {
            out.push(HEX[(byte >> 4) as usize] as char);
            out.push(HEX[(byte & 15) as usize] as char);
        }
        out.push('\'');
        return out;
    }
    let mut out = vec![0; 2 * data.len() + 3];
    out[..2].copy_from_slice(b"X'");
    for (pair, &byte) in out[2..].chunks_exact_mut(2).zip(data) {
        pair[0] = HEX[(byte >> 4) as usize];
        pair[1] = HEX[(byte & 15) as usize];
    }
    *out.last_mut().unwrap() = 39;
    String::from_utf8(out).expect("hex digits are ASCII")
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
        self.generation != Generation::Regular
    }
    pub(crate) fn generated_expression(&self) -> Option<&str> {
        self.meta["generated_expr_string"].as_str()
    }

    pub fn virtual_generated(&self) -> bool {
        self.generation == Generation::Virtual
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
                let bytes = hex::decode(text)?;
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
                            // Decoding a character consumes one invalid byte.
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
        self.sql_parameter_ref(literal, parameter).into_owned()
    }

    pub(crate) fn sql_parameter_ref<'a>(&self, literal: &str, parameter: &'a str) -> Cow<'a, str> {
        let charset = self.meta["type"]["Charset"].as_str().unwrap_or("binary");
        if matches!(self.tp, 15 | 249..=254)
            && literal.starts_with("X'")
            && !charset.is_empty()
            && charset != "binary"
            && !utf8_charset(charset)
        {
            Cow::Owned(format!("CONVERT({parameter} USING utf8mb4)"))
        } else {
            Cow::Borrowed(parameter)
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
                return self.wire_bytes(&hex::decode(hex)?);
            }
        })
    }

    fn wire_bytes(&self, bytes: &[u8]) -> Result<Value> {
        let blob = matches!(self.tp, 249..=252);
        let text = if blob || self.flag & 128 != 0 {
            images::RawBytes { data: bytes, blob }.wire_text()
        } else {
            std::str::from_utf8(bytes)?.to_owned()
        };
        Ok(Value::String(text))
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
                hex::decode(hex)?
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
impl Column {
    fn key_literal(&self, text: &str) -> Result<String> {
        self.key_literal_using(text, &mut |_, value| Ok(value.into()))
    }
}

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

fn temporal_text(raw: &[u8], tp: u64, fsp: u32) -> Result<String> {
    ensure!(fsp <= 6, "invalid temporal precision");
    let (mut text, micro) = if tp == 11 {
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
            return Ok(text);
        }
        text += &format!(" {hour:02}:{minute:02}:{second:02}");
        (text, micro)
    };
    if fsp > 0 {
        use std::fmt::Write;
        write!(
            text,
            ".{:0width$}",
            micro / 10u64.pow(6 - fsp),
            width = fsp as usize
        )?;
    }
    Ok(text)
}

fn integer_handle(raw: &[u8]) -> Result<u64> {
    ensure!(raw.len() == 8, "invalid integer record key");
    Ok(u64::from_be_bytes(raw.try_into()?) ^ (1 << 63))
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

#[inline]
fn uint(raw: &[u8]) -> Result<u64> {
    Ok(match raw {
        [v] => u64::from(*v),
        [a, b] => u64::from(u16::from_le_bytes([*a, *b])),
        [a, b, c, d] => u64::from(u32::from_le_bytes([*a, *b, *c, *d])),
        [a, b, c, d, e, f, g, h] => u64::from_le_bytes([*a, *b, *c, *d, *e, *f, *g, *h]),
        _ => bail!("invalid integer length {}", raw.len()),
    })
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
    let (view, checksum) = row_v2::View::parse(input)?;
    let values = view.materialize()?;
    Ok(DecodedRow { values, checksum })
}

struct LegacyDatum<'a> {
    kind: u8,
    value: Option<Cow<'a, [u8]>>,
}
enum RowValues<'a> {
    View(row_v2::View<'a>),
    Current(std::collections::HashMap<u64, Option<&'a [u8]>>),
    Legacy(std::collections::HashMap<u64, LegacyDatum<'a>>),
}
impl RowValues<'_> {
    #[inline]
    fn next_cell(&self, cursor: &mut row_v2::Cursor, id: u64) -> Option<Option<&[u8]>> {
        match self {
            Self::View(view) => view.next_cell(cursor, id),
            _ => self.get(&id),
        }
    }

    fn kind(&self, id: &u64) -> Option<u8> {
        match self {
            Self::View(_) | Self::Current(_) => None,
            Self::Legacy(row) => row.get(id).map(|datum| datum.kind),
        }
    }
    fn get(&self, id: &u64) -> Option<Option<&[u8]>> {
        match self {
            Self::View(view) => view.get(*id),
            Self::Current(row) => row.get(id).copied(),
            Self::Legacy(row) => row.get(id).map(|datum| datum.value.as_deref()),
        }
    }
}
fn user_row(raw: &[u8]) -> Result<RowValues<'_>> {
    if raw.first() == Some(&128) {
        let (view, _) = row_v2::View::parse(raw)?;
        if view.ordered() {
            Ok(RowValues::View(view))
        } else {
            Ok(RowValues::Current(view.materialize()?))
        }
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
mod immutable_metadata_tests {
    use super::*;

    #[test]
    fn immutable_metadata_fingerprint_preserves_canonical_bytes_and_optional_fields() {
        let mut schema =
            serde_json::json!({"id":7,"cols":[{"id":1}],"ignored":"not fingerprinted"});
        let original = schema.clone();
        let expected = r#"{"charset":null,"collate":null,"cols":[{"id":1}],"comment":null,"common_handle_version":null,"db_name":"d","id":7,"index_info":null,"is_common_handle":null,"partition":null,"pk_is_handle":null,"table_name":"t","update_timestamp":null}"#;
        assert_eq!(fingerprint(&schema, "d", "t"), expected);
        assert_eq!(schema, original);
        schema["force_replicate"] = Value::Bool(false);
        schema["fk_info"] = Value::Null;
        schema["ticdc_rs_deferred_validation"] = Value::Bool(false);
        schema["ticdc_rs_filtered_data"] = Value::Bool(false);
        assert_eq!(fingerprint(&schema, "d", "t"), expected);
        schema["force_replicate"] = Value::Bool(true);
        schema["fk_info"] = serde_json::json!([{"id":3}]);
        schema["ttl_info"] = Value::Null;
        schema["ticdc_rs_target"] = serde_json::json!({"schema":"target","table":"目标"});
        schema["ticdc_rs_target_fk_info"] = Value::Null;
        schema["ticdc_rs_deferred_validation"] = Value::Bool(true);
        schema["ticdc_rs_filtered_data"] = Value::Bool(true);
        let mut expected: Value = serde_json::from_str(expected).unwrap();
        for key in [
            "force_replicate",
            "fk_info",
            "ttl_info",
            "ticdc_rs_target",
            "ticdc_rs_target_fk_info",
            "ticdc_rs_deferred_validation",
            "ticdc_rs_filtered_data",
        ] {
            expected[key] = schema[key].clone();
        }
        assert_eq!(fingerprint(&schema, "d", "t"), expected.to_string());
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn native_unique_key_split_decisions_for_v1_v2_and_restored_handles() {
        let cases: Vec<Value> =
            serde_json::from_str(include_str!("../../../tests/fixtures/row-plan-native.json"))
                .unwrap();
        fn bytes(s: &str) -> Vec<u8> {
            (0..s.len())
                .step_by(2)
                .map(|i| u8::from_str_radix(&s[i..i + 2], 16).unwrap())
                .collect()
        }
        assert_eq!(cases.len(), 260);
        for case in cases {
            let table = Table::from_value(&case["table_info"], "test", "items").unwrap();
            let row = crate::cdcpb::event::Row {
                op_type: 1,
                key: bytes(case["key"].as_str().unwrap()),
                old_value: bytes(case["old"].as_str().unwrap()),
                value: bytes(case["new"].as_str().unwrap()),
                ..Default::default()
            };
            let actual = table.unique_changed(&row);
            if case.get("error").is_some() {
                assert!(
                    actual.is_err(),
                    "{}: native={:?}, Rust={actual:?}",
                    case["name"],
                    case["error"]
                );
            } else {
                assert_eq!(
                    actual.unwrap_or_else(|e| panic!("{}: {e:#}", case["name"])),
                    case["changed"].as_bool().unwrap(),
                    "{}",
                    case["name"]
                );
            }
        }
    }
    #[test]
    fn byte_literals_match_formatter_for_every_byte_and_empty_values() {
        let data = (0..=255).collect::<Vec<u8>>();
        for len in [0, 1, 2, 3, 4, 5, data.len()] {
            let bytes = &data[data.len() - len..];
            let expected = format!(
                "X'{}'",
                bytes.iter().map(|b| format!("{b:02x}")).collect::<String>()
            );
            assert_eq!(super::hex_literal(bytes), expected);
        }
    }
    use super::*;
    #[test]
    fn native_v1_and_v2_rows_have_identical_sql_keys_and_wire_values() {
        let fixture: Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/row-format-native.json"
        ))
        .unwrap();
        fn bytes(value: &Value) -> Vec<u8> {
            let s = value.as_str().unwrap();
            (0..s.len())
                .step_by(2)
                .map(|i| u8::from_str_radix(&s[i..i + 2], 16).unwrap())
                .collect()
        }
        for case in fixture["cases"].as_array().unwrap() {
            let table = Table::from_value(&case["table_info"], "test", "items").unwrap();
            let old = bytes(&case["v1_hex"]);
            let new = bytes(&case["v2_hex"]);
            if case["name"] != "mixed_large_column_ids" {
                for end in 1..old.len() {
                    assert!(
                        legacy_row(&old[..end]).is_err(),
                        "{} prefix {}",
                        case["name"],
                        end
                    );
                }
            }

            let mut key = table.prefix.clone();
            key.extend_from_slice(&(123u64 ^ (1 << 63)).to_be_bytes());
            assert_eq!(
                table.stored_values(&key, &old).unwrap(),
                table.stored_values(&key, &new).unwrap(),
                "{}",
                case["name"]
            );
            assert_eq!(
                table.key_values(&key, &old).unwrap(),
                table.key_values(&key, &new).unwrap(),
                "{}",
                case["name"]
            );
            assert_eq!(
                table.wire_values(&key, &old).unwrap(),
                table.wire_values(&key, &new).unwrap(),
                "{}",
                case["name"]
            );
            assert_eq!(
                crate::integrity::verify(&table, &key, &old, false).unwrap(),
                None
            );
        }
        assert!(legacy_row(&[0]).unwrap().is_empty());
    }
    #[test]
    fn comparable_ranges_match_encoded_keys_at_partial_group_boundaries() {
        for len in 0..=64 {
            let raw: Vec<u8> = (0..len).map(|i| [0, 127, 255][i % 3]).collect();
            let mut encoded = Vec::new();
            for chunk in raw.chunks_exact(8) {
                encoded.extend_from_slice(chunk);
                encoded.push(255);
            }
            let rem = &raw[len / 8 * 8..];
            encoded.extend_from_slice(rem);
            encoded.resize(encoded.len() + 8 - rem.len(), 0);
            encoded.push(247 + rem.len() as u8);
            assert_eq!(comparable(&raw), encoded);
            let mut after = encoded.clone();
            after.push(0);
            for end in 0..=encoded.len() {
                let prefix = &encoded[..end];
                assert!(comparable_in_range(&raw, prefix, &after));
                assert!(!comparable_in_range(&raw, &[], prefix));
            }
            assert!(!comparable_in_range(&raw, &after, &[255; 100]));
        }
    }

    #[test]
    fn memcomparable_has_terminal_group_even_for_exact_multiple() {
        assert_eq!(comparable(b""), [0, 0, 0, 0, 0, 0, 0, 0, 247]);
        assert_eq!(
            comparable(b"12345678"),
            [b"12345678".as_slice(), &[255], &[0; 8], &[247]].concat()
        );
        assert!(comparable(b"abcdefgh") < comparable(b"abcdefghi"));
    }

    #[test]
    fn small_and_large_rows_preserve_empty_and_null() {
        // col 2=-1, col 3=empty string, col 4=NULL.
        let small = [128, 0, 2, 0, 1, 0, 2, 3, 4, 1, 0, 1, 0, 255];
        let decoded = decode_row(&small).unwrap();
        assert_eq!(decoded[&2], Some([255].as_slice()));
        assert_eq!(decoded[&3], Some([].as_slice()));
        assert_eq!(decoded[&4], None);
        let mut large = vec![128, 1, 1, 0, 1, 0];
        large.extend_from_slice(&300u32.to_le_bytes());
        large.extend_from_slice(&301u32.to_le_bytes());
        large.extend_from_slice(&3u32.to_le_bytes());
        large.extend_from_slice(b"abc");
        let decoded = decode_row(&large).unwrap();
        assert_eq!(decoded[&300], Some(b"abc".as_slice()));
        assert_eq!(decoded[&301], None);
    }

    #[test]
    fn invalid_rows_return_errors_instead_of_panicking() {
        let valid = [128, 0, 1, 0, 0, 0, 2, 1, 0, 42];
        for end in 0..valid.len() {
            assert!(decode_row(&valid[..end]).is_err());
        }
        assert!(decode_row(&[128, 0, 1, 0, 0, 0, 2, 255, 255]).is_err());
        assert!(decode_row(&[127, 0, 0, 0, 0, 0]).is_err());
        assert_eq!(quote("a`b"), "`a``b`");
    }

    #[test]
    fn decodes_real_tikv_fixture_with_omitted_null_column() {
        // Captured from TiDB v8.5.8 /mvcc/key/test/items/101: b=NULL is omitted.
        let raw = [
            128, 0, 3, 0, 0, 0, 2, 3, 4, 7, 0, 15, 0, 23, 0, b'r', b'e', b'g', b'i', b'o', b'n',
            b'3', 0, 0, 0, 0, 0, 0, 0, 128, 191, 224, 0, 0, 0, 0, 0, 0,
        ];
        let columns = [(1, 8, 2), (2, 15, 0), (3, 8, 0), (4, 5, 0), (5, 252, 0)]
            .into_iter()
            .map(|(id, tp, flag)| Column {
                id,
                tp,
                flag,
                name: format!("col{id}"),
                generation: Generation::Regular,
                meta: Value::Null,
            })
            .collect();
        let table = Table {
            id: 1,
            db: String::new(),
            name: String::new(),
            qualified: String::new(),
            target: None,
            target_fk_info: None,
            columns,
            keys: vec![(0, None)],
            primary: true,
            integer: true,
            common: false,
            schema_version: 0,
            wire_indexes: Default::default(),
            unique_schema: Default::default(),
            sql_info: Default::default(),
            fingerprint: String::new(),
            force_replicate: false,
            deferred_validation: false,
            filtered_data: false,
            prefix: Vec::new(),
            physical: vec![1],
            partition: None,
            global_unique: false,
            virtual_unique: false,
            audit: Vec::new(),
        };
        assert_eq!(
            table.decode(&raw, vec![Some("101".into())]).unwrap(),
            [
                "101",
                "X'726567696f6e33'",
                "-9223372036854775808",
                "5e-1",
                "NULL"
            ]
        );
    }

    #[test]
    fn original_default_survives_alter_default_and_schema_serialization() {
        let job: Value =
            serde_json::from_str(include_str!("../../../tests/fixtures/add-column-job.json"))
                .unwrap();
        let mut schema = job["binlog"]["TableInfo"].clone();
        schema["cols"][2]["default"] = Value::from(99);
        let next = Table::from_value(&schema, "test", "items").unwrap();
        let saved: Value = serde_json::from_str(&next.fingerprint).unwrap();
        let restored = Table::from_value(&saved, "test", "items").unwrap();
        // Old records with no stored added column retain its ORIGINAL default 7.
        let row = [128, 0, 1, 0, 0, 0, 2, 1, 0, b'x'];
        assert_eq!(
            restored.decode(&row, vec![Some("1".into())]).unwrap(),
            ["1", "X'78'", "7"]
        );
    }

    #[test]
    fn internal_job_meta_accepts_v1_and_v2_and_rejects_truncation() {
        let legacy = [8, 4, 8, 0, 8, 10, 2, 4, b'{', b'}'];
        let modern = [128, 0, 1, 0, 0, 0, 5, 2, 0, b'{', b'}'];
        assert_eq!(job_meta(&legacy, 5).unwrap(), b"{}");
        assert_eq!(job_meta(&modern, 5).unwrap(), b"{}");
        for end in 0..legacy.len() {
            assert!(job_meta(&legacy[..end], 5).is_err());
        }
    }

    #[test]
    fn bit_original_defaults_preserve_non_utf8_bytes_and_create_syntax() {
        let job: Value =
            serde_json::from_str(include_str!("../../../tests/fixtures/add-column-job.json"))
                .unwrap();
        let mut schema = job["binlog"]["TableInfo"].clone();
        schema["cols"][2]["type"]["Tp"] = Value::from(16);
        schema["cols"][2]["type"]["Flen"] = Value::from(8);
        schema["cols"][2]["origin_default"] = Value::from("�");
        schema["cols"][2]["origin_default_bit"] = Value::from("/w==");
        schema["cols"][2]["default"] = Value::from("�");
        schema["cols"][2]["default_bit"] = Value::from("/w==");
        schema["cols"][1]["default"] = Value::from("a'b\\c");
        let table = Table::from_value(&schema, "test", "items").unwrap();
        let raw = [128, 0, 1, 0, 0, 0, 2, 1, 0, b'x'];
        assert_eq!(
            table.decode(&raw, vec![Some("1".into())]).unwrap()[2],
            "255"
        );
        let sql = table.create_sql(0).unwrap();
        assert!(sql.contains("bit(8) NOT NULL DEFAULT 255"));
        assert!(sql.contains("DEFAULT 'a''b\\\\c'"));
        assert!(table
            .create_sql(1 << 20)
            .unwrap()
            .contains("DEFAULT 'a''b\\c'"));
    }

    #[test]
    fn floating_sql_literals_round_trip_extremes_without_decimal_coercion() {
        let job: Value =
            serde_json::from_str(include_str!("../../../tests/fixtures/add-column-job.json"))
                .unwrap();
        let mut schema = job["binlog"]["TableInfo"].clone();
        schema["cols"][1]["type"]["Tp"] = Value::from(5);
        let table = Table::from_value(&schema, "test", "items").unwrap();
        for value in [
            f64::MIN_POSITIVE,
            f64::MAX,
            -1e-200,
            f64::from(f32::MAX),
            f64::from(f32::from_bits(1)),
            -0.0,
        ] {
            let bits = value.to_bits();
            let comparable = if bits & (1 << 63) == 0 {
                bits | (1 << 63)
            } else {
                !bits
            };
            let mut row = vec![128, 0, 1, 0, 0, 0, 2, 8, 0];
            row.extend_from_slice(&comparable.to_be_bytes());
            let literal = table.decode(&row, vec![Some("1".into())]).unwrap()[1].clone();
            assert!(
                literal.contains('e'),
                "SQL must treat {literal} as floating point, not DECIMAL"
            );
            assert_eq!(literal.parse::<f64>().unwrap().to_bits(), value.to_bits());
        }
    }

    #[test]
    fn real_decimal_rows_preserve_65_digits_and_original_default() {
        let fixture: Value =
            serde_json::from_str(include_str!("../../../tests/fixtures/decimal-rows.json"))
                .unwrap();
        let table = Table::from_value(&fixture["table_info"], "test", "decimal_fixture").unwrap();
        let saved: Value = serde_json::from_str(&table.fingerprint).unwrap();
        let table = Table::from_value(&saved, "test", "decimal_fixture").unwrap();
        for row in fixture["rows"].as_array().unwrap() {
            let raw = STANDARD.decode(row["row"].as_str().unwrap()).unwrap();
            let actual = table
                .decode(&raw, vec![Some(row["handle"].as_str().unwrap().into())])
                .unwrap();
            let expected: Vec<_> = row["sql"]
                .as_array()
                .unwrap()
                .iter()
                .map(|v| v.as_str().unwrap())
                .collect();
            assert_eq!(actual, expected);
            for bytes in decode_row(&raw).unwrap().values().flatten() {
                for end in 0..bytes.len() {
                    assert!(decimal(&bytes[..end]).is_err());
                }
                let mut trailing = bytes.to_vec();
                trailing.push(0);
                assert!(decimal(&trailing).is_err());
            }
        }
        let sql = table.create_sql(0).unwrap();
        assert!(sql.contains("`a` decimal(65,30) NULL"));
        assert!(sql.contains("`u` decimal(65,30) UNSIGNED NULL"));
        assert!(sql.contains("`whole` decimal(65,0) NULL"));
        assert!(sql.contains(
            "DEFAULT 98765432109876543210987654321098765.987654321098765432109876543210"
        ));
    }

    #[test]
    fn decimal_rejects_invalid_groups_specs_and_sql_literals() {
        for raw in [
            vec![0, 0, 128],
            vec![66, 0, 128],
            vec![1, 2, 128],
            vec![32, 31, 128],
            vec![1, 0, 138],
            vec![1, 0, 117],
            vec![9, 0, 255, 255, 255, 255],
        ] {
            assert!(decimal(&raw).is_err(), "{raw:?}");
        }
        assert_eq!(decimal(&[1, 0, 127]).unwrap(), "0"); // Negative zero.
        for text in [
            "",
            "-",
            ".1",
            "1.2.3",
            "NaN",
            "1e30",
            "1; SELECT 1",
            "1'",
            " 1",
        ] {
            assert!(decimal_literal(text).is_err(), "{text}");
        }
        for text in [
            "0",
            "-0.0001",
            "99999999999999999999999999999999999.999999999999999999999999999999",
        ] {
            assert_eq!(decimal_literal(text).unwrap(), text);
        }
        let fixture: Value =
            serde_json::from_str(include_str!("../../../tests/fixtures/decimal-rows.json"))
                .unwrap();
        for (precision, scale) in [(0, 0), (66, 0), (65, 31), (30, 31), (5, -1)] {
            let mut schema = fixture["table_info"].clone();
            schema["cols"][1]["type"]["Flen"] = Value::from(precision);
            schema["cols"][1]["type"]["Decimal"] = Value::from(scale);
            assert!(Table::from_value(&schema, "test", "decimal_fixture").is_err());
        }
    }

    #[test]
    fn real_temporal_rows_preserve_utc_microseconds_zero_dates_and_defaults() {
        let fixture: Value =
            serde_json::from_str(include_str!("../../../tests/fixtures/temporal-rows.json"))
                .unwrap();
        let table = Table::from_value(&fixture["table_info"], "test", "temporal_fixture").unwrap();
        let saved: Value = serde_json::from_str(&table.fingerprint).unwrap();
        let table = Table::from_value(&saved, "test", "temporal_fixture").unwrap();
        for row in fixture["rows"].as_array().unwrap() {
            let raw = STANDARD.decode(row["row"].as_str().unwrap()).unwrap();
            let actual = table
                .decode(&raw, vec![Some(row["handle"].as_str().unwrap().into())])
                .unwrap();
            let expected: Vec<_> = row["sql"]
                .as_array()
                .unwrap()
                .iter()
                .enumerate()
                .map(|(i, v)| {
                    let text = v.as_str().unwrap();
                    if i == 0 || text == "NULL" {
                        text.to_string()
                    } else {
                        format!("'{text}'")
                    }
                })
                .collect();
            assert_eq!(actual, expected);
        }
        let sql = table.create_sql(0).unwrap();
        assert!(sql.contains("`ts` timestamp(6) NULL DEFAULT '2001-02-02 20:05:06.123456'"));
        assert!(sql.contains("DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6)"));
        assert!(sql.contains("`dt3` datetime(3) NULL"));
    }

    #[test]
    fn temporal_rejects_invalid_packed_values_and_literals() {
        for (raw, tp, fsp) in [
            (vec![], 7, 6),
            (vec![0; 3], 12, 6),
            (vec![0xff; 8], 7, 6),
            (1i64.to_le_bytes().to_vec(), 11, 6),
            (i64::MIN.to_le_bytes().to_vec(), 11, 6),
            (vec![0], 12, 7),
            ((63u64 << 24).to_le_bytes().to_vec(), 12, 6),
            ((1u64 << 24).to_le_bytes().to_vec(), 10, 0),
        ] {
            assert!(temporal_text(&raw, tp, fsp).is_err());
        }
        for text in [
            "",
            "NULL",
            "NOW()",
            "2000-01-01'; SELECT 1",
            "2024\\01\\01",
            "中",
        ] {
            assert!(temporal_literal(text).is_err());
        }
        let fixture: Value =
            serde_json::from_str(include_str!("../../../tests/fixtures/temporal-rows.json"))
                .unwrap();
        let mut schema = fixture["table_info"].clone();
        schema["cols"][3]["version"] = Value::from(0);
        assert!(Table::from_value(&schema, "test", "temporal_fixture").is_err());
    }

    #[test]
    fn legacy_and_new_collation_handles_match_native_row_restoration() {
        let fixture: Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/legacy-collation-handle-native.json"
        ))
        .unwrap();
        let decode = |hex: &Value| {
            hex.as_str()
                .unwrap()
                .as_bytes()
                .chunks_exact(2)
                .map(|v| u8::from_str_radix(std::str::from_utf8(v).unwrap(), 16).unwrap())
                .collect::<Vec<_>>()
        };
        let cases = fixture["cases"].as_array().unwrap();
        assert_eq!(cases.len(), 32);
        for case in cases {
            let table = Table::from_value(&case["table_info"], "legacy", "t").unwrap();
            let key = decode(&case["key_hex"]);
            let raw = decode(&case["row_hex"]);
            let expected = case["expected"].as_array().unwrap();
            let values = table.decode(&raw, table.handle(&key).unwrap()).unwrap();
            assert_eq!(
                values[0],
                hex_literal(expected[0].as_str().unwrap().as_bytes()),
                "{case}"
            );
            assert_eq!(values[1], expected[1].to_string(), "{case}");
            assert_eq!(table.stored_values(&key, &raw).unwrap(), values);
            assert_eq!(table.wire_values(&key, &raw).unwrap(), *expected, "{case}");
            assert_eq!(
                table.key_values(&key, &raw).unwrap(),
                table.key_literals(&values).unwrap()
            );
            assert!(
                table.key_values(&key, &[]).is_err(),
                "a key alone cannot prove a restored string value"
            );
        }
    }

    #[test]
    fn real_common_and_nonclustered_keys_restore_all_primary_values() {
        let fixture: Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/common-handle-rows.json"
        ))
        .unwrap();
        for fixture in fixture["tables"].as_array().unwrap() {
            let name = fixture["name"].as_str().unwrap();
            let table = Table::from_value(&fixture["table_info"], "test", name).unwrap();
            let saved: Value = serde_json::from_str(&table.fingerprint).unwrap();
            let table = Table::from_value(&saved, "test", name).unwrap();
            let layout = if table.common {
                "CLUSTERED"
            } else {
                "NONCLUSTERED"
            };
            assert!(table
                .create_sql(0)
                .unwrap()
                .contains(&format!("/*T![clustered_index] {layout} */")));
            for row in fixture["rows"].as_array().unwrap() {
                let key = row["key"]
                    .as_str()
                    .unwrap()
                    .as_bytes()
                    .chunks_exact(2)
                    .map(|v| u8::from_str_radix(std::str::from_utf8(v).unwrap(), 16).unwrap())
                    .collect::<Vec<_>>();
                let raw = STANDARD.decode(row["row"].as_str().unwrap()).unwrap();
                let values = table.decode(&raw, table.handle(&key).unwrap()).unwrap();
                for ((actual, expected), col) in values
                    .iter()
                    .zip(row["sql"].as_array().unwrap())
                    .zip(&table.columns)
                {
                    let expected = expected.as_str().unwrap();
                    if matches!(col.tp, 4 | 5) {
                        assert_eq!(
                            actual.parse::<f64>().unwrap().to_bits(),
                            expected.parse::<f64>().unwrap().to_bits()
                        );
                    } else {
                        assert!(
                            actual.eq_ignore_ascii_case(expected),
                            "{name}: {actual} != {expected}"
                        );
                    }
                }
                assert_eq!(
                    table.key_values(&key, &raw).unwrap(),
                    table.key_literals(&values).unwrap()
                );
                assert_eq!(
                    table.cursor(&table.cursor_text(&values).unwrap()).unwrap(),
                    table.key_literals(&values).unwrap()
                );
                for end in 0..key.len() {
                    assert!(table.handle(&key[..end]).is_err());
                }
                let mut bad = key.clone();
                bad.push(1);
                assert!(table.handle(&bad).is_err());
                if name == "common_fixture" {
                    assert_eq!(table.key_names(), "`b`,`a`,`c`");
                    assert!(table.key_values(&key, &[]).is_err());
                    assert!(table
                        .predicate(&table.key_values(&key, &raw).unwrap())
                        .unwrap()
                        .contains("COLLATE `utf8mb4_general_ci`"));
                }
                if name == "prefix_fixture" {
                    assert_eq!(table.primary_sql(), "`k`(3)");
                    assert!(table.key_values(&key, &[]).is_err());
                }
            }
            assert!(table.cursor("[\"1; DROP TABLE t\"]").is_err());
        }
    }

    #[test]
    fn real_unique_keys_use_row_values_and_restore_omitted_original_defaults() {
        let fixtures: Value =
            serde_json::from_str(include_str!("../../../tests/fixtures/unique-key-rows.json"))
                .unwrap();
        for fixture in fixtures["tables"].as_array().unwrap() {
            let name = fixture["name"].as_str().unwrap();
            let table = Table::from_value(&fixture["table_info"], "test", name).unwrap();
            let saved: Value = serde_json::from_str(&table.fingerprint).unwrap();
            let table = Table::from_value(&saved, "test", name).unwrap();
            assert!(!table.primary && !table.integer && !table.common);
            assert!(!table.create_sql(0).unwrap().contains("PRIMARY KEY"));
            for row in fixture["rows"].as_array().unwrap() {
                let key = row["key"]
                    .as_str()
                    .unwrap()
                    .as_bytes()
                    .chunks_exact(2)
                    .map(|v| u8::from_str_radix(std::str::from_utf8(v).unwrap(), 16).unwrap())
                    .collect::<Vec<_>>();
                let raw = STANDARD.decode(row["row"].as_str().unwrap()).unwrap();
                let values = table.decode(&raw, table.handle(&key).unwrap()).unwrap();
                for (actual, expected) in values.iter().zip(row["sql"].as_array().unwrap()) {
                    assert!(actual.eq_ignore_ascii_case(expected.as_str().unwrap()));
                }
                let keys = table.key_literals(&values).unwrap();
                assert_eq!(table.key_values(&key, &raw).unwrap(), keys);
                assert_eq!(
                    table.cursor(&table.cursor_text(&values).unwrap()).unwrap(),
                    keys
                );
                assert!(table.key_values(&key, &[]).is_err());
                if name == "unique_default_fixture" {
                    assert!(!decode_row(&raw).unwrap().contains_key(&table.columns[1].id));
                    let mut schema = saved.clone();
                    schema["cols"][1]["default"] = Value::from(9);
                    let table = Table::from_value(&schema, "test", name).unwrap();
                    assert_eq!(table.key_values(&key, &raw).unwrap(), ["7"]);
                } else {
                    assert_eq!(table.key_names(), "`b`,`a`");
                    assert!(table
                        .create_sql(0)
                        .unwrap()
                        .contains("UNIQUE KEY `identity_key` (`b`,`a`(3))"));
                }
            }
        }
    }

    #[test]
    fn replication_keys_require_public_not_null_unique_and_prefer_primary() {
        let fixtures: Value =
            serde_json::from_str(include_str!("../../../tests/fixtures/unique-key-rows.json"))
                .unwrap();
        let schema = &fixtures["tables"][0]["table_info"];
        for field in ["state", "is_unique", "idx_cols", "nullable"] {
            let mut bad = schema.clone();
            match field {
                "state" => bad["index_info"][1]["state"] = Value::from(2),
                "is_unique" => bad["index_info"][1]["is_unique"] = Value::from(false),
                "idx_cols" => bad["index_info"][1]["idx_cols"] = serde_json::json!([]),
                _ => {
                    let flags = bad["cols"][0]["type"]["Flag"].as_u64().unwrap();
                    bad["cols"][0]["type"]["Flag"] = Value::from(flags & !1);
                }
            }
            assert!(
                Table::from_value(&bad, "test", "bad_key").is_err(),
                "{field}"
            );
        }
        let job: Value =
            serde_json::from_str(include_str!("../../../tests/fixtures/add-column-job.json"))
                .unwrap();
        let mut schema = job["binlog"]["TableInfo"].clone();
        let flags = schema["cols"][1]["type"]["Flag"].as_u64().unwrap();
        schema["cols"][1]["type"]["Flag"] = Value::from(flags | 1);
        schema["index_info"] = serde_json::json!([{
            "idx_name":{"O":"unique_v"}, "is_unique":true,"state":5,
            "idx_cols":[{"name":schema["cols"][1]["name"],"length":-1}]
        }]);
        let table = Table::from_value(&schema, "test", "items").unwrap();
        // Integer handles often have no PRIMARY index entry. A secondary
        // UNIQUE must not replace the actual integer PK as the snapshot key.
        assert!(table.primary && table.integer);
        assert_eq!(table.key_names(), "`id`");
    }

    #[test]
    fn generated_rows_write_only_base_columns_and_retain_snapshot_keys() {
        let fixtures: Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/generated-tables.json"
        ))
        .unwrap();
        for fixture in fixtures["tables"].as_array().unwrap() {
            let name = fixture["name"].as_str().unwrap();
            let table = Table::from_value(&fixture["table_info"], "test", name).unwrap();
            let table = Table::from_value(
                &serde_json::from_str(&table.fingerprint).unwrap(),
                "test",
                name,
            )
            .unwrap();
            for col in table.columns.iter().filter(|c| c.generated()) {
                assert!(!table.replace_prefix().contains(&quote(&col.name)));
            }
            for row in fixture["rows"].as_array().unwrap() {
                let key = row["key"]
                    .as_str()
                    .unwrap()
                    .as_bytes()
                    .chunks_exact(2)
                    .map(|b| u8::from_str_radix(std::str::from_utf8(b).unwrap(), 16).unwrap())
                    .collect::<Vec<_>>();
                let raw = STANDARD.decode(row["row"].as_str().unwrap()).unwrap();
                let values = table.decode(&raw, table.handle(&key).unwrap()).unwrap();
                let snapshot = row["sql"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .zip(&table.columns)
                    .map(|(value, col)| {
                        let value = value.as_str().unwrap();
                        if col.tp == 245 && value != "NULL" {
                            crate::json::sql(
                                &serde_json::from_str::<Value>(value).unwrap().to_string(),
                            )
                            .unwrap()
                        } else {
                            value.to_string()
                        }
                    })
                    .collect::<Vec<_>>();
                for ((col, actual), expected) in table.columns.iter().zip(&values).zip(&snapshot) {
                    if !col.generated() {
                        assert!(
                            actual.eq_ignore_ascii_case(expected),
                            "{name}: {actual} != {expected}"
                        );
                    }
                }
                assert!(table
                    .values_sql(&values)
                    .eq_ignore_ascii_case(&table.values_sql(&snapshot)));
                assert_eq!(
                    table
                        .cursor(&table.cursor_text(&snapshot).unwrap())
                        .unwrap(),
                    table.key_literals(&snapshot).unwrap()
                );
                if table.virtual_key() {
                    assert!(table.needs_old_value());
                    assert!(table.key_values(&key, &raw).is_err());
                } else {
                    assert_eq!(
                        table.key_values(&key, &raw).unwrap(),
                        table.key_literals(&snapshot).unwrap()
                    );
                }
            }
        }
    }

    #[test]
    fn generated_column_moves_do_not_modify_unchanged_base_dependencies() {
        let fixtures: Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/generated-tables.json"
        ))
        .unwrap();
        let schema = &fixtures["tables"][0]["table_info"];
        for order in [vec![0, 1, 2, 3, 4, 5, 6, 7, 8, 9], vec![1, 0, 2]] {
            let mut old = schema.clone();
            old["cols"] = Value::Array(order.iter().map(|i| schema["cols"][*i].clone()).collect());
            old["index_info"] = serde_json::json!([]);
            let before = Table::from_value(&old, "test", "items").unwrap();
            let mut next = old.clone();
            let columns = next["cols"].as_array_mut().unwrap();
            let position = columns.iter().position(|c| c["name"]["O"] == "g").unwrap();
            let g = columns.remove(position);
            columns.push(g);
            let after = Table::from_value(&next, "test", "items").unwrap();
            let query = before.alter_sql(&after, 0, &[]).unwrap();
            assert!(query.contains("CHANGE COLUMN `g`"));
            assert!(!query.contains("CHANGE COLUMN `n`"), "{query}");
            assert!(!query.contains("CHANGE COLUMN `id`"), "{query}");
        }
    }
    #[test]
    fn mixed_expression_unique_does_not_advertise_a_partial_wire_identity() {
        let schema: Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/expression-mixed-unique.json"
        ))
        .unwrap();
        let table = Table::from_value_mode(&schema, "test", "mixed", true).unwrap();
        assert!(table.keyless());
        let s = table.columns.iter().position(|c| c.name == "s").unwrap();
        assert_eq!(table.wire_flags()[s] & (2 | 16), 0);
        assert_ne!(table.wire_flags()[s] & 32, 0);
    }

    #[test]
    fn row_diagnostics_match_actual_native_mounter_for_both_formats() {
        let samples: Value =
            serde_json::from_str(include_str!("../../../tests/fixtures/log-row-native.json"))
                .unwrap();
        fn unhex(text: &str) -> Vec<u8> {
            (0..text.len())
                .step_by(2)
                .map(|i| u8::from_str_radix(&text[i..i + 2], 16).unwrap())
                .collect()
        }
        for sample in samples.as_array().unwrap() {
            let table = Table::from_value(&sample["table_info"], "test", "items").unwrap();
            let key = unhex(sample["key_hex"].as_str().unwrap());
            let raw = unhex(sample["row_hex"].as_str().unwrap());
            let values = table.wire_values(&key, &raw).unwrap();
            assert_eq!(
                table.log_row(&values).unwrap(),
                sample["row"].as_str().unwrap(),
                "{} version {}",
                sample["name"],
                sample["version"]
            );
        }
    }

    #[test]
    fn original_enum_set_defaults_restore_numeric_datums_for_old_rows() {
        let mut schema: Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/enum-set-original-defaults.json"
        ))
        .unwrap();
        let table = Table::from_value(&schema, "expr_probe", "defaults").unwrap();
        let raw = [128, 0, 0, 0, 0, 0];
        let mut key = table.prefix.clone();
        key.extend_from_slice(&(1u64 ^ (1 << 63)).to_be_bytes());
        assert_eq!(table.stored_values(&key, &raw).unwrap(), ["1", "2", "3"]);
        assert_eq!(
            table.wire_values(&key, &raw).unwrap(),
            vec![Value::from(1), Value::from(2), Value::from(3)]
        );
        // DDL still uses the declared string default, independent of the
        // original default used for rows that predate ADD COLUMN.
        schema["cols"][1]["default"] = Value::from("a");
        schema["cols"][2]["default"] = Value::from("");
        let changed = Table::from_value(&schema, "expr_probe", "defaults").unwrap();
        assert_eq!(changed.stored_values(&key, &raw).unwrap(), ["1", "2", "3"]);
        assert!(changed.create_sql(0).unwrap().contains("DEFAULT 'a'"));
        schema["cols"][1]["origin_default"] = Value::from("");
        schema["cols"][2]["origin_default"] = Value::from("");
        let empty = Table::from_value(&schema, "expr_probe", "defaults").unwrap();
        assert_eq!(empty.stored_values(&key, &raw).unwrap(), ["1", "0", "0"]);
    }

    #[test]
    fn missing_fields_match_native_mounter_zero_values_and_explicit_nulls() {
        let fixture: Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/missing-row-native.json"
        ))
        .unwrap();
        let rows = fixture["cases"].as_array().unwrap();
        assert_eq!(rows.len(), 210);
        let unhex = |text: &str| {
            (0..text.len())
                .step_by(2)
                .map(|i| u8::from_str_radix(&text[i..i + 2], 16).unwrap())
                .collect::<Vec<_>>()
        };
        let mut native_debug_panics = 0;
        for row in rows {
            let table = Table::from_value(&row["table_info"], "test", "items").unwrap();
            let key = unhex(row["key_hex"].as_str().unwrap());
            let raw = unhex(row["row_hex"].as_str().unwrap());
            let values = table.wire_values(&key, &raw).unwrap_or_else(|error| {
                panic!("{} version {}: {error:#}", row["name"], row["version"])
            });
            let columns = row["columns"].as_array().unwrap();
            assert_eq!(values.len(), columns.len());
            for ((value, native), column) in values.iter().zip(columns).zip(&table.columns) {
                if matches!(column.tp, 4 | 5) && !native["value"].is_null() {
                    assert_eq!(value.as_f64(), native["value"].as_f64(), "{row}");
                } else {
                    assert_eq!(
                        value, &native["value"],
                        "{} version {} column {}",
                        row["name"], row["version"], column.name
                    );
                }
            }
            if row["debug_renderer_panicked"] == true {
                assert!(table
                    .columns
                    .iter()
                    .any(|column| column.tp == 16 && column.flag & 1 != 0));
                native_debug_panics += 1;
            } else {
                assert_eq!(
                    table.log_row(&values).unwrap(),
                    row["row"].as_str().unwrap(),
                    "{row}"
                );
            }
            let checksum = table.checksum_values(&key, &raw).unwrap();
            for ((column, native), literal) in table.columns.iter().zip(columns).zip(checksum) {
                if column.tp == 245 {
                    assert_eq!(
                        literal,
                        if native["value"].is_null() {
                            "NULL"
                        } else {
                            "JSON"
                        }
                    );
                }
            }
            if row["name"] == "actual_drop_val_present" {
                let column = table
                    .columns
                    .iter()
                    .find(|column| column.name == "col0")
                    .unwrap();
                assert_eq!(column.default_literal(false).unwrap(), "NULL");
                assert!(!column.definition(0).unwrap().contains("DEFAULT"));
            }
        }
        assert_eq!(native_debug_panics, 2);
    }

    #[test]
    fn multi_valued_indexes_match_native_visibility_and_replication_identity() {
        let fixtures: Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/array-index-native.json"
        ))
        .unwrap();
        for sample in fixtures.as_array().unwrap() {
            let schema = &sample["table_info"];
            let name = sample["name"].as_str().unwrap();
            let native = &sample["native"];
            assert_eq!(
                Table::from_value(schema, "array_probe", name).is_ok(),
                native["eligible"].as_bool().unwrap(),
                "{name}"
            );
            let table = Table::from_value_mode(schema, "array_probe", name, true).unwrap();
            assert_eq!(native["force_eligible"], true);
            let ids = table.columns.iter().map(|c| c.id).collect::<Vec<_>>();
            assert_eq!(serde_json::json!(ids), native["visible_ids"], "{name}");
            assert_eq!(serde_json::json!(ids), native["row_ids"], "{name}");
            let handles = table
                .columns
                .iter()
                .enumerate()
                .filter(|(i, _)| table.wire_flags()[*i] & 2 != 0)
                .map(|(_, c)| c.id)
                .collect::<Vec<_>>();
            assert_eq!(serde_json::json!(handles), native["handle_ids"], "{name}");
            assert_eq!(crate::audit::ddl_fields(&table).unwrap().len(), ids.len());
            assert!(table.audit.is_empty());
            let create = table.create_sql(0).unwrap();
            assert!(create.contains(" array)"), "{create}");
            assert!(!create.contains("_V$_"), "{create}");
            assert_eq!(
                crate::expression::index_expressions(&create).unwrap(),
                crate::expression::index_expressions(
                    sample["tidb"]["show_create"].as_str().unwrap()
                )
                .unwrap(),
                "{name}"
            );
            let mut bad = schema.clone();
            let hidden = bad["cols"]
                .as_array_mut()
                .unwrap()
                .iter_mut()
                .find(|c| c["type"]["Array"] == true)
                .unwrap();
            hidden["hidden"] = Value::Bool(false);
            assert!(Table::from_value_mode(&bad, "array_probe", name, true).is_err());
        }
    }

    #[test]
    fn multi_valued_index_cast_types_and_json_paths_remain_distinct() {
        let parse = crate::expression::parse;
        let signed = parse("CAST(JSON_EXTRACT(doc,'$.items[*]') AS SIGNED ARRAY)").unwrap();
        for different in [
            "CAST(JSON_EXTRACT(doc,'$.items[*]') AS UNSIGNED ARRAY)",
            "CAST(JSON_EXTRACT(doc,'$.items[*]') AS CHAR(12) ARRAY)",
            "CAST(JSON_EXTRACT(doc,'$.items[*]') AS SIGNED)",
            "CAST(JSON_EXTRACT(doc,'$.other[*]') AS SIGNED ARRAY)",
        ] {
            assert_ne!(signed, parse(different).unwrap(), "{different}");
        }
    }

    #[test]
    fn expression_indexes_keep_internal_columns_out_of_rows_and_ddl_columns() {
        let schema: Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/expression-index-table.json"
        ))
        .unwrap();
        let table = Table::from_value(&schema, "expr_probe", "t").unwrap();
        assert_eq!(
            table.columns.iter().map(|c| c.id).collect::<Vec<_>>(),
            [1, 2, 3, 7, 8]
        );
        assert_eq!(table.keys, [(0, None)]);
        let create = table.create_sql(0).unwrap();
        assert!(create.contains("UNIQUE KEY `ux` ((`n` + 1))"), "{create}");
        assert!(
            create.contains("KEY `mix` (`s`,(lower(`s`)),(`n` * 2))"),
            "{create}"
        );
        assert!(!create.contains("_V$_"), "{create}");
        let mut before = schema.clone();
        before["cols"]
            .as_array_mut()
            .unwrap()
            .retain(|c| c["hidden"] != true);
        before["index_info"] = serde_json::json!([]);
        let old = Table::from_value(&before, "expr_probe", "t").unwrap();
        let alter = old.alter_sql(&table, 0, &[]).unwrap();
        assert!(alter.contains("ADD UNIQUE KEY `ux`"));
        assert!(
            !alter.contains("COLUMN") && !alter.contains("_V$_"),
            "{alter}"
        );
        let restored: Value = serde_json::from_str(&table.fingerprint).unwrap();
        assert_eq!(restored["cols"], schema["cols"]);
    }

    #[test]
    fn nonnull_expression_unique_is_never_a_replication_identity() {
        let mut schema: Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/expression-index-table.json"
        ))
        .unwrap();
        schema["pk_is_handle"] = Value::Bool(false);
        schema["cols"].as_array_mut().unwrap().remove(0);
        assert!(Table::from_value(&schema, "expr_probe", "t").is_err());
        let table = Table::from_value_mode(&schema, "expr_probe", "t", true).unwrap();
        assert!(table.keyless());
        assert!(table
            .columns
            .iter()
            .enumerate()
            .all(|(i, _)| table.wire_flags()[i] & 2 == 0));
        for field in ["generated_stored", "array", "expression", "unreferenced"] {
            let mut bad = schema.clone();
            match field {
                "generated_stored" => bad["cols"][2][field] = Value::Bool(true),
                "array" => bad["cols"][2]["type"]["Array"] = Value::Bool(true),
                "expression" => bad["cols"][2]["generated_expr_string"] = Value::from(""),
                _ => bad["index_info"] = serde_json::json!([]),
            }
            assert!(
                Table::from_value_mode(&bad, "expr_probe", "t", true).is_err(),
                "{field}"
            );
        }
    }

    #[test]
    fn forced_keyless_metadata_never_invents_a_handle_key() {
        let schema: Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/force-keyless-schema.json"
        ))
        .unwrap();
        assert!(Table::from_value(&schema, "test", "t").is_err());
        let table = Table::from_value_mode(&schema, "test", "t", true).unwrap();
        assert!(table.keyless() && table.force_replicate && !table.primary);
        assert!(table.keys.is_empty());
        for index in 0..table.columns.len() {
            assert_eq!(table.wire_flags()[index] & 2, 0);
        }
        let saved: Value = serde_json::from_str(&table.fingerprint).unwrap();
        assert!(Table::from_value(&saved, "test", "t").unwrap().keyless());
        let absent = Table::absent_mode("test", "t", true);
        let saved: Value = serde_json::from_str(&absent.fingerprint).unwrap();
        let restored = Table::from_value(&saved, "", "").unwrap();
        assert!(!restored.present() && restored.force_replicate);
        assert!(!Table::absent("test", "t")
            .fingerprint
            .contains("force_replicate"));
    }

    #[test]
    fn keyless_preimages_preserve_null_and_exact_string_json_types() {
        let schema: Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/force-keyless-schema.json"
        ))
        .unwrap();
        let table = Table::from_value_mode(&schema, "test", "t", true).unwrap();
        let sql = table
            .delete_sql(&[
                "NULL".into(),
                "X'41'".into(),
                crate::json::sql("[1.0]").unwrap(),
            ])
            .unwrap();
        assert!(sql.contains("`n` IS NULL"));
        assert!(sql.contains("BINARY `txt`=BINARY X'41'"));
        assert!(sql.contains("BINARY CAST(`j` AS CHAR CHARACTER SET utf8mb4)"));
        assert!(sql.ends_with(" LIMIT 1"));
        assert!(table.delete_sql(&[]).is_err());
        assert_eq!(table.key_names(), "_tidb_rowid");
        assert_eq!(
            table
                .key_tuple(&table.cursor("-9223372036854775808").unwrap())
                .unwrap(),
            "-9223372036854775808"
        );
        assert!(table.cursor("0 OR 1=1").is_err());
        assert!(table.cursor("9223372036854775808").is_err());
    }

    #[test]
    fn non_utf8_text_uses_utf8_input_without_changing_binary_payloads() {
        let schema: Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/force-keyless-schema.json"
        ))
        .unwrap();
        let mut table = Table::from_value_mode(&schema, "test", "t", true).unwrap();
        let col = &mut table.columns[1];
        col.meta["type"]["Charset"] = Value::String("gbk".into());
        col.meta["type"]["Collate"] = Value::String("gbk_bin".into());
        let text = "X'e4b8ade59bbd'";
        assert_eq!(
            col.sql_literal(text),
            format!("CONVERT({text} USING utf8mb4)")
        );
        assert_eq!(
            col.key_literal(text).unwrap(),
            format!("CONVERT(CONVERT({text} USING utf8mb4) USING `gbk`) COLLATE `gbk_bin`")
        );
        let values = vec!["1".into(), text.into(), "NULL".into()];
        assert!(table
            .values_sql(&values)
            .contains("CONVERT(X'e4b8ade59bbd' USING utf8mb4)"));
        assert!(table.delete_sql(&values).unwrap().contains(
            "BINARY CONVERT(`txt` USING utf8mb4)=BINARY CONVERT(X'e4b8ade59bbd' USING utf8mb4)"
        ));
        for charset in ["binary", "utf8", "utf8mb3", "utf8mb4", ""] {
            assert_eq!(charset_literal(text, charset), text);
        }
        assert_eq!(charset_literal("NULL", "gbk"), "NULL");
        assert_eq!(
            charset_literal("X'c4e3'", "latin1"),
            "CONVERT(X'c4e3' USING utf8mb4)"
        );
    }

    #[test]
    fn generated_only_tables_keep_a_bounded_physical_row_identity() {
        let schema: Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/force-generated-schema.json"
        ))
        .unwrap();
        let table = Table::from_value_mode(&schema, "test", "t", true).unwrap();
        assert!(table.keyless() && table.columns.iter().all(Column::generated));
        assert!(table.delete_sql(&[]).unwrap().ends_with(" WHERE 1 LIMIT 1"));
        assert_eq!(table.values_sql(&["NULL".into()]), "");
        assert!(table.replace_prefix().contains("() VALUES"));
        assert!(!table.create_sql(0).unwrap().contains("PRIMARY KEY"));
    }
}

#[cfg(test)]
mod unique_schema_tests {
    use super::*;

    fn cases() -> Vec<Value> {
        serde_json::from_str(include_str!("../../../tests/fixtures/row-plan-native.json")).unwrap()
    }

    fn row(case: &Value) -> crate::cdcpb::event::Row {
        fn bytes(value: &Value) -> Vec<u8> {
            let s = value.as_str().unwrap();
            (0..s.len())
                .step_by(2)
                .map(|i| u8::from_str_radix(&s[i..i + 2], 16).unwrap())
                .collect()
        }
        crate::cdcpb::event::Row {
            op_type: 1,
            key: bytes(&case["key"]),
            old_value: bytes(&case["old"]),
            value: bytes(&case["new"]),
            ..Default::default()
        }
    }

    fn changed_integer() -> (Table, crate::cdcpb::event::Row) {
        let case = cases()
            .into_iter()
            .find(|case| case["name"] == "int_change_vtrue_vtrue")
            .unwrap();
        (
            Table::from_value(&case["table_info"], "test", "items").unwrap(),
            row(&case),
        )
    }

    #[test]
    fn mounted_integer_keys_keep_the_native_compaction_encoding() {
        let (mut table, _) = changed_integer();
        table.keys = vec![(0, None)];
        for tp in [1, 2, 3, 8, 9, 13, 16, 247, 248] {
            table.columns[0].tp = tp;
            for text in ["0", "0002", "-0", "-42", "18446744073709551615"] {
                let values = vec![text.to_owned()];
                let expected = table
                    .compaction_key(&table.key_literals(&values).unwrap())
                    .unwrap();
                assert_eq!(table.compaction_key_from_values(&values).unwrap(), expected);
            }
            assert!(table.compaction_key_from_values(&["NULL".into()]).is_err());
        }
    }

    #[test]
    fn composite_integer_handles_preserve_boundaries_and_normalization() {
        let (mut table, _) = changed_integer();
        table.columns[0].tp = 3;
        table.columns[1].tp = 8;
        table.keys = vec![(1, None), (0, None)];
        let encode = |a: &str, b: &str| {
            let values = vec![a.to_owned(), b.to_owned()];
            let expected = table
                .compaction_key(&table.key_literals(&values).unwrap())
                .unwrap();
            let key = table.compaction_key_from_values(&values).unwrap();
            assert_eq!(key, expected);
            key
        };
        assert_ne!(encode("23", "1"), encode("3", "12"));
        assert_eq!(encode("-0", "+012"), encode("0", "12"));
        encode("-2147483648", "18446744073709551615");
        for invalid in ["NULL", "", "-", "12x"] {
            assert!(table
                .compaction_key_from_values(&["1".into(), invalid.into()])
                .is_err());
        }
        table.columns[1].tp = 253;
        let mixed = vec!["12".into(), "X'0061'".into()];
        assert_eq!(
            table.compaction_key_from_values(&mixed).unwrap(),
            table
                .compaction_key(&table.key_literals(&mixed).unwrap())
                .unwrap()
        );
    }

    fn remove_unique(table: &mut Table) {
        let mut schema: Value = serde_json::from_str(&table.fingerprint).unwrap();
        schema["index_info"][0]["is_unique"] = Value::Bool(false);
        table.fingerprint = schema.to_string();
    }

    #[test]
    fn repeated_native_unique_key_decisions_cover_all_260_oracles() {
        let repetitions: usize = std::env::var("TICDC_UNIQUE_SCHEMA_REPEATS")
            .map(|v| v.parse().unwrap())
            .unwrap_or(2);
        assert!((2..=512).contains(&repetitions));
        let input = cases();
        assert_eq!(input.len(), 260);
        let inputs: Vec<_> = input
            .iter()
            .map(|case| {
                (
                    Table::from_value(&case["table_info"], "test", "items").unwrap(),
                    row(case),
                    case.get("error")
                        .is_none()
                        .then(|| case["changed"].as_bool().unwrap()),
                    case["name"].as_str().unwrap(),
                )
            })
            .collect();
        let start = std::time::Instant::now();
        for _ in 0..repetitions {
            for (table, row, expected, name) in &inputs {
                let result = std::hint::black_box(table.unique_changed(std::hint::black_box(row)));
                if let Some(expected) = expected {
                    assert_eq!(result.unwrap(), *expected, "{name}");
                } else {
                    assert!(result.is_err(), "{name}");
                }
            }
        }
        eprintln!(
            "UNIQUE_SCHEMA_COST cases=260 repeats={repetitions} calls={} elapsed_ns={}",
            repetitions * inputs.len(),
            start.elapsed().as_nanos()
        );
    }

    #[test]
    fn update_filter_preserves_transitive_virtual_and_partial_key_inputs() {
        use serde_json::json;
        let (mut table, row) = changed_integer();
        let mut schema: Value = serde_json::from_str(&table.fingerprint).unwrap();
        schema["index_info"][0]["idx_cols"][0]["name"]["O"] = json!("expr");
        let columns = schema["cols"].as_array_mut().unwrap();
        columns.push(json!({"name":{"O":"expr"},"hidden":true,"dependences":{"lower":{}}}));
        columns.push(json!({"name":{"O":"Lower"},"dependences":{"u":{}}}));
        table.fingerprint = schema.to_string();
        assert!(!table.unique_changed(&row).unwrap());
        assert!(table.changed_outside_filter(&row, |_| true).unwrap());
        schema["cols"][3]["generated_stored"] = json!(true);
        table.fingerprint = schema.to_string();
        assert!(!table.changed_outside_filter(&row, |_| true).unwrap());
        schema["index_info"][0]["affect_column"] = json!([{"offset":1}]);
        table.fingerprint = schema.to_string();
        assert!(table.changed_outside_filter(&row, |_| true).unwrap());
        schema["index_info"][0]["is_unique"] = json!(false);
        table.fingerprint = schema.to_string();
        assert!(!table.changed_outside_filter(&row, |_| true).unwrap());
    }

    #[test]
    fn changed_fingerprints_and_live_columns_keep_fresh_unique_decisions() {
        let (table, row) = changed_integer();
        assert!(table.unique_changed(&row).unwrap());
        let mut changed = table.clone();
        remove_unique(&mut changed);
        assert!(!changed.unique_changed(&row).unwrap());
        assert!(table.unique_changed(&row).unwrap());
        changed.fingerprint = table.fingerprint.clone();
        assert!(changed.unique_changed(&row).unwrap());
        changed.columns[1].name.make_ascii_uppercase();
        assert!(changed.unique_changed(&row).unwrap());
        changed.columns[1].name = "ordinary".into();
        assert!(!changed.unique_changed(&row).unwrap());
        changed.columns[1].flag |= 4;
        assert!(changed.unique_changed(&row).unwrap());
        let mut delivered = table.clone();
        delivered.delivery(true, true).unwrap();
        assert!(delivered.unique_changed(&row).unwrap());
        let restored = Table::from_value(
            &serde_json::from_str(&delivered.fingerprint).unwrap(),
            "",
            "",
        )
        .unwrap();
        assert!(restored.unique_changed(&row).unwrap());
    }

    #[test]
    fn concurrent_clones_with_different_schemas_keep_their_own_decisions() {
        let (table, row) = changed_integer();
        let mut changed = table.clone();
        remove_unique(&mut changed);
        let barrier = std::sync::Arc::new(std::sync::Barrier::new(2));
        std::thread::scope(|scope| {
            for (table, expected) in [(table, true), (changed, false)] {
                let barrier = barrier.clone();
                let row = &row;
                scope.spawn(move || {
                    barrier.wait();
                    for _ in 0..16 {
                        assert_eq!(table.unique_changed(row).unwrap(), expected);
                    }
                });
            }
        });
    }

    #[test]
    fn changed_invalid_metadata_preserves_errors_and_non_update_shortcuts() {
        let (mut table, mut row) = changed_integer();
        assert!(table.unique_changed(&row).unwrap());
        let original = table.fingerprint.clone();
        table.fingerprint = "{".into();
        assert!(table.unique_changed(&row).is_err());
        row.op_type = 2;
        assert!(!table.unique_changed(&row).unwrap());
        row.op_type = 1;
        let old = std::mem::take(&mut row.old_value);
        assert!(!table.unique_changed(&row).unwrap());
        row.old_value = old;
        table.fingerprint = original;
        assert!(table.unique_changed(&row).unwrap());
    }

    #[test]
    fn unique_key_change() {
        let cases: Vec<Value> = serde_json::from_str(r####"[{"changed":true,"expected":true,"key":"7480000000000000705f728000000000000001","name":"original-case-01","new":"800002000000020305000600616c69636519","old":"800002000000020305000600616c69636514","op_type":1,"original_call":"IsUKChanged(rawKV1, dmlEvent1.TableInfo)","schema":"test","table":"t1","table_info":{"id":112,"name":{"O":"t1","L":"t1"},"charset":"utf8mb4","collate":"utf8mb4_bin","cols":[{"id":1,"name":{"O":"id","L":"id"},"offset":0,"origin_default":null,"origin_default_bit":null,"default":null,"default_bit":null,"default_is_expr":false,"generated_expr_string":"","generated_stored":false,"dependences":null,"type":{"Tp":3,"Flag":4099,"Flen":11,"Decimal":0,"Charset":"binary","Collate":"binary","Elems":null,"ElemsIsBinaryLit":null,"Array":false},"state":5,"comment":"","hidden":false,"change_state_info":null,"version":2},{"id":2,"name":{"O":"name","L":"name"},"offset":1,"origin_default":null,"origin_default_bit":null,"default":null,"default_bit":null,"default_is_expr":false,"generated_expr_string":"","generated_stored":false,"dependences":null,"type":{"Tp":15,"Flag":0,"Flen":32,"Decimal":0,"Charset":"utf8mb4","Collate":"utf8mb4_bin","Elems":null,"ElemsIsBinaryLit":null,"Array":false},"state":5,"comment":"","hidden":false,"change_state_info":null,"version":2},{"id":3,"name":{"O":"age","L":"age"},"offset":2,"origin_default":null,"origin_default_bit":null,"default":null,"default_bit":null,"default_is_expr":false,"generated_expr_string":"","generated_stored":false,"dependences":null,"type":{"Tp":3,"Flag":4,"Flen":11,"Decimal":0,"Charset":"binary","Collate":"binary","Elems":null,"ElemsIsBinaryLit":null,"Array":false},"state":5,"comment":"","hidden":false,"change_state_info":null,"version":2}],"index_info":[{"id":1,"idx_name":{"O":"uk_age","L":"uk_age"},"tbl_name":{"O":"","L":""},"idx_cols":[{"name":{"O":"age","L":"age"},"offset":2,"length":-1}],"state":5,"backfill_state":0,"comment":"","index_type":1,"is_unique":true,"is_primary":false,"is_invisible":false,"is_global":false,"mv_index":false,"vector_index":null,"partial_condition_expr_string":""}],"constraint_info":null,"fk_info":null,"state":0,"pk_is_handle":true,"is_common_handle":false,"common_handle_version":0,"comment":"","auto_inc_id":0,"auto_id_cache":0,"auto_rand_id":0,"max_col_id":0,"max_idx_id":0,"max_fk_id":0,"max_cst_id":0,"update_timestamp":0,"ShardRowIDBits":0,"max_shard_row_id_bits":0,"auto_random_bits":0,"auto_random_range_bits":0,"pre_split_regions":0,"partition":null,"compression":"","view":null,"sequence":null,"Lock":null,"version":0,"tiflash_replica":null,"is_columnar":false,"temp_table_type":0,"cache_table_status":0,"policy_ref_info":null,"stats_options":null,"exchange_partition_info":null,"ttl_info":null,"revision":0}},{"changed":false,"expected":false,"key":"7480000000000000705f728000000000000002","name":"original-case-02","new":"800002000000020306000700726f626572741e","old":"800002000000020303000400626f621e","op_type":1,"original_call":"IsUKChanged(rawKV2, dmlEvent2.TableInfo)","schema":"test","table":"t1","table_info":{"id":112,"name":{"O":"t1","L":"t1"},"charset":"utf8mb4","collate":"utf8mb4_bin","cols":[{"id":1,"name":{"O":"id","L":"id"},"offset":0,"origin_default":null,"origin_default_bit":null,"default":null,"default_bit":null,"default_is_expr":false,"generated_expr_string":"","generated_stored":false,"dependences":null,"type":{"Tp":3,"Flag":4099,"Flen":11,"Decimal":0,"Charset":"binary","Collate":"binary","Elems":null,"ElemsIsBinaryLit":null,"Array":false},"state":5,"comment":"","hidden":false,"change_state_info":null,"version":2},{"id":2,"name":{"O":"name","L":"name"},"offset":1,"origin_default":null,"origin_default_bit":null,"default":null,"default_bit":null,"default_is_expr":false,"generated_expr_string":"","generated_stored":false,"dependences":null,"type":{"Tp":15,"Flag":0,"Flen":32,"Decimal":0,"Charset":"utf8mb4","Collate":"utf8mb4_bin","Elems":null,"ElemsIsBinaryLit":null,"Array":false},"state":5,"comment":"","hidden":false,"change_state_info":null,"version":2},{"id":3,"name":{"O":"age","L":"age"},"offset":2,"origin_default":null,"origin_default_bit":null,"default":null,"default_bit":null,"default_is_expr":false,"generated_expr_string":"","generated_stored":false,"dependences":null,"type":{"Tp":3,"Flag":4,"Flen":11,"Decimal":0,"Charset":"binary","Collate":"binary","Elems":null,"ElemsIsBinaryLit":null,"Array":false},"state":5,"comment":"","hidden":false,"change_state_info":null,"version":2}],"index_info":[{"id":1,"idx_name":{"O":"uk_age","L":"uk_age"},"tbl_name":{"O":"","L":""},"idx_cols":[{"name":{"O":"age","L":"age"},"offset":2,"length":-1}],"state":5,"backfill_state":0,"comment":"","index_type":1,"is_unique":true,"is_primary":false,"is_invisible":false,"is_global":false,"mv_index":false,"vector_index":null,"partial_condition_expr_string":""}],"constraint_info":null,"fk_info":null,"state":0,"pk_is_handle":true,"is_common_handle":false,"common_handle_version":0,"comment":"","auto_inc_id":0,"auto_id_cache":0,"auto_rand_id":0,"max_col_id":0,"max_idx_id":0,"max_fk_id":0,"max_cst_id":0,"update_timestamp":0,"ShardRowIDBits":0,"max_shard_row_id_bits":0,"auto_random_bits":0,"auto_random_range_bits":0,"pre_split_regions":0,"partition":null,"compression":"","view":null,"sequence":null,"Lock":null,"version":0,"tiflash_replica":null,"is_columnar":false,"temp_table_type":0,"cache_table_status":0,"policy_ref_info":null,"stats_options":null,"exchange_partition_info":null,"ttl_info":null,"revision":0}},{"changed":true,"expected":true,"key":"7480000000000000725f728000000000000001","name":"original-case-03","new":"800003000000020304070008001000636861726c6573197368616e67686169","old":"800003000000020304070008001000636861726c6965197368616e67686169","op_type":1,"original_call":"IsUKChanged(rawKV3, dmlEvent3.TableInfo)","schema":"test","table":"t3","table_info":{"id":114,"name":{"O":"t3","L":"t3"},"charset":"utf8mb4","collate":"utf8mb4_bin","cols":[{"id":1,"name":{"O":"id","L":"id"},"offset":0,"origin_default":null,"origin_default_bit":null,"default":null,"default_bit":null,"default_is_expr":false,"generated_expr_string":"","generated_stored":false,"dependences":null,"type":{"Tp":3,"Flag":4099,"Flen":11,"Decimal":0,"Charset":"binary","Collate":"binary","Elems":null,"ElemsIsBinaryLit":null,"Array":false},"state":5,"comment":"","hidden":false,"change_state_info":null,"version":2},{"id":2,"name":{"O":"name","L":"name"},"offset":1,"origin_default":null,"origin_default_bit":null,"default":null,"default_bit":null,"default_is_expr":false,"generated_expr_string":"","generated_stored":false,"dependences":null,"type":{"Tp":15,"Flag":8,"Flen":32,"Decimal":0,"Charset":"utf8mb4","Collate":"utf8mb4_bin","Elems":null,"ElemsIsBinaryLit":null,"Array":false},"state":5,"comment":"","hidden":false,"change_state_info":null,"version":2},{"id":3,"name":{"O":"age","L":"age"},"offset":2,"origin_default":null,"origin_default_bit":null,"default":null,"default_bit":null,"default_is_expr":false,"generated_expr_string":"","generated_stored":false,"dependences":null,"type":{"Tp":3,"Flag":0,"Flen":11,"Decimal":0,"Charset":"binary","Collate":"binary","Elems":null,"ElemsIsBinaryLit":null,"Array":false},"state":5,"comment":"","hidden":false,"change_state_info":null,"version":2},{"id":4,"name":{"O":"city","L":"city"},"offset":3,"origin_default":null,"origin_default_bit":null,"default":null,"default_bit":null,"default_is_expr":false,"generated_expr_string":"","generated_stored":false,"dependences":null,"type":{"Tp":15,"Flag":0,"Flen":32,"Decimal":0,"Charset":"utf8mb4","Collate":"utf8mb4_bin","Elems":null,"ElemsIsBinaryLit":null,"Array":false},"state":5,"comment":"","hidden":false,"change_state_info":null,"version":2}],"index_info":[{"id":1,"idx_name":{"O":"uk_name_age","L":"uk_name_age"},"tbl_name":{"O":"","L":""},"idx_cols":[{"name":{"O":"name","L":"name"},"offset":1,"length":-1},{"name":{"O":"age","L":"age"},"offset":2,"length":-1}],"state":5,"backfill_state":0,"comment":"","index_type":1,"is_unique":true,"is_primary":false,"is_invisible":false,"is_global":false,"mv_index":false,"vector_index":null,"partial_condition_expr_string":""}],"constraint_info":null,"fk_info":null,"state":0,"pk_is_handle":true,"is_common_handle":false,"common_handle_version":0,"comment":"","auto_inc_id":0,"auto_id_cache":0,"auto_rand_id":0,"max_col_id":0,"max_idx_id":0,"max_fk_id":0,"max_cst_id":0,"update_timestamp":0,"ShardRowIDBits":0,"max_shard_row_id_bits":0,"auto_random_bits":0,"auto_random_range_bits":0,"pre_split_regions":0,"partition":null,"compression":"","view":null,"sequence":null,"Lock":null,"version":0,"tiflash_replica":null,"is_columnar":false,"temp_table_type":0,"cache_table_status":0,"policy_ref_info":null,"stats_options":null,"exchange_partition_info":null,"ttl_info":null,"revision":0}},{"changed":false,"expected":false,"key":"7480000000000000725f728000000000000002","name":"original-case-04","new":"800003000000020304050006000f0064617669641c6775616e677a686f75","old":"800003000000020304050006000d0064617669641c6265696a696e67","op_type":1,"original_call":"IsUKChanged(rawKV4, dmlEvent4.TableInfo)","schema":"test","table":"t3","table_info":{"id":114,"name":{"O":"t3","L":"t3"},"charset":"utf8mb4","collate":"utf8mb4_bin","cols":[{"id":1,"name":{"O":"id","L":"id"},"offset":0,"origin_default":null,"origin_default_bit":null,"default":null,"default_bit":null,"default_is_expr":false,"generated_expr_string":"","generated_stored":false,"dependences":null,"type":{"Tp":3,"Flag":4099,"Flen":11,"Decimal":0,"Charset":"binary","Collate":"binary","Elems":null,"ElemsIsBinaryLit":null,"Array":false},"state":5,"comment":"","hidden":false,"change_state_info":null,"version":2},{"id":2,"name":{"O":"name","L":"name"},"offset":1,"origin_default":null,"origin_default_bit":null,"default":null,"default_bit":null,"default_is_expr":false,"generated_expr_string":"","generated_stored":false,"dependences":null,"type":{"Tp":15,"Flag":8,"Flen":32,"Decimal":0,"Charset":"utf8mb4","Collate":"utf8mb4_bin","Elems":null,"ElemsIsBinaryLit":null,"Array":false},"state":5,"comment":"","hidden":false,"change_state_info":null,"version":2},{"id":3,"name":{"O":"age","L":"age"},"offset":2,"origin_default":null,"origin_default_bit":null,"default":null,"default_bit":null,"default_is_expr":false,"generated_expr_string":"","generated_stored":false,"dependences":null,"type":{"Tp":3,"Flag":0,"Flen":11,"Decimal":0,"Charset":"binary","Collate":"binary","Elems":null,"ElemsIsBinaryLit":null,"Array":false},"state":5,"comment":"","hidden":false,"change_state_info":null,"version":2},{"id":4,"name":{"O":"city","L":"city"},"offset":3,"origin_default":null,"origin_default_bit":null,"default":null,"default_bit":null,"default_is_expr":false,"generated_expr_string":"","generated_stored":false,"dependences":null,"type":{"Tp":15,"Flag":0,"Flen":32,"Decimal":0,"Charset":"utf8mb4","Collate":"utf8mb4_bin","Elems":null,"ElemsIsBinaryLit":null,"Array":false},"state":5,"comment":"","hidden":false,"change_state_info":null,"version":2}],"index_info":[{"id":1,"idx_name":{"O":"uk_name_age","L":"uk_name_age"},"tbl_name":{"O":"","L":""},"idx_cols":[{"name":{"O":"name","L":"name"},"offset":1,"length":-1},{"name":{"O":"age","L":"age"},"offset":2,"length":-1}],"state":5,"backfill_state":0,"comment":"","index_type":1,"is_unique":true,"is_primary":false,"is_invisible":false,"is_global":false,"mv_index":false,"vector_index":null,"partial_condition_expr_string":""}],"constraint_info":null,"fk_info":null,"state":0,"pk_is_handle":true,"is_common_handle":false,"common_handle_version":0,"comment":"","auto_inc_id":0,"auto_id_cache":0,"auto_rand_id":0,"max_col_id":0,"max_idx_id":0,"max_fk_id":0,"max_cst_id":0,"update_timestamp":0,"ShardRowIDBits":0,"max_shard_row_id_bits":0,"auto_random_bits":0,"auto_random_range_bits":0,"pre_split_regions":0,"partition":null,"compression":"","view":null,"sequence":null,"Lock":null,"version":0,"tiflash_replica":null,"is_columnar":false,"temp_table_type":0,"cache_table_status":0,"policy_ref_info":null,"stats_options":null,"exchange_partition_info":null,"ttl_info":null,"revision":0}},{"changed":true,"expected":true,"key":"7480000000000000745f728000000000000001","name":"original-case-05","new":"80000300000002030415001f002400616c6963652e6e6577406578616d706c652e636f6d31323334353637383930616c696365","old":"80000300000002030411001b002000616c696365406578616d706c652e636f6d31323334353637383930616c696365","op_type":1,"original_call":"IsUKChanged(rawKV5, dmlEvent5.TableInfo)","schema":"test","table":"t5","table_info":{"id":116,"name":{"O":"t5","L":"t5"},"charset":"utf8mb4","collate":"utf8mb4_bin","cols":[{"id":1,"name":{"O":"id","L":"id"},"offset":0,"origin_default":null,"origin_default_bit":null,"default":null,"default_bit":null,"default_is_expr":false,"generated_expr_string":"","generated_stored":false,"dependences":null,"type":{"Tp":3,"Flag":4099,"Flen":11,"Decimal":0,"Charset":"binary","Collate":"binary","Elems":null,"ElemsIsBinaryLit":null,"Array":false},"state":5,"comment":"","hidden":false,"change_state_info":null,"version":2},{"id":2,"name":{"O":"email","L":"email"},"offset":1,"origin_default":null,"origin_default_bit":null,"default":null,"default_bit":null,"default_is_expr":false,"generated_expr_string":"","generated_stored":false,"dependences":null,"type":{"Tp":15,"Flag":4,"Flen":64,"Decimal":0,"Charset":"utf8mb4","Collate":"utf8mb4_bin","Elems":null,"ElemsIsBinaryLit":null,"Array":false},"state":5,"comment":"","hidden":false,"change_state_info":null,"version":2},{"id":3,"name":{"O":"phone","L":"phone"},"offset":2,"origin_default":null,"origin_default_bit":null,"default":null,"default_bit":null,"default_is_expr":false,"generated_expr_string":"","generated_stored":false,"dependences":null,"type":{"Tp":15,"Flag":4,"Flen":20,"Decimal":0,"Charset":"utf8mb4","Collate":"utf8mb4_bin","Elems":null,"ElemsIsBinaryLit":null,"Array":false},"state":5,"comment":"","hidden":false,"change_state_info":null,"version":2},{"id":4,"name":{"O":"name","L":"name"},"offset":3,"origin_default":null,"origin_default_bit":null,"default":null,"default_bit":null,"default_is_expr":false,"generated_expr_string":"","generated_stored":false,"dependences":null,"type":{"Tp":15,"Flag":0,"Flen":32,"Decimal":0,"Charset":"utf8mb4","Collate":"utf8mb4_bin","Elems":null,"ElemsIsBinaryLit":null,"Array":false},"state":5,"comment":"","hidden":false,"change_state_info":null,"version":2}],"index_info":[{"id":1,"idx_name":{"O":"uk_email","L":"uk_email"},"tbl_name":{"O":"","L":""},"idx_cols":[{"name":{"O":"email","L":"email"},"offset":1,"length":-1}],"state":5,"backfill_state":0,"comment":"","index_type":1,"is_unique":true,"is_primary":false,"is_invisible":false,"is_global":false,"mv_index":false,"vector_index":null,"partial_condition_expr_string":""},{"id":2,"idx_name":{"O":"uk_phone","L":"uk_phone"},"tbl_name":{"O":"","L":""},"idx_cols":[{"name":{"O":"phone","L":"phone"},"offset":2,"length":-1}],"state":5,"backfill_state":0,"comment":"","index_type":1,"is_unique":true,"is_primary":false,"is_invisible":false,"is_global":false,"mv_index":false,"vector_index":null,"partial_condition_expr_string":""}],"constraint_info":null,"fk_info":null,"state":0,"pk_is_handle":true,"is_common_handle":false,"common_handle_version":0,"comment":"","auto_inc_id":0,"auto_id_cache":0,"auto_rand_id":0,"max_col_id":0,"max_idx_id":0,"max_fk_id":0,"max_cst_id":0,"update_timestamp":0,"ShardRowIDBits":0,"max_shard_row_id_bits":0,"auto_random_bits":0,"auto_random_range_bits":0,"pre_split_regions":0,"partition":null,"compression":"","view":null,"sequence":null,"Lock":null,"version":0,"tiflash_replica":null,"is_columnar":false,"temp_table_type":0,"cache_table_status":0,"policy_ref_info":null,"stats_options":null,"exchange_partition_info":null,"ttl_info":null,"revision":0}},{"changed":true,"expected":true,"key":"7480000000000000745f728000000000000002","name":"original-case-06","new":"8000030000000203040f0019001c00626f62406578616d706c652e636f6d31313131313131313131626f62","old":"8000030000000203040f0019001c00626f62406578616d706c652e636f6d30393837363534333231626f62","op_type":1,"original_call":"IsUKChanged(rawKV6, dmlEvent6.TableInfo)","schema":"test","table":"t5","table_info":{"id":116,"name":{"O":"t5","L":"t5"},"charset":"utf8mb4","collate":"utf8mb4_bin","cols":[{"id":1,"name":{"O":"id","L":"id"},"offset":0,"origin_default":null,"origin_default_bit":null,"default":null,"default_bit":null,"default_is_expr":false,"generated_expr_string":"","generated_stored":false,"dependences":null,"type":{"Tp":3,"Flag":4099,"Flen":11,"Decimal":0,"Charset":"binary","Collate":"binary","Elems":null,"ElemsIsBinaryLit":null,"Array":false},"state":5,"comment":"","hidden":false,"change_state_info":null,"version":2},{"id":2,"name":{"O":"email","L":"email"},"offset":1,"origin_default":null,"origin_default_bit":null,"default":null,"default_bit":null,"default_is_expr":false,"generated_expr_string":"","generated_stored":false,"dependences":null,"type":{"Tp":15,"Flag":4,"Flen":64,"Decimal":0,"Charset":"utf8mb4","Collate":"utf8mb4_bin","Elems":null,"ElemsIsBinaryLit":null,"Array":false},"state":5,"comment":"","hidden":false,"change_state_info":null,"version":2},{"id":3,"name":{"O":"phone","L":"phone"},"offset":2,"origin_default":null,"origin_default_bit":null,"default":null,"default_bit":null,"default_is_expr":false,"generated_expr_string":"","generated_stored":false,"dependences":null,"type":{"Tp":15,"Flag":4,"Flen":20,"Decimal":0,"Charset":"utf8mb4","Collate":"utf8mb4_bin","Elems":null,"ElemsIsBinaryLit":null,"Array":false},"state":5,"comment":"","hidden":false,"change_state_info":null,"version":2},{"id":4,"name":{"O":"name","L":"name"},"offset":3,"origin_default":null,"origin_default_bit":null,"default":null,"default_bit":null,"default_is_expr":false,"generated_expr_string":"","generated_stored":false,"dependences":null,"type":{"Tp":15,"Flag":0,"Flen":32,"Decimal":0,"Charset":"utf8mb4","Collate":"utf8mb4_bin","Elems":null,"ElemsIsBinaryLit":null,"Array":false},"state":5,"comment":"","hidden":false,"change_state_info":null,"version":2}],"index_info":[{"id":1,"idx_name":{"O":"uk_email","L":"uk_email"},"tbl_name":{"O":"","L":""},"idx_cols":[{"name":{"O":"email","L":"email"},"offset":1,"length":-1}],"state":5,"backfill_state":0,"comment":"","index_type":1,"is_unique":true,"is_primary":false,"is_invisible":false,"is_global":false,"mv_index":false,"vector_index":null,"partial_condition_expr_string":""},{"id":2,"idx_name":{"O":"uk_phone","L":"uk_phone"},"tbl_name":{"O":"","L":""},"idx_cols":[{"name":{"O":"phone","L":"phone"},"offset":2,"length":-1}],"state":5,"backfill_state":0,"comment":"","index_type":1,"is_unique":true,"is_primary":false,"is_invisible":false,"is_global":false,"mv_index":false,"vector_index":null,"partial_condition_expr_string":""}],"constraint_info":null,"fk_info":null,"state":0,"pk_is_handle":true,"is_common_handle":false,"common_handle_version":0,"comment":"","auto_inc_id":0,"auto_id_cache":0,"auto_rand_id":0,"max_col_id":0,"max_idx_id":0,"max_fk_id":0,"max_cst_id":0,"update_timestamp":0,"ShardRowIDBits":0,"max_shard_row_id_bits":0,"auto_random_bits":0,"auto_random_range_bits":0,"pre_split_regions":0,"partition":null,"compression":"","view":null,"sequence":null,"Lock":null,"version":0,"tiflash_replica":null,"is_columnar":false,"temp_table_type":0,"cache_table_status":0,"policy_ref_info":null,"stats_options":null,"exchange_partition_info":null,"ttl_info":null,"revision":0}},{"changed":false,"expected":false,"key":"7480000000000000745f728000000000000003","name":"original-case-07","new":"80000300000002030413001d002400636861726c6965406578616d706c652e636f6d32323232323232323232636861726c6573","old":"80000300000002030413001d002400636861726c6965406578616d706c652e636f6d32323232323232323232636861726c6965","op_type":1,"original_call":"IsUKChanged(rawKV7, dmlEvent7.TableInfo)","schema":"test","table":"t5","table_info":{"id":116,"name":{"O":"t5","L":"t5"},"charset":"utf8mb4","collate":"utf8mb4_bin","cols":[{"id":1,"name":{"O":"id","L":"id"},"offset":0,"origin_default":null,"origin_default_bit":null,"default":null,"default_bit":null,"default_is_expr":false,"generated_expr_string":"","generated_stored":false,"dependences":null,"type":{"Tp":3,"Flag":4099,"Flen":11,"Decimal":0,"Charset":"binary","Collate":"binary","Elems":null,"ElemsIsBinaryLit":null,"Array":false},"state":5,"comment":"","hidden":false,"change_state_info":null,"version":2},{"id":2,"name":{"O":"email","L":"email"},"offset":1,"origin_default":null,"origin_default_bit":null,"default":null,"default_bit":null,"default_is_expr":false,"generated_expr_string":"","generated_stored":false,"dependences":null,"type":{"Tp":15,"Flag":4,"Flen":64,"Decimal":0,"Charset":"utf8mb4","Collate":"utf8mb4_bin","Elems":null,"ElemsIsBinaryLit":null,"Array":false},"state":5,"comment":"","hidden":false,"change_state_info":null,"version":2},{"id":3,"name":{"O":"phone","L":"phone"},"offset":2,"origin_default":null,"origin_default_bit":null,"default":null,"default_bit":null,"default_is_expr":false,"generated_expr_string":"","generated_stored":false,"dependences":null,"type":{"Tp":15,"Flag":4,"Flen":20,"Decimal":0,"Charset":"utf8mb4","Collate":"utf8mb4_bin","Elems":null,"ElemsIsBinaryLit":null,"Array":false},"state":5,"comment":"","hidden":false,"change_state_info":null,"version":2},{"id":4,"name":{"O":"name","L":"name"},"offset":3,"origin_default":null,"origin_default_bit":null,"default":null,"default_bit":null,"default_is_expr":false,"generated_expr_string":"","generated_stored":false,"dependences":null,"type":{"Tp":15,"Flag":0,"Flen":32,"Decimal":0,"Charset":"utf8mb4","Collate":"utf8mb4_bin","Elems":null,"ElemsIsBinaryLit":null,"Array":false},"state":5,"comment":"","hidden":false,"change_state_info":null,"version":2}],"index_info":[{"id":1,"idx_name":{"O":"uk_email","L":"uk_email"},"tbl_name":{"O":"","L":""},"idx_cols":[{"name":{"O":"email","L":"email"},"offset":1,"length":-1}],"state":5,"backfill_state":0,"comment":"","index_type":1,"is_unique":true,"is_primary":false,"is_invisible":false,"is_global":false,"mv_index":false,"vector_index":null,"partial_condition_expr_string":""},{"id":2,"idx_name":{"O":"uk_phone","L":"uk_phone"},"tbl_name":{"O":"","L":""},"idx_cols":[{"name":{"O":"phone","L":"phone"},"offset":2,"length":-1}],"state":5,"backfill_state":0,"comment":"","index_type":1,"is_unique":true,"is_primary":false,"is_invisible":false,"is_global":false,"mv_index":false,"vector_index":null,"partial_condition_expr_string":""}],"constraint_info":null,"fk_info":null,"state":0,"pk_is_handle":true,"is_common_handle":false,"common_handle_version":0,"comment":"","auto_inc_id":0,"auto_id_cache":0,"auto_rand_id":0,"max_col_id":0,"max_idx_id":0,"max_fk_id":0,"max_cst_id":0,"update_timestamp":0,"ShardRowIDBits":0,"max_shard_row_id_bits":0,"auto_random_bits":0,"auto_random_range_bits":0,"pre_split_regions":0,"partition":null,"compression":"","view":null,"sequence":null,"Lock":null,"version":0,"tiflash_replica":null,"is_columnar":false,"temp_table_type":0,"cache_table_status":0,"policy_ref_info":null,"stats_options":null,"exchange_partition_info":null,"ttl_info":null,"revision":0}},{"changed":false,"expected":false,"key":"7480000000000000765f728000000000000001","name":"original-case-08","new":"80000200000002030300040065766117","old":"80000200000002030300040065766516","op_type":1,"original_call":"IsUKChanged(rawKV8, dmlEvent8.TableInfo)","schema":"test","table":"t8","table_info":{"id":118,"name":{"O":"t8","L":"t8"},"charset":"utf8mb4","collate":"utf8mb4_bin","cols":[{"id":1,"name":{"O":"id","L":"id"},"offset":0,"origin_default":null,"origin_default_bit":null,"default":null,"default_bit":null,"default_is_expr":false,"generated_expr_string":"","generated_stored":false,"dependences":null,"type":{"Tp":3,"Flag":4099,"Flen":11,"Decimal":0,"Charset":"binary","Collate":"binary","Elems":null,"ElemsIsBinaryLit":null,"Array":false},"state":5,"comment":"","hidden":false,"change_state_info":null,"version":2},{"id":2,"name":{"O":"name","L":"name"},"offset":1,"origin_default":null,"origin_default_bit":null,"default":null,"default_bit":null,"default_is_expr":false,"generated_expr_string":"","generated_stored":false,"dependences":null,"type":{"Tp":15,"Flag":0,"Flen":32,"Decimal":0,"Charset":"utf8mb4","Collate":"utf8mb4_bin","Elems":null,"ElemsIsBinaryLit":null,"Array":false},"state":5,"comment":"","hidden":false,"change_state_info":null,"version":2},{"id":3,"name":{"O":"age","L":"age"},"offset":2,"origin_default":null,"origin_default_bit":null,"default":null,"default_bit":null,"default_is_expr":false,"generated_expr_string":"","generated_stored":false,"dependences":null,"type":{"Tp":3,"Flag":0,"Flen":11,"Decimal":0,"Charset":"binary","Collate":"binary","Elems":null,"ElemsIsBinaryLit":null,"Array":false},"state":5,"comment":"","hidden":false,"change_state_info":null,"version":2}],"index_info":null,"constraint_info":null,"fk_info":null,"state":0,"pk_is_handle":true,"is_common_handle":false,"common_handle_version":0,"comment":"","auto_inc_id":0,"auto_id_cache":0,"auto_rand_id":0,"max_col_id":0,"max_idx_id":0,"max_fk_id":0,"max_cst_id":0,"update_timestamp":0,"ShardRowIDBits":0,"max_shard_row_id_bits":0,"auto_random_bits":0,"auto_random_range_bits":0,"pre_split_regions":0,"partition":null,"compression":"","view":null,"sequence":null,"Lock":null,"version":0,"tiflash_replica":null,"is_columnar":false,"temp_table_type":0,"cache_table_status":0,"policy_ref_info":null,"stats_options":null,"exchange_partition_info":null,"ttl_info":null,"revision":0}},{"changed":true,"expected":true,"key":"7480000000000000785f728000000000000001","name":"original-case-09","new":"80000300000002030406000b000c006a6f686e6e79736d6974681e","old":"8000030000000203040400070008006a6f686e646f651e","op_type":1,"original_call":"IsUKChanged(rawKV9, dmlEvent9.TableInfo)","schema":"test","table":"t9","table_info":{"id":120,"name":{"O":"t9","L":"t9"},"charset":"utf8mb4","collate":"utf8mb4_bin","cols":[{"id":1,"name":{"O":"id","L":"id"},"offset":0,"origin_default":null,"origin_default_bit":null,"default":null,"default_bit":null,"default_is_expr":false,"generated_expr_string":"","generated_stored":false,"dependences":null,"type":{"Tp":3,"Flag":4099,"Flen":11,"Decimal":0,"Charset":"binary","Collate":"binary","Elems":null,"ElemsIsBinaryLit":null,"Array":false},"state":5,"comment":"","hidden":false,"change_state_info":null,"version":2},{"id":2,"name":{"O":"first_name","L":"first_name"},"offset":1,"origin_default":null,"origin_default_bit":null,"default":null,"default_bit":null,"default_is_expr":false,"generated_expr_string":"","generated_stored":false,"dependences":null,"type":{"Tp":15,"Flag":8,"Flen":32,"Decimal":0,"Charset":"utf8mb4","Collate":"utf8mb4_bin","Elems":null,"ElemsIsBinaryLit":null,"Array":false},"state":5,"comment":"","hidden":false,"change_state_info":null,"version":2},{"id":3,"name":{"O":"last_name","L":"last_name"},"offset":2,"origin_default":null,"origin_default_bit":null,"default":null,"default_bit":null,"default_is_expr":false,"generated_expr_string":"","generated_stored":false,"dependences":null,"type":{"Tp":15,"Flag":0,"Flen":32,"Decimal":0,"Charset":"utf8mb4","Collate":"utf8mb4_bin","Elems":null,"ElemsIsBinaryLit":null,"Array":false},"state":5,"comment":"","hidden":false,"change_state_info":null,"version":2},{"id":4,"name":{"O":"age","L":"age"},"offset":3,"origin_default":null,"origin_default_bit":null,"default":null,"default_bit":null,"default_is_expr":false,"generated_expr_string":"","generated_stored":false,"dependences":null,"type":{"Tp":3,"Flag":0,"Flen":11,"Decimal":0,"Charset":"binary","Collate":"binary","Elems":null,"ElemsIsBinaryLit":null,"Array":false},"state":5,"comment":"","hidden":false,"change_state_info":null,"version":2}],"index_info":[{"id":1,"idx_name":{"O":"uk_full_name","L":"uk_full_name"},"tbl_name":{"O":"","L":""},"idx_cols":[{"name":{"O":"first_name","L":"first_name"},"offset":1,"length":-1},{"name":{"O":"last_name","L":"last_name"},"offset":2,"length":-1}],"state":5,"backfill_state":0,"comment":"","index_type":1,"is_unique":true,"is_primary":false,"is_invisible":false,"is_global":false,"mv_index":false,"vector_index":null,"partial_condition_expr_string":""}],"constraint_info":null,"fk_info":null,"state":0,"pk_is_handle":true,"is_common_handle":false,"common_handle_version":0,"comment":"","auto_inc_id":0,"auto_id_cache":0,"auto_rand_id":0,"max_col_id":0,"max_idx_id":0,"max_fk_id":0,"max_cst_id":0,"update_timestamp":0,"ShardRowIDBits":0,"max_shard_row_id_bits":0,"auto_random_bits":0,"auto_random_range_bits":0,"pre_split_regions":0,"partition":null,"compression":"","view":null,"sequence":null,"Lock":null,"version":0,"tiflash_replica":null,"is_columnar":false,"temp_table_type":0,"cache_table_status":0,"policy_ref_info":null,"stats_options":null,"exchange_partition_info":null,"ttl_info":null,"revision":0}},{"changed":false,"expected":false,"key":"7480000000000000705f72800000000000000a","name":"original-case-10","new":"8000020000000203040005007465737428","old":"8000020000000203040005007465737428","op_type":1,"original_call":"IsUKChanged(rawKV10, dmlEvent10.TableInfo)","schema":"test","table":"t1","table_info":{"id":112,"name":{"O":"t1","L":"t1"},"charset":"utf8mb4","collate":"utf8mb4_bin","cols":[{"id":1,"name":{"O":"id","L":"id"},"offset":0,"origin_default":null,"origin_default_bit":null,"default":null,"default_bit":null,"default_is_expr":false,"generated_expr_string":"","generated_stored":false,"dependences":null,"type":{"Tp":3,"Flag":4099,"Flen":11,"Decimal":0,"Charset":"binary","Collate":"binary","Elems":null,"ElemsIsBinaryLit":null,"Array":false},"state":5,"comment":"","hidden":false,"change_state_info":null,"version":2},{"id":2,"name":{"O":"name","L":"name"},"offset":1,"origin_default":null,"origin_default_bit":null,"default":null,"default_bit":null,"default_is_expr":false,"generated_expr_string":"","generated_stored":false,"dependences":null,"type":{"Tp":15,"Flag":0,"Flen":32,"Decimal":0,"Charset":"utf8mb4","Collate":"utf8mb4_bin","Elems":null,"ElemsIsBinaryLit":null,"Array":false},"state":5,"comment":"","hidden":false,"change_state_info":null,"version":2},{"id":3,"name":{"O":"age","L":"age"},"offset":2,"origin_default":null,"origin_default_bit":null,"default":null,"default_bit":null,"default_is_expr":false,"generated_expr_string":"","generated_stored":false,"dependences":null,"type":{"Tp":3,"Flag":4,"Flen":11,"Decimal":0,"Charset":"binary","Collate":"binary","Elems":null,"ElemsIsBinaryLit":null,"Array":false},"state":5,"comment":"","hidden":false,"change_state_info":null,"version":2}],"index_info":[{"id":1,"idx_name":{"O":"uk_age","L":"uk_age"},"tbl_name":{"O":"","L":""},"idx_cols":[{"name":{"O":"age","L":"age"},"offset":2,"length":-1}],"state":5,"backfill_state":0,"comment":"","index_type":1,"is_unique":true,"is_primary":false,"is_invisible":false,"is_global":false,"mv_index":false,"vector_index":null,"partial_condition_expr_string":""}],"constraint_info":null,"fk_info":null,"state":0,"pk_is_handle":true,"is_common_handle":false,"common_handle_version":0,"comment":"","auto_inc_id":0,"auto_id_cache":0,"auto_rand_id":0,"max_col_id":0,"max_idx_id":0,"max_fk_id":0,"max_cst_id":0,"update_timestamp":0,"ShardRowIDBits":0,"max_shard_row_id_bits":0,"auto_random_bits":0,"auto_random_range_bits":0,"pre_split_regions":0,"partition":null,"compression":"","view":null,"sequence":null,"Lock":null,"version":0,"tiflash_replica":null,"is_columnar":false,"temp_table_type":0,"cache_table_status":0,"policy_ref_info":null,"stats_options":null,"exchange_partition_info":null,"ttl_info":null,"revision":0}},{"changed":true,"expected":true,"key":"74800000000000007a5f728000000000000001","name":"original-case-11","new":"800002000000020305000600616c69636521","old":"800002000000020305000600616c69636514","op_type":1,"original_call":"IsUKChanged(rawKV11, dmlEvent11.TableInfo)","schema":"test","table":"t11","table_info":{"id":122,"name":{"O":"t11","L":"t11"},"charset":"utf8mb4","collate":"utf8mb4_bin","cols":[{"id":1,"name":{"O":"id","L":"id"},"offset":0,"origin_default":null,"origin_default_bit":null,"default":null,"default_bit":null,"default_is_expr":false,"generated_expr_string":"","generated_stored":false,"dependences":null,"type":{"Tp":3,"Flag":4099,"Flen":11,"Decimal":0,"Charset":"binary","Collate":"binary","Elems":null,"ElemsIsBinaryLit":null,"Array":false},"state":5,"comment":"","hidden":false,"change_state_info":null,"version":2},{"id":2,"name":{"O":"name","L":"name"},"offset":1,"origin_default":null,"origin_default_bit":null,"default":null,"default_bit":null,"default_is_expr":false,"generated_expr_string":"","generated_stored":false,"dependences":null,"type":{"Tp":15,"Flag":0,"Flen":32,"Decimal":0,"Charset":"utf8mb4","Collate":"utf8mb4_bin","Elems":null,"ElemsIsBinaryLit":null,"Array":false},"state":5,"comment":"","hidden":false,"change_state_info":null,"version":2},{"id":3,"name":{"O":"age","L":"age"},"offset":2,"origin_default":null,"origin_default_bit":null,"default":null,"default_bit":null,"default_is_expr":false,"generated_expr_string":"","generated_stored":false,"dependences":null,"type":{"Tp":3,"Flag":4,"Flen":11,"Decimal":0,"Charset":"binary","Collate":"binary","Elems":null,"ElemsIsBinaryLit":null,"Array":false},"state":5,"comment":"","hidden":false,"change_state_info":null,"version":2}],"index_info":[{"id":1,"idx_name":{"O":"age","L":"age"},"tbl_name":{"O":"","L":""},"idx_cols":[{"name":{"O":"age","L":"age"},"offset":2,"length":-1}],"state":5,"backfill_state":0,"comment":"","index_type":1,"is_unique":true,"is_primary":false,"is_invisible":false,"is_global":false,"mv_index":false,"vector_index":null,"partial_condition_expr_string":""}],"constraint_info":null,"fk_info":null,"state":0,"pk_is_handle":true,"is_common_handle":false,"common_handle_version":0,"comment":"","auto_inc_id":0,"auto_id_cache":0,"auto_rand_id":0,"max_col_id":0,"max_idx_id":0,"max_fk_id":0,"max_cst_id":0,"update_timestamp":0,"ShardRowIDBits":0,"max_shard_row_id_bits":0,"auto_random_bits":0,"auto_random_range_bits":0,"pre_split_regions":0,"partition":null,"compression":"","view":null,"sequence":null,"Lock":null,"version":0,"tiflash_replica":null,"is_columnar":false,"temp_table_type":0,"cache_table_status":0,"policy_ref_info":null,"stats_options":null,"exchange_partition_info":null,"ttl_info":null,"revision":0}},{"changed":false,"expected":false,"key":"74800000000000007c5f728000000000000001","name":"original-case-12","new":"800002000000020305000600616c6963651e","old":"800002000000020305000600616c69636514","op_type":1,"original_call":"IsUKChanged(rawKV12, dmlEvent12.TableInfo)","schema":"test","table":"t12","table_info":{"id":124,"name":{"O":"t12","L":"t12"},"charset":"utf8mb4","collate":"utf8mb4_bin","cols":[{"id":1,"name":{"O":"id","L":"id"},"offset":0,"origin_default":null,"origin_default_bit":null,"default":null,"default_bit":null,"default_is_expr":false,"generated_expr_string":"","generated_stored":false,"dependences":null,"type":{"Tp":3,"Flag":4099,"Flen":11,"Decimal":0,"Charset":"binary","Collate":"binary","Elems":null,"ElemsIsBinaryLit":null,"Array":false},"state":5,"comment":"","hidden":false,"change_state_info":null,"version":2},{"id":2,"name":{"O":"name","L":"name"},"offset":1,"origin_default":null,"origin_default_bit":null,"default":null,"default_bit":null,"default_is_expr":false,"generated_expr_string":"","generated_stored":false,"dependences":null,"type":{"Tp":15,"Flag":4,"Flen":32,"Decimal":0,"Charset":"utf8mb4","Collate":"utf8mb4_bin","Elems":null,"ElemsIsBinaryLit":null,"Array":false},"state":5,"comment":"","hidden":false,"change_state_info":null,"version":2},{"id":3,"name":{"O":"age","L":"age"},"offset":2,"origin_default":null,"origin_default_bit":null,"default":null,"default_bit":null,"default_is_expr":false,"generated_expr_string":"","generated_stored":false,"dependences":null,"type":{"Tp":3,"Flag":8,"Flen":11,"Decimal":0,"Charset":"binary","Collate":"binary","Elems":null,"ElemsIsBinaryLit":null,"Array":false},"state":5,"comment":"","hidden":false,"change_state_info":null,"version":2}],"index_info":[{"id":1,"idx_name":{"O":"uk_name","L":"uk_name"},"tbl_name":{"O":"","L":""},"idx_cols":[{"name":{"O":"name","L":"name"},"offset":1,"length":-1}],"state":5,"backfill_state":0,"comment":"","index_type":1,"is_unique":true,"is_primary":false,"is_invisible":false,"is_global":false,"mv_index":false,"vector_index":null,"partial_condition_expr_string":""},{"id":2,"idx_name":{"O":"idx_age","L":"idx_age"},"tbl_name":{"O":"","L":""},"idx_cols":[{"name":{"O":"age","L":"age"},"offset":2,"length":-1}],"state":5,"backfill_state":0,"comment":"","index_type":1,"is_unique":false,"is_primary":false,"is_invisible":false,"is_global":false,"mv_index":false,"vector_index":null,"partial_condition_expr_string":""}],"constraint_info":null,"fk_info":null,"state":0,"pk_is_handle":true,"is_common_handle":false,"common_handle_version":0,"comment":"","auto_inc_id":0,"auto_id_cache":0,"auto_rand_id":0,"max_col_id":0,"max_idx_id":0,"max_fk_id":0,"max_cst_id":0,"update_timestamp":0,"ShardRowIDBits":0,"max_shard_row_id_bits":0,"auto_random_bits":0,"auto_random_range_bits":0,"pre_split_regions":0,"partition":null,"compression":"","view":null,"sequence":null,"Lock":null,"version":0,"tiflash_replica":null,"is_columnar":false,"temp_table_type":0,"cache_table_status":0,"policy_ref_info":null,"stats_options":null,"exchange_partition_info":null,"ttl_info":null,"revision":0}},{"changed":true,"expected":true,"key":"74800000000000007c5f728000000000000002","name":"original-case-13","new":"800002000000020307000800646f6e676d656e1e","old":"800002000000020303000400626f621e","op_type":1,"original_call":"IsUKChanged(rawKV13, dmlEvent13.TableInfo)","schema":"test","table":"t12","table_info":{"id":124,"name":{"O":"t12","L":"t12"},"charset":"utf8mb4","collate":"utf8mb4_bin","cols":[{"id":1,"name":{"O":"id","L":"id"},"offset":0,"origin_default":null,"origin_default_bit":null,"default":null,"default_bit":null,"default_is_expr":false,"generated_expr_string":"","generated_stored":false,"dependences":null,"type":{"Tp":3,"Flag":4099,"Flen":11,"Decimal":0,"Charset":"binary","Collate":"binary","Elems":null,"ElemsIsBinaryLit":null,"Array":false},"state":5,"comment":"","hidden":false,"change_state_info":null,"version":2},{"id":2,"name":{"O":"name","L":"name"},"offset":1,"origin_default":null,"origin_default_bit":null,"default":null,"default_bit":null,"default_is_expr":false,"generated_expr_string":"","generated_stored":false,"dependences":null,"type":{"Tp":15,"Flag":4,"Flen":32,"Decimal":0,"Charset":"utf8mb4","Collate":"utf8mb4_bin","Elems":null,"ElemsIsBinaryLit":null,"Array":false},"state":5,"comment":"","hidden":false,"change_state_info":null,"version":2},{"id":3,"name":{"O":"age","L":"age"},"offset":2,"origin_default":null,"origin_default_bit":null,"default":null,"default_bit":null,"default_is_expr":false,"generated_expr_string":"","generated_stored":false,"dependences":null,"type":{"Tp":3,"Flag":8,"Flen":11,"Decimal":0,"Charset":"binary","Collate":"binary","Elems":null,"ElemsIsBinaryLit":null,"Array":false},"state":5,"comment":"","hidden":false,"change_state_info":null,"version":2}],"index_info":[{"id":1,"idx_name":{"O":"uk_name","L":"uk_name"},"tbl_name":{"O":"","L":""},"idx_cols":[{"name":{"O":"name","L":"name"},"offset":1,"length":-1}],"state":5,"backfill_state":0,"comment":"","index_type":1,"is_unique":true,"is_primary":false,"is_invisible":false,"is_global":false,"mv_index":false,"vector_index":null,"partial_condition_expr_string":""},{"id":2,"idx_name":{"O":"idx_age","L":"idx_age"},"tbl_name":{"O":"","L":""},"idx_cols":[{"name":{"O":"age","L":"age"},"offset":2,"length":-1}],"state":5,"backfill_state":0,"comment":"","index_type":1,"is_unique":false,"is_primary":false,"is_invisible":false,"is_global":false,"mv_index":false,"vector_index":null,"partial_condition_expr_string":""}],"constraint_info":null,"fk_info":null,"state":0,"pk_is_handle":true,"is_common_handle":false,"common_handle_version":0,"comment":"","auto_inc_id":0,"auto_id_cache":0,"auto_rand_id":0,"max_col_id":0,"max_idx_id":0,"max_fk_id":0,"max_cst_id":0,"update_timestamp":0,"ShardRowIDBits":0,"max_shard_row_id_bits":0,"auto_random_bits":0,"auto_random_range_bits":0,"pre_split_regions":0,"partition":null,"compression":"","view":null,"sequence":null,"Lock":null,"version":0,"tiflash_replica":null,"is_columnar":false,"temp_table_type":0,"cache_table_status":0,"policy_ref_info":null,"stats_options":null,"exchange_partition_info":null,"ttl_info":null,"revision":0}},{"changed":true,"expected":true,"key":"74800000000000007e5f728000000000000001","name":"original-case-14","new":"800002000000020305000600616c6963651e","old":"800002000000020305000600616c69636514","op_type":1,"original_call":"IsUKChanged(rawKV14, dmlEvent14.TableInfo)","schema":"test","table":"t14","table_info":{"id":126,"name":{"O":"t14","L":"t14"},"charset":"utf8mb4","collate":"utf8mb4_bin","cols":[{"id":1,"name":{"O":"id","L":"id"},"offset":0,"origin_default":null,"origin_default_bit":null,"default":null,"default_bit":null,"default_is_expr":false,"generated_expr_string":"","generated_stored":false,"dependences":null,"type":{"Tp":3,"Flag":4099,"Flen":11,"Decimal":0,"Charset":"binary","Collate":"binary","Elems":null,"ElemsIsBinaryLit":null,"Array":false},"state":5,"comment":"","hidden":false,"change_state_info":null,"version":2},{"id":2,"name":{"O":"name","L":"name"},"offset":1,"origin_default":null,"origin_default_bit":null,"default":null,"default_bit":null,"default_is_expr":false,"generated_expr_string":"","generated_stored":false,"dependences":null,"type":{"Tp":15,"Flag":0,"Flen":32,"Decimal":0,"Charset":"utf8mb4","Collate":"utf8mb4_bin","Elems":null,"ElemsIsBinaryLit":null,"Array":false},"state":5,"comment":"","hidden":false,"change_state_info":null,"version":2},{"id":3,"name":{"O":"age","L":"age"},"offset":2,"origin_default":null,"origin_default_bit":null,"default":null,"default_bit":null,"default_is_expr":false,"generated_expr_string":"","generated_stored":false,"dependences":null,"type":{"Tp":3,"Flag":4,"Flen":11,"Decimal":0,"Charset":"binary","Collate":"binary","Elems":null,"ElemsIsBinaryLit":null,"Array":false},"state":5,"comment":"","hidden":false,"change_state_info":null,"version":2}],"index_info":[{"id":1,"idx_name":{"O":"age","L":"age"},"tbl_name":{"O":"","L":""},"idx_cols":[{"name":{"O":"age","L":"age"},"offset":2,"length":-1}],"state":5,"backfill_state":0,"comment":"","index_type":1,"is_unique":true,"is_primary":false,"is_invisible":false,"is_global":false,"mv_index":false,"vector_index":null,"partial_condition_expr_string":""}],"constraint_info":null,"fk_info":null,"state":0,"pk_is_handle":true,"is_common_handle":false,"common_handle_version":0,"comment":"","auto_inc_id":0,"auto_id_cache":0,"auto_rand_id":0,"max_col_id":0,"max_idx_id":0,"max_fk_id":0,"max_cst_id":0,"update_timestamp":0,"ShardRowIDBits":0,"max_shard_row_id_bits":0,"auto_random_bits":0,"auto_random_range_bits":0,"pre_split_regions":0,"partition":null,"compression":"","view":null,"sequence":null,"Lock":null,"version":0,"tiflash_replica":null,"is_columnar":false,"temp_table_type":0,"cache_table_status":0,"policy_ref_info":null,"stats_options":null,"exchange_partition_info":null,"ttl_info":null,"revision":0}}]"####).unwrap();
        assert_eq!(cases.len(), 14);
        let expected = [
            true, false, true, false, true, true, false, false, true, false, true, false, true,
            true,
        ];
        let mut tables = crate::compat::collections::BTreeSet::new();
        for (index, case) in cases.iter().enumerate() {
            assert_eq!(case["name"], format!("original-case-{:02}", index + 1));
            assert_eq!(case["expected"].as_bool(), Some(expected[index]));
            assert_eq!(case["changed"].as_bool(), Some(expected[index]));
            assert_eq!(case["op_type"].as_u64(), Some(1));
            let schema = case["schema"].as_str().unwrap();
            let name = case["table"].as_str().unwrap();
            assert_eq!(schema, "test");
            tables.insert(name);
            let table = Table::from_value(&case["table_info"], schema, name).unwrap();
            let row = row(case);
            assert!(!row.key.is_empty() && !row.old_value.is_empty() && !row.value.is_empty());
            assert_eq!(
                table.unique_changed(&row).unwrap(),
                expected[index],
                "{}: {}",
                case["name"],
                case["original_call"]
            );
        }
        assert_eq!(tables.len(), 8);
    }

    #[test]
    fn update_rejects_truncated_integer_and_common_record_keys() {
        for name in [
            "int_change_vtrue_vtrue",
            "physical_handle_true_vfalse_vfalse",
        ] {
            let case = cases().into_iter().find(|c| c["name"] == name).unwrap();
            let table = Table::from_value(&case["table_info"], "test", "items").unwrap();
            let mut update = row(&case);
            assert!(table.unique_changed(&update).is_ok());
            for len in (0..update.key.len()).rev() {
                update.key.truncate(len);
                assert!(
                    table.unique_changed(&update).is_err(),
                    "{name} length {len}"
                );
            }
        }
    }

    #[test]
    fn earlier_unique_change_does_not_hide_invalid_set_in_an_ordinary_column() {
        let (mut table, mut update) = changed_integer();
        let case = cases()
            .into_iter()
            .find(|c| c["name"] == "ordinary_set_invalid_vtrue_vtrue")
            .unwrap();
        let mut set = Table::from_value(&case["table_info"], "test", "items")
            .unwrap()
            .columns
            .remove(1);
        set.id = 3;
        set.name = "options".into();
        table.columns.push(set);

        // The first column in the row changes the unique key, the next is a SET.
        update.old_value = vec![128, 0, 2, 0, 0, 0, 2, 3, 1, 0, 2, 0, 1, 32];
        update.value = vec![128, 0, 2, 0, 0, 0, 2, 3, 1, 0, 2, 0, 2, 1];
        assert!(table.unique_changed(&update).is_err());
        *update.old_value.last_mut().unwrap() = 1;
        assert!(table.unique_changed(&update).unwrap());
    }
}

#[cfg(test)]
mod mounter_default_tests {
    use super::*;

    fn bytes(text: &str) -> Vec<u8> {
        assert_eq!(text.len() % 2, 0);
        (0..text.len())
            .step_by(2)
            .map(|index| u8::from_str_radix(&text[index..index + 2], 16).unwrap())
            .collect()
    }

    #[test]
    fn mounter_default_and_zero_values_match_original_typed_parameters() {
        let cases: Vec<Value> = serde_json::from_str(include_str!(
            "../../../tests/fixtures/original-mounter-defaults.json"
        ))
        .unwrap();
        assert!(!cases.is_empty());
        for case in cases {
            assert_eq!(case["expected"], case["actual"]);
            let metadata = &case["column"];
            // Original helper tests intentionally use bare ColumnInfo values;
            // exercise the same scalar helper without introducing table validation.
            let column = Column {
                id: metadata["id"].as_u64().unwrap(),
                name: metadata["name"]["O"].as_str().unwrap().into(),
                tp: metadata["type"]["Tp"].as_u64().unwrap(),
                flag: metadata["type"]["Flag"].as_u64().unwrap(),
                generation: Generation::from_meta(metadata),
                meta: metadata.clone(),
            };
            let literal = column.original_default().unwrap_or_else(|error| {
                panic!("{}: {error:#}", case["name"]);
            });
            let actual =
                crate::sql_transport::observe_original_mounter_parameter(&column, &literal)
                    .unwrap_or_else(|error| panic!("{}: {error:#}", case["name"]));
            let expected = &case["expected"];
            assert_eq!(actual["kind"], expected["kind"], "{}", case["name"]);
            match expected["kind"].as_str().unwrap() {
                "float32" => assert_eq!(
                    actual["value"].as_f64().unwrap() as f32,
                    expected["value"].as_f64().unwrap() as f32,
                    "{}",
                    case["name"]
                ),
                "float64" => assert_eq!(
                    actual["value"].as_f64(),
                    expected["value"].as_f64(),
                    "{}",
                    case["name"]
                ),
                _ => assert_eq!(&actual, expected, "{}", case["name"]),
            }
        }
    }

    #[test]
    fn mounter_timezone_default_decodes_original_kv_and_insert_event() {
        let case: Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/original-mounter-timezone.json"
        ))
        .unwrap();
        let table = Table::from_value(
            &case["table_info"],
            case["schema"].as_str().unwrap(),
            case["table"].as_str().unwrap(),
        )
        .unwrap();
        let row = crate::cdcpb::event::Row {
            op_type: case["op_type"].as_i64().unwrap() as i32,
            key: bytes(case["key"].as_str().unwrap()),
            value: bytes(case["value"].as_str().unwrap()),
            ..Default::default()
        };
        let values = table
            .decode(&row.value, table.handle(&row.key).unwrap())
            .unwrap();
        assert_eq!(values.len(), 2);
        let id =
            crate::sql_transport::observe_original_mounter_parameter(&table.columns[0], &values[0])
                .unwrap();
        let timestamp =
            crate::sql_transport::observe_original_mounter_parameter(&table.columns[1], &values[1])
                .unwrap();
        assert_eq!(id["kind"], "int64");
        assert_eq!(id["value"], case["expected_id"]);
        assert_eq!(timestamp["kind"], "string");
        assert_eq!(timestamp["value"], case["expected_time"]);
        assert_eq!(case["id"], case["expected_id"]);
        assert_eq!(case["time"], case["expected_time"]);
        let message = crate::canal::event(&table, &row, &crate::canal::Config::default(), 1 << 20)
            .unwrap()
            .expect("original insert must produce a native event");
        let event: Value = serde_json::from_slice(&message.value).unwrap();
        let reference_row_type = match event["type"].as_str().unwrap() {
            "DELETE" => 0,
            "INSERT" => 1,
            "UPDATE" => 2,
            kind => panic!("unknown native row kind: {kind}"),
        };
        assert_eq!(reference_row_type, case["expected_row_type"]);
        assert_eq!(case["row_type"], case["expected_row_type"]);
    }
}

#[cfg(test)]
mod mounter_row_tests {
    use super::*;

    fn bytes(text: &str) -> Vec<u8> {
        assert_eq!(text.len() % 2, 0);
        (0..text.len())
            .step_by(2)
            .map(|index| u8::from_str_radix(&text[index..index + 2], 16).unwrap())
            .collect()
    }

    fn original_row(root: &str, expected_assertions: usize) {
        let fixture: Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/original-mounter-rows.json"
        ))
        .unwrap();
        let case = &fixture[root];
        assert_eq!(case["root"], root);
        let assertions = case["assertions"].as_array().unwrap();
        assert_eq!(assertions.len(), expected_assertions);
        // Binary's original table has no key; force mode permits decoding that
        // same physical row without inventing a primary or unique column.
        let table = Table::from_value_mode(
            &case["table_info"],
            case["schema"].as_str().unwrap(),
            case["table"].as_str().unwrap(),
            true,
        )
        .unwrap();
        let row = crate::cdcpb::event::Row {
            op_type: case["op_type"].as_i64().unwrap() as i32,
            key: bytes(case["key"].as_str().unwrap()),
            value: bytes(case["value"].as_str().unwrap()),
            ..Default::default()
        };
        let literals = table
            .decode(&row.value, table.handle(&row.key).unwrap())
            .unwrap();
        let values = table.wire_values(&row.key, &row.value).unwrap();
        assert_eq!(values.len(), table.columns.len());
        assert_eq!(literals.len(), table.columns.len());
        let message = crate::canal::event(&table, &row, &crate::canal::Config::default(), 1 << 20)
            .unwrap()
            .expect("original row must produce a native event");
        let event: Value = serde_json::from_slice(&message.value).unwrap();
        for assertion in assertions {
            assert_eq!(assertion["actual"], assertion["expected"]);
            let index = assertion["column_index"].as_i64().unwrap();
            let expected = &assertion["expected"];
            if index == -1 {
                assert_eq!(assertion["reader"], "RowType");
                let kind = match event["type"].as_str().unwrap() {
                    "DELETE" => 0,
                    "INSERT" => 1,
                    "UPDATE" => 2,
                    kind => panic!("unknown native row type: {kind}"),
                };
                assert_eq!(kind, expected["value"], "{root}: {assertion}");
                continue;
            }
            let index = usize::try_from(index).unwrap();
            let column = &table.columns[index];
            let bound =
                crate::sql_transport::observe_original_mounter_parameter(column, &literals[index])
                    .unwrap_or_else(|error| panic!("{root}: {assertion}: {error:#}"));
            match expected["kind"].as_str().unwrap() {
                "nil" | "int64" | "uint64" | "[]uint8" => {
                    assert_eq!(&bound, expected, "{root}: {assertion}");
                }
                "float32" => {
                    assert_eq!(bound["kind"], "float32");
                    assert_eq!(
                        bound["value"].as_f64().unwrap() as f32,
                        expected["value"].as_f64().unwrap() as f32,
                        "{root}: {assertion}"
                    );
                }
                "float64" => {
                    assert_eq!(bound["kind"], "float64");
                    assert_eq!(
                        bound["value"].as_f64(),
                        expected["value"].as_f64(),
                        "{root}: {assertion}"
                    );
                }
                "int" => {
                    // The original BIT assertion explicitly converts the uint64
                    // datum to a signed integer on the pinned amd64 reference platform.
                    assert_eq!(column.tp, 16);
                    assert_eq!(assertion["reader"], "GetDatum");
                    assert_eq!(values[index].as_u64(), expected["value"].as_u64());
                }
                "string" => {
                    // Use the native chunk-compatible field formatter for TiCDC's
                    // GetEnum/GetSet/GetJSON and temporal/string getters. Binding
                    // the original numeric enum/set representation remains above.
                    let mut field = table.clone();
                    field.columns = vec![column.clone()];
                    let text = field.log_row(&[values[index].clone()]).unwrap();
                    assert_eq!(
                        Value::String(text),
                        expected["value"],
                        "{root}: {assertion}"
                    );
                }
                kind => panic!("unsupported original scalar kind: {kind}"),
            }
        }
    }

    #[test]
    fn mounter_all_types_decodes_every_original_column_assertion() {
        original_row("TestAllTypes", 46);
    }

    #[test]
    fn mounter_null_column_preserves_every_original_null_assertion() {
        original_row("TestNullColumn", 8);
    }

    #[test]
    fn mounter_binary_preserves_original_bytes_without_a_primary_key() {
        original_row("TestBinary", 2);
    }

    #[test]
    fn wire_bytes_reject_malformed_hex_without_slicing_utf8() {
        let column = Column {
            id: 1,
            name: "payload".into(),
            tp: 253,
            flag: 128,
            generation: Generation::Regular,
            meta: Value::Null,
        };
        assert_eq!(column.wire_literal("X'00Ff'").unwrap(), r"\x00\xff");
        for literal in ["X'0界'", "X'+1'", "X'0'", "X'gg'"] {
            assert!(column.wire_literal(literal).is_err(), "{literal}");
        }
    }
}

#[cfg(test)]
mod pinned_mq_partition_metadata_tests {
    use super::*;

    fn original_keyless_job_schema() -> (Value, String, String) {
        let fixture: Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/mq-partition-original-native.json"
        ))
        .unwrap();
        let record = fixture["records"]
            .as_array()
            .unwrap()
            .iter()
            .find(|record| {
                record["root"] == "TestColumnsDispatcher"
                    && record["kind"] == "assertion"
                    && record["data"]["helper"] == "NotNil"
            })
            .unwrap();
        let job = &record["data"]["arguments"]["items"][0]["value"];
        (
            job["binlog"]["TableInfo"].clone(),
            job["schema_name"].as_str().unwrap().into(),
            job["table_name"].as_str().unwrap().into(),
        )
    }

    #[test]
    fn original_keyless_partition_metadata_keeps_replication_policy_unchanged() {
        let (schema, db, name) = original_keyless_job_schema();
        assert!(schema.get("force_replicate").is_none());
        let error = Table::from_value(&schema, &db, &name).err().unwrap();
        assert!(error
            .to_string()
            .contains("requires a PRIMARY KEY or a UNIQUE key with all columns NOT NULL"));
        let table = Table::from_metadata(&schema, &db, &name).unwrap();
        assert!(table.present() && table.keyless());
        assert!(!table.force_replicate);
        assert_eq!(table.id, schema["id"].as_i64().unwrap());
        assert_eq!((&table.db, &table.name), (&db, &name));
        let expected: Vec<_> = schema["cols"]
            .as_array()
            .unwrap()
            .iter()
            .map(|column| column["name"]["O"].as_str().unwrap())
            .collect();
        let actual: Vec<_> = table
            .columns
            .iter()
            .map(|column| column.name.as_str())
            .collect();
        assert_eq!(actual, expected);
        let normalized: Value = serde_json::from_str(&table.fingerprint).unwrap();
        assert!(normalized.get("force_replicate").is_none());
    }

    #[test]
    fn metadata_entrypoint_still_rejects_nonpublic_columns_before_key_eligibility() {
        let (mut schema, db, name) = original_keyless_job_schema();
        schema["cols"][0]["state"] = serde_json::json!(0);
        let strict = Table::from_value(&schema, &db, &name).err().unwrap();
        let metadata = Table::from_metadata(&schema, &db, &name).err().unwrap();
        assert_eq!(strict.to_string(), "requires public columns");
        assert_eq!(metadata.to_string(), strict.to_string());
    }
}

#[cfg(test)]
pub(crate) mod bench;
