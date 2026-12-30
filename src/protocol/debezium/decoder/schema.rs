use super::wire::{self, Document};
use crate::compat::mysql::{self, identifier};
use anyhow::{Context, Result};
use serde_json::{json, Value};
#[cfg(test)]
use std::sync::OnceLock;

pub(super) struct Field {
    pub name: String,
    pub tp: u8,
    pub flags: u64,
    pub fraction: i64,
    pub native: Value,
}
pub(super) struct Schema {
    pub native: Value,
    pub fields: Vec<Field>,
    #[cfg(test)]
    pub schema: String,
    #[cfg(test)]
    pub table: String,
    #[cfg(test)]
    sql: OnceLock<[String; 3]>,
}
impl Schema {
    pub fn build(id: i64, key: &Document, value: &Document) -> Result<Self> {
        let tape = &value.tape;
        let fields = wire::array(tape, wire::required(tape, value.schema, "fields")?)?;
        let after = *fields.get(1).context("missing Debezium after schema")?;
        let columns = wire::array(tape, wire::required(tape, after, "fields")?)?;
        #[cfg(test)]
        let schema = value.name("db")?.to_owned();
        let table = value.name("table")?.to_owned();
        let defaults = &*mysql::DEFAULTS;
        let mut native = defaults["table"].clone();
        native["id"] = json!(id);
        native["name"] = identifier(&table);
        let mut result = Vec::with_capacity(columns.len());
        let mut native_columns = Vec::with_capacity(columns.len());
        let mut primary = Vec::new();
        for (offset, &column) in columns.iter().enumerate() {
            let name = wire::string(tape, wire::required(tape, column, "field")?)?.to_owned();
            let raw = wire::string(tape, wire::required(tape, column, "tidb_type")?)?;
            let optional = wire::boolean(tape, wire::required(tape, column, "optional")?)?;
            // Preserve the native optional -> NotNullFlag assignment.
            let unsigned = raw.contains(" unsigned");
            let raw = raw.replacen(" unsigned", "", 1);
            let binary = raw.contains("blob") || raw.contains("binary");
            let is_key = wire::member(&key.tape, key.payload, &name).is_some();
            let flags = u64::from(optional)
                | (u64::from(unsigned) * mysql::UNSIGNED)
                | (u64::from(binary) * mysql::BINARY)
                | (u64::from(is_key) * mysql::PRIMARY_KEY);
            let (mut charset, mut collate) = if binary {
                ("binary", "binary")
            } else {
                ("", "")
            };
            if raw.starts_with("char")
                || raw.starts_with("varchar")
                || raw.contains("text")
                || raw.contains("enum")
                || raw.contains("set")
            {
                charset = "utf8mb4";
                collate = "utf8mb4_bin";
            }
            // Debezium preserves case and dimensions, unlike Canal.
            let tp = mysql::type_code(&raw);
            let mut fraction = 0;
            let elements = if matches!(tp, 247 | 248) {
                let parameters = wire::required(tape, column, "parameters")?;
                Some(
                    wire::string(tape, wire::required(tape, parameters, "allowed")?)?
                        .split(',')
                        .map(str::to_owned)
                        .collect::<Vec<_>>(),
                )
            } else {
                None
            };
            if tp == 12
                && wire::string(tape, wire::required(tape, column, "name")?)?
                    == "io.debezium.time.MicroTimestamp"
            {
                fraction = 6;
            }
            let mut col = defaults["column"].clone();
            col["id"] = json!(offset);
            col["name"] = identifier(&name);
            col["state"] = json!(5);
            col["type"] = json!({"Tp":tp,"Flag":flags,"Flen":0,"Decimal":fraction,"Charset":charset,"Collate":collate,"Elems":elements,"ElemsIsBinaryLit":null,"Array":false});
            if is_key {
                primary.push(json!({"name":identifier(&name),"offset":offset,"length":0}));
            }
            native_columns.push(col.clone());
            result.push(Field {
                name,
                tp,
                flags,
                fraction,
                native: col,
            });
        }
        let mut index = defaults["index"].clone();
        index["idx_cols"] = json!(primary);
        native["cols"] = json!(native_columns);
        native["index_info"] = json!([index]);
        Ok(Self {
            native,
            fields: result,
            #[cfg(test)]
            schema,
            #[cfg(test)]
            table,
            #[cfg(test)]
            sql: OnceLock::new(),
        })
    }
    #[cfg(test)]
    pub fn sqls(&self) -> &[String; 3] {
        self.sql.get_or_init(|| {
            let target = format!(
                "{}.{}",
                crate::codec::quote(&self.schema),
                crate::codec::quote(&self.table)
            );
            if self.fields.is_empty() {
                let extra = format!("%!(EXTRA string={target})");
                return [extra.clone(), extra.clone(), extra];
            }
            let names = self
                .fields
                .iter()
                .map(|f| crate::codec::quote(&f.name))
                .collect::<Vec<_>>();
            let columns = names.join(",");
            let placeholders = vec!["?"; names.len()].join(",");
            let assignments = names
                .iter()
                .map(|n| format!("{n} = ?"))
                .collect::<Vec<_>>()
                .join(",");
            [
                format!("INSERT INTO {target} ({columns}) VALUES ({placeholders})"),
                format!("REPLACE INTO {target} ({columns}) VALUES ({placeholders})"),
                format!("UPDATE {target} SET {assignments}"),
            ]
        })
    }
}
