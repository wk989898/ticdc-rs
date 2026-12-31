//! TiCDC v8.5.8 schema_*.json. The checksum deliberately excludes DDL fields
//! and uses the upstream checksum payload's Version=0, sorted columns and indentation.
use crate::codec::Table;
use anyhow::{ensure, Result};
use serde::Serialize;
use serde_json::Value;

#[derive(Clone, Serialize)]
#[serde(rename_all = "PascalCase")]
pub struct Column {
    #[serde(rename = "ColumnId", skip_serializing_if = "Option::is_none")]
    id: Option<String>,
    #[serde(rename = "ColumnName")]
    name: String,
    #[serde(rename = "ColumnType")]
    tp: String,
    #[serde(rename = "ColumnDefault", skip_serializing_if = "Value::is_null")]
    default: Value,
    #[serde(rename = "ColumnPrecision", skip_serializing_if = "Option::is_none")]
    precision: Option<String>,
    #[serde(rename = "ColumnScale", skip_serializing_if = "Option::is_none")]
    scale: Option<String>,
    #[serde(rename = "ColumnNullable", skip_serializing_if = "Option::is_none")]
    nullable: Option<String>,
    #[serde(rename = "ColumnIsPk", skip_serializing_if = "Option::is_none")]
    pk: Option<String>,
    #[serde(rename = "ColumnElems", skip_serializing_if = "Vec::is_empty")]
    elems: Vec<String>,
}
#[derive(Serialize)]
#[serde(rename_all = "PascalCase")]
pub struct Schema {
    pub table: String,
    pub schema: String,
    pub version: u64,
    pub table_version: u64,
    pub query: String,
    pub r#type: u8,
    #[serde(rename = "TableColumns")]
    pub columns: Vec<Column>,
    #[serde(rename = "TableColumnsTotal")]
    pub total: usize,
}
#[derive(Serialize)]
#[serde(rename_all = "PascalCase")]
struct Checksum<'a> {
    table: &'a str,
    schema: &'a str,
    version: u64,
    #[serde(rename = "TableColumns")]
    columns: Vec<&'a Column>,
    #[serde(rename = "TableColumnsTotal")]
    total: usize,
}
pub fn component(name: &str) -> Result<()> {
    ensure!(
        !name.is_empty() && !matches!(name, "." | "..") && !name.contains(['/', '\0']),
        "storage schema/table name cannot be a path component: {name}"
    );
    Ok(())
}
pub fn pretty(value: &impl Serialize) -> Result<Vec<u8>> {
    let mut buffer = Vec::new();
    let mut serializer = serde_json::Serializer::with_formatter(
        &mut buffer,
        serde_json::ser::PrettyFormatter::with_indent(b"    "),
    );
    value.serialize(&mut serializer)?;
    // encoding/json's default HTML and JavaScript escaping is part of CRC input.
    Ok(String::from_utf8(buffer)?
        .replace('&', "\\u0026")
        .replace('<', "\\u003c")
        .replace('>', "\\u003e")
        .replace('\u{2028}', "\\u2028")
        .replace('\u{2029}', "\\u2029")
        .into_bytes())
}
pub fn crc(bytes: &[u8]) -> u32 {
    let mut crc = !0u32;
    for byte in bytes {
        crc ^= u32::from(*byte);
        for _ in 0..8 {
            crc = (crc >> 1) ^ if crc & 1 == 1 { 0xedb88320 } else { 0 };
        }
    }
    !crc
}
impl Schema {
    pub fn new(
        table: Option<&Table>,
        db: &str,
        name: &str,
        ts: u64,
        kind: u64,
        query: &str,
        ids: bool,
    ) -> Result<Self> {
        component(db)?;
        if !name.is_empty() {
            component(name)?;
        }
        let mut columns = Vec::new();
        if let Some(table) = table.filter(|t| t.id != 0) {
            for col in &table.columns {
                let raw = col.metadata();
                let field = &raw["type"];
                let length = field["Flen"]
                    .as_i64()
                    .filter(|n| *n >= 0)
                    .unwrap_or(match col.tp {
                        1 => 4,
                        2 => 6,
                        3 => 11,
                        8 => 20,
                        9 => 9,
                        13 => 4,
                        4 => 12,
                        5 => 22,
                        16 => 1,
                        246 => 10,
                        _ => 0,
                    });
                let scale = field["Decimal"].as_i64().filter(|n| *n >= 0).unwrap_or(0);
                let precision = matches!(
                    col.tp,
                    1 | 2 | 3 | 4 | 5 | 8 | 9 | 13 | 15 | 16 | 246 | 249..=254
                )
                .then(|| length.to_string());
                let scale = if col.tp == 246 || (matches!(col.tp, 4 | 5 | 7 | 11 | 12) && scale > 0)
                {
                    Some(scale.to_string())
                } else {
                    None
                };
                let elems = field["Elems"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .filter_map(Value::as_str)
                    .map(str::to_owned)
                    .collect();
                let mut default = raw["default"].clone();
                // TiCDC decodes ColumnDefault's JSON numbers through float64.
                if let Some(n) = default.as_f64().filter(|_| default.is_f64()) {
                    if n.fract() == 0.0 && n >= i64::MIN as f64 && n < i64::MAX as f64 {
                        default = Value::from(n as i64);
                    }
                }
                columns.push(Column {
                    id: ids.then(|| col.id.to_string()),
                    name: col.name.clone(),
                    tp: format!(
                        "{}{}",
                        col.kind().to_uppercase(),
                        if col.flag & 32 != 0 { " UNSIGNED" } else { "" }
                    ),
                    default,
                    precision,
                    scale,
                    nullable: (col.flag & 1 != 0).then(|| "false".into()),
                    pk: (col.flag & 2 != 0).then(|| "true".into()),
                    elems,
                });
            }
        }
        Ok(Self {
            table: name.into(),
            schema: db.into(),
            version: 1,
            table_version: ts,
            query: query.into(),
            r#type: u8::try_from(kind)?,
            total: columns.len(),
            columns,
        })
    }
    pub fn path(&self) -> Result<String> {
        self.path_at(None)
    }
    pub fn path_at(&self, physical: Option<i64>) -> Result<String> {
        let mut columns: Vec<_> = self.columns.iter().collect();
        columns.sort_by(|a, b| a.name.cmp(&b.name));
        let bytes = pretty(&Checksum {
            table: &self.table,
            schema: &self.schema,
            version: 0,
            columns,
            total: self.total,
        })?;
        let dir = if let Some(id) = physical {
            id.to_string()
        } else if self.table.is_empty() {
            self.schema.clone()
        } else {
            format!("{}/{}", self.schema, self.table)
        };
        Ok(format!(
            "{dir}/meta/schema_{}_{:010}.json",
            self.table_version,
            crc(&bytes)
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn visible_metadata_keeps_its_type_after_internal_expression_columns() {
        let raw: Value = serde_json::from_str(include_str!(
            "../../../../tests/fixtures/expression-index-table.json"
        ))
        .unwrap();
        let table = Table::from_value(&raw, "expr_probe", "t").unwrap();
        let schema = Schema::new(Some(&table), "expr_probe", "t", 1, 3, "", true).unwrap();
        assert_eq!(schema.total, 5);
        assert_eq!(schema.columns[3].name, "e");
        assert_eq!(schema.columns[3].tp, "ENUM");
        assert_eq!(schema.columns[3].elems, ["a", "b"]);
        assert_eq!(schema.columns[4].name, "tail");
        assert_eq!(schema.columns[4].precision.as_deref(), Some("30"));
    }
    #[test]
    fn checksum_preserves_field_order_and_html_and_script_escaping() {
        let column = |name: &str, tp: &str| Column {
            id: None,
            name: name.into(),
            tp: tp.into(),
            default: Value::Null,
            precision: None,
            scale: None,
            nullable: None,
            pk: None,
            elems: Vec::new(),
        };
        let mut decimal = column("a", "DECIMAL");
        decimal.default = Value::from("<>&");
        decimal.precision = Some("65".into());
        decimal.scale = Some("30".into());
        let mut schema = Schema {
            table: "x".into(),
            schema: "d<&\u{2028}".into(),
            version: 1,
            table_version: 7,
            query: "CREATE TABLE x".into(),
            r#type: 3,
            columns: vec![column("b", "BLOB"), decimal],
            total: 2,
        };
        // Measured with v8.5.8 cloudstorage.SchemaFile.Checksum, not a Rust oracle.
        let expected = "d<&\u{2028}/x/meta/schema_7_3300379178.json";
        assert_eq!(schema.path().unwrap(), expected);
        schema.columns.reverse();
        schema.query = "ALTER TABLE x".into();
        schema.r#type = 5;
        schema.version = 999;
        assert_eq!(schema.path().unwrap(), expected);
    }
}
