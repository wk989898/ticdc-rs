use super::*;
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct TableSchema {
    schema: String,
    table: String,
    #[serde(rename = "tableID")]
    table_id: i64,
    version: u64,
    columns: Vec<ColumnSchema>,
    indexes: Vec<IndexSchema>,
    #[serde(skip)]
    raw_columns: Vec<Value>,
}
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct ColumnSchema {
    name: String,
    data_type: DataType,
    nullable: bool,
    default: Value,
}
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct DataType {
    mysql_type: String,
    charset: String,
    collate: String,
    #[serde(skip_serializing_if = "zero")]
    length: i64,
    #[serde(skip_serializing_if = "zero")]
    decimal: i64,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    elements: Vec<String>,
    #[serde(skip_serializing_if = "false_value")]
    unsigned: bool,
    #[serde(skip_serializing_if = "false_value")]
    zerofill: bool,
}
fn zero(n: &i64) -> bool {
    *n == 0
}
// TiDB keeps the original BIT bytes separately because the generic JSON
// default string can replace invalid UTF-8 during metadata serialization.
fn bit_default(column: &Value) -> Result<Option<Vec<u8>>> {
    if let Some(value) = column["default_bit"].as_str() {
        return Ok(Some(STANDARD.decode(value)?));
    }
    Ok(column["default"].as_str().map(|s| s.as_bytes().to_vec()))
}
#[derive(Serialize)]
struct IndexSchema {
    name: String,
    unique: bool,
    primary: bool,
    nullable: bool,
    columns: Vec<String>,
}
impl TableSchema {
    pub fn new(table: &Table) -> Result<Self> {
        let raw: Value = serde_json::from_str(&table.fingerprint)?;
        let cols = raw["cols"]
            .as_array()
            .context("Simple schema has no columns")?;
        let mut columns = Vec::new();
        for col in cols {
            let field = &col["type"];
            let flag = field["Flag"].as_u64().unwrap_or(0);
            let tp = field["Tp"].as_u64().context("Simple schema type")?;
            let charset = field["Charset"].as_str().unwrap_or("");
            let mysql_type = match tp {
                0 if raw["view"].is_object() => "unspecified",
                1 => "tinyint",
                2 => "smallint",
                3 => "int",
                4 => "float",
                5 => "double",
                7 => "timestamp",
                8 => "bigint",
                9 => "mediumint",
                10 => "date",
                11 => "time",
                12 => "datetime",
                13 => "year",
                15 | 253 => {
                    if charset == "binary" {
                        "varbinary"
                    } else {
                        "varchar"
                    }
                }
                16 => "bit",
                225 => "vector",
                245 => "json",
                246 => "decimal",
                247 => "enum",
                248 => "set",
                249 => {
                    if charset == "binary" {
                        "tinyblob"
                    } else {
                        "tinytext"
                    }
                }
                250 => {
                    if charset == "binary" {
                        "mediumblob"
                    } else {
                        "mediumtext"
                    }
                }
                251 => {
                    if charset == "binary" {
                        "longblob"
                    } else {
                        "longtext"
                    }
                }
                252 => {
                    if charset == "binary" {
                        "blob"
                    } else {
                        "text"
                    }
                }
                254 => {
                    if charset == "binary" {
                        "binary"
                    } else {
                        "char"
                    }
                }
                _ => anyhow::bail!("unsupported Simple schema type {tp}"),
            }
            .to_owned();
            let mut default = col["default"].clone();
            if tp == 16 {
                if let Some(bytes) = bit_default(col)? {
                    let significant = bytes.iter().skip_while(|b| **b == 0).count();
                    anyhow::ensure!(significant <= 8, "BIT default overflows uint64");
                    let mut n = 0u64;
                    for b in bytes {
                        n = n.wrapping_shl(8) | u64::from(b)
                    }
                    default = json!(n);
                }
            }
            columns.push(ColumnSchema {
                name: col["name"]["O"]
                    .as_str()
                    .context("Simple schema column name")?
                    .into(),
                data_type: DataType {
                    mysql_type,
                    charset: charset.into(),
                    collate: field["Collate"].as_str().unwrap_or("").into(),
                    length: field["Flen"].as_i64().unwrap_or(0),
                    decimal: if matches!(tp, 4 | 5) {
                        0
                    } else {
                        field["Decimal"].as_i64().unwrap_or(0)
                    },
                    elements: field["Elems"]
                        .as_array()
                        .into_iter()
                        .flatten()
                        .filter_map(Value::as_str)
                        .map(str::to_owned)
                        .collect(),
                    unsigned: flag & 32 != 0,
                    zerofill: flag & 64 != 0,
                },
                nullable: flag & 1 == 0,
                default,
            });
        }
        let mut indexes = Vec::new();
        for index in raw["index_info"].as_array().into_iter().flatten() {
            let mut names = Vec::new();
            let mut nullable = false;
            for key in index["idx_cols"]
                .as_array()
                .context("Simple index columns")?
            {
                let name = key["name"]["O"]
                    .as_str()
                    .context("Simple index column name")?;
                let col = cols
                    .iter()
                    .find(|c| {
                        c["name"]["O"]
                            .as_str()
                            .is_some_and(|n| n.eq_ignore_ascii_case(name))
                    })
                    .context("Simple index column missing")?;
                nullable |= col["type"]["Flag"].as_u64().unwrap_or(0) & 1 == 0;
                names.push(name.into());
            }
            indexes.push(IndexSchema {
                name: index["idx_name"]["O"]
                    .as_str()
                    .context("Simple index name")?
                    .into(),
                unique: index["is_unique"] == true,
                primary: index["is_primary"] == true,
                nullable,
                columns: names,
            });
        }
        if !indexes.iter().any(|i| i.primary) {
            let keys = crate::codec::schema_primary_keys(&raw)
                .into_iter()
                .filter_map(|name| name.as_str().map(str::to_owned))
                .collect::<Vec<_>>();
            if !keys.is_empty() {
                indexes.push(IndexSchema {
                    name: "primary".into(),
                    unique: true,
                    primary: true,
                    nullable: false,
                    columns: keys,
                });
            }
        }
        Ok(Self {
            schema: table.target_db().into(),
            table: table.target_name().into(),
            table_id: table.id,
            version: super::version(table)?,
            columns,
            indexes,
            raw_columns: cols.clone(),
        })
    }

    pub(super) fn write_avro(&self, out: &mut super::avro::Writer) -> Result<()> {
        out.string(&self.schema);
        out.string(&self.table);
        out.long(self.table_id);
        out.long(self.version as i64);
        if !self.columns.is_empty() {
            out.long(self.columns.len() as i64);
            for (column, raw) in self.columns.iter().zip(&self.raw_columns) {
                let tp = raw["type"]["Tp"]
                    .as_u64()
                    .context("Avro schema column type")?;
                let datatype = &column.data_type;
                out.string(&column.name);
                out.string(&datatype.mysql_type);
                out.string(&datatype.charset);
                out.string(&datatype.collate);
                out.long(datatype.length);
                out.option(matches!(tp, 7 | 246).then_some(datatype.decimal), |w, n| {
                    w.long(n)
                });
                out.option(
                    matches!(tp, 247 | 248).then_some(&datatype.elements),
                    |w, values| {
                        w.array(values, |w, v| w.string(v));
                    },
                );
                let numeric = matches!(tp, 1..=5 | 8 | 9 | 13 | 16 | 246);
                out.option(numeric.then_some(datatype.unsigned), |w, v| w.boolean(v));
                out.option(numeric.then_some(datatype.zerofill), |w, v| w.boolean(v));
                out.boolean(column.nullable);
                let bit = if tp == 16 { bit_default(raw)? } else { None };
                out.long(i64::from(bit.is_some() || !raw["default"].is_null()));
                if let Some(bytes) = bit {
                    out.bytes(&bytes);
                } else if !raw["default"].is_null() {
                    out.string(
                        raw["default"]
                            .as_str()
                            .context("Avro column default must be text")?,
                    );
                }
            }
        }
        out.long(0);
        out.array(&self.indexes, |w, index| {
            w.string(&index.name);
            w.boolean(index.unique);
            w.boolean(index.primary);
            w.boolean(index.nullable);
            w.array(&index.columns, |w, name| w.string(name));
        });
        Ok(())
    }
}
