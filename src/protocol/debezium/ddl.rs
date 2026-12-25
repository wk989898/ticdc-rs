use super::*;
use anyhow::Context;
use std::sync::OnceLock;

fn change(kind: u64) -> Option<&'static str> {
    match kind {
        1 | 3 | 21 | 60 => Some("CREATE"),
        2 | 4 | 8 | 11 | 24 => Some("DROP"),
        5 | 6 | 7 | 12 | 13 | 14 | 15 | 17 | 18 | 19 | 20 | 22 | 23 | 26 | 32 | 33 | 41 | 42
        | 47 | 61 | 64 | 71 | 72 => Some("ALTER"),
        _ => None,
    }
}
fn jdbc(tp: u64, binary: bool) -> i32 {
    match tp {
        1 | 2 => 5,
        3 | 9 | 13 => 4,
        4 => 6,
        5 => 8,
        6 => 0,
        7 => 2014,
        8 => -5,
        10 | 14 => 91,
        11 => 92,
        12 => 93,
        16 => -7,
        246 => 3,
        247 | 248 => 1,
        249..=252 => {
            if binary {
                2004
            } else {
                12
            }
        }
        15 | 253 => {
            if binary {
                -3
            } else {
                12
            }
        }
        254 => {
            if binary {
                -2
            } else {
                1
            }
        }
        245 | 255 => 1111,
        _ => 12,
    }
}
fn default_length(tp: u64) -> i64 {
    match tp {
        1 => 4,
        2 => 6,
        3 => 11,
        8 => 20,
        9 => 9,
        4 => 12,
        5 => 22,
        10 | 14 => 10,
        7 | 12 => 19,
        11 => 10,
        13 => 4,
        16 | 254 => 1,
        246 => 10,
        _ => -1,
    }
}
fn column(meta: &Value, pos: usize) -> Result<Value> {
    let ft = &meta["type"];
    let tp = ft["Tp"].as_u64().context("Debezium DDL column type")?;
    let flag = ft["Flag"].as_u64().unwrap_or(0);
    let flen = ft["Flen"].as_i64().unwrap_or(-1);
    let decimal = ft["Decimal"].as_i64().unwrap_or(-1);
    let binary = flag & 128 != 0;
    let charset = ft["Charset"].as_str().unwrap_or("");
    let prefix = columns::mysql_type(tp, charset)?.to_ascii_uppercase();
    let display_length = if flen == -1 { default_length(tp) } else { flen };
    let display_decimal = if decimal == -1 { 0 } else { decimal };
    let suffix = match tp {
        5 if decimal != 0 && decimal != -1 => format!("({display_length},{display_decimal})"),
        246 => format!("({display_length},{display_decimal})"),
        15 | 253 | 254 if !binary && display_length != 1 => format!("({display_length})"),
        13 => format!("({flen})"),
        225 if flen != -1 => format!("({flen})"),
        6 => "(0)".into(),
        _ => String::new(),
    };
    let unsigned = if flag & 64 != 0 {
        " UNSIGNED ZEROFILL"
    } else if flag & 32 != 0 {
        " UNSIGNED"
    } else {
        ""
    };
    let (expression, name) = if matches!(tp, 13 | 16 | 15 | 254 | 246) {
        (prefix.clone(), prefix)
    } else {
        (
            format!("{prefix}{suffix}{unsigned}"),
            format!("{prefix}{unsigned}"),
        )
    };
    let elems = ft["Elems"].as_array();
    let length = match tp {
        7 | 11 | 12 => decimal,
        16 | 15 | 253 | 254 | 225 | 8 | 4 | 5 => {
            if flen != default_length(tp) {
                flen
            } else {
                -1
            }
        }
        1 | 2 | 3 | 9 => {
            let default = default_length(tp) - i64::from(flag & 32 != 0)
                + i64::from(tp == 1 && flag & 64 != 0);
            if flen != default {
                flen
            } else {
                -1
            }
        }
        13 | 246 => flen,
        248 => 2 * elems.map_or(0, Vec::len) as i64 - 1,
        247 => 1,
        _ => -1,
    };
    let scale = if matches!(tp, 4 | 5 | 246) {
        decimal
    } else {
        -1
    };
    let mut default = meta["default"].clone();
    if let Some(text) = default.as_str() {
        default = if text.eq_ignore_ascii_case("CURRENT_TIMESTAMP") {
            json!("1970-01-01 00:00:00")
        } else if text == "<nil>" {
            Value::Null
        } else if !meta["default_bit"].is_null() {
            let mut bits = String::new();
            // Native DDL reads DefaultValue directly; its JSON metadata has
            // already replaced invalid UTF-8, unlike GetDefaultValue's BIT bytes.
            let bytes = text.as_bytes();
            for (i, b) in bytes.iter().enumerate() {
                bits.push_str(&format!(
                    "{b:0width$b}",
                    width = if i == 0 {
                        (flen % 8).max(0) as usize
                    } else {
                        8
                    }
                ));
            }
            json!(bits)
        } else {
            default
        };
    }
    let jdbc = jdbc(tp, binary);
    let generated = flag & 512 != 0 || flag & 1024 != 0 && jdbc == 2014;
    let charset =
        if charset != "binary" && matches!(tp, 7 | 11 | 246 | 254 | 15 | 249..=252 | 247 | 248) {
            json!(charset)
        } else {
            Value::Null
        };
    Ok(
        json!({"name":meta["name"]["O"],"jdbcType":jdbc,"nativeType":null,"comment":meta["comment"].as_str().filter(|s|!s.is_empty()),"defaultValueExpression":default,"enumValues":elems.filter(|v|!v.is_empty()).map(|v|v.iter().map(|v|format!("'{}'",v.as_str().unwrap_or(""))).collect::<Vec<_>>()),"typeName":name,"typeExpression":expression,"charsetName":charset,"length":if length==-1{Value::Null}else{json!(length)},"scale":if scale==-1{Value::Null}else{json!(scale)},"position":pos+1,"optional":flag&1==0,"autoIncremented":generated,"generated":generated}),
    )
}
// Native parseColumns only re-parses temporal precision/defaults and clears
// comments on explicitly mentioned column definitions.
fn parsed_columns(raw: &Value, query: &str) -> Result<Vec<Value>> {
    let mut columns = raw["cols"]
        .as_array()
        .context("Debezium DDL columns")?
        .clone();
    // Views have no column definitions in their DDL. Re-parsing their SELECT
    // cannot refine these columns and needlessly nests the full query parser
    // inside the async delivery stack.
    if raw["view"].is_object() {
        return Ok(columns);
    }
    use sqlparser::{
        ast::{AlterTableOperation, ColumnOption, DataType, Statement},
        dialect::MySqlDialect,
        parser::Parser,
    };
    let Ok(statements) = Parser::parse_sql(&MySqlDialect {}, query) else {
        return Ok(columns);
    };
    let mut definitions = Vec::new();
    for statement in &statements {
        match statement {
            Statement::CreateTable(table) => definitions.extend(table.columns.iter().map(|c| {
                (
                    &c.name,
                    &c.data_type,
                    c.options.iter().map(|o| &o.option).collect::<Vec<_>>(),
                )
            })),
            Statement::AlterTable(table) => {
                for operation in &table.operations {
                    match operation {
                        AlterTableOperation::AddColumn { column_def: c, .. } => definitions.push((
                            &c.name,
                            &c.data_type,
                            c.options.iter().map(|o| &o.option).collect::<Vec<_>>(),
                        )),
                        AlterTableOperation::ModifyColumn {
                            col_name: name,
                            data_type,
                            options,
                            ..
                        }
                        | AlterTableOperation::ChangeColumn {
                            new_name: name,
                            data_type,
                            options,
                            ..
                        } => {
                            definitions.push((name, data_type, options.iter().collect::<Vec<_>>()))
                        }
                        _ => {}
                    }
                }
            }
            _ => {}
        }
    }
    for (name, data_type, options) in definitions {
        let Some(col) = columns.iter_mut().find(|col| {
            col["name"]["O"]
                .as_str()
                .is_some_and(|n| n.eq_ignore_ascii_case(&name.value))
        }) else {
            continue;
        };
        col["comment"] = json!("");
        match data_type {
            DataType::Datetime(p) | DataType::Time(p, _) | DataType::Timestamp(p, _) => {
                col["type"]["Decimal"] = json!(p.map(|p| p as i64).unwrap_or(-1));
            }
            DataType::Custom(name, modifiers) if name.to_string().eq_ignore_ascii_case("YEAR") => {
                col["type"]["Flen"] = json!(modifiers
                    .first()
                    .and_then(|s| s.parse::<i64>().ok())
                    .unwrap_or(-1));
            }
            _ => continue,
        }
        for option in options {
            if let ColumnOption::Default(expr) = option {
                if matches!(expr, sqlparser::ast::Expr::Value(value) if matches!(value.value, sqlparser::ast::Value::Null))
                {
                    col["default"] = Value::Null;
                    continue;
                }
                let text = expr.to_string();
                let text = text
                    .strip_prefix('\'')
                    .and_then(|s| s.strip_suffix('\''))
                    .map(str::to_owned)
                    .unwrap_or_else(|| {
                        if matches!(expr, sqlparser::ast::Expr::Function(function) if ["NOW", "CURRENT_TIMESTAMP", "LOCALTIME", "LOCALTIMESTAMP"].iter().any(|name| function.name.to_string().eq_ignore_ascii_case(name))) {
                            "CURRENT_TIMESTAMP".into()
                        } else {
                            text
                        }
                    });
                col["default"] = json!(text);
            }
        }
    }
    Ok(columns)
}
#[derive(Debug)]
pub(super) struct UnsupportedDdlType {
    kind: u64,
    query: String,
}
impl UnsupportedDdlType {
    pub(super) const CODE: &'static str = "CDC:ErrDDLUnsupportType";
}
impl std::fmt::Display for UnsupportedDdlType {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // Preserve the pinned Go error's historical %%s formatting of ActionType.
        write!(
            f,
            "[{}]unsupport ddl type %!s(uint8={}), query {}",
            Self::CODE,
            self.kind,
            self.query
        )
    }
}
impl std::error::Error for UnsupportedDdlType {}

#[allow(clippy::too_many_arguments)]
pub fn ddl(
    db: &str,
    name: &str,
    ts: u64,
    kind: u64,
    query: &str,
    table: Option<&Value>,
    previous: Option<(&str, &str)>,
    cfg: &Config,
    now: i64,
) -> Result<Option<Message>> {
    match encode_ddl(db, name, ts, kind, query, table, previous, cfg, now) {
        Ok(message) => Ok(Some(message)),
        Err(error) if error.is::<UnsupportedDdlType>() => Ok(None),
        Err(error) => Err(error),
    }
}

#[allow(clippy::too_many_arguments)]
pub(super) fn encode_ddl(
    db: &str,
    name: &str,
    ts: u64,
    kind: u64,
    query: &str,
    table: Option<&Value>,
    previous: Option<(&str, &str)>,
    cfg: &Config,
    now: i64,
) -> Result<Message> {
    let change = change(kind).ok_or_else(|| UnsupportedDdlType {
        kind,
        query: query.into(),
    })?;
    let mut key = json!({"payload":{"databaseName":db}});
    let mut changes = Vec::new();
    if !name.is_empty() && kind != 11 {
        let quote = |db: &str, name: &str| format!("\"{db}\".\"{name}\"");
        let id = if kind == 14 {
            let (old_db, old_name) = previous.unwrap_or(("", ""));
            format!("{},{}", quote(old_db, old_name), quote(db, name))
        } else if kind == 42 {
            let (db, name) = previous.unwrap_or(("", ""));
            quote(db, name)
        } else {
            quote(db, name)
        };
        let table = if kind == 4 {
            Value::Null
        } else {
            let raw = table.context("Debezium schema change lacks table metadata")?;
            let columns = parsed_columns(raw, query)?
                .iter()
                .enumerate()
                .filter(|(_, c)| c["hidden"] != true)
                .map(|(pos, c)| column(c, pos))
                .collect::<Result<Vec<_>>>()?;
            json!({"defaultCharsetName":raw["charset"],"primaryKeyColumnNames":crate::codec::schema_primary_keys(raw),"columns":columns,"comment":null})
        };
        changes.push(json!({"type":change,"id":id,"table":table}));
    }
    let mut value = json!({"payload":{"source":source(db,name,ts,cfg),"ts_ms":now,"databaseName":db,"schemaName":null,"ddl":query,"tableChanges":changes}});
    if !cfg.disable_schema {
        static KEY: OnceLock<Value> = OnceLock::new();
        static VALUE: OnceLock<Value> = OnceLock::new();
        key["schema"] = KEY
            .get_or_init(|| serde_json::from_str(include_str!("ddl-key-schema.json")).unwrap())
            .clone();
        value["schema"] = VALUE
            .get_or_init(|| serde_json::from_str(include_str!("ddl-value-schema.json")).unwrap())
            .clone();
    }
    Ok(packet(key, value, cfg)?.with_ddl(query, 0, ts))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn raw(names: &[(&str, u64)]) -> Value {
        json!({"cols": names.iter().map(|(name, tp)| json!({
        "name":{"O":name},"type":{"Tp":tp,"Decimal":-1,"Flen":-1},
        "default":null,"comment":""
    })).collect::<Vec<_>>()})
    }

    #[test]
    fn original_get_columns() {
        let query = "CREATE TABLE test (id INT PRIMARY KEY, val1 datetime default current_timestamp, val2 time(2) default 0,  val3 timestamp(3) default now(), val4 YEAR(4) default 1970 comment 'first');";
        let original = raw(&[
            ("id", 3),
            ("val1", 12),
            ("val2", 11),
            ("val3", 7),
            ("val4", 13),
        ]);
        let parsed = parsed_columns(&original, query).unwrap();
        assert_eq!(parsed[1]["default"], "CURRENT_TIMESTAMP");
        assert_eq!(parsed[2]["type"]["Decimal"], 2);
        assert_eq!(parsed[2]["default"], "0");
        assert_eq!(parsed[3]["type"]["Decimal"], 3);
        assert_eq!(
            parsed[3]["default"], "CURRENT_TIMESTAMP",
            "original Go NOW default canonicalization"
        );
        assert_eq!(parsed[4]["type"]["Flen"], 4);
        assert_eq!(parsed[4]["default"], "1970");
        assert_eq!(parsed[4]["comment"], "");
    }

    #[test]
    fn original_parse_columns_does_not_mutate_input() {
        let query = "CREATE TABLE test (id INT PRIMARY KEY, val1 time(2) default 0, val2 timestamp(3) default now());";
        let original = raw(&[("id", 3), ("val1", 11), ("val2", 7)]);
        let before = original.clone();
        let mut parsed = parsed_columns(&original, query).unwrap();
        assert!(!std::ptr::eq(&original["cols"][1], &parsed[1]));
        assert!(!std::ptr::eq(&original["cols"][2], &parsed[2]));
        assert_eq!(
            original["cols"][1]["type"]["Decimal"],
            before["cols"][1]["type"]["Decimal"]
        );
        assert_eq!(
            original["cols"][2]["type"]["Decimal"],
            before["cols"][2]["type"]["Decimal"]
        );
        assert!(original["cols"][1]["default"].is_null());
        assert!(original["cols"][2]["default"].is_null());
        assert_eq!(parsed[1]["type"]["Decimal"], 2);
        assert_eq!(parsed[1]["default"], "0");
        assert_eq!(parsed[2]["type"]["Decimal"], 3);
        assert_eq!(
            parsed[2]["default"], "CURRENT_TIMESTAMP",
            "original Go cloned NOW default canonicalization"
        );
        parsed[1]["type"]["Decimal"] = json!(6);
        assert_eq!(original, before);
    }

    #[test]
    fn original_parse_columns_returns_cloned_on_parse_failure() {
        let original = raw(&[("val1", 11)]);
        let before = original.clone();
        let mut parsed = parsed_columns(&original, "CREATE TABLE test (").unwrap();
        assert_eq!(parsed.len(), 1);
        assert!(!std::ptr::eq(&original["cols"][0], &parsed[0]));
        assert_eq!(
            parsed[0]["type"]["Decimal"],
            before["cols"][0]["type"]["Decimal"]
        );
        assert_eq!(
            original["cols"][0]["type"]["Decimal"],
            before["cols"][0]["type"]["Decimal"]
        );
        parsed[0]["type"]["Decimal"] = json!(6);
        assert_eq!(original, before);
    }

    #[test]
    fn temporal_aliases_are_canonicalized_without_changing_quoted_literals() {
        for expression in [
            "NOW()",
            "now(3)",
            "CURRENT_TIMESTAMP",
            "CURRENT_TIMESTAMP(6)",
            "LOCALTIME",
            "LOCALTIME(2)",
            "LOCALTIMESTAMP",
            "LOCALTIMESTAMP(6)",
        ] {
            let input = raw(&[("value", 7)]);
            let sql = format!("CREATE TABLE test (value TIMESTAMP(3) DEFAULT {expression})");
            let columns = parsed_columns(&input, &sql).unwrap();
            assert_eq!(columns[0]["default"], "CURRENT_TIMESTAMP", "{expression}");
            assert_eq!(columns[0]["type"]["Decimal"], 3);
        }
        let columns = parsed_columns(
            &raw(&[("value", 7)]),
            "CREATE TABLE test (value TIMESTAMP DEFAULT 'now(3)')",
        )
        .unwrap();
        assert_eq!(columns[0]["default"], "now(3)");
    }
}
