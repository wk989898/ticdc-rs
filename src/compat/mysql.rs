//! Shared synthetic TiDB metadata for consumer protocol decoders.
use serde_json::{json, Value};
use std::sync::LazyLock;

pub(crate) const NOT_NULL: u64 = 1;
pub(crate) const PRIMARY_KEY: u64 = 2;
pub(crate) const UNIQUE_KEY: u64 = 4;
pub(crate) const MULTIPLE_KEY: u64 = 8;
pub(crate) const UNSIGNED: u64 = 32;
pub(crate) const ZEROFILL: u64 = 64;
pub(crate) const BINARY: u64 = 128;

pub(crate) static DEFAULTS: LazyLock<Value> = LazyLock::new(|| {
    serde_json::from_str(include_str!("metadata-defaults.json"))
        .expect("invalid embedded TiDB metadata defaults")
});

pub(crate) fn identifier(name: &str) -> Value {
    json!({"O":name,"L":crate::filter::simple_lowercase(name)})
}

/// Callers retain protocol-specific handling of dimensions, signs and case.
pub(crate) fn type_code(name: &str) -> u8 {
    match name {
        "tinyint" => 1,
        "smallint" => 2,
        "int" => 3,
        "float" => 4,
        "double" => 5,
        "null" => 6,
        "timestamp" => 7,
        "bigint" => 8,
        "mediumint" => 9,
        "date" => 10,
        "time" => 11,
        "datetime" => 12,
        "year" => 13,
        "varchar" | "varbinary" => 15,
        "bit" => 16,
        "vector" => 225,
        "json" => 245,
        "decimal" => 246,
        "enum" => 247,
        "set" => 248,
        "tinytext" | "tinyblob" => 249,
        "mediumtext" | "mediumblob" => 250,
        "longtext" | "longblob" => 251,
        "text" | "blob" => 252,
        "var_string" => 253,
        "char" | "binary" => 254,
        "geometry" => 255,
        _ => 0,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn binary_aliases_match_native_types_without_normalizing_dimensions_or_case() {
        for (alias, name) in [
            ("binary", "char"),
            ("varbinary", "varchar"),
            ("tinyblob", "tinytext"),
            ("blob", "text"),
            ("mediumblob", "mediumtext"),
            ("longblob", "longtext"),
        ] {
            assert_ne!(type_code(alias), 0);
            assert_eq!(type_code(alias), type_code(name));
        }
        for name in ["INT", "int unsigned", "varchar(32)", "unknown"] {
            assert_eq!(type_code(name), 0);
        }
    }
}
