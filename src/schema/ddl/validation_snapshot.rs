//! One fresh target metadata statement for one validation operation.
use crate::codec::Table;
use anyhow::{Context, Result};
use sqlx::{mysql::MySqlRow, FromRow, MySqlConnection, Row};
use std::sync::LazyLock;

const QUERY: &str = include_str!("validation_snapshot.sql");
const VISIBILITY: &str = "CAST(IS_VISIBLE AS CHAR)";
static QUERY_WITH_JOBS: LazyLock<String> = LazyLock::new(|| {
    format!("{QUERY}, (SELECT CAST(COALESCE(JSON_ARRAYAGG(JSON_ARRAY(CAST(JOB_ID AS UNSIGNED),CAST(TABLE_ID AS UNSIGNED),CAST(QUERY AS CHAR))),JSON_ARRAY()) AS CHAR) FROM information_schema.ddl_jobs WHERE DB_NAME=? AND TABLE_NAME=? AND JOB_TYPE LIKE 'add index%' AND STATE IN ('running','queueing'))")
});
type Wire = (Option<String>, String, String, String, String, String);
type Partition = (u64, String, String, String, String);
type ColumnWire = (
    u64,
    String,
    String,
    String,
    String,
    Option<u64>,
    Option<u64>,
    Option<u64>,
    Option<u64>,
    String,
    Option<String>,
    Option<String>,
);
pub(super) type Index = (
    String,
    u64,
    u64,
    Option<String>,
    Option<u64>,
    Option<String>,
    Option<String>,
);

pub(super) struct Column {
    pub name: String,
    pub data_type: String,
    pub column_type: String,
    pub nullable: String,
    pub char_length: Option<u64>,
    pub precision: Option<u64>,
    pub scale: Option<u64>,
    pub fsp: Option<u64>,
    pub extra: String,
    pub charset: Option<String>,
    pub collation: Option<String>,
}
pub(super) struct Metadata {
    pub engine: Option<String>,
    pub index_visibility_available: bool,
    pub partitions: Vec<(String, String, String, String)>,
    pub columns: Vec<Column>,
    pub indexes: Vec<Index>,
    pub foreign_keys: Vec<crate::foreign_key::MetadataRow>,
}

async fn fetch(
    down: &mut MySqlConnection,
    target: (&str, &str),
    sql: &str,
    with_jobs: bool,
) -> sqlx::Result<MySqlRow> {
    let mut query = sqlx::query(sql);
    // The engine's binary residuals repeat the first pair. Every other
    // metadata branch binds exactly the same database and target table.
    for _ in 0..(6 + usize::from(with_jobs)) {
        query = query.bind(target.0).bind(target.1);
    }
    query.fetch_one(down).await
}

pub(super) async fn read(
    down: &mut MySqlConnection,
    table: &Table,
    with_jobs: bool,
) -> Result<(String, Metadata, Option<super::ActiveIndexJobs>)> {
    let query = if with_jobs { &*QUERY_WITH_JOBS } else { QUERY };
    let target = (table.target_db(), table.target_name());
    let legacy;
    let (mut row, visibility, sql) = match fetch(down, target, query, with_jobs).await {
        Ok(row) => (row, true, query),
        Err(error) if missing_visibility_column(&error) => {
            legacy = query.replace(VISIBILITY, "NULL");
            (
                fetch(down, target, &legacy, with_jobs).await?,
                false,
                legacy.as_str(),
            )
        }
        Err(error) => return Err(error.into()),
    };
    // TiDB accepts case aliases in SQL but reports the original spelling in
    // INFORMATION_SCHEMA. Resolve a routed alias only on an exact miss, then
    // take a fresh, complete snapshot with the canonical pair of names.
    if (table.db != target.0 || table.name != target.1)
        && row.try_get::<Option<String>, _>(0)?.is_none()
        && row.try_get::<String, _>(1)?.contains("TiDB")
    {
        let actual: Vec<(String, String)> = sqlx::query_as(
            "SELECT CAST(TABLE_SCHEMA AS CHAR), CAST(TABLE_NAME AS CHAR)
             FROM information_schema.tables WHERE @@lower_case_table_names <> 0
             AND BINARY LOWER(TABLE_SCHEMA) = BINARY LOWER(?)
             AND BINARY LOWER(TABLE_NAME) = BINARY LOWER(?) LIMIT 2",
        )
        .bind(target.0)
        .bind(target.1)
        .fetch_all(&mut *down)
        .await?;
        if let [(db, name)] = actual.as_slice() {
            row = fetch(down, (db, name), sql, with_jobs).await?;
        }
    }
    let (version, metadata) = decode(Wire::from_row(&row)?, visibility)?;
    let jobs = if with_jobs {
        let jobs: String = row.try_get(6)?;
        Some(serde_json::from_str(&jobs).context("active target index jobs snapshot")?)
    } else {
        None
    };
    Ok((version, metadata, jobs))
}

fn missing_visibility_column(error: &sqlx::Error) -> bool {
    error.as_database_error().is_some_and(|db| {
        db.try_downcast_ref::<sqlx::mysql::MySqlDatabaseError>()
            .is_some_and(|db| db.number() == 1054)
            && db.message().to_ascii_lowercase().contains("'is_visible'")
    })
}

fn decode(
    (engine, version, parts, cols, indexes, foreign): Wire,
    index_visibility_available: bool,
) -> Result<(String, Metadata)> {
    let mut partitions: Vec<Partition> =
        serde_json::from_str(&parts).context("target partitions snapshot")?;
    let mut columns: Vec<ColumnWire> =
        serde_json::from_str(&cols).context("target columns snapshot")?;
    partitions.sort_by_key(|row| row.0);
    columns.sort_by_key(|row| row.0);
    let metadata = Metadata {
        engine,
        index_visibility_available,
        partitions: partitions
            .into_iter()
            .map(|(_, name, method, expr, bounds)| (name, method, expr, bounds))
            .collect(),
        columns: columns
            .into_iter()
            .map(
                |(
                    _,
                    name,
                    data_type,
                    column_type,
                    nullable,
                    char_length,
                    precision,
                    scale,
                    fsp,
                    extra,
                    charset,
                    collation,
                )| Column {
                    name,
                    data_type,
                    column_type,
                    nullable,
                    char_length,
                    precision,
                    scale,
                    fsp,
                    extra,
                    charset,
                    collation,
                },
            )
            .collect(),
        indexes: serde_json::from_str(&indexes).context("target indexes snapshot")?,
        foreign_keys: serde_json::from_str(&foreign).context("target foreign keys snapshot")?,
    };
    Ok((version, metadata))
}

#[cfg(test)]
mod tests {
    use super::*;
    fn wire() -> Wire {
        (Some("InnoDB".into()), "8.0.11-TiDB-v8.5.8".into(),
            r#"[[2,"pmax","RANGE","id","MAXVALUE"],[1,"p0","RANGE","id","10"]]"#.into(),
            r#"[[2,"é","varchar","varchar(20)","YES",20,null,null,null,"","utf8mb4","utf8mb4_bin"],[1,"id","bigint","bigint unsigned","NO",null,20,0,null,"",null,null]]"#.into(),
            r#"[["idx",1,1,"é",18446744073709551615,null,"NO"]]"#.into(),
            r#"[["fk",1,"id","é","parent","id","CASCADE","RESTRICT"]]"#.into())
    }
    #[test]
    fn snapshot_orders_rows_and_preserves_null_unsigned_and_unicode() {
        let (version, value) = decode(wire(), true).unwrap();
        assert_eq!(version, "8.0.11-TiDB-v8.5.8");
        assert_eq!(value.partitions[0].0, "p0");
        assert_eq!(value.columns[0].name, "id");
        assert_eq!(value.columns[0].char_length, None);
        assert_eq!(value.columns[0].precision, Some(20));
        assert_eq!(value.columns[1].name, "é");
        assert_eq!(value.columns[1].collation.as_deref(), Some("utf8mb4_bin"));
        assert_eq!(value.indexes[0].4, Some(u64::MAX));
        assert_eq!(value.indexes[0].6.as_deref(), Some("NO"));
        assert_eq!(value.foreign_keys[0].3, "é");
    }
    #[test]
    fn invalid_snapshot_fields_reject_partial_metadata() {
        let mut row = wire();
        row.3 = r#"[[1,"id","int","int","NO",null,10]]"#.into();
        assert!(decode(row, true).is_err());
        let mut row = wire();
        row.2 = r#"[[null,"p0","RANGE","id","10"]]"#.into();
        assert!(decode(row, true).is_err());
        let mut row = wire();
        row.4 = r#"[["idx",false,1,"id",null,null,"YES"]]"#.into();
        assert!(decode(row, true).is_err());
        let mut row = wire();
        row.5 = "invalid JSON".into();
        assert!(decode(row, true).is_err());
    }

    #[test]
    fn visibility_checks_keep_legacy_and_multicolumn_boundaries() {
        let mut schema = serde_json::json!({"index_info":[{"idx_name":{"O":"idx"}}]});
        let ignored = Default::default();
        assert!(super::super::validate_index_visibility(&schema, &ignored, vec![], false).is_ok());
        schema["index_info"][0]["is_invisible"] = true.into();
        assert!(super::super::validate_index_visibility(&schema, &ignored, vec![], false).is_err());
        let parts = vec![("idx".into(), Some("NO".into())); 2];
        assert!(super::super::validate_index_visibility(&schema, &ignored, parts, true).is_ok());
        let parts = vec![
            ("idx".into(), Some("NO".into())),
            ("idx".into(), Some("YES".into())),
        ];
        assert!(
            super::super::validate_index_visibility(&schema, &ignored, parts, true)
                .unwrap_err()
                .to_string()
                .contains("inconsistent index visibility")
        );
    }
}
