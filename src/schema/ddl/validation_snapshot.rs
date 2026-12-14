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
    table: &Table,
    sql: &str,
    with_jobs: bool,
) -> sqlx::Result<MySqlRow> {
    let mut query = sqlx::query(sql);
    // The engine's binary residuals repeat the first pair. Every other
    // metadata branch binds exactly the same database and target table.
    for _ in 0..(6 + usize::from(with_jobs)) {
        query = query.bind(table.target_db()).bind(table.target_name());
    }
    query.fetch_one(down).await
}

pub(super) async fn read(
    down: &mut MySqlConnection,
    table: &Table,
    with_jobs: bool,
) -> Result<(String, Metadata, Option<super::ActiveIndexJobs>)> {
    let query = if with_jobs { &*QUERY_WITH_JOBS } else { QUERY };
    let (row, visibility) = match fetch(down, table, query, with_jobs).await {
        Ok(row) => (row, true),
        Err(error) if missing_visibility_column(&error) => {
            let legacy = query.replace(VISIBILITY, "NULL");
            (fetch(down, table, &legacy, with_jobs).await?, false)
        }
        Err(error) => return Err(error.into()),
    };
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
#[path = "validation_snapshot/tests.rs"]
mod tests;
