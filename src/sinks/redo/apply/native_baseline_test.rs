use super::*;
use crate::redo::native::tests::{sample_row, without_rust_extension};
use std::{fs, path::PathBuf};

const CHECKPOINT: u64 = 20;
const RESOLVED: u64 = 30;

struct Archive(PathBuf);
impl Drop for Archive {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn archive(records: &[Record]) -> Result<Archive> {
    let id = uuid::Uuid::new_v4().simple().to_string();
    let path = std::env::temp_dir().join(format!("native-baseline-{id}"));
    fs::create_dir(&path)?;
    let archive = Archive(path);
    fs::write(
        archive.0.join(format!("capture_default_{id}_meta_x.meta")),
        super::super::codec::meta(CHECKPOINT, RESOLVED)?,
    )?;
    for record in records {
        let kind = if record.kind()? == 1 { "row" } else { "ddl" };
        let mut file = fs::File::create(archive.0.join(format!(
            "capture_default_{id}_{kind}_{}_x.log",
            record.ts()?
        )))?;
        super::super::codec::write_frame(&mut file, record)?;
    }
    Ok(archive)
}

async fn apply(archive: &Archive, uri: &str) -> Result<u64> {
    let location = Location::parse(&format!("file://{}", archive.0.display()))?;
    let (_send, stop) = watch::channel(false);
    once(
        &location,
        uri,
        Options {
            bytes: 1 << 20,
            start: None,
            disk_bytes: 64 << 20,
        },
        None,
        stop,
        None,
        None,
    )
    .await
}

#[tokio::test]
#[ignore = "requires REDO_NATIVE_BASELINE_TEST_TARGET real MySQL or TiDB"]
async fn native_checkpoint_ddl_is_idempotent_without_hiding_later_errors_or_swapping_partitions(
) -> Result<()> {
    let uri = std::env::var("REDO_NATIVE_BASELINE_TEST_TARGET")?;
    let mut down = crate::sql_sink::connect(&uri).await?;
    crate::configure_session(&mut down).await?;
    let db = format!("redo_boundary_{}", uuid::Uuid::new_v4().simple());
    let table = format!("{}.items", quote(&db));
    let create = format!("CREATE TABLE {table}(id INT PRIMARY KEY, payload VARBINARY(64))");
    let ddl = |ts, query| {
        Record::ddl(&db, "items", 1, ts, 3, query, Extension::default()).map(without_rust_extension)
    };
    down.execute(format!("CREATE DATABASE {}", quote(&db)).as_str())
        .await?;
    let result: Result<()> = async {
        down.execute(create.as_str()).await?;
        down.execute(format!("INSERT INTO {table} VALUES (1, 'old')").as_str()).await?;

        let positive = archive(&[
            ddl(CHECKPOINT, &create)?,
            sample_row(&db, CHECKPOINT + 2, b"pending")?,
        ])?;
        ensure!(apply(&positive, &uri).await? == RESOLVED, "replay did not reach resolved");
        let value: Vec<u8> = sqlx::query_scalar(&format!("SELECT payload FROM {table} WHERE id = 1"))
            .fetch_one(&mut down).await?;
        ensure!(value == b"pending", "pending row was not delivered");

        let future = archive(&[ddl(CHECKPOINT + 1, &create)?])?;
        let error = apply(&future, &uri).await.unwrap_err();
        ensure!(format!("{error:#}").contains("1050"), "future duplicate CREATE was hidden: {error:#}");

        let invalid = archive(&[ddl(CHECKPOINT, "THIS IS INVALID SQL")?])?;
        ensure!(apply(&invalid, &uri).await.is_err(), "invalid checkpoint SQL was hidden");

        down.execute(format!("CREATE TABLE {}.pt(id BIGINT PRIMARY KEY) PARTITION BY RANGE(id)(PARTITION p0 VALUES LESS THAN(MAXVALUE))", quote(&db)).as_str()).await?;
        down.execute(format!("CREATE TABLE {}.nt(id BIGINT PRIMARY KEY)", quote(&db)).as_str()).await?;
        down.execute(format!("INSERT INTO {}.pt VALUES(100)", quote(&db)).as_str()).await?;
        down.execute(format!("INSERT INTO {}.nt VALUES(25)", quote(&db)).as_str()).await?;
        let exchange = without_rust_extension(Record::ddl(&db, "pt", 1, CHECKPOINT, 42, &format!("ALTER TABLE {}.pt EXCHANGE PARTITION p0 WITH TABLE {}.nt", quote(&db), quote(&db)), Extension::default())?);
        let exchange = archive(&[exchange])?;
        ensure!(apply(&exchange, &uri).await? == RESOLVED, "native boundary exchange rejected");
        let p: i64 = sqlx::query_scalar(&format!("SELECT id FROM {}.pt", quote(&db))).fetch_one(&mut down).await?;
        let n: i64 = sqlx::query_scalar(&format!("SELECT id FROM {}.nt", quote(&db))).fetch_one(&mut down).await?;
        ensure!((p,n) == (100,25), "checkpoint exchange was applied twice");
        Ok(())
    }.await;
    down.execute(format!("DROP DATABASE {}", quote(&db)).as_str())
        .await?;
    result
}
