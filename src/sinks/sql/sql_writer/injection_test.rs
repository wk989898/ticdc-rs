use super::*;
use sqlx::Executor;

const RANDOM: &str = "ticdc-rs/sql/MySQLSinkTxnRandomError";
const DUPLICATE: &str = "ticdc-rs/sql/MySQLDuplicateEntryError";

struct Probe<'a> {
    feed: &'a str,
    end: u64,
    rows: bool,
    inspected: usize,
}

#[async_trait::async_trait]
impl Batch for Probe<'_> {
    fn independent(&self) -> bool {
        true
    }
    async fn has_dml(
        &mut self,
        _: &mut MySqlConnection,
        _: &mut Control,
        _: &mut Pd,
    ) -> Result<bool> {
        self.inspected += 1;
        Ok(self.rows)
    }
    async fn execute(
        &mut self,
        tx: &mut MySqlConnection,
        _: &mut Control,
        _: &mut Pd,
    ) -> Result<u64> {
        if self.rows {
            sqlx::query("INSERT INTO tidb_cdc.injection_probe VALUES(?,?)")
                .bind(self.feed)
                .bind(self.end)
                .execute(tx)
                .await?;
        }
        Ok(u64::from(self.rows))
    }
}

#[tokio::test]
#[ignore = "requires disposable SQL_DML_PROBE_TEST_TARGET and SQL_DML_PROBE_TEST_PD"]
async fn real_dml_probe_is_lazy_and_preserves_counted_injections() -> Result<()> {
    let uri = std::env::var("SQL_DML_PROBE_TEST_TARGET")?;
    let mut pd = Pd::connect(&std::env::var("SQL_DML_PROBE_TEST_PD")?).await?;
    let mut down = crate::sql_sink::connect(&uri).await?;
    crate::worker::metadata(&mut down).await?;
    down.execute("CREATE TABLE IF NOT EXISTS tidb_cdc.injection_probe(feed VARBINARY(512),ts BIGINT UNSIGNED,PRIMARY KEY(feed,ts)) ENGINE=InnoDB").await?;
    let feed = format!("injection-probe-{}", uuid::Uuid::new_v4().simple());
    sqlx::query("INSERT INTO tidb_cdc.checkpoints VALUES(?,100,'{}')")
        .bind(&feed)
        .execute(&mut down)
        .await?;
    let (_stop, mut control) = Control::new(String::new());
    control.downstream = uri;
    let _ = crate::failpoints::disable(RANDOM).await;
    let _ = crate::failpoints::disable(DUPLICATE).await;
    let result = async {
        let session = Session { feed: &feed, checkpoint: 100, end: Some(101), child_hash: None };
        let mut batch = Probe { feed: &feed, end: 101, rows: true, inspected: 0 };
        assert_eq!(attempt(&mut down, &mut batch, &session, &mut control, &mut pd, false).await?, 1);
        ensure!(batch.inspected == 0, "unconfigured DML injection scanned batch: {}", batch.inspected);

        crate::failpoints::enable(DUPLICATE, "1*return(true)").await?;
        batch.rows = false;
        batch.inspected = 0;
        assert_eq!(attempt(&mut down, &mut batch, &session, &mut control, &mut pd, false).await?, 0);
        assert_eq!(batch.inspected, 1);
        batch.rows = true;
        let error = attempt(&mut down, &mut batch, &session, &mut control, &mut pd, false).await.unwrap_err();
        assert_eq!(number(&error), Some(1062));
        assert!(!crate::failpoints::active(DUPLICATE).await);
        crate::failpoints::disable(DUPLICATE).await?;

        crate::failpoints::enable(RANDOM, "1*return(true)").await?;
        batch.end = 102;
        let error = attempt(&mut down, &mut batch, &session, &mut control, &mut pd, false).await.unwrap_err();
        ensure!(format!("{error:#}").contains("injected MySQL bad connection"));
        assert_eq!(attempt(&mut down, &mut batch, &session, &mut control, &mut pd, false).await?, 1);
        crate::failpoints::disable(RANDOM).await?;

        crate::failpoints::enable(DUPLICATE, "1*return(true)").await?;
        sqlx::query("INSERT INTO tidb_cdc.pending_ddl VALUES(?,103,'{}')")
            .bind(&feed).execute(&mut down).await?;
        batch.end = 103;
        batch.inspected = 0;
        let intent = Session { feed: &feed, checkpoint: 100, end: None, child_hash: None };
        assert_eq!(attempt(&mut down, &mut batch, &intent, &mut control, &mut pd, false).await?, 1);
        assert_eq!(batch.inspected, 0);
        sqlx::query("DELETE FROM tidb_cdc.pending_ddl WHERE feed=?")
            .bind(&feed).execute(&mut down).await?;
        let error = attempt(&mut down, &mut batch, &session, &mut control, &mut pd, false).await.unwrap_err();
        assert_eq!(number(&error), Some(1062));
        crate::failpoints::disable(DUPLICATE).await?;

        let rows: Vec<u64> = sqlx::query_scalar("SELECT ts FROM tidb_cdc.injection_probe WHERE feed=? ORDER BY ts")
            .bind(&feed).fetch_all(&mut down).await?;
        assert_eq!(rows, [101, 102, 103]);
        let root: u64 = sqlx::query_scalar("SELECT ts FROM tidb_cdc.checkpoints WHERE feed=?")
            .bind(&feed).fetch_one(&mut down).await?;
        assert_eq!(root, 100);
        println!("DML_PROBE_RESULT {}", serde_json::json!({"completed":true,"unconfigured_probe_calls":0,
            "counted_duplicate_preserved_after_empty":true,"counted_duplicate_preserved_after_pending_ddl":true,
            "counted_random_error_preserved":true,"runtime_enable_observed":true,"committed_rows":rows,
            "root_unchanged":true,"scope":"Real SQL writer attempt and transactions; controlled Batch probe, not a TiKV producer"}));
        Ok::<_, anyhow::Error>(())
    }.await;
    let _ = crate::failpoints::disable(RANDOM).await;
    let _ = crate::failpoints::disable(DUPLICATE).await;
    for table in ["injection_probe", "pending_ddl", "checkpoints"] {
        sqlx::query(&format!("DELETE FROM tidb_cdc.{table} WHERE feed=?"))
            .bind(&feed)
            .execute(&mut down)
            .await?;
    }
    down.close().await?;
    result
}
