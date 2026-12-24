//! Exact status semantics and the actual SQL budget against real TiDB.
use super::*;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

static OBSERVING: AtomicBool = AtomicBool::new(false);
static QUERIES: AtomicUsize = AtomicUsize::new(0);

struct QueryObserver;
impl log::Log for QueryObserver {
    fn enabled(&self, metadata: &log::Metadata<'_>) -> bool {
        metadata.target() == "sqlx::query"
    }
    fn log(&self, record: &log::Record<'_>) {
        if self.enabled(record.metadata())
            && OBSERVING.load(Ordering::Relaxed)
            && record
                .args()
                .to_string()
                .contains("FROM tidb_cdc.snapshots WHERE feed")
        {
            QUERIES.fetch_add(1, Ordering::Relaxed);
        }
    }
    fn flush(&self) {}
}

async fn observed_status(down: &mut MySqlConnection, feed: &str) -> (Result<Value>, usize) {
    QUERIES.store(0, Ordering::Relaxed);
    OBSERVING.store(true, Ordering::Relaxed);
    let value = status(down, feed).await;
    OBSERVING.store(false, Ordering::Relaxed);
    (value, QUERIES.load(Ordering::Relaxed))
}

#[tokio::test]
#[ignore = "requires CATALOG_STATUS_TEST_TARGET real TiDB"]
async fn status_preserves_exact_members_and_aggregate_with_bounded_snapshot_queries() -> Result<()>
{
    const NAME: &str = "catalog::status_test::status_preserves_exact_members_and_aggregate_with_bounded_snapshot_queries";
    // Keep the SQL observer isolated from other tests and application loggers.
    if std::env::var_os("TICDC_STATUS_QUERY_OBSERVER_CHILD").is_none() {
        let output = std::process::Command::new(std::env::current_exe()?)
            .args([
                "--exact",
                NAME,
                "--ignored",
                "--nocapture",
                "--test-threads=1",
            ])
            .env("TICDC_STATUS_QUERY_OBSERVER_CHILD", "1")
            .output()?;
        print!("{}", String::from_utf8_lossy(&output.stdout));
        eprint!("{}", String::from_utf8_lossy(&output.stderr));
        ensure!(
            output.status.success(),
            "isolated real status regression failed"
        );
        return Ok(());
    }
    static LOGGER: QueryObserver = QueryObserver;
    log::set_logger(&LOGGER)?;
    log::set_max_level(log::LevelFilter::Debug);
    let url = std::env::var("CATALOG_STATUS_TEST_TARGET")?;
    let mut down = crate::sql_sink::connect(&url).await?;
    crate::worker::metadata(&mut down).await?;
    let feed = format!("status_é_%_{}", uuid::Uuid::new_v4().simple());
    let prefix = format!("{feed}/table/");
    let orphan = child(&feed, 999);
    let foreign = format!("{feed}_neighbor/table/1");
    let fixture: Value =
        serde_json::from_str(include_str!("../../../tests/fixtures/preflight-catalog.json"))?;
    let mut catalog = Catalog {
        catalog_version: 1,
        filter: Spec {
            rules: vec!["*.*".into()],
            case_sensitive: false,
        },
        table_route: Default::default(),
        force_replicate: false,
        next_key: 1000,
        tables: Vec::new(),
        views: Vec::new(),
    };
    let mut expected = Vec::new();
    let mut states = Vec::new();
    let mut copied = 777_u64; // A retired child remains in the total.
    for n in (0..300_u64).rev() {
        let name = format!("t_{n}");
        let mut schema = fixture["tables"][0].clone();
        schema["id"] = json!(50_000 + n);
        schema["db_name"] = json!("status_fixture");
        schema["table_name"] = json!(name);
        schema["name"] = json!({"O":name,"L":name});
        if n == 9 {
            schema = json!({"absent":true,"db_name":"status_fixture","table_name":name});
        }
        let key = 1000 + n;
        let rows = 3 * (n + 1);
        let complete = n != 17;
        expected.push(json!({"table":format!("status_fixture.{name}"),"table_id":if n==9 {0}else{50_000+n},"present":n!=9,"snapshot_done":complete,"rows_copied":rows}));
        states.push((child(&feed, key), complete, rows));
        copied += rows;
        catalog.tables.push(Member {
            key,
            schema,
            deferred_validation: false,
            filtered_data: false,
            ignored_rename: None,
            parsed: Arc::default(),
        });
    }
    let result = async {
        sqlx::query("INSERT INTO tidb_cdc.checkpoints (feed,ts,schema_json) VALUES (?,?,?)")
            .bind(&feed).bind(987_u64).bind(serde_json::to_string(&catalog)?)
            .execute(&mut down).await?;
        let mut insert = sqlx::QueryBuilder::<sqlx::MySql>::new("INSERT INTO tidb_cdc.snapshots (feed,ts,done,rows_copied) ");
        insert.push_values(states.iter().map(|(feed,done,rows)|(feed.as_str(),*done,*rows)).chain([(orphan.as_str(),true,777_u64),(foreign.as_str(),true,999_999_u64)]), |mut row,(feed,done,rows)| { row.push_bind(feed).push_bind(987_u64).push_bind(done).push_bind(rows); });
        insert.build().execute(&mut down).await?;

        let (status, queries) = observed_status(&mut down, &feed).await;
        ensure!(status? == json!({"checkpoint_tso":987,"snapshot_done":false,"rows_copied":copied,"tables":expected,"filter":catalog.filter}), "status changed member order, absent/incomplete state, identity, or aggregate rows");
        // The old per-table SELECTs must be observed, not silently skipped.
        ensure!(queries > 0, "SQL observer did not see snapshot reads");
        sqlx::query("UPDATE tidb_cdc.snapshots SET done=TRUE WHERE feed=?")
            .bind(child(&feed,1017)).execute(&mut down).await?;
        expected.iter_mut().for_each(|table| table["snapshot_done"] = json!(true));
        let (complete, complete_queries) = observed_status(&mut down, &feed).await;
        ensure!(complete? == json!({"checkpoint_tso":987,"snapshot_done":true,"rows_copied":copied,"tables":expected,"filter":catalog.filter}), "completed snapshot status changed");

        sqlx::query("DELETE FROM tidb_cdc.snapshots WHERE feed=?")
            .bind(child(&feed,1004)).execute(&mut down).await?;
        let (missing, _) = observed_status(&mut down, &feed).await;
        ensure!(missing.err().is_some_and(|error| matches!(error.downcast_ref::<sqlx::Error>(),Some(sqlx::Error::RowNotFound))), "missing member returned partial status instead of RowNotFound");

        catalog.tables.clear();
        sqlx::query("UPDATE tidb_cdc.checkpoints SET schema_json=? WHERE feed=?")
            .bind(serde_json::to_string(&catalog)?).bind(&feed).execute(&mut down).await?;
        let (empty, empty_queries) = observed_status(&mut down, &feed).await;
        ensure!(empty? == json!({"checkpoint_tso":987,"snapshot_done":true,"rows_copied":copied-15,"tables":[],"filter":catalog.filter}), "empty catalog lost historical copied rows");
        ensure!(empty_queries == 0, "empty catalog issued member snapshot queries");
        println!("STATUS_QUERY_RESULT {}",json!({"members":300,"partial_queries":queries,"complete_queries":complete_queries,"empty_queries":empty_queries,"exact_json":true,"missing_row_rejected":true,"historical_sum_preserved":true,"foreign_prefix_excluded":true}));
        ensure!(queries <= 4 && complete_queries <= 4, "status query budget exceeded: {queries}/{complete_queries} snapshot reads for 300 members");
        Ok::<(),anyhow::Error>(())
    }.await;
    sqlx::query("DELETE FROM tidb_cdc.snapshots WHERE LEFT(feed,?)=? OR feed=?")
        .bind(prefix.len() as u64)
        .bind(&prefix)
        .bind(&foreign)
        .execute(&mut down)
        .await?;
    sqlx::query("DELETE FROM tidb_cdc.checkpoints WHERE feed=?")
        .bind(&feed)
        .execute(&mut down)
        .await?;
    result
}
