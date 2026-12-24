use super::*;
use std::collections::BTreeMap;

async fn observed(down: &mut MySqlConnection, feed: &str) -> BTreeMap<String, u64> {
    sqlx::query_as::<_, (String, u64)>(
        "SELECT CAST(feed AS CHAR),ts FROM tidb_cdc.checkpoints WHERE LEFT(feed,?)=?",
    )
    .bind(feed.len() as u64)
    .bind(feed)
    .fetch_all(down)
    .await
    .unwrap()
    .into_iter()
    .collect()
}

#[tokio::test]
#[ignore = "requires a disposable SQL target via HISTORY_TEST_DOWNSTREAM"]
async fn batch_progress_preserves_exact_keys_and_atomic_rollback() {
    let target = std::env::var("HISTORY_TEST_DOWNSTREAM").unwrap();
    let mut down = MySqlConnection::connect(&target).await.unwrap();
    let mut reader = MySqlConnection::connect(&target).await.unwrap();
    let mut blocker = MySqlConnection::connect(&target).await.unwrap();
    worker::metadata(&mut down).await.unwrap();
    let version: String = sqlx::query_scalar("SELECT VERSION()")
        .fetch_one(&mut down)
        .await
        .unwrap();
    if version.contains("TiDB") {
        for connection in [&mut down, &mut blocker] {
            connection
                .execute("SET SESSION tidb_txn_mode='pessimistic'")
                .await
                .unwrap();
        }
    }
    down.execute("SET SESSION innodb_lock_wait_timeout=1")
        .await
        .unwrap();
    const LAST_KEY: u64 = 1025;
    let feed = format!("progress-test:{}%_", uuid::Uuid::new_v4());
    let mut catalog = Catalog {
        catalog_version: 1,
        table_route: Default::default(),
        filter: Spec {
            rules: vec!["test.*".into()],
            case_sensitive: true,
        },
        force_replicate: false,
        next_key: LAST_KEY + 1,
        tables: (1..=LAST_KEY)
            .map(|key| Member {
                key,
                schema: json!({}),
                deferred_validation: false,
                filtered_data: false,
                ignored_rename: None,
                parsed: Arc::default(),
            })
            .collect(),
        views: vec![],
    };
    // A missing member remains harmless, as in the former individual updates.
    let keys = std::iter::once(feed.clone())
        .chain(
            (1..=LAST_KEY)
                .filter(|key| *key != 129)
                .map(|key| child(&feed, key)),
        )
        .chain([
            format!("{feed}-other/table/1"),
            format!("{feed}/table/{LAST_KEY}x"),
            child(&feed, 2000),
        ])
        .collect::<Vec<_>>();
    let mut insert = sqlx::QueryBuilder::<sqlx::MySql>::new(
        "INSERT INTO tidb_cdc.checkpoints (feed,ts,schema_json) ",
    );
    insert.push_values(&keys, |mut row, key| {
        row.push_bind(key).push_bind(10u64).push_bind("{}");
    });
    insert.build().execute(&mut down).await.unwrap();
    let initial = keys.iter().cloned().map(|key| (key, 10)).collect();
    assert_eq!(observed(&mut reader, &feed).await, initial);

    let mut tx = down.begin().await.unwrap();
    lock(&mut tx, &feed, 10).await.unwrap();
    progress(&mut tx, &feed, &catalog, 20).await.unwrap();
    assert_eq!(observed(&mut reader, &feed).await, initial);
    tx.commit().await.unwrap();
    let mut expected = initial;
    for key in std::iter::once(feed.clone()).chain(
        catalog
            .tables
            .iter()
            .filter(|m| m.key != 129)
            .map(|m| child(&feed, m.key)),
    ) {
        *expected.get_mut(&key).unwrap() = 20;
    }
    assert_eq!(observed(&mut reader, &feed).await, expected);

    // Hold the final member. The first batch must roll back when the second waits.
    let mut held = blocker.begin().await.unwrap();
    sqlx::query("SELECT ts FROM tidb_cdc.checkpoints WHERE feed=? FOR UPDATE")
        .bind(child(&feed, LAST_KEY))
        .fetch_one(&mut *held)
        .await
        .unwrap();
    let mut tx = down.begin().await.unwrap();
    lock(&mut tx, &feed, 20).await.unwrap();
    let error = tokio::time::timeout(
        Duration::from_secs(10),
        progress(&mut tx, &feed, &catalog, 30),
    )
    .await
    .expect("SQL lock wait must expire before the test deadline")
    .unwrap_err();
    let number = error
        .downcast_ref::<sqlx::Error>()
        .unwrap()
        .as_database_error()
        .unwrap()
        .downcast_ref::<sqlx::mysql::MySqlDatabaseError>()
        .number();
    assert_eq!(number, 1205, "{error:#}");
    assert_eq!(observed(&mut reader, &feed).await, expected);
    tx.rollback().await.unwrap();
    held.rollback().await.unwrap();
    assert_eq!(observed(&mut reader, &feed).await, expected);

    let mut tx = down.begin().await.unwrap();
    lock(&mut tx, &feed, 20).await.unwrap();
    progress(&mut tx, &feed, &catalog, 40).await.unwrap();
    tx.commit().await.unwrap();
    for ts in expected.values_mut().filter(|ts| **ts == 20) {
        *ts = 40;
    }
    assert_eq!(observed(&mut reader, &feed).await, expected);

    catalog.tables.clear();
    let mut tx = down.begin().await.unwrap();
    lock(&mut tx, &feed, 40).await.unwrap();
    progress(&mut tx, &feed, &catalog, 50).await.unwrap();
    tx.commit().await.unwrap();
    *expected.get_mut(&feed).unwrap() = 50;
    assert_eq!(observed(&mut reader, &feed).await, expected);
    sqlx::query("DELETE FROM tidb_cdc.checkpoints WHERE LEFT(feed,?)=?")
        .bind(feed.len() as u64)
        .bind(&feed)
        .execute(&mut down)
        .await
        .unwrap();
    if let Some(path) = std::env::var_os("BATCH_PROGRESS_PROOF") {
        std::fs::write(
            path,
            serde_json::to_vec_pretty(&json!({
                "completed":true,"version":version,"members":LAST_KEY,"missing_member":129,
                "findings":["uncommitted batches stay invisible","only exact member keys advance",
                    "last-batch lock timeout rolls back every checkpoint","retry commits all members",
                    "empty catalog advances only its root"],"lock_error":number,
            }))
            .unwrap(),
        )
        .unwrap();
    }
}
