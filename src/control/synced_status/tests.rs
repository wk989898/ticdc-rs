use super::*;
use sqlx::{Connection, Executor};
use std::time::Duration;

#[tokio::test]
#[ignore = "requires a disposable SQL target through SYNCED_WITNESS_TEST_TARGET"]
async fn real_activity_witness_is_atomic_monotonic_and_does_not_serialize_writers() {
    let uri = std::env::var("SYNCED_WITNESS_TEST_TARGET").unwrap();
    let mut down = crate::sql_sink::connect(&uri).await.unwrap();
    crate::worker::metadata(&mut down).await.unwrap();
    let feed = format!("synced-witness-{}", uuid::Uuid::new_v4());
    let table = format!("tidb_cdc.synced_probe_{}", uuid::Uuid::new_v4().simple());
    down.execute(format!("CREATE TABLE {table}(id INT PRIMARY KEY)").as_str())
        .await
        .unwrap();
    assert_eq!(last(&mut down, &feed).await.unwrap(), 0);
    record(&mut down, &feed, "idle", 0).await.unwrap();
    let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM tidb_cdc.synced_status WHERE feed=?")
        .bind(&feed)
        .fetch_one(&mut down)
        .await
        .unwrap();
    assert_eq!(count, 0, "idle progress must not invent a delivered event");

    let mut tx = down.begin().await.unwrap();
    tx.execute(format!("INSERT INTO {table} VALUES(1)").as_str())
        .await
        .unwrap();
    record(&mut tx, &feed, "writer-1", 20).await.unwrap();
    tx.rollback().await.unwrap();
    assert_eq!(last(&mut down, &feed).await.unwrap(), 0);
    let count: i64 = sqlx::query_scalar(&format!("SELECT COUNT(*) FROM {table}"))
        .fetch_one(&mut down)
        .await
        .unwrap();
    assert_eq!(count, 0, "data and activity must roll back together");

    let mut tx = down.begin().await.unwrap();
    tx.execute(format!("INSERT INTO {table} VALUES(1)").as_str())
        .await
        .unwrap();
    record(&mut tx, &feed, "writer-1", 20).await.unwrap();
    tx.commit().await.unwrap();
    down.close().await.unwrap();
    let mut down = crate::sql_sink::connect(&uri).await.unwrap();
    assert_eq!(
        last(&mut down, &feed).await.unwrap(),
        20,
        "fresh connections recover committed activity"
    );
    record(&mut down, &feed, "writer-1", 10).await.unwrap();
    record(&mut down, &feed, "writer-2", 15).await.unwrap();
    record(&mut down, &format!("{feed}x"), "writer-3", 1000)
        .await
        .unwrap();
    assert_eq!(
        last(&mut down, &feed).await.unwrap(),
        20,
        "late ACKs and feed-name prefixes cannot move activity"
    );
    let child = format!("{feed}/table/37");
    record(&mut down, &child, "span/a", 30).await.unwrap();
    assert_eq!(last(&mut down, &feed).await.unwrap(), 30);

    let mut peer = crate::sql_sink::connect(&uri).await.unwrap();
    let new_feed = format!("{feed}-first-inserts");
    let mut first = down.begin().await.unwrap();
    record(&mut first, &new_feed, "first-a", 100).await.unwrap();
    let mut next = peer.begin().await.unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        record(&mut next, &new_feed, "first-b", 200).await.unwrap();
        next.commit().await.unwrap();
    })
    .await
    .expect("first inserts for independent writers must not share a lock");
    first.rollback().await.unwrap();
    assert_eq!(last(&mut down, &new_feed).await.unwrap(), 200);

    let mut held = down.begin().await.unwrap();
    record(&mut held, &feed, "writer-1", 40).await.unwrap();
    let mut other = peer.begin().await.unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        record(&mut other, &feed, "writer-2", 50).await.unwrap();
        other.commit().await.unwrap();
    })
    .await
    .expect("an unrelated writer must commit while writer-1's witness is locked");
    held.rollback().await.unwrap();
    assert_eq!(last(&mut down, &feed).await.unwrap(), 50);

    // Native WriteBlockEvent calls PostFlush after an asynchronous index is
    // accepted. Building that index later is not a second sink event.
    sqlx::query("INSERT INTO tidb_cdc.ddl_jobs(feed,ts,query_hash,query_text,db_name,table_name,job_floor,session_id,index_names,submitted,done) VALUES(?,70,REPEAT('a',32),'ALTER TABLE t ADD INDEX i(id)','test','t',0,0,'[]',TRUE,FALSE)")
        .bind(&feed).execute(&mut down).await.unwrap();
    assert_eq!(last(&mut down, &feed).await.unwrap(), 50);
    record_ddl(&mut down, &feed, 70).await.unwrap();
    assert_eq!(last(&mut down, &feed).await.unwrap(), 70);
    sqlx::query("UPDATE tidb_cdc.ddl_jobs SET done=TRUE WHERE feed=? AND ts=70")
        .bind(&feed)
        .execute(&mut down)
        .await
        .unwrap();
    assert_eq!(last(&mut down, &feed).await.unwrap(), 70);
    record_ddl(&mut down, &feed, 80).await.unwrap();
    assert_eq!(last(&mut down, &feed).await.unwrap(), 80);

    // Keep the fixture's durable rows until its target is archived by the
    // driver; they are evidence for both commit and rollback observations.
    println!(
        "SYNCED_WITNESS_RECEIPT {}",
        serde_json::json!({
            "feed":feed,"table":table,"last_synced_tso":80,
            "checks":["idle-zero","rollback-data-and-witness","commit-and-reconnect","monotonic-late-ack","exact-feed-prefix","child-aggregation","independent-writer-locks","independent-first-inserts","async-ddl-accepted-postflush","async-job-completion-is-not-another-event","synchronous-ddl-completion"]
        })
    );
}
