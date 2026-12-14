use crate::sorter::{Spec, Store};
use sqlx::{Connection, SqliteConnection};
use std::{collections::BTreeMap, path::PathBuf};

async fn store() -> (PathBuf, Store) {
    let root = std::env::temp_dir().join(format!("lsm-parallel-heads-{}", uuid::Uuid::new_v4()));
    let store = Store::open(&root, "heads", Spec::default(), Default::default())
        .await
        .unwrap();
    (root, store)
}

async fn memory() -> SqliteConnection {
    SqliteConnection::connect("sqlite::memory:").await.unwrap()
}

async fn old_replace(db: &mut SqliteConnection, key: &[u8], ts: u64) -> Option<u64> {
    let previous: Option<Vec<u8>> = sqlx::query_scalar("SELECT ts FROM parallel_heads WHERE h=?")
        .bind(key)
        .fetch_optional(&mut *db)
        .await
        .unwrap();
    sqlx::query(
        "INSERT INTO parallel_heads(h,ts) VALUES(?,?) ON CONFLICT(h) DO UPDATE SET ts=excluded.ts",
    )
    .bind(key)
    .bind(crate::sorter::stamp(ts))
    .execute(db)
    .await
    .unwrap();
    previous.map(|bytes| crate::sorter::timestamp(&bytes).unwrap())
}

#[tokio::test]
async fn atomic_predecessors_match_two_statement_sql_and_independent_model_through_cleanup() {
    let (root, mut db) = store().await;
    let mut old = memory().await;
    sqlx::query("CREATE TABLE parallel_heads(h BLOB PRIMARY KEY,ts BLOB NOT NULL) WITHOUT ROWID")
        .execute(&mut old)
        .await
        .unwrap();
    let mut model = BTreeMap::new();
    let mut random = 0x12345678u64;
    for index in 0..1200u64 {
        random ^= random << 13;
        random ^= random >> 7;
        random ^= random << 17;
        let key = (random % 47).to_be_bytes();
        let ts = 10 + index / 3;
        let expected = model.insert(key, ts);
        let previous = db.replace_head(&key, ts).await.unwrap();
        assert_eq!(previous, expected);
        assert_eq!(previous, old_replace(&mut old, &key, ts).await);
        let checkpoint = ts.saturating_sub(9);
        assert_eq!(
            previous.filter(|p| *p != ts && *p > checkpoint),
            expected.filter(|p| *p != ts && *p > checkpoint)
        );
        if index % 19 == 0 {
            let done = ts.saturating_sub(4);
            db.remove_heads(done).await.unwrap();
            sqlx::query("DELETE FROM parallel_heads WHERE ts=?")
                .bind(crate::sorter::stamp(done))
                .execute(&mut old)
                .await
                .unwrap();
            model.retain(|_, value| *value != done);
        }
    }
    for (key, ts) in model {
        assert_eq!(db.replace_head(&key, ts).await.unwrap(), Some(ts));
    }
    drop(db);
    std::fs::remove_dir_all(root).unwrap();
}

#[tokio::test]
async fn resetting_parallel_heads_keeps_pending_source_events() {
    let (root, mut store) = store().await;
    let row = crate::cdcpb::event::Row {
        key: b"row".to_vec(),
        value: b"retained".to_vec(),
        commit_ts: 20,
        ..Default::default()
    };
    store.committed(&row).await.unwrap();
    assert_eq!(store.replace_head(b"old", 20).await.unwrap(), None);
    for _ in 0..2 {
        store.reset_heads().await.unwrap();
        assert_eq!(store.batch(20, &[], None).await.unwrap(), vec![row.clone()]);
        assert_eq!(store.replace_head(b"old", u64::MAX).await.unwrap(), None);
        assert_eq!(
            store.replace_head(b"old", u64::MAX).await.unwrap(),
            Some(u64::MAX)
        );
    }
    drop(store);
    std::fs::remove_dir_all(root).unwrap();
}
