use super::*;

fn scan(db: &Database, view: &mut View<'_>) -> Vec<(Slice, Slice)> {
    db.range(view, b"b".to_vec()..b"f".to_vec())
        .unwrap()
        .collect::<Result<_>>()
        .unwrap()
}

#[tokio::test]
async fn transaction_overlay_preserves_order_and_committed_snapshots() {
    let path = std::env::temp_dir().join(format!("sorter-storage-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir(&path).unwrap();
    let db = Database::open(&path, 4 << 20, 16 << 20).unwrap();
    let budget = 16 << 20;

    let mut tx = db.begin(Usage::default()).unwrap();
    for key in [b"b", b"d", b"f"] {
        db.put(&mut tx, key.to_vec(), key.to_vec(), budget).unwrap();
    }
    let usage = db.commit(tx).await.unwrap();
    let mut previous = db.view(None).unwrap();
    let mut tx = db.begin(usage).unwrap();
    db.remove(&mut tx, b"b".to_vec()).unwrap();
    for (key, value) in [(b"c", b"c"), (b"d", b"x"), (b"e", b"e")] {
        db.put(&mut tx, key.to_vec(), value.to_vec(), budget)
            .unwrap();
    }
    let old: Vec<(Slice, Slice)> = vec![
        (b"b".as_slice().into(), b"b".as_slice().into()),
        (b"d".as_slice().into(), b"d".as_slice().into()),
    ];
    let new: Vec<(Slice, Slice)> = vec![
        (b"c".as_slice().into(), b"c".as_slice().into()),
        (b"d".as_slice().into(), b"x".as_slice().into()),
        (b"e".as_slice().into(), b"e".as_slice().into()),
    ];
    {
        let mut pending = db.view(Some(&mut tx)).unwrap();
        assert_eq!(db.get(&mut pending, b"b").unwrap(), None);
        assert_eq!(
            db.get(&mut pending, b"d").unwrap().as_deref(),
            Some(b"x".as_slice())
        );
        assert_eq!(scan(&db, &mut pending), new);
        assert_eq!(scan(&db, &mut db.view(None).unwrap()), old);
    }
    let usage = db.commit(tx).await.unwrap();
    assert_eq!(scan(&db, &mut previous), old);
    assert_eq!(scan(&db, &mut db.view(None).unwrap()), new);

    let mut discarded = db.begin(usage).unwrap();
    db.remove(&mut discarded, b"e".to_vec()).unwrap();
    drop(discarded);
    assert_eq!(scan(&db, &mut db.view(None).unwrap()), new);
    drop(previous);
    drop(db);
    std::fs::remove_dir_all(path).unwrap();
}
