use super::*;
use sqlx::Connection;

async fn timestamp(pd: &mut Pd) -> u64 {
    let (physical, logical) = pd.tso().await.unwrap();
    ((physical as u64) << 18) | logical as u64
}

async fn drain(
    puller: &mut Puller,
    control: &mut crate::worker::Control,
    target: u64,
) -> Vec<cdcpb::event::Row> {
    tokio::time::timeout(Duration::from_secs(30), async {
        while puller.next(control).await.unwrap().unwrap() < target {}
    })
    .await
    .unwrap();
    let mut rows = Vec::new();
    while let Some(ts) = puller.pipeline.store.first(target).await.unwrap() {
        let batch = puller.pipeline.store.batch(ts, &[], None).await.unwrap();
        assert!(!batch.is_empty());
        rows.extend(batch);
        puller.pipeline.acknowledge(ts).await.unwrap();
    }
    puller.pipeline.acknowledge(target).await.unwrap();
    rows
}

fn keys(table: &Table, ids: &[i64]) -> Vec<Vec<u8>> {
    ids.iter()
        .map(|id| {
            [
                table.prefix.clone(),
                ((*id as u64) ^ (1 << 63)).to_be_bytes().to_vec(),
            ]
            .concat()
        })
        .collect()
}

fn check_rows(rows: &[cdcpb::event::Row], expected: &[Vec<u8>], span: &Span) {
    assert!(rows.iter().all(|r| span.contains(&r.key)));
    let mut actual = rows.iter().map(|r| r.key.clone()).collect::<Vec<_>>();
    actual.sort();
    assert_eq!(actual, expected);
}

#[tokio::test]
#[ignore = "requires a real TiDB/TiKV source and LOGICAL_SPAN_WORKDIR"]
async fn independently_owned_logical_ranges_on_real_tikv() {
    let root = std::path::PathBuf::from(std::env::var("LOGICAL_SPAN_WORKDIR").unwrap());
    assert!(
        !root.exists(),
        "preserve every earlier run: {}",
        root.display()
    );
    std::fs::create_dir_all(&root).unwrap();
    let receipt = root.join("verification.json");
    std::fs::write(&receipt, "{\"completed\":false}\n").unwrap();
    let mut pd = Pd::connect(&std::env::var("LOGICAL_SPAN_PD").unwrap())
        .await
        .unwrap();
    let mut up = sqlx::MySqlConnection::connect(&std::env::var("LOGICAL_SPAN_UPSTREAM").unwrap())
        .await
        .unwrap();
    let db = format!("logical_span_{}", uuid::Uuid::new_v4().simple());
    sqlx::query(&format!("CREATE DATABASE {db}"))
        .execute(&mut up)
        .await
        .unwrap();
    sqlx::query(&format!("CREATE TABLE {db}.t(id INT PRIMARY KEY, v INT)"))
        .execute(&mut up)
        .await
        .unwrap();
    let table = Table::load(
        &reqwest::Client::new(),
        &format!(
            "{}/schema/{db}/t",
            std::env::var("LOGICAL_SPAN_STATUS")
                .unwrap()
                .trim_end_matches('/')
        ),
        &db,
        "t",
    )
    .await
    .unwrap();
    let (start, end) = table.spans().remove(0);
    let middle = crate::codec::comparable(&keys(&table, &[3]).remove(0));
    let left_span = Span {
        table_id: table.physical[0],
        start: start.clone(),
        end: middle.clone(),
    };
    let right_span = Span {
        table_id: table.physical[0],
        start: middle,
        end: end.clone(),
    };
    let checkpoint = timestamp(&mut pd).await;
    sqlx::query(&format!(
        "INSERT INTO {db}.t VALUES(1,10),(2,20),(3,30),(4,40)"
    ))
    .execute(&mut up)
    .await
    .unwrap();
    let initial = timestamp(&mut pd).await;
    let (_left_stop, mut left_control) = crate::worker::Control::new(String::new());
    let (_right_stop, mut right_control) = crate::worker::Control::new(String::new());
    left_control.sorter_dir = root.join("left-first");
    right_control.sorter_dir = root.join("right");
    let mut left = Puller::connect_selection(
        &mut pd,
        &[&table],
        checkpoint,
        true,
        "logical-live",
        &left_control,
        Some(left_span.clone()),
    )
    .await
    .unwrap();
    let mut right = Puller::connect_selection(
        &mut pd,
        &[&table],
        checkpoint,
        true,
        "logical-live",
        &right_control,
        Some(right_span.clone()),
    )
    .await
    .unwrap();
    let shared = left
        .subscriptions
        .keys()
        .filter(|id| right.subscriptions.contains_key(id))
        .copied()
        .collect::<Vec<_>>();
    assert!(
        !shared.is_empty(),
        "this probe must exercise two streams sharing a physical Region"
    );
    let left_rows = drain(&mut left, &mut left_control, initial).await;
    let right_rows = drain(&mut right, &mut right_control, initial).await;
    check_rows(&left_rows, &keys(&table, &[1, 2]), &left_span);
    check_rows(&right_rows, &keys(&table, &[3, 4]), &right_span);
    println!("PASS: independent initial scans share actual TiKV regions {shared:?}");
    drop(left);
    // Reopen from an acknowledged native/pending prefix ahead of the root.
    // The old initial rows must not be emitted again by the new span owner.
    left_control.sorter_dir = root.join("left-restarted");
    left_control
        .recovery
        .positions
        .entry(table.physical[0])
        .or_default()
        .ts = initial;
    sqlx::query(&format!("UPDATE {db}.t SET v=v+1"))
        .execute(&mut up)
        .await
        .unwrap();
    let updated = timestamp(&mut pd).await;
    let mut left = Puller::connect_selection(
        &mut pd,
        &[&table],
        checkpoint,
        true,
        "logical-live",
        &left_control,
        Some(left_span.clone()),
    )
    .await
    .unwrap();
    assert!(left
        .subscriptions
        .values()
        .all(|s| s.request.checkpoint_ts == initial));
    let left_rows = drain(&mut left, &mut left_control, updated).await;
    let right_rows = drain(&mut right, &mut right_control, updated).await;
    check_rows(&left_rows, &keys(&table, &[1, 2]), &left_span);
    check_rows(&right_rows, &keys(&table, &[3, 4]), &right_span);
    assert!(left_rows
        .iter()
        .chain(&right_rows)
        .all(|r| !r.old_value.is_empty() && r.commit_ts > initial));
    assert_eq!(left_rows[0].commit_ts, right_rows[0].commit_ts);
    println!("PASS: a new range owner starts at the acknowledged prefix; sibling updates keep their preimages and shared transaction TSO");
    sqlx::query(&format!("SPLIT TABLE {db}.t BY (2),(4)"))
        .execute(&mut up)
        .await
        .unwrap();
    assert!(pd.regions_for_span(start, end).await.unwrap().len() >= 3);
    sqlx::query(&format!("UPDATE {db}.t SET v=v+1"))
        .execute(&mut up)
        .await
        .unwrap();
    let split = timestamp(&mut pd).await;
    let left_rows = drain(&mut left, &mut left_control, split).await;
    let right_rows = drain(&mut right, &mut right_control, split).await;
    check_rows(&left_rows, &keys(&table, &[1, 2]), &left_span);
    check_rows(&right_rows, &keys(&table, &[3, 4]), &right_span);
    for (puller, span) in [(&left, &left_span), (&right, &right_span)] {
        assert!(puller
            .subscriptions
            .values()
            .all(|s| span.start <= s.request.start_key && s.request.end_key <= span.end));
    }
    println!("PASS: physical Region splitting keeps both logical subscriptions inside their own key bounds");
    drop(left);
    sqlx::query(&format!("INSERT INTO {db}.t VALUES(5,50)"))
        .execute(&mut up)
        .await
        .unwrap();
    let closed = timestamp(&mut pd).await;
    let right_rows = drain(&mut right, &mut right_control, closed).await;
    check_rows(&right_rows, &keys(&table, &[5]), &right_span);
    println!("PASS: closing one logical owner leaves the sibling's actual TiKV stream live");
    drop(right);
    sqlx::query(&format!("DROP DATABASE {db}"))
        .execute(&mut up)
        .await
        .unwrap();
    up.close().await.unwrap();
    let value = serde_json::json!({"completed":true,"real_tikv":true,"shared_initial_regions":shared,
        "checkpoint":checkpoint,"acknowledged_prefix":initial,"updated":updated,"physical_split":split,
        "sibling_after_close":closed,"left_span":left_span,"right_span":right_span,"checks":4,
        "scope":"independent bounded source subscriptions; does not qualify split/merge scheduling or independent sink ownership"});
    std::fs::write(receipt, serde_json::to_vec_pretty(&value).unwrap()).unwrap();
}
