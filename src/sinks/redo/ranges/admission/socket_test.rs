use super::*;
use sqlx::Connection;
use std::collections::BTreeSet;
use std::time::Duration;

async fn ids(down: &mut MySqlConnection) -> BTreeSet<u64> {
    sqlx::query_scalar(
        "SELECT CAST(ID AS UNSIGNED) FROM information_schema.PROCESSLIST WHERE USER='root'",
    )
    .fetch_all(down)
    .await
    .unwrap()
    .into_iter()
    .collect()
}
async fn id(down: &mut MySqlConnection) -> u64 {
    sqlx::query_scalar("SELECT CONNECTION_ID()")
        .fetch_one(down)
        .await
        .unwrap()
}
async fn fixture() -> (String, String, String, MySqlConnection, MySqlConnection) {
    let url = std::env::var("ADMISSION_TEST_TARGET").unwrap();
    let mut root = crate::sql_sink::connect(&url).await.unwrap();
    crate::worker::metadata(&mut root).await.unwrap();
    let archive = uuid::Uuid::new_v4().to_string();
    start(&mut root, &archive).await.unwrap();
    let token = token(&mut root, &archive).await.unwrap();
    let down = crate::sql_sink::connect(&url).await.unwrap();
    (url, archive, token, root, down)
}
async fn single_socket(down: &mut MySqlConnection, before: &BTreeSet<u64>) -> Option<u64> {
    // A closed previous request may remain in PROCESSLIST briefly. A reusable
    // probe is idle, and retains the same ID after this observation window.
    tokio::time::sleep(Duration::from_millis(50)).await;
    let after = ids(down).await;
    let added = after.difference(before).copied().collect::<Vec<_>>();
    match added.as_slice() {
        [] => None,
        [value] => Some(*value),
        _ => panic!("unexpected private test connections: {added:?}"),
    }
}
async fn clear(down: &mut MySqlConnection, archive: &str, token: &str) {
    sqlx::query("DELETE FROM tidb_cdc.redo_range_roots WHERE id=? OR id=?")
        .bind(archive)
        .bind(format!("probe-{token}"))
        .execute(down)
        .await
        .unwrap();
}

#[tokio::test]
#[ignore = "requires isolated ADMISSION_TEST_TARGET real TiDB"]
async fn probe_socket_serial_checks_reuse_transport_and_reject_a_dead_root() {
    let (url, archive, token, root, mut down) = fixture().await;
    let before = ids(&mut down).await;
    let probes = Probes::default();
    let mut sockets = Vec::new();
    for _ in 0..3 {
        probes.alive(&mut down, &token, &url).await.unwrap();
        sockets.push(single_socket(&mut down, &before).await);
    }
    root.close().await.unwrap();
    let dead = probes.alive(&mut down, &token, &url).await.unwrap_err();
    assert!(format!("{dead:#}").contains("root session has ended"));
    clear(&mut down, &archive, &token).await;
    println!(
        "PROBE_SOCKET_RESULT {}",
        serde_json::json!({"case":"serial","sockets":sockets,"dead_root_rejected":true})
    );
    assert!(
        sockets[0].is_some() && sockets.iter().all(|value| *value == sockets[0]),
        "serial probes must reuse one idle physical witness socket: {sockets:?}"
    );
}

#[tokio::test]
#[ignore = "requires isolated ADMISSION_TEST_TARGET real TiDB"]
async fn probe_socket_broken_transport_is_discarded_before_retry() {
    let (url, archive, token, root, mut down) = fixture().await;
    let before = ids(&mut down).await;
    let probes = Probes::default();
    probes.alive(&mut down, &token, &url).await.unwrap();
    let socket = single_socket(&mut down, &before)
        .await
        .expect("successful witness must retain its physical socket");
    sqlx::query(&format!("KILL TIDB CONNECTION {socket}"))
        .execute(&mut down)
        .await
        .unwrap();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while ids(&mut down).await.contains(&socket) {
        assert!(tokio::time::Instant::now() < deadline);
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(
        probes.alive(&mut down, &token, &url).await.is_err(),
        "broken cached transport cannot acknowledge a fresh probe"
    );
    probes.alive(&mut down, &token, &url).await.unwrap();
    let replacement = single_socket(&mut down, &before)
        .await
        .expect("retry should retain a replacement socket");
    assert_ne!(socket, replacement);
    root.close().await.unwrap();
    assert!(probes.alive(&mut down, &token, &url).await.is_err());
    clear(&mut down, &archive, &token).await;
    println!(
        "PROBE_SOCKET_RESULT {}",
        serde_json::json!({"case":"broken","socket":socket,"replacement":replacement,"failure_rechecked":true,"dead_root_rejected":true})
    );
}

#[tokio::test]
#[ignore = "requires isolated ADMISSION_TEST_TARGET real TiDB"]
async fn probe_socket_cancelled_lock_wait_cannot_return_an_unread_socket() {
    let (url, archive, token, root, mut down) = fixture().await;
    let mut blocker = crate::sql_sink::connect(&url).await.unwrap();
    let mut requester = crate::sql_sink::connect(&url).await.unwrap();
    let before = ids(&mut down).await;
    let probes = Arc::new(Probes::default());
    probes.alive(&mut down, &token, &url).await.unwrap();
    let socket = single_socket(&mut down, &before)
        .await
        .expect("successful witness must retain its physical socket");
    let blocker_id = id(&mut blocker).await;
    let gate = format!("ticdc-redo-probe-{token}");
    lock(&mut blocker, &gate).await.unwrap();
    let task = {
        let probes = probes.clone();
        let token = token.clone();
        let url = url.clone();
        tokio::spawn(async move { probes.alive(&mut requester, &token, &url).await })
    };
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let info: Option<Option<String>> = sqlx::query_scalar(
            "SELECT CAST(INFO AS CHAR) FROM information_schema.PROCESSLIST WHERE ID=?",
        )
        .bind(socket)
        .fetch_optional(&mut down)
        .await
        .unwrap();
        if info
            .flatten()
            .is_some_and(|value| value.contains("GET_LOCK"))
        {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "probe never reached the held advisory gate"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
    assert_eq!(
        id(&mut blocker).await,
        blocker_id,
        "the external lock holder must remain alive"
    );
    let acquired: Option<i64> = sqlx::query_scalar("SELECT GET_LOCK(?,0)")
        .bind(&gate)
        .fetch_one(&mut down)
        .await
        .unwrap();
    assert_eq!(
        acquired,
        Some(0),
        "cancellation must not release the external holder's gate"
    );
    release(&mut blocker, &gate).await.unwrap();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(12);
    while ids(&mut down).await.contains(&socket) {
        assert!(
            tokio::time::Instant::now() < deadline,
            "cancelled witness socket still active"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    probes.alive(&mut down, &token, &url).await.unwrap();
    let replacement = single_socket(&mut down, &before)
        .await
        .expect("retry should retain a replacement socket");
    assert_ne!(socket, replacement);
    root.close().await.unwrap();
    assert!(probes.alive(&mut down, &token, &url).await.is_err());
    clear(&mut down, &archive, &token).await;
    println!(
        "PROBE_SOCKET_RESULT {}",
        serde_json::json!({"case":"cancelled","socket":socket,"replacement":replacement,"actual_lock_wait_observed":true,"holder_preserved":true,"dead_root_rejected":true})
    );
}

#[tokio::test]
#[ignore = "requires isolated ADMISSION_TEST_TARGET real TiDB"]
async fn probe_socket_cache_keeps_root_generation_and_complete_uri_separate() {
    let (url, archive, token, root, mut down) = fixture().await;
    let mut other_root = crate::sql_sink::connect(&url).await.unwrap();
    let other_archive = uuid::Uuid::new_v4().to_string();
    start(&mut other_root, &other_archive).await.unwrap();
    let other_token = super::token(&mut other_root, &other_archive).await.unwrap();
    let before = ids(&mut down).await;
    let mut uri = reqwest::Url::parse(&url).unwrap();
    uri.query_pairs_mut().append_pair("time-zone", "UTC");
    let other_url = uri.to_string();
    let probes = Probes::default();
    for (token, url) in [(&token, &url), (&token, &other_url), (&other_token, &url)] {
        probes.alive(&mut down, token, url).await.unwrap();
    }
    let sockets = ids(&mut down)
        .await
        .difference(&before)
        .copied()
        .collect::<BTreeSet<_>>();
    for (token, url) in [(&token, &url), (&token, &other_url), (&other_token, &url)] {
        probes.alive(&mut down, token, url).await.unwrap();
    }
    let reused = ids(&mut down)
        .await
        .difference(&before)
        .copied()
        .collect::<BTreeSet<_>>();
    root.close().await.unwrap();
    assert!(probes.alive(&mut down, &token, &url).await.is_err());
    assert!(probes.alive(&mut down, &token, &other_url).await.is_err());
    probes.alive(&mut down, &other_token, &url).await.unwrap();
    other_root.close().await.unwrap();
    assert!(probes.alive(&mut down, &other_token, &url).await.is_err());
    clear(&mut down, &archive, &token).await;
    clear(&mut down, &other_archive, &other_token).await;
    println!(
        "PROBE_SOCKET_RESULT {}",
        serde_json::json!({"case":"keys","sockets":sockets,"reused":reused,"root_generations_isolated":true})
    );
    assert_eq!(
        sockets.len(),
        3,
        "each complete URI/root generation needs an independent retained witness socket"
    );
    assert_eq!(sockets, reused);
}
