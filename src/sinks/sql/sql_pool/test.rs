use super::*;

#[test]
fn global_lru_retains_transaction_references_and_promotes_hits() {
    let mut cache = Cache {
        entries: BTreeMap::new(),
        order: BTreeMap::new(),
        clock: 0,
        capacity: 2,
    };
    let entry = |sql: &str| {
        Arc::new(Statement {
            sql: sql.into(),
            bindings: Mutex::default(),
        })
    };
    let first = entry("first");
    let weak = Arc::downgrade(&first);
    cache.insert(first.clone());
    cache.insert(entry("second"));
    assert!(cache.get("first").is_some());
    cache.insert(entry("third"));
    assert!(cache.get("second").is_none());
    cache.evict();
    assert!(cache.get("first").is_none());
    assert!(
        weak.upgrade().is_some(),
        "transaction must retain an evicted entry"
    );
    drop(first);
    assert!(weak.upgrade().is_none());
    cache.clock = u64::MAX;
    cache.insert(entry("fourth"));
    assert!(cache.get("third").is_some());
    assert!(cache.get("fourth").is_some());
}

async fn execute(
    pool: &Arc<Pool>,
    down: &mut MySqlConnection,
    query: &str,
    id: i64,
    budget: std::time::Duration,
    cached: bool,
    refs: &mut Vec<Arc<Statement>>,
) -> anyhow::Result<u64> {
    crate::sql_transport::Command::pool_probe(query, id)
        .sequence(down, cached, budget, Some(pool), refs)
        .await
}

#[tokio::test]
#[ignore = "requires owned real SQL target and pool observer via SQL_POOL_TARGET/CONTROL/PROOF"]
async fn real_native_statement_lifetimes() {
    use sqlx::Executor;
    use std::{
        path::PathBuf,
        time::{Duration, Instant},
    };
    let base = std::env::var("SQL_POOL_TARGET").unwrap();
    let control = PathBuf::from(std::env::var("SQL_POOL_CONTROL").unwrap());
    let proof = PathBuf::from(std::env::var("SQL_POOL_PROOF").unwrap());
    let mut uri = reqwest::Url::parse(&base).unwrap();
    uri.query_pairs_mut()
        .append_pair("worker-count", "1")
        .append_pair("read-timeout", "3s")
        .append_pair("write-timeout", "3s");
    let uri = crate::sql_sink::connection_uri(uri.as_str()).unwrap();
    let mut admin = crate::sql_sink::connect(&uri).await.unwrap();
    for query in [
        "CREATE DATABASE ticdc_rs_pool_rust",
        "CREATE TABLE ticdc_rs_pool_rust.probe(id BIGINT PRIMARY KEY)",
    ] {
        (&mut admin).execute(query).await.unwrap();
    }
    let mut next_id = 1000;
    let mut proofs = Vec::new();
    for name in [
        "cached_reuse",
        "cache_disabled",
        "first_prepare_expired",
        "tx_prepare_expired",
        "saturated_prepare_expired",
        "lru_eviction",
        "independent_control_pool",
    ] {
        let pool = Pool::new(&uri, 2, if name == "lru_eviction" { 1 } else { 16384 }).unwrap();
        let delay = match name {
            "first_prepare_expired" => 1,
            "tx_prepare_expired" => 2,
            _ => 0,
        };
        std::fs::write(&control, serde_json::to_vec(&serde_json::json!({"phase":name,"match":format!("pool-{name}"),"delay_prepare_index":delay,"delay_ms":160})).unwrap()).unwrap();
        let mut blocker = if matches!(
            name,
            "saturated_prepare_expired" | "independent_control_pool"
        ) {
            Some(pool.take().await.unwrap())
        } else {
            None
        };
        let mut connection = pool.take().await.unwrap();
        let mut tx = connection.begin().await.unwrap();
        let tx_id: u64 = sqlx::query_scalar("SELECT CONNECTION_ID()")
            .fetch_one(&mut *tx)
            .await
            .unwrap();
        let before_waits = pool.waits.load(Ordering::Relaxed);
        let expired = matches!(
            name,
            "first_prepare_expired" | "tx_prepare_expired" | "saturated_prepare_expired"
        );
        let budget = Duration::from_millis(if expired { 40 } else { 2000 });
        let query = format!("INSERT /*pool-{name}*/ INTO ticdc_rs_pool_rust.probe VALUES (?)");
        let mut refs = Vec::new();
        let started = Instant::now();
        next_id += 1;
        let mut blocked = false;
        let result = if name == "saturated_prepare_expired" {
            let operation = execute(&pool, &mut tx, &query, next_id, budget, true, &mut refs);
            tokio::pin!(operation);
            tokio::select! {
                value = &mut operation => panic!("Prepare finished while pool is saturated: {value:?}"),
                _ = tokio::time::sleep(Duration::from_millis(160)) => { blocked = true; }
            }
            blocker.take().unwrap().release().await.unwrap();
            operation.await
        } else if name == "independent_control_pool" {
            let control_pool = Pool::new(&uri, 4, 16384).unwrap();
            let mut control = control_pool.take().await.unwrap();
            let row = tokio::time::timeout(
                Duration::from_secs(1),
                (&mut *control).fetch_one("SELECT /*pool-independent_control_pool*/ 1"),
            )
            .await
            .unwrap()
            .unwrap();
            assert_eq!(sqlx::Row::get::<i64, _>(&row, 0), 1);
            control.release().await.unwrap();
            control_pool.close().await.unwrap();
            Ok(0)
        } else {
            let first = execute(
                &pool,
                &mut tx,
                &query,
                next_id,
                budget,
                name != "cache_disabled",
                &mut refs,
            )
            .await;
            if first.is_ok() && matches!(name, "cached_reuse" | "lru_eviction") {
                next_id += 1;
                let second = if name == "lru_eviction" {
                    "INSERT /*pool-lru_eviction-second*/ INTO ticdc_rs_pool_rust.probe VALUES (?)"
                } else {
                    &query
                };
                execute(&pool, &mut tx, second, next_id, budget, true, &mut refs).await
            } else {
                first
            }
        };
        let elapsed = started.elapsed();
        assert_eq!(result.is_err(), expired, "{name}: {result:?}");
        if expired {
            assert!(
                crate::sql_timeout::terminal(result.as_ref().unwrap_err()),
                "{name}: {result:?}"
            );
            assert!(
                elapsed >= Duration::from_millis(140) && elapsed < Duration::from_secs(2),
                "{name}: {elapsed:?}"
            );
            tx.rollback().await.unwrap();
        } else {
            tx.commit().await.unwrap();
        }
        refs.clear();
        pool.flush_idle().await.unwrap();
        connection.release().await.unwrap();
        let mut second_tx_id = 0;
        if name == "cached_reuse" {
            blocker = Some(pool.take().await.unwrap());
            let held: u64 = sqlx::query_scalar("SELECT CONNECTION_ID()")
                .fetch_one(&mut **blocker.as_mut().unwrap())
                .await
                .unwrap();
            assert_eq!(held, tx_id);
            let mut connection = pool.take().await.unwrap();
            let mut tx = connection.begin().await.unwrap();
            second_tx_id = sqlx::query_scalar("SELECT CONNECTION_ID()")
                .fetch_one(&mut *tx)
                .await
                .unwrap();
            assert_ne!(tx_id, second_tx_id);
            next_id += 1;
            execute(&pool, &mut tx, &query, next_id, budget, true, &mut refs)
                .await
                .unwrap();
            tx.commit().await.unwrap();
            refs.clear();
            pool.flush_idle().await.unwrap();
            connection.release().await.unwrap();
        }
        if let Some(connection) = blocker {
            connection.release().await.unwrap();
        }
        let after_waits = pool.waits.load(Ordering::Relaxed);
        if blocked {
            assert!(after_waits > before_waits);
        }
        let mut healthy = pool.take().await.unwrap();
        let value: i64 = sqlx::query_scalar("SELECT 1")
            .fetch_one(&mut *healthy)
            .await
            .unwrap();
        assert_eq!(value, 1);
        healthy.release().await.unwrap();
        let cache_size = pool.cache.lock().unwrap().entries.len();
        pool.close().await.unwrap();
        assert!(pool.cache.lock().unwrap().entries.is_empty());
        proofs.push(serde_json::json!({"name":name,"transaction_connection_id":tx_id,"second_transaction_connection_id":second_tx_id,"elapsed_ns":elapsed.as_nanos(),"expired":expired,"saturation_blocked":blocked,"before":{"WaitCount":before_waits},"after":{"WaitCount":after_waits},"cached_templates_before_close":cache_size,"cache_empty_after_close":true,"pool_healthy_after_expiry":true}));
        println!("PASS: Rust native pool lifecycle {name}");
    }
    // Physical identity, clone lifetime and cancellation use actual connections.
    let guards = Pool::new(&uri, 2, 16384).unwrap();
    let mut first = guards.take().await.unwrap();
    let mut other = guards.take().await.unwrap();
    let waits = guards.waits.load(Ordering::Relaxed);
    assert!(
        tokio::time::timeout(Duration::from_millis(40), guards.take())
            .await
            .is_err()
    );
    assert_eq!(guards.slots.available_permits(), 0);
    assert!(guards.waits.load(Ordering::Relaxed) > waits);
    let mut transport = crate::sql_transport::State::default();
    transport.configure(crate::sql_transport::Spec::parse(&uri).unwrap(), &uri);
    transport.initialize(&mut first).await.unwrap();
    let metadata: i64 = sqlx::query_scalar("SELECT /*pool-metadata_params*/ ?")
        .bind(7_i64)
        .fetch_one(&mut *first)
        .await
        .unwrap();
    assert_eq!(metadata, 7);
    transport.close(&mut first).await.unwrap();
    let binding = first
        .prepare_owned("INSERT /*pool-binding_guards*/ INTO ticdc_rs_pool_rust.probe VALUES (?)")
        .await
        .unwrap();
    let mut args = sqlx::mysql::MySqlArguments::default();
    sqlx::Arguments::add(&mut args, 9999_i64).unwrap();
    assert!(matches!(
        other.execute_owned(&binding, args.clone()).await,
        Err(sqlx::Error::Protocol(_))
    ));
    assert!(matches!(
        first.execute_owned(&binding, Default::default()).await,
        Err(sqlx::Error::Protocol(_))
    ));
    let retained = binding.clone();
    drop(binding);
    first.flush_owned_statement_closes().await.unwrap();
    assert_eq!(
        first
            .execute_owned(&retained, args.clone())
            .await
            .unwrap()
            .rows_affected(),
        1
    );
    drop(retained);
    first.flush_owned_statement_closes().await.unwrap();
    let aborted = first
        .prepare_owned("INSERT /*pool-binding_abort*/ INTO ticdc_rs_pool_rust.probe VALUES (?)")
        .await
        .unwrap();
    first.abort();
    assert!(!aborted.is_connected());
    assert!(matches!(
        first.execute_owned(&aborted, args.clone()).await,
        Err(sqlx::Error::Protocol(_))
    ));
    drop(first);
    let mut replacement = tokio::time::timeout(Duration::from_secs(1), guards.take())
        .await
        .unwrap()
        .unwrap();
    assert!(!aborted.is_for(&replacement));
    assert!(matches!(
        replacement.execute_owned(&aborted, args).await,
        Err(sqlx::Error::Protocol(_))
    ));
    replacement.release().await.unwrap();
    other.release().await.unwrap();
    guards.close().await.unwrap();
    let guard_rows: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM ticdc_rs_pool_rust.probe WHERE id=9999")
            .fetch_one(&mut admin)
            .await
            .unwrap();
    assert_eq!(guard_rows, 1);
    let retries = Pool::new(&uri, 2, 16384).unwrap();
    let (mut original, slot) = retries.take().await.unwrap().into_parts();
    let query = "INSERT /*pool-replacement*/ INTO ticdc_rs_pool_rust.probe VALUES (?)";
    let mut refs = Vec::new();
    let mut tx = original.begin().await.unwrap();
    execute(
        &retries,
        &mut tx,
        query,
        9001,
        Duration::from_secs(2),
        true,
        &mut refs,
    )
    .await
    .unwrap();
    tx.commit().await.unwrap();
    refs.clear();
    retries.flush_idle().await.unwrap();
    original.abort();
    drop(original);
    let mut replacement = retries.replacement().await.unwrap();
    {
        let entry = retries.cache.lock().unwrap().get(query).unwrap();
        assert!(
            entry
                .bindings
                .lock()
                .unwrap()
                .iter()
                .any(|b| b.is_for(&replacement)),
            "reconnection must reuse the idle connection's existing binding"
        );
    }
    let mut tx = replacement.begin().await.unwrap();
    execute(
        &retries,
        &mut tx,
        query,
        9002,
        Duration::from_secs(2),
        true,
        &mut refs,
    )
    .await
    .unwrap();
    tx.commit().await.unwrap();
    refs.clear();
    retries.put(replacement, slot).await.unwrap();
    retries.close().await.unwrap();
    let replacement_rows: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM ticdc_rs_pool_rust.probe WHERE id IN(9001,9002)")
            .fetch_one(&mut admin)
            .await
            .unwrap();
    assert_eq!(replacement_rows, 2);
    let rows: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM ticdc_rs_pool_rust.probe WHERE id<9000")
            .fetch_one(&mut admin)
            .await
            .unwrap();
    assert_eq!(rows, 6);
    admin.close().await.unwrap();
    std::fs::write(
        proof,
        serde_json::to_vec_pretty(
            &serde_json::json!({"completed":true,"proofs":proofs,"committed_rows":rows,"binding_guards":{"parameterized_metadata_uses_text_without_a_statement_binding":true,"wrong_connection_rejected":true,"wrong_argument_count_rejected":true,"retained_clone_executes_until_last_drop":true,"aborted_binding_rejected":true,"replacement_identity_rejected":true,"cancelled_pool_wait_does_not_leak_capacity":true,"reconnection_reuses_idle_prepared_binding":true,"committed_guard_rows":guard_rows}}),
        )
        .unwrap(),
    )
    .unwrap();
}
