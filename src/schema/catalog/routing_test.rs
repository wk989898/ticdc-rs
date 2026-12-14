//! Closed routing admission must not reopen and fence SQL in a retry loop.
use super::*;
use std::sync::atomic::{AtomicUsize, Ordering};

#[tokio::test]
#[ignore = "requires disposable ROUTING_WAIT_TEST_TARGET and real ROUTING_WAIT_TEST_PD"]
async fn closed_routing_waits_before_sql_recovery_and_remains_cancellable() -> Result<()> {
    let url = std::env::var("ROUTING_WAIT_TEST_TARGET")?;
    let endpoint = std::env::var("ROUTING_WAIT_TEST_PD")?;
    let token = uuid::Uuid::new_v4().simple().to_string();
    let (failed, _) = tokio::sync::watch::channel(false);
    let mut presence = crate::presence::Presence::register(
        &endpoint,
        &format!("routing-wait-{token}"),
        "127.0.0.1:1",
        failed,
    )
    .await?;
    ensure!(presence.try_lead().await?, "test owner did not lead");
    let root = presence.authority().context("test owner missing")?;
    let mut pd = crate::source::Pd::connect(&endpoint).await?;
    let feed = format!("{}:managed:{token}:routing", pd.cluster_id);
    let parent = root
        .assign(&feed, b"owner".to_vec(), &root.capture_id)
        .await?;
    let barrier = crate::dispatcher::barrier(&feed);
    parent
        .assign(&barrier, b"true".to_vec(), &root.capture_id)
        .await?;
    let baseline = pd.tso().await?;
    let checkpoint = (baseline.0 as u64) << 18 | baseline.1 as u64;
    pd.protect(&feed, checkpoint).await?;

    // A TCP witness catches even a new SQL handshake. The existing metadata
    // connection is real; only a premature recovery/reconnect reaches here.
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let address = listener.local_addr()?;
    let connections = Arc::new(AtomicUsize::new(0));
    let observed = connections.clone();
    let (shutdown, mut stopping) = tokio::sync::watch::channel(false);
    let acceptor = tokio::spawn(async move {
        loop {
            tokio::select! { biased;
                _ = crate::presence::fenced(&mut stopping) => break,
                accepted = listener.accept() => {
                    let (socket, _) = accepted?;
                    observed.fetch_add(1, Ordering::SeqCst);
                    drop(socket);
                }
            }
        }
        Ok::<_, std::io::Error>(())
    });
    let mut config = Config::from_env()?;
    config.authority = Some(parent.clone());
    config.gc_revision = Some(parent.epoch);
    config.pd = endpoint;
    config.downstream = format!("mysql://root@{address}");
    config.mq = None;
    config.span_sinks = true;
    let fixture: Value =
        serde_json::from_str(include_str!("../../../tests/fixtures/preflight-catalog.json"))?;
    let jobs = Table::from_value(&fixture["tables"][0], "test", "unused_jobs")?;
    let filter = Spec {
        rules: vec!["*.*".into()],
        case_sensitive: false,
    }
    .compile()?;
    let engine = Multi {
        config: config.clone(),
        filter,
        feed: feed.clone(),
        pd: pd.clone(),
        down: crate::sql_sink::connect(&url).await?,
        jobs: jobs.clone(),
        mq: None,
        source_resume: None,
        mq_scheduler: Default::default(),
    };
    let (stop, control) = Control::new(config.upstream.clone());
    control.publish_checkpoint(checkpoint);
    let stats = control.stats.clone();
    let running = tokio::spawn(engine.run(control));
    tokio::time::sleep(Duration::from_millis(400)).await;
    let closed_connections = connections.load(Ordering::SeqCst);
    let stayed_pending = !running.is_finished();
    stop.send_replace(true);
    tokio::time::timeout(Duration::from_secs(3), running).await???;
    ensure!(
        closed_connections == 0 && stayed_pending,
        "closed routing started SQL recovery: {closed_connections}"
    );
    ensure!(
        stats.sink_checkpoint_ts.load(Ordering::Relaxed) == checkpoint,
        "routing wait advanced the sink checkpoint"
    );

    // After the real barrier opens, the same engine must enter its original
    // SQL recovery path. The witness closes this intentionally invalid peer.
    parent
        .assign(&barrier, b"false".to_vec(), &root.capture_id)
        .await?;
    let engine = Multi {
        config: config.clone(),
        filter: Spec {
            rules: vec!["*.*".into()],
            case_sensitive: false,
        }
        .compile()?,
        feed: feed.clone(),
        pd: pd.clone(),
        down: crate::sql_sink::connect(&url).await?,
        jobs,
        mq: None,
        source_resume: None,
        mq_scheduler: Default::default(),
    };
    let (stop, control) = Control::new(config.upstream.clone());
    control.publish_checkpoint(checkpoint);
    let running = tokio::spawn(engine.run(control));
    let resumed = tokio::time::timeout(Duration::from_secs(3), async {
        while connections.load(Ordering::SeqCst) == 0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
    stop.send_replace(true);
    tokio::time::timeout(Duration::from_secs(3), running).await???;
    resumed.context("opening routing did not resume SQL recovery")?;

    // A new feed owner cannot turn an old wait into fresh permission.
    parent
        .assign(&barrier, b"true".to_vec(), &root.capture_id)
        .await?;
    let replacement = root
        .assign(&feed, b"replacement".to_vec(), &root.capture_id)
        .await?;
    let (_stop, mut control) = Control::new(config.upstream.clone());
    control.configure(&config);
    let error = crate::dispatcher::wait_routing(&config, &feed, &mut pd, &mut control)
        .await
        .unwrap_err();
    ensure!(
        error.is::<crate::presence::OwnershipChanged>()
            || error.is::<crate::presence::AssignmentChanged>(),
        "stale owner returned an unrelated error: {error:#}"
    );
    ensure!(
        replacement.epoch > parent.epoch,
        "owner generation did not change"
    );
    shutdown.send_replace(true);
    acceptor.await??;
    pd.release(&feed).await?;
    presence.close().await;
    println!(
        "ROUTING_WAIT_RESULT {}",
        json!({
            "completed":true,"closed_sql_connections":closed_connections,
            "opened_sql_connections":connections.load(Ordering::SeqCst),
            "cancellation_completed":true,"checkpoint_unchanged":true,
            "opened_barrier_resumes_original_recovery":true,"stale_owner_rejected":true
        })
    );
    Ok(())
}
