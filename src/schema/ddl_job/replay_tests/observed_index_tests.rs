use super::*;
use sqlx::Connection;

fn change(scope: &str, name: &str, ts: u64) -> (Ddl, Ddl) {
    let create = ddl(scope, name, ts - 1);
    let mut job = create.job.clone();
    job["type"] = json!(7);
    job["query"] = json!(format!(
        "ALTER TABLE `{scope}`.`{name}` ADD INDEX idx_v(v(32))"
    ));
    job["binlog"]["TableInfo"]["index_info"] = json!([{
        "id":1,"idx_name":{"O":"idx_v","L":"idx_v"},
        "tbl_name":{"O":name,"L":name.to_lowercase()},
        "idx_cols":[{"name":{"O":"v","L":"v"},"offset":1,"length":32}],
        "state":5,"index_type":1,"is_unique":false,"is_primary":false,
        "is_invisible":false,"is_global":false,"comment":""
    }]);
    job["binlog"]["TableInfo"]["max_idx_id"] = json!(1);
    let change = Ddl::from_job(job, ts, &create.table).unwrap();
    (create, change)
}

#[tokio::test]
#[ignore = "requires disposable real TiDB/TiKV, PD and bounded ingest scratch"]
async fn real_observed_index() {
    let target = std::env::var("SQL_CONTROL_TEST_TARGET").unwrap();
    let pd_url = std::env::var("SQL_CONTROL_TEST_PD").unwrap();
    let expected_async = std::env::var("OBSERVED_INDEX_EXPECT_ASYNC").unwrap() == "1";
    let unique = uuid::Uuid::new_v4().simple().to_string();
    let (failed, _) = tokio::sync::watch::channel(false);
    let mut presence = crate::presence::Presence::register(
        &pd_url,
        &format!("observed-index-{unique}"),
        "127.0.0.1:1",
        failed,
    )
    .await
    .unwrap();
    assert!(presence.try_lead().await.unwrap());
    let root = presence.authority().unwrap();
    let mut pd = crate::source::Pd::connect(&pd_url).await.unwrap();
    let source = pd.cluster_id;
    let mut observer = crate::sql_sink::connect(&target).await.unwrap();
    crate::worker::metadata(&mut observer).await.unwrap();
    let version: String = sqlx::query_scalar("SELECT VERSION()")
        .fetch_one(&mut observer)
        .await
        .unwrap();
    assert!(version.contains("TiDB"));
    observer
        .execute("SET GLOBAL tidb_ddl_reorg_max_write_speed=131072")
        .await
        .unwrap();
    let scope = format!("index_{unique}");
    observer
        .execute(format!("CREATE DATABASE `{scope}`").as_str())
        .await
        .unwrap();
    let mut proofs = Vec::new();
    for (name, capacity, mismatch) in [
        ("observed", 4u64, false),
        ("single", 1, false),
        ("mismatch", 4, true),
    ] {
        let feed = format!("{source}:managed:{unique}:{name}");
        let parent = root
            .assign(&feed, b"index".to_vec(), &root.capture_id)
            .await
            .unwrap();
        let (physical, logical) = pd.tso().await.unwrap();
        let ts = (physical as u64) << 18 | logical as u64;
        let (create, mut ddl) = change(&scope, name, ts);
        observer.execute(create.query.as_str()).await.unwrap();
        for batch in 0..4 {
            let values = (0..250)
                .map(|i| format!("({},REPEAT('x',128),3)", batch * 250 + i))
                .collect::<Vec<_>>()
                .join(",");
            observer
                .execute(
                    format!("INSERT INTO `{scope}`.`{name}`(id,v,added) VALUES {values}").as_str(),
                )
                .await
                .unwrap();
        }
        sqlx::query("INSERT INTO tidb_cdc.checkpoints(feed,ts,schema_json) VALUES(?,?,'{}')")
            .bind(&feed)
            .bind(ts - 1)
            .execute(&mut observer)
            .await
            .unwrap();
        if mismatch {
            ddl.table.columns[2].name = "different_added".into();
        }
        let pool = Pool::new(&target, capacity, 1).unwrap();
        let role = format!("{feed}/ddl/execute");
        let mut session =
            sql_control::Session::open(pool.clone(), Some(&parent), &feed, role.clone())
                .await
                .unwrap();
        let old_id: u64 = sqlx::query_scalar("SELECT CONNECTION_ID()")
            .fetch_one(&mut *session)
            .await
            .unwrap();
        let (_stop, mut control) = Control::new(String::new());
        control.authority = Some(parent.clone());
        control.downstream = target.clone();
        let started = std::time::Instant::now();
        execute(
            &ddl,
            &mut session,
            &feed,
            false,
            &mut control,
            &mut pd,
            None,
        )
        .await
        .unwrap();
        let returned_ms = started.elapsed().as_millis();
        let current_id: u64 = sqlx::query_scalar("SELECT CONNECTION_ID()")
            .fetch_one(&mut *session)
            .await
            .unwrap();
        let (id, done): (Option<u64>, bool) =
            sqlx::query_as("SELECT job_id,done FROM tidb_cdc.ddl_jobs WHERE feed=? AND ts=?")
                .bind(&feed)
                .bind(ts)
                .fetch_one(&mut observer)
                .await
                .unwrap();
        let asynchronous = expected_async && capacity > 1;
        assert_eq!(!done, asynchronous, "case={name} returned_ms={returned_ms}");
        assert_eq!(current_id != old_id, asynchronous);
        let proof_state = if asynchronous {
            let id = id.unwrap();
            let state: String = sqlx::query_scalar(
                "SELECT CAST(STATE AS CHAR) FROM information_schema.ddl_jobs WHERE JOB_ID=?",
            )
            .bind(id)
            .fetch_one(&mut observer)
            .await
            .unwrap();
            assert_eq!(state, "running");
            let token: Vec<u8> = sqlx::query_scalar(
                "SELECT token FROM tidb_cdc.worker_connections WHERE feed=? AND session_id=?",
            )
            .bind(role.as_bytes())
            .bind(old_id)
            .fetch_one(&mut observer)
            .await
            .unwrap();
            let witness = format!(
                "ticdc-rs-session:{}",
                &format!("{:x}", Sha256::digest(&token))[..40]
            );
            let live: Option<u64> = sqlx::query_scalar("SELECT CAST(IS_USED_LOCK(?) AS UNSIGNED)")
                .bind(witness)
                .fetch_one(&mut observer)
                .await
                .unwrap();
            assert!(
                live.is_some_and(|v| v > 0),
                "running native command lost its execution witness"
            );
            state
        } else {
            "completed".into()
        };
        let validation = validate(&mut session, &feed, &ddl.table).await;
        assert_eq!(validation.is_ok(), !mismatch);
        let saved: u64 = sqlx::query_scalar("SELECT ts FROM tidb_cdc.checkpoints WHERE feed=?")
            .bind(&feed)
            .fetch_one(&mut observer)
            .await
            .unwrap();
        assert_eq!(
            saved,
            ts - 1,
            "no work may advance a checkpoint before schema validation"
        );
        let mut dml_during_index = false;
        if !mismatch {
            observer
                .execute(
                    format!("INSERT INTO `{scope}`.`{name}` VALUES(1001,'during-index',3)")
                        .as_str(),
                )
                .await
                .unwrap();
            if asynchronous {
                let state: String = sqlx::query_scalar(
                    "SELECT CAST(STATE AS CHAR) FROM information_schema.ddl_jobs WHERE JOB_ID=?",
                )
                .bind(id.unwrap())
                .fetch_one(&mut observer)
                .await
                .unwrap();
                assert_eq!(state, "running", "DML must complete during index backfill");
                dml_during_index = true;
            }
            let blocked = [(scope.clone(), name.to_string())];
            refresh(
                &mut session,
                &feed,
                ts + 1,
                Some(&blocked),
                &[&ddl.table],
                &control,
            )
            .await
            .unwrap();
            assert!(sqlx::query_scalar::<_, bool>(
                "SELECT done FROM tidb_cdc.ddl_jobs WHERE feed=? AND ts=?"
            )
            .bind(&feed)
            .bind(ts)
            .fetch_one(&mut observer)
            .await
            .unwrap());
        } else {
            for _ in 0..200 {
                let state: String=sqlx::query_scalar("SELECT CAST(STATE AS CHAR) FROM information_schema.ddl_jobs WHERE DB_NAME=? AND TABLE_NAME=? AND JOB_TYPE='add index' ORDER BY JOB_ID DESC LIMIT 1").bind(&scope).bind(name).fetch_one(&mut observer).await.unwrap();
                if matches!(state.as_str(), "done" | "synced") {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        }
        session.finish().await.unwrap();
        let count: i64 = sqlx::query_scalar(&format!("SELECT COUNT(*) FROM `{scope}`.`{name}`"))
            .fetch_one(&mut observer)
            .await
            .unwrap();
        assert_eq!(count, if mismatch { 1000 } else { 1001 });
        let public: i64=sqlx::query_scalar("SELECT COUNT(*) FROM information_schema.statistics WHERE TABLE_SCHEMA=? AND TABLE_NAME=? AND INDEX_NAME='idx_v'").bind(&scope).bind(name).fetch_one(&mut observer).await.unwrap();
        assert_eq!(public, 1);
        parent.check().await.unwrap();
        pool.close().await.unwrap();
        proofs.push(json!({"case":name,"capacity":capacity,"returned_ms":returned_ms,"accepted_running":asynchronous,"native_state_at_return":proof_state,"physical_socket_replaced":current_id!=old_id,"schema_validation_ok":validation.is_ok(),"checkpoint_preserved":true,"index_public":true,"preserved_rows":count,"dml_during_index":dml_during_index,"dependent_refresh_completed":!mismatch}));
    }
    if expected_async {
        for action in ["stale-before-accept", "cancel-before-accept"] {
            proofs.push(race_case(action, &root, &scope, &target, &pd_url, &mut observer).await);
        }
    }
    if expected_async {
        proofs.push(progress_snapshot_case(&root, &scope, &target, &pd_url, &mut observer).await);
    }
    observer.close().await.unwrap();
    presence.close().await;
    println!(
        "OBSERVED_INDEX_RECEIPT {}",
        json!({"version":version,"expected_async":expected_async,"cases":proofs})
    );
}

async fn race_case(
    action: &str,
    root: &Authority,
    scope: &str,
    target: &str,
    pd_url: &str,
    observer: &mut MySqlConnection,
) -> Value {
    let mut pd = crate::source::Pd::connect(pd_url).await.unwrap();
    let feed = format!("{}:managed:{scope}:{action}", pd.cluster_id);
    let parent = root
        .assign(&feed, b"index-race".to_vec(), &root.capture_id)
        .await
        .unwrap();
    let (physical, logical) = pd.tso().await.unwrap();
    let ts = (physical as u64) << 18 | logical as u64;
    let name = action.replace('-', "_");
    let (create, ddl) = change(scope, &name, ts);
    observer.execute(create.query.as_str()).await.unwrap();
    for batch in 0..4 {
        let values = (0..250)
            .map(|i| format!("({},REPEAT('x',128),3)", batch * 250 + i))
            .collect::<Vec<_>>()
            .join(",");
        observer
            .execute(format!("INSERT INTO `{scope}`.`{name}`(id,v,added) VALUES {values}").as_str())
            .await
            .unwrap();
    }
    sqlx::query("INSERT INTO tidb_cdc.checkpoints(feed,ts,schema_json) VALUES(?,?,'{}')")
        .bind(&feed)
        .bind(ts - 1)
        .execute(&mut *observer)
        .await
        .unwrap();
    let pool = Pool::new(target, 4, 1).unwrap();
    let role = format!("{feed}/ddl/execute");
    let mut session = sql_control::Session::open(pool.clone(), Some(&parent), &feed, role.clone())
        .await
        .unwrap();
    let original_id: u64 = sqlx::query_scalar("SELECT CONNECTION_ID()")
        .fetch_one(&mut *session)
        .await
        .unwrap();
    let (_stop, mut control) = Control::new(String::new());
    control.authority = Some(parent.clone());
    control.downstream = target.into();
    let (entered, waiting) = oneshot::channel();
    let (resume, receive) = oneshot::channel();
    assert!(HOOKS
        .lock()
        .unwrap()
        .insert(
            feed.clone(),
            Hook {
                entered,
                resume: receive
            }
        )
        .is_none());
    let task = tokio::spawn({
        let feed = feed.clone();
        let ddl = ddl.clone();
        async move {
            let result = execute(
                &ddl,
                &mut session,
                &feed,
                false,
                &mut control,
                &mut pd,
                None,
            )
            .await;
            (result, session)
        }
    });
    tokio::time::timeout(Duration::from_secs(10), waiting)
        .await
        .unwrap()
        .unwrap();
    assert!(!task.is_finished());
    let (id, done): (Option<u64>, bool) =
        sqlx::query_as("SELECT job_id,done FROM tidb_cdc.ddl_jobs WHERE feed=? AND ts=?")
            .bind(&feed)
            .bind(ts)
            .fetch_one(&mut *observer)
            .await
            .unwrap();
    let id = id.unwrap();
    assert!(!done);
    let no_early_acceptance = if action == "stale-before-accept" {
        root.assign(&feed, b"replaced".to_vec(), &root.capture_id)
            .await
            .unwrap();
        resume.send(()).unwrap();
        let (result, mut returned) = tokio::time::timeout(Duration::from_secs(15), task)
            .await
            .unwrap()
            .unwrap();
        result.unwrap();
        let current: u64 = sqlx::query_scalar("SELECT CONNECTION_ID()")
            .fetch_one(&mut *returned)
            .await
            .unwrap();
        assert_eq!(current, original_id);
        assert!(parent.check().await.is_err());
        returned.finish().await.unwrap();
        true
    } else {
        task.abort();
        assert!(matches!(task.await, Err(error) if error.is_cancelled()));
        drop(resume);
        for _ in 0..300 {
            let state: String = sqlx::query_scalar(
                "SELECT CAST(STATE AS CHAR) FROM information_schema.ddl_jobs WHERE JOB_ID=?",
            )
            .bind(id)
            .fetch_one(&mut *observer)
            .await
            .unwrap();
            assert!(!matches!(
                state.as_str(),
                "cancelled" | "rollback done" | "rollingback"
            ));
            if matches!(state.as_str(), "done" | "synced") {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        parent.check().await.unwrap();
        let mut recovered = sql_control::Session::open(pool.clone(), Some(&parent), &feed, role)
            .await
            .unwrap();
        let mut pd = crate::source::Pd::connect(pd_url).await.unwrap();
        let (_stop, mut control) = Control::new(String::new());
        control.authority = Some(parent.clone());
        control.downstream = target.into();
        execute(
            &ddl,
            &mut recovered,
            &feed,
            true,
            &mut control,
            &mut pd,
            None,
        )
        .await
        .unwrap();
        validate(&mut recovered, &feed, &ddl.table).await.unwrap();
        recovered.finish().await.unwrap();
        true
    };
    let saved: u64 = sqlx::query_scalar("SELECT ts FROM tidb_cdc.checkpoints WHERE feed=?")
        .bind(&feed)
        .fetch_one(&mut *observer)
        .await
        .unwrap();
    assert_eq!(saved, ts - 1);
    let jobs:i64=sqlx::query_scalar("SELECT COUNT(*) FROM information_schema.ddl_jobs WHERE DB_NAME=? AND TABLE_NAME=? AND JOB_TYPE='add index'").bind(scope).bind(&name).fetch_one(&mut *observer).await.unwrap();
    assert_eq!(jobs, 1, "must not resubmit a proven native index");
    let count: i64 = sqlx::query_scalar(&format!("SELECT COUNT(*) FROM `{scope}`.`{name}`"))
        .fetch_one(&mut *observer)
        .await
        .unwrap();
    assert_eq!(count, 1000);
    pool.close().await.unwrap();
    json!({"case":action,"no_early_acceptance":no_early_acceptance,"known_native_job":id,"native_jobs":jobs,"checkpoint_preserved":true,"preserved_rows":count,"recovery_without_resubmission":action=="cancel-before-accept"})
}

struct SchemaPinnedProgress<'a> {
    inner: crate::sql_parallel::Progress<'a>,
    entered: Option<oneshot::Sender<()>>,
    resume: Option<oneshot::Receiver<()>>,
    prepared: Arc<std::sync::atomic::AtomicBool>,
    scope: String,
    name: String,
    job: u64,
}
#[async_trait::async_trait]
impl crate::sql_writer::Batch for SchemaPinnedProgress<'_> {
    async fn prepare(&mut self, down: &mut MySqlConnection, control: &Control) -> Result<()> {
        assert!(!down.is_in_transaction());
        self.prepared
            .store(true, std::sync::atomic::Ordering::SeqCst);
        crate::sql_writer::Batch::prepare(&mut self.inner, down, control).await
    }
    async fn has_dml(
        &mut self,
        _: &mut MySqlConnection,
        _: &mut Control,
        _: &mut crate::source::Pd,
    ) -> Result<bool> {
        Ok(false)
    }
    async fn execute(
        &mut self,
        down: &mut MySqlConnection,
        control: &mut Control,
        pd: &mut crate::source::Pd,
    ) -> Result<u64> {
        assert!(down.is_in_transaction());
        let before:i64=sqlx::query_scalar("SELECT COUNT(*) FROM information_schema.statistics WHERE TABLE_SCHEMA=? AND TABLE_NAME=? AND INDEX_NAME='idx_v'").bind(&self.scope).bind(&self.name).fetch_one(&mut *down).await?;
        assert_eq!(before, 0, "transaction must start before index publication");
        self.entered.take().unwrap().send(()).unwrap();
        self.resume.take().unwrap().await.unwrap();
        let status: String = sqlx::query_scalar(
            "SELECT CAST(STATE AS CHAR) FROM information_schema.ddl_jobs WHERE JOB_ID=?",
        )
        .bind(self.job)
        .fetch_one(&mut *down)
        .await?;
        assert!(matches!(status.as_str(), "done" | "synced"));
        let pinned:i64=sqlx::query_scalar("SELECT COUNT(*) FROM information_schema.statistics WHERE TABLE_SCHEMA=? AND TABLE_NAME=? AND INDEX_NAME='idx_v'").bind(&self.scope).bind(&self.name).fetch_one(&mut *down).await?;
        assert_eq!(
            pinned, 0,
            "the old transaction schema must remain pinned for this regression"
        );
        crate::sql_writer::Batch::execute(&mut self.inner, down, control, pd).await
    }
}

async fn progress_snapshot_case(
    root: &Authority,
    scope: &str,
    target: &str,
    pd_url: &str,
    observer: &mut MySqlConnection,
) -> Value {
    let expected_fixed = std::env::var("INDEX_SNAPSHOT_EXPECT_FIXED").unwrap() == "1";
    let mut pd = crate::source::Pd::connect(pd_url).await.unwrap();
    let feed = format!("{}:managed:{scope}:progress-snapshot", pd.cluster_id);
    let parent = root
        .assign(&feed, b"snapshot".to_vec(), &root.capture_id)
        .await
        .unwrap();
    let (p, l) = pd.tso().await.unwrap();
    let ts = (p as u64) << 18 | l as u64;
    let name = "progress_snapshot";
    let (create, ddl) = change(scope, name, ts);
    observer.execute(create.query.as_str()).await.unwrap();
    for batch in 0..4 {
        let values = (0..250)
            .map(|i| format!("({},REPEAT('x',128),3)", batch * 250 + i))
            .collect::<Vec<_>>()
            .join(",");
        observer
            .execute(format!("INSERT INTO `{scope}`.`{name}`(id,v,added) VALUES {values}").as_str())
            .await
            .unwrap();
    }
    sqlx::query("INSERT INTO tidb_cdc.checkpoints(feed,ts,schema_json) VALUES(?,?,'{}')")
        .bind(&feed)
        .bind(ts - 1)
        .execute(&mut *observer)
        .await
        .unwrap();
    let pool = Pool::new(target, 4, 1).unwrap();
    let mut session = sql_control::Session::open(
        pool.clone(),
        Some(&parent),
        &feed,
        format!("{feed}/ddl/execute"),
    )
    .await
    .unwrap();
    let (_stop, mut control) = Control::new(String::new());
    control.authority = Some(parent.clone());
    control.downstream = target.into();
    execute(
        &ddl,
        &mut session,
        &feed,
        false,
        &mut control,
        &mut pd,
        None,
    )
    .await
    .unwrap();
    let (id, done): (Option<u64>, bool) =
        sqlx::query_as("SELECT job_id,done FROM tidb_cdc.ddl_jobs WHERE feed=? AND ts=?")
            .bind(&feed)
            .bind(ts)
            .fetch_one(&mut *observer)
            .await
            .unwrap();
    let id = id.unwrap();
    assert!(!done);
    validate(&mut session, &feed, &ddl.table).await.unwrap();
    let mut catalog = crate::catalog::Catalog {
        catalog_version: 1,
        filter: crate::filter::Spec {
            rules: vec![format!("{scope}.*")],
            case_sensitive: false,
        },
        table_route: Default::default(),
        force_replicate: false,
        next_key: 1,
        tables: vec![],
        views: vec![],
    };
    let key = catalog.add(&ddl.table).unwrap();
    sqlx::query("UPDATE tidb_cdc.checkpoints SET ts=?,schema_json=? WHERE feed=?")
        .bind(ts)
        .bind(serde_json::to_string(&catalog).unwrap())
        .bind(&feed)
        .execute(&mut *observer)
        .await
        .unwrap();
    sqlx::query("INSERT INTO tidb_cdc.checkpoints(feed,ts,schema_json) VALUES(?,?,?)")
        .bind(format!("{feed}/table/{key}"))
        .bind(ts)
        .bind(&ddl.table.fingerprint)
        .execute(&mut *observer)
        .await
        .unwrap();
    let (entered, waiting) = oneshot::channel();
    let (resume, receive) = oneshot::channel();
    let prepared = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let task = tokio::spawn({
        let feed = feed.clone();
        let prepared = prepared.clone();
        let scope = scope.to_string();
        async move {
            let mut batch = SchemaPinnedProgress {
                inner: crate::sql_parallel::Progress {
                    feed: &feed,
                    catalog: &catalog,
                    end: ts + 1,
                    active_spans: None,
                },
                entered: Some(entered),
                resume: Some(receive),
                prepared,
                scope,
                name: name.into(),
                job: id,
            };
            let result = crate::sql_writer::transact(
                &mut session,
                &mut batch,
                crate::sql_writer::Session {
                    child_hash: None,
                    feed: &feed,
                    checkpoint: ts,
                    end: Some(ts + 1),
                },
                &mut control,
                &mut pd,
            )
            .await;
            (result, session)
        }
    });
    tokio::time::timeout(Duration::from_secs(10), waiting)
        .await
        .unwrap()
        .unwrap();
    for _ in 0..300 {
        let state: String = sqlx::query_scalar(
            "SELECT CAST(STATE AS CHAR) FROM information_schema.ddl_jobs WHERE JOB_ID=?",
        )
        .bind(id)
        .fetch_one(&mut *observer)
        .await
        .unwrap();
        if matches!(state.as_str(), "done" | "synced") {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    resume.send(()).unwrap();
    let (result, mut session) = tokio::time::timeout(Duration::from_secs(15), task)
        .await
        .unwrap()
        .unwrap();
    let error = result.as_ref().err().map(|e| format!("{e:#}"));
    assert_eq!(result.is_ok(), expected_fixed, "{error:?}");
    assert_eq!(
        prepared.load(std::sync::atomic::Ordering::SeqCst),
        expected_fixed
    );
    if !expected_fixed {
        assert!(error
            .as_ref()
            .unwrap()
            .contains("index definition mismatch"));
    }
    let cp: u64 = sqlx::query_scalar("SELECT ts FROM tidb_cdc.checkpoints WHERE feed=?")
        .bind(&feed)
        .fetch_one(&mut *observer)
        .await
        .unwrap();
    assert_eq!(cp, ts + u64::from(expected_fixed));
    let (_stop, mut control) = Control::new(String::new());
    control.authority = Some(parent.clone());
    refresh(&mut session, &feed, ts + 2, None, &[&ddl.table], &control)
        .await
        .unwrap();
    validate(&mut session, &feed, &ddl.table).await.unwrap();
    session.finish().await.unwrap();
    parent.check().await.unwrap();
    pool.close().await.unwrap();
    let rows: i64 = sqlx::query_scalar(&format!("SELECT COUNT(*) FROM `{scope}`.`{name}`"))
        .fetch_one(&mut *observer)
        .await
        .unwrap();
    assert_eq!(rows, 1000);
    json!({"case":"progress-schema-snapshot","expected_fixed":expected_fixed,"prepare_before_transaction":prepared.load(std::sync::atomic::Ordering::SeqCst),"native_job":id,"native_done_with_pinned_schema":true,"progress_ok":result.is_ok(),"error":error,"checkpoint_advanced":expected_fixed,"fresh_schema_validation_after_commit":true,"preserved_rows":rows})
}
