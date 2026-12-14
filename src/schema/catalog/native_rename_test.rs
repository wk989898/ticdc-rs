//! Actual catalog entry; private SQL data and a bootstrapped independent PD.
use super::*;
use std::{
    collections::BTreeMap,
    sync::{LazyLock, Mutex},
};
use tokio::sync::oneshot;

struct Pause {
    entered: oneshot::Sender<()>,
    resume: oneshot::Receiver<()>,
}
static PAUSES: LazyLock<Mutex<BTreeMap<String, Pause>>> = LazyLock::new(Mutex::default);
pub(super) async fn after_sql(feed: &str) {
    let pause = PAUSES.lock().unwrap().remove(feed);
    if let Some(pause) = pause {
        let _ = pause.entered.send(());
        let _ = pause.resume.await;
    }
}

async fn connect(
    target: &str,
    authority: &crate::presence::Authority,
    feed: &str,
    source: u64,
) -> MySqlConnection {
    let mut down = crate::sql_sink::connect(target).await.unwrap();
    crate::configure_session(&mut down).await.unwrap();
    crate::sql_session::claim(&mut down, Some(authority), feed, Some(source))
        .await
        .unwrap();
    down
}

#[tokio::test]
#[ignore = "requires owned NATIVE_RENAME_TEST_TARGET and bootstrapped independent NATIVE_RENAME_TEST_PD"]
async fn single_catalog_rename_preserves_rows_and_reports_native_job_budget() {
    crate::failpoints::init().unwrap();
    let target = std::env::var("NATIVE_RENAME_TEST_TARGET").unwrap();
    let endpoint = std::env::var("NATIVE_RENAME_TEST_PD").unwrap();
    let mut observations = Vec::new();
    for case in ["fresh", "legacy-intent", "post-sql-cancel"] {
        let token = uuid::Uuid::new_v4().simple().to_string();
        let (failed, _) = tokio::sync::watch::channel(false);
        let mut presence = crate::presence::Presence::register(
            &endpoint,
            &format!("rename-{token}"),
            "127.0.0.1:1",
            failed,
        )
        .await
        .unwrap();
        assert!(presence.try_lead().await.unwrap());
        let owner = presence.authority().unwrap();
        let mut pd = Pd::connect(&endpoint).await.unwrap();
        let (physical, logical) = pd.tso().await.unwrap();
        let ts = (physical as u64) << 18 | logical as u64;
        let feed = format!("{}:managed:{token}:rename", pd.cluster_id);
        let db = format!("rename_{token}");
        let parent = owner
            .assign(&feed, b"rename".to_vec(), &owner.local_capture_id)
            .await
            .unwrap();
        let mut observer = crate::sql_sink::connect(&target).await.unwrap();
        worker::metadata(&mut observer).await.unwrap();
        observer
            .execute(format!("CREATE DATABASE {}", quote(&db)).as_str())
            .await
            .unwrap();
        let mut job: Value =
            serde_json::from_str(include_str!("../../../tests/fixtures/add-column-job.json")).unwrap();
        let mut info = job["binlog"]["TableInfo"].clone();
        info["cols"].as_array_mut().unwrap().truncate(2);
        info["name"] = json!({"O":"original","L":"original"});
        let table = Table::from_value(&info, &db, "original").unwrap();
        observer
            .execute(table.create_sql(0).unwrap().as_str())
            .await
            .unwrap();
        observer
            .execute(format!("INSERT INTO {} VALUES(7,'preserved')", table.qualified).as_str())
            .await
            .unwrap();
        let physical_id:i64=sqlx::query_scalar("SELECT CAST(TIDB_TABLE_ID AS SIGNED) FROM information_schema.tables WHERE table_schema=? AND table_name='original'").bind(&db).fetch_one(&mut observer).await.unwrap();
        let mut catalog = Catalog {
            catalog_version: 1,
            table_route: Default::default(),
            filter: Spec {
                rules: vec![format!("{db}.*")],
                case_sensitive: true,
            },
            force_replicate: false,
            next_key: 1,
            tables: vec![],
            views: vec![],
        };
        catalog.add(&table).unwrap();
        job["type"] = json!(14);
        job["state"] = json!(4);
        job["schema_name"] = json!(db);
        job["table_name"] = json!("original");
        job["table_id"] = json!(table.id);
        job["query"] = json!(format!(
            "RENAME TABLE {} TO {}.renamed",
            table.qualified,
            quote(&db)
        ));
        info["name"] = json!({"O":"renamed","L":"renamed"});
        job["binlog"]["TableInfo"] = info;
        job["binlog"]["finished_ts"] = json!(ts);
        let mut prepared = catalog.clone();
        plan(&mut prepared, &catalog.filter.compile().unwrap(), &job, ts).unwrap();
        let witness = Witness {
            old: format!("rename_old_{token}"),
            new: format!("rename_new_{token}"),
        };
        for (key, schema) in [
            (&feed, serde_json::to_string(&catalog).unwrap()),
            (&child(&feed, 1), table.fingerprint.clone()),
        ] {
            sqlx::query("INSERT INTO tidb_cdc.checkpoints VALUES(?,?,?)")
                .bind(key)
                .bind(ts - 1)
                .bind(schema)
                .execute(&mut observer)
                .await
                .unwrap();
        }
        if case == "legacy-intent" {
            let pending = serde_json::to_string(&Pending {
                native_history: false,
                catalog_job: job.clone(),
                witness: Some(witness.clone()),
            })
            .unwrap();
            sqlx::query("INSERT INTO tidb_cdc.pending_ddl VALUES(?,?,?)")
                .bind(&feed)
                .bind(ts)
                .bind(pending)
                .execute(&mut observer)
                .await
                .unwrap();
            sqlx::query("INSERT INTO tidb_cdc.ddl_witnesses VALUES(?,?,?)")
                .bind(&feed)
                .bind(&witness.old)
                .bind(&witness.new)
                .execute(&mut observer)
                .await
                .unwrap();
            sqlx::query("UPDATE tidb_cdc.checkpoints SET schema_json=? WHERE feed=?")
                .bind(serde_json::to_string(&prepared).unwrap())
                .bind(&feed)
                .execute(&mut observer)
                .await
                .unwrap();
        }
        let floor: u64 = sqlx::query_scalar(
            "SELECT CAST(COALESCE(MAX(JOB_ID),0) AS UNSIGNED) FROM information_schema.ddl_jobs",
        )
        .fetch_one(&mut observer)
        .await
        .unwrap();
        let mut config = Config::from_env().unwrap();
        config.downstream = target.clone();
        config.pd = endpoint.clone();
        config.authority = Some(parent.clone());
        config.span_sinks = false;
        config.snapshot = false;
        config.table = format!("{db}.original");
        let jobs = table.clone();
        let down = connect(&target, &parent, &feed, pd.cluster_id).await;
        let (stop, mut control) = Control::new(String::new());
        control.configure(&config);
        let paused = case == "post-sql-cancel";
        let (_after, returned) = if paused {
            let (entered, waiting) = oneshot::channel();
            let (resume, continued) = oneshot::channel();
            assert!(PAUSES
                .lock()
                .unwrap()
                .insert(
                    feed.clone(),
                    Pause {
                        entered,
                        resume: continued
                    }
                )
                .is_none());
            let task = tokio::spawn({
                let feed = feed.clone();
                let config = config.clone();
                let before = catalog.clone();
                let job = job.clone();
                let witness = witness.clone();
                let jobs = jobs.clone();
                async move {
                    Multi::apply_dispatched(
                        config,
                        feed,
                        down,
                        pd,
                        jobs,
                        &before,
                        ts,
                        job,
                        Some(witness),
                        false,
                        None,
                        &mut control,
                    )
                    .await
                }
            });
            tokio::time::timeout(Duration::from_secs(20), waiting)
                .await
                .unwrap()
                .unwrap();
            let root: u64 = sqlx::query_scalar("SELECT ts FROM tidb_cdc.checkpoints WHERE feed=?")
                .bind(&feed)
                .fetch_one(&mut observer)
                .await
                .unwrap();
            assert_eq!(root, ts - 1);
            assert_eq!(
                ddl::table_engine(&mut observer, &db, "original")
                    .await
                    .unwrap(),
                None
            );
            let pending: u64 =
                sqlx::query_scalar("SELECT ts FROM tidb_cdc.pending_ddl WHERE feed=?")
                    .bind(&feed)
                    .fetch_one(&mut observer)
                    .await
                    .unwrap();
            assert_eq!(pending, ts);
            task.abort();
            assert!(task.await.is_err_and(|error| error.is_cancelled()));
            drop(resume);
            let down = connect(&target, &parent, &feed, pd_cluster(&endpoint).await).await;
            let (_stop, mut recovered) = Control::new(String::new());
            recovered.configure(&config);
            let (_, current) = load(&mut observer, &feed).await.unwrap();
            Multi::apply_dispatched(
                config,
                feed.clone(),
                down,
                Pd::connect(&endpoint).await.unwrap(),
                jobs,
                &current,
                ts,
                job,
                Some(witness.clone()),
                true,
                None,
                &mut recovered,
            )
            .await
            .unwrap()
        } else {
            Multi::apply_dispatched(
                config,
                feed.clone(),
                down,
                pd,
                jobs,
                if case == "legacy-intent" {
                    &prepared
                } else {
                    &catalog
                },
                ts,
                job,
                Some(witness.clone()),
                case == "legacy-intent",
                None,
                &mut control,
            )
            .await
            .unwrap()
        };
        returned.close().await.unwrap();
        drop(stop);
        let rows: Vec<(i64, String)> =
            sqlx::query_as(&format!("SELECT id,v FROM {}.renamed", quote(&db)))
                .fetch_all(&mut observer)
                .await
                .unwrap();
        assert_eq!(rows, vec![(7, "preserved".into())]);
        let after_id:i64=sqlx::query_scalar("SELECT CAST(TIDB_TABLE_ID AS SIGNED) FROM information_schema.tables WHERE table_schema=? AND table_name='renamed'").bind(&db).fetch_one(&mut observer).await.unwrap();
        assert_eq!(physical_id, after_id);
        let (root, after) = load(&mut observer, &feed).await.unwrap();
        assert_eq!(root, ts);
        assert_eq!(after.tables[0].table().unwrap().id, table.id);
        assert_eq!(after.tables[0].table().unwrap().name, "renamed");
        let pending: u64 = sqlx::query_scalar(
            "SELECT CAST(COUNT(*) AS UNSIGNED) FROM tidb_cdc.pending_ddl WHERE feed=?",
        )
        .bind(&feed)
        .fetch_one(&mut observer)
        .await
        .unwrap();
        assert_eq!(pending, 0);
        let native_jobs:Vec<(u64,String,String)>=sqlx::query_as("SELECT CAST(JOB_ID AS UNSIGNED),CAST(STATE AS CHAR),CAST(QUERY AS CHAR) FROM information_schema.ddl_jobs WHERE JOB_ID>? AND (LOCATE(?,QUERY)>0 OR LOCATE(?,QUERY)>0 OR LOCATE(?,QUERY)>0) ORDER BY JOB_ID").bind(floor).bind(&db).bind(&witness.old).bind(&witness.new).fetch_all(&mut observer).await.unwrap();
        assert!(
            !native_jobs.is_empty()
                && native_jobs
                    .iter()
                    .all(|v| matches!(v.1.as_str(), "done" | "synced"))
        );
        let ledger: Vec<(bool, String)> =
            sqlx::query_as("SELECT done,query_text FROM tidb_cdc.ddl_jobs WHERE feed=? AND ts=?")
                .bind(&feed)
                .bind(ts)
                .fetch_all(&mut observer)
                .await
                .unwrap();
        parent.check().await.unwrap();
        observations.push(json!({"case":case,"native_ddl_jobs":native_jobs,"native_ddl_job_count":native_jobs.len(),"durable_ddl_jobs":ledger,"physical_target_identity_preserved":true,"rows_preserved":true,"root_completed":true,"pending_cleared":true,"post_sql_cancellation_recovered":paused}));
        observer
            .execute(format!("DROP DATABASE {}", quote(&db)).as_str())
            .await
            .unwrap();
        observer.close().await.unwrap();
        presence.close().await;
    }
    println!(
        "NATIVE_RENAME_BUDGET {}",
        json!({"completed":true,"cases":observations,"actual_catalog_entry":true,"real_tidb_job_history":true,"independent_source_pd":true})
    );
}
async fn pd_cluster(endpoint: &str) -> u64 {
    Pd::connect(endpoint).await.unwrap().cluster_id
}

#[tokio::test]
#[ignore = "requires owned NATIVE_RENAME_TEST_TARGET and bootstrapped independent NATIVE_RENAME_TEST_PD"]
async fn uncertain_single_rename_requires_convergence_and_current_admission() {
    use sha2::{Digest, Sha256};
    let target = std::env::var("NATIVE_RENAME_TEST_TARGET").unwrap();
    let endpoint = std::env::var("NATIVE_RENAME_TEST_PD").unwrap();
    let token = uuid::Uuid::new_v4().simple().to_string();
    let scope = format!("rename_replay_{token}");
    let (failed, _) = tokio::sync::watch::channel(false);
    let mut presence =
        crate::presence::Presence::register(&endpoint, &scope, "127.0.0.1:1", failed)
            .await
            .unwrap();
    assert!(presence.try_lead().await.unwrap());
    let parent = presence.authority().unwrap();
    let mut observer = crate::sql_sink::connect(&target).await.unwrap();
    worker::metadata(&mut observer).await.unwrap();
    observer
        .execute(format!("CREATE DATABASE {}", quote(&scope)).as_str())
        .await
        .unwrap();
    let pool = crate::sql_pool::Pool::new(&target, 4, 1).unwrap();
    let mut cases = Vec::new();
    for case in [
        "absent",
        "late-rename",
        "mismatched-target",
        "both-names",
        "checkpoint",
        "stale-owner",
    ] {
        let name = format!("old_{}", case.replace('-', "_"));
        let renamed = format!("new_{}", case.replace('-', "_"));
        let mut pd = Pd::connect(&endpoint).await.unwrap();
        let (physical, logical) = pd.tso().await.unwrap();
        let ts = (physical as u64) << 18 | logical as u64;
        let feed = format!("{}:managed:{token}:{case}", pd.cluster_id);
        let role = format!("{feed}/owner");
        let authority = parent
            .assign(&role, b"rename-replay".to_vec(), &parent.local_capture_id)
            .await
            .unwrap();
        let mut job: Value =
            serde_json::from_str(include_str!("../../../tests/fixtures/add-column-job.json")).unwrap();
        let mut info = job["binlog"]["TableInfo"].clone();
        info["cols"].as_array_mut().unwrap().truncate(2);
        info["name"] = json!({"O":name,"L":name});
        let table = Table::from_value(&info, &scope, &name).unwrap();
        observer
            .execute(table.create_sql(0).unwrap().as_str())
            .await
            .unwrap();
        observer
            .execute(format!("INSERT INTO {} VALUES(7,'preserved')", table.qualified).as_str())
            .await
            .unwrap();
        info["name"] = json!({"O":renamed,"L":renamed});
        job["type"] = json!(14);
        job["state"] = json!(4);
        job["schema_name"] = json!(scope);
        job["table_name"] = json!(name);
        job["table_id"] = json!(table.id);
        job["binlog"]["TableInfo"] = info;
        job["query"] = json!(format!(
            "RENAME TABLE {} TO {}.{}",
            table.qualified,
            quote(&scope),
            quote(&renamed)
        ));
        let ddl = Ddl::from_job(job, ts, &table).unwrap();
        let hash = Sha256::digest(ddl.query.as_bytes()).to_vec();
        let floor: u64 = sqlx::query_scalar(
            "SELECT CAST(COALESCE(MAX(JOB_ID),0) AS UNSIGNED) FROM information_schema.ddl_jobs",
        )
        .fetch_one(&mut observer)
        .await
        .unwrap();
        sqlx::query("INSERT INTO tidb_cdc.checkpoints(feed,ts,schema_json) VALUES(?,?,'{}')")
            .bind(&feed)
            .bind(ts - 1)
            .execute(&mut observer)
            .await
            .unwrap();
        sqlx::query("INSERT INTO tidb_cdc.ddl_jobs(feed,ts,query_hash,query_text,db_name,table_name,job_floor,session_id,index_names,submitted,done) VALUES(?,?,?,?,?,?,?,0,'[]',TRUE,FALSE)").bind(&feed).bind(ts).bind(&hash).bind(&ddl.query).bind(&scope).bind(&renamed).bind(floor).execute(&mut observer).await.unwrap();
        let mut session = crate::sql_control::Session::open(
            pool.clone(),
            Some(&authority),
            &feed,
            format!("{feed}/ddl"),
        )
        .await
        .unwrap();
        let (_stop, mut control) = Control::new(String::new());
        control.authority = Some(authority);
        control.downstream = target.clone();
        let result = if case == "absent" {
            crate::ddl_job::execute(&ddl, &mut session, &feed, true, &mut control, &mut pd, None)
                .await
        } else {
            let (waiting, resume) = crate::ddl_job::replay_tests::pause_missing(&feed);
            let task = tokio::spawn({
                let ddl = ddl.clone();
                let feed = feed.clone();
                async move {
                    let result = crate::ddl_job::execute(
                        &ddl,
                        &mut session,
                        &feed,
                        true,
                        &mut control,
                        &mut pd,
                        None,
                    )
                    .await;
                    (result, session)
                }
            });
            tokio::time::timeout(Duration::from_secs(5), waiting)
                .await
                .unwrap()
                .unwrap();
            match case {
                "late-rename" | "mismatched-target" => {
                    observer.execute(ddl.query.as_str()).await.unwrap();
                    if case == "mismatched-target" {
                        observer
                            .execute(
                                format!(
                                    "ALTER TABLE {}.{} ADD COLUMN rogue INT",
                                    quote(&scope),
                                    quote(&renamed)
                                )
                                .as_str(),
                            )
                            .await
                            .unwrap();
                    }
                }
                "both-names" => {
                    observer
                        .execute(
                            format!(
                                "CREATE TABLE {}.{} LIKE {}",
                                quote(&scope),
                                quote(&renamed),
                                table.qualified
                            )
                            .as_str(),
                        )
                        .await
                        .unwrap();
                }
                "checkpoint" => {
                    sqlx::query("UPDATE tidb_cdc.checkpoints SET ts=? WHERE feed=?")
                        .bind(ts)
                        .bind(&feed)
                        .execute(&mut observer)
                        .await
                        .unwrap();
                }
                "stale-owner" => {
                    parent
                        .assign(&role, b"moved".to_vec(), &parent.local_capture_id)
                        .await
                        .unwrap();
                }
                _ => unreachable!(),
            }
            resume.send(()).unwrap();
            let (outcome, returned) = tokio::time::timeout(Duration::from_secs(20), task)
                .await
                .unwrap()
                .unwrap();
            session = returned;
            outcome
        };
        let error = result.as_ref().err().map(|e| format!("{e:#}"));
        let done: bool = sqlx::query_scalar(
            "SELECT done FROM tidb_cdc.ddl_jobs WHERE feed=? AND ts=? AND query_hash=?",
        )
        .bind(&feed)
        .bind(ts)
        .bind(&hash)
        .fetch_one(&mut observer)
        .await
        .unwrap();
        if matches!(case, "absent" | "late-rename") {
            assert!(
                result.is_ok() && done,
                "missing submitted single rename must converge: {case}: {error:?}"
            );
            assert!(ddl::table_engine(&mut observer, &scope, &name)
                .await
                .unwrap()
                .is_none());
            session.finish().await.unwrap();
        } else {
            assert!(result.is_err() && !done, "{case}: {error:?}");
            drop(session);
        }
        let location = if matches!(case, "late-rename" | "mismatched-target" | "absent") {
            &renamed
        } else {
            &name
        };
        let rows: Vec<(i64, String)> = sqlx::query_as(&format!(
            "SELECT id,v FROM {}.{}",
            quote(&scope),
            quote(location)
        ))
        .fetch_all(&mut observer)
        .await
        .unwrap();
        assert_eq!(rows, vec![(7, "preserved".into())]);
        if case == "both-names" {
            let count: i64 = sqlx::query_scalar(&format!(
                "SELECT COUNT(*) FROM {}.{}",
                quote(&scope),
                quote(&renamed)
            ))
            .fetch_one(&mut observer)
            .await
            .unwrap();
            assert_eq!(count, 0);
        }
        let root: u64 = sqlx::query_scalar("SELECT ts FROM tidb_cdc.checkpoints WHERE feed=?")
            .bind(&feed)
            .fetch_one(&mut observer)
            .await
            .unwrap();
        assert_eq!(root, if case == "checkpoint" { ts } else { ts - 1 });
        parent.check().await.unwrap();
        cases.push(json!({"case":case,"done":done,"error":error,"rows_preserved":true,"checkpoint_unchanged":true}));
    }
    observer
        .execute(format!("DROP DATABASE {}", quote(&scope)).as_str())
        .await
        .unwrap();
    observer.close().await.unwrap();
    presence.close().await;
    println!(
        "NATIVE_RENAME_REPLAY_RESULT {}",
        json!({"completed":true,"cases":cases,"late_rename_converges":true,"both_names_and_schema_mismatch_rejected":true,"current_admission_and_checkpoint_required":true})
    );
}
