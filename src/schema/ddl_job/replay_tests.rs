use super::*;
use crate::{codec::Table, presence::Authority, sql_control, sql_pool::Pool};
use serde_json::{json, Value};
use std::{
    collections::BTreeMap,
    sync::{Arc, LazyLock, Mutex},
};
use tokio::sync::oneshot;

#[path = "replay_tests/observed_index_tests.rs"]
mod observed_index_tests;
#[path = "replay_tests/truncate_tests.rs"]
mod truncate_tests;
pub(crate) use truncate_tests::real_truncate_cases;

struct Hook {
    entered: oneshot::Sender<()>,
    resume: oneshot::Receiver<()>,
}
static HOOKS: LazyLock<Mutex<BTreeMap<String, Hook>>> = LazyLock::new(Mutex::default);

// Test-build-only scheduling point. It changes no production binary behavior
// and is keyed by the private test feed, so concurrent tests cannot consume it.
pub(super) async fn after_missing(feed: &str) {
    let hook = HOOKS.lock().unwrap().remove(feed);
    if let Some(hook) = hook {
        let _ = hook.entered.send(());
        let _ = hook.resume.await;
    }
}

pub(crate) fn pause_missing(feed: &str) -> (oneshot::Receiver<()>, oneshot::Sender<()>) {
    let (entered, waiting) = oneshot::channel();
    let (resume, continued) = oneshot::channel();
    assert!(HOOKS
        .lock()
        .unwrap()
        .insert(
            feed.into(),
            Hook {
                entered,
                resume: continued
            }
        )
        .is_none());
    (waiting, resume)
}

fn ddl(scope: &str, name: &str, ts: u64) -> Ddl {
    let mut job: Value =
        serde_json::from_str(include_str!("../../../tests/fixtures/add-column-job.json")).unwrap();
    job["type"] = json!(3);
    job["state"] = json!(4);
    job["schema_name"] = json!(scope);
    job["query"] = json!(format!(
        "CREATE TABLE {}.{} (id BIGINT PRIMARY KEY,v LONGTEXT,added INT NOT NULL DEFAULT 3)",
        crate::codec::quote(scope),
        crate::codec::quote(name)
    ));
    job["binlog"]["TableInfo"]["name"] = json!({"O":name,"L":name.to_lowercase()});
    let table = Table::absent(scope, name);
    Ddl::from_job(job, ts, &table).unwrap()
}
fn job(ddl: &Ddl) -> Job {
    Job {
        ts: ddl.ts,
        hash: Sha256::digest(ddl.query.as_bytes()).to_vec(),
        query: ddl.query.clone(),
        db: ddl.table.target_db().into(),
        table: ddl.table.target_name().into(),
        floor: 1,
        id: None,
        session_id: 0,
        target_table_id: None,
        indexes: vec![],
        submitted: true,
        done: false,
        adoption: None,
    }
}

#[test]
fn only_one_schema_only_create_of_the_exact_target_can_be_replayed() {
    let normal = ddl("replay", "t", 100);
    assert!(replayable_create(&normal, &job(&normal), true));
    for query in [
        "CREATE OR REPLACE TABLE replay.t (id INT)",
        "CREATE TEMPORARY TABLE replay.t (id INT)",
        "CREATE EXTERNAL TABLE replay.t (id INT)",
        "CREATE TABLE replay.t AS SELECT 1 AS id",
        "CREATE TABLE replay.t LIKE replay.source",
        "CREATE TABLE replay.t CLONE replay.source",
        "CREATE TABLE replay.t(id INT); DROP TABLE replay.other",
        "CREATE TABLE other.t(id INT)",
        "CREATE TABLE replay.other(id INT)",
        "CREATE TABLE t(id INT)",
        "TRUNCATE TABLE replay.t",
        "RENAME TABLE replay.t TO replay.other",
        "ALTER TABLE replay.t ADD COLUMN n INT",
        "not valid SQL",
    ] {
        let mut candidate = normal.clone();
        candidate.query = query.into();
        assert!(
            !replayable_create(&candidate, &job(&candidate), true),
            "{query}"
        );
    }
    let mut quoted = ddl("含`号", "t`表", 100);
    quoted.query = "CREATE TABLE `含``号`.`t``表` (id INT PRIMARY KEY)".into();
    assert!(replayable_create(&quoted, &job(&quoted), true));
}

#[test]
fn create_replay_requires_durable_identity_replay_and_no_known_or_adopted_job() {
    for mutation in 0..12 {
        let mut ddl = ddl("replay", "t", 100);
        let mut job = job(&ddl);
        let mut replay = true;
        match mutation {
            0 => replay = false,
            1 => ddl.job["type"] = json!(5),
            2 => job.submitted = false,
            3 => job.done = true,
            4 => job.id = Some(17),
            5 => {
                job.adoption = Some(adoption::Proof {
                    table_id: 1,
                    schema: json!({}),
                })
            }
            6 => job.ts += 1,
            7 => job.hash[0] ^= 1,
            8 => job.query.push(' '),
            9 => job.db.push('x'),
            10 => job.table.push('x'),
            _ => ddl.ts += 1,
        }
        assert!(
            !replayable_create(&ddl, &job, replay),
            "mutation {mutation}"
        );
    }
}

#[test]
fn only_missing_job_errors_select_create_recovery() {
    let missing = anyhow::Error::new(MissingJob {
        feed: "feed".into(),
        ts: 100,
    })
    .context("outer operation");
    assert!(missing.is::<MissingJob>());
    let query = "CREATE TABLE replay.t(id INT)";
    let duplicate = vec![
        (10, "create table".into(), "done".into(), query.into()),
        (11, "create table".into(), "running".into(), query.into()),
    ];
    let ambiguous = matching_job(query, duplicate, None).unwrap_err();
    assert!(!ambiguous.is::<MissingJob>());
    assert!(!anyhow::Error::new(std::io::Error::other("transport")).is::<MissingJob>());
}

/// Called by the existing owned real SQL control test (TiDB only). No default
/// ignore is added; all SQL and metadata stay inside its disposable scope.
pub(crate) async fn real_cases(
    pool: &Arc<Pool>,
    parent: &Authority,
    feed: &str,
    scope: &str,
    target: &str,
    pd_endpoint: &str,
    observer: &mut MySqlConnection,
) -> Value {
    let version: String = sqlx::query_scalar("SELECT VERSION()")
        .fetch_one(&mut *observer)
        .await
        .unwrap();
    if !version.contains("TiDB") {
        return json!({"applicable":false});
    }
    let mut results = Vec::new();
    for action in [
        "absent",
        "late-create",
        "mismatched-schema",
        "checkpoint",
        "stale-owner",
    ] {
        let name = format!("create_{}", action.replace('-', "_"));
        let case_feed = format!("{feed}/create-replay/{action}");
        let case_role = format!("{case_feed}/owner");
        let authority = parent
            .assign(
                &case_role,
                b"create-replay".to_vec(),
                &parent.local_capture_id,
            )
            .await
            .unwrap();
        let mut pd = crate::source::Pd::connect(pd_endpoint).await.unwrap();
        let (physical, logical) = pd.tso().await.unwrap();
        let ts = (physical as u64) << 18 | logical as u64;
        let ddl = ddl(scope, &name, ts);
        let hash = Sha256::digest(ddl.query.as_bytes()).to_vec();
        let floor: u64 = sqlx::query_scalar(
            "SELECT CAST(COALESCE(MAX(JOB_ID),0) AS UNSIGNED) FROM information_schema.ddl_jobs",
        )
        .fetch_one(&mut *observer)
        .await
        .unwrap();
        sqlx::query("INSERT INTO tidb_cdc.checkpoints(feed,ts,schema_json) VALUES(?,?,?)")
            .bind(&case_feed)
            .bind(ts - 1)
            .bind("{}")
            .execute(&mut *observer)
            .await
            .unwrap();
        sqlx::query("INSERT INTO tidb_cdc.ddl_jobs(feed,ts,query_hash,query_text,db_name,table_name,job_floor,session_id,index_names,submitted,done) VALUES(?,?,?,?,?,?,?,0,'[]',TRUE,FALSE)")
            .bind(&case_feed).bind(ts).bind(&hash).bind(&ddl.query).bind(scope).bind(&name).bind(floor).execute(&mut *observer).await.unwrap();
        let (entered, waiting) = oneshot::channel();
        let (resume, continue_after) = oneshot::channel();
        assert!(HOOKS
            .lock()
            .unwrap()
            .insert(
                case_feed.clone(),
                Hook {
                    entered,
                    resume: continue_after
                }
            )
            .is_none());
        let mut session = sql_control::Session::open(
            pool.clone(),
            Some(&authority),
            &case_feed,
            format!("{case_feed}/ddl"),
        )
        .await
        .unwrap();
        let (_stop, mut control) = Control::new(String::new());
        control.authority = Some(authority.clone());
        control.downstream = target.into();
        let task = tokio::spawn({
            let feed = case_feed.clone();
            let ddl = ddl.clone();
            async move {
                let result =
                    execute(&ddl, &mut session, &feed, true, &mut control, &mut pd, None).await;
                (result, session)
            }
        });
        tokio::time::timeout(Duration::from_secs(5), waiting)
            .await
            .unwrap()
            .unwrap();
        match action {
            "late-create" => {
                observer.execute(ddl.query.as_str()).await.unwrap();
                observer
                    .execute(
                        format!(
                            "INSERT INTO `{scope}`.`{name}`(id,v,added) VALUES(7,'preserved',3)"
                        )
                        .as_str(),
                    )
                    .await
                    .unwrap();
            }
            "mismatched-schema" => {
                observer
                    .execute(
                        format!("CREATE TABLE `{scope}`.`{name}`(id BIGINT PRIMARY KEY)").as_str(),
                    )
                    .await
                    .unwrap();
                observer
                    .execute(format!("INSERT INTO `{scope}`.`{name}` VALUES(7)").as_str())
                    .await
                    .unwrap();
            }
            "checkpoint" => {
                sqlx::query("UPDATE tidb_cdc.checkpoints SET ts=? WHERE feed=?")
                    .bind(ts)
                    .bind(&case_feed)
                    .execute(&mut *observer)
                    .await
                    .unwrap();
            }
            "stale-owner" => {
                parent
                    .assign(&case_role, b"moved".to_vec(), &parent.local_capture_id)
                    .await
                    .unwrap();
            }
            _ => (),
        }
        resume.send(()).unwrap();
        let (result, session) = tokio::time::timeout(Duration::from_secs(15), task)
            .await
            .unwrap()
            .unwrap();
        let error = result.as_ref().err().map(|e| format!("{e:#}"));
        let done: bool = sqlx::query_scalar(
            "SELECT done FROM tidb_cdc.ddl_jobs WHERE feed=? AND ts=? AND query_hash=?",
        )
        .bind(&case_feed)
        .bind(ts)
        .bind(&hash)
        .fetch_one(&mut *observer)
        .await
        .unwrap();
        if matches!(action, "absent" | "late-create") {
            result.unwrap();
            assert!(done);
            let mut session = session;
            ddl.validate_result(&mut session).await.unwrap();
            session.finish().await.unwrap();
            let rows: i64 = sqlx::query_scalar(&format!("SELECT COUNT(*) FROM `{scope}`.`{name}`"))
                .fetch_one(&mut *observer)
                .await
                .unwrap();
            assert_eq!(rows, i64::from(action == "late-create"));
        } else {
            assert!(result.is_err() && !done, "{action}: {error:?}");
            drop(session);
            if action == "checkpoint" {
                assert!(error.as_ref().unwrap().contains("after its checkpoint"));
            }
            if action == "mismatched-schema" {
                let rows: i64 =
                    sqlx::query_scalar(&format!("SELECT COUNT(*) FROM `{scope}`.`{name}`"))
                        .fetch_one(&mut *observer)
                        .await
                        .unwrap();
                assert_eq!(rows, 1);
            }
        }
        parent.check().await.unwrap();
        results.push(json!({"case":action,"done":done,"error":error,"source_ts":ts}));
    }
    json!({"applicable":true,"cases":results,"submitted_before_sql_recovered":true,"late_create_rows_preserved":true,"mismatched_schema_rejected":true,"checkpoint_and_stale_owner_rejected":true})
}

// Actual TiDB replay cases share the disposable scope and parent authority.
fn index_ddl(scope: &str, name: &str, ts: u64) -> Ddl {
    let mut job = ddl(scope, name, ts).job;
    job["type"] = json!(7);
    job["query"] = json!(format!(
        "ALTER TABLE {}.{} ADD INDEX `idx_added` (`added`)",
        crate::codec::quote(scope),
        crate::codec::quote(name)
    ));
    job["binlog"]["TableInfo"]["index_info"] = json!([{"id":1,"idx_name":{"O":"idx_added","L":"idx_added"},"tbl_name":{"O":name,"L":name.to_lowercase()},"idx_cols":[{"name":{"O":"added","L":"added"},"offset":2,"length":-1}],"state":5,"index_type":1,"is_unique":false,"is_primary":false,"is_invisible":false}]);
    job["binlog"]["TableInfo"]["max_idx_id"] = json!(1);
    let before = ddl(scope, name, ts).table;
    Ddl::from_job(job, ts, &before).unwrap()
}

pub(crate) async fn real_index_cases(
    pool: &Arc<Pool>,
    parent: &Authority,
    feed: &str,
    scope: &str,
    target: &str,
    pd_endpoint: &str,
    observer: &mut MySqlConnection,
) -> Value {
    let version: String = sqlx::query_scalar("SELECT VERSION()")
        .fetch_one(&mut *observer)
        .await
        .unwrap();
    if !version.contains("TiDB") {
        return json!({"applicable":false});
    }
    let mut results = Vec::new();
    for action in [
        "absent",
        "late-index",
        "mismatched-index",
        "checkpoint",
        "stale-owner",
    ] {
        let name = format!("index_{}", action.replace('-', "_"));
        let case_feed = format!("{feed}/index-replay/{action}");
        let case_role = format!("{case_feed}/owner");
        let authority = parent
            .assign(
                &case_role,
                b"index-replay".to_vec(),
                &parent.local_capture_id,
            )
            .await
            .unwrap();
        let mut pd = crate::source::Pd::connect(pd_endpoint).await.unwrap();
        let (physical, logical) = pd.tso().await.unwrap();
        let ts = (physical as u64) << 18 | logical as u64;
        let create = ddl(scope, &name, ts);
        observer.execute(create.query.as_str()).await.unwrap();
        observer
            .execute(format!("INSERT INTO `{scope}`.`{name}` VALUES(7,'preserved',3)").as_str())
            .await
            .unwrap();
        let ddl = index_ddl(scope, &name, ts);
        let hash = Sha256::digest(ddl.query.as_bytes()).to_vec();
        let floor: u64 = sqlx::query_scalar(
            "SELECT CAST(COALESCE(MAX(JOB_ID),0) AS UNSIGNED) FROM information_schema.ddl_jobs",
        )
        .fetch_one(&mut *observer)
        .await
        .unwrap();
        sqlx::query("INSERT INTO tidb_cdc.checkpoints(feed,ts,schema_json) VALUES(?,?,?)")
            .bind(&case_feed)
            .bind(ts - 1)
            .bind("{}")
            .execute(&mut *observer)
            .await
            .unwrap();
        sqlx::query("INSERT INTO tidb_cdc.ddl_jobs(feed,ts,query_hash,query_text,db_name,table_name,job_floor,session_id,index_names,submitted,done) VALUES(?,?,?,?,?,?,?,0,'[\"idx_added\"]',TRUE,FALSE)").bind(&case_feed).bind(ts).bind(&hash).bind(&ddl.query).bind(scope).bind(&name).bind(floor).execute(&mut *observer).await.unwrap();
        let mut session = sql_control::Session::open(
            pool.clone(),
            Some(&authority),
            &case_feed,
            format!("{case_feed}/ddl"),
        )
        .await
        .unwrap();
        let (_stop, mut control) = Control::new(String::new());
        control.authority = Some(authority.clone());
        control.downstream = target.into();
        // The first case returns the old MissingJob error directly, so the
        // unchanged production counterfactual fails for the actual reason.
        let result = if action == "absent" {
            execute(
                &ddl,
                &mut session,
                &case_feed,
                true,
                &mut control,
                &mut pd,
                None,
            )
            .await
        } else {
            let (entered, waiting) = oneshot::channel();
            let (resume, continue_after) = oneshot::channel();
            assert!(HOOKS
                .lock()
                .unwrap()
                .insert(
                    case_feed.clone(),
                    Hook {
                        entered,
                        resume: continue_after
                    }
                )
                .is_none());
            let task = tokio::spawn({
                let feed = case_feed.clone();
                let ddl = ddl.clone();
                async move {
                    let result =
                        execute(&ddl, &mut session, &feed, true, &mut control, &mut pd, None).await;
                    (result, session)
                }
            });
            tokio::time::timeout(Duration::from_secs(5), waiting)
                .await
                .unwrap()
                .unwrap();
            match action {
                "late-index" => {
                    observer.execute(ddl.query.as_str()).await.unwrap();
                }
                "mismatched-index" => {
                    observer
                        .execute(
                            format!("ALTER TABLE `{scope}`.`{name}` ADD INDEX idx_added(v(8))")
                                .as_str(),
                        )
                        .await
                        .unwrap();
                }
                "checkpoint" => {
                    sqlx::query("UPDATE tidb_cdc.checkpoints SET ts=? WHERE feed=?")
                        .bind(ts)
                        .bind(&case_feed)
                        .execute(&mut *observer)
                        .await
                        .unwrap();
                }
                "stale-owner" => {
                    parent
                        .assign(&case_role, b"moved".to_vec(), &parent.local_capture_id)
                        .await
                        .unwrap();
                }
                _ => unreachable!(),
            }
            resume.send(()).unwrap();
            let (outcome, returned) = tokio::time::timeout(Duration::from_secs(15), task)
                .await
                .unwrap()
                .unwrap();
            session = returned;
            outcome
        };
        let error = result.as_ref().err().map(|e| format!("{e:#}"));
        let tracked_status = || {
            sqlx::query_as::<_, (Option<u64>, bool)>(
                "SELECT job_id,done FROM tidb_cdc.ddl_jobs WHERE feed=? AND ts=? AND query_hash=?",
            )
            .bind(&case_feed)
            .bind(ts)
            .bind(&hash)
        };
        let (native_job, mut done) = tracked_status().fetch_one(&mut *observer).await.unwrap();
        let accepted_running = result.is_ok() && !done;
        if matches!(action, "absent" | "late-index") {
            assert!(
                result.is_ok(),
                "missing submitted named index must converge: {action}: {error:?}"
            );
            if !done {
                assert_eq!(action, "absent");
                assert!(
                    native_job.is_some(),
                    "accepted index has no native job identity"
                );
                validate(&mut session, &case_feed, &ddl.table)
                    .await
                    .unwrap();
                let blocked = [(scope.to_owned(), name.clone())];
                let (_stop, mut refresh_control) = Control::new(String::new());
                refresh_control.authority = Some(authority.clone());
                tokio::time::timeout(
                    Duration::from_secs(15),
                    refresh(
                        &mut session,
                        &case_feed,
                        ts + 1,
                        Some(&blocked),
                        &[&ddl.table],
                        &refresh_control,
                    ),
                )
                .await
                .unwrap()
                .unwrap();
                let converged = tracked_status().fetch_one(&mut *observer).await.unwrap();
                assert_eq!(converged, (native_job, true));
                done = converged.1;
            }
            assert!(done, "{action}: native index job did not converge");
            ddl.validate_result(&mut session).await.unwrap();
            session.finish().await.unwrap();
        } else {
            assert!(result.is_err() && !done, "{action}: {error:?}");
            drop(session);
            if action == "checkpoint" {
                assert!(error.as_ref().unwrap().contains("after its checkpoint"));
            }
        }
        let rows: Vec<(i64, String, i32)> =
            sqlx::query_as(&format!("SELECT id,v,added FROM `{scope}`.`{name}`"))
                .fetch_all(&mut *observer)
                .await
                .unwrap();
        assert_eq!(rows, vec![(7, "preserved".into(), 3)]);
        let checkpoint: u64 =
            sqlx::query_scalar("SELECT ts FROM tidb_cdc.checkpoints WHERE feed=?")
                .bind(&case_feed)
                .fetch_one(&mut *observer)
                .await
                .unwrap();
        assert_eq!(checkpoint, if action == "checkpoint" { ts } else { ts - 1 });
        parent.check().await.unwrap();
        results.push(json!({"case":action,"done":done,"error":error,"source_ts":ts,"rows_preserved":true,"checkpoint_unchanged":true,"accepted_running":accepted_running,"native_job":native_job}));
    }
    json!({"applicable":true,"cases":results,"missing_submission_recovered":true,"late_index_converges":true,"mismatched_index_rejected":true,"checkpoint_and_stale_owner_rejected":true,"rows_preserved":true})
}

fn index_job(ddl: &Ddl) -> Job {
    let mut job = job(ddl);
    job.indexes = vec!["idx_added".into()];
    job
}
#[test]
fn only_one_named_nonunique_index_matching_the_exact_source_can_be_replayed() {
    let normal = index_ddl("replay", "t", 100);
    assert!(replayable_index(&normal, &index_job(&normal), true));
    for query in [
        "ALTER TABLE replay.t ADD KEY idx_added(added)",
        "ALTER TABLE `replay`.`t` ADD INDEX `idx_added` USING BTREE (`added`)",
    ] {
        let mut ddl = normal.clone();
        ddl.query = query.into();
        assert!(replayable_index(&ddl, &index_job(&ddl), true), "{query}");
    }
    for query in [
        "ALTER TABLE replay.t ADD INDEX(added)",
        "ALTER TABLE replay.t ADD UNIQUE INDEX idx_added(added)",
        "ALTER TABLE replay.t ADD INDEX other(added)",
        "ALTER TABLE replay.t ADD INDEX idx_added(id)",
        "ALTER TABLE replay.t ADD INDEX idx_added(added DESC)",
        "ALTER TABLE replay.t ADD INDEX idx_added(added) COMMENT 'extra'",
        "ALTER TABLE replay.t ADD INDEX idx_added(added),ADD COLUMN other INT",
        "ALTER TABLE replay.t ADD INDEX idx_added(added),ADD INDEX n(v)",
        "ALTER TABLE replay.t ADD INDEX idx_added(added);DROP TABLE replay.other",
        "ALTER TABLE replay.t ADD INDEX idx_added((added+1))",
        "ALTER TABLE replay.t ADD INDEX idx_added(v(8))",
        "ALTER TABLE replay.t ADD INDEX idx_added(added) INVISIBLE",
        "ALTER TABLE replay.t ADD INDEX idx_added(added) WHERE added>0",
        "ALTER TABLE other.t ADD INDEX idx_added(added)",
        "ALTER TABLE replay.other ADD INDEX idx_added(added)",
        "ALTER TABLE t ADD INDEX idx_added(added)",
        "CREATE INDEX idx_added ON replay.t(added)",
        "ALTER TABLE replay.t DROP INDEX idx_added",
        "TRUNCATE TABLE replay.t",
        "invalid SQL",
    ] {
        let mut ddl = normal.clone();
        ddl.query = query.into();
        assert!(!replayable_index(&ddl, &index_job(&ddl), true), "{query}");
    }
}
#[test]
fn index_replay_retains_durable_identity_and_rejects_known_or_adopted_jobs() {
    for mutation in 0..14 {
        let mut ddl = index_ddl("replay", "t", 100);
        let mut job = index_job(&ddl);
        let mut replay = true;
        match mutation {
            0 => replay = false,
            1 => ddl.job["type"] = json!(8),
            2 => job.submitted = false,
            3 => job.done = true,
            4 => job.id = Some(17),
            5 => {
                job.adoption = Some(adoption::Proof {
                    table_id: 1,
                    schema: json!({}),
                })
            }
            6 => job.ts += 1,
            7 => job.hash[0] ^= 1,
            8 => job.query.push(' '),
            9 => job.db.push('x'),
            10 => job.table.push('x'),
            11 => ddl.ts += 1,
            12 => job.indexes.clear(),
            _ => job.indexes.push("other".into()),
        }
        assert!(!replayable_index(&ddl, &job, replay), "mutation {mutation}");
    }
}

fn rename_ddl(scope: &str, old: &str, new: &str) -> Ddl {
    let before = ddl(scope, old, 100).table;
    let mut source: Value =
        serde_json::from_str(include_str!("../../../tests/fixtures/add-column-job.json")).unwrap();
    source["type"] = json!(14);
    source["schema_name"] = json!(scope);
    source["table_name"] = json!(old);
    source["table_id"] = json!(before.id);
    source["query"] = json!(format!(
        "RENAME TABLE {} TO {}.{}",
        before.qualified,
        crate::codec::quote(scope),
        crate::codec::quote(new)
    ));
    source["binlog"]["TableInfo"]["name"] = json!({"O":new,"L":new.to_lowercase()});
    Ddl::from_job(source, 100, &before).unwrap()
}
#[test]
fn native_single_rename_excludes_swaps_cross_schema_noops_and_other_statements() {
    let normal = rename_ddl("db", "old", "new");
    assert!(normal.single_rename());
    assert!(rename_ddl("库`名", "旧`表", "新`表").single_rename());
    assert!(!rename_ddl("db", "same", "SAME").single_rename());
    for query in [
        "RENAME TABLE db.old TO other.new",
        "RENAME TABLE db.old TO db.new,db.b TO db.a",
        "RENAME TABLE db.old TO db.new;DROP TABLE db.x",
        "ALTER TABLE db.old RENAME TO db.new",
    ] {
        let mut candidate = normal.clone();
        candidate.query = query.into();
        assert!(!candidate.single_rename(), "{query}");
    }
    let mut candidate = normal.clone();
    candidate.renamed_from = None;
    assert!(!candidate.single_rename());
    candidate = normal.clone();
    candidate.job["type"] = json!(4);
    assert!(!candidate.single_rename());
}
#[test]
fn native_rename_replay_requires_exact_unfinished_intent_without_a_known_job() {
    let ddl = rename_ddl("db", "old", "new");
    let mut original = job(&ddl);
    original.floor = 42;
    assert!(replayable_rename(&ddl, &original, true));
    assert_eq!(original.floor, 42);
    assert!(!replayable_rename(&ddl, &original, false));
    let mut changed = job(&ddl);
    changed.id = Some(43);
    assert!(!replayable_rename(&ddl, &changed, true));
    changed = job(&ddl);
    changed.done = true;
    assert!(!replayable_rename(&ddl, &changed, true));
    changed = job(&ddl);
    changed.query.push(' ');
    assert!(!replayable_rename(&ddl, &changed, true));
    changed = job(&ddl);
    changed.hash[0] ^= 1;
    assert!(!replayable_rename(&ddl, &changed, true));
    changed = job(&ddl);
    changed.table = "other".into();
    assert!(!replayable_rename(&ddl, &changed, true));
}

fn drop_column_ddl(scope: &str, name: &str, ts: u64) -> Ddl {
    let before = ddl(scope, name, ts);
    let mut source = before.job;
    source["type"] = json!(6);
    source["query"] = json!(format!(
        "ALTER TABLE {}.{} DROP COLUMN added",
        crate::codec::quote(scope),
        crate::codec::quote(name)
    ));
    source["binlog"]["TableInfo"]["cols"]
        .as_array_mut()
        .unwrap()
        .retain(|column| column["name"]["O"] != "added");
    Ddl::from_job(source, ts, &before.table).unwrap()
}

#[test]
fn missing_drop_column_replay_requires_exact_single_column_and_expected_absence() {
    let ddl = drop_column_ddl("db", "t", 100);
    assert!(!ddl.table.columns.iter().any(|c| c.name == "added"));
    assert!(replayable_drop_column(&ddl, &job(&ddl), true));
    assert!(!replayable_drop_column(&ddl, &job(&ddl), false));
    for query in [
        "ALTER TABLE db.t DROP COLUMN id",
        "ALTER TABLE other.t DROP COLUMN added",
        "ALTER TABLE db.other DROP COLUMN added",
        "ALTER TABLE db.t DROP COLUMN added CASCADE",
        "ALTER TABLE db.t DROP COLUMN added, DROP COLUMN v",
        "ALTER TABLE db.t DROP COLUMN added; DROP TABLE db.t",
        "TRUNCATE TABLE db.t",
        "DROP TABLE db.t",
    ] {
        let mut changed = ddl.clone();
        changed.query = query.into();
        assert!(
            !replayable_drop_column(&changed, &job(&changed), true),
            "{query}"
        );
    }
    for mutation in 0..9 {
        let mut changed = job(&ddl);
        match mutation {
            0 => changed.ts += 1,
            1 => changed.hash[0] ^= 1,
            2 => changed.query.push(' '),
            3 => changed.db.push('x'),
            4 => changed.table.push('x'),
            5 => changed.id = Some(17),
            6 => changed.done = true,
            7 => changed.submitted = false,
            _ => {
                changed.adoption = Some(adoption::Proof {
                    table_id: 1,
                    schema: json!({}),
                })
            }
        }
        assert!(
            !replayable_drop_column(&ddl, &changed, true),
            "mutation {mutation}"
        );
    }
}

fn drop_index_ddl(scope: &str, name: &str, ts: u64) -> Ddl {
    let before = index_ddl(scope, name, ts);
    let mut source = before.job.clone();
    source["type"] = json!(8);
    source["query"] = json!(format!(
        "DROP INDEX `idx_added` ON {}.{}",
        crate::codec::quote(scope),
        crate::codec::quote(name)
    ));
    source["binlog"]["TableInfo"]["index_info"] = json!([]);
    Ddl::from_job(source, ts, &before.table).unwrap()
}

#[test]
fn missing_drop_index_replay_requires_exact_named_secondary_index_and_expected_absence() {
    let ddl = drop_index_ddl("db", "t", 100);
    assert!(replayable_drop_index(&ddl, &job(&ddl), true));
    assert!(!replayable_drop_index(&ddl, &job(&ddl), false));
    for query in [
        "ALTER TABLE db.t DROP INDEX idx_added",
        "DROP INDEX idx_added ON db.t",
    ] {
        let mut candidate = ddl.clone();
        candidate.query = query.into();
        assert!(
            replayable_drop_index(&candidate, &job(&candidate), true),
            "{query}"
        );
    }
    for query in [
        "DROP INDEX idx_added ON other.t",
        "DROP INDEX idx_added ON db.other",
        "DROP INDEX idx_added ON t",
        "DROP INDEX PRIMARY ON db.t",
        "ALTER TABLE db.t DROP PRIMARY KEY",
        "ALTER TABLE db.t DROP FOREIGN KEY idx_added",
        "ALTER TABLE db.t DROP INDEX idx_added, DROP COLUMN added",
        "DROP INDEX idx_added ON db.t; DROP TABLE db.t",
        "DROP TABLE db.t",
        "TRUNCATE TABLE db.t",
    ] {
        let mut candidate = ddl.clone();
        candidate.query = query.into();
        assert!(
            !replayable_drop_index(&candidate, &job(&candidate), true),
            "{query}"
        );
    }
    let mut still_present = ddl.clone();
    still_present.table = index_ddl("db", "t", 100).table;
    assert!(!replayable_drop_index(
        &still_present,
        &job(&still_present),
        true
    ));
    for mutation in 0..10 {
        let mut changed = job(&ddl);
        let mut candidate = ddl.clone();
        match mutation {
            0 => changed.ts += 1,
            1 => changed.hash[0] ^= 1,
            2 => changed.query.push(' '),
            3 => changed.db.push('x'),
            4 => changed.table.push('x'),
            5 => changed.id = Some(17),
            6 => changed.done = true,
            7 => changed.submitted = false,
            8 => {
                changed.adoption = Some(adoption::Proof {
                    table_id: 1,
                    schema: json!({}),
                })
            }
            _ => candidate.job["type"] = json!(6),
        }
        assert!(
            !replayable_drop_index(&candidate, &changed, true),
            "mutation {mutation}"
        );
    }
}

pub(crate) async fn real_drop_cases(
    pool: &Arc<Pool>,
    parent: &Authority,
    feed: &str,
    scope: &str,
    target: &str,
    pd_endpoint: &str,
    observer: &mut MySqlConnection,
    index: bool,
) -> Value {
    let version: String = sqlx::query_scalar("SELECT VERSION()")
        .fetch_one(&mut *observer)
        .await
        .unwrap();
    if !version.contains("TiDB") {
        return json!({"applicable":false});
    }
    let mut results = Vec::new();
    for action in [
        "absent",
        "late-drop",
        "mismatched-schema",
        "checkpoint",
        "stale-owner",
    ] {
        let kind = if index { "index" } else { "column" };
        let name = format!("drop_{kind}_{}", action.replace('-', "_"));
        let case_feed = format!("{feed}/drop-{kind}-replay/{action}");
        let role = format!("{case_feed}/owner");
        let authority = parent
            .assign(
                &role,
                format!("drop-{kind}").into_bytes(),
                &parent.local_capture_id,
            )
            .await
            .unwrap();
        let mut pd = crate::source::Pd::connect(pd_endpoint).await.unwrap();
        let (physical, logical) = pd.tso().await.unwrap();
        let ts = (physical as u64) << 18 | logical as u64;
        let create = ddl(scope, &name, ts);
        observer.execute(create.query.as_str()).await.unwrap();
        observer
            .execute(format!("INSERT INTO `{scope}`.`{name}` VALUES(7,'preserved',3)").as_str())
            .await
            .unwrap();
        if index {
            observer
                .execute(index_ddl(scope, &name, ts).query.as_str())
                .await
                .unwrap();
        }
        let ddl = if index {
            drop_index_ddl(scope, &name, ts)
        } else {
            drop_column_ddl(scope, &name, ts)
        };
        let hash = Sha256::digest(ddl.query.as_bytes()).to_vec();
        let floor: u64 = sqlx::query_scalar(
            "SELECT CAST(COALESCE(MAX(JOB_ID),0) AS UNSIGNED) FROM information_schema.ddl_jobs",
        )
        .fetch_one(&mut *observer)
        .await
        .unwrap();
        sqlx::query("INSERT INTO tidb_cdc.checkpoints(feed,ts,schema_json) VALUES(?,?,?)")
            .bind(&case_feed)
            .bind(ts - 1)
            .bind("{}")
            .execute(&mut *observer)
            .await
            .unwrap();
        sqlx::query("INSERT INTO tidb_cdc.ddl_jobs(feed,ts,query_hash,query_text,db_name,table_name,job_floor,session_id,index_names,submitted,done) VALUES(?,?,?,?,?,?,?,0,'[]',TRUE,FALSE)")
            .bind(&case_feed).bind(ts).bind(&hash).bind(&ddl.query).bind(scope).bind(&name).bind(floor).execute(&mut *observer).await.unwrap();
        let mut session = sql_control::Session::open(
            pool.clone(),
            Some(&authority),
            &case_feed,
            format!("{case_feed}/ddl"),
        )
        .await
        .unwrap();
        let (_stop, mut control) = Control::new(String::new());
        control.authority = Some(authority.clone());
        control.downstream = target.into();
        let result = if action == "absent" {
            execute(
                &ddl,
                &mut session,
                &case_feed,
                true,
                &mut control,
                &mut pd,
                None,
            )
            .await
        } else {
            let (waiting, resume) = pause_missing(&case_feed);
            let task = tokio::spawn({
                let feed = case_feed.clone();
                let ddl = ddl.clone();
                async move {
                    let result =
                        execute(&ddl, &mut session, &feed, true, &mut control, &mut pd, None).await;
                    (result, session)
                }
            });
            tokio::time::timeout(Duration::from_secs(5), waiting)
                .await
                .unwrap()
                .unwrap();
            match action {
                "late-drop" => {
                    observer.execute(ddl.query.as_str()).await.unwrap();
                }
                "mismatched-schema" => {
                    observer.execute(ddl.query.as_str()).await.unwrap();
                    observer
                        .execute(
                            format!("ALTER TABLE `{scope}`.`{name}` ADD COLUMN unrelated INT")
                                .as_str(),
                        )
                        .await
                        .unwrap();
                }
                "checkpoint" => {
                    sqlx::query("UPDATE tidb_cdc.checkpoints SET ts=? WHERE feed=?")
                        .bind(ts)
                        .bind(&case_feed)
                        .execute(&mut *observer)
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
            let (outcome, returned) = tokio::time::timeout(Duration::from_secs(15), task)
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
        .bind(&case_feed)
        .bind(ts)
        .bind(&hash)
        .fetch_one(&mut *observer)
        .await
        .unwrap();
        if matches!(action, "absent" | "late-drop") {
            assert!(result.is_ok() && done, "{action}: {error:?}");
            ddl.validate_result(&mut session).await.unwrap();
            session.finish().await.unwrap();
        } else {
            assert!(result.is_err() && !done, "{action}: {error:?}");
            drop(session);
            if action == "checkpoint" {
                assert!(error.as_ref().unwrap().contains("after its checkpoint"));
            }
        }
        let rows: Vec<(i64, String)> =
            sqlx::query_as(&format!("SELECT id,v FROM `{scope}`.`{name}`"))
                .fetch_all(&mut *observer)
                .await
                .unwrap();
        assert_eq!(rows, vec![(7, "preserved".into())]);
        let count_query = if index {
            "SELECT COUNT(*) FROM information_schema.statistics WHERE table_schema=? AND table_name=? AND index_name='idx_added'"
        } else {
            "SELECT COUNT(*) FROM information_schema.columns WHERE table_schema=? AND table_name=? AND column_name='added'"
        };
        let column_count: i64 = sqlx::query_scalar(count_query)
            .bind(scope)
            .bind(&name)
            .fetch_one(&mut *observer)
            .await
            .unwrap();
        assert_eq!(
            column_count,
            i64::from(matches!(action, "checkpoint" | "stale-owner"))
        );
        let checkpoint: u64 =
            sqlx::query_scalar("SELECT ts FROM tidb_cdc.checkpoints WHERE feed=?")
                .bind(&case_feed)
                .fetch_one(&mut *observer)
                .await
                .unwrap();
        assert_eq!(checkpoint, if action == "checkpoint" { ts } else { ts - 1 });
        parent.check().await.unwrap();
        let mut result = json!({"case":action,"done":done,"error":error,"source_ts":ts,"rows_preserved":true,"checkpoint_unchanged":true});
        result[if index {
            "index_present"
        } else {
            "column_present"
        }] = json!(column_count > 0);
        results.push(result);
    }
    json!({"applicable":true,"cases":results,"missing_submission_recovered":true,"late_drop_converges":true,"mismatched_schema_rejected":true,"checkpoint_and_stale_owner_rejected":true,"rows_preserved":true})
}
