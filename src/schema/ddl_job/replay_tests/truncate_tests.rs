use super::*;
use sqlx::Connection;

fn truncate_ddl(scope: &str, name: &str, ts: u64) -> Ddl {
    let mut ddl = ddl(scope, name, ts);
    ddl.job["type"] = json!(11);
    ddl.query = format!("TRUNCATE TABLE {}", ddl.table.qualified);
    ddl
}

#[test]
fn missing_truncate_requires_an_exact_physical_intent() {
    let mut ddl = truncate_ddl("test", "t", 100);
    assert!(truncate::plain(&ddl));
    let mut pending = job(&ddl);
    assert!(!truncate::same_intent(&ddl, &pending));
    pending.target_table_id = Some(45);
    pending.session_id = 31;
    assert!(truncate::same_intent(&ddl, &pending));
    pending.table = "other".into();
    assert!(!truncate::same_intent(&ddl, &pending));
    ddl.query.push_str(" PARTITION p0");
    assert!(!truncate::plain(&ddl));
}

pub(crate) async fn real_truncate_cases(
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
        return json!({"applicable": false});
    }
    let mut cases = Vec::new();
    for (case, error) in [
        ("unsent", None),
        ("late_job", None),
        ("replaced_table", Some("table incarnation changed")),
        ("live_session", Some("session has not drained")),
        ("checkpoint", Some("after its checkpoint")),
    ] {
        let name = format!("truncate_{case}");
        let case_feed = format!("{feed}/truncate/{case}");
        let authority = parent
            .assign(
                &format!("{case_feed}/owner"),
                b"truncate-replay".to_vec(),
                &parent.local_capture_id,
            )
            .await
            .unwrap();
        let mut pd = crate::source::Pd::connect(pd_endpoint).await.unwrap();
        let (physical, logical) = pd.tso().await.unwrap();
        let ts = (physical as u64) << 18 | logical as u64;
        let create = ddl(scope, &name, ts);
        observer.execute(create.query.as_str()).await.unwrap();
        let ddl = truncate_ddl(scope, &name, ts);
        assert!(truncate::plain(&ddl));
        let populate = format!(
            "INSERT INTO {} (id,v) VALUES(7,'kept')",
            ddl.table.qualified
        );
        observer.execute(populate.as_str()).await.unwrap();
        let before = truncate::target(observer, scope, &name)
            .await
            .unwrap()
            .unwrap();
        let floor: u64 = sqlx::query_scalar(
            "SELECT CAST(COALESCE(MAX(JOB_ID),0) AS UNSIGNED) FROM information_schema.ddl_jobs",
        )
        .fetch_one(&mut *observer)
        .await
        .unwrap();
        let old = crate::sql_sink::connect(target).await.unwrap();
        let mut old = Some(old);
        let previous: u64 = sqlx::query_scalar("SELECT CONNECTION_ID()")
            .fetch_one(old.as_mut().unwrap())
            .await
            .unwrap();
        if case != "live_session" {
            old.take().unwrap().close().await.unwrap();
        }
        let hash = Sha256::digest(ddl.query.as_bytes()).to_vec();
        sqlx::query("INSERT INTO tidb_cdc.checkpoints(feed,ts,schema_json) VALUES(?,?,'{}')")
            .bind(&case_feed)
            .bind(ts - 1)
            .execute(&mut *observer)
            .await
            .unwrap();
        sqlx::query("INSERT INTO tidb_cdc.ddl_jobs(feed,ts,query_hash,query_text,db_name,table_name,job_floor,session_id,target_table_id,index_names,submitted,done) VALUES(?,?,?,?,?,?,?,?,?,'[]',TRUE,FALSE)")
            .bind(&case_feed).bind(ts).bind(&hash).bind(&ddl.query).bind(scope).bind(&name)
            .bind(floor).bind(previous).bind(before).execute(&mut *observer).await.unwrap();
        let (waiting, resume) = pause_missing(&case_feed);
        let (_stop, mut control) = Control::new(String::new());
        control.authority = Some(authority.clone());
        let mut session = sql_control::Session::open(
            pool.clone(),
            Some(&authority),
            &case_feed,
            format!("{case_feed}/ddl"),
        )
        .await
        .unwrap();
        let task = tokio::spawn({
            let case_feed = case_feed.clone();
            let ddl = ddl.clone();
            async move {
                let result = execute(
                    &ddl,
                    &mut session,
                    &case_feed,
                    true,
                    &mut control,
                    &mut pd,
                    None,
                )
                .await;
                session.finish().await.unwrap();
                result
            }
        });
        tokio::time::timeout(Duration::from_secs(8), waiting)
            .await
            .unwrap()
            .unwrap();
        match case {
            "late_job" | "replaced_table" => {
                let sql = if case == "late_job" {
                    crate::worker::ddl_sql(&case_feed, &ddl.query)
                } else {
                    ddl.query.clone()
                };
                observer.execute(sql.as_str()).await.unwrap();
                observer.execute(populate.as_str()).await.unwrap();
            }
            "checkpoint" => {
                sqlx::query("UPDATE tidb_cdc.checkpoints SET ts=? WHERE feed=?")
                    .bind(ts)
                    .bind(&case_feed)
                    .execute(&mut *observer)
                    .await
                    .unwrap();
            }
            _ => (),
        }
        resume.send(()).unwrap();
        let result = tokio::time::timeout(Duration::from_secs(20), task)
            .await
            .unwrap()
            .unwrap();
        match error {
            Some(expected) => {
                let error = result.unwrap_err();
                assert!(format!("{error:#}").contains(expected), "{case}: {error:#}");
            }
            None => result.unwrap(),
        }
        let done: bool = sqlx::query_scalar(
            "SELECT done FROM tidb_cdc.ddl_jobs WHERE feed=? AND ts=? AND query_hash=?",
        )
        .bind(&case_feed)
        .bind(ts)
        .bind(&hash)
        .fetch_one(&mut *observer)
        .await
        .unwrap();
        assert_eq!(done, error.is_none());
        let rows: i64 =
            sqlx::query_scalar(&format!("SELECT COUNT(*) FROM {}", ddl.table.qualified))
                .fetch_one(&mut *observer)
                .await
                .unwrap();
        assert_eq!(rows, i64::from(case != "unsent"));
        let after = truncate::target(observer, scope, &name)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            before == after,
            matches!(case, "live_session" | "checkpoint")
        );
        let jobs: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM information_schema.ddl_jobs WHERE JOB_ID>? AND DB_NAME=? AND TABLE_NAME=? AND JOB_TYPE='truncate table'")
            .bind(floor).bind(scope).bind(&name).fetch_one(&mut *observer).await.unwrap();
        assert_eq!(
            jobs,
            i64::from(matches!(case, "unsent" | "late_job" | "replaced_table"))
        );
        if let Some(connection) = old {
            connection.close().await.unwrap();
        }
        cases.push(json!({"case": case, "done": done, "rows": rows, "native_jobs": jobs}));
    }
    json!({"applicable": true, "cases": cases})
}
