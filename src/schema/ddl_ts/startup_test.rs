use super::*;
use crate::cdcpb::event::{LogType, Row as EventRow};
use serde_json::{json, Value};

#[test]
fn merged_ranges_select_independent_source_positions_without_leaking_them_to_siblings() {
    let span = |start, end| crate::source::Span {
        table_id: 13,
        start: vec![start],
        end: vec![end],
    };
    let left = span(1, 2);
    let right = span(2, 3);
    let mut recovery = Startup::default();
    recovery.positions.insert(
        13,
        Start {
            ts: 30,
            ..Default::default()
        },
    );
    recovery.ranges.insert(
        crate::span_sink::identity(13, "left", &left),
        Start {
            ts: 60,
            skip_syncpoint: true,
            skip_dml: false,
        },
    );
    recovery.ranges.insert(
        crate::span_sink::identity(13, "right", &right),
        Start {
            ts: 80,
            skip_syncpoint: false,
            skip_dml: true,
        },
    );
    let selected = recovery.for_range(13, "left", &left, 10);
    assert_eq!(selected.position(13, 10), 60);
    assert!(selected.positions[&13].skip_syncpoint);
    assert!(selected.ranges.is_empty());
    assert_eq!(
        recovery.for_range(13, "right", &right, 10).position(13, 10),
        80
    );
    assert_eq!(
        recovery
            .for_range(13, "unknown", &left, 10)
            .position(13, 10),
        30
    );
    assert_eq!(
        recovery.for_range(14, "left", &left, 10).position(13, 10),
        30
    );
    let later = recovery.for_range(13, "left", &left, 90);
    assert_eq!(later.position(13, 90), 90);
    assert!(!later.positions[&13].skip_syncpoint);
}

#[test]
fn native_dispatcher_skip_flag_is_separate_from_the_subscription_lower_bound() {
    let start = super::startup::Start {
        ts: 99,
        skip_dml: true,
        skip_syncpoint: false,
    };
    assert_eq!(
        [99, 100, 101]
            .into_iter()
            .filter(|ts| !start.skips_dml(*ts))
            .collect::<Vec<_>>(),
        vec![99, 101]
    );
    let disabled = super::startup::Start {
        skip_dml: false,
        ..start
    };
    assert!(!disabled.skips_dml(100));
}

#[tokio::test]
#[ignore = "requires STARTUP_ROWS_TEST_TARGET and MIXED_TEST_PD"]
async fn real_native_startup_row_boundaries() {
    let uri = std::env::var("STARTUP_ROWS_TEST_TARGET").unwrap();
    let mut down = crate::sql_sink::connect(&uri).await.unwrap();
    crate::configure_session(&mut down).await.unwrap();
    crate::worker::metadata(&mut down).await.unwrap();
    let mut pd = crate::source::Pd::connect(&std::env::var("MIXED_TEST_PD").unwrap())
        .await
        .unwrap();
    let mut findings = Vec::new();
    // Exact event timestamps and skip flags from the two native dispatcher
    // tests. The final case also checks the ordinary lower-bound behavior.
    for (name, skip, offsets, expected) in [
        (
            "subscription_and_native_skip_dml",
            true,
            vec![0, 1, 2],
            vec![3i64],
        ),
        ("native_skip_dml_disabled", false, vec![1], vec![2i64]),
        (
            "ordinary_start_boundary",
            false,
            vec![0, 1, 2],
            vec![2i64, 3],
        ),
    ] {
        let token = uuid::Uuid::new_v4().simple().to_string();
        let db = format!("startup_rows_{token}");
        let feed = format!("{}:startup-rows:{token}", pd.cluster_id);
        let mut info: Value =
            serde_json::from_str::<Value>(include_str!("../../../tests/fixtures/add-column-job.json"))
                .unwrap()["binlog"]["TableInfo"]
                .clone();
        info["cols"].as_array_mut().unwrap().truncate(2);
        for column in info["cols"].as_array_mut().unwrap() {
            column["type"]["Tp"] = json!(3);
            column["type"]["Flen"] = json!(11);
            column["type"]["Charset"] = json!("binary");
            column["type"]["Collate"] = json!("binary");
        }
        let table = Table::from_value(&info, &db, "items").unwrap();
        info["id"] = json!(123456);
        let jobs = Table::from_value(&info, "mysql", "tidb_ddl_job").unwrap();
        down.execute(format!("CREATE DATABASE {}", crate::codec::quote(&db)).as_str())
            .await
            .unwrap();
        down.execute(table.create_sql(0).unwrap().as_str())
            .await
            .unwrap();
        let (physical, logical) = pd.tso().await.unwrap();
        let start = ((physical as u64) << 18 | logical as u64) - 10;
        pd.protect(&feed, start - 1).await.unwrap();
        sqlx::query("INSERT INTO tidb_cdc.checkpoints VALUES(?,?,?)")
            .bind(&feed)
            .bind(start - 1)
            .bind(&table.fingerprint)
            .execute(&mut down)
            .await
            .unwrap();
        let mut config = crate::worker::Config::from_env().unwrap();
        config.downstream = uri.clone();
        config.mq = None;
        let (_stop, mut control) = Control::new(config.upstream.clone());
        control.configure(&config);
        control.safe_mode = true;
        control.recovery.positions.insert(
            table.id,
            super::startup::Start {
                ts: start,
                skip_dml: skip,
                skip_syncpoint: false,
            },
        );
        let temporary = std::env::temp_dir().join(format!("native-startup-{token}"));
        let mut pipeline = crate::pipeline::Pipeline::new(
            [1],
            start - 1,
            &feed,
            &temporary,
            Default::default(),
            Default::default(),
        )
        .await
        .unwrap();
        pipeline.store.begin().await.unwrap();
        for offset in &offsets {
            let id = *offset + 1;
            let mut key = table.prefix.clone();
            key.extend_from_slice(&((id as u64) ^ (1 << 63)).to_be_bytes());
            let value = vec![128, 0, 1, 0, 0, 0, 2, 1, 0, id as u8];
            let row = EventRow {
                r#type: LogType::Committed as i32,
                op_type: 1,
                key,
                value,
                start_ts: start - 5,
                commit_ts: start + *offset as u64,
                ..Default::default()
            };
            if *offset == 2 {
                let mut prewrite = row.clone();
                prewrite.r#type = LogType::Prewrite as i32;
                prewrite.commit_ts = 0;
                pipeline.push(1, prewrite).await.unwrap();
                let mut commit = row;
                commit.r#type = LogType::Commit as i32;
                commit.value.clear();
                pipeline.push(1, commit).await.unwrap();
            } else {
                pipeline.push(1, row).await.unwrap();
            }
        }
        pipeline
            .push(
                1,
                EventRow {
                    r#type: LogType::Initialized as i32,
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        pipeline.store.finish().await.unwrap();
        crate::delivery::flush(
            &mut down,
            &table,
            start + 2,
            &mut pipeline,
            &mut control,
            &mut pd,
            &jobs,
        )
        .await
        .unwrap();
        let ids: Vec<i64> =
            sqlx::query_scalar(format!("SELECT id FROM {} ORDER BY id", table.qualified).as_str())
                .fetch_all(&mut down)
                .await
                .unwrap();
        assert_eq!(ids, expected, "{name}");
        let checkpoint: u64 =
            sqlx::query_scalar("SELECT ts FROM tidb_cdc.checkpoints WHERE feed=?")
                .bind(&feed)
                .fetch_one(&mut down)
                .await
                .unwrap();
        assert_eq!(checkpoint, start + 2);
        findings.push(json!({"name":name,"skip_dml":skip,"normalized_start":99,"normalized_events":offsets.iter().map(|t|99+t).collect::<Vec<_>>(),"accepted_ids":ids,"checkpoint_committed":true,"pre_init_commit_matching":offsets.contains(&2)}));
        drop(pipeline);
        drop(control);
        down.execute(format!("DROP DATABASE {}", crate::codec::quote(&db)).as_str())
            .await
            .unwrap();
        sqlx::query("DELETE FROM tidb_cdc.checkpoints WHERE feed=?")
            .bind(&feed)
            .execute(&mut down)
            .await
            .unwrap();
        pd.release(&feed).await.unwrap();
    }
    std::fs::write(
        std::env::var("STARTUP_ROWS_PROOF").unwrap(),
        json!({"completed":true,"findings":findings}).to_string(),
    )
    .unwrap();
}
