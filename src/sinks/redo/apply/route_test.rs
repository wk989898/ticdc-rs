use super::*;
use serde_json::{json, Value};

fn rules() -> crate::table_route::Spec {
    crate::table_route::Spec::from_replica(&json!({"sink":{"dispatchers":[{"matcher":["*.*"],"target-schema":"{schema}_dst","target-table":"{table}_dst"}]}})).unwrap()
}
fn database(db: &str, kind: u64) -> Value {
    json!({"type":kind,"schema_name":db,"binlog":{"DBInfo":{"id":42,"db_name":{"O":db,"L":db},"charset":"utf8mb4","collate":"utf8mb4_bin"}}})
}
fn view(db: &str, other: &str) -> Value {
    json!({"type":21,"schema_name":db,"table_name":"v","sql_mode":0,
        "query":"CREATE ALGORITHM=MERGE SQL SECURITY INVOKER VIEW v AS SELECT 1",
        "binlog":{"TableInfo":{"id":43,"name":{"O":"v","L":"v"},"charset":"utf8mb4","view":{
            "view_select":format!("SELECT a.id AS id,b.v AS v,'{db}.base literal' AS note FROM `{db}`.base AS a JOIN `{other}`.other AS b ON a.id=b.id"),
            "view_algorithm":1,"view_security":1,"view_checkoption":1,"view_cols":[]}}}})
}
fn frame(job: &Value, rules: &crate::table_route::Spec, before: Vec<Value>) -> Record {
    let ddl = crate::schema_ddl::prepare_routed(job, 100, rules).unwrap();
    let record = Record::ddl(
        ddl.table.target_db(),
        ddl.table.target_name(),
        0,
        100,
        job["type"].as_u64().unwrap(),
        &ddl.query,
        Extension {
            job: Some(job.clone()),
            table_route: rules.clone(),
            before,
            ..Default::default()
        },
    )
    .unwrap();
    Record::decode(&record.encode().unwrap()).unwrap()
}

fn archive_table(db: &str, name: &str, id: i64, weak: bool) -> Table {
    let fixture: Value = serde_json::from_str(include_str!(
        "../../../../tests/fixtures/sql-batch-native.json"
    ))
    .unwrap();
    let mut schema = fixture["tables"][if weak { "weak" } else { "pk" }].clone();
    schema["id"] = id.into();
    schema["charset"] = "utf8mb4".into();
    schema["collate"] = "utf8mb4_bin".into();
    for column in schema["cols"].as_array_mut().unwrap() {
        column["type"]["Charset"] = "binary".into();
        column["type"]["Collate"] = "binary".into();
    }
    let mut table = Table::from_value_mode(&schema, db, name, weak).unwrap();
    rules()
        .compile()
        .unwrap()
        .project_table(&mut table)
        .unwrap();
    table
}
fn archive_row(table: &Table, ts: u64, values: &[i64], delete: bool) -> Record {
    let values: Vec<String> = values.iter().map(ToString::to_string).collect();
    Record::from_values(
        table,
        ts - 1,
        ts,
        table.id,
        (!delete).then_some(values.as_slice()),
        delete.then_some(values.as_slice()),
        None,
        None,
        delete.then_some(values.clone()),
    )
    .unwrap()
}
fn archive_schema(table: &Table) -> Value {
    serde_json::from_str(&table.fingerprint).unwrap()
}
fn archive_object(job: &Value, ts: u64) -> Record {
    let ddl = crate::schema_ddl::prepare_routed(job, ts, &rules()).unwrap();
    Record::ddl(
        ddl.table.target_db(),
        ddl.table.target_name(),
        0,
        ts,
        job["type"].as_u64().unwrap(),
        &ddl.query,
        Extension {
            job: Some(job.clone()),
            table_route: rules(),
            ..Default::default()
        },
    )
    .unwrap()
}
fn archive_ddl(job: Value, ts: u64, before: &[&Table], after: &[&Table]) -> Record {
    let kind = job["type"].as_u64().unwrap();
    let query = rules()
        .compile()
        .unwrap()
        .rewrite_ddl(
            job["query"].as_str().unwrap(),
            job["schema_name"].as_str().unwrap(),
            kind,
        )
        .unwrap();
    let table = after.first().or_else(|| before.first()).unwrap();
    Record::ddl(
        table.target_db(),
        table.target_name(),
        table.id,
        ts,
        kind,
        &query,
        Extension {
            job: Some(job),
            table_route: rules(),
            before: before.iter().map(|t| archive_schema(t)).collect(),
            after: after.iter().map(|t| archive_schema(t)).collect(),
            ..Default::default()
        },
    )
    .unwrap()
}

#[tokio::test]
#[ignore = "requires TABLE_ROUTE_TEST_TARGET and retained TABLE_ROUTE_TEST_DIRECTORY"]
async fn real_routed_archives_resume_after_ddl_before_checkpoint_without_source_names() {
    use crate::redo::archive::Writer;
    use std::{fs, path::PathBuf};
    let uri = std::env::var("TABLE_ROUTE_TEST_TARGET").unwrap();
    let directory = PathBuf::from(std::env::var("TABLE_ROUTE_TEST_DIRECTORY").unwrap());
    fs::create_dir_all(&directory).unwrap();
    for native_only in [false, true] {
        let suffix = uuid::Uuid::new_v4().simple().to_string();
        let source = format!("archive_src_{suffix}");
        let target = format!("{source}_dst");
        let base = archive_table(&source, "base", 41, false);
        let weak = archive_table(&source, "weak", 51, true);
        let renamed = archive_table(&source, "renamed", 41, false);
        let weak_new = archive_table(&source, "weak_new", 51, true);
        let truncated = archive_table(&source, "renamed", 42, false);
        let source_info = |table: &Table| {
            let mut schema: Value =
                serde_json::from_str(&table.source_table().unwrap().fingerprint).unwrap();
            schema["name"] = json!({"O":table.name,"L":table.name});
            schema
        };
        let rename = json!({"type":47,"table_id":41,"schema_name":source,
            "query":format!("RENAME TABLE `{source}`.base TO `{source}`.renamed,`{source}`.weak TO `{source}`.weak_new"),
            "involving_schema_info":[{"database":source,"table":"base"},{"database":source,"table":"renamed"},{"database":source,"table":"weak"},{"database":source,"table":"weak_new"}],
            "binlog":{"MultipleTableInfos":[source_info(&renamed),source_info(&weak_new)]}});
        let mut view_job = view(&source, &source);
        view_job["binlog"]["TableInfo"]["view"]["view_select"] =
            format!("SELECT b.id AS id,b.u AS u,b.v AS v FROM `{source}`.renamed AS b").into();
        let mut drop_view = view_job.clone();
        drop_view["type"] = 24.into();
        let truncate = json!({"type":11,"table_id":41,"schema_name":source,"table_name":"renamed","query":format!("TRUNCATE TABLE `{source}`.renamed"),"binlog":{"TableInfo":source_info(&truncated)}});
        let absent = |table: &Table| {
            let mut absent = Table::absent_mode(&source, &table.name, table.force_replicate);
            rules()
                .compile()
                .unwrap()
                .project_table(&mut absent)
                .unwrap();
            absent
        };
        let removed = absent(&truncated);
        let weak_removed = absent(&weak_new);
        let drop_table = |table: &Table| json!({"type":4,"table_id":table.id,"schema_name":source,"table_name":table.name,"query":format!("DROP TABLE {}",table.qualified)});
        let mut records = vec![archive_object(&database(&source, 1), 20)];
        for table in [&base, &weak] {
            records.push(
                Record::ddl(
                    table.target_db(),
                    table.target_name(),
                    table.id,
                    30,
                    3,
                    &table.create_sql(0).unwrap(),
                    Extension {
                        after: vec![archive_schema(table)],
                        ..Default::default()
                    },
                )
                .unwrap(),
            );
        }
        records.extend([
            archive_row(&base, 40, &[1, 10, 100], false),
            archive_row(&base, 40, &[2, 20, 200], false),
            archive_row(&weak, 40, &[1, 10, 100], false),
            archive_row(&weak, 40, &[1, 10, 100], false),
            archive_ddl(rename.clone(), 50, &[&base, &weak], &[&renamed, &weak_new]),
            archive_row(&renamed, 60, &[3, 30, 300], false),
            archive_row(&weak_new, 60, &[1, 10, 100], true),
            archive_object(&view_job, 70),
            archive_ddl(truncate, 75, &[&renamed], &[&truncated]),
            archive_row(&truncated, 76, &[9, 90, 900], false),
            archive_object(&drop_view, 80),
            archive_ddl(drop_table(&truncated), 90, &[&truncated], &[&removed]),
            archive_ddl(drop_table(&weak_new), 90, &[&weak_new], &[&weak_removed]),
            archive_object(&database(&source, 2), 100),
        ]);
        let meta = Meta::new(10, json!({"snapshot":false,"table_route":rules()})).unwrap();
        let indexed = directory.join(format!("{suffix}-indexed"));
        let mut writer = Writer::open(&indexed, Some(meta.clone()), 16 << 20)
            .await
            .unwrap();
        writer.begin().await.unwrap();
        for record in records {
            writer.append(vec![record]).await.unwrap();
        }
        writer.commit(meta.capture.clone(), 110, 10).await.unwrap();
        writer.close().await.unwrap();
        let path = if native_only {
            let path = directory.join(format!("{suffix}-native"));
            fs::create_dir(&path).unwrap();
            for entry in fs::read_dir(&indexed).unwrap() {
                let entry = entry.unwrap();
                let name = entry.file_name();
                let name = name.to_str().unwrap();
                if name.ends_with(".log") || name.ends_with(".meta") {
                    fs::copy(entry.path(), path.join(name)).unwrap();
                }
            }
            assert!(!path.join("archive.sqlite").exists());
            path
        } else {
            indexed
        };
        let location = Location::file(&path).unwrap();
        let mut reader = Reader::open_location(&location).await.unwrap();
        let restored_meta = reader.meta().await.unwrap();
        let mut restored = reader.batch(50, 0, 64 << 10).await.unwrap();
        assert_eq!(restored.len(), 1);
        let (rename_seq, rename_record) = restored.remove(0);
        let ext = rename_record.extension().unwrap().unwrap();
        assert_eq!(ext.job.as_ref(), Some(&rename));
        assert_eq!(ext.table_route, rules());
        assert_eq!(ext.before[0]["id"], 41);
        assert_eq!(ext.before[1]["id"], 51);
        let renamed_meta = Table::from_value(&ext.after[0], "", "").unwrap();
        assert_eq!(renamed_meta.db, source);
        assert_eq!(renamed_meta.target_db(), target);
        assert_eq!(renamed_meta.id, 41);
        let truncated_row = reader.batch(76, 0, 64 << 10).await.unwrap();
        assert_eq!(truncated_row.len(), 1);
        assert_eq!(
            truncated_row[0]
                .1
                .value
                .get("row")
                .get("row")
                .get("table")
                .get("tbl-id")
                .int()
                .unwrap(),
            42
        );
        reader.close().await.unwrap();
        let (_stop, receiver) = watch::channel(false);
        let options = Options {
            bytes: 64 << 10,
            start: None,
            disk_bytes: 16 << 20,
        };
        assert_eq!(
            once(
                &location,
                &uri,
                options,
                Some(40),
                receiver.clone(),
                None,
                None
            )
            .await
            .unwrap(),
            40
        );
        let (mut down, checkpoint, _) =
            connect_replay(&uri, &restored_meta, None, None, Some(&location), None)
                .await
                .unwrap();
        assert_eq!(checkpoint, 40);
        for table in [&base, &weak] {
            let count: i64 = sqlx::query_scalar(
                format!("SELECT COUNT(*) FROM {}", table.target_qualified()).as_str(),
            )
            .fetch_one(&mut down)
            .await
            .unwrap();
            assert_eq!(count, 2);
        }
        let barrier: u64 =
            sqlx::query_scalar("SELECT ts FROM tidb_cdc.redo_checkpoints WHERE id=?")
                .bind(&restored_meta.id)
                .fetch_one(&mut down)
                .await
                .unwrap();
        assert!(
            barrier < checkpoint,
            "ordinary replay advanced the SQL barrier"
        );
        let mut reader = Reader::open_location(&location).await.unwrap();
        align_barrier(&mut down, &reader, &restored_meta.id, checkpoint)
            .await
            .unwrap();
        reader.close().await.unwrap();
        // A completed durable DDL intent with the old root checkpoint is the
        // state left by process loss between implicit-commit SQL and ack.
        ddl_record(
            &mut down,
            &restored_meta,
            40,
            50,
            rename_seq,
            &rename_record,
        )
        .await
        .unwrap();
        let pending: (u64, i64, i64) = sqlx::query_as(
            "SELECT ts,seq,CAST(done AS SIGNED) FROM tidb_cdc.redo_pending WHERE id=?",
        )
        .bind(&restored_meta.id)
        .fetch_one(&mut down)
        .await
        .unwrap();
        assert_eq!(pending, (50, rename_seq, 1));
        let checkpoint: u64 =
            sqlx::query_scalar("SELECT ts FROM tidb_cdc.redo_checkpoints WHERE id=?")
                .bind(&restored_meta.id)
                .fetch_one(&mut down)
                .await
                .unwrap();
        assert_eq!(checkpoint, 40);
        fs::write(path.join("interrupted-rename.json"),serde_json::to_vec_pretty(&json!({"id":restored_meta.id,"checkpoint":checkpoint,"ts":50,"seq":rename_seq,"done":1})).unwrap()).unwrap();
        down.close().await.unwrap();
        for boundary in [70, 70, 79, 79] {
            assert_eq!(
                once(
                    &location,
                    &uri,
                    options,
                    Some(boundary),
                    receiver.clone(),
                    None,
                    None
                )
                .await
                .unwrap(),
                boundary
            );
            let mut down = crate::sql_sink::connect(&uri).await.unwrap();
            let rows:Vec<(i64,i64,i64)>=sqlx::query_as(format!("SELECT CAST(id AS SIGNED),CAST(u AS SIGNED),CAST(v AS SIGNED) FROM {}.v_dst ORDER BY id",quote(&target)).as_str()).fetch_all(&mut down).await.unwrap();
            assert_eq!(
                rows,
                if boundary == 70 {
                    vec![(1, 10, 100), (2, 20, 200), (3, 30, 300)]
                } else {
                    vec![(9, 90, 900)]
                }
            );
            let weak_count: i64 = sqlx::query_scalar(
                format!("SELECT COUNT(*) FROM {}", weak_new.target_qualified()).as_str(),
            )
            .fetch_one(&mut down)
            .await
            .unwrap();
            assert_eq!(weak_count, 1);
            let pending: i64 =
                sqlx::query_scalar("SELECT COUNT(*) FROM tidb_cdc.redo_pending WHERE id=?")
                    .bind(&restored_meta.id)
                    .fetch_one(&mut down)
                    .await
                    .unwrap();
            assert_eq!(pending, 0);
            down.close().await.unwrap();
        }
        let mut down = crate::sql_sink::connect(&uri).await.unwrap();
        down.execute(
            format!(
                "CREATE TABLE {}.sentinel(id INT PRIMARY KEY)",
                quote(&target)
            )
            .as_str(),
        )
        .await
        .unwrap();
        down.execute(format!("INSERT INTO {}.sentinel VALUES(99)", quote(&target)).as_str())
            .await
            .unwrap();
        down.close().await.unwrap();
        for _ in 0..2 {
            assert_eq!(
                once(
                    &location,
                    &uri,
                    options,
                    Some(110),
                    receiver.clone(),
                    None,
                    None
                )
                .await
                .unwrap(),
                110
            );
        }
        let mut down = crate::sql_sink::connect(&uri).await.unwrap();
        let kept: i32 =
            sqlx::query_scalar(format!("SELECT id FROM {}.sentinel", quote(&target)).as_str())
                .fetch_one(&mut down)
                .await
                .unwrap();
        assert_eq!(kept, 99);
        let objects: Vec<String> = sqlx::query_scalar(
            "SELECT CAST(TABLE_NAME AS CHAR) FROM information_schema.tables WHERE table_schema=?",
        )
        .bind(&target)
        .fetch_all(&mut down)
        .await
        .unwrap();
        assert_eq!(objects, ["sentinel"]);
        let absent: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM information_schema.schemata WHERE schema_name=?",
        )
        .bind(&source)
        .fetch_one(&mut down)
        .await
        .unwrap();
        assert_eq!(absent, 0);
        let members: Vec<String> = sqlx::query_scalar(
            "SELECT CAST(table_name AS CHAR) FROM tidb_cdc.table_members WHERE feed=?",
        )
        .bind(feed(&restored_meta.id))
        .fetch_all(&mut down)
        .await
        .unwrap();
        assert_eq!(members.len(), 5);
        assert!(members
            .iter()
            .all(|name| name.starts_with(&format!("{target}."))));
        let result = json!({"source":source,"target":target,"archive":path,"id":restored_meta.id,"native_only":native_only,"final_checkpoint":110,"source_physical_ids":[41,42,51],"rename_root_checkpoint_before_recovery":40,"weak_rows_after_delete":1,"completed":true});
        fs::write(
            path.join("routing-replay-verification.json"),
            serde_json::to_vec_pretty(&result).unwrap(),
        )
        .unwrap();
        println!("TABLE_ROUTE_ARCHIVE_RECEIPT {result}");
    }
}

#[test]
fn cold_object_frames_keep_source_metadata_and_validate_target_name_overlays() {
    let rules = rules();
    let job = view("source", "other");
    let record = frame(
        &job,
        &rules,
        vec![json!({"db_name":"source","table_name":"base","id":51})],
    );
    let ddl = record.value.get("ddl");
    assert_eq!(
        ddl.get("table-name").get("db-name").text().unwrap(),
        "source_dst"
    );
    assert_eq!(
        ddl.get("table-name").get("tbl-name").text().unwrap(),
        "v_dst"
    );
    let names = ddl.get("ddl").get("blocked-table-names").array().unwrap();
    assert_eq!(names.len(), 1);
    assert_eq!(names[0].get("schema-name").text().unwrap(), "source_dst");
    assert_eq!(names[0].get("table-name").text().unwrap(), "base_dst");
    let ext = record.extension().unwrap().unwrap();
    assert_eq!(ext.job.as_ref(), Some(&job));
    assert_eq!(ext.before[0]["id"], 51);
    assert_eq!(ext.table_route, rules);
    let mut wrong = ext.before[0].clone();
    wrong["ticdc_rs_target"] = json!({"schema":"wrong","table":"base_dst"});
    assert!(ext.target_name(&wrong).is_err());
    let legacy = Extension {
        before: vec![
            json!({"db_name":"s","table_name":"t","ticdc_rs_target":{"schema":"d","table":"r"}}),
        ],
        ..Default::default()
    };
    assert_eq!(
        legacy.target_names().unwrap(),
        [("d".into(), "r".into())].into()
    );
    assert!(serde_json::to_value(Extension::default())
        .unwrap()
        .get("table_route")
        .is_none());
}

#[tokio::test]
#[ignore = "requires TABLE_ROUTE_TEST_TARGET real MySQL or TiDB"]
async fn real_routed_objects_survive_cold_frames_and_preserve_unselected_targets() {
    use sqlx::Executor;
    let uri = std::env::var("TABLE_ROUTE_TEST_TARGET").unwrap();
    let rules = rules();
    for cold in [false, true] {
        let suffix = uuid::Uuid::new_v4().simple().to_string();
        let db = format!("object_src_{suffix}");
        let other = format!("object_other_{suffix}");
        let target = format!("{db}_dst");
        let other_target = format!("{other}_dst");
        let id = uuid::Uuid::new_v4().to_string();
        let mut down = crate::sql_sink::connect(&uri).await.unwrap();
        crate::configure_session(&mut down).await.unwrap();
        crate::worker::metadata(&mut down).await.unwrap();
        for source in [&db, &other] {
            let job = database(source, 1);
            if cold {
                execute_ddl(&mut down, &id, 1, &frame(&job, &rules, vec![]), false)
                    .await
                    .unwrap();
            } else {
                crate::schema_ddl::prepare_routed(&job, 100, &rules)
                    .unwrap()
                    .execute(&mut down, "object-test", false)
                    .await
                    .unwrap();
            }
        }
        down.execute(
            format!(
                "CREATE TABLE {}.base_dst (id INT PRIMARY KEY);",
                quote(&target)
            )
            .as_str(),
        )
        .await
        .unwrap();
        down.execute(
            format!(
                "CREATE TABLE {}.other_dst (id INT PRIMARY KEY,v VARCHAR(40));",
                quote(&other_target)
            )
            .as_str(),
        )
        .await
        .unwrap();
        down.execute(format!("INSERT INTO {}.base_dst VALUES(7)", quote(&target)).as_str())
            .await
            .unwrap();
        down.execute(
            format!(
                "INSERT INTO {}.other_dst VALUES(7,'payload')",
                quote(&other_target)
            )
            .as_str(),
        )
        .await
        .unwrap();
        let job = view(&db, &other);
        let original = job.clone();
        for replay in [false, true] {
            // A fresh connection and decoded native frame model independent
            // cold DDL execution. Durable archive restart is tested separately.
            down = crate::sql_sink::connect(&uri).await.unwrap();
            crate::configure_session(&mut down).await.unwrap();
            if cold {
                execute_ddl(&mut down, &id, 2, &frame(&job, &rules, vec![]), replay)
                    .await
                    .unwrap();
            } else {
                crate::schema_ddl::prepare_routed(&job, 100, &rules)
                    .unwrap()
                    .execute(&mut down, "object-test", replay)
                    .await
                    .unwrap();
            }
            crate::view_ddl::validate_catalog(&mut down, &job, true, &rules)
                .await
                .unwrap();
            let rows: Vec<(i32, String, String)> = sqlx::query_as(
                format!(
                    "SELECT id,CAST(v AS CHAR),CAST(note AS CHAR) FROM {}.v_dst",
                    quote(&target)
                )
                .as_str(),
            )
            .fetch_all(&mut down)
            .await
            .unwrap();
            assert_eq!(rows, [(7, "payload".into(), format!("{db}.base literal"))]);
            assert_eq!(job, original);
        }
        let alter = database(&db, 26);
        if cold {
            execute_ddl(&mut down, &id, 3, &frame(&alter, &rules, vec![]), false)
                .await
                .unwrap();
        } else {
            crate::schema_ddl::prepare_routed(&alter, 100, &rules)
                .unwrap()
                .execute(&mut down, "object-test", false)
                .await
                .unwrap();
        }
        if cold {
            down.execute(
                format!(
                    "CREATE TABLE {}.sentinel (id INT PRIMARY KEY)",
                    quote(&target)
                )
                .as_str(),
            )
            .await
            .unwrap();
            down.execute(format!("INSERT INTO {}.sentinel VALUES(99)", quote(&target)).as_str())
                .await
                .unwrap();
        }
        let drop = database(&db, 2);
        if cold {
            let before = vec![
                json!({"db_name":db,"table_name":"base","id":51}),
                json!({"db_name":db,"table_name":"v","view":job["binlog"]["TableInfo"]["view"]}),
            ];
            execute_ddl(&mut down, &id, 4, &frame(&drop, &rules, before), false)
                .await
                .unwrap();
            let kept: i32 =
                sqlx::query_scalar(format!("SELECT id FROM {}.sentinel", quote(&target)).as_str())
                    .fetch_one(&mut down)
                    .await
                    .unwrap();
            assert_eq!(kept, 99);
            let removed:i64=sqlx::query_scalar("SELECT COUNT(*) FROM information_schema.tables WHERE table_schema=? AND table_name IN ('base_dst','v_dst')").bind(&target).fetch_one(&mut down).await.unwrap();
            assert_eq!(removed, 0);
        } else {
            crate::schema_ddl::prepare_routed(&drop, 100, &rules)
                .unwrap()
                .execute(&mut down, "object-test", false)
                .await
                .unwrap();
        }
        let absent: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM information_schema.schemata WHERE schema_name IN (?,?)",
        )
        .bind(&db)
        .bind(&other)
        .fetch_one(&mut down)
        .await
        .unwrap();
        assert_eq!(absent, 0);
        let other_rows: i64 = sqlx::query_scalar(
            format!("SELECT COUNT(*) FROM {}.other_dst", quote(&other_target)).as_str(),
        )
        .fetch_one(&mut down)
        .await
        .unwrap();
        assert_eq!(other_rows, 1);
        println!("TABLE_ROUTE_OBJECT_RECEIPT {{\"source\":\"{db}\",\"target\":\"{target}\",\"cold\":{cold}}}");
    }
}
