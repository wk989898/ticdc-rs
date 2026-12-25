use super::*;
use crate::{codec::Table, redo::msgpack::Value as M};

fn field<'a>(value: &'a mut M, key: &str) -> &'a mut M {
    let M::Map(fields) = value else {
        panic!("expected map")
    };
    &mut fields
        .iter_mut()
        .find(|(name, _)| matches!(name,M::String(name) if name==key))
        .unwrap()
        .1
}
fn at(mut record: Record, ts: u64) -> Record {
    *field(field(field(&mut record.value, "row"), "row"), "commit-ts") = M::UInt(ts);
    record
}
fn row(ts: u64, handle: u64) -> Record {
    at(super::super::tests::weak_row(handle), ts)
}

#[test]
fn member_order_counts_and_total_budget_are_bounded() {
    assert!(validate(10, &[]).is_err());
    for members in [
        vec![Member { ts: 10, rows: 1 }],
        vec![Member { ts: 20, rows: 0 }],
        vec![Member {
            ts: 20,
            rows: u64::MAX,
        }],
        vec![Member { ts: 20, rows: 1 }, Member { ts: 20, rows: 1 }],
        vec![Member { ts: 30, rows: 1 }, Member { ts: 20, rows: 1 }],
    ] {
        assert!(validate(10, &members).is_err());
    }
    let members: Vec<_> = (11..=42).map(|ts| Member { ts, rows: 1 }).collect();
    assert_eq!(validate(10, &members).unwrap(), 42);
    let mut extra = members;
    extra.push(Member { ts: 43, rows: 1 });
    assert!(validate(10, &extra).is_err());
}

#[test]
fn staging_and_accepted_copies_share_the_configured_disk_budget() {
    for bytes in [0, 1, 63, 1024, 1 << 20, 64 << 20, usize::MAX] {
        for disk_bytes in [
            0,
            1,
            2,
            3,
            1024,
            1 << 20,
            16 << 20,
            64 << 20,
            128 << 20,
            u64::MAX,
        ] {
            let reserved = budget(apply::Options {
                bytes,
                disk_bytes,
                start: None,
            });
            assert!(reserved <= bytes as u64 && reserved <= MAX_BYTES);
            assert!(reserved.checked_mul(2).unwrap() <= disk_bytes);
            if bytes > 0 && disk_bytes >= 2 {
                assert!(reserved > 0);
            }
        }
    }
}

#[test]
fn cursor_orders_by_tso_then_sequence_and_requires_every_declared_row() {
    let members = [Member { ts: 20, rows: 2 }, Member { ts: 30, rows: 1 }];
    let shape = root_shape(&row(20, 1)).unwrap();
    let mut cursor = Cursor::new(10, &members).unwrap();
    assert!(!cursor.accept(900, &row(20, 1), &shape).unwrap());
    assert!(cursor.finish().is_err());
    assert!(!cursor.accept(901, &row(20, 2), &shape).unwrap());
    assert!(cursor.finish().is_err());
    // A later source timestamp may have a smaller archive sequence.
    assert!(cursor.accept(1, &row(30, 1), &shape).unwrap());
    cursor.finish().unwrap();
    for input in [
        vec![(900, 20), (900, 20)],
        vec![(900, 20), (1, 30)],
        vec![(900, 20), (901, 20), (902, 20)],
        vec![(900, 20), (901, 20), (1, 40)],
    ] {
        let mut cursor = Cursor::new(10, &members).unwrap();
        assert!(input
            .into_iter()
            .try_for_each(|(seq, ts)| cursor.accept(seq, &row(ts, 1), &shape).map(|_| ()))
            .is_err());
    }
}

#[test]
fn cursor_rejects_schema_changes_keys_outside_geometry_and_legacy_rows() {
    let first = row(20, 1);
    let shape = root_shape(&first).unwrap();
    let members = [Member { ts: 20, rows: 1 }, Member { ts: 30, rows: 1 }];
    let mut changed = row(30, 1);
    let mut extension = changed.extension().unwrap().unwrap();
    extension.schema.as_mut().unwrap()["comment"] = "another schema".into();
    *field(&mut changed.value, "_ticdc_rs") = M::String(serde_json::to_string(&extension).unwrap());
    let mut cursor = Cursor::new(10, &members).unwrap();
    cursor.accept(1, &first, &shape).unwrap();
    assert!(cursor.accept(2, &changed, &shape).is_err());
    extension.source_key = None;
    *field(&mut changed.value, "_ticdc_rs") = M::String(serde_json::to_string(&extension).unwrap());
    assert!(route(&changed, &layout::Plan::default()).unwrap().is_none());
    let mut cursor = Cursor::new(10, &members).unwrap();
    assert!(cursor.accept(1, &changed, &shape).is_err());
    let mut wrong = row(20, 1);
    let mut extension = wrong.extension().unwrap().unwrap();
    extension.source_key.as_mut().unwrap()[0] = b'x';
    *field(&mut wrong.value, "_ticdc_rs") = M::String(serde_json::to_string(&extension).unwrap());
    assert!(route(&wrong, &layout::Plan::default()).is_err());
}

fn table(db: &str, name: &str, mode: &str, id: i64) -> Table {
    let mut fixture: serde_json::Value = serde_json::from_str(include_str!(
        "../../../../../tests/fixtures/sql-batch-native.json"
    ))
    .unwrap();
    let schema = &mut fixture["tables"][mode];
    schema["id"] = id.into();
    for column in schema["cols"].as_array_mut().unwrap() {
        column["type"]["Charset"] = "binary".into();
        column["type"]["Collate"] = "binary".into();
    }
    Table::from_value_mode(schema, db, name, mode == "weak").unwrap()
}
fn record(
    table: &Table,
    ts: u64,
    handle: u64,
    before: Option<[i64; 3]>,
    after: Option<[i64; 3]>,
) -> Record {
    let before = before.map(|values| values.map(|v| v.to_string()).to_vec());
    let after = after.map(|values| values.map(|v| v.to_string()).to_vec());
    let keys = before.as_ref().map(|values| {
        if table.keyless() {
            values.clone()
        } else {
            vec![values[0].clone()]
        }
    });
    let mut record = Record::from_values(
        table,
        ts - 1,
        ts,
        table.id,
        after.as_deref(),
        before.as_deref(),
        None,
        None,
        keys,
    )
    .unwrap();
    let mut extension = record.extension().unwrap().unwrap();
    let mut key = table.prefix.clone();
    key.extend_from_slice(&(handle ^ (1 << 63)).to_be_bytes());
    extension.source_key = Some(key);
    *field(&mut record.value, "_ticdc_rs") = M::String(serde_json::to_string(&extension).unwrap());
    record
}
fn write(path: &Path, records: &[(i64, Record)]) {
    let mut file = super::super::super::archive::secure_file(path).unwrap();
    for (seq, record) in records {
        let mut bytes = seq.to_be_bytes().to_vec();
        bytes.extend(record.encode().unwrap());
        packet(&mut file, &bytes).unwrap();
    }
    file.sync_all().unwrap();
}
async fn new_meta(down: &mut MySqlConnection) -> Meta {
    let owner = format!(
        "1:managed:{}:window/redo/{}",
        uuid::Uuid::new_v4(),
        uuid::Uuid::new_v4()
    );
    let meta = Meta::new(10, serde_json::json!({"owner":owner,"cluster_id":1})).unwrap();
    sqlx::query("INSERT INTO tidb_cdc.redo_checkpoints VALUES(?,10)")
        .bind(&meta.id)
        .execute(down)
        .await
        .unwrap();
    meta
}
async fn legacy_receipt(down: &mut MySqlConnection, meta: &Meta, shape: &Shape, ts: u64) {
    let span = shape.span.as_ref().unwrap();
    sqlx::query("INSERT INTO tidb_cdc.redo_range_progress VALUES(?,?,?,?,?,?,?)")
        .bind(feed(meta.capture["owner"].as_str().unwrap(), &meta.id))
        .bind(shape.id().unwrap())
        .bind(span.table_id)
        .bind(&span.start)
        .bind(&span.end)
        .bind(ts)
        .bind(ts)
        .execute(down)
        .await
        .unwrap();
}

async fn root(down: &mut MySqlConnection, meta: &Meta) -> u64 {
    sqlx::query_scalar("SELECT ts FROM tidb_cdc.redo_checkpoints WHERE id=?")
        .bind(&meta.id)
        .fetch_one(down)
        .await
        .unwrap()
}

async fn archive(
    directory: &Path,
    name: &str,
    meta: &Meta,
    records: Vec<Record>,
    ddl: Option<u64>,
    end: u64,
) -> Reader {
    use crate::redo::archive::Writer;
    let path = directory.join(name);
    let mut writer = Writer::open(&path, Some(meta.clone()), 16 << 20)
        .await
        .unwrap();
    writer.begin().await.unwrap();
    writer.append(records).await.unwrap();
    if let Some(ts) = ddl {
        writer
            .append(vec![Record::ddl(
                "unused",
                "t",
                1,
                ts,
                5,
                "ALTER TABLE unused.t ADD COLUMN x INT",
                Default::default(),
            )
            .unwrap()])
            .await
            .unwrap();
    }
    writer.commit(meta.capture.clone(), end, 10).await.unwrap();
    writer.close().await.unwrap();
    Reader::open(&path).await.unwrap()
}

#[tokio::test]
#[ignore = "requires REDO_WINDOW_TEST_TARGET and retained REDO_WINDOW_TEST_DIRECTORY"]
async fn window_preparation_stops_at_ddl_limits_and_cross_shape_source_transactions() {
    let uri = std::env::var("REDO_WINDOW_TEST_TARGET").unwrap();
    let directory =
        PathBuf::from(std::env::var("REDO_WINDOW_TEST_DIRECTORY").unwrap()).join("prepare");
    fs::create_dir_all(&directory).unwrap();
    let mut down = crate::sql_sink::connect(&uri).await.unwrap();
    crate::configure_session(&mut down).await.unwrap();
    crate::worker::metadata(&mut down).await.unwrap();
    sqlx::query("CREATE TABLE IF NOT EXISTS tidb_cdc.redo_checkpoints(id VARBINARY(128) PRIMARY KEY,ts BIGINT UNSIGNED NOT NULL) ENGINE=InnoDB").execute(&mut down).await.unwrap();
    let db = format!("redo_window_prepare_{}", uuid::Uuid::new_v4().simple());
    sqlx::query(&format!("CREATE DATABASE `{db}`"))
        .execute(&mut down)
        .await
        .unwrap();
    for name in ["a", "b"] {
        sqlx::query(&format!(
            "CREATE TABLE `{db}`.{name}(id BIGINT PRIMARY KEY,u BIGINT,v BIGINT) ENGINE=InnoDB"
        ))
        .execute(&mut down)
        .await
        .unwrap();
    }
    let a = table(&db, "a", "pk", 401);
    let b = table(&db, "b", "pk", 402);
    let options = apply::Options {
        bytes: 1 << 20,
        disk_bytes: 16 << 20,
        start: None,
    };
    let (_keep, stop) = watch::channel(false);
    let mut validated = HashSet::new();
    let mut checks = Vec::new();
    for scenario in [
        "limit",
        "budget",
        "budget-after-first",
        "disk-budget",
        "rows-disabled",
        "row-cap",
        "cross-shape",
        "schema-change",
        "ddl",
        "max-tsos",
    ] {
        for table in [&a, &b] {
            sqlx::query(&format!("DELETE FROM {}", table.qualified))
                .execute(&mut down)
                .await
                .unwrap();
        }
        let meta = new_meta(&mut down).await;
        sqlx::query("INSERT INTO tidb_cdc.redo_range_progress VALUES(?,'enabled',0,X'',X'',10,10)")
            .bind(feed(meta.capture["owner"].as_str().unwrap(), &meta.id))
            .execute(&mut down)
            .await
            .unwrap();
        let first = record(&a, 20, 1, None, Some([1, 10, 100]));
        let records = if scenario == "max-tsos" {
            (20..60)
                .map(|ts| {
                    record(
                        &a,
                        ts,
                        1,
                        if ts == 20 {
                            None
                        } else {
                            Some([1, (ts - 20) as i64, 0])
                        },
                        Some([1, (ts - 19) as i64, 0]),
                    )
                })
                .collect()
        } else if scenario == "row-cap" {
            vec![
                first,
                record(&b, 30, 1, None, Some([1, 20, 200])),
                record(&a, 40, 1, Some([1, 10, 100]), Some([1, 30, 300])),
                record(&a, 50, 1, Some([1, 30, 300]), Some([1, 40, 400])),
            ]
        } else if scenario == "cross-shape" {
            vec![first, record(&b, 20, 1, None, Some([1, 20, 200]))]
        } else if scenario == "schema-change" {
            let mut second = record(&a, 30, 1, Some([1, 10, 100]), Some([1, 20, 200]));
            let mut extension = second.extension().unwrap().unwrap();
            extension.schema.as_mut().unwrap()["comment"] = "new schema".into();
            *field(&mut second.value, "_ticdc_rs") =
                M::String(serde_json::to_string(&extension).unwrap());
            vec![first, second]
        } else {
            vec![
                first,
                record(&b, 30, 1, None, Some([1, 20, 200])),
                record(&a, 40, 1, Some([1, 10, 100]), Some([1, 30, 300])),
            ]
        };
        let mut reader = archive(
            &directory,
            scenario,
            &meta,
            records,
            if scenario == "ddl" { Some(35) } else { None },
            if scenario == "max-tsos" {
                60
            } else if scenario == "row-cap" {
                50
            } else {
                40
            },
        )
        .await;
        assert_eq!(reader.first(10, 60).await.unwrap(), Some(20));
        let mut current = options;
        let mut target = uri.clone();
        let until = if scenario == "limit" { 25 } else { 60 };
        if scenario == "budget" {
            current.bytes = 1;
        }
        if scenario == "budget-after-first" {
            current.bytes = record(&a, 20, 1, None, Some([1, 10, 100]))
                .encode()
                .unwrap()
                .len()
                + record(&b, 30, 1, None, Some([1, 20, 200]))
                    .encode()
                    .unwrap()
                    .len()
                + 24
                - 1;
        }
        if scenario == "disk-budget" {
            current.disk_bytes = 2
                * (record(&a, 20, 1, None, Some([1, 10, 100]))
                    .encode()
                    .unwrap()
                    .len() as u64
                    + 12)
                - 1;
        }
        if scenario == "rows-disabled" {
            target = format!(
                "{uri}{}max-txn-row=1",
                if uri.contains('?') { "&" } else { "?" }
            );
        }
        if scenario == "row-cap" {
            target = format!(
                "{uri}{}max-txn-row=2",
                if uri.contains('?') { "&" } else { "?" }
            );
        }
        let result = run(
            &mut reader,
            &mut down,
            &meta,
            10,
            20,
            until,
            current,
            &stop,
            None,
            &target,
            &mut validated,
        )
        .await
        .unwrap();
        let rows: Vec<(i64, i64)> = sqlx::query_as(&format!("SELECT id,u FROM {}", a.qualified))
            .fetch_all(&mut down)
            .await
            .unwrap();
        let other: Vec<(i64, i64)> = sqlx::query_as(&format!("SELECT id,u FROM {}", b.qualified))
            .fetch_all(&mut down)
            .await
            .unwrap();
        if scenario == "ddl" {
            assert_eq!(result, Some(30));
            assert_eq!(rows, vec![(1, 10)]);
            assert_eq!(other, vec![(1, 20)]);
            assert_eq!(reader.first(30, 40).await.unwrap(), Some(35));
            assert_eq!(
                run(
                    &mut reader,
                    &mut down,
                    &meta,
                    30,
                    35,
                    40,
                    current,
                    &stop,
                    None,
                    &target,
                    &mut validated
                )
                .await
                .unwrap(),
                None
            );
        } else if scenario == "max-tsos" {
            assert_eq!(result, Some(51));
            assert_eq!(rows, vec![(1, 32)]);
            assert!(other.is_empty());
        } else if scenario == "row-cap" {
            // Three source rows across two independent SQL transactions fit:
            // A has exactly two rows and B has one. T50 would exceed A's cap.
            assert_eq!(result, Some(40));
            assert_eq!(rows, vec![(1, 30)]);
            assert_eq!(other, vec![(1, 20)]);
            assert_eq!(reader.first(40, 60).await.unwrap(), Some(50));
        } else {
            assert_eq!(result, None);
            assert!(rows.is_empty());
            assert!(other.is_empty());
        }
        assert_eq!(root(&mut down, &meta).await, 10);
        reader.close().await.unwrap();
        checks.push(scenario);
    }
    down.close().await.unwrap();
    println!(
        "REDO_WINDOW_PREPARE_RESULT {}",
        serde_json::json!({"completed":true,"checks":checks,"database":db,"root_unchanged_before_ack":true})
    );
}

#[tokio::test]
#[ignore = "requires REDO_WINDOW_TEST_TARGET and retained REDO_WINDOW_TEST_DIRECTORY"]
async fn multitable_timestamps_keep_table_order_and_respect_legacy_receipts() {
    let uri = std::env::var("REDO_WINDOW_TEST_TARGET").unwrap();
    let directory = PathBuf::from(std::env::var("REDO_WINDOW_TEST_DIRECTORY").unwrap());
    fs::create_dir_all(&directory).unwrap();
    let mut down = crate::sql_sink::connect(&uri).await.unwrap();
    crate::configure_session(&mut down).await.unwrap();
    crate::worker::metadata(&mut down).await.unwrap();
    sqlx::query("CREATE TABLE IF NOT EXISTS tidb_cdc.redo_checkpoints(id VARBINARY(128) PRIMARY KEY,ts BIGINT UNSIGNED NOT NULL) ENGINE=InnoDB").execute(&mut down).await.unwrap();
    let db = format!("redo_multi_{}", uuid::Uuid::new_v4().simple());
    sqlx::query(&format!("CREATE DATABASE `{db}`"))
        .execute(&mut down)
        .await
        .unwrap();
    for name in ["a", "b"] {
        let primary = if name == "a" { " PRIMARY KEY" } else { "" };
        sqlx::query(&format!(
            "CREATE TABLE `{db}`.{name}(id BIGINT{primary},u BIGINT,v BIGINT) ENGINE=InnoDB"
        ))
        .execute(&mut down)
        .await
        .unwrap();
    }
    let a = table(&db, "a", "pk", 701);
    let b = table(&db, "b", "weak", 702);
    let options = apply::Options {
        bytes: 1 << 20,
        disk_bytes: 16 << 20,
        start: None,
    };
    let (_keep, stop) = watch::channel(false);
    let mut validated = HashSet::new();
    let meta = new_meta(&mut down).await;
    sqlx::query("INSERT INTO tidb_cdc.redo_range_progress VALUES(?,'enabled',0,X'',X'',10,10)")
        .bind(feed(meta.capture["owner"].as_str().unwrap(), &meta.id))
        .execute(&mut down)
        .await
        .unwrap();
    let mut records = vec![
        record(&a, 20, 1, None, Some([1, 10, 100])),
        record(&a, 30, 1, Some([1, 10, 100]), None),
        record(&a, 30, 2, None, Some([2, 20, 200])),
        record(&a, 40, 2, Some([2, 20, 200]), None),
        record(&a, 40, 1, None, Some([1, 30, 300])),
    ];
    for handle in [1, 2] {
        records.extend([
            record(&b, 20, handle, None, Some([7, 70, 700])),
            record(&b, 30, handle, Some([7, 70, 700]), Some([8, 80, 800])),
            record(&b, 40, handle, Some([8, 80, 800]), Some([7, 70, 700])),
        ]);
    }
    let weak_shape = root_shape(records.last().unwrap()).unwrap();
    records.sort_by_key(|record| record.ts().unwrap());
    let mut reader = archive(&directory, "multi-table", &meta, records, None, 40).await;
    let target = format!(
        "{uri}{}max-txn-row=6",
        if uri.contains('?') { "&" } else { "?" }
    );
    for attempt in 0..2 {
        if attempt == 1 {
            // An upgraded feed can already have a receipt for the keyless
            // table. Only the keyed table should be reapplied in this case.
            legacy_receipt(&mut down, &meta, &weak_shape, 40).await;
        }
        assert_eq!(
            run(
                &mut reader,
                &mut down,
                &meta,
                10,
                20,
                40,
                options,
                &stop,
                None,
                &target,
                &mut validated
            )
            .await
            .unwrap(),
            Some(40)
        );
        let strong: Vec<(i64, i64, i64)> =
            sqlx::query_as(&format!("SELECT id,u,v FROM {}", a.qualified))
                .fetch_all(&mut down)
                .await
                .unwrap();
        let weak: Vec<(i64, i64, i64)> =
            sqlx::query_as(&format!("SELECT id,u,v FROM {}", b.qualified))
                .fetch_all(&mut down)
                .await
                .unwrap();
        assert_eq!(strong, vec![(1, 30, 300)]);
        assert_eq!(weak, vec![(7, 70, 700); 2]);
        assert_eq!(root(&mut down, &meta).await, 10);
    }
    reader.close().await.unwrap();

    // Every table may have one shape; a single logical table spanning two
    // physical partitions still requires the old global delete barrier.
    let physical = table(&db, "partitions", "pk", 800);
    let mut partitioned = Vec::new();
    for id in [801i64, 802] {
        let handle = (id - 800) as u64;
        let mut item = record(&physical, 20, handle, None, Some([handle as i64, 1, 1]));
        *field(
            field(field(field(&mut item.value, "row"), "row"), "table"),
            "tbl-id",
        ) = M::Int(id);
        let mut extension = item.extension().unwrap().unwrap();
        extension.source_key.as_mut().unwrap()[1..9]
            .copy_from_slice(&((id as u64) ^ (1 << 63)).to_be_bytes());
        extension.schema.as_mut().unwrap()["partition"] = serde_json::json!({"enable":true,"type":1,"expr":"id","definitions":[{"id":801,"name":{"L":"p0","O":"p0"},"less_than":["2"]},{"id":802,"name":{"L":"p1","O":"p1"},"less_than":["MAXVALUE"]}]});
        *field(&mut item.value, "_ticdc_rs") =
            M::String(serde_json::to_string(&extension).unwrap());
        partitioned.push(item);
    }
    let mut reader = archive(&directory, "cross-physical", &meta, partitioned, None, 20).await;
    assert_eq!(
        run(
            &mut reader,
            &mut down,
            &meta,
            10,
            20,
            20,
            options,
            &stop,
            None,
            &uri,
            &mut validated
        )
        .await
        .unwrap(),
        None
    );
    reader.close().await.unwrap();

    let mut tables = Vec::new();
    for i in 0..33 {
        let name = format!("g{i}");
        sqlx::query(&format!(
            "CREATE TABLE `{db}`.{name}(id BIGINT PRIMARY KEY,u BIGINT,v BIGINT) ENGINE=InnoDB"
        ))
        .execute(&mut down)
        .await
        .unwrap();
        tables.push(table(&db, &name, "pk", 900 + i));
    }
    let meta = new_meta(&mut down).await;
    sqlx::query("INSERT INTO tidb_cdc.redo_range_progress VALUES(?,'enabled',0,X'',X'',10,10)")
        .bind(feed(meta.capture["owner"].as_str().unwrap(), &meta.id))
        .execute(&mut down)
        .await
        .unwrap();
    let mut records: Vec<_> = tables[..32]
        .iter()
        .map(|t| record(t, 20, 1, None, Some([1, 20, 200])))
        .collect();
    records.push(record(
        &tables[0],
        30,
        1,
        Some([1, 20, 200]),
        Some([1, 30, 300]),
    ));
    records.push(record(&tables[32], 40, 1, None, Some([1, 40, 400])));
    let mut reader = archive(&directory, "group-limit", &meta, records, None, 40).await;
    assert_eq!(
        run(
            &mut reader,
            &mut down,
            &meta,
            10,
            20,
            40,
            options,
            &stop,
            None,
            &uri,
            &mut validated
        )
        .await
        .unwrap(),
        Some(30)
    );
    for (i, t) in tables.iter().enumerate() {
        let actual: Vec<(i64, i64)> = sqlx::query_as(&format!("SELECT id,u FROM {}", t.qualified))
            .fetch_all(&mut down)
            .await
            .unwrap();
        assert_eq!(
            actual,
            if i == 32 {
                vec![]
            } else {
                vec![(1, if i == 0 { 30 } else { 20 })]
            }
        );
    }
    assert_eq!(reader.first(30, 40).await.unwrap(), Some(40));
    assert_eq!(root(&mut down, &meta).await, 10);
    reader.close().await.unwrap();
    down.close().await.unwrap();
    println!(
        "REDO_MULTITABLE_WINDOW_RESULT {}",
        serde_json::json!({"completed":true,"multitable_pk_cycles":true,"weak_lost_ack":true,"same_table_cross_physical_fallback":true,"exact_group_limit":32,"next_group_pending":true})
    );
}

#[tokio::test]
#[ignore = "requires REDO_WINDOW_TEST_TARGET and retained REDO_WINDOW_TEST_DIRECTORY"]
async fn ordered_window_replays_keyed_rows_and_honors_legacy_receipts() {
    let uri = std::env::var("REDO_WINDOW_TEST_TARGET").unwrap();
    let directory = PathBuf::from(std::env::var("REDO_WINDOW_TEST_DIRECTORY").unwrap());
    fs::create_dir_all(&directory).unwrap();
    let mut down = crate::sql_sink::connect(&uri).await.unwrap();
    crate::configure_session(&mut down).await.unwrap();
    crate::worker::metadata(&mut down).await.unwrap();
    sqlx::query("CREATE TABLE IF NOT EXISTS tidb_cdc.redo_checkpoints(id VARBINARY(128) PRIMARY KEY,ts BIGINT UNSIGNED NOT NULL) ENGINE=InnoDB").execute(&mut down).await.unwrap();
    let db = format!("redo_window_{}", uuid::Uuid::new_v4().simple());
    sqlx::query(&format!("CREATE DATABASE `{db}`"))
        .execute(&mut down)
        .await
        .unwrap();
    for name in ["items", "weak", "rollback"] {
        let primary = if name == "weak" { "" } else { " PRIMARY KEY" };
        sqlx::query(&format!(
            "CREATE TABLE `{db}`.{name}(id BIGINT{primary},u BIGINT,v BIGINT) ENGINE=InnoDB"
        ))
        .execute(&mut down)
        .await
        .unwrap();
    }
    let items = table(&db, "items", "pk", 301);
    let weak = table(&db, "weak", "weak", 302);
    let rollback = table(&db, "rollback", "pk", 303);
    let mut validated = HashSet::new();
    let meta = new_meta(&mut down).await;
    let records = vec![
        (900, record(&items, 20, 1, None, Some([1, 10, 100]))),
        (1, record(&items, 30, 1, Some([1, 10, 100]), None)),
        (2, record(&items, 30, 2, None, Some([2, 20, 200]))),
        (3, record(&items, 40, 2, Some([2, 20, 200]), None)),
        (4, record(&items, 40, 1, None, Some([1, 30, 300]))),
    ];
    let path = directory.join("pk-cycle.frames");
    write(&path, &records);
    let shape = root_shape(&records[0].1).unwrap();
    let members = [
        Member { ts: 20, rows: 1 },
        Member { ts: 30, rows: 2 },
        Member { ts: 40, rows: 2 },
    ];
    assert_eq!(
        apply_file(
            &mut down,
            &meta,
            &shape,
            10,
            &members,
            &path,
            None,
            None,
            &mut validated,
            &uri,
            64 << 10
        )
        .await
        .unwrap(),
        5
    );
    let actual: Vec<(i64, i64, i64)> = sqlx::query_as(&format!(
        "SELECT id,u,v FROM {} ORDER BY id",
        items.qualified
    ))
    .fetch_all(&mut down)
    .await
    .unwrap();
    assert_eq!(actual, vec![(1, 30, 300)]);
    assert_eq!(
        root(&mut down, &meta).await,
        10,
        "range commit must not advance root before other acknowledgements"
    );
    assert_eq!(
        apply_file(
            &mut down,
            &meta,
            &shape,
            10,
            &members,
            &path,
            None,
            None,
            &mut validated,
            &uri,
            64 << 10
        )
        .await
        .unwrap(),
        5
    );
    let replayed: Vec<(i64, i64, i64)> = sqlx::query_as(&format!(
        "SELECT id,u,v FROM {} ORDER BY id",
        items.qualified
    ))
    .fetch_all(&mut down)
    .await
    .unwrap();
    assert_eq!(replayed, actual);
    legacy_receipt(&mut down, &meta, &shape, 40).await;
    let old = directory.join("old-protocol.frames");
    write(&old, &records[..1]);
    for phase in [Phase::Delete, Phase::Insert] {
        let mut rows = apply::Rows::new(&uri, 64 << 10, phase == Phase::Delete).unwrap();
        assert_eq!(
            super::super::apply_file(
                &mut down,
                &meta,
                &shape,
                10,
                20,
                phase,
                &old,
                None,
                None,
                &mut validated,
                &mut rows
            )
            .await
            .unwrap(),
            0
        );
    }

    let insert_meta = new_meta(&mut down).await;
    let insert_records = vec![
        (1, record(&items, 20, 10, None, Some([10, 10, 100]))),
        (2, record(&items, 30, 11, None, Some([11, 20, 200]))),
        (3, record(&items, 40, 10, None, Some([10, 30, 300]))),
    ];
    let path = directory.join("insert-window.frames");
    write(&path, &insert_records);
    let shape = root_shape(&insert_records[0].1).unwrap();
    let members = [
        Member { ts: 20, rows: 1 },
        Member { ts: 30, rows: 1 },
        Member { ts: 40, rows: 1 },
    ];
    for expected in [3, 3] {
        assert_eq!(
            apply_file(
                &mut down,
                &insert_meta,
                &shape,
                10,
                &members,
                &path,
                None,
                None,
                &mut validated,
                &uri,
                64 << 10
            )
            .await
            .unwrap(),
            expected
        );
        let actual: Vec<(i64, i64, i64)> = sqlx::query_as(&format!(
            "SELECT id,u,v FROM {} WHERE id>=10 ORDER BY id",
            items.qualified
        ))
        .fetch_all(&mut down)
        .await
        .unwrap();
        assert_eq!(actual, vec![(10, 30, 300), (11, 20, 200)]);
        assert_eq!(root(&mut down, &insert_meta).await, 10);
    }

    let weak_meta = new_meta(&mut down).await;
    let weak_records: Vec<_> = [
        (1, 20, 1, [5, 50, 500], [6, 60, 600]),
        (2, 20, 2, [5, 50, 500], [6, 60, 600]),
        (3, 30, 1, [6, 60, 600], [5, 50, 500]),
        (4, 30, 2, [6, 60, 600], [5, 50, 500]),
    ]
    .into_iter()
    .map(|(seq, ts, handle, before, after)| {
        (seq, record(&weak, ts, handle, Some(before), Some(after)))
    })
    .collect();
    let shape = root_shape(&weak_records[0].1).unwrap();
    let span = shape.span.as_ref().unwrap();
    let namespace = feed(weak_meta.capture["owner"].as_str().unwrap(), &weak_meta.id);
    // The previous protocol committed only the T20 deletes before losing ack.
    sqlx::query("INSERT INTO tidb_cdc.redo_range_progress VALUES(?,?,?,?,?,10,20)")
        .bind(&namespace)
        .bind(shape.id().unwrap())
        .bind(span.table_id)
        .bind(&span.start)
        .bind(&span.end)
        .execute(&mut down)
        .await
        .unwrap();
    let path = directory.join("weak-partial-delete.frames");
    write(&path, &weak_records);
    let members = [Member { ts: 20, rows: 2 }, Member { ts: 30, rows: 2 }];
    apply_file(
        &mut down,
        &weak_meta,
        &shape,
        10,
        &members,
        &path,
        None,
        None,
        &mut validated,
        &uri,
        64 << 10,
    )
    .await
    .unwrap();
    let actual: Vec<(i64, i64, i64)> =
        sqlx::query_as(&format!("SELECT id,u,v FROM {}", weak.qualified))
            .fetch_all(&mut down)
            .await
            .unwrap();
    assert_eq!(actual, vec![(5, 50, 500), (5, 50, 500)]);
    let old: (u64, u64) = sqlx::query_as(
        "SELECT ts,deleted_ts FROM tidb_cdc.redo_range_progress WHERE feed=? AND span=?",
    )
    .bind(&namespace)
    .bind(shape.id().unwrap())
    .fetch_one(&mut down)
    .await
    .unwrap();
    assert_eq!(old, (10, 20), "replay modified a legacy receipt");
    // Simulate a pre-upgrade target that already committed the complete
    // window. Replaying the same keyless rows would change multiplicity.
    sqlx::query(
        "UPDATE tidb_cdc.redo_range_progress SET ts=30,deleted_ts=30 WHERE feed=? AND span=?",
    )
    .bind(&namespace)
    .bind(shape.id().unwrap())
    .execute(&mut down)
    .await
    .unwrap();
    assert_eq!(
        apply_file(
            &mut down,
            &weak_meta,
            &shape,
            10,
            &members,
            &path,
            None,
            None,
            &mut validated,
            &uri,
            64 << 10
        )
        .await
        .unwrap(),
        0
    );

    let failed_meta = new_meta(&mut down).await;
    let good = record(&rollback, 20, 1, None, Some([1, 10, 100]));
    let next = record(&rollback, 30, 2, None, Some([2, 20, 200]));
    let mut bad = record(&rollback, 40, 3, None, Some([3, 30, 300]));
    let mut extension = bad.extension().unwrap().unwrap();
    extension.values.as_mut().unwrap()[0] = "NULL".into();
    *field(&mut bad.value, "_ticdc_rs") = M::String(serde_json::to_string(&extension).unwrap());
    let shape = root_shape(&good).unwrap();
    let path = directory.join("rollback.frames");
    write(&path, &[(1, good), (2, next), (3, bad)]);
    let members = [
        Member { ts: 20, rows: 1 },
        Member { ts: 30, rows: 1 },
        Member { ts: 40, rows: 1 },
    ];
    // Flush two good members before the final member fails, so rollback
    // covers an executed batch as well as the range progress receipt.
    let rollback_uri = format!(
        "{uri}{}max-txn-row=2",
        if uri.contains('?') { '&' } else { '?' }
    );
    assert!(apply_file(
        &mut down,
        &failed_meta,
        &shape,
        10,
        &members,
        &path,
        None,
        None,
        &mut validated,
        &rollback_uri,
        64 << 10
    )
    .await
    .is_err());
    let count: i64 = sqlx::query_scalar(&format!("SELECT COUNT(*) FROM {}", rollback.qualified))
        .fetch_one(&mut down)
        .await
        .unwrap();
    assert_eq!(count, 0);
    assert_eq!(root(&mut down, &failed_meta).await, 10);
    let count: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM tidb_cdc.redo_range_progress WHERE feed=?")
            .bind(feed(
                failed_meta.capture["owner"].as_str().unwrap(),
                &failed_meta.id,
            ))
            .fetch_one(&mut down)
            .await
            .unwrap();
    assert_eq!(count, 0);
    down.close().await.unwrap();
    println!(
        "REDO_WINDOW_SQL_RESULT {}",
        serde_json::json!({"completed":true,"database":db,"ordered_pk_cycle":true,"pure_insert_last_write_wins":true,"pure_insert_lost_ack_replay_unchanged":true,"old_protocol_recovers_window_receipt":true,"old_delete_only_receipt_recovered":true,"weak_duplicate_multiplicity":2,"lost_ack_replay_unchanged":true,"failed_later_member_rolls_back_executed_batch":true,"failed_later_member_rolls_back_entire_window":true,"range_commit_does_not_advance_root":true})
    );
}

#[tokio::test]
#[ignore = "requires REDO_WINDOW_TEST_TARGET and retained REDO_WINDOW_TEST_DIRECTORY"]
async fn local_range_replay_uses_index_quota_without_new_phase_receipts() {
    let uri = std::env::var("REDO_WINDOW_TEST_TARGET").unwrap();
    let directory = PathBuf::from(std::env::var("REDO_WINDOW_TEST_DIRECTORY").unwrap());
    fs::create_dir_all(&directory).unwrap();
    let mut down = crate::sql_sink::connect(&uri).await.unwrap();
    crate::configure_session(&mut down).await.unwrap();
    crate::worker::metadata(&mut down).await.unwrap();
    sqlx::query("CREATE TABLE IF NOT EXISTS tidb_cdc.redo_checkpoints(id VARBINARY(128) PRIMARY KEY,ts BIGINT UNSIGNED NOT NULL) ENGINE=InnoDB").execute(&mut down).await.unwrap();
    let db = format!("redo_local_index_{}", uuid::Uuid::new_v4().simple());
    sqlx::query(&format!("CREATE DATABASE `{db}`"))
        .execute(&mut down)
        .await
        .unwrap();
    for name in ["items", "weak"] {
        let primary = if name == "items" { " PRIMARY KEY" } else { "" };
        sqlx::query(&format!(
            "CREATE TABLE `{db}`.{name}(id BIGINT{primary},u BIGINT,v BIGINT) ENGINE=InnoDB"
        ))
        .execute(&mut down)
        .await
        .unwrap();
    }
    sqlx::query(&format!(
        "INSERT INTO `{db}`.items VALUES(1,10,100),(2,20,200)"
    ))
    .execute(&mut down)
    .await
    .unwrap();
    sqlx::query(&format!("INSERT INTO `{db}`.weak VALUES(7,7,7),(7,7,7)"))
        .execute(&mut down)
        .await
        .unwrap();
    let items = table(&db, "items", "pk", 401);
    let weak = table(&db, "weak", "weak", 402);
    let records = vec![
        record(&items, 20, 1, Some([1, 10, 100]), Some([2, 11, 101])),
        record(&items, 20, 2, Some([2, 20, 200]), Some([1, 21, 201])),
        record(&weak, 20, 10, Some([7, 7, 7]), None),
        record(&weak, 20, 20, None, Some([8, 8, 8])),
    ];
    let meta = new_meta(&mut down).await;
    let weak_shape = root_shape(records.last().unwrap()).unwrap();
    let owner = meta.capture["owner"].as_str().unwrap();
    let namespace = super::super::feed(owner, &meta.id);
    sqlx::query("INSERT INTO tidb_cdc.redo_range_progress VALUES(?,'enabled',0,X'',X'',10,10)")
        .bind(&namespace)
        .execute(&mut down)
        .await
        .unwrap();
    let mut reader = archive(
        &directory,
        &format!("local-{}", meta.id),
        &meta,
        records,
        None,
        20,
    )
    .await;
    let (_stop, stop) = watch::channel(false);
    let mut validated = HashSet::new();
    for attempt in 0..2 {
        if attempt == 1 {
            legacy_receipt(&mut down, &meta, &weak_shape, 20).await;
        }
        assert!(super::super::rows(
            &mut reader,
            &mut down,
            &meta,
            10,
            20,
            None,
            apply::Options {
                bytes: 1024,
                start: None,
                disk_bytes: 48
            },
            &stop,
            None,
            &uri,
            &mut validated
        )
        .await
        .unwrap());
        let actual: Vec<(i64, i64, i64)> =
            sqlx::query_as(&format!("SELECT id,u,v FROM `{db}`.items ORDER BY id"))
                .fetch_all(&mut down)
                .await
                .unwrap();
        assert_eq!(actual, [(1, 21, 201), (2, 11, 101)]);
        let actual: Vec<(i64, i64, i64)> =
            sqlx::query_as(&format!("SELECT id,u,v FROM `{db}`.weak ORDER BY id"))
                .fetch_all(&mut down)
                .await
                .unwrap();
        assert_eq!(actual, [(7, 7, 7), (8, 8, 8)]);
        assert_eq!(
            root(&mut down, &meta).await,
            10,
            "range phases do not publish the root checkpoint"
        );
        let receipts:Vec<(i64,u64,u64)>=sqlx::query_as("SELECT table_id,ts,deleted_ts FROM tidb_cdc.redo_range_progress WHERE feed=? AND table_id<>0 ORDER BY table_id").bind(&namespace).fetch_all(&mut down).await.unwrap();
        if attempt == 0 {
            assert!(receipts.is_empty(), "unexpected DML receipts: {receipts:?}");
        } else {
            assert_eq!(receipts, [(402, 20, 20)]);
        }
    }
    reader.close().await.unwrap();
    sqlx::query(&format!("DROP DATABASE `{db}`"))
        .execute(&mut down)
        .await
        .unwrap();
}
