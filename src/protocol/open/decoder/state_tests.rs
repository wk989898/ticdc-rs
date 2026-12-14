//! Supplemental component regressions grounded in the now-executed original
//! Open DDL/index/handle-only roots. Exact root mapping still needs the full oracle.
use super::*;
use crate::open::{self, Frame};
use std::sync::{Arc, Mutex};

fn control(decoder: &mut Decoder, schema: &str, table: &str, kind: u64, query: &str) -> Event {
    let packet = open::control(
        Frame::ddl(schema, table, 1, kind, query).unwrap(),
        Compression::None,
    )
    .unwrap();
    decoder.add_key_value(&packet.key, &packet.value).unwrap();
    assert_eq!(decoder.has_next().unwrap(), Some(MessageType::Ddl));
    let result = decoder.next_event().unwrap();
    assert_eq!(decoder.has_next().unwrap(), None);
    result
}
fn row(decoder: &mut Decoder, partition: Option<i64>, partial: bool, columns: &str) -> RowChange {
    let mut key = serde_json::json!({"ts":7,"scm":"test","tbl":"t","t":1});
    if let Some(id) = partition {
        key["ptn"] = Value::from(id);
    }
    if partial {
        key["ohk"] = Value::Bool(true);
    }
    let packet = open::packets(
        vec![Frame {
            key: serde_json::to_vec(&key).unwrap(),
            value: format!("{{\"u\":{columns}}}").into_bytes(),
            ..Default::default()
        }],
        1_000_000,
        4,
    )
    .unwrap()
    .remove(0);
    decoder.add_key_value(&packet.key, &packet.value).unwrap();
    assert_eq!(decoder.has_next().unwrap(), Some(MessageType::Row));
    let Event::Row(result) = decoder.next_event().unwrap() else {
        panic!("not a row");
    };
    assert_eq!(decoder.has_next().unwrap(), None);
    result
}
const COLUMNS: &str = r#"{"a":{"t":1,"h":true,"f":11,"v":1},"b":{"t":3,"f":65,"v":1}}"#;

#[test]
fn ddl_sequence_preserves_barriers_old_rename_names_and_case_insensitive_ids() {
    let state = Arc::new(Mutex::new(Tables::default()));
    let mut d = Decoder::with_tables(Compression::None, 1_000_000, 0, state.clone()).unwrap();
    assert!(
        matches!(control(&mut d,"abc","",1,"create database abc"),Event::Ddl{blocked:Some(Blocked{influence:Influence::Normal,table_ids}),..} if table_ids.is_empty())
    );
    assert!(
        matches!(control(&mut d,"abc","",2,"drop database abc"),Event::Ddl{blocked:Some(Blocked{influence:Influence::Database,table_ids}),..} if table_ids.is_empty())
    );
    assert!(
        matches!(control(&mut d,"test","t",3,"create table t(a int primary key,b int)"),Event::Ddl{blocked:Some(Blocked{table_ids,..}),..} if table_ids.is_empty())
    );
    let first = row(&mut d, None, false, COLUMNS);
    assert!(first.table_id > 0);
    assert!(state
        .lock()
        .unwrap()
        .blocked("TEST", "T")
        .contains(&first.table_id));
    for (kind, query) in [(5, "alter table t add column c int"), (4, "drop table t")] {
        assert!(
            matches!(control(&mut d,"test","t",kind,query),Event::Ddl{blocked:Some(Blocked{influence:Influence::Normal,table_ids}),..} if table_ids==[first.table_id])
        );
    }
    assert!(
        matches!(control(&mut d,"test","t1",14,"rename table `test`.`t` to `test`.`t1`"),
        Event::Ddl{blocked:Some(Blocked{table_ids,..}),extra_schema:Some(schema),extra_table:Some(table),..}
        if table_ids==[first.table_id]&&schema=="test"&&table=="t")
    );
    assert_eq!(
        state.lock().unwrap().allocate("Test", "T").unwrap(),
        first.table_id
    );
}

#[test]
fn partition_exchange_and_decoder_lanes_share_the_same_synthetic_table_ids() {
    let state = Arc::new(Mutex::new(Tables::default()));
    let mut ddl = Decoder::with_tables(Compression::None, 1_000_000, 0, state.clone()).unwrap();
    let mut rows = Decoder::with_tables(Compression::None, 1_000_000, 1, state.clone()).unwrap();
    control(
        &mut ddl,
        "test",
        "t",
        3,
        "create table t(a int primary key,b int)",
    );
    let a = row(&mut rows, Some(100), false, COLUMNS);
    let b = row(&mut rows, Some(200), false, COLUMNS);
    assert_eq!(a.table_id, b.table_id);
    assert_ne!(a.partition, b.partition);
    control(
        &mut ddl,
        "test",
        "t2",
        3,
        "create table t2(a int primary key,b int)",
    );
    let t2 = state.lock().unwrap().allocate("test", "t2").unwrap();
    assert!(
        matches!(control(&mut ddl,"test","t",42,"alter table t exchange partition p1 with table t2"),
        Event::Ddl{blocked:Some(Blocked{table_ids,..}),..} if table_ids==[a.table_id,t2])
    );
    control(
        &mut ddl,
        "db2",
        "t2",
        3,
        "create table db2.t2(a int primary key,b int)",
    );
    let other = state.lock().unwrap().allocate("db2", "t2").unwrap();
    assert!(
        matches!(control(&mut ddl,"test","t",42,"alter table `test`.`t` exchange partition p2 with table `db2`.`t2` without validation"),
        Event::Ddl{blocked:Some(Blocked{table_ids,..}),..} if table_ids==[a.table_id,other])
    );
    assert!(matches!(
        control(&mut rows, "test", "t", 5, "alter table t add column c int"),
        Event::Ddl { blocked: None, .. }
    ));
    assert!(Tables::default()
        .ddl(
            "test",
            "t",
            42,
            "alter table t exchange partition p1 with table t2 garbage"
        )
        .is_err());
    let _reset = Decoder::with_tables(Compression::None, 1_000_000, 0, state.clone()).unwrap();
    assert!(state.lock().unwrap().blocked("test", "t").is_empty());
    assert_eq!(state.lock().unwrap().allocate("test", "t").unwrap(), 1);
}

#[test]
fn primary_unique_indices_and_handle_only_rows_preserve_the_native_contract() {
    let mut d = Decoder::new(Compression::None, 1_000_000).unwrap();
    let complete = row(
        &mut d,
        None,
        false,
        r#"{"a":{"t":3,"h":true,"f":11,"v":1},"b":{"t":3,"f":81,"v":1},"c":{"t":3,"f":65,"v":1}}"#,
    );
    assert!(!complete.partial);
    assert_eq!(complete.indices.len(), 2);
    assert_eq!(
        (
            complete.indices[0].id,
            complete.indices[0].name.as_str(),
            complete.indices[0].primary
        ),
        (1, "primary", true)
    );
    assert_eq!(
        (
            complete.indices[1].id,
            complete.indices[1].name.as_str(),
            complete.indices[1].primary
        ),
        (2, "b_idx", false)
    );
    assert_eq!(complete.indices[1].columns[0].offset, 1);
    let partial = row(&mut d, None, true, r#"{"a":{"t":3,"h":true,"f":11,"v":1}}"#);
    assert!(partial.partial);
    assert_eq!(partial.columns.len(), 1);
    assert_eq!(partial.columns[0].name, "a");
    assert_eq!(partial.table_id, complete.table_id);
    assert_eq!(partial.indices.len(), 1);
    assert_eq!(partial.columns[0].value, Scalar::Signed(1));
}
