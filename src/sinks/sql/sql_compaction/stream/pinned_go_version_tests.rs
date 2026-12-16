//! Pinned Go event identities through the actual sorter, DDL window and physical-table grouper.
use super::*;
use crate::sorter;
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet};

fn cases() -> Vec<Value> {
    serde_json::from_str(include_str!(
        "../../../../../tests/fixtures/batch-sql-original-go.json"
    ))
    .unwrap()
}

fn table(event: &Value) -> Table {
    let mut schema = event["table_info"].clone();
    // The Go conversion omits UpdateTS. Restore the separately observed
    // getter into the normal TiDB metadata field used by Rust snapshots.
    assert_eq!(schema["update_timestamp"], 0);
    schema["update_timestamp"] = event["update_ts"].clone();
    Table::from_value(
        &schema,
        event["schema"].as_str().unwrap(),
        event["table"].as_str().unwrap(),
    )
    .unwrap()
}

fn version(table: &Table) -> u64 {
    serde_json::from_str::<Value>(&table.fingerprint).unwrap()["update_timestamp"]
        .as_u64()
        .unwrap()
}

fn key(id: i64, handle: i64) -> Vec<u8> {
    let mut key = b"t".to_vec();
    key.extend_from_slice(&((id as u64) ^ (1 << 63)).to_be_bytes());
    key.extend_from_slice(b"_r");
    key.extend_from_slice(&((handle as u64) ^ (1 << 63)).to_be_bytes());
    key
}

// These opaque records exercise ordering and membership only, not KV mounting.
// start_ts tags the original event identity; commit TSO and record key are the
// observed Go inputs. DDL markers model the caller's schema-install boundary.
async fn partition(events: &[Value]) -> BTreeMap<i64, Vec<(u64, Vec<usize>)>> {
    let root = std::env::temp_dir().join(format!("ticdc-go-groups-{}", uuid::Uuid::new_v4()));
    let mut store = sorter::Store::open(
        &root,
        "go-version-groups",
        sorter::Spec {
            memory_quota_bytes: 1 << 20,
            disk_quota_bytes: 8 << 20,
        },
        Default::default(),
    )
    .await
    .unwrap();
    let mut active = Vec::<Table>::new();
    let mut snapshots = BTreeSet::new();
    let mut barriers = BTreeMap::<u64, Vec<Table>>::new();
    let marker = events
        .iter()
        .map(|e| e["table_id"].as_i64().unwrap())
        .max()
        .unwrap_or(0)
        + 1;
    let upper = events
        .iter()
        .map(|e| e["commit"].as_u64().unwrap())
        .max()
        .unwrap_or(0);
    for (index, event) in events.iter().enumerate() {
        let table = table(event);
        let update = version(&table);
        let commit = event["commit"].as_u64().unwrap();
        assert!(update > 0 && commit > update);
        if snapshots.insert((table.id, update)) {
            if active.iter().any(|previous| previous.id == table.id) {
                barriers.entry(update).or_default().push(table);
            } else {
                active.push(table);
            }
        }
        assert_eq!(event["rows"].as_array().unwrap().len(), 1);
        assert_eq!(event["rows"][0]["kind"], 1);
        store
            .committed(&Raw {
                key: key(
                    event["table_id"].as_i64().unwrap(),
                    event["rows"][0]["after"][0]["value"].as_i64().unwrap(),
                ),
                start_ts: index as u64 + 1,
                commit_ts: commit,
                r#type: crate::cdcpb::event::LogType::Committed as i32,
                op_type: 1,
                ..Default::default()
            })
            .await
            .unwrap();
    }
    for ts in barriers.keys() {
        store
            .committed(&Raw {
                key: key(marker, 0),
                commit_ts: *ts,
                start_ts: 0,
                r#type: crate::cdcpb::event::LogType::Committed as i32,
                op_type: 1,
                ..Default::default()
            })
            .await
            .unwrap();
    }
    let mut result = BTreeMap::<i64, Vec<(u64, Vec<usize>)>>::new();
    let mut seen = BTreeSet::new();
    while let Some(first) = store.first(upper).await.unwrap() {
        if let Some(next) = barriers.remove(&first) {
            let records = store.batch(first, &[], None).await.unwrap();
            assert_eq!(records.len(), 1);
            assert_eq!(records[0].key, key(marker, 0));
            for table in next {
                let slot = active
                    .iter_mut()
                    .find(|previous| previous.id == table.id)
                    .unwrap();
                assert!(version(slot) < version(&table));
                *slot = table;
            }
            store.acknowledge(first).await.unwrap();
            continue;
        }
        let tables = active.iter().collect::<Vec<_>>();
        let end = crate::sql_compaction::batch_end(&tables, first, upper, &mut store)
            .await
            .unwrap();
        assert!(end >= first);
        let mut cursor = first - 1;
        while let Some(ts) = store.next_stamp(cursor, end).await.unwrap() {
            let mut after = Vec::new();
            loop {
                let records = store.batch(ts, &after, None).await.unwrap();
                if records.is_empty() {
                    break;
                }
                after = records.last().unwrap().key.clone();
                for row in records {
                    let index = Table::record_table_index(tables.iter().copied());
                    let (index, physical) = group(&index, &row).unwrap();
                    let table = tables[index];
                    assert_eq!(physical, table.id);
                    let original: usize = (row.start_ts - 1).try_into().unwrap();
                    assert!(seen.insert(original));
                    assert_eq!(events[original]["table_id"], physical);
                    assert_eq!(events[original]["update_ts"], version(table));
                    let groups = result.entry(table.id).or_default();
                    if groups
                        .last()
                        .is_none_or(|(previous, _)| *previous != version(table))
                    {
                        groups.push((version(table), Vec::new()));
                    }
                    groups.last_mut().unwrap().1.push(original);
                }
            }
            cursor = ts;
        }
        store.acknowledge(end).await.unwrap();
    }
    assert_eq!(seen, (0..events.len()).collect());
    assert!(barriers.is_empty());
    drop(store);
    std::fs::remove_dir_all(root).unwrap();
    result
}

fn identities(groups: &BTreeMap<i64, Vec<(u64, Vec<usize>)>>) -> Value {
    json!(groups
        .iter()
        .map(|(table, versions)| (
            table.to_string(),
            versions
                .iter()
                .map(|(_, events)| events.clone())
                .collect::<Vec<_>>()
        ))
        .collect::<BTreeMap<_, _>>())
}

fn literal(value: &Value) -> String {
    match value["type"].as_str().unwrap() {
        "int64" => value["value"].as_i64().unwrap().to_string(),
        "string" => crate::codec::hex_literal(value["value"].as_str().unwrap().as_bytes()),
        other => panic!("unexpected original version operand: {other}"),
    }
}

fn prepare(events: &[Value], indices: &[usize], table: &Table, spec: &Spec) -> Vec<Prepared> {
    let events = indices
        .iter()
        .map(|index| {
            let event = &events[*index];
            let values = event["rows"][0]["after"]
                .as_array()
                .unwrap()
                .iter()
                .map(literal)
                .collect::<Vec<_>>();
            let keys = table.key_literals(&values).unwrap();
            Event {
                commit: event["commit"].as_u64().unwrap(),
                replicating: event["replicating"].as_u64().unwrap(),
                rows: vec![Change {
                    kind: Kind::Insert,
                    before: Vec::new(),
                    after: table.compaction_key(&keys).unwrap(),
                    row: Row {
                        keys: Vec::new(),
                        values,
                        audit: None,
                    },
                }],
            }
        })
        .collect();
    crate::sql_compaction::prepare(events, table, spec, false, false, Some(true)).unwrap()
}

#[tokio::test]
async fn original_group_events_by_table_with_schema_boundaries() {
    let cases = cases()
        .into_iter()
        .filter(|case| case["operation"] == "group")
        .collect::<Vec<_>>();
    assert_eq!(cases.len(), 5);
    for case in cases {
        let groups = partition(case["events"].as_array().unwrap()).await;
        assert_eq!(identities(&groups), case["groups"], "{}", case["test"]);
        for versions in groups.values() {
            assert!(versions.windows(2).all(|pair| pair[0].0 < pair[1].0));
        }
        println!(
            "PINNED_VERSION_GROUP {}",
            json!({"test":case["test"],"groups":identities(&groups),"completed":true})
        );
    }
}

#[tokio::test]
async fn original_mixed_table_versions_fail_then_prepare_separate_commands() {
    let cases = cases()
        .into_iter()
        .filter(|case| case["test"] == "TestGenerateBatchSQLWithDifferentTableVersion")
        .collect::<Vec<_>>();
    assert_eq!(cases.len(), 2);
    let batch = cases
        .iter()
        .find(|case| case["operation"] == "batch")
        .unwrap();
    assert_eq!(batch["panicked"], true);
    let ready = cases
        .iter()
        .find(|case| case["operation"] == "prepare")
        .unwrap();
    assert_eq!(ready["non_nil"], true);
    assert_eq!(ready["error"], "<nil>");
    assert_eq!(batch["events"], ready["events"]);
    let events = ready["events"].as_array().unwrap();
    let spec = Spec {
        max_rows: 10,
        ..Default::default()
    };
    let original = table(&events[0]);
    let mixed = prepare(
        events,
        &(0..events.len()).collect::<Vec<_>>(),
        &original,
        &spec,
    );
    assert_eq!(mixed.len(), 1);
    let mixed = mixed[0]
        .rows
        .iter()
        .map(|change| change.row.clone())
        .collect::<Vec<_>>();
    let error =
        sql_batch::statement_using(&original, &mixed, Kind::Insert, false, true, &mut |_, _| {
            Ok("?".into())
        })
        .unwrap_err();
    assert!(format!("{error:#}").contains("row value count mismatch"));
    let groups = partition(events).await;
    assert_eq!(identities(&groups), json!({"112":[[0,1],[2,3]]}));
    let expected = ready["commands"].as_array().unwrap();
    let mut commands = Vec::new();
    for versions in groups.values() {
        for (_, indices) in versions {
            let table = table(&events[indices[0]]);
            let prepared = prepare(events, indices, &table, &spec);
            assert_eq!(prepared.len(), 1);
            assert!(!prepared[0].normal && !prepared[0].safe);
            assert!(prepared[0]
                .rows
                .iter()
                .all(|change| change.kind == Kind::Insert));
            let rows = prepared[0]
                .rows
                .iter()
                .map(|change| change.row.clone())
                .collect::<Vec<_>>();
            let mut arguments = Vec::new();
            let sql = sql_batch::statement_using(
                &table,
                &rows,
                Kind::Insert,
                false,
                true,
                &mut |_, value| {
                    arguments.push(value.to_owned());
                    Ok("?".into())
                },
            )
            .unwrap();
            commands.push(json!({"sql":sql,"kind":1,"literal_arguments":arguments}));
        }
    }
    assert_eq!(commands.len(), expected.len());
    for (actual, expected) in commands.iter().zip(expected) {
        assert_eq!(actual["sql"], expected["sql"]);
        assert_eq!(actual["kind"], expected["kind"]);
        assert_eq!(
            actual["literal_arguments"],
            json!(expected["args"]
                .as_array()
                .unwrap()
                .iter()
                .map(literal)
                .collect::<Vec<_>>())
        );
    }
    println!(
        "PINNED_VERSION_COMMAND {}",
        json!({"test":ready["test"],"mixed_rejected":true,"commands":commands,"completed":true})
    );
}
