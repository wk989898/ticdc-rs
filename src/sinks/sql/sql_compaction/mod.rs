//! Complete-event windows and native same-handle row compaction.
use crate::{
    codec::Table,
    sql_batch::{Kind, Row, Spec},
};
use anyhow::{ensure, Result};
use std::collections::HashMap;
mod stream;
#[cfg(test)]
pub(crate) use stream::execute as execute_prepared;
pub(crate) use stream::{stream, stream_range, PlannedRows};

/// SQL can combine resolved transactions only before the next foreign/DDL row.
pub(crate) async fn batch_end(
    tables: &[&Table],
    first: u64,
    upper: u64,
    store: &mut crate::sorter::Store,
) -> Result<u64> {
    let prefixes = tables
        .iter()
        .flat_map(|table| table.physical.iter())
        .map(|id| {
            let mut prefix = b"t".to_vec();
            prefix.extend_from_slice(&((*id as u64) ^ (1 << 63)).to_be_bytes());
            prefix.extend_from_slice(b"_r");
            prefix
        })
        .collect::<Vec<_>>();
    if prefixes.is_empty() {
        return Ok(first);
    }
    Ok(store
        .first_outside(first, upper, &prefixes)
        .await?
        .map_or(upper, |stop| if stop == first { first } else { stop - 1 }))
}

pub(crate) struct Change {
    pub kind: Kind,
    pub before: Vec<u8>,
    pub after: Vec<u8>,
    pub row: Row,
}
impl Change {
    fn split_update(self) -> (Self, Self) {
        (
            Self {
                kind: Kind::Delete,
                before: self.before,
                after: Vec::new(),
                row: Row {
                    keys: self.row.keys,
                    values: Vec::new(),
                    audit: None,
                },
            },
            Self {
                kind: Kind::Insert,
                before: Vec::new(),
                after: self.after,
                row: Row {
                    keys: Vec::new(),
                    values: self.row.values,
                    audit: self.row.audit,
                },
            },
        )
    }
}

pub(crate) struct Event {
    pub commit: u64,
    pub replicating: u64,
    pub rows: Vec<Change>,
}
impl Event {
    fn safe(&self, forced: bool, error_safe: bool) -> bool {
        forced || error_safe || self.commit < self.replicating
    }
}
pub(crate) struct Prepared {
    pub normal: bool,
    pub safe: bool,
    pub rows: Vec<Change>,
}

pub(crate) fn uniform(events: &[Event], forced: bool) -> bool {
    forced
        || events.first().is_some_and(|first| {
            events.iter().all(|event| {
                (event.commit > event.replicating) == (first.commit > first.replicating)
            })
        })
}

enum Compacted {
    Rows(Vec<Change>),
    Collision(Vec<Change>),
}
fn hash(key: &[u8]) -> u32 {
    key.iter().fold(2_166_136_261, |h, b| {
        (h ^ u32::from(*b)).wrapping_mul(16_777_619)
    })
}
fn safe(mut rows: Vec<Change>) -> Result<Compacted> {
    // A hash collision makes the native writer retain each complete event.
    // Check before consuming rows so that fallback keeps all event boundaries.
    let mut keys = HashMap::<u32, &[u8]>::with_capacity(rows.len());
    let mut collision = false;
    'scan: for change in &rows {
        for key in [
            (change.kind != Kind::Insert).then_some(change.before.as_slice()),
            (change.kind != Kind::Delete).then_some(change.after.as_slice()),
        ]
        .into_iter()
        .flatten()
        {
            ensure!(!key.is_empty(), "empty SQL compaction handle");
            if let Some(previous) = keys.insert(hash(key), key) {
                if previous != key {
                    collision = true;
                    break 'scan;
                }
            }
        }
    }
    // A pure insert window with distinct hashes already has one survivor
    // per handle. Keep the same hash order without building a second map.
    // Repeated handles still use the normal transition checks below.
    if !collision && keys.len() == rows.len() && rows.iter().all(|c| c.kind == Kind::Insert) {
        drop(keys);
        rows.sort_by_cached_key(|change| hash(&change.after));
        return Ok(Compacted::Rows(rows));
    }
    drop(keys);
    if collision {
        return Ok(Compacted::Collision(rows));
    }
    let mut last = HashMap::<u32, Change>::new();
    let mut insert = |change: Change| -> Result<()> {
        let key = if change.kind == Kind::Delete {
            &change.before
        } else {
            &change.after
        };
        let kind = change.kind;
        if let Some(previous) = last.insert(hash(key), change) {
            ensure!(
                previous.kind != kind,
                "invalid consecutive SQL compaction row types"
            );
        }
        Ok(())
    };
    for change in rows {
        if change.kind != Kind::Update {
            insert(change)?;
            continue;
        }
        let (delete, insert_row) = change.split_update();
        insert(delete)?;
        insert(insert_row)?;
    }
    // Map iteration order is unspecified. Stable hash order makes local replay and
    // traces reproducible without changing the selected rows or SQL phases.
    let mut last = last.into_iter().collect::<Vec<_>>();
    last.sort_unstable_by_key(|(hash, _)| *hash);
    Ok(Compacted::Rows(
        last.into_iter().map(|(_, row)| row).collect(),
    ))
}
fn ordinary(rows: Vec<Change>) -> Result<Compacted> {
    // Only a live INSERT or UPDATE can absorb another change. Keep survivor
    // positions in source order, including the native DELETE preimage and
    // the later UPDATE's values. A DELETE ends this key's current chain.
    let mut pending = HashMap::<Vec<u8>, usize>::with_capacity(rows.len());
    let mut output = Vec::<Option<Change>>::with_capacity(rows.len());
    for mut next in rows {
        if next.kind == Kind::Update {
            ensure!(
                next.before == next.after,
                "SQL compaction UPDATE changes its handle"
            );
        }
        if next.kind == Kind::Insert {
            ensure!(
                pending.insert(next.after.clone(), output.len()).is_none(),
                "invalid same-key SQL compaction INSERT"
            );
        } else if next.kind == Kind::Update {
            if let Some(index) = pending.insert(next.after.clone(), output.len()) {
                let previous = output[index].take().unwrap();
                if previous.kind == Kind::Insert {
                    next.kind = Kind::Insert;
                    next.before.clear();
                    next.row.keys.clear();
                }
            }
        } else if let Some(index) = pending.remove(&next.before) {
            let mut previous = output[index].take().unwrap();
            if previous.kind == Kind::Update {
                previous.kind = Kind::Delete;
                previous.after.clear();
                previous.row.values.clear();
                previous.row.audit = None;
                output[index] = Some(previous);
                continue;
            }
        }
        output.push(Some(next));
    }
    Ok(Compacted::Rows(output.into_iter().flatten().collect()))
}

fn prepare_event(
    event: Event,
    table: &Table,
    spec: &Spec,
    forced: bool,
    error_safe: bool,
) -> Prepared {
    let normal = !spec.eligible(table, event.rows.len() as u64);
    let safe = if normal {
        event.safe(forced, error_safe)
    } else {
        forced || error_safe || event.commit <= event.replicating
    };
    let mut rows = event.rows;
    if safe && !normal {
        let mut rewritten = Vec::with_capacity(rows.len());
        for change in rows {
            if change.kind == Kind::Update {
                let (delete, insert) = change.split_update();
                rewritten.extend([delete, insert]);
            } else {
                rewritten.push(change);
            }
        }
        rows = rewritten;
    }
    Prepared { normal, safe, rows }
}

pub(crate) fn prepare(
    events: Vec<Event>,
    table: &Table,
    spec: &Spec,
    forced: bool,
    error_safe: bool,
    eligible: Option<bool>,
) -> Result<Vec<Prepared>> {
    let count = events.iter().map(|event| event.rows.len() as u64).sum();
    if !eligible.unwrap_or_else(|| spec.eligible(table, count) && uniform(&events, forced)) {
        return Ok(events
            .into_iter()
            .map(|event| Prepared {
                normal: true,
                safe: event.safe(forced, error_safe),
                rows: event.rows,
            })
            .collect());
    }
    let mut output = Vec::new();
    let mut pending = events.into_iter().peekable();
    while let Some(first) = pending.next() {
        let mut window = vec![first];
        let mut count = window[0].rows.len();
        while pending
            .peek()
            .is_some_and(|next| count.saturating_add(next.rows.len()) <= spec.max_rows)
        {
            let next = pending.next().unwrap();
            count += next.rows.len();
            window.push(next);
        }
        let in_safe = window[0].safe(forced, error_safe);
        if window.len() == 1 {
            output.push(Prepared {
                normal: false,
                safe: in_safe,
                rows: window.pop().unwrap().rows,
            });
            continue;
        }
        let lengths = window
            .iter()
            .map(|event| event.rows.len())
            .collect::<Vec<_>>();
        let rows = window
            .iter_mut()
            .flat_map(|event| std::mem::take(&mut event.rows))
            .collect();
        let compacted = if in_safe {
            safe(rows)?
        } else {
            ordinary(rows)?
        };
        match compacted {
            Compacted::Rows(rows) => output.push(Prepared {
                normal: false,
                safe: in_safe,
                rows,
            }),
            Compacted::Collision(rows) => {
                let mut rows = rows.into_iter();
                for (event, length) in window.into_iter().zip(lengths) {
                    output.push(Prepared {
                        normal: false,
                        safe: event.safe(forced, error_safe),
                        rows: rows.by_ref().take(length).collect(),
                    });
                }
            }
        }
    }
    Ok(output)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{json, Value};

    #[test]
    fn compaction_requires_exact_handles_and_unfiltered_changes() {
        let cases: Vec<Value> = serde_json::from_str(include_str!(
            "../../../../tests/fixtures/sql-compaction-keys-native.json"
        ))
        .unwrap();
        let table = |collation: &str| {
            let case = cases
                .iter()
                .find(|v| {
                    let field = &v["table"]["cols"][0]["type"];
                    field["Tp"] == 15 && field["Collate"] == collation
                })
                .unwrap();
            Table::from_value(&case["table"], "test", "items").unwrap()
        };
        let text = table("utf8mb4_general_ci");
        let binary = table("binary");
        let plain = crate::event_filter::Spec::default().compile().unwrap();
        assert!(stream::preserve_events(&text, &plain));
        assert!(!stream::preserve_events(&binary, &plain));
        for mut rule in [
            json!({"ignore_event": ["insert"]}),
            json!({"ignore_event": ["delete"]}),
            json!({"ignore_insert_value_expr": "k = 1"}),
            json!({"ignore_delete_value_expr": "k = 1"}),
        ] {
            rule["matcher"] = json!([format!("{}.{}", binary.db, binary.name)]);
            let spec: crate::event_filter::Spec =
                serde_json::from_value(json!({"event_filters": [rule]})).unwrap();
            assert!(stream::preserve_events(&binary, &spec.compile().unwrap()));
        }
    }

    #[test]
    fn composite_binary_handles_preserve_field_boundaries_in_both_modes() {
        let fixture: Value = serde_json::from_str(include_str!(
            "../../../../tests/fixtures/sql-compaction-native.json"
        ))
        .unwrap();
        let mut raw = fixture["table"].clone();
        raw["pk_is_handle"] = json!(false);
        for col in raw["cols"].as_array_mut().unwrap().iter_mut() {
            col["type"] =
                json!({"Tp":15,"Flen":20,"Flag":129,"Charset":"binary","Collate":"binary"});
        }
        let keys = raw["cols"]
            .as_array()
            .unwrap()
            .iter()
            .take(2)
            .enumerate()
            .map(|(i, col)| json!({"name":col["name"],"offset":i,"length":-1}))
            .collect::<Vec<_>>();
        raw["index_info"] = json!([{"id":1,"is_unique":true,"state":5,"idx_cols":keys}]);
        let table = Table::from_value(&raw, "test", "items").unwrap();
        for forced in [false, true] {
            let events = [["X'61'", "X'0062'"], ["X'6100'", "X'62'"]]
                .into_iter()
                .enumerate()
                .map(|(i, values)| {
                    let values = values.map(str::to_owned).to_vec();
                    let key = table.compaction_key(&values).unwrap();
                    Event {
                        commit: 20 + i as u64,
                        replicating: 10,
                        rows: vec![Change {
                            kind: Kind::Update,
                            before: key.clone(),
                            after: key,
                            row: Row {
                                keys: values.clone(),
                                values,
                                audit: None,
                            },
                        }],
                    }
                })
                .collect();
            let output = prepare(events, &table, &Spec::default(), forced, false, None).unwrap();
            assert_eq!(
                output.iter().map(|batch| batch.rows.len()).sum::<usize>(),
                2
            );
        }
    }

    #[tokio::test]
    #[ignore = "requires SQL_PREDICATE_TEST_SOCKET pointing to an isolated MySQL"]
    async fn filtered_delete_preserves_two_inserts_in_safe_mode() -> Result<()> {
        use sqlx::{Connection, Executor};
        let options = sqlx::mysql::MySqlConnectOptions::new()
            .username("root")
            .socket(std::env::var("SQL_PREDICATE_TEST_SOCKET")?);
        let mut down = sqlx::MySqlConnection::connect_with(&options).await?;
        let db = format!("filtered_rows_{}", uuid::Uuid::new_v4().simple());
        let quoted = crate::codec::quote(&db);
        down.execute(format!("CREATE DATABASE {quoted}").as_str())
            .await?;
        let root = std::env::temp_dir().join(&db);
        let result = async {
            let table = Table::from_value(
                &json!({
                    "id":120, "pk_is_handle":true, "cols":[
                        {"id":1, "state":5, "name":{"O":"id","L":"id"}, "type":{"Tp":3,"Flag":3}},
                        {"id":2, "state":5, "name":{"O":"v","L":"v"}, "type":{"Tp":3,"Flag":1}},
                    ]
                }),
                &db,
                "items",
            )?;
            down.execute(
                format!(
                    "CREATE TABLE {}(id INT PRIMARY KEY,v INT NOT NULL)",
                    table.qualified
                )
                .as_str(),
            )
            .await?;
            let (_stop, mut control) = crate::worker::Control::new(String::new());
            control.event_filter = crate::event_filter::Spec {
                ignore_txn_start_ts: vec![12],
                ..Default::default()
            }
            .compile()?;
            control.safe_mode = true;
            control.sql_writer.child = true;
            control.sql_transport.initialize(&mut down).await?;
            let mut pipeline = crate::pipeline::Pipeline::new(
                [1],
                10,
                "filtered_rows",
                &root,
                Default::default(),
                Default::default(),
            )
            .await?;
            let mut pd = crate::source::Pd::offline_for_test();
            let mut key = table.prefix.clone();
            key.extend_from_slice(&((1u64 << 63) + 1).to_be_bytes());
            let value = |v| vec![0x80, 0, 1, 0, 0, 0, 2, 1, 0, v];
            for (start_ts, commit_ts, op_type, value, old_value) in [
                (11, 20, 1, value(3), vec![]),
                (12, 21, 2, vec![], value(3)),
                (13, 22, 1, value(9), vec![]),
            ] {
                pipeline
                    .store
                    .committed(&crate::cdcpb::event::Row {
                        key: key.clone(),
                        start_ts,
                        commit_ts,
                        op_type,
                        value,
                        old_value,
                        ..Default::default()
                    })
                    .await?;
            }
            let mut jobs = Table::absent("mysql", "tidb_ddl_job");
            jobs.prefix = b"ddl".to_vec();
            let mut tx = down.begin().await?;
            let applied = stream(
                &mut tx,
                &[&table],
                &jobs,
                &mut pipeline,
                10,
                22,
                &mut control,
                &mut pd,
            )
            .await?;
            control.sql_transport.flush(&mut tx).await?;
            tx.commit().await?;
            assert_eq!(applied, 2);
            let rows: Vec<(i32, i32)> =
                sqlx::query_as(&format!("SELECT id,v FROM {}", table.qualified))
                    .fetch_all(&mut down)
                    .await?;
            assert_eq!(rows, [(1, 9)]);
            Ok::<_, anyhow::Error>(())
        }
        .await;
        down.execute(format!("DROP DATABASE {quoted}").as_str())
            .await?;
        if root.exists() {
            std::fs::remove_dir_all(root)?;
        }
        result
    }

    #[test]
    fn safe_insert_window_preserves_hash_order_and_duplicate_checks() {
        let insert = |key: &[u8]| Change {
            kind: Kind::Insert,
            before: Vec::new(),
            after: key.to_vec(),
            row: Row {
                keys: Vec::new(),
                values: Vec::new(),
                audit: None,
            },
        };
        let Compacted::Rows(output) = safe(vec![insert(b"c"), insert(b"a"), insert(b"b")]).unwrap()
        else {
            panic!("distinct handles");
        };
        assert_eq!(output.len(), 3);
        assert!(output
            .windows(2)
            .all(|w| hash(&w[0].after) < hash(&w[1].after)));
        assert!(safe(vec![insert(b"a"), insert(b"a")]).is_err());
        let rows = vec![insert(b"costarring"), insert(b"liquid")];
        assert_eq!(hash(&rows[0].after), hash(&rows[1].after));
        assert!(matches!(safe(rows).unwrap(), Compacted::Collision(_)));
    }

    #[test]
    fn native_compaction_handle_encoding_and_real_hash_collision_fallback() {
        let cases: Vec<Value> = serde_json::from_str(include_str!(
            "../../../../tests/fixtures/sql-compaction-keys-native.json"
        ))
        .unwrap();
        for value in &cases {
            let table = Table::from_value(&value["table"], "test", "keys").unwrap();
            let keys = value["literals"]
                .as_array()
                .unwrap()
                .iter()
                .map(|v| v.as_str().unwrap().to_owned())
                .collect::<Vec<_>>();
            let key = table.compaction_key(&keys).unwrap();
            let hex = key.iter().map(|b| format!("{b:02x}")).collect::<String>();
            assert_eq!(hex, value["key"].as_str().unwrap(), "{value}");
            assert_eq!(
                u64::from(hash(&key)),
                value["hash"].as_u64().unwrap(),
                "{value}"
            );
        }
        let value = cases
            .iter()
            .find(|v| v["literals"][0] == "X'636f7374617272696e67'")
            .unwrap();
        let table = Table::from_value(&value["table"], "test", "keys").unwrap();
        let mut events = Vec::new();
        let mut hashes = Vec::new();
        for literal in ["X'636f7374617272696e67'", "X'6c6971756964'"] {
            let keys = vec![literal.to_owned()];
            let key = table.compaction_key(&keys).unwrap();
            hashes.push(hash(&key));
            events.push(Event {
                commit: 20 + events.len() as u64,
                replicating: 10,
                rows: vec![Change {
                    kind: Kind::Update,
                    before: key.clone(),
                    after: key,
                    row: Row {
                        keys: keys.clone(),
                        values: keys,
                        audit: None,
                    },
                }],
            });
        }
        assert_eq!(hashes[0], hashes[1]);
        let prepared = prepare(events, &table, &Spec::default(), true, false, None).unwrap();
        assert_eq!(prepared.len(), 2);
        assert!(prepared.iter().all(|batch| !batch.normal
            && batch.safe
            && batch.rows.len() == 1
            && batch.rows[0].kind == Kind::Update));
    }

    #[test]
    fn safe_event_with_filtered_deletes_keeps_delete_and_replace_phases() {
        let fixture: Value = serde_json::from_str(include_str!(
            "../../../../tests/fixtures/sql-compaction-native.json"
        ))
        .unwrap();
        let table = Table::from_value(&fixture["table"], "test", "items").unwrap();
        let event = Event {
            commit: 100,
            replicating: 100,
            rows: vec![
                Change {
                    kind: Kind::Update,
                    before: b"a".to_vec(),
                    after: b"a".to_vec(),
                    row: Row {
                        keys: vec!["1".into()],
                        values: vec!["1".into(), "2".into()],
                        audit: None,
                    },
                },
                Change {
                    kind: Kind::Insert,
                    before: Vec::new(),
                    after: b"b".to_vec(),
                    row: Row {
                        keys: Vec::new(),
                        values: vec!["3".into(), "4".into()],
                        audit: None,
                    },
                },
            ],
        };
        let prepared = prepare_event(event, &table, &Spec::default(), false, false);
        assert!(!prepared.normal && prepared.safe);
        assert_eq!(prepared.rows.len(), 3);
        assert!(prepared.rows[0].kind == Kind::Delete);
        assert_eq!(prepared.rows[0].row.keys, ["1"]);
        assert!(prepared.rows[1..]
            .iter()
            .all(|row| row.kind == Kind::Insert));
        assert_eq!(prepared.rows[1].row.values, ["1", "2"]);
        assert_eq!(prepared.rows[2].row.values, ["3", "4"]);
    }

    #[test]
    fn native_compaction_transitions_windows_and_safe_mode_boundaries() {
        let fixture: Value = serde_json::from_str(include_str!(
            "../../../../tests/fixtures/sql-compaction-native.json"
        ))
        .unwrap();
        let table = Table::from_value(&fixture["table"], "test", "items").unwrap();
        let mut errors = 0;
        for value in fixture["cases"].as_array().unwrap() {
            let forced = value["forced"].as_bool().unwrap();
            let events = value["events"]
                .as_array()
                .unwrap()
                .iter()
                .map(|event| {
                    let literals = |key| {
                        event[key].as_array().map_or_else(Vec::new, |v| {
                            v.iter().map(Value::to_string).collect::<Vec<_>>()
                        })
                    };
                    let pre = literals("pre");
                    let post = literals("post");
                    let kind = match event["kind"].as_str().unwrap() {
                        "D" => Kind::Delete,
                        "U" => Kind::Update,
                        _ => Kind::Insert,
                    };
                    let key = |values: &[String]| {
                        values
                            .first()
                            .map_or_else(Vec::new, |id| format!("{id}\0").into_bytes())
                    };
                    Event {
                        commit: event["commit"].as_u64().unwrap(),
                        replicating: event["replicating"].as_u64().unwrap(),
                        rows: vec![Change {
                            kind,
                            before: key(&pre),
                            after: key(&post),
                            row: Row {
                                keys: pre.first().cloned().into_iter().collect(),
                                values: post,
                                audit: None,
                            },
                        }],
                    }
                })
                .collect::<Vec<_>>();
            let mut pending = events.into_iter();
            let mut events = Vec::new();
            let width = value["event_width"].as_u64().unwrap() as usize;
            while let Some(mut event) = pending.next() {
                for next in pending.by_ref().take(width - 1) {
                    event.commit = next.commit;
                    event.replicating = next.replicating;
                    event.rows.extend(next.rows);
                }
                events.push(event);
            }
            let spec = Spec {
                max_rows: value["limit"].as_u64().unwrap() as usize,
                max_updates: value["limit"].as_u64().unwrap() as usize,
                ..Spec::default()
            };
            assert_eq!(
                spec.eligible(&table, events.iter().map(|e| e.rows.len() as u64).sum())
                    && uniform(&events, forced),
                value["eligible"].as_bool().unwrap(),
                "{value}"
            );
            let prepared = prepare(
                events,
                &table,
                &spec,
                forced,
                value["error_safe"].as_bool().unwrap(),
                None,
            );
            assert_eq!(prepared.is_err(), value["panic"] == true, "{value}");
            let Ok(prepared) = prepared else {
                errors += 1;
                continue;
            };
            let mut operations = Vec::new();
            let mut layout = Vec::new();
            let mut append = |rows: &[&Change], kind: Kind, safe: bool| {
                let tag = match kind {
                    Kind::Delete => "D",
                    Kind::Update => "U",
                    Kind::Insert if safe => "R",
                    _ => "I",
                };
                layout.push(json!([tag, rows.len()]));
                for change in rows {
                    operations.push(match kind {
                        Kind::Delete => format!("D:{}", change.row.keys[0]),
                        Kind::Update => {
                            format!("U:{}:{}", change.row.keys[0], change.row.values.join(","))
                        }
                        Kind::Insert => format!("{tag}:{}", change.row.values.join(",")),
                    });
                }
            };
            for batch in &prepared {
                if batch.normal {
                    for row in &batch.rows {
                        if row.kind == Kind::Update && batch.safe {
                            append(&[row], Kind::Delete, true);
                            append(&[row], Kind::Insert, true);
                        } else {
                            append(&[row], row.kind, batch.safe);
                        }
                    }
                } else {
                    for kind in [Kind::Delete, Kind::Update, Kind::Insert] {
                        let rows = batch
                            .rows
                            .iter()
                            .filter(|r| r.kind == kind)
                            .collect::<Vec<_>>();
                        let limit = if kind == Kind::Update && value["tidb"] != true {
                            1
                        } else {
                            spec.limit(kind)
                        };
                        for chunk in rows.chunks(limit) {
                            append(chunk, kind, batch.safe);
                        }
                    }
                }
            }
            operations.sort();
            let strings = |key| value[key].as_array().cloned().unwrap_or_default();
            assert_eq!(json!(operations), json!(strings("operations")), "{value}");
            assert_eq!(json!(layout), json!(strings("layout")), "{value}");
        }
        assert_eq!(fixture["cases"].as_array().unwrap().len(), 6576);
        assert!(errors > 0);
    }

    #[tokio::test]
    #[ignore = "requires SQL_PREDICATE_TEST_SOCKET pointing to an isolated MySQL or TiDB"]
    async fn grouped_updates_release_virtual_keys_and_restore_missing_rows() -> Result<()> {
        use crate::{cdcpb::event::Row, pipeline::Pipeline, source::Pd, worker::Control};
        use sqlx::{Connection, Executor};
        let opts = sqlx::mysql::MySqlConnectOptions::new()
            .username("root")
            .socket(std::env::var("SQL_PREDICATE_TEST_SOCKET")?);
        let mut down = sqlx::MySqlConnection::connect_with(&opts).await?;
        let db = format!("update_rows_{}", uuid::Uuid::new_v4().simple());
        let root = std::env::temp_dir().join(&db);
        let mut jobs = Table::absent("mysql", "tidb_ddl_job");
        jobs.prefix = b"ddl".to_vec();
        down.execute(format!("CREATE DATABASE {db}").as_str())
            .await?;
        let result = async {
            for (virtual_index, safe, batch) in [
                (false, false, true),
                (false, true, true),
                (true, false, true),
                (true, true, true),
                (true, false, false),
                (true, true, false),
            ] {
                let mut schema = json!({"id":120,"pk_is_handle":true,"cols":[
                    {"id":1,"state":5,"name":{"O":"id","L":"id"},"type":{"Tp":3,"Flag":3}},
                    {"id":2,"state":5,"name":{"O":"v","L":"v"},"type":{"Tp":3,"Flag":1}}
                ]});
                let extra = if virtual_index {
                    schema["cols"].as_array_mut().unwrap().push(json!({
                        "id":3,"state":5,"name":{"O":"g","L":"g"},"type":{"Tp":3,"Flag":4},
                        "generated_expr_string":"`v` + 1","generated_stored":false
                    }));
                    schema["index_info"] = json!([{"id":1,"is_unique":true,"state":5,
                        "idx_cols":[{"name":{"O":"g","L":"g"},"length":-1,"offset":2}]}]);
                    ",g INT AS (v+1) VIRTUAL, UNIQUE(g)"
                } else {
                    ""
                };
                let name = format!("items_{virtual_index}_{safe}_{batch}");
                let table = Table::from_value(&schema, &db, &name)?;
                let target = &table.qualified;
                down.execute(
                    format!("CREATE TABLE {target}(id INT PRIMARY KEY,v INT NOT NULL{extra})")
                        .as_str(),
                )
                .await?;
                let seed = if virtual_index || !safe {
                    "(1,3),(2,9)"
                } else {
                    "(2,9)"
                };
                down.execute(format!("INSERT INTO {target}(id,v) VALUES {seed}").as_str())
                    .await?;
                let (_stop, mut control) = Control::new(String::new());
                control.safe_mode = safe;
                control.sql_batch.enabled = batch;
                control.sql_writer.child = true;
                control.sql_transport.initialize(&mut down).await?;
                let stats = std::sync::Arc::new(crate::sorter::Stats::default());
                let mut pipe =
                    Pipeline::new([1], 10, &name, &root, Default::default(), stats.clone()).await?;
                let value = |v| vec![128, 0, 1, 0, 0, 0, 2, 1, 0, v];
                for (id, old, new) in [(1, 3, 9), (2, 9, 3)] {
                    let mut key = table.prefix.clone();
                    key.extend_from_slice(&((1u64 << 63) + id).to_be_bytes());
                    pipe.store
                        .committed(&Row {
                            key,
                            start_ts: 19,
                            commit_ts: 20,
                            op_type: 1,
                            old_value: value(old),
                            value: value(new),
                            ..Default::default()
                        })
                        .await?;
                }
                let mut pd = Pd::offline_for_test();
                let mut tx = down.begin().await?;
                control.sql_transport.start_batch();
                stream(
                    &mut tx,
                    &[&table],
                    &jobs,
                    &mut pipe,
                    10,
                    20,
                    &mut control,
                    &mut pd,
                )
                .await?;
                control.sql_transport.flush(&mut tx).await?;
                tx.commit().await?;
                let actual: Vec<(i32, i32)> =
                    sqlx::query_as(&format!("SELECT id,v FROM {target} ORDER BY id"))
                        .fetch_all(&mut down)
                        .await?;
                ensure!(actual == [(1, 9), (2, 3)], "{target} returned {actual:?}");
                // One planning scan plus one UPDATE or two DELETE/INSERT scans.
                let reads = stats.telemetry.snapshot()["sorter_read"].rows;
                ensure!(
                    reads == if safe || virtual_index { 6 } else { 4 },
                    "{target} read {reads} rows"
                );
            }
            Ok::<_, anyhow::Error>(())
        }
        .await;
        down.execute(format!("DROP DATABASE {db}").as_str()).await?;
        if root.exists() {
            std::fs::remove_dir_all(root)?;
        }
        result
    }
}

#[cfg(test)]
mod eligibility_tests {
    //! Original eligibility and schema-index assertions, using observed inputs and results.
    use super::{uniform, Change, Event};
    use crate::{
        codec::Table,
        sql_batch::{Kind, Row, Spec},
    };
    use base64::{engine::general_purpose::STANDARD, Engine};
    use serde_json::Value;

    fn cases(operation: &str) -> Vec<Value> {
        let rows: Vec<Value> = serde_json::from_str(include_str!(
            "../../../../tests/fixtures/batch-eligibility-original.json"
        ))
        .unwrap();
        assert_eq!(rows.len(), 16);
        rows.into_iter()
            .filter(|row| row["operation"] == operation)
            .collect()
    }

    fn events(case: &Value) -> Vec<Event> {
        case["events"]
            .as_array()
            .unwrap()
            .iter()
            .map(|event| Event {
                commit: event["commit"].as_u64().unwrap(),
                replicating: event["replicating"].as_u64().unwrap(),
                rows: (0..event["length"].as_u64().unwrap())
                    .map(|_| Change {
                        kind: Kind::Insert,
                        before: Vec::new(),
                        after: Vec::new(),
                        row: Row {
                            keys: Vec::new(),
                            values: Vec::new(),
                            audit: None,
                        },
                    })
                    .collect(),
            })
            .collect()
    }

    #[test]
    fn batch_eligibility_respects_table_keys_and_row_shape() {
        let cases = cases("should_batch");
        assert_eq!(cases.len(), 8);
        for case in cases {
            let table = Table::from_value_mode(
                &case["table_info"],
                case["schema"].as_str().unwrap(),
                case["table"].as_str().unwrap(),
                true,
            )
            .unwrap();
            let spec = Spec {
                enabled: case["enabled"].as_bool().unwrap(),
                ..Spec::default()
            };
            let events = events(&case);
            let count = events.iter().map(|event| event.rows.len() as u64).sum();
            let actual = spec.eligible(&table, count)
                && uniform(&events, case["safe_mode"].as_bool().unwrap());
            assert_eq!(case["actual"], case["original_expected"], "{case}");
            assert_eq!(actual, case["actual"].as_bool().unwrap(), "{case}");
        }
    }

    #[test]
    fn safe_mode_must_be_uniform_across_rows() {
        let cases = cases("uniform");
        assert_eq!(cases.len(), 7);
        for case in cases {
            let actual = uniform(&events(&case), case["safe_mode"].as_bool().unwrap());
            assert_eq!(case["actual"], case["original_expected"], "{case}");
            assert_eq!(actual, case["actual"].as_bool().unwrap(), "{case}");
        }
    }

    #[test]
    fn original_mysql_gen_key_list_preserves_schema_index_with_virtual_column() {
        let cases = cases("key");
        assert_eq!(cases.len(), 1);
        let case = &cases[0];
        let table = Table::from_value_mode(
            &case["table_info"],
            case["schema"].as_str().unwrap(),
            case["table"].as_str().unwrap(),
            true,
        )
        .unwrap();
        let columns = table
            .keys
            .iter()
            .map(|(index, _)| table.columns[*index].id)
            .collect::<Vec<_>>();
        assert_eq!(serde_json::json!(columns), case["handle_column_ids"]);
        let values = case["values"]
            .as_array()
            .unwrap()
            .iter()
            .map(|value| {
                if value["is_null"] == true {
                    "NULL".to_owned()
                } else {
                    value["value"].as_i64().unwrap().to_string()
                }
            })
            .collect::<Vec<_>>();
        // Select handles from schema positions before serializing the complete key.
        // The preceding virtual column is absent from the CDC-visible row offsets.
        let keys = table.key_literals(&values).unwrap();
        let actual = table.compaction_key(&keys).unwrap();
        assert_eq!(
            actual,
            STANDARD
                .decode(case["actual_base64"].as_str().unwrap())
                .unwrap()
        );
    }
}
