//! Execute pinned Go row-compaction and command assertions through production Rust code.
use super::*;
use crate::sql_compaction::{self, Change, Event};
use base64::{engine::general_purpose::STANDARD, Engine};
use serde_json::{json, Value};

fn cases(root: &str) -> Vec<Value> {
    let rows: Vec<Value> = serde_json::from_str(include_str!(
        "../../../../tests/fixtures/batch-sql-original-go.json"
    ))
    .unwrap();
    assert_eq!(rows.len(), 37);
    rows.into_iter().filter(|row| row["test"] == root).collect()
}

fn table(event: &Value) -> Table {
    Table::from_value(
        &event["table_info"],
        event["schema"].as_str().unwrap(),
        event["table"].as_str().unwrap(),
    )
    .unwrap()
}

fn literals(table: &Table, event: &Value, row: &Value) -> Vec<String> {
    let row = row.as_array().unwrap();
    if row.is_empty() {
        return Vec::new();
    }
    let columns = event["table_info"]["cols"].as_array().unwrap();
    assert_eq!(row.len(), columns.len());
    table
        .columns
        .iter()
        .map(|column| {
            let position = columns
                .iter()
                .position(|raw| raw["id"] == column.id)
                .unwrap();
            let arg = &row[position];
            let value = &arg["value"];
            if value.is_null() {
                return "NULL".into();
            }
            match column.tp {
                1 | 2 | 3 | 8 | 9 => value.as_i64().unwrap().to_string(),
                245 => format!(
                    "CAST(CONVERT({} USING utf8mb4) AS JSON)",
                    crate::codec::hex_literal(value.as_str().unwrap().as_bytes())
                ),
                _ => {
                    let bytes = match arg["type"].as_str().unwrap() {
                        "string" => value.as_str().unwrap().as_bytes().to_vec(),
                        "[]uint8" => STANDARD.decode(value.as_str().unwrap()).unwrap(),
                        other => panic!("unexpected Go batch argument type {other}"),
                    };
                    crate::codec::hex_literal(&bytes)
                }
            }
        })
        .collect()
}

fn kind(value: &Value) -> Kind {
    match value.as_u64().unwrap() {
        0 => Kind::Delete,
        1 => Kind::Insert,
        2 => Kind::Update,
        _ => panic!("unexpected original RowType"),
    }
}

fn events(case: &Value, table: &Table) -> Vec<Event> {
    case["events"]
        .as_array()
        .unwrap()
        .iter()
        .map(|event| {
            assert_eq!(table.fingerprint, self::table(event).fingerprint);
            Event {
                commit: event["commit"].as_u64().unwrap(),
                replicating: event["replicating"].as_u64().unwrap(),
                rows: event["rows"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|row| {
                        let kind = kind(&row["kind"]);
                        let previous = literals(table, event, &row["before"]);
                        let values = literals(table, event, &row["after"]);
                        let keys = if kind == Kind::Insert {
                            Vec::new()
                        } else {
                            table.key_literals(&previous).unwrap()
                        };
                        Change {
                            kind,
                            before: if kind == Kind::Insert {
                                Vec::new()
                            } else {
                                table.compaction_key(&keys).unwrap()
                            },
                            after: if kind == Kind::Delete {
                                Vec::new()
                            } else {
                                table
                                    .compaction_key(&table.key_literals(&values).unwrap())
                                    .unwrap()
                            },
                            row: Row {
                                keys,
                                values,
                                audit: None,
                            },
                        }
                    })
                    .collect(),
            }
        })
        .collect()
}

fn argument(arg: &Arg) -> Value {
    match arg {
        Arg::Null => json!({"type":"<nil>", "value":null}),
        Arg::Signed(value) => json!({"type":"int64", "value":value}),
        Arg::Text(value) => json!({"type":"string", "value":value}),
        Arg::TextBytes(value) => {
            json!({"type":"string", "value":std::str::from_utf8(value).unwrap()})
        }
        Arg::Bytes(value) => json!({"type":"[]uint8", "value":STANDARD.encode(value)}),
        other => panic!("unexpected Rust batch argument {other:?}"),
    }
}

fn command(command: Command, kind: Kind) -> Value {
    assert_eq!(command.template.matches('?').count(), command.args.len());
    json!({"sql":command.template, "args":command.args.iter().map(argument).collect::<Vec<_>>(),
        "kind":match kind { Kind::Delete => 0, Kind::Insert => 1, Kind::Update => 2 }})
}

fn run(case: &Value) -> Vec<Value> {
    let table = table(&case["events"][0]);
    let spec = crate::sql_batch::Spec {
        enabled: case["config"]["enabled"].as_bool().unwrap(),
        max_rows: case["config"]["max_rows"]
            .as_u64()
            .unwrap()
            .try_into()
            .unwrap(),
        ..Default::default()
    };
    let direct = matches!(case["operation"].as_str().unwrap(), "safe" | "unsafe");
    let forced = case["operation"] == "safe" || case["config"]["safe_mode"] == true;
    let prepared = sql_compaction::prepare(
        events(case, &table),
        &table,
        &spec,
        forced,
        case["config"]["error_safe"].as_bool().unwrap(),
        direct.then_some(true),
    )
    .unwrap();
    let mut commands = Vec::new();
    for prepared in prepared {
        assert!(
            !prepared.normal,
            "original multi-row input did not enter production batching"
        );
        for kind in [Kind::Delete, Kind::Update, Kind::Insert] {
            let rows = prepared
                .rows
                .iter()
                .filter(|change| change.kind == kind)
                .map(|change| change.row.clone())
                .collect::<Vec<_>>();
            for rows in rows.chunks(spec.limit(kind)) {
                if kind == Kind::Update && case["config"]["is_tidb"] == false {
                    for row in rows {
                        commands.push(command(
                            Command::batch_update(&table, &row.values, &row.keys, true).unwrap(),
                            kind,
                        ));
                    }
                } else {
                    commands.push(command(
                        Command::grouped(&table, rows, kind, prepared.safe, spec.where_v2, true)
                            .unwrap(),
                        kind,
                    ));
                }
            }
        }
    }
    commands
}

fn canonicalize_safe_rows(commands: &mut [Value], columns: usize) {
    for command in commands {
        if command["kind"] != 1 {
            continue;
        }
        let args = command["args"].as_array_mut().unwrap();
        assert_eq!(args.len() % columns, 0);
        let mut rows = args
            .chunks_exact(columns)
            .map(|row| row.to_vec())
            .collect::<Vec<_>>();
        rows.sort_by_key(|row| serde_json::to_string(row).unwrap());
        *args = rows.into_iter().flatten().collect();
    }
}

fn check(case: &Value) {
    let mut actual = run(case);
    let mut expected = case["commands"].as_array().unwrap().clone();
    if case["operation"] == "safe" {
        // The original assertions explicitly admit permutations of complete
        // INSERT tuples from Go map iteration. SQL phases remain ordered.
        let columns = table(&case["events"][0]).columns.len();
        canonicalize_safe_rows(&mut actual, columns);
        canonicalize_safe_rows(&mut expected, columns);
    }
    assert_eq!(actual, expected, "{} {}", case["test"], case["events"]);
    println!(
        "PINNED_BATCH_SQL {}",
        json!({"test":case["test"],"operation":case["operation"],
        "commands":actual,"completed":true})
    );
}

#[test]
fn original_generate_batch_sql_in_unsafe_mode() {
    let cases = cases("TestGenerateBatchSQLInUnSafeMode");
    assert_eq!(cases.len(), 14);
    for case in cases {
        assert_eq!(case["operation"], "unsafe");
        check(&case);
    }
}

#[test]
fn original_generate_batch_sql_in_safe_mode() {
    let cases = cases("TestGenerateBatchSQLInSafeMode");
    assert_eq!(cases.len(), 13);
    for case in cases {
        assert_eq!(case["operation"], "safe");
        check(&case);
    }
}

#[test]
fn original_prepare_dmls_with_not_null_unique_key() {
    let cases = cases("TestPrepareDMLsWithNotNullUniqueKey");
    assert_eq!(cases.len(), 1);
    let case = &cases[0];
    assert_eq!(case["operation"], "prepare");
    let table = table(&case["events"][0]);
    assert!(!table.primary && !table.keyless());
    assert_eq!(table.keys.len(), 1);
    assert_eq!(table.columns[table.keys[0].0].name, "a");
    check(case);
}

#[test]
fn original_prepare_dmls_with_expression_index() {
    let cases = cases("TestPrepareDMLsWithExpressionIndex");
    assert_eq!(cases.len(), 2);
    let case = cases
        .iter()
        .find(|case| case["operation"] == "prepare")
        .unwrap();
    let table = table(&case["events"][0]);
    let cols = case["events"][0]["table_info"]["cols"].as_array().unwrap();
    assert_eq!(cols.len(), 3);
    assert_eq!(cols.iter().filter(|col| col["hidden"] == true).count(), 1);
    assert_eq!(
        table
            .columns
            .iter()
            .map(|col| col.name.as_str())
            .collect::<Vec<_>>(),
        ["id", "j"]
    );
    // Rust keeps hidden index metadata in its schema fingerprint while its
    // decoded rows contain visible columns. Go carries a third setup operand.
    let retained: Value = serde_json::from_str(&table.fingerprint).unwrap();
    assert_eq!(retained["cols"], case["events"][0]["table_info"]["cols"]);
    assert_eq!(
        case["events"][0]["rows"][0]["after"]
            .as_array()
            .unwrap()
            .len(),
        3
    );
    let eligible = cases
        .iter()
        .find(|case| case["operation"] == "eligible")
        .unwrap();
    assert_eq!(eligible["actual"], true);
    assert!(crate::sql_batch::Spec::default().eligible(&table, 2));
    assert!(sql_compaction::uniform(&events(case, &table), false));
    check(case);
}
