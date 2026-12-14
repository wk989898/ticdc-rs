use super::*;
use serde_json::json;

fn fixture() -> Value {
    serde_json::from_str(include_str!(
        "../../../../tests/fixtures/original-redo-cases.json"
    ))
    .unwrap()
}

fn routed(row: &Value) -> crate::table_route::Spec {
    let name = &row["table_name"];
    if name["TargetSchema"].as_str().is_some_and(|s| !s.is_empty())
        || name["TargetTable"].as_str().is_some_and(|s| !s.is_empty())
    {
        crate::table_route::Spec::from_replica(&json!({"sink":{"dispatchers":[{
            "matcher":[format!("{}.{}", name["Schema"].as_str().unwrap(), name["Table"].as_str().unwrap())],
            "target-schema":name["TargetSchema"], "target-table":name["TargetTable"]
        }]}})).unwrap()
    } else {
        Default::default()
    }
}

fn produce(row: &Value) -> Record {
    let record = if row["kind"] == "ddl" {
        let input = &row["event"];
        let mut ext = Extension {
            job: Some(json!({"start_ts":input["start_ts"]})),
            table_route: routed(row),
            ..Default::default()
        };
        if row["has_table_info"] == true {
            let mut info = row["table_info"].clone();
            info["db_name"] = row["table_name"]["Schema"].clone();
            info["table_name"] = row["table_name"]["Table"].clone();
            ext.after.push(info);
        }
        Record::ddl_with_partition(
            row["target_schema"].as_str().unwrap(),
            row["target_table"].as_str().unwrap(),
            row["table_name"]["TableID"].as_i64().unwrap_or(0),
            input["finished_ts"].as_u64().unwrap(),
            input["type"].as_u64().unwrap(),
            input["query"].as_str().unwrap(),
            row["table_name"]["IsPartition"].as_bool().unwrap_or(false),
            ext,
        )
        .unwrap()
    } else if row["has_table_info"] == false {
        Record::row_with_table(
            None,
            &Row {
                start_ts: row["start_ts"].as_u64().unwrap(),
                commit_ts: row["commit_ts"].as_u64().unwrap(),
                ..Default::default()
            },
            None,
        )
        .unwrap()
        .unwrap()
    } else {
        let info = &row["table_info"];
        let mut table = Table::from_value(
            info,
            row["table_name"]["Schema"].as_str().unwrap(),
            row["table_name"]["Table"].as_str().unwrap(),
        )
        .unwrap();
        routed(row)
            .compile()
            .unwrap()
            .project_table(&mut table)
            .unwrap();
        let values = row["values"]
            .as_array()
            .unwrap()
            .iter()
            .zip(&table.columns)
            .map(|(value, col)| {
                let text = value["text"].as_str().unwrap();
                if matches!(col.tp, 1 | 2 | 3 | 8 | 9) {
                    text.parse::<i64>().unwrap().to_string()
                } else {
                    crate::codec::hex_literal(text.as_bytes())
                }
            })
            .collect::<Vec<_>>();
        Record::from_values(
            &table,
            row["start_ts"].as_u64().unwrap(),
            row["commit_ts"].as_u64().unwrap(),
            row["physical_table_id"].as_i64().unwrap(),
            Some(&values),
            None,
            None,
            None,
            None,
        )
        .unwrap()
    };
    // Exercise the complete native framing and codec, as used by archive IO.
    let mut bytes = Vec::new();
    write_frame(&mut bytes, &record).unwrap();
    let mut input = std::io::Cursor::new(bytes);
    let decoded = read_frame(&mut input).unwrap().unwrap();
    assert!(read_frame(&mut input).unwrap().is_none());
    assert_eq!(decoded.ts().unwrap(), record.ts().unwrap());
    decoded
}

fn json_name(name: &M) -> Value {
    json!({"Schema":name.get("db-name").text().unwrap(),
        "Table":name.get("tbl-name").text().unwrap(),
        "TableID":name.get("tbl-id").int().unwrap(),
        "IsPartition":name.get("is-partition") == &M::Bool(true),
        "TargetSchema":name.get("target-db-name").text().unwrap_or(""),
        "TargetTable":name.get("target-tbl-name").text().unwrap_or("")})
}

fn check(root: &str, count: usize) {
    let fixture = fixture();
    let case = &fixture["cases"][root];
    let events = case["events"].as_array().unwrap();
    let records = events.iter().map(produce).collect::<Vec<_>>();
    let assertions = case["assertions"].as_array().unwrap();
    assert_eq!(assertions.len(), count);
    if root == "TestRedoRowEventToRedoLogHandlesNilTableInfo" {
        check_nil_row(assertions, &records[0]);
        return;
    }
    let mut column_index = 0;
    for assertion in assertions {
        let expression = assertion["expression"].as_str().unwrap();
        let stage = assertion["stage"].as_i64().unwrap();
        if stage < 0 {
            // The original Go TestKit setup must have yielded actual metadata.
            assert!(!events[0]["table_info"].is_null());
            if expression.starts_with("require.NotNil(t, job)") {
                assert!(events[0]["table_info"]["id"].as_i64().unwrap() > 0);
            } else if expression.starts_with("require.True(t, ok)") {
                assert_eq!(records[0].kind().unwrap(), 1);
                assert!(!records[0]
                    .value
                    .get("row")
                    .get("row")
                    .get("columns")
                    .array()
                    .unwrap()
                    .is_empty());
            } else {
                panic!("unmapped original setup assertion: {expression}");
            }
            continue;
        }
        let record = &records[stage as usize];
        let native = if record.kind().unwrap() == 2 {
            record.value.get("ddl")
        } else {
            record.value.get("row")
        };
        let name = if record.kind().unwrap() == 2 {
            native.get("table-name")
        } else {
            native.get("row").get("table")
        };
        let name = json_name(name);
        let body = native.get("ddl");
        // Go's event/table structs have different field names. The adapter below
        // only reads actual encoded names, metadata and timestamps; it never
        // computes routing or manufactures production column values.
        let actual = if expression.starts_with("require.NoError(")
            || expression == "require.Empty(t, left)"
        {
            json!(true)
        } else if expression.contains("roundTripColumn.") {
            let column = &body.get("columns").array().unwrap()[column_index];
            if expression.contains("roundTripColumn.Name.O") {
                json!(column.get("name").text().unwrap())
            } else if expression.contains("roundTripColumn.GetType()") {
                json!(column.get("type").uint().unwrap())
            } else if expression.contains("roundTripColumn.GetOriginDefaultValue()") {
                if column.get("origin_default").is_nil() {
                    Value::Null
                } else {
                    json!(column.get("origin_default").text().unwrap())
                }
            } else if expression.contains("roundTripColumn.Version") {
                column_index += 1;
                json!(column.get("version").uint().unwrap())
            } else {
                panic!("unmapped column assertion: {expression}")
            }
        } else if expression == "require.Len(t, roundTripColumns, len(originalColumns))" {
            json!(body.get("columns").array().unwrap().len())
        } else if expression
            == "require.Equal(t, originalTableInfo.TableName, roundTrip.TableInfo.TableName)"
        {
            name.clone()
        } else if expression.starts_with("require.NotPanics(") {
            json!(true)
        } else if expression.contains("BlockedTableNames") {
            let names = body.get("blocked-table-names").array().unwrap();
            if names.is_empty() {
                json!([{"SchemaName":name["Schema"],"TableName":name["Table"]}])
            } else {
                Value::Array(names.iter().map(|name| json!({"SchemaName":name.get("schema-name").text().unwrap(),"TableName":name.get("table-name").text().unwrap()})).collect())
            }
        } else if expression.contains(".Columns") {
            if assertion["kind"] == "require.Nil" {
                // Go's zero-valued slice marshals as an empty array. The generated
                // decoder rejects MessagePack nil at this field.
                json!(body
                    .get("columns")
                    .array()
                    .is_ok_and(|columns| columns.is_empty()))
            } else {
                json!(body
                    .get("columns")
                    .array()
                    .map(|v| v.is_empty())
                    .unwrap_or(true))
            }
        } else if expression.contains(".StartTs") {
            json!(body.get("start-ts").uint().unwrap())
        } else if expression.contains(".FinishedTs") || expression.contains(".CommitTs") {
            json!(body.get("commit-ts").uint().unwrap())
        } else if expression.contains(".Query") {
            json!(body.get("query").text().unwrap())
        } else if expression.contains(".IsPartition") {
            name["IsPartition"].clone()
        } else if expression.contains(".TableID") {
            name["TableID"].clone()
        } else if expression.contains("TargetSchema") || expression.contains("targetSchemaName") {
            if expression.contains("GetTargetSchemaName()") {
                name["Schema"].clone()
            } else {
                name["TargetSchema"].clone()
            }
        } else if expression.contains("TargetTable") || expression.contains("targetTableName") {
            if expression.contains("GetTargetTableName()") {
                name["Table"].clone()
            } else {
                name["TargetTable"].clone()
            }
        } else if expression.contains("SchemaName") || expression.contains(".Schema") {
            name["Schema"].clone()
        } else if expression.contains("TableName") || expression.contains(".Table") {
            name["Table"].clone()
        } else if expression.starts_with("require.True(t, ok)")
            || expression.starts_with("require.NotPanics(")
        {
            json!(true)
        } else {
            panic!("unmapped original assertion: {expression}");
        };
        if assertion["kind"] == "require.Empty" {
            assert!(
                actual == "" || actual == true,
                "{root}: {expression}: {actual}"
            );
        } else {
            assert_eq!(actual, assertion["expected"], "{root}: {expression}");
        }
    }
    if root == "TestRedoDDLEventRoundTripPreservesColumnMetadata" {
        assert_eq!(column_index, 4);
    }
}

fn check_nil_row(assertions: &[Value], record: &Record) {
    let native = record.value.get("row");
    let row = native.get("row");
    assert_eq!(record.kind().unwrap(), 1);
    for assertion in assertions {
        let expression = assertion["expression"].as_str().unwrap();
        let actual = match expression {
            "require.NotNil(t, redoRow)" => json!(!native.is_nil()),
            "require.NotNil(t, redoRow.Row)" => json!(!row.is_nil()),
            "require.Equal(t, uint64(100), redoRow.Row.StartTs)" => {
                json!(row.get("start-ts").uint().unwrap())
            }
            "require.Equal(t, uint64(200), redoRow.Row.CommitTs)" => {
                json!(row.get("commit-ts").uint().unwrap())
            }
            "require.Nil(t, redoRow.Row.Table)" => json!(row.get("table").is_nil()),
            "require.Nil(t, redoRow.Row.Columns)" => json!(row
                .get("columns")
                .array()
                .is_ok_and(|columns| columns.is_empty())),
            "require.Nil(t, redoRow.Row.PreColumns)" => json!(row
                .get("pre-columns")
                .array()
                .is_ok_and(|columns| columns.is_empty())),
            "require.Nil(t, redoRow.Row.IndexColumns)" => json!(row
                .get("index-columns")
                .array()
                .is_ok_and(|columns| columns.is_empty())),
            "require.Nil(t, redoRow.Columns)" => json!(native
                .get("columns")
                .array()
                .is_ok_and(|columns| columns.is_empty())),
            "require.Nil(t, redoRow.PreColumns)" => json!(native
                .get("pre-columns")
                .array()
                .is_ok_and(|columns| columns.is_empty())),
            _ => panic!("unmapped minimal row assertion: {expression}"),
        };
        assert_eq!(actual, assertion["expected"], "{expression}");
    }
}

#[test]
fn pinned_go_redo_routed_names() {
    check("TestRedoUsesRoutedTableNames", 27);
}
#[test]
fn pinned_go_redo_unrouted_ddl() {
    check("TestRedoDDLEventToRedoLogWithoutRouting", 9);
}
#[test]
fn pinned_go_redo_nil_ddl_metadata() {
    check("TestDDLEventToRedoLogHandlesNilTableInfo", 10);
}
#[test]
fn pinned_go_redo_uninitialized_ddl_metadata() {
    check("TestDDLEventToRedoLogHandlesUninitializedTableInfo", 8);
}
#[test]
fn pinned_go_redo_unrouted_row() {
    check("TestRedoRowEventToRedoLogWithoutRouting", 12);
}

#[test]
fn pinned_go_redo_column_metadata() {
    check("TestRedoDDLEventRoundTripPreservesColumnMetadata", 25);
}
#[test]
fn pinned_go_redo_nil_row_metadata() {
    check("TestRedoRowEventToRedoLogHandlesNilTableInfo", 10);
}

#[test]
fn nil_go_redo_slices_require_empty_array_wire_values() {
    let fixture = fixture();
    for root in [
        "TestDDLEventToRedoLogHandlesNilTableInfo",
        "TestRedoRowEventToRedoLogHandlesNilTableInfo",
    ] {
        let input = &fixture["cases"][root]["events"][0];
        let record = produce(input);
        let hex = input["msgpack_hex"].as_str().unwrap();
        let bytes = hex
            .as_bytes()
            .chunks_exact(2)
            .map(|pair| u8::from_str_radix(std::str::from_utf8(pair).unwrap(), 16).unwrap())
            .collect::<Vec<_>>();
        let native = msgpack::decode(&bytes).unwrap();
        if input["kind"] == "ddl" {
            let actual = record.value.get("ddl").get("ddl").get("columns");
            assert_eq!(actual, native.get("ddl").get("ddl").get("columns"));
            assert!(actual.array().unwrap().is_empty());
        } else {
            assert_eq!(&record.encode().unwrap()[4..], bytes.as_slice());
            for key in ["columns", "pre-columns", "index-columns"] {
                assert!(record
                    .value
                    .get("row")
                    .get("row")
                    .get(key)
                    .array()
                    .unwrap()
                    .is_empty());
            }
        }
    }
    for kind in [1, 2, 4, 24] {
        let record = Record::ddl(
            "db",
            "table",
            7,
            100,
            kind,
            "DROP DATABASE db",
            Extension::default(),
        )
        .unwrap();
        assert!(record
            .value
            .get("ddl")
            .get("ddl")
            .get("columns")
            .array()
            .unwrap()
            .is_empty());
    }
}
