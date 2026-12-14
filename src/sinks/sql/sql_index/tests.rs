use super::*;
use serde_json::Value;

fn fixture() -> Value {
    serde_json::from_str(include_str!(
        "../../../../tests/fixtures/mysql-writer-original-native.json"
    ))
    .unwrap()
}
fn input(row: &Value) -> (&str, Option<&Value>, Vec<i64>) {
    let args = &row["data"]["arguments"]["items"];
    let query = args[0]["value"].as_str().unwrap();
    let metadata = args[1]["value"].get("table_info");
    let ids = args[2]["items"]
        .as_array()
        .into_iter()
        .flatten()
        .map(|v| v["value"].as_i64().unwrap())
        .collect();
    (query, metadata, ids)
}

#[test]
fn original_anonymous_indexes_preserve_native_id_order_and_exact_restored_statements() {
    let native = fixture();
    let mut count = 0;
    let mut changed = 0;
    for row in native["records"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|r| r["kind"] == "operation_restoreAnonymousIndexToNamedIndex")
    {
        let (query, metadata, ids) = input(row);
        let before = metadata.cloned();
        let expected = &row["data"]["returns"]["items"];
        assert_eq!(expected[2]["go_type"], "<nil>");
        let (actual, rewritten) = restore(query, metadata, &ids).unwrap();
        assert_eq!(
            actual,
            expected[0]["value"].as_str().unwrap(),
            "{}",
            row["test"]
        );
        assert_eq!(rewritten, expected[1]["value"].as_bool().unwrap());
        assert_eq!(metadata, before.as_ref());
        count += 1;
        changed += usize::from(rewritten);
    }
    assert_eq!(count, 25);
    assert_eq!(changed, 22);
}

#[test]
fn original_names_are_selected_from_post_schema_in_the_real_job_rewrite_path() {
    let native = fixture();
    let mut count = 0;
    for row in native["records"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|r| r["kind"] == "operation_restoreAnonymousIndexToNamedIndex")
    {
        let (query, metadata, ids) = input(row);
        let after = metadata.unwrap();
        let mut before = after.clone();
        // Project the preexisting index set from the same native metadata and
        // the captured ADD INDEX IDs. Primary indexes deliberately remain out
        // of the secondary sequence, including an ADD PRIMARY KEY subjob.
        before["index_info"]
            .as_array_mut()
            .unwrap()
            .retain(|index| {
                index["is_primary"] != true && !ids.contains(&index["id"].as_i64().unwrap())
            });
        let actual = for_job(query, &before, after, 0).unwrap();
        let result = &row["data"]["returns"]["items"];
        let expected = result[1]["value"]
            .as_bool()
            .unwrap()
            .then(|| result[0]["value"].as_str().unwrap().to_owned());
        assert_eq!(actual, expected, "{}", row["test"]);
        count += 1;
    }
    assert_eq!(count, 25);
}

#[test]
fn metadata_conversion_and_source_modes_keep_the_existing_renderer() {
    let native = fixture();
    let row = native["records"]
        .as_array()
        .unwrap()
        .iter()
        .find(|r| r["kind"] == "operation_restoreAnonymousIndexToNamedIndex")
        .unwrap();
    let (query, metadata, ids) = input(row);
    let after = metadata.unwrap();
    let mut before = after.clone();
    before["index_info"]
        .as_array_mut()
        .unwrap()
        .retain(|index| !ids.contains(&index["id"].as_i64().unwrap()));
    for mode in [1 << 20, 1 << 2] {
        assert_eq!(for_job(query, &before, after, mode).unwrap(), None);
    }
    let mut special = after.clone();
    special["cols"][0]["generated_expr_string"] = Value::from("id + 1");
    assert_eq!(for_job(query, &before, &special, 0).unwrap(), None);
    special = after.clone();
    special["cols"][0]["type"]["Tp"] = Value::from(7);
    assert_eq!(for_job(query, &before, &special, 0).unwrap(), None);
}
