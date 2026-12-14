use crate::{cdcpb::event::Row, codec::Table};
use serde_json::Value;

fn fixture() -> Value {
    serde_json::from_str(include_str!(
        "../../tests/fixtures/original-mounter-lifecycle-cases.json"
    ))
    .unwrap()
}

fn bytes(text: &str) -> Vec<u8> {
    assert_eq!(text.len() % 2, 0);
    (0..text.len())
        .step_by(2)
        .map(|index| u8::from_str_radix(&text[index..index + 2], 16).unwrap())
        .collect()
}

#[test]
fn pinned_go_done_jobs_receive_kv_timestamps_and_synced_jobs_are_ignored() {
    let reference = fixture();
    let setup: Value =
        serde_json::from_str(include_str!("../../tests/fixtures/exchange-job.json")).unwrap();
    let jobs = Table::from_value(&setup["jobs_info"], "mysql", "tidb_ddl_job").unwrap();
    let cases = reference["jobs"].as_array().unwrap();
    assert_eq!(cases.len(), 4);
    for case in cases {
        // parseJob's original input is JSON. Wrap exactly that JSON in a
        // job_meta row so the production CDC job decoder also participates.
        let data = serde_json::to_vec(&case["raw_job"]).unwrap();
        let mut value = vec![128, 0, 1, 0, 0, 0, 5];
        value.extend_from_slice(&u16::try_from(data.len()).unwrap().to_le_bytes());
        value.extend_from_slice(&data);
        let row = Row {
            op_type: 1,
            start_ts: case["start_ts"].as_u64().unwrap(),
            commit_ts: case["commit_ts"].as_u64().unwrap(),
            value,
            ..Default::default()
        };
        assert!(case["error"].is_null());
        let actual = crate::ddl::read_job(&row, &jobs).unwrap();
        if case["job"].is_null() {
            assert!(actual.is_none(), "{}", case["name"]);
        } else {
            let actual = actual.unwrap();
            assert_eq!(actual["type"], case["job"]["type"]);
            assert_eq!(actual["state"], case["job"]["state"]);
            assert_eq!(actual["start_ts"], case["job"]["start_ts"]);
            assert_eq!(
                actual["binlog"]["FinishedTS"],
                case["job"]["binlog"]["FinishedTS"]
            );
            assert_eq!(actual, case["job"], "{}", case["name"]);
        }
    }
}

#[test]
fn schema_store_excludes_only_exact_mvcc_commit_timestamp_before_catalog_admission() {
    let reference = fixture();
    let setup: Value = serde_json::from_str(include_str!("../../tests/fixtures/exchange-job.json")).unwrap();
    let jobs = Table::from_value(&setup["jobs_info"], "mysql", "tidb_ddl_job").unwrap();
    let case = reference["jobs"].as_array().unwrap().iter().find(|case| !case["job"].is_null()).unwrap();
    let data = serde_json::to_vec(&case["raw_job"]).unwrap();
    let mut value = vec![128, 0, 1, 0, 0, 0, 5];
    value.extend_from_slice(&u16::try_from(data.len()).unwrap().to_le_bytes());
    value.extend_from_slice(&data);
    let row = Row { op_type: 1, start_ts: case["start_ts"].as_u64().unwrap(), commit_ts: case["commit_ts"].as_u64().unwrap(), value, ..Default::default() };
    assert_ne!(row.start_ts, row.commit_ts);
    let mut policy = crate::ddl::schema_store_options::Spec { ignore_ddl_commit_ts: vec![row.start_ts, row.commit_ts + 1], ..Default::default() };
    assert_eq!(crate::ddl::read_job_with_schema_store(&row, &jobs, &policy).unwrap().unwrap(), case["job"]);
    policy.ignore_ddl_commit_ts.push(row.commit_ts);
    assert!(crate::ddl::read_job_with_schema_store(&row, &jobs, &policy).unwrap().is_none());
    let mut next = row.clone(); next.commit_ts += 2;
    assert_eq!(crate::ddl::read_job_with_schema_store(&next, &jobs, &policy).unwrap().unwrap()["binlog"]["FinishedTS"], next.commit_ts);
}

#[test]
fn pinned_go_chunk_appends_preserve_all_nine_checksum_and_row_index_assertions() {
    let reference = fixture();
    let case = &reference["chunk"];
    let table = Table::from_value(&case["table_info"], "test", "t").unwrap();
    let steps = case["stages"].as_array().unwrap();
    assert_eq!(steps.len(), 9);
    let config = crate::integrity::Spec {
        integrity_check_level: "correctness".into(),
        corruption_handle_level: "error".into(),
    };
    let mut rows = Vec::new();
    let mut checksums = Vec::new();
    for (position, step) in steps.iter().enumerate() {
        assert_eq!(step["stage"], position / 3);
        assert_eq!(step["index"], position % 3);
        let row = Row {
            op_type: 1,
            key: bytes(step["key_hex"].as_str().unwrap()),
            value: bytes(step["row_hex"].as_str().unwrap()),
            old_value: bytes(step["old_row_hex"].as_str().unwrap()),
            ..Default::default()
        };
        config.check(&table, &row).unwrap();
        assert_eq!(step["checksum"]["Corrupted"], false);
        let current = crate::integrity::column_checksum(&table, &row.key, &row.value).unwrap();
        assert_eq!(Value::from(current), step["checksum"]["Current"]);
        let decoded = crate::codec::decode_row_parts(&row.value).unwrap();
        assert_eq!(
            Value::from(decoded.checksum.unwrap().version),
            step["checksum"]["Version"]
        );
        let event = crate::canal::event(&table, &row, &crate::canal::Config::default(), 1 << 20)
            .unwrap()
            .unwrap();
        let event: Value = serde_json::from_slice(&event.value).unwrap();
        assert_eq!(
            event["data"].as_array().unwrap().len(),
            step["rows_decoded"]
        );
        let values = table.wire_values(&row.key, &row.value).unwrap();
        rows.push(Value::from(table.log_row(&values).unwrap()));
        checksums.push(current);
        assert_eq!(Value::from(rows.clone()), step["chunk_rows"]);
        let selected = step["selected_chunk_index"].as_u64().unwrap() as usize;
        assert_eq!(
            Value::from(checksums[selected]),
            step["calculated_column_checksum"]
        );
        assert_eq!(
            Value::from(checksums[selected] == current),
            step["expected_equal"]
        );
    }
}

#[test]
fn real_ddl_temporal_defaults_decode_all_observed_pre_ddl_rows() {
    let reference: Value = serde_json::from_str(include_str!(
        "../../tests/fixtures/temporal-ddl-origin-default-cases.json"
    ))
    .unwrap();
    assert_eq!(reference["actual_formats"], serde_json::json!([2]));
    let cases = reference["cases"].as_array().unwrap();
    assert_eq!(cases.len(), 36);
    for case in cases {
        let table = Table::from_value(
            &case["table_info"],
            case["schema"].as_str().unwrap(),
            case["table"].as_str().unwrap(),
        )
        .unwrap();
        let key = bytes(case["key_hex"].as_str().unwrap());
        let raw = bytes(case["row_hex"].as_str().unwrap());
        assert_eq!(raw[0], 128);
        assert_eq!(case["version"], 2);
        let values = table.wire_values(&key, &raw).unwrap();
        assert_eq!(values.len(), 2);
        assert_eq!(table.log_row(&values).unwrap(), case["row"]);
        let literals = table.decode(&raw, table.handle(&key).unwrap()).unwrap();
        for (index, expected) in case["columns"].as_array().unwrap().iter().enumerate() {
            let bound = crate::sql_transport::observe_original_mounter_parameter(
                &table.columns[index],
                &literals[index],
            )
            .unwrap();
            assert_eq!(bound["kind"], expected["type"]);
            assert_eq!(bound["value"], expected["value"], "{}", case["name"]);
        }
    }
}
