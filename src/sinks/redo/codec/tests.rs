    use super::*;
    #[test]
    fn identical_weak_rows_keep_distinct_source_identities_through_native_framing() {
        let schema: Value = serde_json::from_str(include_str!(
            "../../../../tests/fixtures/force-keyless-schema.json"
        ))
        .unwrap();
        let table = Table::from_value_mode(&schema, "test", "weak", true).unwrap();
        let mut records = Vec::new();
        for handle in [10_u64, 20] {
            let mut key = table.prefix.clone();
            key.extend_from_slice(&(handle ^ (1 << 63)).to_be_bytes());
            let event = Row {
                key: key.clone(),
                value: vec![0],
                start_ts: 10,
                commit_ts: 20,
                op_type: 1,
                ..Default::default()
            };
            let record = Record::row(&table, &event, None).unwrap().unwrap();
            let record = record.for_timezone(chrono_tz::Asia::Shanghai).unwrap();
            let mut framed = Vec::new();
            write_frame(&mut framed, &record).unwrap();
            let decoded = read_frame(&mut framed.as_slice()).unwrap().unwrap();
            let ext = decoded.extension().unwrap().unwrap();
            assert_eq!(ext.row_key(&decoded).unwrap(), Some(key.as_slice()));
            records.push(ext);
        }
        assert_eq!(records[0].values, records[1].values);
        assert_ne!(records[0].source_key, records[1].source_key);
        let snapshot = Record::from_values(
            &table,
            10,
            20,
            table.id,
            records[0].values.as_deref(),
            None,
            None,
            None,
            None,
        )
        .unwrap();
        assert!(snapshot
            .extension()
            .unwrap()
            .unwrap()
            .row_key(&snapshot)
            .unwrap()
            .is_none());
        assert!(!snapshot
            .value
            .get("_ticdc_rs")
            .text()
            .unwrap()
            .contains("source_key"));
    }
    #[test]
    fn corrupt_source_identity_cannot_change_its_native_physical_table_or_record_kind() {
        let schema: Value = serde_json::from_str(include_str!(
            "../../../../tests/fixtures/force-keyless-schema.json"
        ))
        .unwrap();
        let table = Table::from_value_mode(&schema, "test", "weak", true).unwrap();
        let record =
            Record::from_values(&table, 10, 20, table.id, None, None, None, None, None).unwrap();
        let mut ext = record.extension().unwrap().unwrap();
        let mut key = table.prefix.clone();
        key.extend_from_slice(&(10_u64 ^ (1 << 63)).to_be_bytes());
        ext.source_key = Some(key.clone());
        assert!(ext.row_key(&record).unwrap().is_some());
        key[1..9].copy_from_slice(&((table.id as u64 + 1) ^ (1 << 63)).to_be_bytes());
        ext.source_key = Some(key);
        assert!(ext.row_key(&record).is_err());
        ext.source_key = Some(b"t_short".to_vec());
        assert!(ext.row_key(&record).is_err());
        ext.source_key = Some(table.prefix.clone());
        assert!(ext.row_key(&record).is_err());
        let ddl = Record::ddl(
            "test",
            "weak",
            table.id,
            20,
            3,
            "CREATE TABLE weak(n INT)",
            Default::default(),
        )
        .unwrap();
        let mut valid_key = table.prefix.clone();
        valid_key.extend_from_slice(&(10_u64 ^ (1 << 63)).to_be_bytes());
        ext.source_key = Some(valid_key);
        assert!(ext.row_key(&record).unwrap().is_some());
        assert!(ext.row_key(&ddl).is_err());
    }
    #[test]
    fn named_zone_native_records_keep_canonical_rust_values() {
        use super::*;
        let samples: Value = serde_json::from_str(include_str!(
            "../../../../tests/fixtures/sql-timestamp-native.json"
        ))
        .unwrap();
        let mut schema = samples[1]["schema"].clone();
        schema["force_replicate"] = serde_json::json!(true);
        let table = Table::from_value_mode(&schema, "test", "t", true).unwrap();
        let literal = "'2001-09-09 01:46:40.123456'".to_owned();
        let record = Record::from_values(
            &table,
            10,
            20,
            1,
            Some(std::slice::from_ref(&literal)),
            None,
            None,
            None,
            None,
        )
        .unwrap();
        let utc = record.clone().for_timezone(chrono_tz::UTC).unwrap();
        assert_eq!(record.encode().unwrap(), utc.encode().unwrap());
        let zone = crate::sql_timestamp::zone("Asia/Shanghai").unwrap();
        let local = record.for_timezone(zone).unwrap();
        assert_eq!(
            local.value.get("row").get("columns").array().unwrap()[0]
                .get("column")
                .text()
                .unwrap(),
            "2001-09-09 09:46:40.123456"
        );
        assert_eq!(
            local.extension().unwrap().unwrap().values.unwrap(),
            vec![literal]
        );
        assert_eq!(
            local.clone().for_timezone(zone).unwrap().encode().unwrap(),
            local.encode().unwrap()
        );
        let query = "ALTER TABLE t ADD COLUMN c TIMESTAMP(6) DEFAULT '2001-09-09 01:46:40.123456'";
        let record = Record::ddl(
            "test",
            "t",
            1,
            20,
            5,
            query,
            Extension {
                after: vec![schema],
                ..Default::default()
            },
        )
        .unwrap()
        .for_timezone(zone)
        .unwrap();
        assert_eq!(
            record
                .extension()
                .unwrap()
                .unwrap()
                .canonical_query
                .as_deref(),
            Some(query)
        );
        assert!(record
            .value
            .get("ddl")
            .get("ddl")
            .get("query")
            .text()
            .unwrap()
            .contains("09:46:40.123456"));
        assert_eq!(
            record
                .value
                .get("ddl")
                .get("ddl")
                .get("columns")
                .array()
                .unwrap()[0]
                .get("origin_default")
                .text()
                .unwrap(),
            "2001-09-09 01:46:40.123456"
        );
    }
    #[test]
    fn optional_char_results_survive_native_frames_without_changing_legacy_records() {
        let record = Record::ddl(
            "db",
            "t",
            1,
            30,
            3,
            "CREATE TABLE t(id INT)",
            Extension::default(),
        )
        .unwrap();
        let legacy = record.encode().unwrap();
        assert!(!record
            .value
            .get("_ticdc_rs")
            .text()
            .unwrap()
            .contains("char_values"));
        assert_eq!(
            record
                .clone()
                .with_char_values(None)
                .unwrap()
                .encode()
                .unwrap(),
            legacy
        );
        let values = vec![
            (
                7,
                serde_json::json!({"json":{"v":"中文","n":1.0},"types":["DOUBLE","STRING"]}),
            ),
            (8, Value::Null),
        ];
        let audited = record.with_char_values(Some(values.clone())).unwrap();
        let mut frame = Vec::new();
        write_frame(&mut frame, &audited).unwrap();
        let decoded = read_frame(&mut frame.as_slice()).unwrap().unwrap();
        assert_eq!(
            decoded.extension().unwrap().unwrap().char_values,
            Some(values)
        );
        assert_eq!(decoded.ts().unwrap(), 30);
    }
    #[test]
    fn native_ddl_tracks_physical_barriers_and_partition_replacements() {
        let before = serde_json::json!({"id":7,"db_name":"db","table_name":"p","partition":{"definitions":[{"id":11},{"id":12}]}});
        let after = serde_json::json!({"id":7,"db_name":"db","table_name":"p","partition":{"definitions":[{"id":12},{"id":13}]}});
        let record = Record::ddl(
            "db",
            "p",
            7,
            30,
            23,
            "ALTER TABLE p TRUNCATE PARTITION p0",
            Extension {
                before: vec![before],
                after: vec![after],
                ..Default::default()
            },
        )
        .unwrap();
        let decoded = Record::decode(&record.encode().unwrap()).unwrap();
        let ddl = decoded.value.get("ddl").get("ddl");
        assert_eq!(
            ddl.get("blocked-tables")
                .get("tables")
                .array()
                .unwrap()
                .iter()
                .map(M::int)
                .collect::<Result<Vec<_>>>()
                .unwrap(),
            vec![0, 11, 12]
        );
        assert_eq!(
            ddl.get("need-dropped-tables")
                .get("tables")
                .array()
                .unwrap()[0]
                .int()
                .unwrap(),
            11
        );
        assert_eq!(
            ddl.get("need_added_tables").array().unwrap()[0]
                .get("table")
                .int()
                .unwrap(),
            13
        );
        assert_eq!(
            ddl.get("blocked-table-names").array().unwrap()[0]
                .get("table-name")
                .text()
                .unwrap(),
            "p"
        );
    }
    #[test]
    fn framing_and_metadata_match_etcd_alignment_and_native_version() {
        let record = Record::ddl(
            "db",
            "t",
            1,
            u64::MAX,
            3,
            "CREATE TABLE t(id INT)",
            Extension::default(),
        )
        .unwrap();
        let mut bytes = Vec::new();
        write_frame(&mut bytes, &record).unwrap();
        assert_eq!(bytes.len() % 8, 0);
        assert_eq!(&bytes[8..12], &[255, 255, 0, 2]);
        assert_eq!(
            read_frame(&mut bytes.as_slice())
                .unwrap()
                .unwrap()
                .ts()
                .unwrap(),
            u64::MAX
        );
        for end in 1..bytes.len() {
            assert!(read_frame(&mut &bytes[..end]).is_err());
        }
        let value = msgpack::decode(&meta(10, 20).unwrap()).unwrap();
        assert_eq!(value.get("checkpointTs").uint().unwrap(), 10);
        assert_eq!(value.get("resolvedTs").uint().unwrap(), 20);
        assert!(meta(20, 10).is_err());
    }
