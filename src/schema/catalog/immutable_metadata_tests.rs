    use super::*;

    #[test]
    fn immutable_metadata_shared_tables_preserve_copy_and_schema_change_isolation() {
        let job: Value =
            serde_json::from_str(include_str!("../../../tests/fixtures/add-column-job.json")).unwrap();
        let mut catalog: Catalog = serde_json::from_value(json!({
            "catalog_version":1,"filter":{"rules":["*.*"],"case_sensitive":true},
            "next_key":2,"tables":[{"key":1,"schema":job["binlog"]["TableInfo"]}]
        }))
        .unwrap();
        let first = catalog.shared_tables().unwrap().remove(0);
        let before = catalog.clone();
        let second = before.shared_tables().unwrap().remove(0);
        assert!(Arc::ptr_eq(&first, &second));
        assert_eq!(
            serde_json::to_value(&catalog).unwrap(),
            serde_json::to_value(&before).unwrap()
        );
        let mut owned = catalog.tables().unwrap().remove(0);
        owned.name.push_str("_owned");
        assert_ne!(owned.name, first.name);
        assert_eq!(catalog.shared_tables().unwrap()[0].name, first.name);

        catalog.tables[0].schema["id"] = json!(first.id + 1);
        let changed = catalog.shared_tables().unwrap().remove(0);
        assert_eq!(changed.id, first.id + 1);
        assert!(!Arc::ptr_eq(&first, &changed));
        assert_eq!(before.shared_tables().unwrap()[0].id, first.id);
        catalog.tables[0].deferred_validation = true;
        assert!(catalog.shared_tables().unwrap()[0].deferred_validation);
        assert!(!first.deferred_validation);
        catalog.tables[0].schema["cols"] = json!([]);
        assert!(catalog.shared_tables().is_err());
        assert_eq!(
            before.shared_tables().unwrap()[0].fingerprint,
            first.fingerprint
        );

        let mut absent: Member = serde_json::from_value(json!({"key":3,"schema":{
            "absent":true,"db_name":"old","table_name":"removed"
        }}))
        .unwrap();
        assert!(!absent.shared_table().unwrap().present());
        absent.schema["ticdc_rs_target_fk_info"] = json!([]);
        assert!(absent.shared_table().is_err());
    }
