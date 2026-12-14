    use super::*;
    fn descriptor(
        present: bool,
        observed_ts: u64,
        discovered_ts: Option<u64>,
    ) -> crate::dispatcher::schema::Descriptor {
        let job: Value = serde_json::from_str(include_str!(
            "../../../../../../tests/fixtures/add-column-job.json"
        ))
        .unwrap();
        let table = Table::from_value(&job["binlog"]["TableInfo"], "test", "t").unwrap();
        crate::dispatcher::schema::Descriptor {
            feed: "feed".into(),
            source: 7,
            table_id: table.id,
            table: serde_json::from_str(&table.fingerprint).unwrap(),
            present,
            observed_ts,
            discovered_ts,
        }
    }
    #[test]
    fn future_physical_ddl_and_recovery_invalidate_the_old_merge_without_replaying_stale_tombstones(
    ) {
        let original = descriptor(true, 80, Some(50));
        let table = Table::from_value(&original.table, "", "").unwrap();
        let mut transition = super::super::tests::transition();
        transition.table = table.id;
        transition.after.as_mut().unwrap().physical = table.physical.clone();
        let schema = Schema {
            checkpoint: 100,
            physical: BTreeMap::from([(table.id, table.physical.clone())]),
        };
        assert!(schema
            .invalidation(&transition, Some(&descriptor(false, 90, Some(50))))
            .unwrap()
            .is_none());
        assert!(schema
            .invalidation(&transition, Some(&descriptor(false, 200, Some(50))))
            .unwrap()
            .is_some());
        assert!(schema
            .invalidation(&transition, Some(&descriptor(true, 300, Some(250))))
            .unwrap()
            .is_some());
        assert!(schema
            .invalidation(&transition, Some(&descriptor(true, 300, Some(50))))
            .unwrap()
            .is_none());
        let caught_up = Schema {
            checkpoint: 350,
            physical: schema.physical,
        };
        assert!(caught_up
            .invalidation(&transition, Some(&descriptor(true, 300, Some(250))))
            .unwrap()
            .is_none());
    }
    #[test]
    fn committed_drop_and_future_partition_geometry_invalidate_but_schema_only_changes_do_not() {
        let mut observed = descriptor(true, 200, None);
        let table = Table::from_value(&observed.table, "", "").unwrap();
        let mut transition = super::super::tests::transition();
        transition.table = table.id;
        transition.after.as_mut().unwrap().physical = table.physical.clone();
        let schema = Schema {
            checkpoint: 100,
            physical: BTreeMap::from([(table.id, table.physical.clone())]),
        };
        assert!(schema
            .invalidation(&transition, Some(&observed))
            .unwrap()
            .is_none());
        observed.table["partition"] = json!({"enable":true,"type":2,"expr":"id","definitions":[{"id":table.id+1,"name":{"O":"p0","L":"p0"}}]});
        assert!(schema
            .invalidation(&transition, Some(&observed))
            .unwrap()
            .is_some());
        assert!(Schema {
            checkpoint: 300,
            physical: BTreeMap::new()
        }
        .invalidation(&transition, None)
        .unwrap()
        .is_some());
    }
