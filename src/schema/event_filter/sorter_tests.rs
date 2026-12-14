    use super::*;
    #[tokio::test]
    async fn native_raw_type_gate_and_partial_split_masks_share_one_cached_plan() {
        let cases: Vec<Value> = serde_json::from_str(include_str!(
            "../../../tests/fixtures/delivery-filter-native.json"
        ))
        .unwrap();
        assert_eq!(cases.len(), 640);
        let root = std::env::temp_dir().join(format!("ticdc-row-plan-{}", uuid::Uuid::new_v4()));
        let mut store = sorter::Store::open(&root, "plans", Default::default(), Default::default())
            .await
            .unwrap();
        let bytes = |s: &str| {
            (0..s.len())
                .step_by(2)
                .map(|i| u8::from_str_radix(&s[i..i + 2], 16).unwrap())
                .collect::<Vec<_>>()
        };
        let mut checked = 0;
        for (index, case) in cases.iter().enumerate() {
            let spec: Spec = serde_json::from_value(case["spec"].clone()).unwrap();
            let table = Table::from_value(&case["table_info"], "test", "items").unwrap();
            let mut engine = spec.compile().unwrap();
            let early = case["txn_ignored"] == true || engine.type_ignored(&table, "update");
            if case["expression_case"] != 0 && !early {
                continue;
            }
            assert!(case.get("error").is_none(), "{case}");
            let mut row = Row {
                op_type: 1,
                start_ts: 10,
                commit_ts: index as u64 + 100,
                key: bytes(case["key"].as_str().unwrap()),
                old_value: bytes(case["old"].as_str().unwrap()),
                value: bytes(case["new"].as_str().unwrap()),
                ..Default::default()
            };
            if early {
                row.value = vec![255];
            } // A raw type gate must precede decoding.
            store.committed(&row).await.unwrap();
            let raw = case["raw_changes"].as_bool().unwrap();
            let plan = engine
                .plan(
                    &table,
                    &row,
                    &mut store,
                    &Default::default(),
                    "mysql://root@127.0.0.1:1",
                    raw,
                )
                .await
                .unwrap();
            assert_eq!(
                u64::from(plan.bits()),
                case["plan"].as_u64().unwrap(),
                "{case}"
            );
            assert_eq!(
                engine
                    .plan(
                        &table,
                        &row,
                        &mut store,
                        &Default::default(),
                        "mysql://root@127.0.0.1:1",
                        raw
                    )
                    .await
                    .unwrap(),
                plan
            );
            checked += 1;
        }
        assert_eq!(checked, 460);
        drop(store);
        std::fs::remove_dir_all(root).unwrap();
    }
    #[tokio::test]
    async fn decisions_share_both_sql_phases_and_are_removed_with_rows() {
        let root =
            std::env::temp_dir().join(format!("ticdc-event-filter-{}", uuid::Uuid::new_v4()));
        let mut store =
            sorter::Store::open(&root, "filter", Default::default(), Default::default())
                .await
                .unwrap();
        let row = Row {
            commit_ts: 10,
            start_ts: 2,
            key: vec![1],
            value: vec![2],
            ..Default::default()
        };
        store.committed(&row).await.unwrap();
        assert_eq!(store.delivery_plan(&row).await.unwrap(), None);
        store.set_delivery_plan(&row, 6).await.unwrap();
        assert_eq!(store.delivery_plan(&row).await.unwrap(), Some(6));
        store.committed(&row).await.unwrap();
        assert_eq!(store.delivery_plan(&row).await.unwrap(), Some(6));
        store.set_delivery_plan(&row, 0).await.unwrap();
        assert_eq!(store.delivery_plan(&row).await.unwrap(), Some(0));
        let mut changed = row.clone();
        changed.old_value = vec![3];
        store.committed(&changed).await.unwrap();
        assert_eq!(store.delivery_plan(&changed).await.unwrap(), None);
        drop(store);
        std::fs::remove_dir_all(root).unwrap();
    }
