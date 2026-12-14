    use super::*;
    #[test]
    fn deferred_insert_never_keeps_an_old_image_and_partial_plans_preserve_metadata() {
        let row = Row {
            start_ts: 10,
            commit_ts: 20,
            r#type: 3,
            op_type: 1,
            key: vec![1],
            value: vec![2],
            old_value: vec![3],
            generation: 7,
        };
        for bits in [0, 1, 2, 4, 6] {
            let plan = Plan::from_bits(bits).unwrap();
            let parts = [plan.emitted(&row, false), plan.emitted(&row, true)];
            assert_eq!(parts.iter().flatten().count() as u64, plan.count());
            assert_eq!(plan.has_deferred(), parts[1].is_some());
            for part in parts.iter().flatten() {
                assert_eq!(
                    (part.start_ts, part.commit_ts, part.r#type, part.generation),
                    (10, 20, 3, 7)
                );
                assert_eq!(part.key, row.key);
                if !plan.original() {
                    assert!(part.value.is_empty() != part.old_value.is_empty());
                }
            }
        }
        for bits in [3, 5, 7, 255] {
            assert!(Plan::from_bits(bits).is_err());
        }
    }
