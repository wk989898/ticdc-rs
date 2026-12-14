    use super::*;

    fn table() -> Table {
        let job: serde_json::Value =
            serde_json::from_str(include_str!("../../../../tests/fixtures/add-column-job.json")).unwrap();
        Table::from_value(&job["binlog"]["TableInfo"], "test", "t").unwrap()
    }

    #[test]
    fn logical_bounds_are_half_open_and_must_belong_to_one_physical_table() {
        let table = table();
        let (start, end) = table.spans().remove(0);
        let mut key = table.prefix.clone();
        key.extend_from_slice(&5_i64.to_be_bytes());
        let middle = crate::codec::comparable(&key);
        let left = Span {
            table_id: table.physical[0],
            start: start.clone(),
            end: middle.clone(),
        };
        let right = Span {
            table_id: table.physical[0],
            start: middle.clone(),
            end: end.clone(),
        };
        left.validate(&[&table]).unwrap();
        right.validate(&[&table]).unwrap();
        assert!(!left.contains(&key));
        assert!(right.contains(&key));
        for bad in [
            Span {
                table_id: 0,
                ..left.clone()
            },
            Span {
                table_id: table.physical[0] + 1,
                ..left.clone()
            },
            Span {
                start: middle.clone(),
                end: middle,
                ..left.clone()
            },
            Span {
                start: Vec::new(),
                ..left.clone()
            },
            Span {
                end: [end, vec![0]].concat(),
                ..left
            },
        ] {
            assert!(bad.validate(&[&table]).is_err(), "{bad:?}");
        }
    }

    #[test]
    fn partition_ranges_cannot_cross_physical_table_boundaries() {
        let mut table = table();
        table.physical = vec![13, 15];
        let spans = table.spans();
        let first = Span {
            table_id: 13,
            start: spans[0].0.clone(),
            end: spans[0].1.clone(),
        };
        first.validate(&[&table]).unwrap();
        assert!(Span {
            end: spans[1].1.clone(),
            ..first.clone()
        }
        .validate(&[&table])
        .is_err());
        assert!(Span {
            table_id: 15,
            ..first
        }
        .validate(&[&table])
        .is_err());
    }
