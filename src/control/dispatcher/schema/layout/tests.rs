    use super::*;
    fn fixture() -> (Saved, Table) {
        let job: Value =
            serde_json::from_str(include_str!("../../../../../tests/fixtures/add-column-job.json"))
                .unwrap();
        let table = Table::from_value(&job["binlog"]["TableInfo"], "test", "t").unwrap();
        let span = super::super::whole(&table, table.id).unwrap();
        let mut middle = span.start.clone();
        middle.push(0);
        let first = Replica {
            id: "first".into(),
            capture: "a".into(),
            span: crate::source::Span {
                end: middle.clone(),
                ..span.clone()
            },
        };
        let second = Replica {
            id: "second".into(),
            capture: "b".into(),
            span: crate::source::Span {
                start: middle,
                ..span
            },
        };
        let saved = Saved {
            feed: "7:managed:c:f".into(),
            source: 7,
            table: table.id,
            discovered: 100,
            hint: 0,
            layout: Layout {
                physical: table.physical.clone(),
                spans: vec![first, second],
            },
        };
        (saved, table)
    }
    #[test]
    fn discovery_geometry_is_bound_to_feed_lifecycle_and_physical_history() {
        let (saved, mut table) = fixture();
        assert!(saved.matches("7:managed:c:f", &table, 100).unwrap());
        assert!(!saved.matches("8:managed:c:f", &table, 100).unwrap());
        assert!(!saved.matches("7:managed:c:other", &table, 100).unwrap());
        assert!(!saved.matches("7:managed:c:f", &table, 200).unwrap());
        table.physical[0] += 1;
        assert!(!saved.matches("7:managed:c:f", &table, 100).unwrap());
    }
    #[test]
    fn malformed_shared_ranges_cannot_be_silently_replanned_or_adopted() {
        let (mut saved, table) = fixture();
        saved.layout.spans[0].span.end = saved.layout.spans[1].span.end.clone();
        assert!(saved.matches("7:managed:c:f", &table, 100).is_err());
        let (mut saved, table) = fixture();
        saved.layout.spans[1].id = saved.layout.spans[0].id.clone();
        assert!(saved.matches("7:managed:c:f", &table, 100).is_err());
    }
