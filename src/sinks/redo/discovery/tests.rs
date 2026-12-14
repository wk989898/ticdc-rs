    use super::*;
    fn fixture() -> (Saved, Table, actors::Work) {
        let job: serde_json::Value =
            serde_json::from_str(include_str!("../../../../tests/fixtures/add-column-job.json")).unwrap();
        let table = Table::from_value(&job["binlog"]["TableInfo"], "test", "t").unwrap();
        let (start, end) = table.spans().remove(0);
        let replica = Replica {
            id: "physical-writer".into(),
            capture: "a".into(),
            span: crate::source::Span {
                table_id: table.physical[0],
                start,
                end,
            },
        };
        let owner = "7:managed:c:f/redo/g";
        let work: actors::Work = serde_json::from_value(serde_json::json!({
            "kind":"writer","archive":"archive","owner":owner,"source":7,"parent":"7:managed:c:f",
            "parent_epoch":10,"coordinator":"owner","coordinator_epoch":3,"capture":"a","address":"a:8300",
            "downstream":"","layout_revision":20,"shape":{"table":table.id,"replica":replica.id,"span":replica.span}
        })).unwrap();
        (
            Saved {
                owner: owner.into(),
                discovered: 100,
                layout: Layout {
                    physical: table.physical.clone(),
                    spans: vec![replica],
                },
            },
            table,
            work,
        )
    }
    #[test]
    fn observed_geometry_requires_exact_owner_and_physical_history() {
        let (mut saved, mut table, _) = fixture();
        assert!(saved.matches("7:managed:c:f/redo/g", &table).unwrap());
        assert!(!saved
            .matches("7:managed:c:f/redo/replaced", &table)
            .unwrap());
        saved.discovered = 0;
        assert!(!saved.matches("7:managed:c:f/redo/g", &table).unwrap());
        saved.discovered = 100;
        table.physical[0] += 1;
        assert!(!saved.matches("7:managed:c:f/redo/g", &table).unwrap());
        let (mut saved, table, _) = fixture();
        saved.layout.spans[0].span.end.clear();
        assert!(saved.matches("7:managed:c:f/redo/g", &table).is_err());
    }
    #[test]
    fn canonical_capture_repair_activates_the_birth_without_authorizing_old_placement() {
        let (saved, _, mut work) = fixture();
        assert!(saved.contains(&work) && saved.identity(&work));
        work.capture = "replacement".into();
        assert!(!saved.contains(&work));
        assert!(saved.identity(&work));
        work.shape.replica = "other".into();
        assert!(!saved.identity(&work));
        let (_, _, mut work) = fixture();
        work.owner = "7:managed:c:f/redo/replaced".into();
        assert!(!saved.identity(&work));
    }
