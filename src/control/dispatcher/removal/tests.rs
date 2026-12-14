    use super::*;
    #[test]
    fn late_remove_cannot_fence_a_replacement_delivery_epoch() {
        let command = Command {
            feed: "7:managed:controller:feed".into(),
            source: 7,
            capture: "capture".into(),
            parent: 500,
            target_revision: 20,
            coordinator: "coordinator".into(),
            coordinator_epoch: 10,
            route: crate::span_sink::Route {
                table: 10,
                replica: "range".into(),
                span: crate::source::Span {
                    table_id: 10,
                    start: vec![1],
                    end: vec![2],
                },
                capture: "capture".into(),
                layout_revision: 30,
                catalog_revision: 40,
                hint_revision: None,
            },
            checkpoint: 100,
            start: crate::ddl_ts::Start {
                ts: 100,
                skip_dml: false,
                skip_syncpoint: false,
            },
        };
        let ticket = command.ticket(900);
        ticket.validate(7, &command.feed, "capture").unwrap();
        let mut registry = SpanRegistry::default();
        record_retirement(
            &mut registry,
            &ticket,
            retirement_revision(&ticket, Some((20, 700))),
        );
        assert_eq!(registry.retired[&ticket.role], 700);
        // Birth 800 is a later dispatcher, even though the delayed remove's
        // command revision is 900. Replaying it cannot retire that birth.
        record_retirement(
            &mut registry,
            &ticket,
            retirement_revision(&ticket, Some((800, 850))),
        );
        assert!(registry.retired[&ticket.role] < 800);
        record_retirement(&mut registry, &ticket, retirement_revision(&ticket, None));
        assert_eq!(registry.retired[&ticket.role], 700);
    }
