    use super::*;
    fn ids(n: usize) -> Vec<String> {
        (0..n).map(|i| format!("feed-{i}")).collect()
    }
    fn moving(id: &str, from: &str, to: &str) -> (String, String, String) {
        (id.into(), from.into(), to.into())
    }

    #[test]
    fn basic_reserves_the_whole_native_batch_before_half_capacity_backoff() {
        let mut operations = Operations::new(10).unwrap();
        let tickets = operations.basic(&ids(10)).unwrap();
        assert_eq!(operations.len(), 10);
        assert_eq!(operations.basic_budget(), 0);
        assert_eq!(
            operations.basic_delay(true),
            std::time::Duration::from_millis(500)
        );
        for ticket in &tickets[..4] {
            assert!(operations.complete(ticket));
        }
        assert_eq!(operations.basic_budget(), 0);
        assert_eq!(
            operations.basic_delay(true),
            std::time::Duration::from_millis(100)
        );
        assert_eq!(
            operations.basic_delay(false),
            std::time::Duration::from_millis(500)
        );
        assert!(operations.complete(&tickets[4]));
        assert_eq!(operations.basic_budget(), 5);
        assert_eq!(Operations::new(1).unwrap().basic_budget(), 1);
        assert!(Operations::new(0).is_err());
    }

    #[test]
    fn drain_uses_origin_slots_without_unrelated_add_move_or_stop_starvation() {
        let mut operations = Operations::new(2).unwrap();
        operations
            .balance(&[moving("other-move", "other", "destination")], false)
            .unwrap();
        operations.stop("other-stop").unwrap();
        let origins = BTreeSet::from(["draining".into()]);
        assert_eq!(operations.basic_budget(), 0);
        assert_eq!(operations.drain_budget(&origins), 2);
        let tickets = operations
            .drain(
                &[
                    moving("a", "draining", "destination"),
                    moving("b", "draining", "destination"),
                ],
                &origins,
            )
            .unwrap();
        assert_eq!(operations.drain_budget(&origins), 0);
        assert_eq!(operations.len(), 4);
        assert!(operations.complete(&tickets[0]));
        assert_eq!(operations.drain_budget(&origins), 1);
        assert!(operations
            .drain(&[moving("bad", "other", "destination")], &origins)
            .is_err());
        assert!(operations
            .drain(&[moving("bad", "draining", "draining")], &origins)
            .is_err());
    }

    #[test]
    fn balance_waits_for_absent_feeds_and_every_inflight_operator() {
        let mut operations = Operations::new(3).unwrap();
        assert_eq!(operations.balance_budget(true), 0);
        assert!(operations
            .balance(&[moving("a", "one", "two")], true)
            .is_err());
        let tickets = operations.basic(&ids(1)).unwrap();
        assert_eq!(operations.balance_budget(false), 0);
        assert!(operations.complete(&tickets[0]));
        assert_eq!(operations.balance_budget(false), 3);
    }

    #[test]
    fn stale_completion_cannot_release_the_stop_or_replacement_generation() {
        let mut operations = Operations::new(1).unwrap();
        let old = operations.basic(&ids(1)).unwrap().remove(0);
        let stopped = operations.stop(&old.feed).unwrap();
        assert!(!operations.complete(&old));
        assert_eq!(operations.kind(&old.feed), Some(&Kind::Stop));
        assert!(operations.complete(&stopped));
        let restarted = operations.basic(&ids(1)).unwrap().remove(0);
        assert!(!operations.complete(&stopped));
        assert_eq!(operations.ticket(&old.feed), Some(restarted.clone()));
        assert!(operations.complete(&restarted));
    }

    #[test]
    fn bounded_execution_rotates_past_waiting_starts_to_later_stops() {
        let mut operations = Operations::new(2).unwrap();
        operations.basic(&["a".into(), "b".into()]).unwrap();
        operations.stop("z").unwrap();
        let first = operations.execution_batch(None);
        assert_eq!(
            first
                .iter()
                .map(|(ticket, _)| ticket.feed.as_str())
                .collect::<Vec<_>>(),
            ["a", "b"]
        );
        let second = operations.execution_batch(Some("b"));
        assert_eq!(
            second
                .iter()
                .map(|(ticket, _)| ticket.feed.as_str())
                .collect::<Vec<_>>(),
            ["z", "a"]
        );
        assert_eq!(second[0].1, Kind::Stop);
        assert_eq!(operations.starts().len(), 2);
    }

    #[test]
    fn rejected_batches_leave_all_reservations_unchanged() {
        let mut operations = Operations::new(3).unwrap();
        assert!(operations.basic(&["a".into(), "a".into()]).is_err());
        assert!(operations.is_empty());
        operations.generation = u64::MAX - 1;
        assert!(operations.basic(&ids(2)).is_err());
        assert!(operations.is_empty());
        let ticket = operations.basic(&ids(1)).unwrap().remove(0);
        assert!(operations.stop(&ticket.feed).is_err());
        assert_eq!(operations.ticket(&ticket.feed), Some(ticket));
    }
