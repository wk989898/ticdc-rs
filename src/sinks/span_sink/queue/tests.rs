    use super::*;
    fn route(name: &str, capture: &str) -> Route {
        Route {
            table: 1,
            replica: name.into(),
            capture: capture.into(),
            span: crate::source::Span {
                table_id: 1,
                start: vec![0],
                end: vec![1],
            },
            layout_revision: 1,
            catalog_revision: 1,
            hint_revision: None,
        }
    }
    #[test]
    fn progress_batches_charge_one_rpc_and_preserve_the_data_worker_limit() {
        let workers = crate::dispatcher::MAX_PROGRESS_BATCH;
        let mut queue = Queue::new(
            (0..workers * 4 + 1)
                .map(|n| route(&format!("range-{n}"), "a"))
                .collect(),
            10,
        );
        let ends = vec![20; queue.lanes.len()];
        for _ in 0..3 {
            let ready = queue.ready(&ends, workers);
            assert_eq!(ready.len(), workers);
            let members = ready
                .iter()
                .map(|(index, _, end, _)| (*index, *end))
                .collect::<Vec<_>>();
            assert!(queue.progress(&members, workers).unwrap());
        }
        let data = queue.ready(&ends, workers);
        assert_eq!(data.len(), workers);
        assert!(queue.ready(&ends, workers).is_empty());
        assert_eq!(
            queue
                .lanes
                .iter()
                .filter(|lane| lane.in_flight.is_some())
                .count(),
            workers * 4
        );
        assert_eq!(
            queue
                .lanes
                .iter()
                .filter(|lane| lane.in_flight.is_some_and(|f| f.progress.is_none()))
                .count(),
            workers
        );
        assert_eq!(queue.through(20), 10);
        for index in 0..workers {
            queue.finish(index, 20, 0).unwrap();
            assert_eq!(queue.lanes[index].persisted, 10);
        }
        // Completing progress does not create an extra data writer slot.
        assert!(queue.ready(&ends, workers).is_empty());
        queue.finish(data[0].0, 20, 8).unwrap();
        assert_eq!(queue.ready(&ends, workers).len(), 1);
        assert_eq!(queue.through(20), 10);
    }

    #[test]
    fn progress_rpc_budget_defers_whole_batches_until_the_last_member_finishes() {
        let mut queue = Queue::new(
            (0..6).map(|n| route(&format!("range-{n}"), "a")).collect(),
            10,
        );
        let ends = [20; 6];
        for _ in 0..2 {
            let ready = queue.ready(&ends, 2);
            assert_eq!(ready.len(), 2);
            let members = ready
                .iter()
                .map(|(index, _, end, _)| (*index, *end))
                .collect::<Vec<_>>();
            assert!(queue.progress(&members, 2).unwrap());
        }
        let first_batch = queue.lanes[0].in_flight.unwrap().progress.unwrap();
        for partial in [false, true] {
            if partial {
                queue.finish(0, 20, 0).unwrap();
            }
            let ready = queue.ready(&ends, 2);
            assert_eq!(ready.len(), 2);
            let members = ready
                .iter()
                .map(|(index, _, end, _)| (*index, *end))
                .collect::<Vec<_>>();
            assert!(!queue.progress(&members, 2).unwrap());
            assert!(members
                .iter()
                .all(|(index, _)| queue.lanes[*index].in_flight.is_none()));
            assert_eq!(queue.through(20), 10);
        }
        queue.finish(1, 20, 0).unwrap();
        let ready = queue.ready(&ends, 2);
        let members = ready
            .iter()
            .map(|(index, _, end, _)| (*index, *end))
            .collect::<Vec<_>>();
        assert_eq!(members.len(), 2);
        assert!(queue.progress(&members, 2).unwrap());
        assert_ne!(
            queue.lanes[members[0].0].in_flight.unwrap().progress,
            Some(first_batch)
        );
        for index in 2..6 {
            queue.finish(index, 20, 0).unwrap();
        }
        assert_eq!(queue.through(20), 20);
        assert!(queue.lanes.iter().all(|lane| lane.persisted == 10));
        assert!(queue.finish(5, 20, 0).is_err());
    }
    #[test]
    fn empty_resolved_acknowledgements_do_not_skip_the_last_persisted_data_prefix() {
        let mut queue = Queue::new(vec![route("slow", "a"), route("fast", "b")], 10);
        assert_eq!(queue.ready(&[20, 20], 1).len(), 2);
        queue.finish(1, 20, 8).unwrap();
        assert_eq!(queue.through(20), 10);
        assert_eq!(queue.ready(&[20, 30], 1)[0].1, 20);
        queue.finish(1, 30, 0).unwrap();
        assert_eq!(queue.ready(&[20, 40], 1)[0].1, 20);
        queue.finish(1, 40, 0).unwrap();
        assert_eq!(queue.ready(&[20, 50], 1)[0].1, 20);
        queue.finish(1, 50, 16).unwrap();
        assert_eq!(queue.ready(&[20, 60], 1)[0].1, 50);
        assert_eq!(queue.through(60), 10);
        assert_eq!(queue.lanes[1].bytes, 24);
        queue.finish(1, 60, 0).unwrap();
        queue.finish(0, 20, 0).unwrap();
        assert_eq!(queue.through(60), 20);
    }

    #[test]
    fn range_queues_take_their_own_horizons_and_keep_the_root_below_the_ddl_horizon() {
        let mut queue = Queue::new(vec![route("slow", "a"), route("fast", "b")], 10);
        let ready = queue.ready(&[10, 40], 2);
        assert_eq!(
            ready
                .iter()
                .map(|(i, from, end, _)| (*i, *from, *end))
                .collect::<Vec<_>>(),
            vec![(1, 10, 40)]
        );
        queue.finish(1, 40, 1).unwrap();
        assert_eq!(queue.through(40), 10);
        let ready = queue.ready(&[20, 60], 2);
        assert_eq!(
            ready
                .iter()
                .map(|(i, from, end, _)| (*i, *from, *end))
                .collect::<Vec<_>>(),
            vec![(0, 10, 20), (1, 40, 60)]
        );
        queue.finish(0, 20, 1).unwrap();
        queue.finish(1, 60, 1).unwrap();
        assert_eq!(queue.through(60), 20);
        // The shared DDL/syncpoint bound remains authoritative even after
        // a range has persisted a further prefix in the same queue.
        assert_eq!(queue.through(15), 15);
    }

    #[test]
    fn blocked_range_keeps_the_global_gap_while_other_ranges_accept_later_prefixes() {
        let mut queue = Queue::new(
            vec![
                route("blocked", "a"),
                route("healthy", "a"),
                route("remote", "b"),
            ],
            10,
        );
        assert_eq!(queue.ready(&[20; 3], 2).len(), 3);
        queue.finish(1, 20, 1).unwrap();
        queue.finish(2, 20, 1).unwrap();
        assert_eq!(queue.through(20), 10);
        let ready = queue.ready(&[40; 3], 2);
        assert_eq!(
            ready
                .iter()
                .map(|(i, from, _, _)| (*i, *from))
                .collect::<Vec<_>>(),
            vec![(1, 20), (2, 20)]
        );
        assert!(queue.ready(&[50; 3], 2).is_empty());
        assert!(queue.finish(1, 50, 1).is_err());
        queue.finish(1, 40, 1).unwrap();
        queue.finish(2, 40, 1).unwrap();
        assert_eq!(queue.through(40), 10);
        queue.finish(0, 20, 1).unwrap();
        assert_eq!(queue.through(40), 20);
        assert_eq!(queue.ready(&[40; 3], 2).len(), 1);
        queue.finish(0, 40, 1).unwrap();
        assert_eq!(queue.through(40), 40);
    }
