    use super::*;
    #[test]
    fn source_drop_retires_routed_schema_and_periodic_bootstrap_together() {
        let fixture = crate::mq::routing_tests::fixture();
        let table = crate::mq::routing_tests::table(&fixture);
        let now = Instant::now();
        let cfg = Config::default();
        for removal in 0..3 {
            let mut state = State::at(now);
            state.remember(&table);
            assert!(state
                .receive(&table, "route.SourceDB.items", 3, 1, now)
                .is_some());
            state.sent(table.id, now, 0);
            // Egress names must not become cache keys.
            state.forget_name(table.target_db(), table.target_name());
            assert!(state.named(&table.db, &table.name).is_some());
            assert_eq!(state.poll(&cfg, now + Duration::from_secs(121)).len(), 1);
            match removal {
                0 => state.forget(table.id),
                1 => state.forget_name(&table.db, &table.name),
                _ => state.forget_database(&table.db),
            }
            assert!(state.by_id(table.id).is_none());
            assert!(state.poll(&cfg, now + Duration::from_secs(126)).is_empty());
        }
    }
    #[test]
    fn native_bootstrap_scan_counter_clock_retry_and_inactive_reentry() {
        let fixture: Value =
            serde_json::from_str(include_str!("../../../../tests/fixtures/simple-native.json")).unwrap();
        let table =
            Table::from_value(&fixture["cases"][0]["table_info"], "simple", "items").unwrap();
        let now = Instant::now();
        let mut state = State::at(now);
        let cfg = Config {
            bootstrap_interval_secs: 60,
            bootstrap_message_count: 100,
            ..Default::default()
        };
        assert!(state.receive(&table, "t", 3, 1, now).is_some());
        assert!(
            state.receive(&table, "t", 3, 1, now).is_some(),
            "unacknowledged bootstrap must be retried before rows"
        );
        state.sent(table.id, now, 0);
        assert!(state
            .receive(&table, "t", 3, 99, now + Duration::from_secs(1))
            .is_none());
        assert!(state.poll(&cfg, now + Duration::from_secs(4)).is_empty());
        assert!(state.poll(&cfg, now + Duration::from_secs(5)).is_empty());
        state.receive(&table, "t", 3, 1, now + Duration::from_secs(6));
        assert!(state.poll(&cfg, now + Duration::from_secs(9)).is_empty());
        assert_eq!(state.poll(&cfg, now + Duration::from_secs(10)).len(), 1);
        state.sent(table.id, now + Duration::from_secs(10), 0);
        assert!(state.poll(&cfg, now + Duration::from_secs(15)).is_empty());
        assert_eq!(state.poll(&cfg, now + Duration::from_secs(70)).len(), 1);
        state.sent(table.id, now + Duration::from_secs(70), 0);
        assert!(state.poll(&cfg, now + Duration::from_secs(1900)).is_empty());
        assert!(state
            .receive(&table, "t", 3, 1, now + Duration::from_secs(1901))
            .is_some());
    }
