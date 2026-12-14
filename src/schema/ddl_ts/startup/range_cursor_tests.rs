    use super::*;

    #[test]
    fn ddl_participant_filters_committed_tso_even_when_placement_did_not_change() {
        let mut prefix = vec![b't'];
        prefix.extend_from_slice(&(7_u64 ^ (1 << 63)).to_be_bytes());
        prefix.extend_from_slice(b"_r");
        let span = crate::source::Span {
            table_id: 7,
            start: vec![1],
            end: vec![2],
        };
        let recovery = Startup::default();
        let row = |commit_ts| crate::cdcpb::event::Row {
            key: prefix.clone(),
            commit_ts,
            ..Default::default()
        };
        // Raising a plain data floor to T-1 is insufficient: the root intent
        // has also already committed DML at T, which must not replay.
        assert!(recovery.for_range(7, "same", &span, 19).accepts(&row(20)));
        let participant = recovery.for_ddl_participant(7, "same", &span, 20).unwrap();
        let restored: Startup =
            serde_json::from_slice(&serde_json::to_vec(&participant).unwrap()).unwrap();
        assert_eq!(restored.position(7, 0), 19);
        assert!(!restored.accepts(&row(19)));
        assert!(!restored.accepts(&row(20)));
        assert!(restored.accepts(&row(21)));
        assert!(recovery.for_ddl_participant(7, "same", &span, 0).is_err());
        assert!(recovery.for_ddl_participant(7, "same", &span, 1).is_err());
    }

    #[test]
    fn ddl_participant_retains_later_progress_and_equal_boundary_flags() {
        let span = crate::source::Span {
            table_id: 7,
            start: vec![1],
            end: vec![2],
        };
        let mut recovery = Startup::default();
        recovery.positions.insert(
            7,
            Start {
                ts: 30,
                skip_syncpoint: true,
                skip_dml: false,
            },
        );
        recovery.positions.insert(
            8,
            Start {
                ts: 40,
                ..Default::default()
            },
        );
        let later = recovery.for_ddl_participant(7, "same", &span, 20).unwrap();
        assert_eq!(later.positions, recovery.positions);
        recovery.positions.get_mut(&7).unwrap().ts = 19;
        let equal = recovery.for_ddl_participant(7, "same", &span, 20).unwrap();
        assert_eq!(
            equal.positions[&7],
            Start {
                ts: 19,
                skip_dml: true,
                skip_syncpoint: true
            }
        );
        assert_eq!(equal.positions[&8], recovery.positions[&8]);
    }

    #[test]
    fn ordinary_sql_prefix_keeps_the_next_logical_tso_and_native_ddl_flags_remain_distinct() {
        let mut prefix = vec![b't'];
        prefix.extend_from_slice(&(7_u64 ^ (1 << 63)).to_be_bytes());
        prefix.extend_from_slice(b"_r");
        let span = crate::source::Span {
            table_id: 7,
            start: crate::codec::comparable(&prefix),
            end: crate::codec::comparable(&[&prefix[..10], b"s"].concat()),
        };
        let mut recovery = Startup {
            span_boundaries: vec![crate::span_sink::Boundary {
                span: span.clone(),
                ts: 100,
            }],
            ..Default::default()
        };
        let restored = recovery.range_start(7, "ordinary", &span, 10);
        assert_eq!(restored.ts, 100);
        assert!(!restored.skips_dml(101));
        let bounded = recovery.for_range(7, "ordinary", &span, 10);
        let mut key = prefix;
        key.extend_from_slice(&(1_u64 << 63).to_be_bytes());
        let row = |commit_ts| crate::cdcpb::event::Row {
            key: key.clone(),
            commit_ts,
            ..Default::default()
        };
        assert!(!bounded.accepts(&row(100)));
        assert!(bounded.accepts(&row(101)));
        // A pending DDL at 100 still chooses 99 and filters DML at 100,
        // independently of a durable data prefix covering that same range.
        recovery.ranges.insert(
            crate::span_sink::identity(7, "merged", &span),
            Start {
                ts: 99,
                skip_dml: true,
                ..Default::default()
            },
        );
        let merged = recovery.range_start(7, "merged", &span, 10);
        assert_eq!(merged.ts, 99);
        assert!(merged.skips_dml(100));
        assert!(!merged.skips_dml(101));
    }
