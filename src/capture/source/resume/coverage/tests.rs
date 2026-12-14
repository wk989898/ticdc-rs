    use super::*;
    fn span(start: u8, end: u8) -> Span {
        Span {
            table_id: 1,
            start: vec![start],
            end: vec![end],
        }
    }
    fn boundary(start: u8, end: u8, ts: u64) -> Boundary {
        Boundary {
            span: span(start, end),
            ts,
        }
    }
    #[test]
    fn coverage_requires_complete_geometry_and_matching_physical_identity() {
        let mut c = Coverage::default();
        c.record(&span(1, 9), 25, 10);
        assert!(c.covered(&[boundary(1, 5, 25), boundary(4, 9, 30)], 10));
        for b in [
            vec![boundary(1, 4, 25), boundary(5, 9, 25)],
            vec![boundary(1, 5, 25), boundary(5, 9, 24)],
            vec![Boundary {
                span: Span {
                    table_id: 2,
                    ..span(1, 9)
                },
                ts: 30,
            }],
            vec![boundary(9, 10, 30)],
        ] {
            assert!(!c.covered(&b, 10));
        }
        assert!(c.covered(&[], 25));
    }
    #[test]
    fn clipping_preserves_old_missing_prefix_until_the_global_sql_root_covers_it() {
        let mut c = Coverage::default();
        c.record(&span(1, 9), 50, 10);
        c.prefix(10, 40);
        assert!(!c.covered(&[boundary(1, 9, 39)], 10));
        assert!(c.covered(&[boundary(1, 9, 40)], 10));
        c.prefix(20, 45);
        assert!(!c.covered(&[], 20));
        assert!(c.covered(&[boundary(1, 9, 40)], 20));
        c.prefix(40, 45);
        assert_eq!(c.len(), 0);
        assert!(c.covered(&[], 40));
    }
    #[test]
    fn metadata_limits_disable_reuse_instead_of_forgetting_an_uncovered_hole() {
        let mut c = Coverage::default();
        for n in 0..=MAX_SPANS {
            c.record(
                &Span {
                    table_id: 1,
                    start: (n as u64).to_be_bytes().to_vec(),
                    end: (n as u64 + 1).to_be_bytes().to_vec(),
                },
                25,
                10,
            );
        }
        assert!(!c.known());
        assert!(!c.covered(&[], 30));
        let mut c = Coverage::default();
        c.record(
            &Span {
                table_id: 1,
                start: vec![0; MAX_BYTES],
                end: vec![1],
            },
            25,
            10,
        );
        assert!(!c.known());
    }
    #[test]
    fn fresh_native_floor_requires_physical_identity_and_does_not_borrow_skip_flags() {
        let mut c = Coverage::default();
        c.record(&span(1, 9), 25, 10);
        let mut startup = crate::ddl_ts::Startup::default();
        startup.positions.insert(
            2,
            crate::ddl_ts::Start {
                ts: 30,
                ..Default::default()
            },
        );
        assert!(!c.covered_with_startup(&startup, 10));
        startup.positions.insert(
            1,
            crate::ddl_ts::Start {
                ts: 24,
                skip_dml: true,
                ..Default::default()
            },
        );
        assert!(!c.covered_with_startup(&startup, 10));
        startup.positions.get_mut(&1).unwrap().ts = 25;
        assert!(c.covered_with_startup(&startup, 10));
        let proof = c.proof(&startup, 10);
        assert_eq!(proof[0]["sql_floor"], 25);
        assert_eq!(proof[0]["range_sql_floor"], 10);
        assert_eq!(proof[0]["physical_startup_floor"], 25);
        assert!(!Coverage::unknown().covered_with_startup(&startup, 30));
    }
    #[test]
    fn repeated_retirements_merge_only_equal_geometry() {
        let mut c = Coverage::default();
        c.record(&span(1, 5), 25, 10);
        c.record(&span(1, 5), 20, 10);
        c.record(&span(4, 9), 30, 10);
        assert_eq!(c.len(), 2);
        assert!(!c.covered(&[boundary(1, 9, 25)], 10));
        assert!(c.covered(&[boundary(1, 5, 25), boundary(4, 9, 30)], 10));
    }
