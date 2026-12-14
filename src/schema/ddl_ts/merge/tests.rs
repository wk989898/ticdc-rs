    use super::*;
    #[test]
    fn only_identical_pending_states_select_the_barrier_and_equal_recovery_ors_flags() {
        let fixture: serde_json::Value =
            serde_json::from_str(include_str!("../../../../tests/fixtures/merge-start-native.json"))
                .unwrap();
        for case in fixture["cases"].as_array().unwrap() {
            let states = case["states"]
                .as_array()
                .unwrap()
                .iter()
                .map(|s| {
                    (!s.is_null()).then(|| Block {
                        ts: s["BlockTs"].as_u64().unwrap(),
                        syncpoint: s["IsSyncPoint"].as_bool().unwrap(),
                    })
                })
                .collect::<Vec<_>>();
            let c = Candidate::new(case["checkpoint"].as_u64().unwrap(), &states);
            assert_eq!(c.start.ts, case["ts"].as_u64().unwrap(), "{case}");
            assert_eq!(
                c.start.skip_dml,
                case["skip_dml"].as_bool().unwrap(),
                "{case}"
            );
            assert_eq!(
                c.start.skip_syncpoint,
                case["skip_syncpoint"].as_bool().unwrap(),
                "{case}"
            );
            assert_eq!(
                c.pending.is_some(),
                case["all_same"].as_bool().unwrap(),
                "{case}"
            );
        }
        let sync = Some(Block {
            ts: 80,
            syncpoint: true,
        });
        let ddl = Some(Block {
            ts: 80,
            syncpoint: false,
        });
        for states in [
            vec![],
            vec![None],
            vec![sync, None],
            vec![sync, ddl],
            vec![ddl, sync],
        ] {
            let c = Candidate::new(30, &states);
            assert_eq!(c.start.ts, 30);
            assert!(c.pending.is_none());
        }
        let c = Candidate::new(30, &[sync, sync]);
        assert_eq!(c.start.ts, 80);
        assert!(!c.start.skip_syncpoint);
        assert!(
            c.recover(Recovery {
                ts: 80,
                skip_syncpoint: true,
                skip_dml: false
            })
            .skip_syncpoint
        );
        let c = Candidate::new(30, &[ddl, ddl]);
        assert_eq!(c.start.ts, 79);
        assert!(c.start.skip_dml);
        assert!(
            c.recover(Recovery {
                ts: 79,
                skip_syncpoint: true,
                skip_dml: false
            })
            .skip_dml
        );
        assert!(
            !c.recover(Recovery {
                ts: 90,
                ..Default::default()
            })
            .skip_dml
        );
        assert!(
            c.recover(Recovery {
                ts: 10,
                ..Default::default()
            })
            .skip_dml
        );
        let zero = Some(Block {
            ts: 0,
            syncpoint: false,
        });
        assert_eq!(Candidate::new(30, &[zero, zero]).start.ts, 30);
    }
