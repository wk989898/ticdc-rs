    use super::*;
    fn local(epoch: u64) -> Local {
        Local {
            capture: "worker".into(),
            registration_epoch: epoch,
            views: Arc::default(),
        }
    }
    fn snapshot(revision: u64, target: Option<(&str, u64)>) -> Snapshot {
        Snapshot {
            clearing: None,
            completed: None,
            source: 7,
            revision,
            target: target.map(|(capture, registration_epoch)| Target {
                capture: capture.into(),
                registration_epoch,
            }),
        }
    }

    #[test]
    fn drain_closes_admission_before_acknowledging_and_waits_for_inflight_creation() {
        let local = local(11);
        assert!(local.enter(7).is_err());
        local.observe(&snapshot(0, None)).unwrap();
        let permit = local.enter(7).unwrap();
        let draining = local.observe(&snapshot(17, Some(("worker", 11)))).unwrap();
        assert_eq!(
            (draining.liveness, draining.admitted),
            (Liveness::Draining, 1)
        );
        assert!(local.enter(7).is_err());
        assert!(local.stopping(7, 17, 0).is_err());
        drop(permit);
        let pass = local.enter_existing(7).unwrap();
        assert!(local.stopping(7, 17, 0).is_err());
        drop(pass);
        assert!(local.stopping(7, 17, 1).is_err());
        assert_eq!(
            local.stopping(7, 17, 0).unwrap().liveness,
            Liveness::Stopping
        );
        assert!(local.enter_existing(7).is_err());
        assert_eq!(
            local
                .observe(&snapshot(17, Some(("worker", 11))))
                .unwrap()
                .liveness,
            Liveness::Stopping
        );
    }

    #[test]
    fn restart_and_old_clear_or_stop_cannot_acknowledge_a_new_process_or_session() {
        let local = local(12);
        local.observe(&snapshot(17, Some(("worker", 11)))).unwrap();
        assert!(local.stopping(7, 17, 0).is_err());
        local.observe(&snapshot(18, Some(("worker", 12)))).unwrap();
        assert!(local.stopping(7, 17, 0).is_err());
        assert!(local.observe(&snapshot(17, None)).is_err());
        assert!(local.observe(&snapshot(18, None)).is_err());
        local.stopping(7, 18, 0).unwrap();
        local.observe(&snapshot(19, None)).unwrap();
        assert!(local.stopping(7, 18, 0).is_err());
        assert!(local.enter(7).is_ok());
    }

    #[test]
    fn destination_and_other_source_keep_admitting_while_the_target_drains() {
        let local = local(11);
        local.observe(&snapshot(17, Some(("peer", 13)))).unwrap();
        let permit = local.enter(7).unwrap();
        let mut other = snapshot(18, Some(("worker", 11)));
        other.source = 8;
        local.observe(&other).unwrap();
        assert!(local.enter(8).is_err());
        assert!(local.enter(7).is_ok());
        drop(permit);
    }
