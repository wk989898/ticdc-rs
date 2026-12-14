    use super::*;

    #[test]
    fn gc_ttl_uses_upper_bound_and_strict_pd_age_boundary() {
        let checkpoint = (10_000 << 18) + 1;
        assert!(check(checkpoint, 15_000, true, checkpoint - 1, 5).is_ok());
        let error = check(checkpoint, 15_001, true, checkpoint - 1, 5).unwrap_err();
        assert_eq!(error.downcast_ref::<Exceeded>().unwrap().0, checkpoint);
        assert_eq!(
            crate::server::running_error_code(&error),
            "CDC:ErrGCTTLExceeded"
        );
        assert!(crate::retry::terminal(&error));
        assert!(check(checkpoint, 9_000, true, checkpoint - 1, 5).is_ok());
        // Subtract the logical component before extracting physical time.
        assert!(check(10_000 << 18, 15_000, true, 0, 5).is_err());
        assert!(check(checkpoint, 10_000, true, 0, -1).is_err());
        assert!(check(0, 15_000, true, 0, 5).is_err());
    }

    #[test]
    fn another_service_can_keep_an_old_checkpoint_alive() {
        let checkpoint = (10_000 << 18) + 1;
        assert!(check(checkpoint, 100_000, false, checkpoint - 1, 5).is_ok());
        assert!(check(checkpoint, 100_000, false, checkpoint - 2, 5).is_ok());
        let error = check(checkpoint, 100_000, false, checkpoint, 5).unwrap_err();
        assert!(error.is::<crate::catalog::SnapshotLostByGc>());
    }
