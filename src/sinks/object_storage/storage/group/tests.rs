    use super::*;

    const A: &str = "7:managed:controller:a";
    const B: &str = "7:managed:controller:b";
    const C: &str = "7:managed:controller:c";

    fn scope(schema: &str, start: u64) -> Scope {
        Scope::new(
            &crate::filter::Spec {
                rules: vec![format!("{schema}.*"), "!ignored.*".into()],
                case_sensitive: false,
            },
            start,
        )
        .unwrap()
    }

    fn initial() -> (Owner, State) {
        let owner = Owner {
            version: 1,
            feed: A.into(),
            dataset: "a".into(),
        };
        let state = State::new(&owner, "csv", &scope("Alpha", 10), None);
        (owner, state)
    }

    #[test]
    fn startup_reconciliation_preserves_concurrent_peer_reservations() {
        let (owner, mut state) = initial();
        state.reserve(&owner, B, &scope("Beta", 10), 2, "b").unwrap();
        state.reserve(&owner, C, &scope("Gamma", 10), 2, "c").unwrap();
        state.reconcile_reservations(&owner, A, 2, true, |_, _, _| false).unwrap();
        assert_eq!(state.pending.len(), 2);
        state.reconcile_reservations(&owner, A, 3, true, |feed, nonce, _| {
            feed == B && nonce == "b"
        }).unwrap();
        assert_eq!(state.pending.keys().map(String::as_str).collect::<Vec<_>>(), [B]);
    }

    #[test]
    fn storage_scope_replacement_keeps_watermarks_and_fences_the_previous_token() {
        let (owner, mut state) = initial();
        state.offer(A, "a", 30).unwrap();
        let before = scope("Alpha", 10);
        let after = scope("Gamma", 10);
        let change = state
            .plan_scope_change(&owner, A, Some("a"), &before, &after, "new", 2)
            .unwrap();
        state.apply_scope_change(&owner, A, &change, 2).unwrap();
        assert_eq!(state.offered, 30);
        assert_eq!(
            state.admit(&owner, "csv", A, "new", Some(&after)).unwrap(),
            30
        );
        let snapshot = state.clone();
        assert!(state.offer(A, "a", 90).is_err());
        assert!(state.admit(&owner, "csv", A, "a", Some(&before)).is_err());
        assert!(state == snapshot);
        let mut reopened: State =
            serde_json::from_slice(&serde_json::to_vec(&state).unwrap()).unwrap();
        reopened.apply_scope_change(&owner, A, &change, 2).unwrap();
        assert!(reopened == snapshot);
        // Rotating this same member's identity is not another retired feed.
        assert!(reopened.check_reset(A, "new").is_ok());
        reopened.leave(A, "new").unwrap();
        assert!(reopened
            .admit(&owner, "csv", A, "a", Some(&before))
            .is_err());
    }

    #[test]
    fn storage_scope_replacement_refuses_peers_pending_work_and_wrong_baselines() {
        let (owner, state) = initial();
        let before = scope("Alpha", 10);
        let after = scope("Gamma", 10);
        assert!(state
            .plan_scope_change(&owner, A, Some("wrong"), &before, &after, "new", 2)
            .is_err());
        assert!(state
            .plan_scope_change(&owner, A, Some("a"), &after, &after, "new", 2)
            .is_err());
        let change = state
            .plan_scope_change(&owner, A, Some("a"), &before, &after, "new", 2)
            .unwrap();
        for admitted in [true, false] {
            let mut occupied = state.clone();
            if admitted {
                occupied
                    .admit(&owner, "csv", B, "b", Some(&scope("Beta", 11)))
                    .unwrap();
            } else {
                occupied
                    .reserve(&owner, B, &scope("Beta", 11), 2, "reserved")
                    .unwrap();
            }
            let snapshot = occupied.clone();
            assert!(occupied
                .plan_scope_change(&owner, A, Some("a"), &before, &after, "new", 2)
                .is_err());
            assert!(occupied.apply_scope_change(&owner, A, &change, 2).is_err());
            assert!(occupied == snapshot);
        }
    }

    #[test]
    fn storage_pending_scope_replacement_retains_reservation_and_its_watermark_pin() {
        let (owner, mut state) = initial();
        let before = scope("Beta", 20);
        let after = scope("Gamma", 20);
        state.reserve(&owner, B, &before, 2, "nonce").unwrap();
        assert_eq!(state.offer(A, "a", 50).unwrap().0, 20);
        let change = state
            .plan_scope_change(&owner, B, None, &before, &after, "unused", 2)
            .unwrap();
        state.apply_scope_change(&owner, B, &change, 2).unwrap();
        let snapshot = state.clone();
        state.apply_scope_change(&owner, B, &change, 2).unwrap();
        assert!(state == snapshot);
        assert!(state.admit(&owner, "csv", B, "b", Some(&before)).is_err());
        assert_eq!(state.offered, 20);
        assert_eq!(state.pending[B].nonce, "nonce");
        state.admit(&owner, "csv", B, "b", Some(&after)).unwrap();
        assert_eq!(state.offer(B, "b", 25).unwrap().0, 25);
    }

    #[test]
    fn storage_scope_replacement_rejects_old_coordinators_and_start_ts_changes() {
        let (owner, mut state) = initial();
        let before = scope("Alpha", 10);
        let after = scope("Gamma", 10);
        assert!(state
            .plan_scope_change(&owner, A, Some("a"), &before, &scope("Gamma", 11), "new", 2)
            .is_err());
        let change = state
            .plan_scope_change(&owner, A, Some("a"), &before, &after, "new", 2)
            .unwrap();
        state.apply_scope_change(&owner, A, &change, 3).unwrap();
        let snapshot = state.clone();
        assert!(state.apply_scope_change(&owner, A, &change, 2).is_err());
        assert!(state == snapshot);
    }

    #[test]
    fn minimum_watermark_survives_reopening_with_a_paused_member() {
        let (owner, mut state) = initial();
        state
            .admit(&owner, "csv", B, "b", Some(&scope("Beta", 11)))
            .unwrap();
        assert_eq!(state.offer(A, "a", 20).unwrap(), (11, None));
        let mut reopened: State =
            serde_json::from_slice(&serde_json::to_vec(&state).unwrap()).unwrap();
        assert_eq!(reopened.admit(&owner, "csv", A, "a", None).unwrap(), 20);
        assert_eq!(reopened.admit(&owner, "csv", B, "b", None).unwrap(), 11);
        assert_eq!(reopened.offer(A, "a", 22).unwrap(), (11, None));
        assert_eq!(reopened.offer(B, "b", 19).unwrap(), (19, None));
        assert_eq!(reopened.offer(B, "b", 18).unwrap(), (19, None));
        assert_eq!(reopened.offer(B, "b", 23).unwrap(), (22, None));
    }

    #[test]
    fn a_reserved_start_holds_publication_until_the_committed_member_opens() {
        let (owner, mut state) = initial();
        let beta = scope("Beta", 12);
        state.reserve(&owner, B, &beta, 7, "create-b").unwrap();
        assert_eq!(state.offer(A, "a", 40).unwrap(), (12, None));
        state
            .reserve(&owner, C, &scope("beta", 14), 7, "create-c")
            .unwrap();
        assert_eq!(state.offer(A, "a", 41).unwrap(), (12, None));
        state.cancel(C, "create-c", 7);
        assert!(state.begin_reset(A, "a", 10, "reset").is_err());

        let mut recovered: State =
            serde_json::from_slice(&serde_json::to_vec(&state).unwrap()).unwrap();
        recovered
            .reconcile(&owner, A, 8, |feed, nonce, candidate| {
                feed == B && nonce == "create-b" && candidate == &beta
            })
            .unwrap();
        assert_eq!(recovered.offer(A, "a", 41).unwrap(), (12, None));
        assert_eq!(
            recovered.admit(&owner, "csv", B, "b", Some(&beta)).unwrap(),
            12
        );
        assert!(recovered.pending.is_empty());
        assert_eq!(recovered.offer(B, "b", 25).unwrap(), (25, None));
    }

    #[test]
    fn obsolete_admissions_cannot_hold_publication_after_coordinator_recovery() {
        let (owner, mut state) = initial();
        let beta = scope("Beta", 12);
        state.reserve(&owner, B, &beta, 7, "first").unwrap();
        state.reserve(&owner, B, &beta, 7, "retry").unwrap();
        state.cancel(B, "first", 7);
        assert_eq!(state.offer(A, "a", 20).unwrap(), (12, None));
        state.reconcile(&owner, A, 8, |_, _, _| false).unwrap();
        assert_eq!(state.offer(A, "a", 21).unwrap(), (21, None));
        assert!(state
            .reserve(&owner, B, &scope("Beta", 22), 7, "stale")
            .is_err());
        let before_historical = state.clone();
        assert!(state
            .reserve(&owner, B, &beta, 8, "historical")
            .unwrap_err()
            .is::<StartBeforeWatermark>());
        assert!(
            state == before_historical,
            "failed historical reservation changed membership"
        );
        // Persisting a feed with an old requested start grants no write access.
        // Startup still rejects admission without creating a member or holding
        // the existing stream's publication frontier.
        assert!(state
            .admit(&owner, "csv", B, "historical", Some(&beta))
            .unwrap_err()
            .is::<StartBeforeWatermark>());
        assert!(
            state == before_historical,
            "failed historical admission changed membership"
        );
        assert_eq!(state.offer(A, "a", 22).unwrap(), (22, None));
        state
            .reserve(&owner, B, &scope("Beta", 22), 8, "fresh")
            .unwrap();
        state.cancel(B, "fresh", 7);
        assert_eq!(state.offer(A, "a", 25).unwrap(), (22, None));
        state.cancel(B, "fresh", 8);
        assert_eq!(state.offer(A, "a", 25).unwrap(), (25, None));
    }

    #[test]
    fn admission_checks_the_offered_watermark_format_and_controller() {
        let (owner, mut state) = initial();
        assert_eq!(state.offer(A, "a", 20).unwrap(), (20, None));
        assert!(state
            .admit(&owner, "csv", B, "b", Some(&scope("Beta", 19)))
            .is_err());
        state
            .admit(&owner, "csv", C, "c", Some(&scope("ALPHA", 20)))
            .unwrap();
        assert!(state
            .admit(&owner, "canal-json", B, "b", Some(&scope("Beta", 20)))
            .is_err());
        assert!(state
            .admit(
                &owner,
                "csv",
                "8:managed:controller:b",
                "b",
                Some(&scope("Beta", 20))
            )
            .is_err());
        assert!(state
            .admit(
                &owner,
                "csv",
                "7:managed:other:b",
                "b",
                Some(&scope("Beta", 20))
            )
            .is_err());
        state
            .admit(&owner, "csv", B, "b", Some(&scope("Beta", 20)))
            .unwrap();
        assert!(state
            .admit(&owner, "csv", B, "b", Some(&scope("Gamma", 20)))
            .is_err());
    }

    #[test]
    fn retirement_unblocks_other_members_and_fences_stale_writers() {
        let (owner, mut state) = initial();
        state
            .admit(&owner, "csv", B, "b", Some(&scope("Beta", 15)))
            .unwrap();
        assert_eq!(state.offer(A, "a", 20).unwrap(), (15, None));
        state.leave(B, "b").unwrap();
        state.leave(B, "b").unwrap();
        assert!(state.offer(B, "b", 25).is_err());
        assert_eq!(state.offer(A, "a", 20).unwrap(), (20, None));
        assert!(state
            .admit(&owner, "csv", B, "b", Some(&scope("Gamma", 20)))
            .is_err());
        state
            .admit(&owner, "csv", B, "new-b", Some(&scope("Beta", 20)))
            .unwrap();
        assert!(state.offer(B, "b", 25).is_err());
        state
            .admit(&owner, "csv", C, "c", Some(&scope("Gamma", 20)))
            .unwrap();
        state.leave(A, "a").unwrap();
        state.leave(B, "new-b").unwrap();
        state.leave(C, "c").unwrap();
        assert!(state
            .admit(&owner, "csv", B, "b", Some(&scope("Beta", 20)))
            .is_err());
        assert!(state
            .admit(&owner, "csv", B, "fresh-b", Some(&scope("Beta", 19)))
            .is_err());
        state
            .admit(&owner, "csv", B, "fresh-b", Some(&scope("Beta", 20)))
            .unwrap();
        assert_eq!(state.offer(B, "fresh-b", 30).unwrap(), (30, None));
    }

    #[test]
    fn wildcard_member_scope_survives_reopening_and_rejects_a_changed_filter() {
        let (owner, mut state) = initial();
        let old = serde_json::to_value(&state).unwrap();
        assert!(old["members"][A].get("filter").is_none());
        state = serde_json::from_value(old).unwrap();
        let wildcard = scope("*", 12);
        assert!(wildcard.schemas.is_empty() && wildcard.filter.is_some());
        state.admit(&owner, "csv", B, "b", Some(&wildcard)).unwrap();
        assert_eq!(state.offer(A, "a", 30).unwrap(), (12, None));
        let mut reopened: State =
            serde_json::from_slice(&serde_json::to_vec(&state).unwrap()).unwrap();
        assert_eq!(reopened.admit(&owner, "csv", B, "b", None).unwrap(), 12);
        assert_eq!(
            reopened
                .admit(&owner, "csv", B, "b", Some(&wildcard))
                .unwrap(),
            12
        );
        let mut changed = wildcard;
        changed.filter.as_mut().unwrap().case_sensitive = true;
        assert!(reopened
            .admit(&owner, "csv", B, "b", Some(&changed))
            .is_err());
        assert_eq!(reopened.offer(B, "b", 25).unwrap(), (25, None));
        reopened.leave(B, "b").unwrap();
        assert_eq!(reopened.offer(A, "a", 30).unwrap(), (30, None));
        assert!(reopened.offer(B, "b", 40).is_err());
    }

    #[test]
    fn explicit_reset_is_recoverable_for_a_single_member() {
        let (owner, mut state) = initial();
        assert_eq!(state.offer(A, "a", 20).unwrap(), (20, None));
        state.begin_reset(A, "a", 15, "reset").unwrap();
        assert!(state.offer(A, "a", 21).is_err());
        assert!(state
            .admit(&owner, "csv", B, "b", Some(&scope("Beta", 20)))
            .is_err());
        let mut reopened: State =
            serde_json::from_slice(&serde_json::to_vec(&state).unwrap()).unwrap();
        reopened.admit(&owner, "csv", A, "a", None).unwrap();
        assert!(reopened.begin_reset(A, "a", 16, "reset").is_err());
        reopened.begin_reset(A, "a", 15, "reset").unwrap();
        reopened.finish_reset("reset").unwrap();
        assert_eq!(
            reopened.offer(A, "a", 16).unwrap(),
            (16, Some("reset".into()))
        );
        reopened
            .admit(&owner, "csv", B, "b", Some(&scope("Beta", 16)))
            .unwrap();
        assert!(reopened.begin_reset(A, "a", 15, "new").is_err());
    }
