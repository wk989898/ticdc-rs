    use super::*;
    #[test]
    fn actual_prior_parent_adoption_survives_a_new_fence_but_preparing_children_do_not() {
        let transition = super::super::tests::transition();
        let child = &transition.after.as_ref().unwrap().spans[0];
        let route = crate::span_sink::Route {
            table: transition.table,
            replica: child.id.clone(),
            span: child.span.clone(),
            capture: child.capture.clone(),
            layout_revision: 40,
            catalog_revision: 45,
            hint_revision: None,
        };
        let work: Work = serde_json::from_value(json!({"feed":"feed","parent":50,
            "coordinator":"old","coordinator_epoch":20,"target":{"capture":child.capture,"address":"node"},
            "source":7,"downstream":"mysql://root@local","upstream":"mysql://root@local",
            "operation":Operation::Span { route, memory:0, block:None },
            "sorter":crate::sorter::Spec::default(),"integrity":crate::integrity::Spec::default(),"checkpoint_override":false})).unwrap();
        let mut actor = json!({"feed":"feed","capture":child.capture,"span":child.span,
            "control_parent":100,"revision":60,"layout_revision":40,"state":"fenced"});
        let wanted = ("feed", transition.table, child);
        let epoch = (100, "new", 80);
        assert!(adopted(&actor, &work, 60, wanted, epoch, true));
        assert!(!adopted(&actor, &work, 60, wanted, epoch, false));
        assert!(!adopted(&actor, &work, 61, wanted, epoch, true));
        actor["merge"] = json!({"operation":transition.id});
        assert!(!adopted(&actor, &work, 60, wanted, epoch, true));
        actor.as_object_mut().unwrap().remove("merge");
        actor["state"] = json!("closing");
        assert!(!adopted(&actor, &work, 60, wanted, epoch, true));
    }
    #[test]
    fn membership_loss_aborts_only_unfinished_merge_participants() {
        let mut transition = super::super::tests::transition();
        assert!(!lost(
            &transition,
            &[("a".into(), "a".into()), ("b".into(), "b".into())]
        )
        .unwrap());
        assert!(lost(&transition, &[("a".into(), "a".into())]).unwrap());
        transition.abort = Some(Abort {
            reason: "removed".into(),
            restore: transition.before.clone(),
        });
        assert!(!lost(&transition, &[]).unwrap());
    }
    #[test]
    fn abort_drains_both_parent_births_and_the_preparing_child_before_restoring_ranges() {
        let mut transition = super::super::tests::transition();
        let original = transition.before.clone();
        let parents = transition.retiring("feed");
        assert_eq!(parents.len(), 2);
        // The same cancellation handles the post-commit window too.
        transition.before = transition.after.clone();
        transition.abort = Some(Abort {
            reason: "removed".into(),
            restore: original.clone(),
        });
        let retired = transition.retiring("feed");
        assert_eq!(retired.len(), 3);
        assert!(parents.is_subset(&retired));
        let restored: Transition =
            serde_json::from_slice(&serde_json::to_vec(&transition).unwrap()).unwrap();
        assert_eq!(restored.abort.unwrap().restore, original);
    }
