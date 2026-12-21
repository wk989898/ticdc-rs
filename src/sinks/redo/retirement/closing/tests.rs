    use super::*;
    fn fixture() -> Proof {
        let (meta, observation, target) = super::super::protocol::tests::fixture();
        let fact = Fact::observe(&meta, &observation).unwrap().unwrap();
        let table = fact.validate(&meta).unwrap();
        Proof {
            admission: Admission {
                fact_key: fact.key().unwrap(),
                fact_revision: 45,
                target: target.clone(),
                uri: "file:///archive".into(),
            },
            admission_revision: 70,
            receipt: Receipt {
                fact_key: fact.key().unwrap(),
                fact_revision: 45,
                scope: super::super::Scope {
                    attempt: uuid::Uuid::new_v4().to_string(),
                    owner: fact.owner,
                    archive: fact.archive,
                    table: table.id,
                    fingerprint: table.fingerprint,
                    span: target.work.shape.span.unwrap(),
                    after: fact.after,
                    before: fact.drop_ts,
                },
                sha: "0".repeat(64),
            },
            rows: 0,
            decoded_bytes: 0,
            source_resolved: fact.drop_ts,
            drop_job_sha: "0".repeat(64),
        }
    }
    #[test]
    fn completed_queue_can_leave_only_the_exact_source_drop_barrier() {
        let job = serde_json::json!({"type":4,"id":100});
        let mut proof = fixture();
        proof.drop_job_sha = crate::redo::distributed::block::digest(&job).unwrap();
        let closed = Closed {
            target: proof.admission.target.clone(),
            proof,
        };
        let ts = closed.proof.receipt.scope.before;
        assert!(closed.covers_drop(ts, &job).unwrap());
        assert!(!closed.covers_drop(ts + 1, &job).unwrap());
        assert!(!closed
            .covers_drop(ts, &serde_json::json!({"type":4,"id":101}))
            .unwrap());
    }
    #[test]
    fn independent_close_is_bound_to_the_accepted_physical_target_and_control_kind() {
        let proof = fixture();
        let command = proof.command().unwrap();
        proof.matches(&command).unwrap();
        for changed in [
            {
                let mut c = command.clone();
                c.instance += 1;
                c
            },
            {
                let mut c = command.clone();
                c.actor_revision += 1;
                c
            },
            {
                let mut c = command.clone();
                c.action = Action::Merge;
                c
            },
            {
                let mut c = command.clone();
                c.pending_revision = 100;
                c
            },
            {
                let mut c = command.clone();
                c.operation.push_str("-wrong");
                c
            },
            {
                let mut c = command.clone();
                c.work.capture = uuid::Uuid::new_v4().to_string();
                c
            },
        ] {
            assert!(proof.matches(&changed).is_err());
        }
        let mut changed = proof.clone();
        changed.admission_revision = 0;
        assert!(changed.matches(&command).is_err());
        let mut changed = proof.clone();
        changed.receipt.scope.span.start.push(0);
        assert!(changed.matches(&command).is_err());
    }
    #[test]
    fn parent_adoption_preserves_the_operation_and_the_actual_closed_birth() {
        let proof = fixture();
        let mut adopted = proof.clone();
        adopted.admission.target.work.parent_epoch += 10;
        adopted.admission.target.work.layout_revision += 10;
        adopted.admission.target.revision += 10;
        adopted.admission_revision += 10;
        assert_eq!(proof.operation().unwrap(), adopted.operation().unwrap());
        assert_eq!(closed_key(&proof).unwrap(), closed_key(&adopted).unwrap());
        adopted.matches(&adopted.command().unwrap()).unwrap();
        assert!(proof.matches(&adopted.command().unwrap()).is_err());
        let first = Closed {
            target: proof.admission.target.clone(),
            proof,
        };
        let mut next = Closed {
            target: adopted.admission.target.clone(),
            proof: adopted,
        };
        assert!(first.same_birth(&next));
        next.target.instance += 1;
        assert!(!first.same_birth(&next));
    }
    #[test]
    fn published_drop_can_transfer_an_unfinished_close_only_for_the_same_live_queue() {
        let proof = fixture();
        let prior = proof.command().unwrap();
        let mut canonical = prior.clone();
        canonical.retirement = None;
        canonical.operation = "canonical-drop".into();
        canonical.pending_revision = 100;
        let mut meta = prior.work.meta(10, proof.receipt.scope.before);
        let accepts = |command: &Command, meta: &crate::redo::Meta| {
            command.follows_retirement(&prior, false, prior.instance, Some(meta))
        };
        assert!(accepts(&canonical, &meta));
        assert!(!canonical.follows_retirement(&prior, false, prior.instance, None));
        for instance in [0, prior.instance + 1] {
            let mut wrong = canonical.clone();
            wrong.instance = instance;
            assert!(!accepts(&wrong, &meta));
        }
        let mut stale = canonical.clone();
        stale.actor_revision -= 1;
        assert!(!accepts(&stale, &meta));
        meta.resolved -= 1;
        assert!(!accepts(&canonical, &meta));
        meta.resolved += 1;
        meta.id.push_str("-other");
        assert!(!accepts(&canonical, &meta));
    }
    #[test]
    fn canonical_drop_can_bridge_only_a_completed_known_independent_instance() {
        let proof = fixture();
        let prior = proof.command().unwrap();
        let mut canonical = prior.clone();
        canonical.retirement = None;
        canonical.operation = "canonical-drop".into();
        canonical.pending_revision = 100;
        canonical.instance = 0;
        assert!(canonical.follows_retirement(&prior, true, prior.instance, None));
        assert!(!canonical.follows_retirement(&prior, false, prior.instance, None));
        assert!(!canonical.follows_retirement(&prior, true, prior.instance + 1, None));
        let mut wrong = canonical.clone();
        wrong.work.capture = uuid::Uuid::new_v4().to_string();
        assert!(!wrong.follows_retirement(&prior, true, prior.instance, None));
        let value = serde_json::to_value(&canonical).unwrap();
        assert!(value.get("retirement").is_none());
        let legacy: Command = serde_json::from_value(value).unwrap();
        assert!(legacy.retirement.is_none());
    }
