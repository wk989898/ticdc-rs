    use super::*;
    #[test]
    fn merge_activation_replaces_only_the_provisional_start_and_checkpoint() {
        let mut merged = request(10, 20);
        merged.start.skip_dml = true;
        merged.start.skip_syncpoint = true;
        let expected = merged.clone();
        let provisional = json!({"merge":{"operation":"pending"},"checkpoint":999,"start":{"ts":1,"skip_dml":false,"skip_syncpoint":false}});
        retain_start(&mut merged, &provisional);
        assert_eq!(merged, expected);
        let mut ordinary = request(10, 20);
        let observed =
            json!({"checkpoint":120,"start":{"ts":70,"skip_dml":false,"skip_syncpoint":true}});
        retain_start(&mut ordinary, &observed);
        assert_eq!(ordinary.start.ts, 70);
        assert!(!ordinary.start.skip_dml);
        assert!(ordinary.start.skip_syncpoint);
        assert_eq!(ordinary.checkpoint, 120);
    }
    fn request(parent: u64, revision: u64) -> Request {
        let feed = "7:managed:controller:feed".to_owned();
        let route = crate::span_sink::Route {
            table: 10,
            replica: "range".into(),
            span: crate::source::Span {
                table_id: 10,
                start: vec![1],
                end: vec![2],
            },
            capture: "capture".into(),
            layout_revision: 5,
            catalog_revision: 6,
            hint_revision: None,
        };
        Request {
            action: Action::Create,
            role: format!("{}/span/{}", slot(&feed), route.id()),
            feed,
            source: 7,
            capture: "capture".into(),
            parent,
            revision,
            target_revision: None,
            route,
            checkpoint: 100,
            start: crate::ddl_ts::Start {
                ts: 100,
                skip_dml: false,
                skip_syncpoint: false,
            },
            staged: None,
        }
    }
    #[test]
    fn lost_attempt_keeps_the_accepted_start_and_new_parent_supersedes_its_completion() {
        let mut journal = Journal::default();
        let original = request(10, 20);
        original.validate(7, &original.feed, "capture").unwrap();
        let (ticket, fresh) = journal.begin(original.clone()).unwrap();
        assert!(fresh);
        let mut retry = original.clone();
        retry.checkpoint = 200;
        retry.start.ts = 200;
        let (retained, fresh) = journal.begin(retry).unwrap();
        assert!(!fresh);
        assert_eq!(retained, ticket);
        let mut replacement = request(30, 40);
        replacement.checkpoint = 300;
        replacement.start.ts = 300;
        let (adopted, fresh) = journal.begin(replacement).unwrap();
        assert!(fresh);
        assert_eq!(adopted.start, ticket.start);
        assert_eq!(adopted.checkpoint, ticket.checkpoint);
        assert!(!journal.finish(&ticket));
        assert!(journal.begin(original).is_err());
        assert!(journal.finish(&adopted));
        assert!(journal.snapshot(&ticket.feed).is_empty());
    }
    #[test]
    fn removal_targets_one_physical_instance_across_parent_and_delivery_changes() {
        let mut remove = request(30, 40);
        remove.action = Action::Remove;
        remove.target_revision = Some(20);
        remove.validate(7, &remove.feed, "capture").unwrap();
        let mut journal = Journal::default();
        journal.begin(remove.clone()).unwrap();
        let mut adopted = remove.clone();
        adopted.parent = 50;
        adopted.revision = 60;
        adopted.validate(7, &adopted.feed, "capture").unwrap();
        journal.begin(adopted.clone()).unwrap();
        assert!(!journal.finish(&remove));
        let mut wrong = adopted.clone();
        wrong.target_revision = Some(21);
        assert!(journal.begin(wrong).is_err());
        let mut wrong = adopted.clone();
        wrong.target_revision = Some(60);
        assert!(wrong.validate(7, &wrong.feed, "capture").is_err());
        let mut wrong = adopted.clone();
        wrong.action = Action::Create;
        assert!(wrong.validate(7, &wrong.feed, "capture").is_err());
        assert!(journal.finish(&adopted));
    }
    #[test]
    fn request_identity_rejects_foreign_context_and_revision_reuse() {
        let original = request(10, 20);
        assert!(original.validate(8, &original.feed, "capture").is_err());
        assert!(original.validate(7, "other", "capture").is_err());
        assert!(original.validate(7, &original.feed, "other").is_err());
        let mut journal = Journal::default();
        journal.begin(original.clone()).unwrap();
        let mut conflicting = original.clone();
        conflicting.route.catalog_revision += 1;
        assert!(journal.begin(conflicting).is_err());
        assert_eq!(journal.snapshot(&original.feed), vec![original]);
    }
    #[test]
    fn canonical_work_replaces_a_newer_discovery_request_with_its_actual_recovery_boundary() {
        let mut discovered = request(10, 50);
        discovered.staged = Some(super::super::schema::Stage {
            session_revision: 11,
            descriptor_revision: 12,
            discovered_ts: 100,
        });
        discovered.validate(7, &discovered.feed, "capture").unwrap();
        let mut resumed = discovered.clone();
        resumed.parent = 20;
        resumed.revision = 60;
        resumed.staged.as_mut().unwrap().session_revision = 21;
        // The persisted descriptor predates this new root and session.
        resumed.validate(7, &resumed.feed, "capture").unwrap();
        let mut journal = Journal::default();
        journal.begin(discovered.clone()).unwrap();
        let mut normal = request(10, 30);
        normal.start.ts = 80;
        normal.checkpoint = 90;
        let (adopted, fresh) = journal.begin(normal.clone()).unwrap();
        assert!(fresh);
        assert_eq!(adopted, normal);
        assert!(!journal.finish(&discovered));
        assert!(journal.finish(&normal));
        let mut foreign = normal.clone();
        foreign.capture = "other".into();
        journal.begin(discovered.clone()).unwrap();
        assert!(journal.begin(foreign).is_err());
        // A provisional start is only a discovery hint. Adoption keeps the
        // physical birth while using the delivery assignment's recovery.
        let observed = status(&discovered, 50);
        retain_start(&mut normal, &observed);
        assert_eq!(normal.start.ts, 80);
        assert_eq!(normal.checkpoint, 90);
        assert_eq!(observed["instance"], 50);
        discovered.action = Action::Merge;
        assert!(discovered.validate(7, &discovered.feed, "capture").is_err());
    }
