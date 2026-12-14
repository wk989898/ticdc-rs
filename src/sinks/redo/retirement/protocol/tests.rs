    use super::*;
    pub(in crate::redo::retirement) fn fixture() -> (Meta, Observation, Target) {
        let job: Value =
            serde_json::from_str(include_str!("../../../../../tests/fixtures/add-column-job.json"))
                .unwrap();
        let table = Table::from_value(&job["binlog"]["TableInfo"], "test", "t").unwrap();
        let schema: Value = serde_json::from_str(&table.fingerprint).unwrap();
        let owner = "7:managed:c:f/redo/g";
        let mut meta = Meta::new(
            10,
            serde_json::json!({"owner":owner,"cluster_id":7,
            "catalog":{"catalog_version":1,"filter":{"rules":["test.*"],"case_sensitive":false},
            "next_key":2,"tables":[{"key":1,"schema":schema}]}}),
        )
        .unwrap();
        meta.resolved = 20;
        let observation = Observation {
            descriptor: Descriptor {
                feed: format!("7:redo:{}", meta.id),
                source: 7,
                table_id: table.id,
                table: schema,
                present: false,
                observed_ts: 30,
                discovered_ts: None,
            },
            descriptor_revision: 40,
            session_revision: 35,
            cursor_revision: 41,
            observed: 31,
        };
        let (start, end) = table.spans().remove(0);
        let work: actors::Work = serde_json::from_value(serde_json::json!({
            "kind":"writer","archive":meta.id,"owner":owner,"source":7,
            "parent":"7:managed:c:f","parent_epoch":10,"coordinator":"owner","coordinator_epoch":3,
            "capture":"00000000-0000-4000-8000-000000000001","address":"127.0.0.1:8300",
            "downstream":"","layout_revision":15,
            "shape":{"table":table.id,"replica":"physical-writer","span":{"table_id":table.physical[0],"start":start,"end":end}}
        })).unwrap();
        (
            meta,
            observation,
            Target {
                work,
                revision: 60,
                instance: 50,
            },
        )
    }
    #[test]
    fn historical_drop_identity_does_not_change_with_publication_or_observer_adoption() {
        let (mut meta, mut observation, _) = fixture();
        let first = Fact::observe(&meta, &observation).unwrap().unwrap();
        meta.resolved = 25;
        observation.descriptor_revision += 10;
        observation.session_revision += 10;
        observation.cursor_revision += 10;
        let later = Fact::observe(&meta, &observation).unwrap().unwrap();
        assert_ne!(first, later);
        assert!(first.same_drop(&later));
        assert_eq!(first.key().unwrap(), later.key().unwrap());
        for changed in [
            {
                let mut next = later.clone();
                next.drop_ts += 1;
                next
            },
            {
                let mut next = later.clone();
                next.source += 1;
                next
            },
            {
                let mut next = later.clone();
                next.archive = uuid::Uuid::new_v4().to_string();
                next
            },
            {
                let mut next = later.clone();
                next.owner.push_str("/new");
                next
            },
            {
                let mut next = later.clone();
                next.schema["retirement_test_marker"] = serde_json::json!(true);
                next
            },
        ] {
            assert!(!first.same_drop(&changed));
        }
    }
    #[test]
    fn remove_command_adoption_preserves_fact_storage_and_actual_queue_birth() {
        use super::super::admission::Command;
        let (meta, observation, target) = fixture();
        let fact = Fact::observe(&meta, &observation).unwrap().unwrap();
        let command = Command {
            fact_key: fact.key().unwrap(),
            fact_revision: 45,
            target,
            uri: "file:///archive/owner/generation".into(),
        };
        let mut adopted = command.clone();
        adopted.target.revision += 10;
        adopted.target.work.parent_epoch += 10;
        adopted.target.work.coordinator_epoch += 1;
        adopted.target.work.layout_revision += 10;
        assert!(command.adopts(&adopted));
        assert_eq!(command.key().unwrap(), adopted.key().unwrap());
        for changed in [
            {
                let mut next = adopted.clone();
                next.target.instance += 1;
                next
            },
            {
                let mut next = adopted.clone();
                next.target.work.capture = uuid::Uuid::new_v4().to_string();
                next
            },
            {
                let mut next = adopted.clone();
                next.fact_revision += 1;
                next
            },
            {
                let mut next = adopted.clone();
                next.fact_key.push_str("/different");
                next
            },
            {
                let mut next = adopted.clone();
                next.uri.push_str("/different");
                next
            },
            {
                let mut next = adopted.clone();
                next.target.revision = command.target.revision - 1;
                next
            },
            {
                let mut next = adopted.clone();
                next.target.work.parent_epoch = command.target.work.parent_epoch - 1;
                next
            },
        ] {
            assert!(!command.adopts(&changed));
        }
        let mut new_birth = command.clone();
        new_birth.target.instance += 1;
        assert_ne!(command.key().unwrap(), new_birth.key().unwrap());
    }
    #[test]
    fn only_a_complete_observation_of_a_published_existing_table_can_be_admitted() {
        let (meta, observation, target) = fixture();
        let fact = Fact::observe(&meta, &observation).unwrap().unwrap();
        target.validate(&fact, &meta).unwrap();
        for changed in [
            {
                let mut v = observation.clone();
                v.observed = 29;
                v
            },
            {
                let mut v = observation.clone();
                v.descriptor.present = true;
                v
            },
            {
                let mut v = observation.clone();
                v.session_revision = 0;
                v
            },
            {
                let mut v = observation.clone();
                v.cursor_revision = 39;
                v
            },
            {
                let mut v = observation.clone();
                v.descriptor.source = 8;
                v
            },
        ] {
            assert!(Fact::observe(&meta, &changed).is_err());
        }
        let mut future = observation.clone();
        future.descriptor.discovered_ts = Some(25);
        assert!(Fact::observe(&meta, &future).unwrap().is_none());
        let mut missing = observation;
        missing.descriptor.table_id += 1;
        assert!(Fact::observe(&meta, &missing).unwrap().is_none());
    }
    #[test]
    fn historical_drop_survives_later_catalog_progress_but_not_archive_or_owner_replacement() {
        let (mut meta, observation, _) = fixture();
        let fact = Fact::observe(&meta, &observation).unwrap().unwrap();
        let key = fact.key().unwrap();
        meta.resolved = 40;
        meta.capture["catalog"]["tables"] = serde_json::json!([]);
        fact.validate(&meta).unwrap();
        assert_eq!(fact.key().unwrap(), key);
        let mut other = meta.clone();
        other.capture["owner"] = serde_json::json!("7:managed:c:f/redo/replaced");
        assert!(fact.validate(&other).is_err());
        let mut other = meta.clone();
        other.id = uuid::Uuid::new_v4().to_string();
        assert!(fact.validate(&other).is_err());
        meta.resolved = 19;
        assert!(fact.validate(&meta).is_err());
    }
    #[test]
    fn parent_adoption_preserves_the_instance_while_a_new_birth_or_capture_changes_it() {
        let (meta, observation, target) = fixture();
        let fact = Fact::observe(&meta, &observation).unwrap().unwrap();
        let mut adopted = target.clone();
        adopted.work.parent_epoch = 80;
        adopted.revision = 90;
        adopted.validate(&fact, &meta).unwrap();
        assert!(target.same_physical(&adopted));
        let mut next = adopted.clone();
        next.instance = 89;
        assert!(!target.same_physical(&next));
        next = adopted.clone();
        next.work.capture = "00000000-0000-4000-8000-000000000002".into();
        assert!(!target.same_physical(&next));
        adopted.instance = 91;
        assert!(adopted.validate(&fact, &meta).is_err());
    }
    #[test]
    fn actual_ready_report_must_match_the_exact_assignment_and_physical_instance() {
        let (meta, observation, target) = fixture();
        target
            .validate(&Fact::observe(&meta, &observation).unwrap().unwrap(), &meta)
            .unwrap();
        let report = serde_json::json!({"kind":"writer","state":"ready","discovery":null,
            "role":target.work.role().unwrap(),"revision":target.revision,"instance":target.instance,
            "namespace":target.work.namespace(),"capture":target.work.capture,
            "parent_epoch":target.work.parent_epoch,"layout_revision":target.work.layout_revision,"shape":target.work.shape});
        assert!(target.matches_report(&report).unwrap());
        for (key, value) in [
            ("instance", serde_json::json!(51)),
            ("revision", serde_json::json!(59)),
            ("state", serde_json::json!("closing")),
            ("parent_epoch", serde_json::json!(9)),
        ] {
            let mut changed = report.clone();
            changed[key] = value;
            assert!(!target.matches_report(&changed).unwrap());
        }
    }
