    use super::*;
    use crate::redo::codec::{Extension, Record};

    fn intent() -> Intent {
        Intent {
            ts: 42,
            job_sha256: digest(&json!({"type":5,"id":7})).unwrap(),
            source: 7,
            archive: "archive".into(),
            owner: "owner".into(),
            base: 41,
            layout_revision: 17,
            parent_epoch: 13,
            members_sha256: "members".into(),
            member_count: 2,
            writer: "writer".into(),
            writer_index: 0,
            coordinated: true,
        }
    }
    fn record(ts: u64, job: Value) -> Record {
        Record::ddl(
            "db",
            "t",
            11,
            ts,
            5,
            "ALTER TABLE db.t ADD COLUMN n INT",
            Extension {
                job: Some(job),
                ..Default::default()
            },
        )
        .unwrap()
    }
    #[test]
    fn ddl_segments_cannot_cross_event_identity_or_commit_timestamp() {
        let intent = intent();
        let job = json!({"type":5,"id":7});
        let original = record(42, job.clone());
        intent.check_record(&original).unwrap();
        assert!(intent.check_record(&record(43, job)).is_err());
        assert!(intent
            .check_record(&record(42, json!({"type":5,"id":8})))
            .is_err());
        let mut bytes = Vec::new();
        codec::write_frame(&mut bytes, &original).unwrap();
        let decoded = codec::read_frame(&mut Cursor::new(bytes)).unwrap().unwrap();
        intent.check_record(&decoded).unwrap();
    }
    #[test]
    fn segment_prefix_proves_order_contents_and_complete_membership() {
        let a = Written {
            capture: "a".into(),
            name: "a.log".into(),
            size: 7,
            sha: "a".repeat(64),
        };
        let b = Written {
            capture: "a".into(),
            name: "b.log".into(),
            size: 9,
            sha: "b".repeat(64),
        };
        let mut original = Prefix::default();
        original.push(&a).unwrap();
        original.push(&b).unwrap();
        let mut reordered = Prefix::default();
        reordered.push(&b).unwrap();
        reordered.push(&a).unwrap();
        assert!(original != reordered);
        let mut missing = Prefix::default();
        missing.push(&a).unwrap();
        assert!(original != missing);
        let mut changed = b.clone();
        changed.sha = "c".repeat(64);
        missing.push(&changed).unwrap();
        assert!(original != missing);
        let saved: Prefix =
            serde_json::from_slice(&serde_json::to_vec(&original).unwrap()).unwrap();
        assert!(saved == original);
    }
    #[test]
    fn durable_done_receipts_are_bound_to_intent_actor_and_exact_request() {
        let token = Token {
            revision: 19,
            index: 0,
        };
        let request:Request = serde_json::from_value(json!({
            "actor_revision":17,"source":7,"feed":"7:redo:archive","coordinator":"coordinator","epoch":11,"capture":"writer",
            "assignment":{"table":42,"revision":13,"replica":"range"},"span":{"table_id":42,"start":[1],"end":[9]},
            "uri":"file:///tmp/redo-test","owner":"parent/redo/epoch","name":"segment.log","compression":"none",
            "remaining":1024,"concurrency":1,"data":"bytes","block":{"revision":19,"index":0}
        })).unwrap();
        let written = Written {
            capture: "writer".into(),
            name: request.name.clone(),
            size: 7,
            sha: "a".repeat(64),
        };
        let receipt = Receipt {
            intent_revision: 19,
            role: "writer".into(),
            actor_revision: 17,
            phase: Phase::Done,
            prefix: Prefix::default(),
            last_request: Some(request.fingerprint().unwrap()),
            last_segment: Some(written),
        };
        let saved: Receipt =
            serde_json::from_slice(&serde_json::to_vec(&receipt).unwrap()).unwrap();
        assert!(saved.matches(&token, "writer", 17));
        assert!(!saved.matches(
            &Token {
                revision: 20,
                index: 0
            },
            "writer",
            17
        ));
        assert!(!saved.matches(&token, "replacement", 17));
        assert!(!saved.matches(&token, "writer", 18));
        assert!(saved.repeated(&request).unwrap().is_some());
        let mut changed = request;
        changed.data.push('x');
        assert!(saved.repeated(&changed).is_err());
    }
    #[test]
    fn fencing_retries_the_unpublished_prefix_and_keeps_explicit_stop_cancellable() {
        let error = retry(anyhow::anyhow!("redo DDL source layout changed"));
        assert!(error.is::<Retry>() && !crate::retry::terminal(&error));
        assert!(retry(crate::worker::Stopped.into()).is::<crate::worker::Stopped>());
        let changed = anyhow::Error::new(Reconfigure("redo source layout changed"))
            .context("unpublished DDL participant must rebuild");
        assert!(retry(changed).is::<Reconfigure>());
    }
