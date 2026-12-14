    use super::*;
    fn fixture() -> (Request, Reply) {
        let request = Request {
            feed: "7:managed:controller:feed".into(),
            revision: 50,
            round: 3,
        };
        let reply = Reply {
            request: request.clone(),
            source: 7,
            capture: "capture".into(),
            maintainer: "owner".into(),
            snapshot: json!({"capture_id":"capture","items":[{"feed":request.feed,"capture":"capture","revision":51,"checkpoint":900}],"spans":[{"feed":request.feed,"capture":"capture","revision":51,"role":format!("{}/dispatcher/span/a",request.feed),"table":10,"span":{"table_id":10,"start":[1],"end":[2]},"checkpoint":1000}],"operators":[]}),
        };
        (request, reply)
    }
    #[test]
    fn normal_bootstrap_validates_retained_creation_identity_and_epoch() {
        let (request, mut reply) = fixture();
        let route = crate::span_sink::Route {
            table: 10,
            replica: "pending".into(),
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
        let operator = crate::dispatcher::operators::Request {
            action: crate::dispatcher::operators::Action::Create,
            feed: request.feed.clone(),
            role: format!(
                "{}/span/{}",
                crate::dispatcher::slot(&request.feed),
                route.id()
            ),
            source: 7,
            capture: "capture".into(),
            parent: 30,
            revision: 40,
            target_revision: None,
            staged: None,
            route,
            checkpoint: 100,
            start: crate::ddl_ts::Start {
                ts: 100,
                skip_dml: true,
                skip_syncpoint: false,
            },
        };
        reply.snapshot["operators"] = json!([operator]);
        validate(7, &request, "capture", "owner", &reply).unwrap();
        for mutation in 0..6 {
            let mut wrong = reply.clone();
            match mutation {
                0 => wrong.snapshot["operators"][0]["source"] = json!(8),
                1 => wrong.snapshot["operators"][0]["parent"] = json!(51),
                2 => wrong.snapshot["operators"][0]["start"]["ts"] = json!(0),
                3 => wrong.snapshot["operators"][0]["route"]["capture"] = json!("other"),
                4 => wrong.snapshot["operators"]
                    .as_array_mut()
                    .unwrap()
                    .push(reply.snapshot["operators"][0].clone()),
                _ => wrong.snapshot["operators"] = Value::Null,
            }
            assert!(
                validate(7, &request, "capture", "owner", &wrong).is_err(),
                "mutation={mutation}"
            );
        }
    }
    #[test]
    fn normal_bootstrap_rejects_replayed_foreign_and_malformed_evidence() {
        let (request, reply) = fixture();
        validate(7, &request, "capture", "owner", &reply).unwrap();
        for mutation in 0..12 {
            let mut wrong = reply.clone();
            match mutation {
                0 => wrong.request.round -= 1,
                1 => wrong.request.revision += 1,
                2 => wrong.source = 8,
                3 => wrong.capture = "other".into(),
                4 => wrong.maintainer = "other".into(),
                5 => wrong.snapshot["capture_id"] = json!("other"),
                6 => wrong.snapshot["items"][0]["feed"] = json!("other"),
                7 => wrong.snapshot["spans"][0]["capture"] = json!("other"),
                8 => wrong.snapshot["spans"][0]["revision"] = json!(0),
                9 => wrong.snapshot["spans"][0]["role"] = json!("other/dispatcher/span/a"),
                10 => wrong.snapshot["spans"][0]["span"]["end"] = json!([0]),
                _ => wrong.snapshot["spans"]
                    .as_array_mut()
                    .unwrap()
                    .push(reply.snapshot["spans"][0].clone()),
            }
            assert!(
                validate(7, &request, "capture", "owner", &wrong).is_err(),
                "mutation={mutation}"
            );
        }
        let mut wire = serde_json::to_value(reply).unwrap();
        wire["acknowledged_checkpoint"] = json!(1000);
        assert!(serde_json::from_value::<Reply>(wire).is_err());
    }
    #[test]
    fn actor_role_revisions_are_independent_of_the_maintainer_parent_epoch() {
        let (request, mut reply) = fixture();
        // A current actor can be admitted after its maintainer was assigned.
        // Its checkpoint is evidence, not permission to advance the root.
        reply.snapshot["spans"][0]["revision"] = json!(100);
        validate(7, &request, "capture", "owner", &reply).unwrap();
        reply.snapshot["spans"][0]["revision"] = json!(u64::MAX);
        assert!(validate(7, &request, "capture", "owner", &reply).is_err());
        let mut wire = serde_json::to_value(request).unwrap();
        wire["schema"] = json!(true);
        assert!(serde_json::from_value::<Request>(wire).is_err());
    }
