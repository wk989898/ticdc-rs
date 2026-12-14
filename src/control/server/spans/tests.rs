    use super::*;
    #[test]
    fn native_membership_tracks_current_geometry_independently_of_old_delivery_revisions() {
        let actor = json!({"table":42,"id":"physical","capture":"origin","span":{"table_id":42,"start":[1],"end":[2]},"revision":10,"layout_revision":5,"catalog_revision":6});
        let mut work = json!({"operation":{"route":{"table":42,"replica":"physical","capture":"origin","span":actor["span"],"layout_revision":20,"catalog_revision":21}}});
        let mut plan: Plan = serde_json::from_value(json!({"tables":{"42":{"physical":[42],"spans":[{"id":"physical","capture":"origin","span":actor["span"]}]}}})).unwrap();
        assert!(desired_route(&actor, &work, 20, Some(21)));
        assert!(registered_route(&plan, &actor, &work, 20, Some(21)));
        assert!(!desired_route(&actor, &work, 20, Some(22)));
        assert!(!desired_route(&actor, &work, 30, Some(22)));
        assert!(registered_route(&plan, &actor, &work, 30, Some(22)));
        plan.tables.get_mut(&42).unwrap().spans[0].capture = "other".into();
        assert!(!registered_route(&plan, &actor, &work, 20, Some(21)));
        plan.tables.get_mut(&42).unwrap().spans[0].capture = "origin".into();
        work["operation"]["route"]["capture"] = json!("other");
        assert!(!desired_route(&actor, &work, 20, Some(21)));
        assert!(!registered_route(&plan, &actor, &work, 20, Some(21)));
        work["operation"]["route"]["capture"] = json!("origin");
        work["operation"]["route"]["span"]["end"] = json!([3]);
        assert!(!desired_route(&actor, &work, 20, Some(21)));
        assert!(!registered_route(&plan, &actor, &work, 20, Some(21)));
        assert!(!desired_route(&actor, &work, 20, None));
        work["operation"]["route"]["span"] = actor["span"].clone();
        plan.tables.clear();
        assert!(registered_route(&plan, &actor, &work, 20, Some(21)));
        assert!(!registered_route(&plan, &actor, &work, 30, Some(22)));
    }
    #[test]
    fn move_ack_waits_for_every_physical_dispatcher_on_the_target() {
        let mut roles = BTreeMap::from([("trigger".into(), ("maintainer".into(), 0))]);
        let ready = |roles: &BTreeMap<String, (String, i64)>, physical: &[i64]| {
            moved(roles.values().map(|(capture, table)| (capture.as_str(), *table)), physical, "target")
        };
        assert!(!ready(&roles, &[11, 12]));
        roles.insert("first".into(), ("target".into(), 11));
        assert!(!ready(&roles, &[11, 12]));
        roles.insert("second".into(), ("old".into(), 12));
        assert!(!ready(&roles, &[11, 12]));
        roles.insert("second".into(), ("target".into(), 12));
        assert!(ready(&roles, &[11, 12]));
        roles.insert("unrelated".into(), ("old".into(), 99));
        assert!(ready(&roles, &[11, 12]));
        roles.insert("duplicate".into(), ("target".into(), 11));
        assert!(!ready(&roles, &[11, 12]));
        assert!(!ready(&roles, &[]));
    }
    #[test]
    fn mq_move_ack_waits_for_live_source_owners_not_just_the_intent() {
        // Original move_table/kafka observed table 116 on its old capture
        // immediately after the waiting move API had returned HTTP success.
        let mut snapshot = super::super::mq_inventory::Snapshot {
            count: 3,
            tables: BTreeMap::from([
                ("maintainer".into(), vec![114, 0]),
                ("old".into(), vec![116]),
            ]),
        };
        assert!(!mq_moved(&snapshot, &[116], "target"));
        snapshot.tables.insert("target".into(), vec![116]);
        assert!(!mq_moved(&snapshot, &[116], "target"));
        snapshot.tables.remove("old");
        assert!(mq_moved(&snapshot, &[116], "target"));
        assert!(!mq_moved(&snapshot, &[116, 117], "target"));
        snapshot.tables.get_mut("target").unwrap().push(117);
        assert!(mq_moved(&snapshot, &[116, 117], "target"));
    }
    #[test]
    fn mq_waited_move_accepts_durable_truncate_retirement_but_not_missing_live_range() {
        use std::collections::BTreeSet;
        let mut snapshot = super::super::mq_inventory::Snapshot {
            count: 3,
            tables: BTreeMap::from([
                ("origin".into(), vec![0]),
                ("target".into(), vec![118]),
                ("other".into(), vec![116]),
            ]),
        };
        // TRUNCATE replaced 114 by 118 after the original move was admitted.
        let current = BTreeSet::from([116, 118]);
        assert!(!mq_moved(&snapshot, &[114], "target"));
        assert!(mq_move_completed_after_catalog_change(
            &snapshot,
            &[114],
            "target",
            &current
        ));
        // An unobserved existing table is not a retirement.
        assert!(!mq_move_completed_after_catalog_change(
            &snapshot,
            &[114],
            "target",
            &BTreeSet::from([114, 116, 118])
        ));
        assert!(!mq_move_completed_after_catalog_change(
            &snapshot,
            &[114, 116],
            "target",
            &current
        ));
        snapshot.tables.remove("other");
        snapshot.tables.get_mut("target").unwrap().push(116);
        assert!(mq_move_completed_after_catalog_change(
            &snapshot,
            &[114, 116],
            "target",
            &current
        ));
        // A stale owner from the earlier catalog must invalidate readback.
        snapshot.tables.get_mut("origin").unwrap().push(114);
        assert!(!mq_move_completed_after_catalog_change(
            &snapshot,
            &[114],
            "target",
            &current
        ));
        assert!(!mq_move_completed_after_catalog_change(
            &snapshot,
            &[],
            "target",
            &current
        ));
    }

    #[test]
    fn scheduled_inventory_keeps_a_split_range_visible_until_its_actor_is_observed() {
        let job: Value =
            serde_json::from_str(include_str!("../../../../tests/fixtures/add-column-job.json")).unwrap();
        let table = Table::from_value(&job["binlog"]["TableInfo"], "test", "t").unwrap();
        let feed = "7:managed:controller:f";
        let mut layout = whole(&table, "origin");
        let left = &mut layout.spans[0];
        let mut right = left.clone();
        let middle = crate::codec::comparable(&[table.prefix.clone(), vec![5]].concat());
        left.span.end = middle.clone();
        right.id = "second".into();
        right.span.start = middle;
        let role = |r: &Replica| {
            format!(
                "{}/span/{}",
                crate::dispatcher::slot(feed),
                crate::span_sink::identity(table.id, &r.id, &r.span)
            )
        };
        let left_role = role(left);
        let right_role = role(&right);
        layout.spans.push(right);
        let mut plan = Plan::default();
        plan.tables.insert(table.id, layout);
        let mut roles = BTreeMap::from([(left_role.clone(), ("origin".into(), table.id))]);
        include_scheduled_ranges(feed, &plan, std::slice::from_ref(&table), &mut roles).unwrap();
        assert_eq!(roles.len(), 2);
        assert_eq!(roles[&left_role], ("origin".into(), table.id));
        assert_eq!(roles[&right_role], (String::new(), table.id));

        roles.insert(right_role.clone(), ("target".into(), table.id));
        include_scheduled_ranges(feed, &plan, std::slice::from_ref(&table), &mut roles).unwrap();
        assert_eq!(roles.len(), 2);
        assert_eq!(roles[&right_role], ("target".into(), table.id));

        roles.clear();
        plan.tables.get_mut(&table.id).unwrap().physical[0] += 1;
        include_scheduled_ranges(feed, &plan, &[table], &mut roles).unwrap();
        assert!(roles.is_empty());
    }

    #[test]
    fn merge_prefers_neighboring_owners_and_never_crosses_physical_tables() {
        let replica = |id: &str, capture: &str, table_id, start, end| Replica {
            id: id.into(),
            capture: capture.into(),
            span: crate::source::Span {
                table_id,
                start: vec![start],
                end: vec![end],
            },
        };
        let mut layout = Layout {
            physical: vec![1, 2],
            spans: vec![
                replica("a", "first", 1, 0, 1),
                replica("b", "second", 1, 1, 2),
                replica("c", "second", 1, 2, 3),
                replica("partition", "second", 2, 3, 4),
            ],
        };
        assert!(merge(&mut layout).is_some());
        assert_eq!(layout.spans.len(), 3);
        assert_eq!(layout.spans[0].id, "a");
        assert_eq!(layout.spans[1].capture, "second");
        assert_eq!(layout.spans[1].span.start, vec![1]);
        assert_eq!(layout.spans[1].span.end, vec![3]);
        assert!(merge(&mut layout).is_some());
        assert_eq!(layout.spans[0].capture, "first");
        assert!(merge(&mut layout).is_none());
        assert_eq!(layout.spans[1].id, "partition");
    }
