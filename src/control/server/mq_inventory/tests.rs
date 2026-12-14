    use super::*;
    #[path = "tests/owner_tests.rs"]
    mod owner_tests;

    fn fixture() -> (Value, Selection, u64) {
        let recording: Value = serde_json::from_str(include_str!(
            "../../../../tests/fixtures/mq-source-inventory-native.json"
        ))
        .unwrap();
        let plan: Plan = serde_json::from_value(recording["plan"]["plan"].clone()).unwrap();
        let mut job: Value =
            serde_json::from_str(include_str!("../../../../tests/fixtures/add-column-job.json")).unwrap();
        job["binlog"]["TableInfo"]["id"] = json!(114);
        let table =
            Table::from_value(&job["binlog"]["TableInfo"], "split_region", "test1").unwrap();
        let selection = Selection::new(&[table], &plan).unwrap();
        assert_eq!(selection.len(), 25);
        let revision = recording["plan"]["revision"].as_u64().unwrap();
        (recording, selection, revision)
    }

    fn view(recording: &Value, selection: &Selection, revision: u64) -> Result<Snapshot> {
        let maintainer = &recording["8300/api/rust/maintainers"];
        let identity = Identity {
            feed: maintainer["items"][0]["feed"].as_str().unwrap(),
            coordinator: maintainer["capture_id"].as_str().unwrap(),
            epoch: maintainer["items"][0]["coordinator_epoch"]
                .as_u64()
                .unwrap(),
            receiver: maintainer["capture_id"].as_str().unwrap(),
            keyspace: Value::Null,
        };
        let mut observed = BTreeMap::new();
        for port in [8300, 8301] {
            let key = format!("{port}/api/rust/source/subscriptions");
            let response = &recording[&key];
            let expected = recording[format!("{port}/api/rust/maintainers")]["capture_id"]
                .as_str()
                .unwrap();
            selection.observe(expected, response, &identity, revision, &mut observed)?;
        }
        selection.snapshot(&observed, identity.receiver)
    }

    fn read(recording: &Value, selection: &Selection, revision: u64) -> Result<usize> {
        Ok(view(recording, selection, revision)?.count)
    }

    #[test]
    fn native_mq_inventory_counts_live_split_subscriptions_without_duplicate_inflation() {
        let (mut recording, selection, revision) = fixture();
        assert_eq!(read(&recording, &selection, revision).unwrap(), 26);
        let items = recording["8300/api/rust/source/subscriptions"]["items"]
            .as_array_mut()
            .unwrap();
        let mut duplicate = items[0].clone();
        duplicate["id"] = json!("retry-session");
        items.push(duplicate);
        let mut foreign = items[0].clone();
        foreign["feed"] = json!("foreign-feed");
        items.push(foreign);
        assert_eq!(read(&recording, &selection, revision).unwrap(), 26);
    }

    #[test]
    fn native_mq_inventory_rejects_stale_identity_revision_and_wrong_source_scope() {
        let (recording, selection, revision) = fixture();
        for field in [
            "epoch",
            "coordinator",
            "receiver",
            "keyspace",
            "revision",
            "replica",
            "span",
        ] {
            let mut changed = recording.clone();
            let session = &mut changed["8300/api/rust/source/subscriptions"]["items"][0];
            match field {
                "epoch" => session["epoch"] = json!(1),
                "coordinator" | "receiver" => session[field] = json!("replaced-capture"),
                "keyspace" => session[field] = json!({"name":"other","id":1}),
                "revision" => session["assignment"]["revision"] = json!(revision - 1),
                "replica" => session["assignment"]["replica"] = json!("retired-range"),
                "span" => session["span"]["end"] = json!([255]),
                _ => unreachable!(),
            }
            assert!(read(&changed, &selection, revision).is_err(), "{field}");
        }
        let mut changed = recording;
        changed["8301/api/rust/source/subscriptions"]["capture_id"] = json!("new-process");
        assert!(read(&changed, &selection, revision).is_err());
    }

    #[test]
    fn native_mq_inventory_requires_every_range_and_does_not_count_a_plan_alone() {
        let (mut recording, selection, revision) = fixture();
        recording["8300/api/rust/source/subscriptions"]["items"]
            .as_array_mut()
            .unwrap()
            .remove(0);
        assert!(read(&recording, &selection, revision).is_err());
        recording["8300/api/rust/source/subscriptions"]["items"] = json!([]);
        recording["8301/api/rust/source/subscriptions"]["items"] = json!([]);
        assert!(read(&recording, &selection, revision).is_err());
    }

    #[test]
    fn native_mq_inventory_keeps_whole_partition_ranges_distinct_from_split_ranges() {
        let (mut recording, mut selection, revision) = fixture();
        selection.whole.insert(200, BTreeSet::from([201, 202]));
        let mut session = recording["8300/api/rust/source/subscriptions"]["items"][0].clone();
        session["assignment"] = Value::Null;
        session["span"] = Value::Null;
        session["table_ids"] = json!([200]);
        session["starts"] = json!({"201":10,"202":10});
        let items = recording["8300/api/rust/source/subscriptions"]["items"]
            .as_array_mut()
            .unwrap();
        items.push(session.clone());
        items.push(session);
        assert_eq!(read(&recording, &selection, revision).unwrap(), 28);
        let listed = view(&recording, &selection, revision).unwrap();
        let physical = listed.tables.values().flatten().copied().collect::<Vec<_>>();
        assert!(physical.contains(&201) && physical.contains(&202));
        assert!(!physical.contains(&200), "a logical partitioned table is not a physical dispatcher");
        assert_eq!(physical.iter().filter(|&&id| id == 0).count(), 1);
        for session in recording["8300/api/rust/source/subscriptions"]["items"]
            .as_array_mut()
            .unwrap()
            .iter_mut()
            .filter(|session| session["table_ids"] == json!([200]))
        {
            session["starts"] = json!({"201":10});
        }
        assert!(read(&recording, &selection, revision).is_err());
    }
