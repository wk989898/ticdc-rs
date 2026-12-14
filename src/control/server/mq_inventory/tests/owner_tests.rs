use super::*;

fn drained() -> Value {
    serde_json::from_str(include_str!(
        "../../../../../tests/fixtures/native-mq-table-inventory-drain.json"
    ))
    .unwrap()
}

fn live_view(recording: &Value) -> Result<Snapshot> {
    let physical = recording["tables"]["items"]
        .as_array()
        .unwrap()
        .iter()
        .flat_map(|item| item["table_ids"].as_array().unwrap())
        .map(|id| id.as_i64().unwrap());
    let selection = Selection {
        assigned: BTreeMap::new(),
        whole: physical.map(|id| (id, BTreeSet::from([id]))).collect(),
    };
    // Request identity is independent of the possibly absent observations.
    let original = drained();
    let session = original["sources"]
        .as_array()
        .unwrap()
        .iter()
        .flat_map(|snapshot| snapshot["items"].as_array().unwrap())
        .find(|session| {
            session["feed"]
                .as_str()
                .is_some_and(|feed| feed.ends_with(":mq-drain"))
        })
        .unwrap();
    let identity = Identity {
        feed: session["feed"].as_str().unwrap(),
        coordinator: session["coordinator"].as_str().unwrap(),
        epoch: session["epoch"].as_u64().unwrap(),
        receiver: session["receiver"].as_str().unwrap(),
        keyspace: Value::Null,
    };
    let mut observed = BTreeMap::new();
    for snapshot in recording["sources"].as_array().unwrap() {
        selection.observe(
            snapshot["capture_id"].as_str().unwrap(),
            snapshot,
            &identity,
            0,
            &mut observed,
        )?;
    }
    selection.snapshot(&observed, identity.receiver)
}

#[test]
fn native_post_drain_table_list_uses_live_owners_and_includes_table_trigger() {
    let recording = drained();
    let snapshot = live_view(&recording).unwrap();
    let target = recording["target"]["id"].as_str().unwrap();
    assert!(recording["tables"]["items"]
        .as_array()
        .unwrap()
        .iter()
        .any(|row| row["node_id"] == target));
    assert!(!snapshot.tables.contains_key(target));
    assert_eq!(
        snapshot.count,
        recording["count"]["count"].as_u64().unwrap() as usize
    );
    let mut physical = snapshot
        .tables
        .values()
        .flatten()
        .copied()
        .collect::<Vec<_>>();
    physical.sort();
    assert_eq!(physical, vec![0, 112, 114]);
    let receiver = recording["sources"]
        .as_array()
        .unwrap()
        .iter()
        .flat_map(|s| s["items"].as_array().unwrap())
        .find(|s| s["feed"].as_str().is_some_and(|f| f.ends_with(":mq-drain")))
        .unwrap()["receiver"]
        .as_str()
        .unwrap();
    assert!(snapshot.tables[receiver].contains(&0));
}

#[test]
fn repeated_sessions_on_one_capture_do_not_inflate_table_inventory() {
    let mut recording = drained();
    for snapshot in recording["sources"].as_array_mut().unwrap() {
        let copies = snapshot["items"].as_array().unwrap().clone();
        snapshot["items"].as_array_mut().unwrap().extend(copies);
    }
    let snapshot = live_view(&recording).unwrap();
    assert_eq!(snapshot.count, 3);
    assert_eq!(snapshot.tables.values().map(Vec::len).sum::<usize>(), 3);
}

#[test]
fn conflicting_live_whole_owners_are_a_read_race_not_an_arbitrary_owner() {
    let mut recording = drained();
    let session = recording["sources"]
        .as_array()
        .unwrap()
        .iter()
        .flat_map(|s| s["items"].as_array().unwrap())
        .find(|s| s["feed"].as_str().is_some_and(|f| f.ends_with(":mq-drain")))
        .unwrap()
        .clone();
    let target = recording["target"]["id"].clone();
    let drained_capture = recording["sources"]
        .as_array_mut()
        .unwrap()
        .iter_mut()
        .find(|s| s["capture_id"] == target)
        .unwrap();
    drained_capture["items"]
        .as_array_mut()
        .unwrap()
        .push(session);
    let error = live_view(&recording).err().unwrap();
    assert!(error.is::<crate::server::inventory::Changed>());
}

#[test]
fn missing_live_ranges_do_not_fabricate_hash_owners() {
    let mut recording = drained();
    for snapshot in recording["sources"].as_array_mut().unwrap() {
        snapshot["items"]
            .as_array_mut()
            .unwrap()
            .retain(|s| !s["feed"].as_str().is_some_and(|f| f.ends_with(":mq-drain")));
    }
    assert!(live_view(&recording).is_err());
}

#[test]
fn split_ranges_keep_per_dispatcher_physical_entries_and_one_trigger() {
    let (recording, selection, revision) = fixture();
    let snapshot = view(&recording, &selection, revision).unwrap();
    let entries = snapshot
        .tables
        .values()
        .flatten()
        .copied()
        .collect::<Vec<_>>();
    assert_eq!(snapshot.count, 26);
    assert_eq!(entries.iter().filter(|&&id| id == 114).count(), 25);
    assert_eq!(entries.iter().filter(|&&id| id == 0).count(), 1);
}
