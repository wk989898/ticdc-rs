use super::*;

fn recorded() -> (Value, Transition, Vec<(String, String)>) {
    let recording: Value = serde_json::from_str(include_str!(
        "../../../../tests/fixtures/native-topology-whole-origin-drain.json"
    ))
    .unwrap();
    let origin = &recording["origin"];
    let table = recording["selected"].as_i64().unwrap();
    let old = Replica {
        id: origin["id"].as_str().unwrap().into(),
        capture: recording["target"]["id"].as_str().unwrap().into(),
        span: serde_json::from_value(origin["span"].clone()).unwrap(),
    };
    let mut next = old.clone();
    next.capture = recording["destination"]["id"].as_str().unwrap().into();
    let transition = Transition {
        id: "recorded-whole-move".into(),
        table,
        kind: "move".into(),
        source_only: false,
        delivery: None,
        before: None,
        after: Some(Layout {
            physical: vec![table],
            spans: vec![next],
        }),
        old: vec![old],
        merges: BTreeMap::new(),
        abort: None,
    };
    let captures = recording["captures"]["items"]
        .as_array()
        .unwrap()
        .iter()
        .map(|capture| {
            (
                capture["id"].as_str().unwrap().into(),
                capture["address"].as_str().unwrap().into(),
            )
        })
        .collect();
    (recording, transition, captures)
}

#[test]
fn recorded_whole_topology_visits_the_actual_old_birth_on_registered_members() {
    let (recording, transition, captures) = recorded();
    let feed = recording["origin"]["feed"].as_str().unwrap();
    let actual = (
        recording["origin"]["host"].as_str().unwrap().to_owned(),
        recording["origin"]["role"].as_str().unwrap().to_owned(),
    );
    assert!(!transition.retiring(feed).contains(&actual));
    let selected = transition.retiring_registered(feed, &captures);
    assert!(selected.contains(&actual));
    assert_eq!(selected.len(), captures.len());
    assert!(selected.iter().all(|(_, role)| role == &actual.1));
    // An implicit move can reuse the same dispatcher role on its destination.
    // An old birth already there must also close before the new plan commits.
    assert!(selected.contains(&(
        recording["destination"]["id"].as_str().unwrap().to_owned(),
        actual.1,
    )));
}

#[test]
fn explicit_old_layout_keeps_its_recorded_retirement_geometry() {
    let (recording, mut transition, captures) = recorded();
    let feed = recording["origin"]["feed"].as_str().unwrap();
    transition.before = Some(Layout {
        physical: vec![transition.table],
        spans: transition.old.clone(),
    });
    assert_eq!(
        transition.retiring_registered(feed, &captures),
        transition.retiring(feed)
    );
    assert_eq!(transition.retiring_registered(feed, &captures).len(), 1);
}

#[test]
fn source_only_topology_does_not_retire_independent_sql_delivery_births() {
    let (recording, mut transition, captures) = recorded();
    let feed = recording["origin"]["feed"].as_str().unwrap();
    transition.source_only = true;
    assert!(transition.retiring_registered(feed, &captures).is_empty());
}
