#[cfg(test)]
#[test]
fn default_placement_spreads_regular_table_ids_across_captures() {
    let targets = [114, 116, 118, 120]
        .map(|table| placement_index(table, 2))
        .into_iter()
        .collect::<BTreeSet<_>>();
    assert_eq!(targets.len(), 2);
    for captures in [1, 2, 3, 4, 8] {
        for stride in [1, 2, 16, 256] {
            let mut counts = vec![0; captures];
            for i in 0..1024 {
                counts[placement_index(100 + i * stride, captures)] += 1;
            }
            assert!(counts.iter().all(|count| *count > 0));
            assert!(counts.iter().max().unwrap() - counts.iter().min().unwrap() < 128);
        }
    }
    let captures = vec![
        ("a".into(), "fresh-a".into()),
        ("b".into(), "fresh-b".into()),
    ];
    let preferred = (
        serde_json::to_vec(&Target {
            capture: "b".into(),
            address: "old-address".into(),
        })
        .unwrap(),
        17,
    );
    let selected = select_target(&captures, 114, Some(&preferred)).unwrap();
    assert_eq!(
        (
            selected.0.capture.as_str(),
            selected.0.address.as_str(),
            selected.1
        ),
        ("b", "fresh-b", 17)
    );
    let departed = (
        serde_json::to_vec(&Target {
            capture: "departed".into(),
            address: "old-address".into(),
        })
        .unwrap(),
        18,
    );
    let fallback = select_target(&captures, 114, Some(&departed)).unwrap();
    let default = select_target(&captures, 114, None).unwrap();
    assert_eq!(
        (fallback.0.capture, fallback.0.address),
        (default.0.capture, default.0.address)
    );
    assert_eq!(fallback.1, 18);
    assert_eq!(default.1, 0);
    assert!(select_target(&captures, 114, Some(&(b"invalid".to_vec(), 19))).is_err());
    assert!(select_target(&[], 114, None).is_err());
    assert!(select_target(&captures, 0, None).is_err());
}
