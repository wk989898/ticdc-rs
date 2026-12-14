#[test]
fn recovery_range_start_preserves_shared_spans_and_retry_frontiers() {
    let starts = vec![
        (b"a".to_vec(), b"c".to_vec(), 150),
        (b"e".to_vec(), b"g".to_vec(), 99),
        (b"x".to_vec(), b"z".to_vec(), 40),
    ];
    assert_eq!(range_start(&starts, b"a", b"c", 40), 150);
    assert_eq!(range_start(&starts, b"a", b"g", 40), 99);
    assert_eq!(range_start(&starts, b"a", b"g", 120), 120);
    assert_eq!(range_start(&starts, b"c", b"e", 40), 40);
    assert_eq!(range_start(&starts, b"a", b"z", 40), 40);
}
