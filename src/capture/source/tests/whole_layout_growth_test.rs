use super::*;

#[tokio::test]
async fn initial_whole_layout_keeps_identity_for_later_region_growth() {
    let wire = wire().await;
    let table = extension_table(42);
    let (start, end) = table.spans().remove(0);
    *wire.pd.topology.lock().await = vec![discovered(1, &start, &end, &wire)];
    let mut pd = Pd::connect(&format!("http://{}", wire.address))
        .await
        .unwrap();
    let split = regions::Split {
        threshold: 2,
        per_span: 2,
        write_threshold: 0,
        check_splittable: false,
        tuning: Default::default(),
    };
    let mut plan = layout::Plan::default();
    let captures = vec![("capture-a".into(), "a:8300".into())];
    assert!(plan
        .initialize_regions(&mut pd, &[&table], &captures, &split)
        .await
        .unwrap());
    let whole = plan
        .layout(&table)
        .expect("whole table must be observable before it grows")
        .clone();
    whole.validate(&table).unwrap();
    assert_eq!(whole.spans.len(), 1);
    assert_eq!(whole.spans[0].span.start, start);
    assert_eq!(whole.spans[0].span.end, end);
    assert_eq!(whole.spans[0].capture, "capture-a");
    let reordered = vec![("capture-b".into(), "b:8300".into()), captures[0].clone()];
    assert!(!plan
        .initialize_regions(&mut pd, &[&table], &reordered, &split)
        .await
        .unwrap());
    let retained = plan.layout(&table).unwrap();
    assert_eq!(retained.spans[0].id, whole.spans[0].id);
    assert_eq!(retained.spans[0].capture, whole.spans[0].capture);
}
