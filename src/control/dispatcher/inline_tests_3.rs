#[cfg(test)]
#[test]
fn wide_mq_catalog_keeps_ordered_windows_with_bounded_unique_table_manifest() {
    let fixture: Value =
        serde_json::from_str(include_str!("../../../tests/fixtures/sql-compaction-native.json")).unwrap();
    let base = Table::from_value(&fixture["table"], "test", "base").unwrap();
    let mut tables = (1..=192).rev().map(|id| {
        let mut table = base.clone();
        table.id = id;
        table.physical = vec![id];
        table
    }).collect::<Vec<_>>();
    assert_eq!(catalog_window_ids(&tables), Some((1..=192).collect()));
    tables.push(tables[0].clone());
    assert!(catalog_window_ids(&tables).is_none());
    tables.pop();
    let mut negative = base.clone();
    negative.id = -1;
    tables.push(negative);
    assert!(catalog_window_ids(&tables).is_none());
    tables.pop();
    for id in 193..=MAX_MQ_WINDOW_TABLES as i64 {
        let mut table=base.clone();table.id=id;tables.push(table);
    }
    assert_eq!(catalog_window_ids(&tables).unwrap().len(), MAX_MQ_WINDOW_TABLES);
    let mut extra=base;extra.id=MAX_MQ_WINDOW_TABLES as i64+1;tables.push(extra);
    assert!(catalog_window_ids(&tables).is_none());
}
