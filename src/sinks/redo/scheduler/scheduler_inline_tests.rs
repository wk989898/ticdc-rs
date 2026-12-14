#[cfg(test)]
#[test]
fn redo_scheduler_archive_retains_custom_tuning_and_reads_legacy_defaults() {
    let split = Split {
        threshold: 1,
        per_span: 1,
        write_threshold: 0,
        check_splittable: true,
        tuning: crate::source::regions::Tuning {
            balance_score_threshold: 4,
            min_traffic_percentage: 0.5,
            max_traffic_percentage: 2.,
            region_count_refresh_interval: 7_000_000_000,
            scheduling_task_count_per_node: 3,
        },
    };
    let spec = Spec::from(&split);
    let mut archived = serde_json::to_value(&spec).unwrap();
    let replay: Spec = serde_json::from_value(archived.clone()).unwrap();
    assert_eq!(replay.tuning, split.tuning);
    archived.as_object_mut().unwrap().remove("tuning");
    let legacy: Spec = serde_json::from_value(archived.clone()).unwrap();
    assert!(legacy.tuning.is_default());
    assert_eq!(serde_json::to_value(&legacy).unwrap(), archived);
}
