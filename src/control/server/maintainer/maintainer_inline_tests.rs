#[cfg(test)]
#[test]
fn one_capture_catalog_sinks_require_real_maintainer_assignment() {
    use crate::mq::Spec;
    let kafka = Spec::Kafka(
        crate::kafka::Spec::parse("kafka://127.0.0.1:9092/test?protocol=canal-json", vec![])
            .unwrap(),
    );
    let pulsar = Spec::Pulsar(crate::pulsar::Spec::parse("pulsar://localhost/events", vec![]).unwrap());
    let storage = Spec::Storage(
        crate::storage::Spec::parse("file:///tmp/ticdc-placement-test").unwrap(),
    );
    let blackhole = Spec::Blackhole(crate::blackhole::Spec { blackhole: true });
    for sink in [&kafka, &pulsar, &storage] {
        assert!(needs_assigned_maintainer(false, Some(sink)));
    }
    assert!(!needs_assigned_maintainer(false, Some(&blackhole)));
    assert!(!needs_assigned_maintainer(false, None));
    assert!(needs_assigned_maintainer(true, None));
}

#[cfg(test)]
#[test]
fn replacement_reports_cannot_rewind_checkpoint_or_clear_a_retained_warning() {
    let stats = crate::sorter::Stats::default();
    stats.sink_checkpoint_ts.store(42, Ordering::Relaxed);
    stats.retry.lock().unwrap().progress(42);
    stats
        .retry
        .lock()
        .unwrap()
        .next(std::time::Instant::now(), 0.5);
    *stats.warning.lock().unwrap() =
        json!({"code":"CDC:ErrOwnerUnknown","message":"temporary failure"});
    for checkpoint in [0, 41, 42] {
        copy_stats(
            &stats,
            &json!({"sink_checkpoint_ts":checkpoint,"warning":null}),
        );
        assert_eq!(stats.sink_checkpoint_ts.load(Ordering::Relaxed), 42);
        assert_eq!(
            stats.warning.lock().unwrap()["message"],
            "temporary failure"
        );
        assert!(stats.retry.lock().unwrap().retrying());
    }
    copy_stats(&stats, &json!({"sink_checkpoint_ts":43,"warning":null}));
    assert_eq!(stats.sink_checkpoint_ts.load(Ordering::Relaxed), 43);
    assert!(stats.warning.lock().unwrap().is_null());
    assert!(!stats.retry.lock().unwrap().retrying());
}
