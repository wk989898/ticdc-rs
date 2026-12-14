    use super::*;

    #[tokio::test]
    async fn redo_native_collector_uses_its_own_count_and_log_bytes_without_sql_or_normal_overrides(
    ) {
        let mut config = crate::worker::Config::from_env().unwrap();
        config.downstream = "mysql://root@127.0.0.1:1".into();
        config.collector_batch = Some(super::super::collector_batch::Spec {
            count: Some(7),
            bytes: Some(11),
        });
        let (_, mut control) = crate::worker::Control::new(config.upstream.clone());
        for count in [Some(0), Some(3), Some(8192), None] {
            control.configure(&config);
            assert!(control.collector_sql);
            assert_eq!(
                native_batch_limits(&control, Some(999)).await.unwrap(),
                Some(super::super::collector_batch::Limits::new(7, 11))
            );
            control.configure_redo_collector(count).unwrap();
            assert!(!control.collector_sql);
            assert_eq!(
                native_batch_limits(&control, Some(999)).await.unwrap(),
                count.map(|count| super::super::collector_batch::Limits::new(
                    i64::from(count),
                    64 << 20
                ))
            );
        }
    }
    #[tokio::test]
    async fn non_sql_native_batch_defaults_do_not_open_a_sql_connection_before_sink_initialization()
    {
        for uri in [
            "blackhole://",
            "kafka://localhost/topic?protocol=open-protocol",
            "pulsar://localhost/topic?protocol=canal-json",
            "file:///tmp/native-collector?protocol=csv",
        ] {
            let mut config = crate::worker::Config::from_env().unwrap();
            config.mq = Some(crate::mq::Spec::parse(uri, vec![]).unwrap());
            config.downstream = "mysql://root@127.0.0.1:1".into();
            let (_, mut control) = crate::worker::Control::new(config.upstream.clone());
            for (count, bytes, expected) in [
                (
                    Some(3),
                    None,
                    super::super::collector_batch::Limits::new(3, 0),
                ),
                (
                    None,
                    Some(256),
                    super::super::collector_batch::Limits::new(4096, 256),
                ),
                (
                    Some(0),
                    None,
                    super::super::collector_batch::Limits::new(0, 0),
                ),
            ] {
                config.collector_batch = Some(super::super::collector_batch::Spec { count, bytes });
                control.configure(&config);
                assert!(control.mq.is_none());
                assert_eq!(
                    native_batch_limits(&control, Some(32768)).await.unwrap(),
                    Some(expected),
                    "{uri}"
                );
            }
            config.collector_batch = None;
            control.configure(&config);
            assert_eq!(native_batch_limits(&control, None).await.unwrap(), None);
        }
    }
