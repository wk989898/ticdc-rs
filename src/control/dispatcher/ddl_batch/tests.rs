    use super::*;

    #[test]
    fn mq_participants_allow_block_and_pass_without_admitting_range_rows() {
        let mut operation = headers().remove(0).operation;
        for uri in [
            "kafka://localhost/topic?protocol=open-protocol",
            "pulsar://localhost/topic?protocol=canal-json",
            "file:///tmp/mq-ddl-participant?protocol=canal-json&enable-tidb-extension=true",
        ] {
            let sink = crate::mq::Spec::parse(uri, vec![]).unwrap();
            for block in [Some(false), Some(true), None] {
                if let Operation::Span { block: action, .. } = &mut operation { *action = block; }
                assert_eq!(operation.permits_span_sink(Some(&sink), "mysql://metadata"), block.is_some());
                assert!(operation.permits_span_sink(None, "mysql://target"));
            }
        }
        let blackhole = crate::mq::Spec::parse("blackhole://", vec![]).unwrap();
        assert!(!operation.permits_span_sink(Some(&blackhole), "mysql://metadata"));
        assert!(!operation.permits_span_sink(None, "file:///tmp/invalid-target"));
    }

    fn headers() -> Vec<Header> {
        (0..3)
            .map(|n| Header {
                ordered_digest: None,
                feed: "7:managed:c:f".into(),
                revision: 10 + n,
                checkpoint: 99,
                after: Some(99),
                ts: 100,
                catalog: Catalog {
                    catalog_version: 1,
                    table_route: Default::default(),
                    filter: crate::filter::Spec {
                        rules: vec!["*.*".into()],
                        case_sensitive: true,
                    },
                    force_replicate: false,
                    next_key: 1,
                    tables: vec![],
                    views: vec![],
                }
                .into(),
                jobs: json!({}),
                operation: Operation::Span {
                    route: crate::span_sink::Route {
                        table: 1,
                        replica: format!("part{n}"),
                        span: crate::source::Span {
                            table_id: 1,
                            start: vec![n as u8],
                            end: vec![n as u8 + 1],
                        },
                        capture: "capture".into(),
                        layout_revision: 5,
                        catalog_revision: 6,
                        hint_revision: Some(7),
                    },
                    memory: 4096,
                    block: Some(true),
                },
            })
            .collect()
    }
    #[test]
    fn cohort_rejects_mixed_context_duplicate_actions_and_non_participants() {
        assert!(validate(&headers()).unwrap());
        for field in ["feed", "ts", "checkpoint", "after", "jobs"] {
            let mut value = serde_json::to_value(headers()).unwrap();
            value[1][field] = match field {
                "feed" => json!("7:managed:c:other"),
                "jobs" => json!({"changed":true}),
                _ => json!(1),
            };
            assert!(
                validate(&serde_json::from_value::<Vec<Header>>(value).unwrap()).is_err(),
                "{field}"
            );
        }
        for mutation in [0, 1, 2, 3, 4] {
            let mut members = headers();
            match mutation {
                0 => members[1].operation = members[0].operation.clone(),
                1 => members[1].operation = Operation::Rows,
                2 => {
                    if let Operation::Span { block, .. } = &mut members[1].operation {
                        *block = Some(false);
                    }
                }
                3 => {
                    if let Operation::Span { route, .. } = &mut members[1].operation {
                        route.layout_revision += 1;
                    }
                }
                _ => {
                    if let Operation::Span { route, .. } = &mut members[1].operation {
                        route.capture = "other".into();
                    }
                }
            }
            assert!(validate(&members).is_err(), "mutation {mutation}");
        }
        assert!(validate(&[]).is_err());
        let mut large = headers();
        for _ in 0..3 {
            large.extend(headers());
        }
        assert!(validate(&large).is_err());
    }

    #[tokio::test]
    async fn cohort_requires_empty_terminal_and_eof_before_preparing_any_member() {
        let header = encode(&serde_json::to_vec(&headers()).unwrap())
            .unwrap()
            .to_vec();
        let end = encode(&[]).unwrap().to_vec();
        let decode = |parts: Vec<Vec<u8>>| {
            receive(tokio_stream::iter(
                parts
                    .into_iter()
                    .map(|p| Ok::<Bytes, std::io::Error>(p.into())),
            ))
        };
        assert!(decode(vec![header.clone(), end.clone()]).await.is_ok());
        assert!(decode(vec![header.clone()]).await.is_err());
        assert!(decode(vec![header.clone(), vec![0, 0, 0]]).await.is_err());
        assert!(decode(vec![
            header.clone(),
            encode(b"rows").unwrap().to_vec(),
            end.clone()
        ])
        .await
        .is_err());
        assert!(decode(vec![header.clone(), end.clone(), vec![1]])
            .await
            .is_err());
        assert!(decode(vec![header, end.clone(), end]).await.is_err());
        let oversized = ((MAX_HEADER + 1) as u32).to_be_bytes().to_vec();
        assert!(decode(vec![oversized]).await.is_err());
    }
