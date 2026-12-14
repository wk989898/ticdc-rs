    use super::*;

    #[test]
    fn progress_catalog_validates_absent_members_without_selecting_their_ids() {
        let p = packet();
        let job: Value =
            serde_json::from_str(include_str!("../../../../tests/fixtures/add-column-job.json")).unwrap();
        let schema = job["binlog"]["TableInfo"].clone();
        let id = schema["id"].as_i64().unwrap();
        let mut value = serde_json::to_value(&p.catalog).unwrap();
        value["tables"] = json!([
            {"key":1,"schema":{"absent":true,"db_name":"old","table_name":"dropped"}},
            {"key":2,"schema":schema},
            {"key":3,"schema":{"absent":true,"id":999,"db_name":"old","table_name":"removed","force_replicate":true}}
        ]);
        let catalog: Catalog = serde_json::from_value(value).unwrap();
        let before = serde_json::to_value(&catalog).unwrap();
        let decoded = catalog.tables().unwrap();
        assert_eq!(
            decoded.iter().map(|t| t.id).collect::<Vec<_>>(),
            vec![0, id, 0]
        );
        let selected = progress_catalog(&catalog, [id]).unwrap();
        assert_eq!(selected.tables.len(), 1);
        assert_eq!(selected.tables[0].key, 2);
        assert_eq!(
            selected.tables().unwrap()[0].fingerprint,
            decoded[1].fingerprint
        );
        assert_eq!(serde_json::to_value(&catalog).unwrap(), before);
        assert!(progress_catalog(&catalog, [999]).is_err());
        assert!(progress_catalog(&catalog, [id, 999]).is_err());
        // An absent marker does not bypass the decoder's metadata checks.
        let mut invalid = catalog.clone();
        invalid.tables[0].schema["ticdc_rs_target_fk_info"] = json!([]);
        assert!(invalid.tables().is_err());
        assert!(progress_catalog(&invalid, [id]).is_err());
        let mut invalid = catalog.clone();
        invalid.tables[0].schema["absent"] = json!(false);
        assert!(progress_catalog(&invalid, [id]).is_err());
    }

    #[test]
    fn progress_catalog_preserves_logical_partition_metadata_and_wire_fences() {
        let mut p = packet();
        let job: Value =
            serde_json::from_str(include_str!("../../../../tests/fixtures/add-column-job.json")).unwrap();
        let mut schema = job["binlog"]["TableInfo"].clone();
        schema["id"] = json!(1);
        schema["db_name"] = json!("wire_test");
        schema["table_name"] = json!("partitioned");
        schema["partition"] = json!({"enable":true,"type":2,"expr":"id","definitions":[
            {"id":101,"name":{"O":"p0"}}, {"id":102,"name":{"O":"p1"}}
        ]});
        let mut other = schema.clone();
        other["id"] = json!(2);
        other["table_name"] = json!("unrelated");
        other["partition"] = Value::Null;
        let mut value = serde_json::to_value(&p.catalog).unwrap();
        value["tables"] = json!([
            {"key":8,"schema":other},
            {"key":9,"schema":schema,"deferred_validation":true,"filtered_data":true}
        ]);
        value["catalog_version"] = json!(2);
        value["force_replicate"] = json!(true);
        value["next_key"] = json!(42);
        value["filter"] = json!({"rules":["wire_test.*"],"case_sensitive":false});
        value["table_route"] = json!({"case_sensitive":true,"rules":[
            {"matcher":["wire_test.*"],"target-schema":"target"}
        ]});
        value["views"] = json!([{"id":99,"name":{"O":"v"}}]);
        p.catalog = serde_json::from_value(value.clone()).unwrap();
        let value = serde_json::to_value(&p.catalog).unwrap();
        // Repeated ranges of one logical table use distinct physical IDs.
        p.members.truncate(2);
        for (member, physical) in p.members.iter_mut().zip([101, 102]) {
            member.route.span.table_id = physical;
        }
        let full_table = p.catalog.tables[1].table().unwrap();
        assert_eq!(full_table.physical, vec![101, 102]);
        let selected =
            progress_catalog(&p.catalog, p.members.iter().map(|m| m.route.table)).unwrap();
        let mut expected = value.clone();
        expected["tables"] = json!([value["tables"][1].clone()]);
        assert_eq!(serde_json::to_value(&selected).unwrap(), expected);
        assert_eq!(
            selected.tables().unwrap()[0].fingerprint,
            full_table.fingerprint
        );
        assert_eq!(serde_json::to_value(&p.catalog).unwrap(), value);
        p.catalog = selected;
        let received: Packet = serde_json::from_slice(&serde_json::to_vec(&p).unwrap()).unwrap();
        received.validate().unwrap();
        let headers = received.headers();
        assert_eq!(headers.len(), 2);
        for (header, member) in headers.iter().zip(&p.members) {
            assert_eq!(serde_json::to_value(&header.catalog).unwrap(), expected);
            assert_eq!(header.revision, member.revision);
            assert_eq!(header.ts, member.ts);
            assert_eq!(header.after, Some(member.after));
            let Operation::Span { route, .. } = &header.operation else {
                panic!("not a span")
            };
            assert_eq!(route, &member.route);
            assert!(header.catalog.tables().unwrap()[0]
                .physical
                .contains(&route.span.table_id));
        }
    }

    #[test]
    fn progress_catalog_rejects_missing_or_invalid_logical_selections() {
        let p = packet();
        for ids in [
            vec![],
            vec![0],
            vec![-1],
            vec![1],
            (1..=MAX_PROGRESS_BATCH as i64 + 1).collect(),
        ] {
            assert!(progress_catalog(&p.catalog, ids).is_err());
        }
        let job: Value =
            serde_json::from_str(include_str!("../../../../tests/fixtures/add-column-job.json")).unwrap();
        let mut value = serde_json::to_value(&p.catalog).unwrap();
        value["tables"] = json!([{"key":1,"schema":job["binlog"]["TableInfo"]}]);
        let catalog: Catalog = serde_json::from_value(value).unwrap();
        let id = job["binlog"]["TableInfo"]["id"].as_i64().unwrap();
        assert!(progress_catalog(&catalog, [id]).is_ok());
        assert!(progress_catalog(&catalog, [id, id + 1]).is_err());
        assert!(progress_catalog(&catalog, [id + 1]).is_err());
    }

    fn packet() -> Packet {
        Packet {
            feed: "7:managed:c:f".into(),
            checkpoint: 10,
            memory: 4096,
            catalog: Catalog {
                catalog_version: 1,
                filter: crate::filter::Spec {
                    rules: vec!["*.*".into()],
                    case_sensitive: true,
                },
                table_route: Default::default(),
                force_replicate: false,
                next_key: 1,
                tables: vec![],
                views: vec![],
            },
            jobs: json!({}),
            members: (0..3)
                .map(|n| Member {
                    route: crate::span_sink::Route {
                        table: 1,
                        replica: format!("part{n}"),
                        capture: "capture".into(),
                        span: crate::source::Span {
                            table_id: 1,
                            start: vec![n],
                            end: vec![n + 1],
                        },
                        layout_revision: 5,
                        catalog_revision: 6,
                        hint_revision: Some(0),
                    },
                    revision: 50,
                    after: 10 + u64::from(n),
                    ts: 20 + u64::from(n),
                })
                .collect(),
        }
    }

    #[test]
    fn shared_catalog_preserves_legacy_headers_and_request_isolation() {
        let mut packet = packet();
        let job: Value =
            serde_json::from_str(include_str!("../../../../tests/fixtures/add-column-job.json")).unwrap();
        let mut schema = job["binlog"]["TableInfo"].clone();
        schema["db_name"] = json!("wire_test");
        schema["table_name"] = json!("t");
        let mut value = serde_json::to_value(&packet.catalog).unwrap();
        value["tables"] = json!([{"key":1,"schema":schema}]);
        packet.catalog = serde_json::from_value(value).unwrap();
        assert_eq!(packet.catalog.tables().unwrap().len(), 1);
        let plain = serde_json::to_value(&packet.catalog).unwrap();
        let headers = packet.headers();
        let legacy = serde_json::to_value(&headers[0]).unwrap();
        assert_eq!(legacy["catalog"], plain);
        let received: Header = serde_json::from_value(legacy.clone()).unwrap();
        assert_eq!(serde_json::to_value(&received).unwrap(), legacy);
        assert_eq!(received.catalog.tables().unwrap().len(), 1);
        // A later request's catalog edits cannot change any retained header.
        packet.catalog.force_replicate = true;
        packet.catalog.filter.rules = vec!["different.*".into()];
        for header in &headers {
            assert_eq!(serde_json::to_value(&header.catalog).unwrap(), plain);
        }
        assert_ne!(
            serde_json::to_value(&packet.headers()[0].catalog).unwrap(),
            plain
        );
        let mut invalid = legacy;
        invalid["catalog"]["unexpected_field"] = json!(true);
        assert!(serde_json::from_value::<Header>(invalid).is_err());
    }

    #[test]
    fn shared_revision_replies_require_every_distinct_role_and_its_own_frontier() {
        let p = packet();
        p.validate().unwrap();
        let reply = json!({"members":p.headers().iter().rev().map(|h|json!({"role":lane_key(&h.feed,&h.operation),"revision":h.revision,"checkpoint":h.ts,"rows":0,"bytes":0})).collect::<Vec<_>>()});
        acknowledgements(&p, &reply).unwrap();
        for field in ["role", "revision", "checkpoint", "rows", "bytes"] {
            let mut wrong = reply.clone();
            wrong["members"][0][field] = if field == "role" {
                reply["members"][1][field].clone()
            } else {
                json!(999)
            };
            assert!(acknowledgements(&p, &wrong).is_err(), "{field}");
        }
        let mut wrong = reply.clone();
        wrong["members"].as_array_mut().unwrap().pop();
        assert!(acknowledgements(&p, &wrong).is_err());
        let mut duplicate = reply.clone();
        duplicate["members"][0] = duplicate["members"][1].clone();
        assert!(acknowledgements(&p, &duplicate).is_err());
        for mutation in 0..10 {
            let mut p = packet();
            match mutation {
                0 => p.members[1] = p.members[0].clone(),
                1 => p.members[1].route.capture = "other".into(),
                2 => p.members[1].route.layout_revision += 1,
                3 => p.members[1].route.catalog_revision += 1,
                4 => p.members[1].after = p.checkpoint - 1,
                5 => p.members[1].ts = p.members[1].after,
                6 => p.members[1].revision = 0,
                7 => p.members[1].route.span.end = p.members[1].route.span.start.clone(),
                8 => p.members.clear(),
                _ => p.members = vec![p.members[0].clone(); MAX_PROGRESS_BATCH + 1],
            }
            assert!(p.validate().is_err(), "mutation {mutation}");
        }
    }

    #[tokio::test]
    async fn progress_rejects_data_incomplete_frames_trailing_bytes_and_oversized_headers() {
        let header = encode(&serde_json::to_vec(&packet()).unwrap())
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
        for parts in [
            vec![header.clone()],
            vec![header.clone(), vec![0, 0, 0]],
            vec![
                header.clone(),
                encode(b"rows").unwrap().to_vec(),
                end.clone(),
            ],
            vec![header.clone(), end.clone(), vec![1]],
            vec![header, end.clone(), end],
            vec![((MAX_HEADER + 1) as u32).to_be_bytes().to_vec()],
        ] {
            assert!(decode(parts).await.is_err());
        }
        let mut forbidden = serde_json::to_value(packet()).unwrap();
        forbidden["members"][0]["operation"] = json!({"kind":"rows"});
        assert!(serde_json::from_value::<Packet>(forbidden).is_err());
    }

    #[tokio::test]
    async fn empty_proof_checks_each_retained_range_and_exclusive_after_boundary() {
        let directory =
            std::env::temp_dir().join(format!("ticdc-rs-empty-proof-{}", uuid::Uuid::new_v4()));
        let mut input = crate::pipeline::Pipeline::new(
            [],
            10,
            "empty-proof",
            &directory,
            Default::default(),
            Arc::default(),
        )
        .await
        .unwrap();
        input
            .store
            .received(&crate::cdcpb::event::Row {
                start_ts: 11,
                commit_ts: 12,
                key: vec![1, 1],
                value: vec![3],
                ..Default::default()
            })
            .await
            .unwrap();
        let p = packet();
        let empty = (p.members[0].route.clone(), 10, 20);
        let nonempty = (p.members[1].route.clone(), 10, 20);
        prove_empty(&mut input, std::slice::from_ref(&empty))
            .await
            .unwrap();
        assert!(prove_empty(&mut input, &[empty.clone(), nonempty.clone()])
            .await
            .is_err());
        prove_empty(&mut input, &[(nonempty.0.clone(), 12, 20)])
            .await
            .unwrap();
        prove_empty(&mut input, &[(nonempty.0.clone(), 10, 11)])
            .await
            .unwrap();
        assert!(prove_empty(&mut input, &[(nonempty.0, 9, 20)])
            .await
            .is_err());
        assert!(prove_empty(&mut input, &[]).await.is_err());
        // Proofs never consume pending data or acknowledge a source prefix.
        assert_eq!(input.checkpoint, 10);
        assert_eq!(input.store.batch(12, &[], None).await.unwrap().len(), 1);
        drop(input);
        std::fs::remove_dir_all(directory).unwrap();
    }
