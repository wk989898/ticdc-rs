    use super::*;
    use crate::{cdcpb::event::Row, codec::Table};

    pub(super) fn weak_row(handle: u64) -> Record {
        let schema = serde_json::from_str(include_str!(
            "../../../../tests/fixtures/force-keyless-schema.json"
        ))
        .unwrap();
        let table = Table::from_value_mode(&schema, "test", "weak", true).unwrap();
        let mut key = table.prefix.clone();
        key.extend_from_slice(&(handle ^ (1 << 63)).to_be_bytes());
        Record::row(
            &table,
            &Row {
                key,
                value: vec![0],
                start_ts: 10,
                commit_ts: 20,
                op_type: 1,
                ..Default::default()
            },
            None,
        )
        .unwrap()
        .unwrap()
    }

    #[test]
    fn merge_preserves_distinct_delete_and_insert_receipts_for_identical_weak_rows() {
        let left = weak_row(10);
        let right = weak_row(20);
        assert_eq!(
            left.extension().unwrap().unwrap().values,
            right.extension().unwrap().unwrap().values
        );
        let whole = root_shape(&left).unwrap().span.unwrap();
        let boundary = crate::codec::comparable(
            right
                .extension()
                .unwrap()
                .unwrap()
                .source_key
                .as_ref()
                .unwrap(),
        );
        let deleted = Progress {
            span: Some(Span {
                end: boundary.clone(),
                ..whole.clone()
            }),
            done: 19,
            deleted: 20,
        };
        let inserted = Progress {
            span: Some(Span {
                start: boundary,
                ..whole
            }),
            done: 20,
            deleted: 20,
        };
        assert!(deleted.covers(&left, Phase::Delete).unwrap());
        assert!(!deleted.covers(&left, Phase::Insert).unwrap());
        assert!(!deleted.covers(&right, Phase::Delete).unwrap());
        assert!(inserted.covers(&right, Phase::Delete).unwrap());
        assert!(inserted.covers(&right, Phase::Insert).unwrap());
        assert!(!inserted.covers(&left, Phase::Insert).unwrap());
    }

    #[test]
    fn split_reuses_completed_geometry_but_does_not_cover_legacy_records() {
        let record = weak_row(10);
        let whole = root_shape(&record).unwrap();
        let receipt = Progress {
            span: whole.span.clone(),
            done: 20,
            deleted: 20,
        };
        assert!(receipt.covers(&record, Phase::Insert).unwrap());
        let ext = record.extension().unwrap().unwrap();
        let table =
            Table::from_value_mode(ext.schema.as_ref().unwrap(), "test", "weak", true).unwrap();
        let legacy = Record::from_values(
            &table,
            10,
            20,
            table.id,
            ext.values.as_deref(),
            None,
            None,
            None,
            None,
        )
        .unwrap();
        assert!(!receipt.covers(&legacy, Phase::Insert).unwrap());
        let legacy_receipt = Progress {
            span: None,
            done: 20,
            deleted: 20,
        };
        assert!(legacy_receipt.covers(&legacy, Phase::Insert).unwrap());
        assert!(!legacy_receipt.covers(&record, Phase::Insert).unwrap());
        assert!(whole.accepts(&record).unwrap());
        assert!(!whole.accepts(&legacy).unwrap());
    }

    fn old_covered(saved: &[Progress], record: &Record, phase: Phase) -> Result<bool> {
        for progress in saved {
            if progress.covers(record, phase)? {
                return Ok(true);
            }
        }
        Ok(false)
    }

    fn same_coverage(saved: &[Progress], record: &Record, phase: Phase) {
        let old = old_covered(saved, record, phase).map_err(|error| format!("{error:#}"));
        let new = covered(saved, record, phase).map_err(|error| format!("{error:#}"));
        assert_eq!(old, new);
    }

    #[test]
    fn receipt_scans_preserve_split_merge_legacy_and_phase_boundaries_in_every_order() {
        let left = weak_row(10);
        let right = weak_row(20);
        let whole = root_shape(&left).unwrap().span.unwrap();
        let extension = left.extension().unwrap().unwrap();
        let table =
            Table::from_value_mode(extension.schema.as_ref().unwrap(), "test", "weak", true)
                .unwrap();
        let legacy = Record::from_values(
            &table,
            10,
            20,
            table.id,
            extension.values.as_deref(),
            None,
            None,
            None,
            None,
        )
        .unwrap();
        let mut native = legacy.clone();
        if let super::super::msgpack::Value::Map(fields) = &mut native.value {
            fields.retain(|(key, _)| !matches!(key, super::super::msgpack::Value::String(name) if name == "_ticdc_rs"));
        }
        let boundary = crate::codec::comparable(
            right
                .extension()
                .unwrap()
                .unwrap()
                .source_key
                .as_ref()
                .unwrap(),
        );
        let geometries = [
            None,
            Some(whole.clone()),
            Some(Span {
                end: boundary.clone(),
                ..whole.clone()
            }),
            Some(Span {
                start: boundary,
                ..whole
            }),
        ];
        let receipts: Vec<_> = geometries
            .into_iter()
            .flat_map(|span| {
                [(0, 0), (19, 20), (20, 20), (21, 21)]
                    .into_iter()
                    .map(move |(done, deleted)| Progress {
                        span: span.clone(),
                        done,
                        deleted,
                    })
            })
            .collect();
        for record in [&left, &right, &legacy, &native] {
            for phase in [Phase::Delete, Phase::Insert] {
                same_coverage(&[], record, phase);
                for first in &receipts {
                    same_coverage(std::slice::from_ref(first), record, phase);
                    for second in &receipts {
                        same_coverage(&[first.clone(), second.clone()], record, phase);
                    }
                }
            }
        }
    }

    #[test]
    fn receipt_scans_still_validate_source_keys_even_when_receipts_are_older() {
        use super::super::msgpack::Value as M;
        let record = weak_row(10);
        let saved = [Progress {
            span: root_shape(&record).unwrap().span,
            done: 0,
            deleted: 0,
        }];
        let mut wrong = record.extension().unwrap().unwrap();
        let key = wrong.source_key.as_mut().unwrap();
        key[1..9].copy_from_slice(
            &((saved[0].span.as_ref().unwrap().table_id as u64 + 1) ^ (1 << 63)).to_be_bytes(),
        );
        let mut bad = record.clone();
        let M::Map(fields) = &mut bad.value else {
            panic!("expected map")
        };
        fields
            .iter_mut()
            .find(|(key, _)| matches!(key,M::String(name)if name=="_ticdc_rs"))
            .unwrap()
            .1 = M::String(serde_json::to_string(&wrong).unwrap());
        let malformed = Record {
            value: M::map([("_ticdc_rs", M::String("{".into()))]),
        };
        for bad in [&bad, &malformed] {
            for phase in [Phase::Delete, Phase::Insert] {
                same_coverage(&saved, bad, phase);
                assert!(covered(&saved, bad, phase).is_err());
                same_coverage(&[], bad, phase);
                assert!(!covered(&[], bad, phase).unwrap());
            }
        }
    }

    #[test]
    fn receipt_scans_keep_timestamp_errors_conditional_on_matching_geometry() {
        use super::super::msgpack::Value as M;
        let invalid = Record {
            value: M::map([
                ("type", M::UInt(1)),
                (
                    "row",
                    M::map([("row", M::map([("commit-ts", M::String("invalid".into()))]))]),
                ),
            ]),
        };
        let keyed = Progress {
            span: root_shape(&weak_row(10)).unwrap().span,
            done: 20,
            deleted: 20,
        };
        let legacy = Progress {
            span: None,
            done: 20,
            deleted: 20,
        };
        for phase in [Phase::Delete, Phase::Insert] {
            same_coverage(std::slice::from_ref(&keyed), &invalid, phase);
            assert!(!covered(std::slice::from_ref(&keyed), &invalid, phase).unwrap());
            same_coverage(std::slice::from_ref(&legacy), &invalid, phase);
            assert!(covered(std::slice::from_ref(&legacy), &invalid, phase).is_err());
        }
    }

    #[test]
    fn native_packets_reject_truncation_and_invalid_lengths() {
        let record = weak_row(10);
        let mut body = 1_i64.to_be_bytes().to_vec();
        body.extend(record.encode().unwrap());
        let mut bytes = Vec::new();
        packet(&mut bytes, &body).unwrap();
        let read = next_packet(&mut bytes.as_slice()).unwrap().unwrap();
        assert_eq!(
            decode(&read).unwrap().1.encode().unwrap(),
            record.encode().unwrap()
        );
        for length in [1, 3, bytes.len() - 1] {
            assert!(next_packet(&mut &bytes[..length]).is_err());
        }
        assert!(next_packet(&mut &[0, 0, 0, 0][..]).is_err());
        assert!(next_packet(&mut &((FRAME_LIMIT + 1) as u32).to_be_bytes()[..]).is_err());
        assert!(next_packet(&mut &[][..]).unwrap().is_none());
    }
