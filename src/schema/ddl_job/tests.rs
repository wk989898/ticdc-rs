    #[test]
    fn multi_schema_subjobs_cannot_complete_or_duplicate_the_parent_job() {
        let fixture: serde_json::Value =
            serde_json::from_str(include_str!("../../../tests/fixtures/ddl-multi-schema-jobs.json"))
                .unwrap();
        let rows = fixture["rows"]
            .as_array()
            .unwrap()
            .iter()
            .map(|r| {
                (
                    r["id"].as_u64().unwrap(),
                    r["kind"].as_str().unwrap().to_owned(),
                    r["state"].as_str().unwrap().to_owned(),
                    r["query"].as_str().unwrap().to_owned(),
                )
            })
            .collect::<Vec<_>>();
        let query = rows[0].3.clone();
        assert_eq!(
            super::matching_job(&query, rows.clone(), None).unwrap(),
            Some((161, "synced".into()))
        );
        let mut running = rows.clone();
        running[0].2 = "running".into();
        assert_eq!(
            super::matching_job(&query, running, None).unwrap(),
            Some((161, "running".into()))
        );
        let mut ambiguous = rows;
        let mut different = ambiguous[0].clone();
        different.0 += 1;
        ambiguous.push(different);
        assert!(super::matching_job(&query, ambiguous, None).is_err());
    }

    #[test]
    fn downstream_index_waits_for_schema_sync_before_validation() {
        let query = "ALTER TABLE t ADD INDEX idx (v)";
        for allow_cancelled in [false, true] {
            for status in ["queueing", "running", "done"] {
                assert!(!super::job_synced(1, status, query, allow_cancelled).unwrap());
            }
            assert!(super::job_synced(1, "synced", query, allow_cancelled).unwrap());
            assert!(super::job_synced(1, "unknown", query, allow_cancelled).is_err());
        }
        assert!(super::job_synced(1, "rollback done", query, false).is_err());
        assert!(!super::job_synced(1, "rollback done", query, true).unwrap());
    }

    #[test]
    fn early_index_observation_requires_the_submitting_feed() {
        let query = "ALTER TABLE `t` ADD INDEX `idx` (`x`)";
        let tag = "/*ticdc-rs:owner*/ ";
        let rows = [
            (30, format!("/*ticdc-rs:other*/ {query}")),
            (31, query.into()),
            (32, format!("{tag}{query}")),
        ]
        .map(|(id, sql)| (id, "add index".to_owned(), "running".to_owned(), sql));
        assert_eq!(
            super::matching_job(query, rows[..2].to_vec(), Some(tag)).unwrap(),
            None,
        );
        assert_eq!(
            super::matching_job(query, rows.to_vec(), Some(tag)).unwrap(),
            Some((32, "running".to_owned())),
        );
    }

    #[test]
    fn job_query_identity_ignores_removed_comments_without_rewriting_literals() {
        let normalized = super::normalized;
        assert_eq!(
            normalized("/*ticdc-rs:feed*/ ALTER TABLE `x` ADD INDEX `n` (`n`)").unwrap(),
            normalized(" ALTER TABLE `x` ADD INDEX `n` (`n`)").unwrap()
        );
        assert_ne!(
            normalized("ALTER TABLE x SET COMMENT='a b'").unwrap(),
            normalized("ALTER TABLE x SET COMMENT='ab'").unwrap()
        );
    }
