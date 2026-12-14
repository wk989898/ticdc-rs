    use super::*;
    use serde_json::json;

    #[test]
    fn source_create_tables_keeps_quoted_semicolons_comments_and_unicode_spans() {
        let first = "-- comment ;\nCREATE TABLE `库;表` (`名` varchar(20) DEFAULT '值;尾', id int primary key) COMMENT='a;b';";
        let second =
            "/* ; */ CREATE TABLE b (id int primary key) /*T![auto_rand] AUTO_RANDOM_BASE=5 */";
        let job = json!({"query":format!(" ; {first}\n{second}; -- trailing ;\n"),
            "binlog":{"MultipleTableInfos":[{"id":5},{"id":9}]}});
        assert_eq!(source_query(&job, 5).unwrap(), first);
        assert_eq!(source_query(&job, 9).unwrap(), format!("{second};"));
        let mut unfinished = job.clone();
        unfinished["query"] = json!(format!("{first}\n{second}"));
        assert_eq!(source_query(&unfinished, 9).unwrap(), second);
        assert!(source_query(&job, 10).is_err());
        for query in [
            first.to_owned(),
            format!("{first}{second}; CREATE TABLE c(id int)"),
        ] {
            let mut malformed = job.clone();
            malformed["query"] = json!(query);
            assert!(source_query(&malformed, 5)
                .unwrap_err()
                .to_string()
                .contains("count mismatch"));
        }
    }
