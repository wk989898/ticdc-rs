    use super::*;

    #[test]
    fn flashback_database_preserves_sql_and_uses_the_schema_creation_barrier() {
        let mut tables = crate::open::decoder::Tables::default();
        for sql in ["FLASHBACK DATABASE d", "flashback schema old_db to new_db;"] {
            let (kind, query) = parse_query(sql).unwrap();
            assert_eq!(kind, 63);
            assert_eq!(query.trim_end_matches(';'), sql.trim_end_matches(';'));
            let (blocked, previous) = tables.ddl("d", "", kind, &query).unwrap();
            assert!(blocked.table_ids.is_empty());
            assert_eq!(blocked.influence, crate::open::decoder::Influence::Normal);
            assert!(previous.is_none());
        }
        assert_eq!(parse("FLASHBACK TABLE d.t TO old_t").unwrap(), 25);
        assert!(parse("FLASHBACK DATABASE").is_err());
        assert!(parse("FLASHBACK DATABASE d TO").is_err());
        assert!(parse("FLASHBACK DATABASE d; DROP TABLE t").is_err());
    }

    #[test]
    fn native_ddl_classifier_preserves_all_actions_and_rejections() {
        let matrix: serde_json::Value = serde_json::from_str(include_str!(
            "../../../../../tests/fixtures/canal-DDL-extended-native.json"
        ))
        .unwrap();
        let mut errors = Vec::new();
        let mut successes = 0;
        let mut rejected = 0;
        for row in matrix["records"].as_array().unwrap() {
            let sql = row["input"]["sql"].as_str().unwrap();
            match (parse(sql), row["action"].as_u64()) {
                (Ok(actual), Some(expected)) if actual == expected => successes += 1,
                (Err(_), None) => rejected += 1,
                (actual, expected) => errors.push(format!(
                    "{} {sql:?}: actual={actual:?}; native={expected:?}",
                    row["input"]["label"]
                )),
            }
        }
        assert!(errors.is_empty(), "{}", errors.join("\n"));
        assert_eq!((successes, rejected), (281, 52));
        println!("CANAL_NATIVE_DDL_CLASSIFIER 333 cases;281 actions;52 rejections;39 action types");
    }

#[test]
fn classify_tidb_handle_options_without_rewriting_replay_sql() {
    for sql in [
        "CREATE TABLE t (id BIGINT AUTO_RANDOM, data INT, PRIMARY KEY(id) CLUSTERED)",
        "CREATE TABLE t (id BIGINT UNSIGNED AUTO_RANDOM(5, 54) PRIMARY KEY CLUSTERED)",
        "CREATE TABLE t (`auto_random` BIGINT, PRIMARY KEY(`auto_random`) NONCLUSTERED)",
    ] {
        assert_eq!(parse_query(sql).unwrap(), (3, sql.to_owned()));
    }
    assert!(parse("CREATE TABLE t (id BIGINT AUTO_RANDOM(bad))").is_err());
    assert!(parse("CREATE TABLE t (id BIGINT AUTO_RANDOM); DROP TABLE t").is_err());
}

#[test]
fn classify_tidb_placement_and_ttl_options_in_create_table() {
    for sql in [
        "CREATE TABLE t (id BIGINT PRIMARY KEY) PLACEMENT POLICY=placement1",
        "CREATE TABLE t (id BIGINT PRIMARY KEY) /*T![placement] PLACEMENT POLICY=`p` */",
        "CREATE TABLE `d`.`t` (`id` bigint NOT NULL AUTO_INCREMENT,`t` datetime(0) NULL,PRIMARY KEY (`id`) /*T![clustered_index] CLUSTERED */) ENGINE=InnoDB DEFAULT CHARSET=`utf8mb4` COLLATE=`utf8mb4_bin` COMMENT='' /*T![ttl] TTL=`t` + INTERVAL 1 DAY */ /*T![ttl] TTL_ENABLE='OFF' */ /*T![ttl] TTL_JOB_INTERVAL='1h' */",
    ] {
        assert_eq!(parse_query(sql).unwrap(), (3, expand(sql, 0).unwrap()));
    }
    assert!(parse("CREATE TABLE t (id BIGINT) PLACEMENT POLICY=").is_err());
    assert!(parse("CREATE TABLE t (id INT) TTL=").is_err());
}

#[test]
fn classify_partial_indexes_without_losing_predicates() {
    for (action, sql) in [
        (
            3,
            "CREATE TABLE t (a INT, KEY ix(a) WHERE a IN (1, 2), b INT)",
        ),
        (7, "CREATE INDEX ix ON t (a) WHERE b > 100"),
        (7, "ALTER TABLE t ADD INDEX ix(a) WHERE b > 100"),
        (61, "ALTER TABLE t ADD KEY ix(a) WHERE b > 100, ADD c INT"),
    ] {
        assert_eq!(parse_query(sql).unwrap(), (action, sql.to_owned()));
    }
    assert!(parse("CREATE TABLE t (a INT, KEY ix(a) WHERE)").is_err());
    assert!(parse("ALTER TABLE t ADD INDEX ix(a) WHERE b >").is_err());
}
