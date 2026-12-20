    use super::*;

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
