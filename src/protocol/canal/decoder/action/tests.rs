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
