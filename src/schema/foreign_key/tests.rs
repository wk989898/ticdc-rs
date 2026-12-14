    use super::*;
    use serde_json::json;

    #[test]
    fn metadata_keeps_composite_keys_identifiers_and_referential_actions() {
        let mut schema = json!({"fk_info":[{"state":5,"fk_name":{"O":"fk`key"},
            "cols":[{"O":"a"},{"O":"b"}],"ref_cols":[{"O":"c"},{"O":"d`e"}],
            "ref_schema":{"O":"other`db"},"ref_table":{"O":"parent"},"on_delete":2,"on_update":3}]});
        assert_eq!(definitions(&schema,"local").unwrap(), [
            "CONSTRAINT `fk``key` FOREIGN KEY (`a`,`b`) REFERENCES `other``db`.`parent` (`c`,`d``e`) ON DELETE CASCADE ON UPDATE SET NULL"]);
        schema["fk_info"][0]["ref_schema"]["O"] = json!("");
        assert!(definitions(&schema, "local").unwrap()[0].contains("REFERENCES `local`.`parent`"));
        schema["fk_info"][0]["on_update"] = json!(0);
        assert_eq!(definitions(&schema, "local").unwrap(), [
            "CONSTRAINT `fk``key` FOREIGN KEY (`a`,`b`) REFERENCES `local`.`parent` (`c`,`d``e`) ON DELETE CASCADE"]);
        schema["fk_info"][0]["on_delete"] = json!(0);
        schema["fk_info"][0]["on_update"] = json!(2);
        assert_eq!(definitions(&schema, "local").unwrap(), [
            "CONSTRAINT `fk``key` FOREIGN KEY (`a`,`b`) REFERENCES `local`.`parent` (`c`,`d``e`) ON UPDATE CASCADE"]);
        schema["fk_info"][0]["on_update"] = json!(0);
        assert_eq!(definitions(&schema, "local").unwrap(), [
            "CONSTRAINT `fk``key` FOREIGN KEY (`a`,`b`) REFERENCES `local`.`parent` (`c`,`d``e`)"]);
        schema["fk_info"][0]["on_delete"] = json!(1);
        schema["fk_info"][0]["on_update"] = json!(1);
        assert!(definitions(&schema, "local").unwrap()[0]
            .ends_with("ON DELETE RESTRICT ON UPDATE RESTRICT"));
        schema["fk_info"][0]["ref_cols"] = json!([]);
        assert!(definitions(&schema, "local").is_err());
        assert!(definitions(&json!({"fk_info":{}}), "local").is_err());
        assert!(definitions(&json!({}), "local").unwrap().is_empty());
        for (value, expected) in [
            None,
            Some("RESTRICT"),
            Some("CASCADE"),
            Some("SET NULL"),
            Some("NO ACTION"),
            Some("SET DEFAULT"),
        ]
        .iter()
        .enumerate()
        {
            assert_eq!(action(&json!(value)).unwrap(), *expected);
        }
        assert!(action(&json!(6)).is_err());
        assert_eq!(normalize_rule("NO ACTION"), normalize_rule("RESTRICT"));
    }
