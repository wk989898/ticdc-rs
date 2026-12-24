    use super::*;
    #[test]
    fn native_ddl_allowlist_adds_recover_schema_to_the_pinned_actions() {
        let native: serde_json::Value =
            serde_json::from_str(include_str!("../../../tests/fixtures/ddl-attributes-native.json"))
                .unwrap();
        let actions = native["actions"].as_array().unwrap();
        assert_eq!(actions.len(), 256);
        for (i, action) in actions.iter().enumerate() {
            assert_eq!(action["kind"].as_u64().unwrap(), i as u64);
            // TiCDC e1f7e819 registers ActionRecoverSchema after the pinned fixture.
            let allowed = action["allowed"].as_bool().unwrap() || i == 63;
            assert_eq!(ddl_allowed(i as u64), allowed, "{action}");
        }
    }
    #[test]
    fn wildcard_classes_and_regex_flags_follow_tidb_semantics() {
        let make = |rule: &str| {
            Spec {
                rules: vec![rule.into()],
                case_sensitive: true,
            }
            .compile()
            .unwrap()
        };
        let classes = make("db.[a&&b]");
        for table in ["a", "&", "b"] {
            assert!(classes.matches("db", table));
        }
        assert!(make(r"db.[\]]").matches("db", "]"));
        assert!(!make("db./a.b/").matches("db", "a\nb"));
        assert!(make("db.a?b").matches("db", "a\nb"));
        assert!(make("db./(?s)a.b/").matches("db", "a\nb"));
        for rule in [r"db.\n", "db.a-b", "db.a#comment", "db.a b", "! db.t"] {
            assert!(
                Spec {
                    rules: vec![rule.into()],
                    case_sensitive: true
                }
                .compile()
                .is_err(),
                "{rule}"
            );
        }
    }
    #[test]
    fn ordered_rules_quoted_names_regex_unicode_and_case() {
        let filter = Spec {
            rules: vec![
                "*.*".into(),
                "!test.tmp*".into(),
                "test.tmp_keep".into(),
                "!other.[!0-9]*".into(),
                "`a.b`.\"c*d\"".into(),
                "/^数据库$/.表?".into(),
            ],
            case_sensitive: true,
        }
        .compile()
        .unwrap();
        for (db, t, expected) in [
            ("test", "tmp", false),
            ("test", "tmp_keep", true),
            ("TEST", "tmp", true),
            ("other", "abc", false),
            ("other", "1abc", true),
            ("a.b", "c*d", true),
            ("数据库", "表一", true),
            ("mysql", "user", false),
        ] {
            assert_eq!(filter.matches(db, t), expected, "{db}.{t}");
        }
        let f = Spec {
            rules: vec!["`Ä`./^Foo$/".into()],
            case_sensitive: false,
        }
        .compile()
        .unwrap();
        assert!(f.matches("ä", "foo"));
        for rule in [
            "test",
            "test.",
            "a./[bad/",
            "a.[",
            "@file",
            "a.b garbage",
            "a.``",
        ] {
            assert!(
                Spec {
                    rules: vec![rule.into()],
                    case_sensitive: true
                }
                .compile()
                .is_err(),
                "{rule}"
            );
        }
    }
