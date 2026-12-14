    use super::*;
    fn wire() -> Wire {
        (Some("InnoDB".into()), "8.0.11-TiDB-v8.5.8".into(),
            r#"[[2,"pmax","RANGE","id","MAXVALUE"],[1,"p0","RANGE","id","10"]]"#.into(),
            r#"[[2,"é","varchar","varchar(20)","YES",20,null,null,null,"","utf8mb4","utf8mb4_bin"],[1,"id","bigint","bigint unsigned","NO",null,20,0,null,"",null,null]]"#.into(),
            r#"[["idx",1,1,"é",18446744073709551615,null,"NO"]]"#.into(),
            r#"[["fk",1,"id","é","parent","id","CASCADE","RESTRICT"]]"#.into())
    }
    #[test]
    fn snapshot_orders_rows_and_preserves_null_unsigned_and_unicode() {
        let (version, value) = decode(wire(), true).unwrap();
        assert_eq!(version, "8.0.11-TiDB-v8.5.8");
        assert_eq!(value.partitions[0].0, "p0");
        assert_eq!(value.columns[0].name, "id");
        assert_eq!(value.columns[0].char_length, None);
        assert_eq!(value.columns[0].precision, Some(20));
        assert_eq!(value.columns[1].name, "é");
        assert_eq!(value.columns[1].collation.as_deref(), Some("utf8mb4_bin"));
        assert_eq!(value.indexes[0].4, Some(u64::MAX));
        assert_eq!(value.indexes[0].6.as_deref(), Some("NO"));
        assert_eq!(value.foreign_keys[0].3, "é");
    }
    #[test]
    fn invalid_snapshot_fields_reject_partial_metadata() {
        let mut row = wire();
        row.3 = r#"[[1,"id","int","int","NO",null,10]]"#.into();
        assert!(decode(row, true).is_err());
        let mut row = wire();
        row.2 = r#"[[null,"p0","RANGE","id","10"]]"#.into();
        assert!(decode(row, true).is_err());
        let mut row = wire();
        row.4 = r#"[["idx",false,1,"id",null,null,"YES"]]"#.into();
        assert!(decode(row, true).is_err());
        let mut row = wire();
        row.5 = "invalid JSON".into();
        assert!(decode(row, true).is_err());
    }

    #[test]
    fn visibility_checks_keep_legacy_and_multicolumn_boundaries() {
        let mut schema = serde_json::json!({"index_info":[{"idx_name":{"O":"idx"}}]});
        let ignored = Default::default();
        assert!(super::super::validate_index_visibility(&schema, &ignored, vec![], false).is_ok());
        schema["index_info"][0]["is_invisible"] = true.into();
        assert!(super::super::validate_index_visibility(&schema, &ignored, vec![], false).is_err());
        let parts = vec![("idx".into(), Some("NO".into())); 2];
        assert!(super::super::validate_index_visibility(&schema, &ignored, parts, true).is_ok());
        let parts = vec![
            ("idx".into(), Some("NO".into())),
            ("idx".into(), Some("YES".into())),
        ];
        assert!(
            super::super::validate_index_visibility(&schema, &ignored, parts, true)
                .unwrap_err()
                .to_string()
                .contains("inconsistent index visibility")
        );
    }
