    use super::*;
    use serde_json::json;

    fn info(id: i64, original: &str, lower: &str) -> Value {
        json!({"id":id,"db_name":{"O":original,"L":lower}})
    }

    #[test]
    fn names_follow_source_ids_and_all_schema_events() {
        let mut names = Names::default();
        names.insert(&info(10, "MiXeD_库", "mixed_库")).unwrap();
        // Excluded databases still participate in later cross-database DDL.
        let create = names
            .job(json!({"type":1,"schema_id":20,"schema_name":"other_é",
            "binlog":{"DBInfo":info(20,"Other_É","other_é")}}))
            .unwrap();
        assert_eq!(create["schema_name"], "Other_É");
        let rename = names
            .job(json!({"type":47,"schema_id":20,"schema_name":"other_é",
            "involving_schema_info":[{"database":"mixed_库"},{"database":"other_é"},
                {"database":"*"},{"database":""}]}))
            .unwrap();
        assert_eq!(rename["schema_name"], "Other_É");
        assert_eq!(rename["involving_schema_info"][0]["database"], "MiXeD_库");
        assert_eq!(rename["involving_schema_info"][1]["database"], "Other_É");
        assert_eq!(rename["involving_schema_info"][2]["database"], "*");
        let drop = names
            .job(json!({"type":2,"schema_id":10,"schema_name":"mixed_库",
            "binlog":{"DBInfo":info(10,"MiXeD_库","mixed_库")}}))
            .unwrap();
        assert_eq!(drop["schema_name"], "MiXeD_库");
        assert!(names.job(json!({"type":3,"schema_id":10})).is_err());
        names
            .job(json!({"type":1,"schema_id":30,
            "binlog":{"DBInfo":info(30,"MIXED_库","mixed_库")}}))
            .unwrap();
        assert_eq!(
            names.job(json!({"type":3,"schema_id":30})).unwrap()["schema_name"],
            "MIXED_库"
        );
    }

    #[test]
    fn native_lower_name_is_authoritative_and_unknown_names_fail() {
        let mut names = Names::default();
        // Go's CIStr lower value has no contextual final sigma.
        names.insert(&info(10, "ΟΣ", "οσ")).unwrap();
        assert_eq!(
            names.job(json!({"type":3,"schema_name":"οσ"})).unwrap()["schema_name"],
            "ΟΣ"
        );
        let error = names
            .job(json!({"type":3,"schema_id":99,"schema_name":"unknown"}))
            .unwrap_err();
        assert!(error.downcast_ref::<Fatal>().is_some());
        assert!(names.insert(&info(11, "ΟΣ", "οσ")).is_err());
        assert!(names.insert(&info(10, "Other", "other")).is_err());
    }
