    use super::*;
    use prost::Message;
    use serde_json::json;

    #[test]
    fn only_primary_ddl_is_delivered_in_bdr_and_classic_delivery_is_unchanged() {
        for role in [Value::Null, json!(""), json!("secondary"), json!("primary")] {
            let job = json!({"bdr_role":role});
            assert!(!skip_ddl(false, &job));
            assert_eq!(skip_ddl(true, &job), role != "primary");
        }
        assert!(skip_ddl(true, &json!({})));
    }

    #[test]
    fn user_data_is_filtered_but_schema_jobs_remain_unfiltered() {
        let schema: Value =
            serde_json::from_str(include_str!("../../../tests/fixtures/force-keyless-schema.json"))
                .unwrap();
        let user = Table::from_value_mode(&schema, "test", "t", true).unwrap();
        let mut jobs = user.clone();
        jobs.db = "mysql".into();
        jobs.name = "tidb_ddl_job".into();
        assert!(filter_loop(true, &[&user]).unwrap());
        assert!(!filter_loop(true, &[&jobs]).unwrap());
        assert!(filter_loop(true, &[&jobs, &user]).is_err());
        assert!(!filter_loop(false, &[&jobs, &user]).unwrap());
    }

    #[test]
    fn catchup_requires_the_same_source_identity_and_preserves_target_routing() {
        let schema: Value =
            serde_json::from_str(include_str!("../../../tests/fixtures/force-keyless-schema.json"))
                .unwrap();
        let mut before = Table::from_value_mode(&schema, "test", "t", true).unwrap();
        before
            .set_target(crate::table_route::Name::new("destination", "renamed"))
            .unwrap();
        let current = Table::from_value_mode(&schema, "test", "t", true).unwrap();
        let accepted = same_table(&before, current.clone()).unwrap();
        assert_eq!(accepted.target_db(), "destination");
        assert_eq!(accepted.target_name(), "renamed");
        let mut other = current.clone();
        other.id += 1;
        assert!(same_table(&before, other).is_err());
        let mut other = current;
        other.db = "other".into();
        assert!(same_table(&before, other).is_err());
        assert!(!anyhow::Error::new(Catchup("not caught up".into())).is::<crate::ddl::Fatal>());
        assert!(
            crate::ddl::validation_error("worker target", Catchup("pending".into()).into())
                .is::<Catchup>()
        );
    }

    #[test]
    fn filter_loop_uses_the_native_kvproto_field_twelve() {
        let request = crate::cdcpb::ChangeDataRequest {
            filter_loop: true,
            ..Default::default()
        };
        assert_eq!(request.encode_to_vec(), [0x60, 1]);
        assert!(
            crate::cdcpb::ChangeDataRequest::decode(&[0x60, 1][..])
                .unwrap()
                .filter_loop
        );
    }
