    use super::*;

    #[test]
    fn immutable_metadata_fingerprint_preserves_canonical_bytes_and_optional_fields() {
        let mut schema =
            serde_json::json!({"id":7,"cols":[{"id":1}],"ignored":"not fingerprinted"});
        let original = schema.clone();
        let expected = r#"{"charset":null,"collate":null,"cols":[{"id":1}],"comment":null,"common_handle_version":null,"db_name":"d","id":7,"index_info":null,"is_common_handle":null,"partition":null,"pk_is_handle":null,"table_name":"t","update_timestamp":null}"#;
        assert_eq!(fingerprint(&schema, "d", "t"), expected);
        assert_eq!(schema, original);
        schema["force_replicate"] = Value::Bool(false);
        schema["fk_info"] = Value::Null;
        schema["ticdc_rs_deferred_validation"] = Value::Bool(false);
        schema["ticdc_rs_filtered_data"] = Value::Bool(false);
        assert_eq!(fingerprint(&schema, "d", "t"), expected);
        schema["force_replicate"] = Value::Bool(true);
        schema["fk_info"] = serde_json::json!([{"id":3}]);
        schema["ttl_info"] = Value::Null;
        schema["ticdc_rs_target"] = serde_json::json!({"schema":"target","table":"目标"});
        schema["ticdc_rs_target_fk_info"] = Value::Null;
        schema["ticdc_rs_deferred_validation"] = Value::Bool(true);
        schema["ticdc_rs_filtered_data"] = Value::Bool(true);
        let mut expected: Value = serde_json::from_str(expected).unwrap();
        for key in [
            "force_replicate",
            "fk_info",
            "ttl_info",
            "ticdc_rs_target",
            "ticdc_rs_target_fk_info",
            "ticdc_rs_deferred_validation",
            "ticdc_rs_filtered_data",
        ] {
            expected[key] = schema[key].clone();
        }
        assert_eq!(fingerprint(&schema, "d", "t"), expected.to_string());
    }
