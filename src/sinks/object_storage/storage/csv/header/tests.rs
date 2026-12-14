    use super::*;

    #[test]
    fn original_encode_header_preserves_all_six_go_assertions() {
        let columns = ["col1", "col2"];
        for (commit, old, delimiter, terminator, expected) in [
            (true, true, " ", "", "ticdc-meta$operation ticdc-meta$table ticdc-meta$schema ticdc-meta$commit-ts ticdc-meta$is-update col1 col2"),
            (true, false, " ", "", "ticdc-meta$operation ticdc-meta$table ticdc-meta$schema ticdc-meta$commit-ts col1 col2"),
            (false, false, " ", "", "ticdc-meta$operation ticdc-meta$table ticdc-meta$schema col1 col2"),
            (false, false, ",", "", "ticdc-meta$operation,ticdc-meta$table,ticdc-meta$schema,col1,col2"),
            (false, false, ",", "\n", "ticdc-meta$operation,ticdc-meta$table,ticdc-meta$schema,col1,col2\n"),
        ] {
            assert_eq!(encode(true, commit, old, delimiter, terminator, columns), expected.as_bytes());
        }
        assert!(encode(false, false, false, ",", "\n", columns).is_empty());
    }
