    use super::*;
    use crate::sql_writer::pinned_go_error_tests::{error, fixture};

    #[tokio::test]
    async fn pinned_go_ignorable_mysql_ddl_exact_original_cases() {
        let data = fixture();
        for row in data["original_roots"]["TestIgnoreMysqlDDLError"]
            .as_array()
            .unwrap()
        {
            let error = error(row).await.unwrap().context("DDL execution");
            let actual = error
                .downcast_ref::<sqlx::Error>()
                .and_then(|e| ignorable(e, false));
            assert_eq!(
                actual.is_some(),
                row["expected"].as_bool().unwrap(),
                "{row}"
            );
        }
    }

    #[tokio::test]
    async fn pinned_go_retryable_ddl_exact_original_cases() {
        let data = fixture();
        for row in data["original_roots"]["TestIsRetryableDDLError"]
            .as_array()
            .unwrap()
        {
            let error = error(row).await.unwrap();
            let expected = row["expected"].as_bool().unwrap();
            assert_eq!(retryable(&error), expected, "{row}");
            assert_eq!(
                retryable(&error.context("DDL execution")),
                expected,
                "{row}"
            );
        }
    }

    #[test]
    fn pinned_go_ddl_numeric_witnesses() {
        let data = fixture();
        let ignored: Vec<u16> = (0..=u16::MAX)
            .filter(|n| ignorable_number(*n, false))
            .collect();
        assert_eq!(
            serde_json::to_value(ignored).unwrap(),
            data["ignorable_ddl_numbers"]
        );
        let stopped: Vec<u16> = (0..=u16::MAX).filter(|n| !retryable_number(*n)).collect();
        assert_eq!(
            serde_json::to_value(stopped).unwrap(),
            data["nonretryable_ddl_numbers"]
        );
    }
