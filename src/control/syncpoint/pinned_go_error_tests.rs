    use super::*;
    use crate::sql_writer::pinned_go_error_tests::{error, fixture};

    #[tokio::test]
    async fn pinned_go_syncpoint_ignore_exact_original_cases() {
        let data = fixture();
        for row in data["original_roots"]["TestIsSyncPointIgnoreError"]
            .as_array()
            .unwrap()
        {
            let error = error(row).await.unwrap().context("syncpoint execution");
            let actual = error.downcast_ref::<sqlx::Error>().is_some_and(ignorable);
            assert_eq!(actual, row["expected"].as_bool().unwrap(), "{row}");
        }
    }
