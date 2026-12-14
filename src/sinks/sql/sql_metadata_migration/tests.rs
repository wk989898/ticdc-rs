    use super::*;

    #[test]
    fn offline_migration_command_rejects_ambiguous_or_non_sql_targets() {
        for args in [
            vec![],
            vec!["--downstream"],
            vec!["--downstream", "postgres://localhost/db"],
            vec![
                "--downstream",
                "mysql://localhost",
                "--downstream",
                "mysql://other",
            ],
        ] {
            assert!(target(&args.into_iter().map(String::from).collect::<Vec<_>>()).is_err());
        }
        let args = ["--downstream".into(), "mysql://root@127.0.0.1:3306/".into()];
        assert_eq!(target(&args).unwrap(), args[1]);
    }
