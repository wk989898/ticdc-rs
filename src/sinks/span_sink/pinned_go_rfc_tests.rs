    use super::*;
    #[test]
    fn pinned_go_not_splittable_rfc_survives_transport() {
        assert_eq!(NotSplittable::CODE, "CDC:ErrTableAfterNotSplitable");
        let error = anyhow::Error::new(NotSplittable("`db`.`table`".into()))
            .context("dispatcher DDL failure");
        assert!(format!("{error:#}").contains("[CDC:ErrTableAfterNotSplitable]"));
        assert!(crate::retry::terminal(&error));
        assert_eq!(
            crate::server::running_error_code(&error),
            "CDC:ErrChangefeedUnretryable"
        );
        let value = crate::dispatcher::failure_value(&error);
        assert_eq!(value["fatal"], true);
        assert_eq!(value["code"], "CDC:ErrChangefeedUnretryable");
        let remote = crate::dispatcher::remote_error(&value);
        assert!(crate::retry::terminal(&remote));
        assert_eq!(
            crate::server::running_error_code(&remote),
            "CDC:ErrChangefeedUnretryable"
        );
        assert!(format!("{remote:#}").contains("[CDC:ErrTableAfterNotSplitable]"));
    }
