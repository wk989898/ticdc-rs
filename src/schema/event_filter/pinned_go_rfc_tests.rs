    use super::*;
    #[test]
    fn pinned_go_filter_expression_serialized_rfc() {
        let error = validate_expression("a >").unwrap_err();
        assert!(error
            .to_string()
            .starts_with("[CDC:ErrInvalidFilterExpression]"));
        assert!(error.is::<crate::ddl::Fatal>());
        assert!(crate::retry::terminal(&error));
    }
