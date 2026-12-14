    use super::*;
    #[test]
    fn expired_child_context_is_terminal_but_socket_timeout_retries() {
        let error = sqlx::Error::Io(std::io::Error::new(
            std::io::ErrorKind::TimedOut,
            sqlx::mysql::ExecutionTimeout,
        ));
        let error = anyhow::Error::from(error).context("source transaction");
        assert!(crate::sql_timeout::terminal(&error));
        assert!(!retryable(&error));
        let error = sqlx::Error::Io(std::io::Error::new(
            std::io::ErrorKind::TimedOut,
            "socket read deadline",
        ));
        assert!(retryable(&error.into()));
    }
    #[test]
    fn native_error_window_is_five_seconds_and_repeated_duplicates_do_not_extend_it() {
        let windows = Windows::default();
        let base = Instant::now();
        windows.enter("a", base);
        windows.enter("a", base + Duration::from_secs(4));
        assert!(windows.active("a", base + Duration::from_secs(5)));
        assert!(!windows.active("a", base + Duration::from_secs(5) + Duration::from_nanos(1)));
        assert!(!windows.active("b", base + Duration::from_secs(5)));
        windows.enter("a", base + Duration::from_secs(6));
        assert!(windows.active("a", base + Duration::from_secs(6)));
    }
    #[test]
    fn native_safe_mode_is_strictly_before_dispatcher_creation() {
        let writer = Writer::default();
        assert!(writer.safe(false, 9, 10));
        assert!(!writer.safe(false, 10, 10));
        assert!(writer.safe(true, 11, 10));
    }
