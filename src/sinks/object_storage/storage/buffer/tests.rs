    use super::*;
    #[tokio::test]
    async fn periodic_flush_skips_missed_ticks_without_resetting_on_early_barriers() {
        let mut window = Window::new(Duration::from_secs(5), 1024);
        let first = window.next;
        assert!(!window.due(first - Duration::from_millis(1)));
        assert!(window.due(first));
        assert!(!window.due(first + Duration::from_secs(1)));
        assert!(window.due(first + Duration::from_millis(17300)));
        assert_eq!(window.next, first + Duration::from_secs(20));
        assert!(!window.due(first + Duration::from_millis(19999)));
        assert!(window.due(first + Duration::from_secs(20)));
    }
