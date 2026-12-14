    use super::*;

    #[test]
    fn selection_drain_distinguishes_a_new_feed_from_orphaned_acknowledgements() {
        assert_eq!(drain_frontier(None, None).unwrap(), None);
        assert_eq!(drain_frontier(Some(0), Some(0)).unwrap(), None);
        assert_eq!(drain_frontier(Some(10), Some(10)).unwrap(), None);
        assert_eq!(drain_frontier(Some(10), Some(12)).unwrap(), Some((10, 12)));
        for (checkpoint, through) in [
            (None, Some(0)),
            (None, Some(10)),
            (Some(10), None),
            (Some(10), Some(9)),
        ] {
            assert!(drain_frontier(checkpoint, through).is_err());
        }
    }
