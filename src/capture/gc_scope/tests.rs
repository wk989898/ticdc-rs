    use super::*;

    #[test]
    fn cleanup_cannot_cross_owner_revision_group_or_feed_boundaries() {
        let fence = Fence {
            group: 11,
            owner: 20,
            revision: 30,
        };
        let service = fence.service("1:managed:controller:feed");
        assert_eq!(
            Fence::parse(&service),
            Some(("1:managed:controller:feed", fence))
        );
        assert!(!fence.includes(fence, false));
        assert!(fence.includes(fence, true));
        assert!(fence.includes(
            Fence {
                owner: 19,
                revision: 99,
                ..fence
            },
            false
        ));
        assert!(fence.includes(
            Fence {
                revision: 29,
                ..fence
            },
            false
        ));
        assert!(!fence.includes(
            Fence {
                owner: 21,
                revision: 1,
                ..fence
            },
            true
        ));
        assert!(!fence.includes(
            Fence {
                revision: 31,
                ..fence
            },
            true
        ));
        assert!(!fence.includes(Fence { group: 12, ..fence }, true));
        for service in [
            "ticdc-rs:feed",
            "ticdc-rs:f:owner:b:14:0",
            "ticdc-rs:f:owner:b:14:1:2",
        ] {
            assert!(Fence::parse(service).is_none());
        }
        assert_ne!(Fence::parse(&fence.service("other")).unwrap().0, "feed");
    }

    #[test]
    fn temporary_cleanup_only_derives_prefixes_for_an_exact_managed_parent() {
        assert_eq!(
            temporary_prefixes("1:managed:c:f"),
            ["1:creating:c:f:", "1:managed:c:f:resuming:"]
        );
        for feed in [
            "1:managed:c:f/table",
            "1:managed:c:f/redo/g",
            "standalone",
            "1:managed:c:",
        ] {
            assert!(temporary_prefixes(feed).is_empty());
        }
    }
