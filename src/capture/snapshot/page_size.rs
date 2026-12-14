use super::next_fetch_limit;

#[test]
fn wide_row_does_not_permanently_shrink_snapshot_pages() {
    let mut limit = next_fetch_limit(256, 256, 1, 2048, 1024);
    assert_eq!(limit, 1);
    for expected in [2, 4, 8, 16, 32, 64, 128, 256, 256] {
        limit = next_fetch_limit(limit, 256, limit, limit * 4, 1024);
        assert_eq!(limit, expected);
    }
    assert_eq!(next_fetch_limit(16, 256, 16, 1000, 1024), 16);
    assert_eq!(next_fetch_limit(16, 256, 4, 900, 1024), 4);
}
