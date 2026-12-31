//! Ordered collections with ordinary shared reads and exclusive writes.
//! Callers provide synchronization when a collection is shared across tasks.

pub(crate) use bbtree::unsync::{
    bbtree_map as btree_map, BBTreeMap as BTreeMap, BBTreeSet as BTreeSet,
};

#[cfg(test)]
mod tests {
    use super::*;
    use std::ops::Bound::{Excluded, Included};

    #[test]
    fn persisted_maps_and_sets_keep_numeric_key_order_and_duplicate_semantics() {
        let input = r#"{"10":["z","a","a"],"2":[],"-1":["b"],"2":["c"]}"#;
        let tables: BTreeMap<i64, BTreeSet<String>> = serde_json::from_str(input).unwrap();
        assert_eq!(
            serde_json::to_string(&tables).unwrap(),
            r#"{"-1":["b"],"2":["c"],"10":["a","z"]}"#
        );
    }

    #[test]
    fn borrowed_byte_ranges_resume_after_an_exact_key_with_a_shared_prefix() {
        let key = |ts: u64| [b"long-common-prefix\0".as_slice(), &ts.to_be_bytes()].concat();
        let mut rows = BTreeMap::new();
        for ts in (0..1024).rev() {
            rows.insert(key(ts), ts);
        }
        let (after, through) = (key(255), key(768));
        let bounds = (Excluded(after.as_slice()), Included(through.as_slice()));
        assert!(rows
            .range::<[u8], _>(bounds)
            .map(|(_, &ts)| ts)
            .eq(256..=768));
    }
}
