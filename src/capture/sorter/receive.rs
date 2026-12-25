//! Buffer validated dispatcher rows across frames before writing the private sorter.
use super::{EventRow, Store};
use anyhow::Result;
use prost::Message;

const MAX_ROWS: usize = 64;
const MAX_BYTES: usize = 64 << 10;

pub(crate) struct Batch {
    rows: Vec<EventRow>,
    bytes: usize,
    budget: usize,
}

impl Batch {
    pub(crate) fn new(store: &Store) -> Self {
        Self {
            rows: Vec::new(),
            bytes: 0,
            budget: store.spec.batch_bytes().min(MAX_BYTES),
        }
    }

    pub(crate) async fn push(&mut self, store: &mut Store, row: EventRow) -> Result<()> {
        // Budget both the saved row and its LSM write entries, including
        // comparable/order keys and fixed per-row bookkeeping.
        let cost = row
            .encoded_len()
            .saturating_mul(2)
            .saturating_add(row.key.len().saturating_mul(4))
            .saturating_add(256);
        if self.rows.len() == MAX_ROWS || self.bytes.saturating_add(cost) > self.budget {
            self.flush(store).await?;
        }
        if cost > self.budget {
            return store.received(&row).await;
        }
        self.bytes += cost;
        self.rows.push(row);
        Ok(())
    }

    pub(crate) async fn flush(&mut self, store: &mut Store) -> Result<()> {
        if self.rows.is_empty() {
            return Ok(());
        }
        store.received_batch(&self.rows).await?;
        self.rows.clear();
        self.bytes = 0;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sorter::{row_storage, Spec};
    use crate::sorter::{storage, Index};
    use std::path::Path;

    fn row(index: u64, payload: usize) -> EventRow {
        EventRow {
            key: index.to_be_bytes().to_vec(),
            value: vec![index as u8; payload],
            start_ts: index + 1,
            commit_ts: (1 << 63) + index / 16,
            r#type: 3,
            op_type: 1,
            ..Default::default()
        }
    }

    async fn open(root: &Path, name: &str, memory: u64) -> Store {
        let mut store = Store::open(root, name, Spec::default(), Default::default())
            .await
            .unwrap();
        store.memory_budget(memory).await.unwrap();
        store
    }

    fn stored(store: &mut Store) -> Vec<Vec<u8>> {
        let index = storage::key(Index::Event, &[]);
        store
            .entries(index.clone()..storage::end(index), usize::MAX)
            .unwrap()
            .into_iter()
            .map(|(_, raw)| raw[8..].to_vec())
            .collect()
    }

    #[tokio::test]
    async fn receiver_batches_match_individual_writes_and_bound_lsm_commits() {
        let root = std::env::temp_dir().join(format!("receiver-batch-{}", uuid::Uuid::new_v4()));
        for (name, count, payload, memory, expected) in [
            ("row_limit", 512, 32, 64 << 20, 8),
            ("byte_limit", 512, 32, 4096, 256),
            ("wide", 3, 128 << 10, 64 << 20, 3),
            ("empty", 0, 32, 64 << 20, 0),
        ] {
            let rows = (0..count)
                .map(|index| row(index, payload))
                .collect::<Vec<_>>();
            let mut prior = open(&root, "individual", memory).await;
            let mut current = open(&root, "batch", memory).await;

            for row in &rows {
                prior.received(row).await.unwrap();
            }
            assert_eq!(prior.transactions, count as usize);
            let mut batch = Batch::new(&current);
            for row in rows.iter().cloned() {
                batch.push(&mut current, row).await.unwrap();
            }
            batch.flush(&mut current).await.unwrap();
            assert_eq!(current.transactions, expected, "{name}");
            let actual = stored(&mut current);
            assert_eq!(actual, stored(&mut prior));
            assert_eq!(
                actual
                    .iter()
                    .map(|raw| row_storage::decode(raw).unwrap())
                    .collect::<Vec<_>>(),
                rows
            );
            if name == "wide" {
                assert!(actual
                    .iter()
                    .all(|raw| row_storage::logical_len(raw).unwrap() > raw.len()));
            }
        }
        std::fs::remove_dir_all(root).unwrap();
    }

    #[tokio::test]
    async fn duplicate_received_keys_fail_without_overwriting_prior_payload() {
        let root =
            std::env::temp_dir().join(format!("receiver-duplicate-{}", uuid::Uuid::new_v4()));
        let mut store = open(&root, "duplicate", 64 << 20).await;
        let original = row(1, 16);
        store.received(&original).await.unwrap();
        let mut changed = original.clone();
        changed.value.fill(0xff);
        let mut batch = Batch::new(&store);
        batch.push(&mut store, row(0, 16)).await.unwrap();
        batch.push(&mut store, changed).await.unwrap();
        assert!(batch.flush(&mut store).await.is_err());
        let raw = store
            .get(&crate::sorter::events::key(false, &original))
            .unwrap()
            .unwrap();
        assert_eq!(
            stored(&mut store).len(),
            1,
            "duplicate batch committed a prefix"
        );
        assert_eq!(row_storage::decode(&raw[8..]).unwrap(), original);
        drop(store);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[tokio::test]
    async fn private_delivery_pages_eliminate_per_row_reads() {
        let root = std::env::temp_dir().join(format!("delivery-page-{}", uuid::Uuid::new_v4()));
        let ts = 1 << 63;
        let rows = (0..600)
            .map(|index| EventRow {
                commit_ts: ts,
                ..row(index, 32)
            })
            .collect::<Vec<_>>();
        for (name, expected_reads) in [("per_row", 2400), ("page", 0)] {
            let mut store = open(&root, name, 64 << 20).await;
            let mut batch = Batch::new(&store);
            for row in &rows {
                batch.push(&mut store, row.clone()).await.unwrap();
            }
            batch.flush(&mut store).await.unwrap();
            for row in rows.iter().skip(1).step_by(2) {
                store.set_delivery_plan(row, 6).await.unwrap();
            }
            if name == "page" {
                store.reuse_delivery_pages();
            }
            store.select(vec![ts]);
            store.delivery_lookups = 0;
            store.delivery_updates = 0;
            for pass in 0..4 {
                let mut after = Vec::new();
                let mut offset = 0;
                loop {
                    let page = store.batch(ts, &after, None).await.unwrap();
                    let Some(last) = page.last() else { break };
                    assert!(page.len() <= 256);
                    assert_eq!(page, rows[offset..offset + page.len()]);
                    for (index, row) in page.iter().enumerate() {
                        let expected = if (offset + index) % 2 == 1 {
                            Some(6)
                        } else if pass == 0 {
                            None
                        } else {
                            Some(0)
                        };
                        assert_eq!(store.delivery_plan(row).await.unwrap(), expected);
                        if expected.is_none() {
                            store.set_delivery_plan(row, 0).await.unwrap();
                        }
                    }
                    offset += page.len();
                    after.clone_from(&last.key);
                }
                assert_eq!(offset, rows.len());
            }
            assert_eq!(
                (store.delivery_lookups, store.delivery_updates),
                (expected_reads, 300)
            );
        }
        std::fs::remove_dir_all(root).unwrap();
    }

    #[tokio::test]
    async fn delivery_pages_follow_writes_retirement_and_shared_reads() {
        let root = std::env::temp_dir().join(format!("delivery-replay-{}", uuid::Uuid::new_v4()));
        let mut store = open(&root, "store", 4096).await;
        let original = row(1, 32);
        let ts = original.commit_ts;
        store.received(&original).await.unwrap();
        store.reuse_delivery_pages();
        assert_eq!(
            store.batch(ts, &[], None).await.unwrap(),
            std::slice::from_ref(&original)
        );
        store.set_delivery_plan(&original, 0).await.unwrap();
        assert_eq!(
            store.delivery_page.as_ref().unwrap().decisions[&original.key],
            Some(0)
        );

        let mut reader = store.reader(4096).await.unwrap();
        assert_eq!(
            reader.batch(ts, &[], None).await.unwrap(),
            std::slice::from_ref(&original)
        );
        assert!(reader.delivery_page.is_none());
        store.set_delivery_plan(&original, 6).await.unwrap();
        assert_eq!(reader.delivery_plan(&original).await.unwrap(), Some(6));
        drop(reader);

        let mut replacement = original.clone();
        replacement.value.fill(0xff);
        store.committed(&replacement).await.unwrap();
        assert_eq!(store.delivery_plan(&replacement).await.unwrap(), None);
        store.batch(ts, &[], None).await.unwrap();
        store.acknowledge(ts).await.unwrap();
        assert!(store.delivery_plan(&replacement).await.is_err());

        let wide = row(2, 128 << 10);
        store.received(&wide).await.unwrap();
        assert_eq!(
            store.batch(wide.commit_ts, &[], None).await.unwrap(),
            [wide]
        );
        assert!(store.delivery_page.is_none());
        drop(store);
        std::fs::remove_dir_all(root).unwrap();
    }
}
