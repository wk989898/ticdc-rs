impl Pipeline {
#[cfg(test)]
    async fn ready(&mut self) -> (u64, Vec<Row>) {
        let frontier = self.frontier();
        let mut rows = Vec::new();
        let mut ts = self.store.first(frontier).await.unwrap();
        while let Some(current) = ts {
            let mut after = Vec::new();
            loop {
                let batch = self.store.batch(current, &after, None).await.unwrap();
                if batch.is_empty() {
                    break;
                }
                after = batch.last().unwrap().key.clone();
                rows.extend(batch);
            }
            ts = self.store.next_stamp(current, frontier).await.unwrap();
        }
        (frontier, rows)
    }
}
