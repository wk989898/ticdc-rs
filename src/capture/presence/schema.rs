//! Immutable recovery records for native SQL schema history. Only the small
//! head at the existing checkpoint key makes a staged record reachable.
use super::*;
use sha2::{Digest, Sha256};

const CHUNK: usize = 512 << 10;

#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct SchemaRecord {
    pub epoch: u64,
    pub digest: [u8; 32],
    pub bytes: usize,
}

impl SchemaRecord {
    pub fn new(epoch: u64, bytes: &[u8]) -> Self {
        Self {
            epoch,
            digest: Sha256::digest(bytes).into(),
            bytes: bytes.len(),
        }
    }

    pub fn valid(&self, data: &[u8]) -> bool {
        self.bytes == data.len() && self.digest == <[u8; 32]>::from(Sha256::digest(data))
    }
}

impl ManifestStore {
    fn schema_prefix(&self, epoch: u64) -> Vec<u8> {
        let mut key = self.key.clone();
        key.extend_from_slice(b"/schema/");
        key.extend_from_slice(&epoch.to_be_bytes());
        key
    }

    fn schema_key(&self, record: &SchemaRecord, index: usize) -> Vec<u8> {
        let mut key = self.schema_prefix(record.epoch);
        key.extend_from_slice(&record.digest);
        key.extend_from_slice(&(index as u64).to_be_bytes());
        key
    }

    pub(crate) async fn schema_record(&self, record: &SchemaRecord) -> Result<Vec<u8>> {
        let mut bytes = Vec::new();
        for index in 0..record.bytes.div_ceil(CHUNK) {
            let part = self
                .read_record(self.schema_key(record, index))
                .await?
                .value
                .context("missing schema history chunk")?;
            ensure!(
                part.len() == (record.bytes - bytes.len()).min(CHUNK),
                "invalid schema chunk length"
            );
            bytes.extend(part);
        }
        ensure!(record.valid(&bytes), "schema history checksum mismatch");
        Ok(bytes)
    }

    // A controller manifest revision is one staging epoch. Compare the parent
    // revision on writes only. A published plan must survive unrelated edits
    // to the manifest while it is being applied on this or a successor node.
    fn resume_store(&self) -> Result<Self> {
        // Unsafe GC enumerates every value below /manifest/ as a JSON
        // controller manifest. Use a sibling namespace for binary chunks.
        let (root, source) = std::str::from_utf8(&self.key)?
            .rsplit_once("/manifest/")
            .context("resume snapshots require a controller manifest")?;
        let mut chunks = self.clone();
        chunks.key = format!("{root}/resume/{source}").into_bytes();
        chunks.revision = 0;
        Ok(chunks)
    }

    // Delete all other digests in the same epoch, including partial writes
    // left by a failed upload. Never include the winning put in a delete range.
    fn discard_competitors(&self, request: &mut TxnRequest, data: &SchemaRecord) {
        let start = self.schema_prefix(data.epoch);
        let end = crate::discovery::prefix_end(&start);
        let mut keep = start.clone();
        keep.extend_from_slice(&data.digest);
        request.success.push(delete_schema(start, keep.clone()));
        request
            .success
            .push(delete_schema(crate::discovery::prefix_end(&keep), end));
    }

    pub(crate) async fn stage_resume(&self, bytes: &[u8]) -> Result<SchemaRecord> {
        ensure!(!bytes.is_empty(), "empty resume snapshot");
        let data = SchemaRecord::new(self.revision(), bytes);
        let chunks = self.resume_store()?;
        let mut request = self.prepare_records(&[], vec![])?;
        for (index, part) in bytes.chunks(CHUNK).enumerate() {
            request.success = vec![put(&chunks.schema_key(&data, index), part, 0)];
            self.clone().commit_prepared(request.clone()).await?;
        }
        Ok(data)
    }

    pub(crate) async fn resume_snapshot(&self, data: &SchemaRecord) -> Result<Vec<u8>> {
        self.resume_store()?.schema_record(data).await
    }

    // Staged chunks become reachable only through the manifest CAS. Discard
    // losing writers in this epoch and previously published, retired plans
    // in that same transaction. A crash before CAS leaves the epoch open
    // for the next owner to finish cleaning up.
    pub(crate) fn prepare_resume(
        &self,
        request: &mut TxnRequest,
        publish: Option<&SchemaRecord>,
        retired: impl IntoIterator<Item = u64>,
        staging: bool,
    ) -> Result<()> {
        let mut retired = retired.into_iter().peekable();
        if !staging && publish.is_none() && retired.peek().is_none() {
            return Ok(());
        }
        let chunks = self.resume_store()?;
        if let Some(data) = publish {
            ensure!(
                data.epoch == self.revision(),
                "resume staging revision changed"
            );
            chunks.discard_competitors(request, data);
        } else if staging {
            let start = chunks.schema_prefix(self.revision());
            let end = crate::discovery::prefix_end(&start);
            request.success.push(delete_schema(start, end));
        }
        for epoch in retired {
            ensure!(epoch < self.revision(), "invalid retired resume epoch");
            let prefix = chunks.schema_prefix(epoch);
            request.success.push(delete_schema(
                prefix.clone(),
                crate::discovery::prefix_end(&prefix),
            ));
        }
        ensure!(
            request.success.len() <= 128,
            ManifestCapacity("resume cleanup exceeds etcd transaction limits")
        );
        Ok(())
    }

    // All puts compare the assignment and old head revision. Concurrent
    // writers at that revision can only overwrite identical chunk contents.
    // After publication no writer can stage anything into the same epoch.
    pub(crate) async fn publish_schema(
        &mut self,
        head: Vec<u8>,
        record: &SchemaRecord,
        bytes: &[u8],
        retire: Vec<std::ops::Range<u64>>,
    ) -> Result<()> {
        ensure!(
            record.epoch == self.revision() && record.valid(bytes) && !bytes.is_empty(),
            "schema history publication changed"
        );
        let mut publish = self.prepare_records(&head, vec![])?;
        self.discard_competitors(&mut publish, record);
        for range in retire.into_iter().filter(|r| !r.is_empty()) {
            ensure!(
                range.end <= record.epoch,
                "cannot retire live schema history"
            );
            publish.success.push(delete_schema(
                self.schema_prefix(range.start),
                self.schema_prefix(range.end),
            ));
        }
        for (index, part) in bytes.chunks(CHUNK).enumerate() {
            let write = put(&self.schema_key(record, index), part, 0);
            if bytes.len() <= CHUNK && head.len() < CHUNK {
                publish.success.push(write);
            } else {
                let request = TxnRequest {
                    compare: publish.compare.clone(),
                    success: vec![write],
                    failure: vec![],
                };
                // The revision returned by staging belongs to the chunk.
                self.clone().commit_prepared(request).await?;
            }
        }
        self.commit_prepared(publish).await
    }

    pub(crate) async fn clear_schema(&mut self) -> Result<()> {
        let mut request = self.prepare_records(&[], vec![])?;
        let mut prefix = self.key.clone();
        prefix.extend_from_slice(b"/schema/");
        request.success = vec![
            delete_schema(self.key.clone(), vec![]),
            delete_schema(prefix.clone(), crate::discovery::prefix_end(&prefix)),
        ];
        self.commit_prepared(request).await?;
        self.revision = 0;
        Ok(())
    }
}

fn delete_schema(key: Vec<u8>, range_end: Vec<u8>) -> RequestOp {
    RequestOp {
        request: Some(Request::RequestDeleteRange(DeleteRangeRequest {
            key,
            range_end,
            ..Default::default()
        })),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    #[ignore = "requires BLACKHOLE_TEST_PD pointing to an owned test PD/etcd"]
    async fn versioned_catalog_recovers_interrupted_staging() -> Result<()> {
        let endpoint = std::env::var("BLACKHOLE_TEST_PD")?;
        let cluster = format!("schema-test-{}", uuid::Uuid::new_v4());
        let (failed, _receiver) = tokio::sync::watch::channel(false);
        let mut presence = Presence::register(&endpoint, &cluster, "127.0.0.1:1", failed).await?;
        ensure!(presence.try_lead().await?, "test coordinator not elected");
        let mut store = presence.authority()?.checkpoint_store("staging");
        store.commit(b"old".to_vec()).await?;
        let bytes = vec![7; CHUNK + 1];
        let data = SchemaRecord::new(store.revision(), &bytes);
        let mut request = store.prepare_records(&[], vec![])?;
        request.success = vec![put(&store.schema_key(&data, 0), &bytes[..CHUNK], 0)];
        store.clone().commit_prepared(request).await?;
        assert_eq!(store.load().await?, Some(b"old".to_vec()));
        assert!(store.schema_record(&data).await.is_err());
        let abandoned = SchemaRecord::new(store.revision(), b"other");
        let mut request = store.prepare_records(&[], vec![])?;
        request.success = vec![put(&store.schema_key(&abandoned, 0), b"other", 0)];
        store.clone().commit_prepared(request).await?;
        assert_eq!(store.schema_record(&abandoned).await?, b"other");
        store
            .publish_schema(b"new".to_vec(), &data, &bytes, vec![])
            .await?;
        assert_eq!(store.load().await?, Some(b"new".to_vec()));
        assert_eq!(store.schema_record(&data).await?, bytes);
        assert!(store.schema_record(&abandoned).await.is_err());
        store.clear_schema().await?;
        assert!(store.schema_record(&data).await.is_err());
        presence.close().await;
        Ok(())
    }
}
