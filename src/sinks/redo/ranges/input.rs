//! Bounded local range membership; native rows remain in their verified archive.
use super::*;
use std::{
    collections::VecDeque,
    io::{Seek, SeekFrom},
};

pub(super) struct Input<'a> {
    file: File,
    source: Option<&'a mut Reader>,
    ts: u64,
    bytes: usize,
    sequences: Vec<i64>,
    rows: VecDeque<Record>,
    previous: i64,
}
impl<'a> Input<'a> {
    pub fn file(path: &Path) -> Result<Self> {
        Ok(Self {
            file: File::open(path)?,
            source: None,
            ts: 0,
            bytes: 0,
            sequences: vec![],
            rows: VecDeque::new(),
            previous: 0,
        })
    }
    pub fn archive(path: &Path, source: &'a mut Reader, ts: u64, bytes: usize) -> Result<Self> {
        Ok(Self {
            source: Some(source),
            ts,
            bytes,
            ..Self::file(path)?
        })
    }
    pub fn rewind(&mut self) -> Result<()> {
        self.file.seek(SeekFrom::Start(0))?;
        self.sequences.clear();
        self.rows.clear();
        self.previous = 0;
        Ok(())
    }
    pub async fn next(&mut self) -> Result<Option<Record>> {
        let Some(source) = &mut self.source else {
            return next_packet(&mut self.file)?
                .map(|bytes| decode(&bytes).map(|(_, row)| row))
                .transpose();
        };
        if let Some(row) = self.rows.pop_front() {
            return Ok(Some(row));
        }
        if self.sequences.is_empty() {
            for _ in 0..256 {
                let Some(bytes) = next_packet(&mut self.file)? else {
                    break;
                };
                ensure!(bytes.len() == 8, "invalid redo range sequence reference");
                let seq = i64::from_be_bytes(bytes.try_into().unwrap());
                ensure!(
                    seq > self.previous,
                    "unordered redo range sequence reference"
                );
                self.previous = seq;
                self.sequences.push(seq);
            }
        }
        if self.sequences.is_empty() {
            return Ok(None);
        }
        let rows = source
            .selected(self.ts, &self.sequences, self.bytes)
            .await?;
        ensure!(!rows.is_empty(), "missing redo range sequence reference");
        self.sequences.drain(..rows.len());
        self.rows.extend(rows.into_iter().map(|(_, row)| row));
        Ok(self.rows.pop_front())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::redo::{
        archive::{Meta, Writer},
        msgpack::Value as M,
    };

    fn directory() -> PathBuf {
        let path =
            std::env::temp_dir().join(format!("ticdc-rs-replay-input-{}", uuid::Uuid::new_v4()));
        fs::create_dir(&path).unwrap();
        path
    }
    fn row(ts: u64, wide: bool) -> Record {
        let mut row = if wide {
            super::super::identity_test::wide_record()
        } else {
            super::super::tests::weak_row(10)
        };
        let M::Map(fields) = &mut row.value else {
            panic!("row");
        };
        let M::Map(outer) = fields
            .iter_mut()
            .find(|(k, _)| matches!(k,M::String(s)if s=="row"))
            .unwrap()
            .1
            .clone()
        else {
            panic!("row wrapper");
        };
        let mut outer = outer;
        let nested = &mut outer
            .iter_mut()
            .find(|(k, _)| matches!(k,M::String(s)if s=="row"))
            .unwrap()
            .1;
        let M::Map(inner) = nested else {
            panic!("native row");
        };
        inner
            .iter_mut()
            .find(|(k, _)| matches!(k,M::String(s)if s=="commit-ts"))
            .unwrap()
            .1 = M::UInt(ts);
        fields
            .iter_mut()
            .find(|(k, _)| matches!(k,M::String(s)if s=="row"))
            .unwrap()
            .1 = M::Map(outer);
        row
    }
    async fn archive(path: &Path, records: Vec<Record>) -> Reader {
        let meta = Meta::new(10, serde_json::json!({})).unwrap();
        let mut writer = Writer::open(path, Some(meta), 32 << 20).await.unwrap();
        writer.begin().await.unwrap();
        writer.append(records).await.unwrap();
        writer.commit(serde_json::json!({}), 30, 10).await.unwrap();
        writer.close().await.unwrap();
        Reader::open(path).await.unwrap()
    }
    fn index(path: &Path, sequences: &[i64]) {
        let mut file = File::create(path).unwrap();
        for seq in sequences {
            packet(&mut file, &seq.to_be_bytes()).unwrap();
        }
    }
    #[test]
    fn local_spool_stores_sequence_bytes_instead_of_wide_record_bodies() {
        let row = row(20, true);
        let mut spool = Spool::for_replay(16 << 20, true).unwrap();
        let shape = root_shape(&row).unwrap();
        for seq in 1..=4 {
            spool.push(shape.clone(), seq, &row).unwrap();
        }
        println!("REPLAY_INPUT_BYTES {}", spool.size);
        assert_eq!(
            spool.size,
            4 * 12,
            "local replay membership must not duplicate native value bodies"
        );
        let path = spool.root.join(shape.id().unwrap());
        assert_eq!(path.metadata().unwrap().len(), 4 * 12);
        let mut file = File::open(path).unwrap();
        for seq in 1i64..=4 {
            assert_eq!(next_packet(&mut file).unwrap().unwrap(), seq.to_be_bytes());
        }
        assert!(next_packet(&mut file).unwrap().is_none());
    }
    #[test]
    fn local_spool_accepts_wide_rows_with_only_an_index_disk_budget() {
        let row = row(20, true);
        let mut spool = Spool::for_replay(4 * 12, true).unwrap();
        let shape = root_shape(&row).unwrap();
        for seq in 1..=4 {
            spool
                .push(shape.clone(), seq, &row)
                .expect("local replay membership fits its actual disk quota");
        }
        assert_eq!(spool.size, 48);
        assert!(spool.push(shape, 5, &row).is_err());
        let mut remote = Spool::for_replay(48, false).unwrap();
        assert!(remote.push(root_shape(&row).unwrap(), 1, &row).is_err());
    }
    #[tokio::test]
    async fn selected_archive_batches_keep_sparse_members_and_the_original_byte_budget() {
        let root = directory();
        let mut source = archive(
            &root.join("archive"),
            vec![
                row(20, true),
                row(21, false),
                row(20, false),
                row(20, false),
            ],
        )
        .await;
        let first = source.selected(20, &[1, 3, 4], 1).await.unwrap();
        assert_eq!(first.len(), 1);
        assert_eq!(first[0].0, 1);
        assert!(first[0].1.encode().unwrap().len() > 1 << 20);
        let rest = source.selected(20, &[3, 4], 1 << 20).await.unwrap();
        assert_eq!(rest.iter().map(|(seq, _)| *seq).collect::<Vec<_>>(), [3, 4]);
        for sequences in [
            vec![],
            vec![0],
            vec![1, 1],
            vec![3, 1],
            vec![1; 257],
            vec![2],
            vec![999],
        ] {
            assert!(
                source.selected(20, &sequences, 1 << 20).await.is_err(),
                "invalid membership {sequences:?}"
            );
        }
        source.close().await.unwrap();
        drop(source);
        fs::remove_dir_all(root).unwrap();
    }
    #[tokio::test]
    async fn replay_input_rewinds_without_changing_rows_or_sequence_membership() {
        let root = directory();
        let records = vec![row(20, true), row(21, false), row(20, false)];
        let expected = [records[0].encode().unwrap(), records[2].encode().unwrap()];
        let mut source = archive(&root.join("archive"), records.clone()).await;
        let mut spool = Spool::for_replay(16 << 20, true).unwrap();
        let shape = root_shape(&records[0]).unwrap();
        for seq in [1, 3] {
            spool
                .push(shape.clone(), seq, &records[(seq - 1) as usize])
                .unwrap();
        }
        for (_, file) in spool.groups.values_mut() {
            file.flush().unwrap();
        }
        let path = spool.root.join(shape.id().unwrap());
        let mut input = spool.input(&path, &mut source, 20, 1).unwrap();
        for _ in 0..4 {
            input.rewind().unwrap();
            for bytes in &expected {
                assert_eq!(
                    &input.next().await.unwrap().unwrap().encode().unwrap(),
                    bytes
                );
            }
            assert!(input.next().await.unwrap().is_none());
        }
        drop(input);
        source.close().await.unwrap();
        drop(source);
        fs::remove_dir_all(root).unwrap();
    }
    #[tokio::test]
    async fn indexed_input_rejects_missing_wrong_timestamp_and_unordered_members() {
        let root = directory();
        let mut source = archive(&root.join("archive"), vec![row(20, false), row(21, false)]).await;
        let path = root.join("members");
        for sequences in [vec![1, 1], vec![2, 1], vec![0], vec![999], vec![2]] {
            index(&path, &sequences);
            let mut input = Input::archive(&path, &mut source, 20, 1).unwrap();
            assert!(
                input.next().await.is_err(),
                "invalid membership {sequences:?}"
            );
        }
        index(&path, &[1]);
        File::options()
            .append(true)
            .open(&path)
            .unwrap()
            .write_all(&[0, 0])
            .unwrap();
        let mut input = Input::archive(&path, &mut source, 20, 1).unwrap();
        assert!(input.next().await.is_err());
        drop(input);
        source.close().await.unwrap();
        drop(source);
        fs::remove_dir_all(root).unwrap();
    }
    #[tokio::test]
    async fn selected_archive_reads_reject_missing_and_changed_source_segments() {
        let root = directory();
        let mut source = archive(&root.join("archive"), vec![row(20, false), row(21, false)]).await;
        source.selected(20, &[1], 1).await.unwrap();
        let name: String = sqlx::query_scalar("SELECT name FROM events WHERE seq=1")
            .fetch_one(&mut source.db)
            .await
            .unwrap();
        let segment = root.join("archive").join(name);
        let retained = fs::read(&segment).unwrap();
        fs::write(&segment, &retained[..1]).unwrap();
        assert!(source.selected(20, &[1], 1).await.is_err());
        fs::write(&segment, retained).unwrap();
        fs::remove_file(segment).unwrap();
        assert!(source.selected(20, &[1], 1).await.is_err());
        source.close().await.unwrap();
        drop(source);
        fs::remove_dir_all(root).unwrap();
    }
}
