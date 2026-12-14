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
#[path = "input/tests.rs"]
mod tests;
