//! Match json.Decoder's read-ahead over bytes.Buffer, including Len gating and
//! persistent scanner errors. Capacity is virtual; allocate only bytes read.
use super::*;
use crate::compat::json::tape::{ScanError, Tape};

#[derive(Default)]
pub(crate) struct Stream {
    source: Vec<u8>,
    source_pos: usize,
    reader: Vec<u8>,
    reader_pos: usize,
    capacity: usize,
    error: Option<String>,
}
impl Stream {
    pub fn add(&mut self, bytes: &[u8], limit: usize) -> Result<()> {
        let pending = (self.source.len() - self.source_pos)
            .checked_add(self.reader.len() - self.reader_pos)
            .context("Canal buffer size overflow")?;
        ensure!(
            pending.checked_add(bytes.len()).is_some_and(|n| n <= limit),
            "Canal input buffer limit exceeded"
        );
        self.source.drain(..self.source_pos);
        self.source_pos = 0;
        self.source.extend_from_slice(bytes);
        Ok(())
    }
    pub fn next(&mut self, extension: bool) -> Result<Option<Message>> {
        if self.source_pos == self.source.len() {
            return Ok(None);
        }
        if let Some(error) = &self.error {
            bail!("{error}")
        }
        let mut eof = false;
        loop {
            match Tape::parse(&self.reader[self.reader_pos..], eof) {
                Ok((tape, used)) => {
                    self.reader_pos += used;
                    return bind::message(tape, extension, true).map(Some);
                }
                Err(ScanError::Syntax(error)) => {
                    self.error = Some(error.clone());
                    bail!("{error}")
                }
                Err(ScanError::More) if eof => {
                    let error = if self
                        .reader
                        .iter()
                        .all(|b| matches!(b, b' ' | b'\n' | b'\r' | b'\t'))
                    {
                        "EOF"
                    } else {
                        "unexpected EOF"
                    };
                    self.error = Some(error.into());
                    bail!("{error}")
                }
                Err(ScanError::More) => {
                    self.reader.drain(..self.reader_pos);
                    self.reader_pos = 0;
                    if self.capacity - self.reader.len() < 512 {
                        self.capacity = self
                            .capacity
                            .checked_mul(2)
                            .and_then(|n| n.checked_add(512))
                            .context("Canal reader capacity overflow")?;
                    }
                    let count = (self.capacity - self.reader.len())
                        .min(self.source.len() - self.source_pos);
                    self.reader
                        .extend_from_slice(&self.source[self.source_pos..self.source_pos + count]);
                    self.source_pos += count;
                    eof = count == 0;
                }
            }
        }
    }
}
