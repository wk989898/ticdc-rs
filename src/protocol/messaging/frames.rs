//! Big-endian length-prefixed frames shared by the event and dispatcher streams.
use axum::body::Bytes;
use prost::bytes::Buf;
use std::ops::RangeInclusive;

#[derive(Default)]
pub(crate) struct FrameDecoder {
    header: [u8; 4],
    filled: usize,
    payload: Vec<u8>,
}

impl FrameDecoder {
    /// Consume at most one frame. Leave subsequent frames in the HTTP chunk
    /// and buffer only the bytes of an incomplete frame. Err carries the
    /// rejected length so each protocol can report its own diagnostic.
    pub(crate) fn next(
        &mut self,
        chunk: &mut Bytes,
        lengths: RangeInclusive<usize>,
    ) -> Result<Option<Bytes>, usize> {
        if self.filled == 0 && chunk.len() >= 4 {
            chunk.copy_to_slice(&mut self.header);
            self.filled = 4;
        }
        while self.filled < 4 {
            if chunk.is_empty() {
                return Ok(None);
            }
            self.header[self.filled] = chunk.get_u8();
            self.filled += 1;
        }
        let len = u32::from_be_bytes(self.header) as usize;
        if !lengths.contains(&len) {
            return Err(len);
        }
        if self.payload.is_empty() && chunk.len() >= len {
            self.filled = 0;
            return Ok(Some(chunk.split_to(len)));
        }

        let take = (len - self.payload.len()).min(chunk.len());
        self.payload.extend_from_slice(&chunk[..take]);
        chunk.advance(take);
        if self.payload.len() < len {
            return Ok(None);
        }
        self.filled = 0;
        Ok(Some(std::mem::take(&mut self.payload).into()))
    }
}
