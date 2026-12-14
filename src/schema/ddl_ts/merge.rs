//! The native merge candidate, followed by downstream DDL recovery.
use super::{Recovery, Start};

#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub(crate) struct Block {
    pub ts: u64,
    pub syncpoint: bool,
}

pub(crate) struct Candidate {
    pub start: Start,
    pub pending: Option<Block>,
}
impl Candidate {
    pub fn new(checkpoint: u64, states: &[Option<Block>]) -> Self {
        let pending = states
            .first()
            .copied()
            .flatten()
            .filter(|first| states.iter().all(|s| *s == Some(*first)));
        let mut start = Start {
            ts: checkpoint,
            ..Default::default()
        };
        if let Some(block) = pending {
            if block.syncpoint {
                start.ts = block.ts;
            } else if block.ts > 0 {
                start.ts = block.ts - 1;
                start.skip_dml = true;
            }
        }
        Self { start, pending }
    }

    pub fn recover(&self, recovery: Recovery) -> Start {
        if recovery.ts as u64 > self.start.ts {
            Start {
                ts: recovery.ts as u64,
                skip_dml: recovery.skip_dml,
                skip_syncpoint: recovery.skip_syncpoint,
            }
        } else if recovery.ts as u64 == self.start.ts {
            Start {
                skip_dml: self.start.skip_dml || recovery.skip_dml,
                skip_syncpoint: self.start.skip_syncpoint || recovery.skip_syncpoint,
                ..self.start
            }
        } else {
            self.start
        }
    }
}

#[cfg(test)]
#[path = "merge/tests.rs"]
mod tests;
