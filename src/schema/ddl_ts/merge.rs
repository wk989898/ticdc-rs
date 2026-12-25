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
mod tests {
    use super::*;
    #[test]
    fn only_identical_pending_states_select_the_barrier_and_equal_recovery_ors_flags() {
        let fixture: serde_json::Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/merge-start-native.json"
        ))
        .unwrap();
        for case in fixture["cases"].as_array().unwrap() {
            let states = case["states"]
                .as_array()
                .unwrap()
                .iter()
                .map(|s| {
                    (!s.is_null()).then(|| Block {
                        ts: s["BlockTs"].as_u64().unwrap(),
                        syncpoint: s["IsSyncPoint"].as_bool().unwrap(),
                    })
                })
                .collect::<Vec<_>>();
            let c = Candidate::new(case["checkpoint"].as_u64().unwrap(), &states);
            assert_eq!(c.start.ts, case["ts"].as_u64().unwrap(), "{case}");
            assert_eq!(
                c.start.skip_dml,
                case["skip_dml"].as_bool().unwrap(),
                "{case}"
            );
            assert_eq!(
                c.start.skip_syncpoint,
                case["skip_syncpoint"].as_bool().unwrap(),
                "{case}"
            );
            assert_eq!(
                c.pending.is_some(),
                case["all_same"].as_bool().unwrap(),
                "{case}"
            );
        }
        let sync = Some(Block {
            ts: 80,
            syncpoint: true,
        });
        let ddl = Some(Block {
            ts: 80,
            syncpoint: false,
        });
        for states in [
            vec![],
            vec![None],
            vec![sync, None],
            vec![sync, ddl],
            vec![ddl, sync],
        ] {
            let c = Candidate::new(30, &states);
            assert_eq!(c.start.ts, 30);
            assert!(c.pending.is_none());
        }
        let c = Candidate::new(30, &[sync, sync]);
        assert_eq!(c.start.ts, 80);
        assert!(!c.start.skip_syncpoint);
        assert!(
            c.recover(Recovery {
                ts: 80,
                skip_syncpoint: true,
                skip_dml: false
            })
            .skip_syncpoint
        );
        let c = Candidate::new(30, &[ddl, ddl]);
        assert_eq!(c.start.ts, 79);
        assert!(c.start.skip_dml);
        assert!(
            c.recover(Recovery {
                ts: 79,
                skip_syncpoint: true,
                skip_dml: false
            })
            .skip_dml
        );
        assert!(
            !c.recover(Recovery {
                ts: 90,
                ..Default::default()
            })
            .skip_dml
        );
        assert!(
            c.recover(Recovery {
                ts: 10,
                ..Default::default()
            })
            .skip_dml
        );
        let zero = Some(Block {
            ts: 0,
            syncpoint: false,
        });
        assert_eq!(Candidate::new(30, &[zero, zero]).start.ts, 30);
    }
}
