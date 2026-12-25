//! Bounded evidence of bytes absent from a retained raw prefix. This is never
//! sink progress: every missing interval must be covered again by fresh SQL recovery.
use crate::{
    source::Span,
    span_sink::{delivered_floor, Boundary},
};

const MAX_SPANS: usize = 4096;
const MAX_BYTES: usize = 1 << 20;
#[derive(Clone, Default)]
pub(crate) struct Coverage {
    spans: Vec<Boundary>,
    unknown: bool,
}
impl Coverage {
    pub(crate) fn unknown() -> Self {
        Self {
            unknown: true,
            ..Self::default()
        }
    }
    pub(crate) fn known(&self) -> bool {
        !self.unknown
    }
    pub(crate) fn len(&self) -> usize {
        self.spans.len()
    }
    pub(crate) fn record(&mut self, span: &Span, through: u64, root: u64) {
        if self.unknown {
            return;
        }
        self.spans.retain(|b| b.ts > root);
        if through <= root {
            return;
        }
        if span.table_id <= 0
            || span.start >= span.end
            || span
                .start
                .len()
                .saturating_add(span.end.len())
                .saturating_add(32)
                > MAX_BYTES
        {
            self.spans.clear();
            self.unknown = true;
            return;
        }
        if let Some(existing) = self.spans.iter_mut().find(|b| b.span == *span) {
            existing.ts = existing.ts.max(through);
            return;
        }
        let bytes = self.spans.iter().fold(0usize, |n, b| {
            n.saturating_add(b.span.start.len())
                .saturating_add(b.span.end.len())
                .saturating_add(32)
        });
        if self.spans.len() >= MAX_SPANS
            || bytes
                .saturating_add(span.start.len())
                .saturating_add(span.end.len())
                .saturating_add(32)
                > MAX_BYTES
        {
            self.spans.clear();
            self.unknown = true;
            return;
        }
        self.spans.push(Boundary {
            span: span.clone(),
            ts: through,
        });
    }
    pub(crate) fn prefix(&mut self, root: u64, frontier: u64) {
        for b in &mut self.spans {
            b.ts = b.ts.min(frontier);
        }
        self.spans.retain(|b| b.ts > root);
    }
    pub(crate) fn covered(&self, boundaries: &[Boundary], root: u64) -> bool {
        self.known()
            && self
                .spans
                .iter()
                .all(|b| delivered_floor(boundaries, &b.span, root) >= b.ts)
    }
    pub(crate) fn covered_with_startup(&self, startup: &crate::ddl_ts::Startup, root: u64) -> bool {
        self.covered(&startup.span_boundaries, root)
            || self.known()
                && self.spans.iter().all(|b| {
                    delivered_floor(&startup.span_boundaries, &b.span, root)
                        .max(startup.position(b.span.table_id, root))
                        >= b.ts
                })
    }
    pub(crate) fn proof(&self, startup: &crate::ddl_ts::Startup, root: u64) -> serde_json::Value {
        serde_json::json!(self.spans.iter().take(64).map(|b| {
            let range_sql_floor=delivered_floor(&startup.span_boundaries,&b.span,root);
            // This is the physical-table floor read from fresh SQL, never the
            // retained cache frontier. skip_dml does not raise a raw floor.
            let physical_startup_floor=startup.position(b.span.table_id,root);
            serde_json::json!({"span":b.span,"missing_through":b.ts,"sql_floor":range_sql_floor.max(physical_startup_floor),"range_sql_floor":range_sql_floor,"physical_startup_floor":physical_startup_floor})
        }).collect::<Vec<_>>())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn span(start: u8, end: u8) -> Span {
        Span {
            table_id: 1,
            start: vec![start],
            end: vec![end],
        }
    }
    fn boundary(start: u8, end: u8, ts: u64) -> Boundary {
        Boundary {
            span: span(start, end),
            ts,
        }
    }
    #[test]
    fn coverage_requires_complete_geometry_and_matching_physical_identity() {
        let mut c = Coverage::default();
        c.record(&span(1, 9), 25, 10);
        assert!(c.covered(&[boundary(1, 5, 25), boundary(4, 9, 30)], 10));
        for b in [
            vec![boundary(1, 4, 25), boundary(5, 9, 25)],
            vec![boundary(1, 5, 25), boundary(5, 9, 24)],
            vec![Boundary {
                span: Span {
                    table_id: 2,
                    ..span(1, 9)
                },
                ts: 30,
            }],
            vec![boundary(9, 10, 30)],
        ] {
            assert!(!c.covered(&b, 10));
        }
        assert!(c.covered(&[], 25));
    }
    #[test]
    fn clipping_preserves_old_missing_prefix_until_the_global_sql_root_covers_it() {
        let mut c = Coverage::default();
        c.record(&span(1, 9), 50, 10);
        c.prefix(10, 40);
        assert!(!c.covered(&[boundary(1, 9, 39)], 10));
        assert!(c.covered(&[boundary(1, 9, 40)], 10));
        c.prefix(20, 45);
        assert!(!c.covered(&[], 20));
        assert!(c.covered(&[boundary(1, 9, 40)], 20));
        c.prefix(40, 45);
        assert_eq!(c.len(), 0);
        assert!(c.covered(&[], 40));
    }
    #[test]
    fn metadata_limits_disable_reuse_instead_of_forgetting_an_uncovered_hole() {
        let mut c = Coverage::default();
        for n in 0..=MAX_SPANS {
            c.record(
                &Span {
                    table_id: 1,
                    start: (n as u64).to_be_bytes().to_vec(),
                    end: (n as u64 + 1).to_be_bytes().to_vec(),
                },
                25,
                10,
            );
        }
        assert!(!c.known());
        assert!(!c.covered(&[], 30));
        let mut c = Coverage::default();
        c.record(
            &Span {
                table_id: 1,
                start: vec![0; MAX_BYTES],
                end: vec![1],
            },
            25,
            10,
        );
        assert!(!c.known());
    }
    #[test]
    fn fresh_native_floor_requires_physical_identity_and_does_not_borrow_skip_flags() {
        let mut c = Coverage::default();
        c.record(&span(1, 9), 25, 10);
        let mut startup = crate::ddl_ts::Startup::default();
        startup.positions.insert(
            2,
            crate::ddl_ts::Start {
                ts: 30,
                ..Default::default()
            },
        );
        assert!(!c.covered_with_startup(&startup, 10));
        startup.positions.insert(
            1,
            crate::ddl_ts::Start {
                ts: 24,
                skip_dml: true,
                ..Default::default()
            },
        );
        assert!(!c.covered_with_startup(&startup, 10));
        startup.positions.get_mut(&1).unwrap().ts = 25;
        assert!(c.covered_with_startup(&startup, 10));
        let proof = c.proof(&startup, 10);
        assert_eq!(proof[0]["sql_floor"], 25);
        assert_eq!(proof[0]["range_sql_floor"], 10);
        assert_eq!(proof[0]["physical_startup_floor"], 25);
        assert!(!Coverage::unknown().covered_with_startup(&startup, 30));
    }
    #[test]
    fn repeated_retirements_merge_only_equal_geometry() {
        let mut c = Coverage::default();
        c.record(&span(1, 5), 25, 10);
        c.record(&span(1, 5), 20, 10);
        c.record(&span(4, 9), 30, 10);
        assert_eq!(c.len(), 2);
        assert!(!c.covered(&[boundary(1, 9, 25)], 10));
        assert!(c.covered(&[boundary(1, 5, 25), boundary(4, 9, 30)], 10));
    }
}
