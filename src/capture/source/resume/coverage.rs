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
#[path = "coverage/tests.rs"]
mod tests;
