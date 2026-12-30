//! Immutable, resolved intervals lent by capture-local producers. Only cursors
//! and delivery decisions belong to the feed. A child reader keeps its own
//! snapshot of the intervals, including the pins that protect the raw rows.
use super::*;
use crate::source::Span;
use events::{Event, Scan};
use std::{cmp::Reverse, collections::BinaryHeap};
use storage::{Database, Slice, View};

type Item = Result<(Slice, Slice)>;

#[derive(Clone)]
struct RangeCursor {
    span: Span,
    after: u64,
}

struct Source {
    db: Arc<Database>,
    files: Arc<Files>,
    // Release only after the last dispatcher/SQL reader drops this interval.
    _pin: Box<dyn Send + Sync>,
}

#[derive(Clone)]
pub(crate) struct Interval {
    source: Arc<Source>,
    ranges: Vec<RangeCursor>,
    pub(crate) through: u64,
    pub(crate) rows: u64,
    pub(crate) bytes: u64,
    pub(crate) first: u64,
}

impl Interval {
    fn accepts(&self, ts: u64, key: &[u8]) -> bool {
        if ts > self.through {
            return false;
        }
        Span::candidates(&self.ranges, key, |r| r.span.table_id)
            .iter()
            .any(|r| ts > r.after && r.span.contains(key))
    }

    fn measure(&self, span: Option<&Span>, through: u64) -> Result<(u64, u64, u64)> {
        let db = &self.source.db;
        let view = db.view(None)?;
        let mut scan = Scan::new(
            db.node().unwrap().transaction_order,
            self.first,
            through.min(self.through),
        );
        scan.table = span
            .map(|s| s.table_id as u64)
            .or_else(|| match self.ranges.as_slice() {
                [only] => Some(only.span.table_id as u64),
                _ => None,
            });
        let mut first = self.through;
        let (mut rows, mut bytes) = (0, 0);
        for bounds in scan.bounds(db) {
            for item in db.projected_range(&view, bounds, 8)? {
                let (key, value) = item?;
                let event = Event::parse(scan.txn, key, value)?;
                if self.accepts(event.ts, event.raw())
                    && span.is_none_or(|s| s.contains(event.raw()))
                {
                    first = first.min(event.ts);
                    rows += 1;
                    bytes += event.size;
                }
            }
        }
        Ok((first, rows, bytes))
    }

    fn retire(&mut self, span: Option<&Span>, through: u64) -> Result<()> {
        if through < self.first
            || !self.ranges.iter().any(|r| {
                through > r.after
                    && span.is_none_or(|s| r.span.start < s.end && s.start < r.span.end)
            })
        {
            return Ok(());
        }
        let mut keep = Vec::new();
        for r in &self.ranges {
            if through <= r.after {
                keep.push(r.clone());
                continue;
            }
            let mut middle = r.clone();
            if let Some(span) = span {
                if r.span.end <= span.start || span.end <= r.span.start {
                    keep.push(r.clone());
                    continue;
                }
                if r.span.start < span.start {
                    let mut left = r.clone();
                    left.span.end.clone_from(&span.start);
                    middle.span.start.clone_from(&span.start);
                    keep.push(left);
                }
                if span.end < r.span.end {
                    let mut right = r.clone();
                    right.span.start.clone_from(&span.end);
                    middle.span.end.clone_from(&span.end);
                    keep.push(right);
                }
            }
            if through < self.through {
                middle.after = through;
                keep.push(middle);
            }
        }
        // Avoid rescanning the whole outstanding suffix on each checkpoint.
        if keep.is_empty() {
            self.rows = 0;
            self.bytes = 0;
        } else {
            let (_, rows, bytes) = self.measure(span, through)?;
            self.rows -= rows;
            self.bytes -= bytes;
            if let Some(after) = keep.iter().map(|r| r.after).min() {
                self.first = self.first.max(after.saturating_add(1));
            }
        }
        self.ranges = keep;
        Ok(())
    }
}

#[derive(Clone, Default)]
pub(super) struct Inputs {
    parts: Arc<Vec<Interval>>,
    pub(super) rows: u64,
    pub(super) bytes: u64,
}

impl Inputs {
    pub(super) fn view<'a>(
        &'a self,
        db: &'a Database,
        transaction: Option<&'a mut storage::Transaction>,
    ) -> Result<View<'a>> {
        if self.parts.is_empty() {
            return db.view(transaction);
        }
        db.view_with_sources(transaction, self.parts.iter().map(|p| p.source.db.as_ref()))
    }

    pub(super) fn owner(&self, ts: u64, key: &[u8]) -> Option<&Interval> {
        self.parts
            .iter()
            .find(|p| p.first <= ts && p.accepts(ts, key))
    }

    pub(super) fn database<'a>(&'a self, db: &'a Database, ts: u64, key: &[u8]) -> &'a Database {
        self.owner(ts, key).map_or(db, |p| p.source.db.as_ref())
    }

    // Each table or transaction stream is already time ordered. Merge only
    // when a reader spans several tables, sources or pinned intervals.
    pub(super) fn range<'a>(
        &'a self,
        db: &'a Database,
        view: &'a View<'_>,
        scan: Scan<'_>,
    ) -> Result<impl Iterator<Item = Result<(Event, Option<Arc<Files>>)>> + 'a> {
        let txn = scan.txn;
        let mut streams = Vec::new();
        for part in std::iter::once(None).chain(self.parts.iter().map(Some)) {
            let mut window = scan;
            let db = if let Some(p) = part {
                window.from = window.from.max(p.first);
                window.through = window.through.min(p.through);
                if !txn {
                    if let Some(id) = window.table {
                        // Range cursors remain sorted after partial retirement.
                        if p.ranges
                            .binary_search_by_key(&(id as i64), |r| r.span.table_id)
                            .is_err()
                            && !p.source.db.tables.read().unwrap().contains(&0)
                        {
                            continue;
                        }
                    } else if p.ranges.len() == 1 {
                        window.table = Some(p.ranges[0].span.table_id as u64);
                    }
                }
                &p.source.db
            } else {
                db
            };
            for bounds in window.bounds(db) {
                streams.push((part, db, bounds));
            }
        }
        // Bound the combined value bytes of the merge heads to one page.
        // For large rows retain a prefix and fetch the winning value from
        // this same snapshot. A single stream always reads values inline.
        let limit = match scan.payload_budget {
            None => 8,
            Some(_) if streams.len() <= 1 => usize::MAX,
            Some(bytes) => (bytes / streams.len()).max(8) + 1,
        };
        let mut streams = streams
            .into_iter()
            .map(|(part, db, bounds)| Ok((part, db.projected_range(view, bounds, limit)?)))
            .collect::<Result<Vec<_>>>()?;
        let mut heads = BinaryHeap::new();
        let single = streams.len() == 1;
        let mut refill: Option<usize> = None;
        if !single {
            for (id, (part, stream)) in streams.iter_mut().enumerate() {
                if let Some(e) = next_visible(*part, txn, stream)? {
                    heads.push(Reverse((e.ts, e.key, id, e.value)));
                }
            }
        }
        Ok(std::iter::from_fn(move || {
            if single {
                let (part, stream) = &mut streams[0];
                return next_visible(*part, txn, stream)
                    .transpose()
                    .map(|r| r.map(|e| (e, part.map(|p| p.source.files.clone()))));
            }
            if let Some(id) = refill.take() {
                let (part, stream) = &mut streams[id];
                match next_visible(*part, txn, stream) {
                    Ok(Some(e)) => heads.push(Reverse((e.ts, e.key, id, e.value))),
                    Ok(None) => {}
                    Err(e) => return Some(Err(e)),
                }
            }
            let Reverse((_, key, id, value)) = heads.pop()?;
            if heads
                .peek()
                .is_some_and(|Reverse((_, other, _, _))| *other == key)
            {
                return Some(Err(failure("overlapping source intervals")));
            }
            refill = Some(id);
            let part = streams[id].0;
            let owner = part.map(|p| p.source.files.clone());
            let value = if scan.payload_budget.is_some() && value.len() == limit {
                let db = part.map_or(db, |p| p.source.db.as_ref());
                match db.get(view, &key) {
                    Ok(Some(full)) => full,
                    Ok(None) => return Some(Err(failure("missing event in merge snapshot"))),
                    Err(e) => return Some(Err(e)),
                }
            } else {
                value
            };
            Some(Event::parse(txn, key, value).map(|e| (e, owner)))
        }))
    }
}

fn next_visible(
    part: Option<&Interval>,
    txn: bool,
    stream: &mut impl Iterator<Item = Item>,
) -> Result<Option<Event>> {
    for item in stream {
        let (key, value) = item?;
        let e = Event::parse(txn, key, value)?;
        if part.is_none_or(|p| p.accepts(e.ts, e.raw())) {
            return Ok(Some(e));
        }
    }
    Ok(None)
}

impl Store {
    // A large feed need not mean a large SQL batch on every span. Count
    // private rows conservatively and charge an entire borrowed interval
    // if any of its remaining ranges could contribute to this scan.
    pub(crate) fn span_pending_upper_bound(
        &self,
        span: &Span,
        after: u64,
        through: u64,
    ) -> (u64, u64) {
        // Mirror Scan::bounds. A private backlog on another table need
        // not force a full window scan of this table's borrowed intervals.
        // Table zero can contain control keys belonging to any span.
        let private = self.transaction_order || {
            let tables = self.db.tables.read().unwrap();
            tables.contains(&(span.table_id as u64)) || tables.contains(&0)
        };
        let (mut rows, mut bytes) = if private {
            (self.usage.rows, self.usage.bytes)
        } else {
            (0, 0)
        };
        for part in self.inputs.parts.iter() {
            if part.first <= through
                && part.through > after
                && part.ranges.iter().any(|r| {
                    r.after < through && r.span.start < span.end && span.start < r.span.end
                })
            {
                rows += part.rows;
                bytes += part.bytes;
            }
        }
        (rows, bytes)
    }

    pub(crate) fn resolved_interval(
        &self,
        ranges: &[Span],
        after: u64,
        through: u64,
        pin: impl Send + Sync + 'static,
    ) -> Result<Option<Interval>> {
        ensure!(
            self.read_only
                && self.db.node().is_some()
                && self.inputs.parts.is_empty()
                && self.dispatch.is_none(),
            "expected a raw producer reader"
        );
        if through <= after {
            return Ok(None);
        }
        let mut part = Interval {
            source: Arc::new(Source {
                db: self.db.clone(),
                files: self._files.clone(),
                _pin: Box::new(pin),
            }),
            ranges: ranges
                .iter()
                .map(|span| RangeCursor {
                    span: span.clone(),
                    after,
                })
                .collect(),
            through,
            first: after + 1,
            rows: 0,
            bytes: 0,
        };
        // Splitting a span during retirement preserves physical table order.
        part.ranges.sort_unstable_by_key(|r| r.span.table_id);
        (part.first, part.rows, part.bytes) = storage::blocking(|| part.measure(None, through))?;
        Ok((part.rows > 0).then_some(part))
    }

    pub(crate) async fn attach_interval(
        &mut self,
        mut part: Interval,
        consumed: u64,
    ) -> Result<()> {
        // A collector reset may replay an interval handed to the previous
        // generation. Only admit the suffix not already visible on this path.
        if part.first <= consumed {
            storage::blocking(|| part.retire(None, consumed))?;
            if part.rows == 0 {
                return Ok(());
            }
        }
        let node = self.db.node().context("missing capture store")?;
        ensure!(
            !self.read_only
                && self.tx.is_none()
                && part.source.db.node().is_some_and(|n| Arc::ptr_eq(n, node))
                && !Arc::ptr_eq(&self.db, &part.source.db),
            "incompatible local event reader"
        );
        if self
            .inputs
            .bytes
            .saturating_add(part.bytes)
            .saturating_add(self.usage.live)
            > self.spec.disk_budget()
        {
            return Err(failure("database or disk is full (source sorter quota)"));
        }
        node.borrowed(part.rows, part.bytes);
        self.inputs.rows += part.rows;
        self.inputs.bytes += part.bytes;
        Arc::make_mut(&mut self.inputs.parts).push(part);
        self.refresh().await
    }

    // Reconnect starts at the common frontier. Do not alias an old fast
    // path with its new subscription, including a change of capture.
    pub(crate) fn retain_through(&mut self, through: u64) -> Result<bool> {
        if self.db.node().is_none() || through == u64::MAX {
            return Ok(true);
        }
        // Private data above the frontier cannot be borrowed by a new path.
        // Discard this optional cache and rescan from confirmed progress.
        if self.usage.rows > 0 {
            let view = self.db.view(self.tx.as_mut())?;
            for bounds in Scan::new(self.transaction_order, through + 1, u64::MAX).bounds(&self.db)
            {
                if self.db.range(&view, bounds)?.next().transpose()?.is_some() {
                    return Ok(false);
                }
            }
        }
        if self.inputs.parts.iter().all(|p| p.through <= through) {
            return Ok(true);
        }
        if self.input_plans {
            return Ok(false);
        }
        let parts = Arc::make_mut(&mut self.inputs.parts);
        parts.retain(|p| p.first <= through);
        for p in parts.iter_mut() {
            if p.through > through {
                p.through = through;
                (p.first, p.rows, p.bytes) = p.measure(None, through)?;
            }
        }
        parts.retain(|p| p.rows > 0);
        self.inputs.rows = parts.iter().map(|p| p.rows).sum();
        self.inputs.bytes = parts.iter().map(|p| p.bytes).sum();
        Ok(true)
    }

    pub(super) async fn retire_inputs(&mut self, span: Option<&Span>, through: u64) -> Result<u64> {
        if self.inputs.parts.is_empty() {
            return Ok(0);
        }
        ensure!(
            self.tx.is_none(),
            "cannot retire shared input inside a write batch"
        );
        let mut remaining = self.inputs.clone();
        let parts = Arc::make_mut(&mut remaining.parts);
        storage::blocking(|| -> Result<()> {
            for part in parts.iter_mut() {
                part.retire(span, through)?;
            }
            Ok(())
        })?;
        parts.retain(|p| p.rows != 0);
        remaining.rows = parts.iter().map(|p| p.rows).sum();
        remaining.bytes = parts.iter().map(|p| p.bytes).sum();
        let retired = self.inputs.rows - remaining.rows;
        if retired > 0 && self.input_plans {
            let mut bounds = Self::timestamp_bounds(Index::Delivery, 0, through);
            while !bounds.is_empty() {
                let entries = self.entries(bounds.clone(), CLEANUP_BATCH_ROWS)?;
                let Some((last, _)) = entries.last() else {
                    break;
                };
                bounds.start = last.to_vec();
                bounds.start.push(0);
                let mut plans = Vec::new();
                for (key, _) in entries {
                    if self.inputs.owner(storage::time(&key)?, &key[9..]).is_some()
                        && span.is_none_or(|s| s.contains(&key[9..]))
                    {
                        plans.push(key);
                    }
                }
                if !plans.is_empty() {
                    self.mutate(|db, tx, _| {
                        for key in plans {
                            db.remove(tx, key.into_vec())?;
                        }
                        Ok(())
                    })
                    .await?;
                }
            }
        }
        self.inputs = remaining;
        if self.inputs.rows == 0 {
            self.input_plans = false;
        }
        Ok(retired)
    }
}
